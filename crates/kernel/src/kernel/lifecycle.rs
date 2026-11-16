//! Plugin lifecycle, shutdown and the serving loop.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::sync::{mpsc, oneshot};

use loader::to_json;
use logger as log;
use protocol as proto;
use protocol::{RpcError, codes, method};

use crate::io;
use crate::process;

use super::{Kernel, Link, POLL, Report};

impl Kernel {
    // ------------------------------------------------------------ lifecycle

    pub(super) async fn start_plugin(
        &self,
        id: &str,
        trigger: &'static str,
    ) -> Result<(), RpcError> {
        let (caps, timeout, pid, check, cwd, command, args, shared) = {
            let state = self.state.lock().unwrap();
            let instance = match state.plugins.get(id) {
                Some(instance) => instance,
                None => {
                    return Err(RpcError::new(
                        codes::INVALID_PARAMS,
                        format!("no plugin `{id}`"),
                    ));
                }
            };
            (
                to_json(&state.table),
                instance.cfg.timeouts.start(&state.config.limits),
                instance.link.pid(),
                state.check_mode,
                instance.cfg.cwd.display().to_string(),
                instance.cfg.command.display().to_string(),
                instance.cfg.args.clone(),
                instance.link.is_shared(),
            )
        };
        // The snapshot handed over here is a starting reference; changes arrive
        // as `kernel.capabilities.changed`.
        self.call(id, method::START, json!({ "capabilities": caps }), timeout)
            .await?;
        {
            let mut state = self.state.lock().unwrap();
            let instance = state.plugins.get_mut(id).unwrap();
            instance.started = true;
            instance.start_trigger = trigger;
        }
        if !check {
            let payload = json!({
                "plugin": id,
                "pid": pid,
                "trigger": trigger,
                "host": shared,
                "cwd": cwd,
                "command": command,
                "args": args,
            });
            let size = payload.to_string().len();
            self.publish_event("kernel.plugin.started", payload, size);
        }
        Ok(())
    }

    pub(super) fn send_shutdown(
        &self,
        plugin: &str,
        reason: &str,
        trigger: Option<&'static str>,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        let Some(instance) = state.plugins.get_mut(plugin) else {
            return false;
        };
        if instance.gone.is_some() || instance.shutting_down {
            return false;
        }
        instance.shutting_down = true;
        instance.stop_trigger = trigger;
        let id = instance.next_id;
        instance.next_id += 1;
        let (tx, _rx) = oneshot::channel();
        instance.waiting.insert(id, tx);
        let frame = proto::request(id, method::SHUTDOWN, json!({ "reason": reason }));
        instance.sink().send(&frame);
        true
    }

    pub(super) fn grace_deadline(&self) -> Instant {
        let grace = {
            let state = self.state.lock().unwrap();
            state
                .plugins
                .values()
                .map(|i| i.cfg.timeouts.shutdown_grace(&state.config.limits))
                .max()
                .unwrap_or(5000)
        };
        Instant::now() + Duration::from_millis(grace)
    }

    pub(super) async fn wait_until_gone(&self) -> usize {
        let deadline = self.grace_deadline();
        loop {
            let alive = {
                let state = self.state.lock().unwrap();
                state.plugins.values().filter(|i| i.gone.is_none()).count()
            };
            if alive == 0 || Instant::now() >= deadline {
                return alive;
            }
            tokio::time::sleep(POLL).await;
        }
    }

    pub(super) async fn force_kill_remaining(&self) -> usize {
        let mut killed = 0;
        {
            let mut state = self.state.lock().unwrap();
            for instance in state.plugins.values_mut() {
                if instance.gone.is_none() {
                    instance.link.force_kill();
                    killed += 1;
                }
            }
        }
        tokio::time::sleep(POLL).await;
        killed
    }

    pub(super) async fn shutdown_all(&self, reason: &str) {
        for id in self.ids() {
            self.send_shutdown(&id, reason, None);
        }
        self.wait_until_gone().await;
        self.force_kill_remaining().await;
        self.shutdown_extension().await;
    }

    pub(super) async fn cleanup(&self, mut report: Report) -> Report {
        self.shutdown_all(proto::reason::KERNEL_EXIT).await;
        report.code = 1;
        *self.report.lock().unwrap() = report.clone();
        report
    }

    pub async fn wait_for_exit(&self) -> i32 {
        let rx = self.exit_rx.lock().unwrap().take();
        match rx {
            Some(rx) => rx.await.unwrap_or(2),
            None => 0,
        }
    }

    pub(super) fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    pub fn serve(self: Arc<Self>) {
        // stdin comes up only when somebody attaches; until then the OS keeps the
        // pipe's bytes, so `echo hi | blmoadll run` loses nothing.
        let chunk = self.cfg().io_line_bytes;
        io::start_stdin(self.clone(), self.attached.subscribe(), chunk);

        if let Some(rx) = self.shutdown_rx.lock().unwrap().take() {
            let kernel = self.clone();
            tokio::spawn(async move {
                let code = kernel.clone().shutdown_flow(rx).await;
                kernel.stopping.store(true, Ordering::SeqCst);
                if let Some(tx) = kernel.exit_tx.lock().unwrap().take() {
                    let _ = tx.send(code);
                }
            });
        }

        {
            let kernel = self.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(POLL * 5);
                loop {
                    ticker.tick().await;
                    if kernel.is_stopping() {
                        return;
                    }
                    kernel.sweep_streams();
                }
            });
        }

        {
            let kernel = self.clone();
            tokio::spawn(async move { kernel.reload_loop().await });
        }

        #[cfg(unix)]
        {
            let kernel = self.clone();
            tokio::spawn(async move {
                use tokio::signal::unix::{SignalKind, signal};
                let mut hup = match signal(SignalKind::hangup()) {
                    Ok(stream) => stream,
                    Err(_) => return,
                };
                while hup.recv().await.is_some() {
                    kernel.force_reload.store(true, Ordering::SeqCst);
                }
            });
        }

        let kernel = self.clone();
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                let _ = kernel.shutdown_tx.send(proto::reason::UI_QUIT);
            }
        });
    }

    /// The one shutdown path: `kernel.shutdown`, stdin EOF and signals share it.
    pub(super) async fn shutdown_flow(
        self: Arc<Self>,
        mut rx: mpsc::UnboundedReceiver<&'static str>,
    ) -> i32 {
        let reason = rx.recv().await.unwrap_or(proto::reason::KERNEL_EXIT);
        let kernel = self.cfg();
        let deadline = Instant::now() + Duration::from_millis(kernel.drain_ms);
        let idle = Duration::from_millis(kernel.io_eof_idle_ms);
        let mut truncated = false;
        loop {
            let (inflight, quiet) = {
                let state = self.state.lock().unwrap();
                (state.inflight_total, state.last_activity.elapsed())
            };
            if inflight == 0 && quiet >= idle {
                break;
            }
            if Instant::now() >= deadline {
                // Known cost, documented: a long streamed reply can still be cut
                // off here, and that is an exit code 2.
                truncated = inflight > 0;
                if truncated {
                    log::warn(
                        "kernel",
                        &format!(
                            "drain budget of {} ms expired with {inflight} call(s) in flight",
                            kernel.drain_ms
                        ),
                    );
                }
                break;
            }
            tokio::time::sleep(POLL).await;
        }

        for id in self.ids() {
            self.send_shutdown(&id, reason, None);
        }
        self.wait_until_gone().await;
        let killed = self.force_kill_remaining().await;
        if killed > 0 || truncated { 2 } else { 0 }
    }

    pub(super) async fn on_closed(self: Arc<Self>, plugin: &str) {
        let shared = {
            let state = self.state.lock().unwrap();
            matches!(state.plugins.get(plugin), Some(instance) if instance.link.is_shared())
        };
        let detail = if shared {
            // The host reported the exit itself; there is no child to wait on.
            let state = self.state.lock().unwrap();
            state
                .plugins
                .get(plugin)
                .and_then(|instance| instance.link.exit_detail())
                .unwrap_or_else(
                    || json!({ "plugin": plugin, "exit_code": null, "signal": null, "host": true }),
                )
        } else {
            // `wait` can yield, so the child is taken out of the lock first.
            let child = {
                let mut state = self.state.lock().unwrap();
                state
                    .plugins
                    .get_mut(plugin)
                    .and_then(|i| match &mut i.link {
                        Link::Process(process) => process.child.take(),
                        Link::Shared(_) => None,
                    })
            };
            let mut child = child;
            let status = match child.as_mut() {
                Some(inner) => inner.wait().await.ok(),
                None => None,
            };
            {
                let mut state = self.state.lock().unwrap();
                if let Some(instance) = state.plugins.get_mut(plugin) {
                    if let Link::Process(process) = &mut instance.link {
                        process.child = child;
                    }
                }
            }
            process::exit_payload(plugin, status)
        };

        let (expected, check_mode, orphans, failed, trigger) = {
            let mut state = self.state.lock().unwrap();
            state.bus.remove_plugin(plugin);
            let check_mode = state.check_mode;
            let mut expected = true;
            let mut failed = Vec::new();
            let mut trigger = None;
            if let Some(instance) = state.plugins.get_mut(plugin) {
                expected = instance.shutting_down;
                trigger = instance.stop_trigger;
                instance.gone = Some(detail.clone());
                instance.inflight = 0;
                failed.extend(std::mem::take(&mut instance.waiting).into_values());
            }
            let orphans: Vec<String> = state
                .streams
                .iter()
                .filter(|(_, stream)| stream.provider == plugin)
                .map(|(id, _)| id.clone())
                .collect();
            let as_caller: Vec<String> = state
                .streams
                .iter()
                .filter(|(_, stream)| stream.caller == plugin)
                .map(|(id, _)| id.clone())
                .collect();
            for id in &as_caller {
                state.streams.remove(id);
                state.upstream.retain(|_, sid| sid != id);
            }
            state.inflight_total = state.plugins.values().map(|i| i.inflight).sum();
            (expected, check_mode, orphans, failed, trigger)
        };

        for tx in failed {
            let _ = tx.send(Err(process::gone(plugin, &detail)));
        }
        for id in &orphans {
            self.terminate_stream(id, Some(process::gone(plugin, &detail)));
        }

        if check_mode {
            return;
        }
        if !expected {
            log::warn(
                "kernel",
                &format!("plugin={plugin} exited unexpectedly: {detail}"),
            );
            self.publish_event(
                "kernel.plugin.degraded",
                json!({
                    "plugin": plugin,
                    "code": codes::PROVIDER_UNAVAILABLE,
                    "signal": detail["signal"],
                    "message": "plugin exited without a shutdown request",
                }),
                128,
            );
        }
        let mut payload = json!({
            "plugin": plugin,
            "reason": if expected { "shutdown" } else { "crash" },
        });
        if expected {
            if let Some(trigger) = trigger {
                payload["trigger"] = json!(trigger);
            }
        }
        let size = payload.to_string().len();
        self.publish_event("kernel.plugin.stopped", payload, size);
    }
}
