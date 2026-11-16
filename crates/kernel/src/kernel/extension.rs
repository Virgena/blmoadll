//! Supervision of the shared extension host.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use loader::Config;
use logger as log;
use protocol as proto;
use protocol::{RpcError, codes};

use crate::shared::{self, SharedHost};

use super::{Kernel, Link};

impl Kernel {
    /// Marks a plugin unavailable without a lifecycle of its own: the host
    /// refused to load it, or it never came back. Its channel, if any, is
    /// dropped so nothing waits on it.
    pub(super) fn mark_gone(&self, id: &str, detail: Value) {
        let mut state = self.state.lock().unwrap();
        if let Some(instance) = state.plugins.get_mut(id) {
            instance.link.force_kill();
            instance.gone = Some(detail);
            instance.inflight = 0;
            instance.waiting.clear();
        }
    }

    pub(super) fn hosted_ids(&self) -> Vec<String> {
        let state = self.state.lock().unwrap();
        state
            .plugins
            .iter()
            .filter(|(_, instance)| instance.link.is_shared())
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Counts one strike against a plugin and reports whether that quarantines
    /// it. Two strikes are enough; the record never reaches disk.
    pub(super) fn strike(&self, plugin: &str) -> bool {
        let mut state = self.state.lock().unwrap();
        let count = state.host_strikes.entry(plugin.to_string()).or_insert(0);
        *count += 1;
        if *count >= 2 {
            state.host_quarantined.insert(plugin.to_string());
            true
        } else {
            false
        }
    }

    /// One restart inside the current window, or `false` when the budget is
    /// spent. The counter resets when the window has passed.
    pub(super) fn take_restart(&self) -> (usize, bool) {
        let limits = self.cfg();
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        let expired = state
            .host_window
            .map(|start| {
                now.duration_since(start) > Duration::from_millis(limits.host_restart_window_ms)
            })
            .unwrap_or(true);
        if expired {
            state.host_window = Some(now);
            state.host_restarts = 0;
        }
        if state.host_restarts >= limits.host_restarts {
            (state.host_restarts, false)
        } else {
            state.host_restarts += 1;
            (state.host_restarts, true)
        }
    }

    pub(super) fn publish_status(
        &self,
        state: &str,
        ready: usize,
        total: usize,
        plugin: Option<&str>,
    ) {
        let mut payload = json!({ "state": state, "ready": ready, "total": total });
        if let Some(plugin) = plugin {
            payload["plugin"] = json!(plugin);
        }
        self.state.lock().unwrap().host_status = payload.clone();
        let size = payload.to_string().len();
        self.publish_event("kernel.host.status", payload, size);
    }

    /// Watches the extension host for the whole life of the kernel.
    pub(super) fn supervise(self: Arc<Self>) {
        let host = self.state.lock().unwrap().extension.clone();
        let Some(host) = host else { return };
        {
            // A host that stops answering is killed, which turns a hang into the
            // crash the supervisor already knows how to handle.
            let host = host.clone();
            let kernel = self.clone();
            tokio::spawn(async move {
                let limits = kernel.cfg();
                let interval = Duration::from_millis(limits.host_ping_ms.max(10));
                let timeout = (limits.host_ping_ms.saturating_mul(4)).max(1_000);
                loop {
                    tokio::time::sleep(interval).await;
                    if kernel.is_stopping() || kernel.any_shutting_down() {
                        return;
                    }
                    if !host.ping(timeout).await {
                        log::error("kernel", "the extension host stopped answering; killing it");
                        host.shutdown().await;
                        return;
                    }
                }
            });
        }
        tokio::spawn(async move {
            let mut died = host.died();
            while died.changed().await.is_ok() {
                let death = *died.borrow();
                let Some(death) = death else { continue };
                let offender = host.last_loading().or_else(|| host.last_crash());
                self.clone().on_host_death(death, offender).await;
                return;
            }
        });
    }

    pub(super) fn any_shutting_down(&self) -> bool {
        self.state
            .lock()
            .unwrap()
            .plugins
            .values()
            .any(|instance| instance.shutting_down)
    }

    pub(super) async fn on_host_death(
        self: Arc<Self>,
        death: shared::HostDeath,
        offender: Option<String>,
    ) {
        if self.is_stopping() {
            return;
        }
        log::error(
            "kernel",
            &format!(
                "the extension host exited (code {:?}, signal {:?})",
                death.exit_code, death.signal
            ),
        );
        let hosted = self.hosted_ids();
        self.publish_event(
            "kernel.host.exited",
            json!({
                "exit_code": death.exit_code,
                "signal": death.signal,
                "plugin": offender,
                "total": hosted.len(),
            }),
            160,
        );
        // The reader closed every member already; let the lifecycle code finish
        // before a new member is joined under the same id.
        for id in &hosted {
            self.await_gone(id, 2_000).await;
        }

        let quarantined = match &offender {
            Some(plugin) if self.strike(plugin) => true,
            _ => false,
        };
        let (restarts, allowed) = self.take_restart();
        if !allowed {
            log::error(
                "kernel",
                "the extension host restarted too often; the hosted plugins stay down",
            );
            self.publish_status("failed", 0, hosted.len(), offender.as_deref());
            return;
        }
        let fresh = self.state.lock().unwrap().config.clone();
        match self.clone().restart_host(&fresh, &hosted).await {
            Ok(ready) => {
                if quarantined {
                    self.publish_event(
                        "kernel.host.quarantined",
                        json!({ "plugin": offender, "ready": ready, "total": hosted.len() }),
                        160,
                    );
                }
                self.publish_event(
                    "kernel.host.restarted",
                    json!({ "ready": ready, "total": hosted.len(), "restarts": restarts }),
                    128,
                );
                let state = if ready == hosted.len() {
                    "ready"
                } else {
                    "recovering"
                };
                self.publish_status(state, ready, hosted.len(), offender.as_deref());
            }
            Err(error) => {
                log::error(
                    "kernel",
                    &format!("the extension host did not restart: {}", error.message),
                );
                self.publish_status("failed", 0, hosted.len(), offender.as_deref());
            }
        }
    }

    pub(super) async fn restart_host(
        self: Arc<Self>,
        fresh: &Config,
        hosted: &[String],
    ) -> Result<usize, RpcError> {
        let spec = fresh
            .host
            .as_ref()
            .ok_or_else(|| RpcError::new(codes::INVALID_CONFIG, "no kernel.host to restart"))?;
        let host = SharedHost::spawn(spec, &fresh.limits).map_err(|error| {
            RpcError::new(
                codes::INVALID_CONFIG,
                format!("cannot start kernel.host: {error}"),
            )
        })?;
        self.state.lock().unwrap().extension = Some(host);
        let quarantined = self.state.lock().unwrap().host_quarantined.clone();
        let ids: Vec<String> = hosted
            .iter()
            .filter(|id| !quarantined.contains(*id) && fresh.plugins.contains_key(*id))
            .cloned()
            .collect();
        self.clone()
            .bring_up(&ids, fresh, &[], proto::trigger::HOST)
            .await?;
        self.clone().settle(fresh, &[], proto::trigger::HOST).await;
        let ready = {
            let state = self.state.lock().unwrap();
            ids.iter()
                .filter(|id| {
                    state
                        .plugins
                        .get(*id)
                        .is_some_and(|instance| instance.started && instance.gone.is_none())
                })
                .count()
        };
        self.clone().supervise();
        Ok(ready)
    }

    pub(super) async fn shutdown_extension(&self) {
        let host = self.state.lock().unwrap().extension.take();
        if let Some(host) = host {
            host.shutdown().await;
        }
    }

    /// Loads every shared member's module, concurrently, and reports the ones
    /// that failed by plugin id. Loading is per plugin: one broken module does
    /// not stop the others from being asked.
    pub(super) async fn load_shared(
        self: &Arc<Self>,
        ids: &[String],
    ) -> BTreeMap<String, RpcError> {
        let mut set = tokio::task::JoinSet::new();
        for id in ids {
            let wanted = {
                let state = self.state.lock().unwrap();
                let instance = match state.plugins.get(id) {
                    Some(instance) => instance,
                    None => continue,
                };
                let host = match &instance.link {
                    Link::Shared(member) => member.host.clone(),
                    Link::Process(_) => continue,
                };
                let entry = instance.cfg.args.first().cloned().unwrap_or_default();
                let timeout = instance.cfg.timeouts.initialize(&state.config.limits);
                (host, entry, timeout)
            };
            let plugin = id.clone();
            set.spawn(async move {
                let outcome = wanted.0.load(&plugin, &wanted.1, wanted.2).await;
                (plugin, outcome)
            });
        }
        let mut failures = BTreeMap::new();
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((id, Err(error))) => {
                    log::warn(
                        "host",
                        &format!("plugin={id} failed to load: {}", error.message),
                    );
                    failures.insert(id, error);
                }
                Ok((_, Ok(()))) => {}
                Err(error) => log::warn("host", &format!("a load task failed: {error}")),
            }
        }
        failures
    }
}
