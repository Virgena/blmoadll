//! The embedder-facing host queue and Rust API.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use serde_json::{Value, json};

use loader::to_json;
use protocol as proto;
use protocol::{HOST, RpcError, codes};

use super::{Host, Kernel, State};

impl Host {
    /// Waits for the next notification. `None` means the kernel is gone.
    pub async fn recv(&mut self) -> Option<Value> {
        let value = self.rx.recv().await?;
        let size = value.to_string().len();
        let queued = self.bytes.load(Ordering::Relaxed);
        self.bytes
            .store(queued.saturating_sub(size), Ordering::Relaxed);
        Some(value)
    }

    /// What the embedder has not read yet.
    pub fn queued_bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
}

impl Kernel {
    /// The routing table as `start` hands it to a plugin: capability id ->
    /// `{plugin}`. A host has no snapshot of its own, so this is how it
    /// learns what exists before any event arrives.
    pub fn capabilities(&self) -> Value {
        to_json(&self.state.lock().unwrap().table)
    }

    /// Takes the embedder's end. `None` after the first call.
    pub fn host(&self) -> Option<Host> {
        self.host.lock().unwrap().take()
    }

    /// Calls a capability on the embedder's behalf. The kernel writes
    /// `meta.caller = "host"`; the reply is the provider's business result.
    pub async fn invoke(
        self: &Arc<Self>,
        capability: &str,
        method_name: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        self.host_invoke(capability, method_name, params, false)
            .await
    }

    /// Same, with `stream`. The reply is the provider's `{stream_id}` and the
    /// chunks arrive on `Host::recv`, exactly as they would at a plugin's pipe.
    pub async fn invoke_stream(
        self: &Arc<Self>,
        capability: &str,
        method_name: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        self.host_invoke(capability, method_name, params, true)
            .await
    }

    /// Subscribes the embedder to event topics, exactly like a plugin would.
    pub fn subscribe(&self, patterns: &[String], replay: bool) -> Result<String, RpcError> {
        let reply = self.subscribe_as(HOST, &json!({ "patterns": patterns }))?;
        if replay {
            self.announce_running();
        }
        Ok(reply["subscription_id"]
            .as_str()
            .unwrap_or_default()
            .to_string())
    }

    pub(super) fn announce_running(&self) {
        let live: Vec<Value> = {
            let state = self.state.lock().unwrap();
            state
                .plugins
                .iter()
                .filter(|(_, instance)| instance.started && instance.gone.is_none())
                .map(|(id, instance)| {
                    json!({
                        "plugin": id,
                        "pid": instance.link.pid(),
                        "trigger": instance.start_trigger,
                        "host": instance.link.is_shared(),
                        "cwd": instance.cfg.cwd.display().to_string(),
                        "command": instance.cfg.command.display().to_string(),
                        "args": instance.cfg.args,
                    })
                })
                .collect()
        };
        for payload in live {
            let size = payload.to_string().len();
            self.publish_event("kernel.plugin.started", payload, size);
        }
        let waiting: Vec<Value> = {
            let state = self.state.lock().unwrap();
            state
                .blocked
                .iter()
                .map(|(id, entry)| {
                    json!({ "plugin": id, "missing": entry.missing, "trigger": entry.trigger })
                })
                .collect()
        };
        for payload in waiting {
            let size = payload.to_string().len();
            self.publish_event("kernel.plugin.blocked", payload, size);
        }
    }

    pub fn unsubscribe(&self, subscription_id: &str) -> Result<(), RpcError> {
        self.unsubscribe_as(&json!({ "subscription_id": subscription_id }))
            .map(|_| ())
    }

    /// The host has no instance view: it routes through the kernel's own table.
    pub(super) async fn host_invoke(
        self: &Arc<Self>,
        capability: &str,
        method_name: &str,
        params: Value,
        stream: bool,
    ) -> Result<Value, RpcError> {
        let provider = {
            let state = self.state.lock().unwrap();
            match state.table.get(capability) {
                Some(route) => route.plugin.clone(),
                None => {
                    return Err(RpcError::new(
                        codes::UNKNOWN_CAPABILITY,
                        format!("no provider is configured for `{capability}`"),
                    ));
                }
            }
        };
        if let Some(error) = self.availability(&provider) {
            return Err(error);
        }
        let admitted = {
            let mut state = self.state.lock().unwrap();
            let limits = state.config.limits.clone();
            let full = state.host_inflight >= limits.max_inflight
                || state.inflight_total >= limits.max_inflight_total;
            if !full {
                state.host_inflight += 1;
                state.inflight_total += 1;
            }
            !full
        };
        if !admitted {
            return Err(RpcError::new(
                codes::OVERLOADED,
                "the host is at its in-flight limit",
            ));
        }
        let request_id = {
            let mut state = self.state.lock().unwrap();
            let n = state.next_host_call;
            state.next_host_call += 1;
            format!("host-{n}")
        };
        let outcome = if stream {
            let sid = self.start_stream(
                HOST,
                &provider,
                capability,
                method_name,
                params,
                &request_id,
                None,
            );
            Ok(json!({ "stream_id": sid }))
        } else {
            self.forward(
                HOST,
                &request_id,
                &provider,
                capability,
                method_name,
                params,
                None,
                None,
            )
            .await
        };
        let mut state = self.state.lock().unwrap();
        state.host_inflight = state.host_inflight.saturating_sub(1);
        state.inflight_total = state.inflight_total.saturating_sub(1);
        outcome
    }

    /// One value to whoever `caller` names: a plugin's pipe, or the host queue.
    /// `false` means the host queue is full, that is, the frame was shed.
    pub(super) fn deliver(state: &State, caller: &str, frame: &Value) -> bool {
        if caller == HOST {
            return state.host.push(frame);
        }
        if let Some(instance) = state.plugins.get(caller) {
            instance.sink().send(frame);
        }
        true
    }
    /// Runs the unified shutdown flow, exactly as a plugin's `kernel.shutdown`
    /// would. The embedder is the UI as far as a plugin can tell, hence `ui_quit`.
    pub fn shutdown(&self) {
        self.shutdown_with(proto::reason::UI_QUIT);
    }

    /// The same flow, with the reason the plugins will be told. The vocabulary
    /// lives at the protocol surface (`reason::*`), not here: an embedder that
    /// only ever says `ui_quit` calls `shutdown`.
    pub fn shutdown_with(&self, reason: &'static str) {
        let _ = self.shutdown_tx.send(reason);
    }

    pub async fn restart(
        self: &Arc<Self>,
        plugin: &str,
        trigger: &'static str,
    ) -> Result<(), RpcError> {
        self.clone().restart_plugin(plugin, trigger).await
    }

    /// Re-reads the config file and applies added, changed and removed rows,
    /// rolling back a rejected change instead of leaving the old row stopped.
    pub async fn reload_now(self: &Arc<Self>) -> Result<(), RpcError> {
        self.clone().reload().await
    }

    /// The embedder gives up one of its own streams or calls. The params are the
    /// wire shape (7.6): `{stream_id}` or `{request_id}`. Cancellation is
    /// cooperative and silent - the kernel stops forwarding and tells the
    /// provider, and the caller gets no terminal frame. An id nobody knows is a
    /// no-op, so cancelling twice is harmless.
    pub fn cancel(&self, params: &Value) {
        self.on_cancel(HOST, params);
    }
}
