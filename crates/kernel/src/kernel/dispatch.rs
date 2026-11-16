//! Wire-protocol dispatch into the capability router.

use std::sync::Arc;

use serde_json::{Value, json};

use protocol as proto;
use protocol::{Incoming, RpcError, codes, method};

use crate::process::Frames;

use super::Kernel;

impl Kernel {
    // -------------------------------------------------------------- dispatch

    pub(super) fn dispatch(self: Arc<Self>, id: String, mut frames: Frames) {
        tokio::spawn(async move {
            while let Some(incoming) = frames.rx.recv().await {
                self.touch();
                match incoming {
                    Incoming::Request {
                        id: call_id,
                        method,
                        params,
                    } => {
                        let plugin = id.clone();
                        if method == method::KERNEL_PUBLISH {
                            // An event's meaning is its position in the sequence, and a
                            // spawn is scheduled by the runtime, not by the sender: two
                            // broadcasts from one plugin would race and could arrive
                            // inverted. The handler only queues frames, so it runs here,
                            // in the order the reader saw them.
                            self.clone()
                                .on_request(plugin, call_id, method, params)
                                .await;
                            continue;
                        }
                        let kernel = self.clone();
                        // Never block the reader: a plugin awaiting one call must
                        // still be able to receive the answer to another.
                        tokio::spawn(async move {
                            kernel.on_request(plugin, call_id, method, params).await
                        });
                    }
                    Incoming::Notification { method, params } => {
                        self.on_notification(&id, &method, &params)
                    }
                    Incoming::Response {
                        id: call_id,
                        result,
                    } => self.resolve(&id, &call_id, Ok(result)),
                    Incoming::ErrorResponse { id: call_id, error } => {
                        self.resolve(&id, &call_id, Err(error))
                    }
                }
            }
            let _ = frames.closed.await;
            self.clone().on_closed(&id).await;
        });
    }

    pub(super) fn resolve(&self, plugin: &str, id: &Value, outcome: Result<Value, RpcError>) {
        let Some(numeric) = id.as_u64() else { return };
        let mut state = self.state.lock().unwrap();
        // A streaming provider names its own stream id in this reply. Wire the
        // mapping up here, synchronously, before the waiting task can be woken:
        // otherwise the very next chunk on this pipe could arrive orphaned.
        if let Ok(result) = &outcome {
            if let Some(caller_sid) = state.stream_calls.remove(&(plugin.to_string(), numeric)) {
                if let Some(provider_sid) = result.get("stream_id").and_then(Value::as_str) {
                    state
                        .upstream
                        .insert((plugin.to_string(), provider_sid.to_string()), caller_sid);
                }
            }
        }
        if let Some(instance) = state.plugins.get_mut(plugin) {
            if let Some(tx) = instance.waiting.remove(&numeric) {
                let _ = tx.send(outcome);
            }
        }
    }

    pub(super) async fn on_request(
        self: Arc<Self>,
        plugin: String,
        id: Value,
        name: String,
        params: Value,
    ) {
        // The host control plane is the kernel's, never a plugin's: a plugin
        // that could load or kill its siblings would own the whole set.
        if name.starts_with("$/host/") {
            self.reply(
                &plugin,
                id,
                Err(RpcError::new(
                    codes::METHOD_NOT_FOUND,
                    format!("{name} is the kernel's host control plane"),
                )),
            );
            return;
        }
        match name.as_str() {
            method::KERNEL_INVOKE => self.plugin_invoke(&plugin, id, params).await,
            method::KERNEL_PUBLISH => {
                let outcome = self.publish(&params);
                self.reply(&plugin, id, outcome);
            }
            method::KERNEL_SUBSCRIBE => {
                let outcome = self.subscribe_as(&plugin, &params);
                self.reply(&plugin, id, outcome);
            }
            method::KERNEL_UNSUBSCRIBE => {
                let outcome = self.unsubscribe_as(&params);
                self.reply(&plugin, id, outcome);
            }
            method::KERNEL_ATTACH => {
                let outcome = self.attach(&plugin, &params);
                self.reply(&plugin, id, outcome);
            }
            method::KERNEL_DETACH => {
                let outcome = self.detach(&plugin, &params);
                self.reply(&plugin, id, outcome);
            }
            method::KERNEL_WRITE => {
                let outcome = self.write(&params);
                self.reply(&plugin, id, outcome);
            }
            method::KERNEL_SHUTDOWN => {
                // Answer first: the caller is waiting on this very reply.
                self.reply(&plugin, id, Ok(json!({})));
                let _ = self.shutdown_tx.send(proto::reason::UI_QUIT);
            }
            other => self.reply(
                &plugin,
                id,
                Err(RpcError::new(
                    codes::METHOD_NOT_FOUND,
                    format!("unknown method {other}"),
                )),
            ),
        }
    }

    pub(super) fn on_notification(&self, plugin: &str, name: &str, params: &Value) {
        match name {
            method::STREAM_CHUNK => self.on_provider_chunk(plugin, params),
            method::STREAM_ERROR => self.on_provider_error(plugin, params),
            method::CANCEL => self.on_cancel(plugin, params),
            method::KERNEL_LOG => self.on_log(plugin, params),
            _ => {}
        }
    }
}
