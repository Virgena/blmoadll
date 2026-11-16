//! Capability calls: admission, forwarding and streaming.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::oneshot;

use protocol as proto;
use protocol::{RpcError, codes, method};

use crate::process;

use super::{Kernel, StreamState, str_field};

impl Kernel {
    // ---------------------------------------------------------------- calls

    pub(super) fn send_request(
        &self,
        plugin: &str,
        name: &str,
        params: Value,
    ) -> Option<(u64, oneshot::Receiver<Result<Value, RpcError>>)> {
        let mut state = self.state.lock().unwrap();
        let instance = state.plugins.get_mut(plugin)?;
        let id = instance.next_id;
        instance.next_id += 1;
        let (tx, rx) = oneshot::channel();
        instance.waiting.insert(id, tx);
        let frame = proto::request(id, name, params);
        instance.sink().send(&frame);
        Some((id, rx))
    }

    pub(super) async fn call(
        &self,
        plugin: &str,
        name: &str,
        params: Value,
        timeout_ms: u64,
    ) -> Result<Value, RpcError> {
        let Some((id, rx)) = self.send_request(plugin, name, params) else {
            return Err(process::gone(plugin, &json!({ "plugin": plugin })));
        };
        match tokio::time::timeout(Duration::from_millis(timeout_ms), rx).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => Err(RpcError::new(
                codes::INTERNAL_ERROR,
                "kernel dropped the response",
            )),
            Err(_) => {
                self.cancel_provider(plugin, id);
                Err(RpcError::new(
                    codes::REQUEST_TIMEOUT,
                    format!("{name} timed out"),
                ))
            }
        }
    }

    pub(super) fn cancel_provider(&self, plugin: &str, request_id: u64) {
        let frame = proto::notify(method::CANCEL, json!({ "request_id": request_id }));
        let mut state = self.state.lock().unwrap();
        if let Some(instance) = state.plugins.get_mut(plugin) {
            instance.waiting.remove(&request_id);
        }
        if let Some(instance) = state.plugins.get(plugin) {
            instance.sink().send(&frame);
        }
    }

    /// Admission control, then the call itself.
    pub(super) async fn plugin_invoke(self: &Arc<Self>, plugin: &str, id: Value, params: Value) {
        let kernel = self.cfg();
        let admitted = {
            let mut state = self.state.lock().unwrap();
            let limit = state
                .plugins
                .get(plugin)
                .map(|instance| instance.cfg.timeouts.max_inflight(&state.config.limits))
                .unwrap_or(kernel.max_inflight);
            let mine = state.plugins.get(plugin).map(|i| i.inflight).unwrap_or(0);
            if mine >= limit || state.inflight_total >= kernel.max_inflight_total {
                false
            } else {
                if let Some(instance) = state.plugins.get_mut(plugin) {
                    instance.inflight += 1;
                }
                state.inflight_total += 1;
                true
            }
        };
        if !admitted {
            let message =
                format!("`{plugin}` already has as many calls in flight as it is allowed");
            return self.reply(plugin, id, Err(RpcError::new(codes::OVERLOADED, message)));
        }
        self.plugin_invoke_inner(plugin, id, params).await;
        let mut state = self.state.lock().unwrap();
        if let Some(instance) = state.plugins.get_mut(plugin) {
            instance.inflight = instance.inflight.saturating_sub(1);
        }
        state.inflight_total = state.inflight_total.saturating_sub(1);
    }

    pub(super) async fn plugin_invoke_inner(
        self: &Arc<Self>,
        plugin: &str,
        id: Value,
        params: Value,
    ) {
        let meta = params.get("meta").cloned().unwrap_or_else(|| json!({}));
        // Outbound calls must name their own request_id, or the caller could
        // never cancel them.
        let Some(request_id) = meta
            .get("request_id")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return self.reply(
                plugin,
                id,
                Err(RpcError::new(
                    codes::INVALID_PARAMS,
                    "meta.request_id is required",
                )),
            );
        };
        let capability = str_field(&params, "capability");
        let method_name = str_field(&params, "method");
        let inner = params.get("params").cloned().unwrap_or(Value::Null);
        let stream = meta.get("stream").and_then(Value::as_bool).unwrap_or(false);
        let timeout = meta.get("timeout_ms").and_then(Value::as_u64);

        // One snapshot per call: a call never sees half of one table.
        let route = {
            let state = self.state.lock().unwrap();
            state
                .plugins
                .get(plugin)
                .and_then(|i| i.view.get(&capability).cloned())
        };
        let Some(route) = route else {
            return self.reply(
                plugin,
                id,
                Err(RpcError::new(
                    codes::UNKNOWN_CAPABILITY,
                    format!("no provider is configured for `{capability}`"),
                )),
            );
        };
        let provider = route.plugin;
        if let Some(error) = self.availability(&provider) {
            return self.reply(plugin, id, Err(error));
        }

        if !stream {
            let outcome = self
                .forward(
                    plugin,
                    &request_id,
                    &provider,
                    &capability,
                    &method_name,
                    inner,
                    None,
                    timeout,
                )
                .await;
            return self.reply(plugin, id, outcome);
        }

        let caller_sid = self.start_stream(
            plugin,
            &provider,
            &capability,
            &method_name,
            inner,
            &request_id,
            timeout,
        );
        self.reply(plugin, id, Ok(json!({ "stream_id": caller_sid })));
    }

    /// Registers a caller-side stream, then fires the provider's call in the
    /// background. Shared by plugin callers and the embedder: only the caller
    /// label and the destination queue differ.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_stream(
        self: &Arc<Self>,
        caller: &str,
        provider: &str,
        capability: &str,
        method_name: &str,
        params: Value,
        caller_request_id: &str,
        timeout: Option<u64>,
    ) -> String {
        let caller_sid = {
            let mut state = self.state.lock().unwrap();
            let n = state.next_stream;
            state.next_stream += 1;
            format!("f-{n}")
        };
        let timeout_ms = timeout.unwrap_or_else(|| self.provider_timeout(provider));
        {
            let mut state = self.state.lock().unwrap();
            state.streams.insert(
                caller_sid.clone(),
                StreamState {
                    caller: caller.to_string(),
                    provider: provider.to_string(),
                    provider_request_id: 0,
                    seq: 0,
                    dead: false,
                    last: Instant::now(),
                    pending: Vec::new(),
                    pending_bytes: 0,
                },
            );
        }
        let kernel = self.clone();
        let sid = caller_sid.clone();
        let caller = caller.to_string();
        let provider = provider.to_string();
        let capability = capability.to_string();
        let method_name = method_name.to_string();
        let request_id = caller_request_id.to_string();
        tokio::spawn(async move {
            let outcome = kernel
                .forward(
                    &caller,
                    &request_id,
                    &provider,
                    &capability,
                    &method_name,
                    params,
                    Some(&sid),
                    Some(timeout_ms),
                )
                .await;
            match outcome {
                Ok(result) if result.get("stream_id").is_some() => {}
                Ok(_) => kernel.stream_error(
                    &sid,
                    &RpcError::new(
                        codes::INVALID_PARAMS,
                        "provider answered a stream request without a stream_id",
                    ),
                ),
                Err(error) => kernel.stream_error(&sid, &error),
            }
        });
        caller_sid
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn forward(
        &self,
        caller: &str,
        caller_request_id: &str,
        provider: &str,
        capability: &str,
        method_name: &str,
        params: Value,
        stream_sid: Option<&str>,
        timeout: Option<u64>,
    ) -> Result<Value, RpcError> {
        let timeout_ms = timeout.unwrap_or_else(|| self.provider_timeout(provider));
        let registration = {
            let requested = params.get("capability").and_then(Value::as_str);
            let state = self.state.lock().unwrap();
            requested.and_then(|requested| {
                state.plugins.get(caller).and_then(|instance| {
                    instance
                        .decl
                        .registrations
                        .iter()
                        .find(|registration| {
                            registration.service == capability
                                && registration.capability == requested
                        })
                        .cloned()
                })
            })
        };
        let (provider_request_id, rx) = {
            let mut state = self.state.lock().unwrap();
            let Some(instance) = state.plugins.get_mut(provider) else {
                return Err(process::gone(provider, &json!({ "plugin": provider })));
            };
            if let Some(detail) = instance.gone.clone() {
                return Err(process::gone(provider, &detail));
            }
            if !instance.started {
                return Err(RpcError::new(
                    codes::NOT_STARTED,
                    format!("`{provider}` has not started"),
                ));
            }
            let id = instance.next_id;
            instance.next_id += 1;
            let (tx, rx) = oneshot::channel();
            instance.waiting.insert(id, tx);
            let mut meta = json!({
                "caller": caller,
                // Only the kernel's own fields are written here; the caller's
                // request identity and stream flag remain kernel-controlled.
                "request_id": id,
                "timeout_ms": timeout_ms,
                "stream": stream_sid.is_some(),
            });
            if let Some(registration) = &registration {
                meta["authorized_registration"] = json!({
                    "service": registration.service,
                    "capability": registration.capability,
                });
            }
            let frame = proto::request(
                id,
                method::INVOKE,
                json!({
                    "capability": capability,
                    "method": method_name,
                    "params": params,
                    "meta": meta,
                }),
            );
            instance.sink().send(&frame);
            state.calls.insert(
                (caller.to_string(), caller_request_id.to_string()),
                (provider.to_string(), id),
            );
            if let Some(sid) = stream_sid {
                state
                    .stream_calls
                    .insert((provider.to_string(), id), sid.to_string());
                if let Some(stream) = state.streams.get_mut(sid) {
                    stream.provider_request_id = id;
                }
            }
            (id, rx)
        };

        let outcome = match tokio::time::timeout(Duration::from_millis(timeout_ms), rx).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => Err(RpcError::new(
                codes::INTERNAL_ERROR,
                "kernel dropped the response",
            )),
            Err(_) => {
                self.cancel_provider(provider, provider_request_id);
                Err(RpcError::new(
                    codes::REQUEST_TIMEOUT,
                    format!("`{capability}/{method_name}` timed out"),
                ))
            }
        };
        {
            let mut state = self.state.lock().unwrap();
            state
                .calls
                .remove(&(caller.to_string(), caller_request_id.to_string()));
            state
                .stream_calls
                .remove(&(provider.to_string(), provider_request_id));
        }
        outcome
    }
}
