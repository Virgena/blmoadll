//! Stream forwarding, backpressure, idle sweeps and cancellation.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use logger as log;
use protocol as proto;
use protocol::{HOST, RpcError, codes, method};

use super::{Kernel, State};

impl Kernel {
    // -------------------------------------------------------------- streams

    /// True when this plugin is above a watermark, so a chunk must be held back
    /// rather than queued. Applies to every streaming consumer, not only the
    /// one that attached stdout.
    pub(super) fn blocked(state: &State, plugin: &str, high: usize) -> bool {
        if plugin == HOST {
            return state.host.queued_bytes() >= high;
        }
        match state.plugins.get(plugin) {
            Some(instance) => {
                instance.sink().queued_bytes() >= high
                    || (state.io.stdout_owner.as_deref() == Some(plugin)
                        && state.stdout.queued_bytes() >= high)
            }
            None => false,
        }
    }

    pub(super) fn on_provider_chunk(&self, provider: &str, params: &Value) {
        let Some(provider_sid) = params
            .get("stream_id")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return;
        };
        let done = params.get("done").and_then(Value::as_bool).unwrap_or(false);
        let data = params.get("data").cloned().unwrap_or(Value::Null);
        if done && !data.is_null() {
            log::warn(
                "kernel",
                &format!(
                    "plugin={provider} ended stream {provider_sid} with a payload; the terminal chunk carries null"
                ),
            );
        }
        let caller_sid = {
            let mut state = self.state.lock().unwrap();
            let key = (provider.to_string(), provider_sid.clone());
            let sid = state.upstream.get(&key).cloned();
            if done {
                state.upstream.remove(&key);
            }
            sid
        };
        let Some(caller_sid) = caller_sid else {
            log::warn(
                "kernel",
                &format!("plugin={provider} sent a chunk for unknown stream {provider_sid}"),
            );
            return;
        };
        self.push_chunk(&caller_sid, data, done);
    }

    pub(super) fn on_provider_error(&self, provider: &str, params: &Value) {
        let Some(provider_sid) = params
            .get("stream_id")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return;
        };
        let error = RpcError {
            code: params
                .get("code")
                .and_then(Value::as_i64)
                .unwrap_or(codes::INTERNAL_ERROR),
            message: params
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("stream failed")
                .to_string(),
            data: params.get("data").cloned(),
        };
        let caller_sid = {
            let mut state = self.state.lock().unwrap();
            state.upstream.remove(&(provider.to_string(), provider_sid))
        };
        if let Some(caller_sid) = caller_sid {
            self.terminate_stream(&caller_sid, Some(error));
        }
    }

    /// Forwards one chunk, or buffers it when the caller is behind.
    pub(super) fn push_chunk(&self, caller_sid: &str, data: Value, done: bool) {
        let kernel = self.cfg();
        let mut state = self.state.lock().unwrap();
        let Some(stream) = state.streams.get_mut(caller_sid) else {
            return;
        };
        if stream.dead {
            log::debug(
                "kernel",
                &format!("dropping a late chunk for the finished stream {caller_sid}"),
            );
            return;
        }
        let seq = stream.seq;
        stream.seq += 1;
        stream.last = Instant::now();
        stream.dead = done;
        let caller = stream.caller.clone();
        let frame = proto::notify(
            method::STREAM_CHUNK,
            json!({ "stream_id": caller_sid, "seq": seq, "data": data, "done": done }),
        );

        if Self::blocked(&state, &caller, kernel.queue_high_water_bytes) {
            let size = frame.to_string().len();
            let mut overflowed = false;
            if let Some(stream) = state.streams.get_mut(caller_sid) {
                stream.pending.push(frame);
                stream.pending_bytes += size;
                overflowed = stream.pending.len() > kernel.stream_buffer_chunks
                    || stream.pending_bytes > kernel.stream_buffer_bytes;
            }
            if overflowed {
                drop(state);
                log::warn(
                    "kernel",
                    &format!("stream {caller_sid} overflowed its buffer; terminating"),
                );
                self.terminate_stream(
                    caller_sid,
                    Some(RpcError::new(codes::OVERLOADED, "stream buffer overflowed")),
                );
            }
            return;
        }
        if !Self::deliver(&state, &caller, &frame) {
            drop(state);
            log::warn(
                "kernel",
                &format!("stream {caller_sid} outran its caller; terminating"),
            );
            self.terminate_stream(
                caller_sid,
                Some(RpcError::new(codes::OVERLOADED, "the caller queue is full")),
            );
        }
    }

    /// Ends a stream, cancelling the provider and (optionally) telling the caller.
    pub(super) fn terminate_stream(&self, caller_sid: &str, error: Option<RpcError>) {
        let mut state = self.state.lock().unwrap();
        let Some(stream) = state.streams.remove(caller_sid) else {
            return;
        };
        state.upstream.retain(|_, sid| sid != caller_sid);
        state.stream_calls.retain(|(provider, id), _| {
            !(provider == &stream.provider && *id == stream.provider_request_id)
        });
        if stream.provider_request_id != 0 {
            let frame = proto::notify(
                method::CANCEL,
                json!({ "request_id": stream.provider_request_id }),
            );
            if let Some(instance) = state.plugins.get(&stream.provider) {
                instance.sink().send(&frame);
            }
        }
        if let Some(error) = error {
            let frame = proto::notify(
                method::STREAM_ERROR,
                json!({
                    "stream_id": caller_sid,
                    "code": error.code,
                    "message": error.message,
                    "data": error.data,
                }),
            );
            Self::deliver(&state, &stream.caller, &frame);
        }
    }

    pub(super) fn stream_error(&self, caller_sid: &str, error: &RpcError) {
        self.terminate_stream(caller_sid, Some(error.clone()));
    }

    /// Backpressure release and idle timeouts. ponytail: one shared ticker
    /// instead of an event per queue; the cost is up to 100 ms of latency.
    pub(super) fn sweep_streams(&self) {
        let kernel = self.cfg();
        let mut state = self.state.lock().unwrap();
        let ids: Vec<String> = state.streams.keys().cloned().collect();
        for id in ids {
            let Some(stream) = state.streams.get(&id) else {
                continue;
            };
            let caller = stream.caller.clone();
            let provider = stream.provider.clone();
            let provider_request_id = stream.provider_request_id;
            let idle_limit = state
                .plugins
                .get(&provider)
                .map(|i| i.cfg.timeouts.stream_idle(&kernel))
                .unwrap_or(kernel.stream_idle_timeout_ms);
            let idle = !stream.dead && stream.last.elapsed() > Duration::from_millis(idle_limit);
            let ready = !stream.pending.is_empty()
                && !Self::blocked(&state, &caller, kernel.queue_low_water_bytes);
            let finished = stream.dead && stream.pending.is_empty();
            let mut shed = false;

            if idle {
                drop(state);
                log::warn("kernel", &format!("stream {id} went idle; cancelling"));
                self.terminate_stream(
                    &id,
                    Some(RpcError::new(codes::REQUEST_TIMEOUT, "stream went idle")),
                );
                state = self.state.lock().unwrap();
                continue;
            }
            if ready {
                let frames: Vec<Value> = {
                    let stream = state.streams.get_mut(&id).unwrap();
                    stream.pending_bytes = 0;
                    std::mem::take(&mut stream.pending)
                };
                for frame in frames {
                    if !Self::deliver(&state, &caller, &frame) {
                        shed = true;
                        break;
                    }
                }
            }
            if shed {
                drop(state);
                log::warn(
                    "kernel",
                    &format!("stream {id} outran its caller; terminating"),
                );
                self.terminate_stream(
                    &id,
                    Some(RpcError::new(codes::OVERLOADED, "the caller queue is full")),
                );
                state = self.state.lock().unwrap();
                continue;
            }
            if finished {
                state.streams.remove(&id);
                state.stream_calls.retain(|(provider_id, request_id), _| {
                    !(provider_id == &provider && *request_id == provider_request_id)
                });
            }
        }
    }

    pub(super) fn on_cancel(&self, plugin: &str, params: &Value) {
        let target = {
            let mut state = self.state.lock().unwrap();
            if let Some(sid) = params.get("stream_id").and_then(Value::as_str) {
                state
                    .streams
                    .remove(sid)
                    .map(|stream| (stream.provider, stream.provider_request_id))
            } else if let Some(request_id) = params.get("request_id").and_then(Value::as_str) {
                state
                    .calls
                    .remove(&(plugin.to_string(), request_id.to_string()))
            } else {
                None
            }
        };
        // Cancellation is a cooperative signal: the kernel stops forwarding and
        // tells the provider, but it cannot force the provider to stop working.
        if let Some((provider, request_id)) = target {
            if request_id != 0 {
                let frame = proto::notify(method::CANCEL, json!({ "request_id": request_id }));
                self.send(&provider, &frame);
            }
        }
    }
}
