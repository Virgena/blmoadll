//! Event publication and subscription.

use serde_json::{Value, json};

use logger as log;
use protocol as proto;
use protocol::{RpcError, codes, method};

use super::{Kernel, str_field};

impl Kernel {
    // --------------------------------------------------------------- events

    pub(super) fn publish_event(&self, topic: &str, payload: Value, size: usize) {
        let limits = self.budget();
        let state = self.state.lock().unwrap();
        let (events, notices) = state.bus.deliver(topic, &payload, size, &limits);
        for delivery in events.iter().chain(notices.iter()) {
            Self::deliver(&state, &delivery.plugin, &delivery.frame);
        }
        for delivery in &events {
            if let Some(sub_id) = delivery.sub_id {
                state.bus.ack(sub_id, delivery.size);
            }
        }
    }

    pub(super) fn publish(&self, params: &Value) -> Result<Value, RpcError> {
        let topic = str_field(params, "topic");
        if topic.starts_with("kernel.") {
            return Err(RpcError {
                code: codes::INVALID_PARAMS,
                message: format!("`{topic}` is reserved for the kernel"),
                data: Some(json!({ "reason": "reserved_topic" })),
            });
        }
        let payload = params.get("payload").cloned().unwrap_or(Value::Null);
        let size = serde_json::to_string(&payload)
            .map(|text| text.len())
            .unwrap_or(0);
        let limit = self.cfg().event_payload_bytes;
        if size > limit {
            return Err(RpcError::new(
                codes::PAYLOAD_TOO_LARGE,
                format!("payload of {size} bytes exceeds event_payload_bytes ({limit})"),
            ));
        }
        self.publish_event(&topic, payload, size);
        Ok(json!({}))
    }

    pub(super) fn subscribe_as(&self, plugin: &str, params: &Value) -> Result<Value, RpcError> {
        let patterns: Vec<String> = params
            .get("patterns")
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        if patterns.is_empty() {
            return Err(RpcError::new(
                codes::INVALID_PARAMS,
                "patterns must not be empty",
            ));
        }
        let id = self
            .state
            .lock()
            .unwrap()
            .bus
            .subscribe(plugin, patterns.clone());
        let replay = params
            .get("replay")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        // A plugin that restarts with the host missed the status changes that
        // brought it back; one current frame is the whole state, not a log.
        if replay
            && patterns
                .iter()
                .any(|pattern| crate::events::matches_topic(pattern, "kernel.host.status"))
        {
            let payload = self.state.lock().unwrap().host_status.clone();
            let frame = proto::notify(
                method::EVENT,
                json!({ "topic": "kernel.host.status", "seq": 0, "payload": payload }),
            );
            self.send(plugin, &frame);
        }
        Ok(json!({ "subscription_id": format!("sub-{id}") }))
    }

    pub(super) fn unsubscribe_as(&self, params: &Value) -> Result<Value, RpcError> {
        let raw = str_field(params, "subscription_id");
        let id: u64 = raw
            .strip_prefix("sub-")
            .unwrap_or(&raw)
            .parse()
            .map_err(|_| {
                RpcError::new(
                    codes::INVALID_PARAMS,
                    format!("bad subscription_id {raw:?}"),
                )
            })?;
        if self.state.lock().unwrap().bus.unsubscribe(id) {
            Ok(json!({}))
        } else {
            Err(RpcError::new(
                codes::UNKNOWN_SUBSCRIPTION,
                format!("no subscription {raw}"),
            ))
        }
    }

    pub(super) fn on_log(&self, plugin: &str, params: &Value) {
        let level = params
            .get("level")
            .and_then(Value::as_str)
            .unwrap_or("info");
        let message = params.get("message").and_then(Value::as_str).unwrap_or("");
        let mut fields = params.get("fields").cloned().unwrap_or_else(|| json!({}));
        if let Some(object) = fields.as_object_mut() {
            object.insert("plugin".to_string(), Value::String(plugin.to_string()));
        }
        let rendered = log::format_line(level, "plugin", message, &fields);
        let limit = self.cfg().event_payload_bytes;
        if rendered.len() > limit {
            log::warn(
                "kernel",
                &format!("plugin={plugin} log dropped size={}", rendered.len()),
            );
            return;
        }
        log::emit(level, "plugin", message, fields);
    }
}
