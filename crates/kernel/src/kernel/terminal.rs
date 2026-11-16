//! Terminal multiplexing: attach, detach, stdin and stdout.

use serde_json::{Value, json};

use logger as log;
use protocol as proto;
use protocol::{RpcError, codes, method};

use super::{Kernel, str_field};

impl Kernel {
    // ------------------------------------------------------------------- io

    pub(super) fn attach(&self, plugin: &str, params: &Value) -> Result<Value, RpcError> {
        if self.host_mode() || self.shared_member(plugin) {
            return Err(Self::no_terminal(method::KERNEL_ATTACH));
        }
        let stream = str_field(params, "stream");
        let mode = params
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("line")
            .to_string();
        {
            let mut state = self.state.lock().unwrap();
            match stream.as_str() {
                "stdin" => {
                    // Takeover is atomic: this happens in one lock, and the swap
                    // point is unique inside the kernel's single event demo.
                    if let Some(previous) = state.io.stdin_owner.clone() {
                        if previous != plugin {
                            let frame = proto::notify(
                                method::IO_DETACHED,
                                json!({ "stream": "stdin", "reason": "taken_over" }),
                            );
                            if let Some(instance) = state.plugins.get(&previous) {
                                instance.sink().send(&frame);
                            }
                        }
                    }
                    state.io.stdin_owner = Some(plugin.to_string());
                    state.io.stdin_mode = mode;
                }
                "stdout" => state.io.stdout_owner = Some(plugin.to_string()),
                other => {
                    return Err(RpcError::new(
                        codes::INVALID_PARAMS,
                        format!("unknown stream {other:?}"),
                    ));
                }
            }
        }
        self.sync_stdin();
        Ok(json!({}))
    }

    pub(super) fn detach(&self, plugin: &str, params: &Value) -> Result<Value, RpcError> {
        if self.host_mode() || self.shared_member(plugin) {
            return Err(Self::no_terminal(method::KERNEL_DETACH));
        }
        {
            let mut state = self.state.lock().unwrap();
            match str_field(params, "stream").as_str() {
                "stdin" => {
                    if state.io.stdin_owner.as_deref() == Some(plugin) {
                        state.io.stdin_owner = None;
                    }
                }
                "stdout" => {
                    if state.io.stdout_owner.as_deref() == Some(plugin) {
                        state.io.stdout_owner = None;
                    }
                }
                other => {
                    return Err(RpcError::new(
                        codes::INVALID_PARAMS,
                        format!("unknown stream {other:?}"),
                    ));
                }
            }
        }
        // Detaching is explicitly not a shutdown trigger.
        self.sync_stdin();
        Ok(json!({}))
    }

    pub(super) fn sync_stdin(&self) {
        let reading = self.state.lock().unwrap().io.stdin_owner.is_some();
        let _ = self.attached.send(reading);
    }

    pub(super) fn write(&self, params: &Value) -> Result<Value, RpcError> {
        if self.host_mode() {
            return Err(Self::no_terminal(method::KERNEL_WRITE));
        }
        if str_field(params, "stream") != "stdout" {
            return Err(RpcError::new(
                codes::INVALID_PARAMS,
                "kernel.write only writes to stdout",
            ));
        }
        let data = str_field(params, "data");
        let kernel = self.cfg();
        let state = self.state.lock().unwrap();
        state
            .stdout
            .write(
                &data,
                kernel.io_write_queue_bytes,
                kernel.event_payload_bytes,
            )
            .map_err(|code| {
                RpcError::new(
                    code,
                    format!(
                        "stdout is not accepting writes right now ({})",
                        codes::name(code)
                    ),
                )
            })?;
        Ok(json!({}))
    }

    /// Called by the stdin reader; never before the first `attach{stdin}`.
    pub fn stdin_bytes(&self, bytes: &[u8]) {
        let owner = {
            let state = self.state.lock().unwrap();
            match state.io.stdin_owner.clone() {
                Some(owner) => owner,
                None => {
                    log::warn(
                        "kernel",
                        "stdin data arrived with no attach owner; discarded",
                    );
                    return;
                }
            }
        };
        let text = String::from_utf8_lossy(bytes);
        let frame = proto::notify(
            method::IO_DATA,
            json!({ "stream": "stdin", "data": text, "eof": false }),
        );
        self.send(&owner, &frame);
    }

    /// End of the kernel's stdin: hand over the sentinel, then begin shutdown.
    pub fn stdin_eof(&self) {
        let owner = self.state.lock().unwrap().io.stdin_owner.clone();
        if let Some(owner) = owner {
            let frame = proto::notify(
                method::IO_DATA,
                json!({ "stream": "stdin", "data": "", "eof": true }),
            );
            self.send(&owner, &frame);
        }
        let _ = self.shutdown_tx.send(proto::reason::KERNEL_EXIT);
    }
}
