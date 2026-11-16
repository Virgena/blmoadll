//! The kernel: boot, route, relay, reload, shut down.
//!
//! It knows capability ids and which process serves one. It does not know what
//! a "model", a "session" or a "UI" is. The one place it exceeds that brief on
//! purpose is `io`: multiplexing stdin/stdout is a transport job, and the docs
//! say so out loud.

mod boot;
mod bootstrap;
mod calls;
mod dispatch;
mod event_ops;
mod extension;
mod host;
mod lifecycle;
mod reload;
mod streams;
mod terminal;

pub use bootstrap::run;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};

use loader::graph::{Decl, Issue};
use loader::{Config, Limits, PluginSpec, RoutingTable};
use protocol as proto;
use protocol::{RpcError, codes};

use crate::events::{Budget, EventBus};
use crate::io::Stdout;
use crate::process;
use crate::shared::{self, SharedHost};

/// Interval between polls of the shutdown flow, the sweeper and the reloader.
const POLL: Duration = Duration::from_millis(20);

/// How the kernel reaches one plugin: a process of its own, or a member of the
/// shared extension host. Everything else about an instance is the same, so the
/// lifecycle code does not branch on it.
enum Link {
    Process(process::Process),
    Shared(shared::Member),
}

impl Link {
    fn sink(&self) -> &process::Sink {
        match self {
            Link::Process(process) => &process.sink,
            Link::Shared(member) => &member.sink,
        }
    }

    fn pid(&self) -> Option<u32> {
        match self {
            Link::Process(process) => process.pid,
            Link::Shared(member) => member.host.pid(),
        }
    }

    fn force_kill(&mut self) {
        match self {
            Link::Process(process) => process.force_kill(),
            Link::Shared(member) => member.host.kill(&member.plugin),
        }
    }

    fn is_shared(&self) -> bool {
        matches!(self, Link::Shared(_))
    }

    /// The `{plugin, exit_code, signal}` a member reported for itself. A process
    /// link has none until its child is waited on.
    fn exit_detail(&self) -> Option<Value> {
        match self {
            Link::Process(_) => None,
            Link::Shared(member) => member.host.exit_detail(&member.plugin),
        }
    }
}

struct Instance {
    cfg: PluginSpec,
    link: Link,
    decl: Decl,
    /// Whole-table snapshot; reload replaces the `Arc`, never a single `Route`.
    view: Arc<RoutingTable>,
    waiting: HashMap<u64, oneshot::Sender<Result<Value, RpcError>>>,
    next_id: u64,
    inflight: usize,
    started: bool,
    /// Set once the process is gone, holding `{plugin, exit_code, signal}`.
    gone: Option<Value>,
    /// We asked it to stop, so its exit is expected rather than a crash.
    shutting_down: bool,
    stop_trigger: Option<&'static str>,
    start_trigger: &'static str,
}

impl Instance {
    fn sink(&self) -> &process::Sink {
        self.link.sink()
    }
}

#[derive(Clone)]
struct Waiting {
    missing: Vec<String>,
    trigger: &'static str,
}

struct StreamState {
    caller: String,
    provider: String,
    provider_request_id: u64,
    seq: u64,
    dead: bool,
    last: Instant,
    /// Chunks held back while the caller's outbound queue is above the high
    /// watermark. This is the backpressure that applies to *every* consumer.
    pending: Vec<Value>,
    pending_bytes: usize,
}

#[derive(Default)]
struct IoState {
    stdin_owner: Option<String>,
    stdin_mode: String,
    stdout_owner: Option<String>,
}

struct State {
    config: Config,
    plugins: BTreeMap<String, Instance>,
    table: RoutingTable,
    blocked: BTreeMap<String, Waiting>,
    bus: EventBus,
    streams: HashMap<String, StreamState>,
    /// `(provider, provider request id)` for calls that asked for a stream.
    stream_calls: HashMap<(String, u64), String>,
    /// `(provider, provider-side stream id)` -> kernel-side stream id.
    upstream: HashMap<(String, String), String>,
    /// `(caller, caller request id)` -> `(provider, provider request id)`.
    calls: HashMap<(String, String), (String, u64)>,
    next_stream: u64,
    io: IoState,
    stdout: Stdout,
    /// The embedder's queue: chunks, stream errors and subscribed events.
    host: HostQueue,
    host_inflight: usize,
    next_host_call: u64,
    last_activity: Instant,
    inflight_total: usize,
    /// `--check` runs a lifecycle without lifecycle events and without `start`.
    check_mode: bool,
    /// The embedder talks to the kernel over a pipe, so the terminal - and with
    /// it the io primitives - belongs to the embedder. Claiming fd 0/1 here
    /// would corrupt the host protocol.
    host_mode: bool,
    /// The shared extension host, while one is running.
    extension: Option<Arc<SharedHost>>,
    /// The plugin that was loading when the host last died, counted per plugin.
    /// Memory only: a restart of the kernel forgets every strike.
    host_strikes: BTreeMap<String, u8>,
    /// Plugins this run must not host again: two crashes are enough.
    host_quarantined: BTreeSet<String>,
    /// How many times the host was restarted, and when the current window began.
    host_restarts: usize,
    host_window: Option<Instant>,
    /// The last aggregate host status, so a plugin that restarts with the host
    /// can ask for it instead of waiting for the next change.
    host_status: Value,
}

pub struct Kernel {
    state: Mutex<State>,
    attached: watch::Sender<bool>,
    shutdown_tx: mpsc::UnboundedSender<&'static str>,
    shutdown_rx: Mutex<Option<mpsc::UnboundedReceiver<&'static str>>>,
    exit_tx: Mutex<Option<oneshot::Sender<i32>>>,
    exit_rx: Mutex<Option<oneshot::Receiver<i32>>>,
    report: Mutex<Report>,
    host: Mutex<Option<Host>>,
    stopping: AtomicBool,
    /// Set by SIGHUP: reload once even though the bytes on disk are unchanged.
    force_reload: AtomicBool,
    restart_lock: tokio::sync::Mutex<()>,
    path: PathBuf,
}

/// What the CLI prints, in text or as JSON.
#[derive(Debug, Default, Clone)]
pub struct Report {
    pub code: i32,
    pub errors: Vec<Issue>,
    pub warnings: Vec<Issue>,
    pub plugins: Vec<Value>,
    pub capabilities: BTreeMap<String, Value>,
    pub start_order: Vec<String>,
    pub disabled: Vec<String>,
    pub blocked: BTreeMap<String, Vec<String>>,
    /// The config files this run was composed of, base first. A layered config
    /// is then visible in the report instead of assumed.
    pub sources: Vec<String>,
}

fn str_field(params: &Value, key: &str) -> String {
    params
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

impl Kernel {
    // ------------------------------------------------------------ small bits

    fn cfg(&self) -> Limits {
        self.state.lock().unwrap().config.limits.clone()
    }

    fn host_mode(&self) -> bool {
        self.state.lock().unwrap().host_mode
    }

    /// A plugin that lives in the extension host has no terminal of its own:
    /// fd 0/1 belong to the host and to the kernel protocol.
    fn shared_member(&self, plugin: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .plugins
            .get(plugin)
            .is_some_and(|instance| instance.link.is_shared())
    }

    /// This kernel is somebody's subprocess: fd 0 and fd 1 are the host
    /// protocol, so there is no terminal left for a plugin to claim.
    fn no_terminal(name: &str) -> RpcError {
        RpcError::new(
            codes::METHOD_NOT_FOUND,
            format!(
                "{name} is not available: the kernel runs as a host subprocess, so its terminal belongs to the host"
            ),
        )
    }

    fn budget(&self) -> Budget {
        let kernel = self.cfg();
        Budget {
            len: kernel.event_queue_len,
            bytes: kernel.event_queue_bytes,
        }
    }

    fn ids(&self) -> Vec<String> {
        self.state.lock().unwrap().plugins.keys().cloned().collect()
    }

    fn send(&self, plugin: &str, frame: &Value) {
        let state = self.state.lock().unwrap();
        Self::deliver(&state, plugin, frame);
    }

    fn reply(&self, plugin: &str, id: Value, outcome: Result<Value, RpcError>) {
        let frame = match outcome {
            Ok(result) => proto::success(id, result),
            Err(error) => proto::failure(id, &error),
        };
        self.send(plugin, &frame);
    }

    fn touch(&self) {
        self.state.lock().unwrap().last_activity = Instant::now();
    }

    /// `-32011` when a capability's provider is known to be unusable.
    fn availability(&self, provider: &str) -> Option<RpcError> {
        let state = self.state.lock().unwrap();
        match state.plugins.get(provider) {
            Some(instance) if instance.gone.is_some() => {
                Some(process::gone(provider, instance.gone.as_ref().unwrap()))
            }
            Some(instance) if !instance.started => Some(RpcError::new(
                codes::NOT_STARTED,
                format!("`{provider}` has not started"),
            )),
            Some(_) => None,
            None => Some(process::gone(provider, &json!({ "plugin": provider }))),
        }
    }

    fn provider_timeout(&self, provider: &str) -> u64 {
        let state = self.state.lock().unwrap();
        let kernel = &state.config.limits;
        state
            .plugins
            .get(provider)
            .map(|instance| instance.cfg.timeouts.request(&kernel))
            .unwrap_or(kernel.request_timeout_ms)
    }

    fn plugin_report(&self) -> Vec<Value> {
        let state = self.state.lock().unwrap();
        state
            .plugins
            .iter()
            .map(|(id, instance)| {
                json!({
                    "id": id,
                    "command": instance.cfg.command.display().to_string(),
                    "host": if instance.link.is_shared() { "shared" } else { "process" },
                    "provides": instance.decl.provides,
                    "injects": instance.decl.injects.iter()
                        .map(|r| json!({"capability": r.capability, "optional": r.optional}))
                        .collect::<Vec<_>>(),
                    "registrations": instance.decl.registrations.iter()
                        .map(|r| json!({"service": r.service, "capability": r.capability}))
                        .collect::<Vec<_>>(),
                    "host_calls": instance.decl.host_calls,
                })
            })
            .collect()
    }
}

/// The kernel's end of the host queue. Bounded like a stream buffer and counted
/// in bytes, so the same watermarks pause a slow embedder instead of letting it
/// grow without limit.
struct HostQueue {
    tx: mpsc::Sender<Value>,
    bytes: Arc<AtomicUsize>,
}

impl HostQueue {
    /// `false` means the queue is full and the frame was shed.
    fn push(&self, frame: &Value) -> bool {
        if self.tx.try_send(frame.clone()).is_err() {
            return false;
        }
        self.bytes
            .fetch_add(frame.to_string().len(), Ordering::Relaxed);
        true
    }

    fn queued_bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
}

/// The embedder's end of the kernel. Everything the kernel would have written to
/// a plugin's pipe - stream chunks, stream errors and subscribed events -
/// arrives here instead. A host is a caller and nothing else: it provides no
/// capability, it has no process, and it cannot be a routing target.
pub struct Host {
    rx: mpsc::Receiver<Value>,
    bytes: Arc<AtomicUsize>,
}
