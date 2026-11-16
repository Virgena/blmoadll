//! Boot: assemble the routing table, spawn links and start plugins.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};

use loader::graph::{self, Decl, Issue};
use loader::{Config, PluginSpec, RoutingTable};
use logger as log;
use protocol as proto;
use protocol::{RpcError, codes, method};

use crate::events::EventBus;
use crate::io::Stdout;
use crate::process::{self, Frames};
use crate::shared::SharedHost;

use super::{Host, HostQueue, Instance, IoState, Kernel, Link, Report, State, Waiting};

/// A row is hosted when it runs Node itself with exactly one argument (the
/// entry) and asks for nothing the host cannot honor per row. A non-Node
/// program, extra arguments, a working directory or an environment of its own
/// keeps its own process, which is what makes the mixed profile work.
fn shared_eligible(spec: &PluginSpec, config_dir: &Path) -> bool {
    let node = spec
        .command
        .file_stem()
        .and_then(|stem| stem.to_str())
        .is_some_and(|stem| stem.eq_ignore_ascii_case("node"));
    node && spec.args.len() == 1
        && spec.env.is_empty()
        && !spec.clear_env
        && spec.cwd.as_path() == config_dir
}

impl Kernel {
    // ----------------------------------------------------------------- boot

    /// Boots a kernel for an embedder that lives in this process: it keeps the
    /// terminal, so `kernel.attach` and `kernel.write` work.
    pub async fn boot(config: Config, check: bool) -> Result<Arc<Kernel>, Report> {
        Kernel::boot_in(config, check, false).await
    }

    /// Boots a kernel for an embedder that talks to it over a pipe. The io
    /// primitives are refused there: fd 0 and fd 1 carry the host protocol.
    pub async fn boot_host(config: Config) -> Result<Arc<Kernel>, Report> {
        Kernel::boot_in(config, false, true).await
    }

    pub(super) async fn boot_in(
        config: Config,
        check: bool,
        host: bool,
    ) -> Result<Arc<Kernel>, Report> {
        let kernel = Arc::new(Kernel::assemble(config, check, host));
        kernel.clone().start_processes().await?;

        // Seeded rather than blank: the report the kernel already carries names
        // the config layers this boot came from, and every failure below is
        // handed back to a caller who wants to know them.
        let mut report = kernel.report.lock().unwrap().clone();
        let mut decls: BTreeMap<String, Decl> = BTreeMap::new();
        let ids = kernel.ids();
        // Initialize is per plugin: nothing it does depends on another plugin's
        // declaration, so every plugin is asked at once and the answers are
        // applied in id order, which keeps the first reported error stable.
        let mut outcomes: BTreeMap<String, Result<Value, RpcError>> = BTreeMap::new();
        {
            let mut set = tokio::task::JoinSet::new();
            for id in &ids {
                let (timeout, plugin_config) = {
                    let state = kernel.state.lock().unwrap();
                    let instance = state.plugins.get(id).unwrap();
                    (
                        instance.cfg.timeouts.initialize(&state.config.limits),
                        instance.cfg.config.clone(),
                    )
                };
                let params = json!({
                    "protocol": proto::PROTOCOL_VERSION,
                    "plugin_id": id,
                    "kernel_version": env!("CARGO_PKG_VERSION"),
                    "config": plugin_config,
                });
                let caller = kernel.clone();
                let plugin = id.clone();
                set.spawn(async move {
                    let outcome = caller
                        .call(&plugin, method::INITIALIZE, params, timeout)
                        .await;
                    (plugin, outcome)
                });
            }
            let mut joined_all = true;
            while let Some(joined) = set.join_next().await {
                match joined {
                    Ok((id, outcome)) => {
                        outcomes.insert(id, outcome);
                    }
                    Err(error) => {
                        joined_all = false;
                        log::error("kernel", &format!("an initialize task failed: {error}"));
                    }
                }
            }
            if !joined_all {
                report.errors.push(Issue::error(
                    codes::INTERNAL_ERROR,
                    "a plugin's initialize task did not finish",
                ));
                return Err(kernel.cleanup(report).await);
            }
        }
        for id in ids {
            let outcome = match outcomes.remove(&id) {
                Some(outcome) => outcome,
                None => continue,
            };
            match outcome {
                Ok(reply) => {
                    let protocol = reply.get("protocol").and_then(Value::as_u64).unwrap_or(0);
                    if protocol != proto::PROTOCOL_VERSION as u64 {
                        report.errors.push(
                            Issue::error(
                                codes::PROTOCOL_VERSION_MISMATCH,
                                format!(
                                    "`{id}` speaks protocol {protocol}, the kernel speaks {}",
                                    proto::PROTOCOL_VERSION
                                ),
                            )
                            .at(format!("plugins.{id}")),
                        );
                        return Err(kernel.cleanup(report).await);
                    }
                    match graph::decl_from_initialize(&id, &reply) {
                        Ok(decl) => {
                            decls.insert(id.clone(), decl);
                        }
                        Err(issue) => {
                            report.errors.push(issue.at(format!("plugins.{id}")));
                            return Err(kernel.cleanup(report).await);
                        }
                    }
                }
                Err(error) => {
                    report.errors.push(
                        Issue::error(
                            error.code,
                            format!("`{id}` failed to initialize: {}", error.message),
                        )
                        .at(format!("plugins.{id}")),
                    );
                    return Err(kernel.cleanup(report).await);
                }
            }
        }

        let (capability, disabled) = {
            let state = kernel.state.lock().unwrap();
            (
                state.config.capability.clone(),
                state.config.disabled.clone(),
            )
        };
        let declarations: Vec<Decl> = decls.values().cloned().collect();
        let outcome = graph::validate(&declarations, &capability, &disabled);
        report.warnings.extend(outcome.warnings.iter().cloned());
        if !outcome.errors.is_empty() {
            report.errors.extend(outcome.errors.iter().cloned());
            return Err(kernel.cleanup(report).await);
        }
        for warning in &report.warnings {
            log::warn("kernel", &warning.message);
        }
        let runnable: Vec<Decl> = declarations
            .iter()
            .filter(|decl| !outcome.blocked.contains_key(&decl.id))
            .cloned()
            .collect();
        let order = match graph::start_order(&runnable, &outcome.table) {
            Ok(order) => order,
            Err(issue) => {
                report.errors.push(issue);
                return Err(kernel.cleanup(report).await);
            }
        };

        // The table everything starts life with. It is a reference, not a
        // promise: reload swaps whole views later.
        let table = Arc::new(outcome.table.clone());
        {
            let mut state = kernel.state.lock().unwrap();
            state.table = outcome.table.clone();
            state.blocked = outcome
                .blocked
                .iter()
                .map(|(id, missing)| {
                    (
                        id.clone(),
                        Waiting {
                            missing: missing.clone(),
                            trigger: proto::trigger::BOOT,
                        },
                    )
                })
                .collect();
            for (id, instance) in state.plugins.iter_mut() {
                instance.view = table.clone();
                if let Some(decl) = decls.get(id) {
                    instance.decl = decl.clone();
                }
            }
        }

        report.capabilities = outcome
            .table
            .iter()
            .map(|(c, r)| (c.clone(), json!({ "plugin": r.plugin })))
            .collect();
        report.start_order = order.clone();
        report.disabled = disabled.iter().cloned().collect();
        report.blocked = outcome.blocked.clone();
        report.plugins = kernel.plugin_report();
        *kernel.report.lock().unwrap() = report.clone();

        if check {
            // `--check` never sends `start`, never touches io and never publishes
            // a lifecycle event. It still cleans up after itself.
            let gone = kernel.first_gone();
            kernel.shutdown_all(proto::reason::CHECK).await;
            if let Some(detail) = gone {
                let name = detail["plugin"].as_str().unwrap_or("?").to_string();
                report.errors.push(Issue::error(
                    codes::PROVIDER_UNAVAILABLE,
                    format!("`{name}` exited after initialize: in --check this means the plugin quit unexpectedly"),
                ));
            }
            report.plugins = kernel.plugin_report();
            report.code = if report.errors.is_empty() { 0 } else { 1 };
            *kernel.report.lock().unwrap() = report.clone();
            return Err(report);
        }

        for (id, missing) in &report.blocked {
            let payload = json!({
                "plugin": id,
                "missing": missing,
                "trigger": proto::trigger::BOOT,
            });
            let size = payload.to_string().len();
            kernel.publish_event("kernel.plugin.blocked", payload, size);
        }
        for id in &order {
            if let Err(error) = kernel.start_plugin(id, proto::trigger::BOOT).await {
                report.errors.push(Issue::error(
                    error.code,
                    format!("`{id}` failed to start: {}", error.message),
                ));
                return Err(kernel.cleanup(report).await);
            }
        }

        report.plugins = kernel.plugin_report();
        *kernel.report.lock().unwrap() = report;

        let hosted = kernel.hosted_ids().len();
        let total = kernel.state.lock().unwrap().plugins.len();
        let has_host = kernel.state.lock().unwrap().extension.is_some();
        log::info(
            "kernel",
            &format!(
                "boot: {total} plugins, {} host, {} processes",
                usize::from(has_host),
                total.saturating_sub(hosted)
            ),
        );
        if has_host {
            kernel.publish_status("ready", hosted, total, None);
            kernel.clone().supervise();
        }
        Ok(kernel)
    }

    pub(super) fn assemble(config: Config, check: bool, host: bool) -> Kernel {
        let sources: Vec<String> = config
            .sources
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        let report = Report {
            sources,
            ..Report::default()
        };
        let mut plugins = BTreeMap::new();
        for (id, cfg) in &config.plugins {
            plugins.insert(
                id.clone(),
                Instance {
                    cfg: cfg.clone(),
                    link: Link::Process(process::Process {
                        child: None,
                        pid: None,
                        sink: process::Sink::closed(),
                    }),
                    decl: Decl {
                        id: id.clone(),
                        provides: Vec::new(),
                        injects: Vec::new(),
                        registrations: Vec::new(),
                        host_calls: Vec::new(),
                    },
                    view: Arc::new(RoutingTable::new()),
                    waiting: HashMap::new(),
                    next_id: 1,
                    inflight: 0,
                    started: false,
                    gone: None,
                    shutting_down: false,
                    stop_trigger: None,
                    start_trigger: proto::trigger::BOOT,
                },
            );
        }
        let (shutdown_tx, shutdown_rx) = mpsc::unbounded_channel();
        let (exit_tx, exit_rx) = oneshot::channel();
        let (attached, _) = watch::channel(false);
        // The embedder is a caller without a pipe: a bounded queue, counted in
        // bytes like a plugin's, so the same watermarks pause it.
        let capacity = config.limits.stream_buffer_chunks.max(1);
        let (host_tx, host_rx) = mpsc::channel::<Value>(capacity);
        let host_bytes = Arc::new(AtomicUsize::new(0));
        let path = config.path.clone();
        Kernel {
            state: Mutex::new(State {
                config,
                plugins,
                table: RoutingTable::new(),
                blocked: BTreeMap::new(),
                bus: EventBus::new(),
                streams: HashMap::new(),
                stream_calls: HashMap::new(),
                upstream: HashMap::new(),
                calls: HashMap::new(),
                next_stream: 1,
                io: IoState::default(),
                stdout: Stdout::new(),
                host: HostQueue {
                    tx: host_tx,
                    bytes: host_bytes.clone(),
                },
                host_inflight: 0,
                next_host_call: 0,
                last_activity: Instant::now(),
                inflight_total: 0,
                check_mode: check,
                host_mode: host,
                extension: None,
                host_strikes: BTreeMap::new(),
                host_quarantined: BTreeSet::new(),
                host_restarts: 0,
                host_window: None,
                host_status: json!({ "state": "ready", "ready": 0, "total": 0 }),
            }),
            attached,
            shutdown_tx,
            shutdown_rx: Mutex::new(Some(shutdown_rx)),
            exit_tx: Mutex::new(Some(exit_tx)),
            exit_rx: Mutex::new(Some(exit_rx)),
            report: Mutex::new(report),
            host: Mutex::new(Some(Host {
                rx: host_rx,
                bytes: host_bytes,
            })),
            stopping: AtomicBool::new(false),
            force_reload: AtomicBool::new(false),
            restart_lock: tokio::sync::Mutex::new(()),
            path,
        }
    }

    pub(super) async fn start_processes(self: Arc<Self>) -> Result<(), Report> {
        let (plugs, config) = {
            let state = self.state.lock().unwrap();
            (
                state
                    .plugins
                    .iter()
                    .map(|(id, i)| (id.clone(), i.cfg.clone()))
                    .collect::<Vec<_>>(),
                state.config.clone(),
            )
        };
        if let Some(spec) = &config.host {
            match SharedHost::spawn(spec, &config.limits) {
                Ok(host) => self.state.lock().unwrap().extension = Some(host),
                Err(error) => {
                    let mut report = self.report.lock().unwrap().clone();
                    report.errors.push(
                        Issue::error(
                            codes::INVALID_CONFIG,
                            format!("cannot start kernel.host: {error}"),
                        )
                        .at("kernel.host"),
                    );
                    return Err(self.cleanup(report).await);
                }
            }
        }
        let mut frames: Vec<(String, Frames)> = Vec::new();
        let mut shared: Vec<String> = Vec::new();
        for (id, cfg) in plugs {
            match self.install(&id, &cfg, &config) {
                Ok((link, stream)) => {
                    let is_shared = link.is_shared();
                    self.state
                        .lock()
                        .unwrap()
                        .plugins
                        .get_mut(&id)
                        .unwrap()
                        .link = link;
                    frames.push((id.clone(), stream));
                    if is_shared {
                        shared.push(id);
                    }
                }
                Err(error) => {
                    let mut report = self.report.lock().unwrap().clone();
                    report.errors.push(
                        Issue::error(
                            codes::INVALID_CONFIG,
                            format!("cannot start `{id}`: {error}"),
                        )
                        .at(format!("plugins.{id}")),
                    );
                    return Err(self.cleanup(report).await);
                }
            }
        }
        for (id, stream) in frames {
            self.clone().dispatch(id, stream);
        }
        let failures = self.load_shared(&shared).await;
        if let Some((id, error)) = failures.into_iter().next() {
            let mut report = self.report.lock().unwrap().clone();
            report.errors.push(
                Issue::error(
                    error.code,
                    format!("`{id}` failed to load: {}", error.message),
                )
                .at(format!("plugins.{id}")),
            );
            return Err(self.cleanup(report).await);
        }
        Ok(())
    }

    /// Creates a new link for one plugin: a member of the running host when the
    /// row is eligible for it, otherwise a process of its own.
    pub(super) fn install(
        &self,
        id: &str,
        cfg: &PluginSpec,
        config: &Config,
    ) -> std::io::Result<(Link, Frames)> {
        let host = self.state.lock().unwrap().extension.clone();
        if let Some(host) = host.filter(|_| shared_eligible(cfg, &config.dir)) {
            let (member, frames) = host.join(id);
            return Ok((Link::Shared(member), frames));
        }
        process::spawn(id, cfg, &config.limits)
            .map(|(process, frames)| (Link::Process(process), frames))
    }

    pub(super) fn first_gone(&self) -> Option<Value> {
        let state = self.state.lock().unwrap();
        state
            .plugins
            .values()
            .find_map(|instance| instance.gone.clone())
    }
}
