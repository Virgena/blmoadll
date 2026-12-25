//! Hot reload: detect changes, bring up replacements and retire old links.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde_json::json;

use loader::graph::{self, Decl};
use loader::{Config, RoutingTable, to_json};
use logger as log;
use protocol as proto;
use protocol::{RpcError, codes, method};

use crate::process::Frames;

use super::{Instance, Kernel, POLL, Waiting};

impl Kernel {
    // ---------------------------------------------------------- hot reload

    pub(super) async fn reload_loop(self: Arc<Self>) {
        let mut last = Config::fingerprint(&self.path);
        let mut ticker = tokio::time::interval(Duration::from_millis(1000));
        loop {
            ticker.tick().await;
            if self.is_stopping() {
                return;
            }
            let forced = self.force_reload.swap(false, Ordering::SeqCst);
            // Every layer counts, not just the entry file: editing the base a
            // local overlay extends is as much a config change as editing the
            // overlay itself.
            let hash = Config::fingerprint(&self.path);
            if !forced && hash == last {
                continue;
            }
            // Advance the hash before trying: a config that fails stays failed
            // until the file actually changes again, instead of retrying forever.
            last = hash;
            let _ = self.clone().reload().await;
        }
    }

    pub(super) async fn reload(self: Arc<Self>) -> Result<(), RpcError> {
        let _guard = self.reload_lock.lock().await;
        let env = |name: &str| std::env::var(name).ok();
        let fresh = match Config::load(&self.path, &env) {
            Ok(config) => config,
            Err(error) => {
                let message = format!("reload rejected: {error}; keeping the running config");
                log::error("kernel", &message);
                return Err(RpcError::new(codes::INVALID_CONFIG, message));
            }
        };

        let old = self.state.lock().unwrap().config.clone();
        let ids: Vec<String> = old.plugins.keys().cloned().collect();
        let added: Vec<String> = fresh
            .plugins
            .keys()
            .filter(|id| !ids.contains(id))
            .cloned()
            .collect();
        let removed: Vec<String> = ids
            .iter()
            .filter(|id| !fresh.plugins.contains_key(*id))
            .cloned()
            .collect();
        let changed: Vec<String> = ids
            .iter()
            .filter(|id| match fresh.plugins.get(*id) {
                Some(cfg) => old.plugins.get(*id) != Some(cfg),
                None => false,
            })
            .cloned()
            .collect();

        if added.is_empty() && changed.is_empty() && removed.is_empty() {
            // `[capability]` only: no process is spawned, started or drained.
            let declarations: Vec<Decl> = {
                let state = self.state.lock().unwrap();
                state.plugins.values().map(|i| i.decl.clone()).collect()
            };
            let outcome = graph::validate(&declarations, &fresh.capability, &fresh.disabled);
            if !outcome.errors.is_empty() {
                let message = format!(
                    "reload rejected: {}; keeping the running config",
                    outcome.errors[0].message
                );
                log::error("kernel", &message);
                return Err(RpcError::new(codes::INVALID_CONFIG, message));
            }
            let table = Arc::new(outcome.table.clone());
            {
                let mut state = self.state.lock().unwrap();
                state.table = outcome.table.clone();
                state.config = fresh.clone();
                for instance in state.plugins.values_mut() {
                    instance.view = table.clone();
                }
            }
            self.clone()
                .settle(&fresh, &[], proto::trigger::CONFIG)
                .await;
            self.publish_event(
                "kernel.capabilities.changed",
                json!({ "capabilities": to_json(&outcome.table) }),
                128,
            );
            self.publish_event(
                "kernel.config.reloaded",
                json!({ "path": self.path.display().to_string() }),
                64,
            );
            log::info(
                "kernel",
                "reloaded the routing table only; no process was restarted",
            );
            return Ok(());
        }

        log::info(
            "kernel",
            &format!(
                "reload: +{} ~{} -{}",
                added.len(),
                changed.len(),
                removed.len()
            ),
        );

        let new_ids: Vec<String> = added.iter().chain(changed.iter()).cloned().collect();
        let mut stopped: Vec<String> = Vec::new();
        for id in &changed {
            if let Err(error) = self.stop_plugin(id, proto::trigger::CONFIG).await {
                let message = format!(
                    "reload rejected: {}; keeping the running config",
                    error.message
                );
                log::error("kernel", &message);
                self.restore_after_rejected_reload(&stopped, &old).await;
                return Err(RpcError::new(error.code, message));
            }
            stopped.push(id.clone());
        }
        if let Err(error) = self
            .clone()
            .bring_up(&new_ids, &fresh, &removed, proto::trigger::CONFIG)
            .await
        {
            let message = format!(
                "reload rejected: {}; keeping the running config",
                error.message
            );
            log::error("kernel", &message);
            self.restore_after_rejected_reload(&stopped, &old).await;
            return Err(RpcError::new(error.code, message));
        }
        self.publish_event(
            "kernel.config.reloaded",
            json!({ "path": self.path.display().to_string() }),
            64,
        );
        log::info("kernel", "reload applied");

        self.clone()
            .settle(&fresh, &removed, proto::trigger::CONFIG)
            .await;
        if !removed.is_empty() {
            let kernel = self.clone();
            let removed = removed.clone();
            tokio::spawn(async move { kernel.retire(removed).await });
        }
        Ok(())
    }

    /// A rejected reload already stopped the changed rows it was replacing. Put
    /// the previous config's instances back so "keeping the running config" is
    /// true for the changed rows too, not only for the ones it never touched.
    async fn restore_after_rejected_reload(self: &Arc<Self>, stopped: &[String], old: &Config) {
        if stopped.is_empty() {
            return;
        }
        match self
            .clone()
            .bring_up(stopped, old, &[], proto::trigger::CONFIG)
            .await
        {
            Ok(()) => {
                self.clone()
                    .settle(old, &[], proto::trigger::CONFIG)
                    .await;
                log::info(
                    "kernel",
                    &format!("reload rolled back: restored {}", stopped.join(", ")),
                );
            }
            Err(error) => log::error(
                "kernel",
                &format!(
                    "reload rollback failed: {}; {} stays unavailable",
                    error.message,
                    stopped.join(", ")
                ),
            ),
        }
    }

    pub(super) async fn bring_up(
        self: Arc<Self>,
        new_ids: &[String],
        fresh: &Config,
        removed: &[String],
        trigger: &'static str,
    ) -> Result<(), RpcError> {
        let recovering = trigger == proto::trigger::HOST;
        let mut frames: Vec<(String, Frames)> = Vec::new();
        let mut shared: Vec<String> = Vec::new();
        for id in new_ids {
            let cfg = fresh.plugins.get(id).unwrap().clone();
            match self.install(id, &cfg, fresh) {
                Ok((link, stream)) => {
                    let is_shared = link.is_shared();
                    self.state.lock().unwrap().plugins.insert(
                        id.clone(),
                        Instance {
                            cfg,
                            link,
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
                            start_trigger: trigger,
                        },
                    );
                    frames.push((id.clone(), stream));
                    if is_shared {
                        shared.push(id.clone());
                    }
                }
                Err(error) => {
                    if recovering {
                        log::warn("host", &format!("plugin={id} cannot come back: {error}"));
                        continue;
                    }
                    self.abort_reload(&new_ids, trigger).await;
                    return Err(RpcError::new(
                        codes::INVALID_CONFIG,
                        format!("cannot start `{id}`: {error}"),
                    ));
                }
            }
        }
        for (id, stream) in frames {
            self.clone().dispatch(id, stream);
        }
        let failures = self.load_shared(&shared).await;
        if let Some((id, error)) = failures.into_iter().next() {
            if !recovering {
                self.abort_reload(&new_ids, trigger).await;
                return Err(RpcError::new(
                    error.code,
                    format!("`{id}` failed to load: {}", error.message),
                ));
            }
            log::warn(
                "host",
                &format!("plugin={id} stays unavailable: {}", error.message),
            );
            self.mark_gone(
                &id,
                json!({
                    "plugin": id,
                    "exit_code": null,
                    "signal": null,
                    "host": true,
                    "message": error.message,
                }),
            );
        }

        // 2. initialize the new instances, then check the whole new graph.
        let mut decls: BTreeMap<String, Decl> = {
            let state = self.state.lock().unwrap();
            state
                .plugins
                .iter()
                .filter(|(id, _)| !new_ids.contains(id) && !removed.contains(id))
                .map(|(id, instance)| (id.clone(), instance.decl.clone()))
                .collect()
        };
        for id in new_ids {
            let (timeout, plugin_config) = {
                let state = self.state.lock().unwrap();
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
            match self.call(id, method::INITIALIZE, params, timeout).await {
                Ok(reply) => match graph::decl_from_initialize(id, &reply) {
                    Ok(decl) => {
                        decls.insert(id.clone(), decl);
                    }
                    Err(issue) => {
                        if recovering {
                            log::warn("host", &format!("plugin={id}: {}", issue.message));
                            self.mark_gone(
                                id,
                                json!({ "plugin": id, "exit_code": null, "signal": null, "host": true }),
                            );
                            continue;
                        }
                        self.abort_reload(&new_ids, trigger).await;
                        return Err(RpcError::new(
                            issue.code,
                            format!("`{id}`: {}", issue.message),
                        ));
                    }
                },
                Err(error) => {
                    if recovering {
                        log::warn(
                            "host",
                            &format!("plugin={id} failed to initialize: {}", error.message),
                        );
                        self.mark_gone(
                            id,
                            json!({ "plugin": id, "exit_code": null, "signal": null, "host": true }),
                        );
                        continue;
                    }
                    self.abort_reload(&new_ids, trigger).await;
                    return Err(RpcError::new(
                        error.code,
                        format!("`{id}` failed to initialize: {}", error.message),
                    ));
                }
            }
        }

        let declarations: Vec<Decl> = decls.values().cloned().collect();
        let outcome = graph::validate(&declarations, &fresh.capability, &fresh.disabled);
        if !outcome.errors.is_empty() {
            self.abort_reload(&new_ids, trigger).await;
            return Err(RpcError::new(
                outcome.errors[0].code,
                outcome.errors[0].message.clone(),
            ));
        }
        let order = match graph::start_order(&declarations, &outcome.table) {
            Ok(order) => order,
            Err(issue) => {
                self.abort_reload(&new_ids, trigger).await;
                return Err(RpcError::new(issue.code, issue.message));
            }
        };

        // New instances see the new table; untouched ones keep the old one, so
        // nothing ever sees an empty routing slot.
        let new_table = Arc::new(outcome.table.clone());
        {
            let mut state = self.state.lock().unwrap();
            for id in new_ids {
                if let Some(decl) = decls.get(id) {
                    if let Some(instance) = state.plugins.get_mut(id) {
                        instance.decl = decl.clone();
                    }
                }
                if let Some(instance) = state.plugins.get_mut(id) {
                    instance.view = new_table.clone();
                }
            }
        }
        let blocked = outcome.blocked.clone();
        for id in order
            .iter()
            .filter(|id| new_ids.contains(id) && !blocked.contains_key(*id))
        {
            if let Err(error) = self.start_plugin(id, trigger).await {
                self.abort_reload(&new_ids, trigger).await;
                return Err(RpcError::new(
                    error.code,
                    format!("`{id}` failed to start: {}", error.message),
                ));
            }
        }

        {
            let mut state = self.state.lock().unwrap();
            state.table = outcome.table.clone();
            state.config = fresh.clone();
            for instance in state.plugins.values_mut() {
                instance.view = new_table.clone();
            }
        }
        self.publish_event(
            "kernel.capabilities.changed",
            json!({ "capabilities": to_json(&outcome.table) }),
            128,
        );
        Ok(())
    }

    /// Undo a failed reload: drop the new instances, keep the old world serving.
    pub(super) async fn abort_reload(&self, ids: &[String], trigger: &'static str) {
        for id in ids {
            self.send_shutdown(id, proto::reason::RELOAD, Some(trigger));
        }
        tokio::time::sleep(POLL).await;
        let mut state = self.state.lock().unwrap();
        for id in ids {
            if let Some(instance) = state.plugins.get_mut(id) {
                if instance.gone.is_none() {
                    instance.link.force_kill();
                }
            }
            state.plugins.remove(id);
        }
    }

    pub(super) async fn retire(&self, ids: Vec<String>) {
        let deadline = Instant::now() + Duration::from_millis(self.cfg().drain_ms);
        loop {
            let busy = {
                let state = self.state.lock().unwrap();
                ids.iter()
                    .filter_map(|id| state.plugins.get(id))
                    .any(|instance| instance.inflight > 0)
            };
            if !busy || Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
        for id in &ids {
            self.send_shutdown(id, proto::reason::RELOAD, Some(proto::trigger::CONFIG));
        }
        let deadline = Instant::now() + Duration::from_millis(self.cfg().shutdown_grace_ms);
        loop {
            let alive = {
                let state = self.state.lock().unwrap();
                ids.iter()
                    .filter_map(|id| state.plugins.get(id))
                    .filter(|instance| instance.gone.is_none())
                    .count()
            };
            if alive == 0 || Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
        let mut state = self.state.lock().unwrap();
        for id in &ids {
            if let Some(instance) = state.plugins.get_mut(id) {
                if instance.gone.is_none() {
                    instance.link.force_kill();
                }
            }
            state.plugins.remove(id);
        }
    }

    /// Waiting plugins stop when their dependencies leave and start again when
    /// those come back. `leaving` names the ids this reload retires anyway.
    pub(super) async fn settle(
        self: Arc<Self>,
        fresh: &Config,
        leaving: &[String],
        trigger: &'static str,
    ) -> BTreeSet<String> {
        let (declarations, before) = {
            let state = self.state.lock().unwrap();
            let declarations: Vec<Decl> = state
                .plugins
                .iter()
                .filter(|(id, _)| !leaving.contains(id))
                .map(|(_, instance)| instance.decl.clone())
                .collect();
            (declarations, state.blocked.clone())
        };
        let outcome = graph::validate(&declarations, &fresh.capability, &fresh.disabled);
        if !outcome.errors.is_empty() {
            log::error(
                "kernel",
                &format!("waiting pass rejected: {}", outcome.errors[0].message),
            );
            return BTreeSet::new();
        }
        let blocked = outcome.blocked.clone();
        let mut stop: Vec<String> = Vec::new();
        let mut wake: Vec<String> = Vec::new();
        let mut respawn: Vec<String> = Vec::new();
        {
            let state = self.state.lock().unwrap();
            for (id, instance) in &state.plugins {
                if leaving.contains(id) {
                    continue;
                }
                let waited_before = before.contains_key(id);
                if blocked.contains_key(id) {
                    if !waited_before && instance.started && instance.gone.is_none() {
                        stop.push(id.clone());
                    }
                    continue;
                }
                if waited_before && !instance.started {
                    if instance.gone.is_none() {
                        wake.push(id.clone());
                    } else {
                        respawn.push(id.clone());
                    }
                }
            }
        }
        for id in &stop {
            self.stop_waiting(id, trigger).await;
        }
        for id in &wake {
            if let Err(error) = self.start_plugin(id, trigger).await {
                log::error(
                    "kernel",
                    &format!(
                        "`{id}` could not leave the waiting state: {}",
                        error.message
                    ),
                );
            }
        }
        for id in &respawn {
            if let Err(error) = self
                .clone()
                .bring_up(std::slice::from_ref(id), fresh, &[], trigger)
                .await
            {
                log::error(
                    "kernel",
                    &format!(
                        "`{id}` could not leave the waiting state: {}",
                        error.message
                    ),
                );
            }
        }
        {
            let mut state = self.state.lock().unwrap();
            state.blocked = blocked
                .iter()
                .map(|(id, missing)| {
                    (
                        id.clone(),
                        Waiting {
                            missing: missing.clone(),
                            trigger,
                        },
                    )
                })
                .collect();
        }
        for (id, missing) in &blocked {
            if before.contains_key(id) {
                continue;
            }
            let payload = json!({ "plugin": id, "missing": missing, "trigger": trigger });
            let size = payload.to_string().len();
            self.publish_event("kernel.plugin.blocked", payload, size);
        }
        blocked.into_keys().collect()
    }

    /// Stops a plugin that just became a waiting one, keeping its entry.
    pub(super) async fn stop_waiting(&self, id: &str, trigger: &'static str) {
        let grace = {
            let state = self.state.lock().unwrap();
            match state.plugins.get(id) {
                Some(instance) => instance.cfg.timeouts.shutdown_grace(&state.config.limits),
                None => return,
            }
        };
        self.send_shutdown(id, proto::reason::RELOAD, Some(trigger));
        if !self.await_gone(id, grace).await {
            {
                let mut state = self.state.lock().unwrap();
                if let Some(instance) = state.plugins.get_mut(id) {
                    instance.link.force_kill();
                }
            }
            self.await_gone(id, grace).await;
        }
        if let Some(instance) = self.state.lock().unwrap().plugins.get_mut(id) {
            instance.started = false;
        }
    }
    pub(super) async fn restart_plugin(
        self: Arc<Self>,
        id: &str,
        trigger: &'static str,
    ) -> Result<(), RpcError> {
        let _guard = self.reload_lock.lock().await;
        let fresh = self.state.lock().unwrap().config.clone();
        if !fresh.plugins.contains_key(id) {
            return Err(RpcError::new(
                codes::INVALID_PARAMS,
                format!("no plugin `{id}`"),
            ));
        }
        self.stop_plugin(id, trigger).await?;
        let outcome = self
            .clone()
            .bring_up(&[id.to_string()], &fresh, &[], trigger)
            .await;
        if outcome.is_ok() {
            self.clone().settle(&fresh, &[], trigger).await;
        }
        if let Err(error) = &outcome {
            log::error(
                "kernel",
                &format!(
                    "restart rejected: {}; `{id}` stays unavailable until the next restart",
                    error.message
                ),
            );
        }
        outcome.map_err(|error| RpcError {
            code: codes::PROVIDER_UNAVAILABLE,
            message: format!("`{id}` failed to restart: {}", error.message),
            data: Some(json!({ "plugin": id })),
        })
    }

    pub(super) async fn stop_plugin(
        &self,
        id: &str,
        trigger: &'static str,
    ) -> Result<(), RpcError> {
        let grace = {
            let state = self.state.lock().unwrap();
            match state.plugins.get(id) {
                Some(instance) => instance.cfg.timeouts.shutdown_grace(&state.config.limits),
                None => return Ok(()),
            }
        };
        self.send_shutdown(id, proto::reason::RELOAD, Some(trigger));
        if !self.await_gone(id, grace).await {
            {
                let mut state = self.state.lock().unwrap();
                if let Some(instance) = state.plugins.get_mut(id) {
                    instance.link.force_kill();
                }
            }
            if !self.await_gone(id, grace).await {
                return Err(RpcError {
                    code: codes::PROVIDER_UNAVAILABLE,
                    message: format!("`{id}` is still running; not restarting it"),
                    data: Some(json!({ "plugin": id })),
                });
            }
        }
        self.state.lock().unwrap().plugins.remove(id);
        Ok(())
    }

    pub(super) async fn await_gone(&self, id: &str, grace_ms: u64) -> bool {
        let deadline = Instant::now() + Duration::from_millis(grace_ms);
        loop {
            let alive = {
                let state = self.state.lock().unwrap();
                matches!(state.plugins.get(id), Some(instance) if instance.gone.is_none())
            };
            if !alive || Instant::now() >= deadline {
                return !alive;
            }
            tokio::time::sleep(POLL).await;
        }
    }
}
