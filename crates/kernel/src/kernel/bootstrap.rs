//! Bring-up entry point and the report the CLI prints.

use std::path::Path;

use serde_json::{Value, json};

use loader::graph::Issue;
use loader::{Config, ConfigError};
use protocol::codes;

use super::{Kernel, Report};

impl Report {
    pub fn to_json(&self) -> Value {
        let issues = |list: &[Issue]| -> Vec<Value> {
            list.iter()
                .map(|issue| {
                    let mut object = json!({ "code": issue.code, "message": issue.message });
                    if let Some(field) = &issue.field {
                        object["field"] = Value::String(field.clone());
                    }
                    object
                })
                .collect()
        };
        json!({
            "ok": self.errors.is_empty() && self.code == 0,
            "errors": issues(&self.errors),
            "warnings": issues(&self.warnings),
            "plugins": self.plugins,
            "capabilities": self.capabilities,
            "planned_start_order": self.start_order,
            "config_sources": self.sources,
            "disabled": self.disabled,
            "blocked": self.blocked,
        })
    }

    /// Human-readable summary, used for `--check` without `--json`.
    pub fn to_text(&self) -> String {
        let mut out = String::new();
        for error in &self.errors {
            out.push_str(&format!(
                "error [{}] {}\n",
                codes::name(error.code),
                error.message
            ));
        }
        for warning in &self.warnings {
            out.push_str(&format!(
                "warning [{}] {}\n",
                codes::name(warning.code),
                warning.message
            ));
        }
        if !self.sources.is_empty() {
            out.push_str(&format!("config: {}\n", self.sources.join(" + ")));
        }
        if !self.disabled.is_empty() {
            out.push_str(&format!("disabled: {}\n", self.disabled.join(", ")));
        }
        for (id, missing) in &self.blocked {
            out.push_str(&format!("waiting: {id} needs {}\n", missing.join(", ")));
        }
        let order: Vec<String> = self.start_order.clone();
        out.push_str(&format!(
            "{} capabilities, {} plugins\nstart order: {}\n",
            self.capabilities.len(),
            self.plugins.len(),
            order.join(", ")
        ));
        for (capability, route) in &self.capabilities {
            out.push_str(&format!(
                "  {capability} = {}\n",
                route["plugin"].as_str().unwrap_or("?")
            ));
        }
        out
    }
}

fn from_config_error(error: ConfigError) -> Issue {
    Issue {
        code: codes::INVALID_CONFIG,
        message: error.message,
        field: error.field,
    }
}

/// Runs one whole kernel lifetime: boot, serve, shut down. Returns the report.
pub async fn run(path: &Path, check: bool) -> Report {
    let env = |name: &str| std::env::var(name).ok();
    let config = match Config::load(path, &env) {
        Ok(config) => config,
        Err(error) => {
            let mut report = Report::default();
            report.errors.push(from_config_error(error));
            report.code = 1;
            return report;
        }
    };
    let kernel = match Kernel::boot(config, check).await {
        Ok(kernel) => kernel,
        Err(report) => return report,
    };
    if check {
        let mut report = kernel.report.lock().unwrap().clone();
        report.code = if report.errors.is_empty() { 0 } else { 1 };
        return report;
    }
    kernel.clone().serve();
    let code = kernel.wait_for_exit().await;
    let mut report = kernel.report.lock().unwrap().clone();
    report.code = code;
    report
}
