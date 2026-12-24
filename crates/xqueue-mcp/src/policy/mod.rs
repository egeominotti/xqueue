//! MCP Tool Policy Catalog (all 79 primary + 3 workflow + 3 dynamic meta-tools),
//! toolset profiles (`agent`), confirmation guards (`XQUEUE_MCP_CONFIRM=destructive`),
//! real JSON Schemas for all 85 tools, and fail-closed HTTP binding configuration.

mod catalog_a;
mod catalog_b;
mod catalog_c;
mod config;
mod config_parse;
pub mod schemas;

pub use config::{ConfirmMode, McpConfig, McpTransport, is_loopback_host};
pub use config_parse::{normalize_host_entry, normalize_origin};

use serde::{Deserialize, Serialize};

pub const ALL_TOOLSETS: [(&str, &str); 12] = [
    ("jobs", "Create jobs and read single jobs, state, results, progress, and logs."),
    ("job-control", "Cancel, discard, promote, reprioritize, delay, or update existing jobs."),
    ("processing", "Pull, ack, fail, heartbeat, and extend locks manually as a worker."),
    ("queues", "List queues, count/list jobs, pause/resume, drain, clean, and obliterate queues."),
    ("dlq", "Inspect, filter, retry, or purge dead letter queues and retry completed jobs."),
    ("cron", "Create, inspect, list, and delete recurring cron/interval schedules."),
    ("limits", "Configure and inspect queue rate limits and concurrency limits."),
    ("flows", "Create parent/child flow trees, chains, fan-out/fan-in graphs, and inspect children."),
    ("workers", "Register, list, heartbeat, unregister workers and HTTP auto-handlers."),
    ("webhooks", "Add, list, toggle, and remove outgoing event webhooks."),
    ("monitoring", "Broker stats, queue diagnostics, memory, storage status, and Prometheus metrics."),
    ("workflows", "Inspect durable workflow runs and deliver signals (requires XQUEUE_MCP_WORKFLOW_DB)."),
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolAnnotations {
    pub read_only_hint: bool,
    pub destructive_hint: bool,
    pub idempotent_hint: bool,
    pub open_world_hint: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct ToolSpec {
    pub name: &'static str,
    pub toolset: &'static str,
    pub description: &'static str,
    pub read_only: bool,
    pub destructive: bool,
    pub idempotent: bool,
    pub open_world: bool,
    pub confirm_target: Option<&'static str>,
    pub optional: bool,
}

impl ToolSpec {
    pub fn annotations(&self) -> ToolAnnotations {
        ToolAnnotations {
            read_only_hint: self.read_only,
            destructive_hint: !self.read_only && self.destructive,
            idempotent_hint: self.idempotent,
            open_world_hint: self.open_world,
        }
    }

    pub fn to_mcp_tool_json(&self) -> serde_json::Value {
        self.to_mcp_tool_json_with_mode(ConfirmMode::Off)
    }

    pub fn to_mcp_tool_json_with_mode(&self, confirm_mode: ConfirmMode) -> serde_json::Value {
        serde_json::json!({
            "name": self.name,
            "description": self.description,
            "inputSchema": schemas::input_schema_for(self.name, self.confirm_target, confirm_mode),
            "annotations": self.annotations(),
        })
    }
}

pub(super) const fn rd(
    name: &'static str,
    toolset: &'static str,
    description: &'static str,
) -> ToolSpec {
    ToolSpec {
        name,
        toolset,
        description,
        read_only: true,
        destructive: false,
        idempotent: true,
        open_world: false,
        confirm_target: None,
        optional: false,
    }
}

pub(super) const fn wr(
    name: &'static str,
    toolset: &'static str,
    idempotent: bool,
    description: &'static str,
) -> ToolSpec {
    ToolSpec {
        name,
        toolset,
        description,
        read_only: false,
        destructive: false,
        idempotent,
        open_world: false,
        confirm_target: None,
        optional: false,
    }
}

pub(super) const fn dst(
    name: &'static str,
    toolset: &'static str,
    idempotent: bool,
    target: &'static str,
    description: &'static str,
) -> ToolSpec {
    ToolSpec {
        name,
        toolset,
        description,
        read_only: false,
        destructive: true,
        idempotent,
        open_world: false,
        confirm_target: Some(target),
        optional: false,
    }
}

const TOTAL_TOOLS: usize =
    catalog_a::CATALOG_A.len() + catalog_b::CATALOG_B.len() + catalog_c::CATALOG_C.len();

const ALL_TOOLS_ARRAY: [ToolSpec; TOTAL_TOOLS] = {
    let mut out = [catalog_a::CATALOG_A[0]; TOTAL_TOOLS];
    let mut idx = 0;

    let mut i = 0;
    while i < catalog_a::CATALOG_A.len() {
        out[idx] = catalog_a::CATALOG_A[i];
        idx += 1;
        i += 1;
    }

    let mut j = 0;
    while j < catalog_b::CATALOG_B.len() {
        out[idx] = catalog_b::CATALOG_B[j];
        idx += 1;
        j += 1;
    }

    let mut k = 0;
    while k < catalog_c::CATALOG_C.len() {
        out[idx] = catalog_c::CATALOG_C[k];
        idx += 1;
        k += 1;
    }

    out
};

/// Complete registry of ALL 79 primary tools + 3 opt-in workflow tools = 82 tools matching
/// `src/mcp/toolPolicy.ts` 1-to-1.
pub const ALL_TOOLS: &[ToolSpec] = &ALL_TOOLS_ARRAY;

/// Dynamic toolset discovery meta-tools (3 tools) exposed when `dynamic_toolsets` / `agent` profile is active.
pub const DYNAMIC_META_TOOLS: &[ToolSpec] = &[
    rd(
        "xqueue_enable_toolsets",
        "monitoring",
        "Load groups of xqueue tools before using them.",
    ),
    ToolSpec {
        name: "xqueue_call_tool",
        toolset: "monitoring",
        description: "Call a loaded xqueue tool by name, for clients that do not refresh their tool list after xqueue_enable_toolsets.",
        read_only: false,
        destructive: true,
        idempotent: false,
        open_world: true,
        confirm_target: None,
        optional: false,
    },
    ToolSpec {
        name: "xqueue_find_tools",
        toolset: "monitoring",
        description: "Describe what you need in plain language to find the matching xqueue toolset and tools.",
        read_only: true,
        destructive: false,
        idempotent: true,
        open_world: true,
        confirm_target: None,
        optional: false,
    },
];

pub fn is_dynamic_meta_tool(name: &str) -> bool {
    DYNAMIC_META_TOOLS.iter().any(|t| t.name == name)
}

pub fn find_tool_spec(name: &str) -> Option<&'static ToolSpec> {
    ALL_TOOLS
        .iter()
        .chain(DYNAMIC_META_TOOLS.iter())
        .find(|t| t.name == name)
}

/// Extract the exact target string a destructive tool acts on (`confirmGuard.ts:120`).
pub fn confirm_target_value<'a>(
    spec: &ToolSpec,
    args: &'a serde_json::Map<String, serde_json::Value>,
) -> Option<&'a str> {
    let field = spec.confirm_target?;
    match field {
        "jobId" => args
            .get("jobId")
            .or_else(|| args.get("id"))
            .and_then(|v| v.as_str()),
        "id" => args
            .get("id")
            .or_else(|| args.get("webhookId"))
            .and_then(|v| v.as_str()),
        other => args.get(other).and_then(|v| v.as_str()),
    }
}

/// Check if a tool call requires confirmation (`confirm` must equal the exact target string,
/// NOT boolean `true`) under `ConfirmMode::Destructive` (`confirmGuard.ts:127-146`).
pub fn requires_confirmation(
    spec: &ToolSpec,
    mode: ConfirmMode,
    args: &serde_json::Map<String, serde_json::Value>,
) -> bool {
    if mode == ConfirmMode::Off || spec.confirm_target.is_none() {
        return false;
    }
    if spec.name == "xqueue_retry_completed"
        && args
            .get("jobId")
            .or_else(|| args.get("id"))
            .and_then(serde_json::Value::as_str)
            .is_some_and(|s| !s.is_empty())
    {
        return false;
    }
    let Some(target) = confirm_target_value(spec, args) else {
        return true;
    };
    if target.is_empty() {
        return true;
    }
    args.get("confirm").and_then(|v| v.as_str()) != Some(target)
}
