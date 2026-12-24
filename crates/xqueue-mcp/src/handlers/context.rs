//! MCP execution context, toolset allowlist & confirm-guard enforcement, and top-level dispatch.

use super::{HttpHandlerRegistry, tool_error, tool_ok};
use crate::policy::{
    ALL_TOOLS, DYNAMIC_META_TOOLS, McpConfig, find_tool_spec, is_dynamic_meta_tool,
    requires_confirmation,
};
use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::sync::Arc;
use xqueue_client::ClientTransport;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_engine::backend::PrometheusBackupMetrics;
use xqueue_workflow::SqliteWorkflowStore;

/// Per-session / server MCP execution context.
pub struct McpContext {
    pub config: McpConfig,
    pub transport: ClientTransport,
    pub workflow_store: Option<Arc<SqliteWorkflowStore>>,
    pub http_handlers: HttpHandlerRegistry,
}

impl McpContext {
    pub fn new(config: McpConfig, transport: ClientTransport) -> XResult<Self> {
        let workflow_store = if let Some(ref wf_path) = config.workflow_db {
            Some(Arc::new(SqliteWorkflowStore::open(wf_path)?))
        } else {
            None
        };
        let http_handlers =
            HttpHandlerRegistry::new(transport.clone(), config.allow_private_handlers);
        Ok(Self {
            config,
            transport,
            workflow_store,
            http_handlers,
        })
    }

    pub fn list_visible_tools(&self, session_toolsets: &HashSet<String>) -> Vec<Value> {
        let has_wf = self.workflow_store.is_some();
        let mode = self.config.confirm_mode;
        let mut out: Vec<Value> = ALL_TOOLS
            .iter()
            .filter(|t| (!t.optional || has_wf) && session_toolsets.contains(t.toolset))
            .map(|t| t.to_mcp_tool_json_with_mode(mode))
            .collect();
        if self.config.dynamic_toolsets {
            for meta in DYNAMIC_META_TOOLS {
                out.push(meta.to_mcp_tool_json_with_mode(mode));
            }
        }
        out
    }

    /// Execute any registered MCP tool by name with session-toolset allowlist & confirm-guard checks.
    pub async fn call_tool(
        &self,
        name: &str,
        args: &Map<String, Value>,
        session_toolsets: &mut HashSet<String>,
    ) -> Value {
        let Some(spec) = find_tool_spec(name) else {
            return tool_error(format!("Unknown MCP tool: '{name}'"));
        };
        if spec.optional && self.workflow_store.is_none() {
            return tool_error("Workflow tools require XQUEUE_MCP_WORKFLOW_DB to be configured");
        }

        if is_dynamic_meta_tool(name) {
            if !self.config.dynamic_toolsets {
                return tool_error(format!("Unknown MCP tool: '{name}'"));
            }
            if let Some(meta_res) = self.call_dynamic_meta_tool(name, args, session_toolsets).await {
                return meta_res;
            }
        }

        // Enforce `session_toolsets` allowlist (`toolsets.ts:212-222`)
        if !is_dynamic_meta_tool(name) && !session_toolsets.contains(spec.toolset) {
            return tool_error(format!(
                "{name} is not loaded; call xqueue_enable_toolsets with [\"{}\"] first",
                spec.toolset
            ));
        }

        // Destructive confirmation guard requiring exact target string (`confirmGuard.ts:127-146`)
        if requires_confirmation(spec, self.config.confirm_mode, args) {
            return self.build_confirm_refusal(spec, args).await;
        }

        match self.dispatch_tool(name, args, session_toolsets).await {
            Ok(data) => tool_ok(data),
            Err(e) => tool_error(e.to_string()),
        }
    }

    pub(super) async fn send_broker_cmd(&self, cmd: Value) -> XResult<Value> {
        match &self.transport {
            ClientTransport::Tcp(c) => c.send(cmd).await,
            ClientTransport::Embedded(b) => {
                let c = cmd.get("cmd").and_then(Value::as_str).unwrap_or("");
                match c {
                    "ListQueues" => Ok(json!({ "ok": true, "queues": b.list_queues().await? })),
                    "Stats" => {
                        let s = b.stats().await?;
                        Ok(json!({ "ok": true, "stats": {
                            "waiting": s.waiting, "active": s.active, "delayed": s.delayed,
                            "dlq": s.dlq, "completed": s.completed, "failed": s.total_failed,
                            "uptime": s.uptime, "pushPerSec": s.push_per_sec, "pullPerSec": s.pull_per_sec,
                        }}))
                    }
                    "StorageStatus" => Ok(json!({ "ok": true, "data": b.storage_status().await? })),
                    "CompactMemory" => {
                        b.compact_memory().await?;
                        Ok(json!({ "ok": true }))
                    }
                    "Prometheus" => {
                        let txt = b
                            .prometheus_metrics(0, 0, 0, &PrometheusBackupMetrics::default())
                            .await?;
                        Ok(json!({ "ok": true, "data": { "metrics": txt } }))
                    }
                    "ListWorkers" => {
                        let ws = b.list_workers().await?;
                        let list: Vec<_> = ws
                            .into_iter()
                            .map(|(w, a)| {
                                json!({
                                    "id": w.id, "name": w.name, "queues": w.queues,
                                    "concurrency": w.concurrency,
                                    "lastHeartbeat": w.last_seen,
                                    "status": if a { "active" } else { "stale" }
                                })
                            })
                            .collect();
                        Ok(json!({ "ok": true, "data": { "workers": list } }))
                    }
                    "ListWebhooks" => {
                        Ok(json!({ "ok": true, "data": { "webhooks": b.list_webhooks().await? } }))
                    }
                    "CronList" => Ok(json!({ "ok": true, "crons": b.list_crons().await? })),
                    _ => Err(XQueueError::Validation(format!(
                        "Embedded MCP fast-path unsupported for raw command '{c}'"
                    ))),
                }
            }
        }
    }

    pub(super) async fn dispatch_tool(
        &self,
        name: &str,
        args: &Map<String, Value>,
        session_toolsets: &HashSet<String>,
    ) -> XResult<Value> {
        if let Some(res) = self.dispatch_jobs(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_job_control(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_processing(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_queues(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_dlq_limits(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_cron(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_flows(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_workers_webhooks(name, args).await {
            return res;
        }
        if let Some(res) = self.dispatch_monitoring(name, args, session_toolsets).await {
            return res;
        }
        if let Some(res) = self.dispatch_workflows(name, args).await {
            return res;
        }
        Err(XQueueError::Validation(format!("Unhandled MCP tool: '{name}'")))
    }
}
