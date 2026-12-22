//! MCP handlers for the `monitoring` toolset (`bunqueue_get_capabilities` + 7 monitoring tools).

use super::{McpContext, req_str};
use crate::policy::ConfirmMode;
use std::collections::HashSet;
use xqueue_client::{ClientTransport, Queue};
use xqueue_core::error::XResult;

impl McpContext {
    pub(super) async fn dispatch_monitoring(
        &self,
        name: &str,
        args: &serde_json::Map<String, serde_json::Value>,
        session_toolsets: &HashSet<String>,
    ) -> Option<XResult<serde_json::Value>> {
        let res = match name {
            "bunqueue_get_capabilities" => Ok(serde_json::json!({
                "server": "xqueue-mcp",
                "compatVersion": "2.10.2",
                "protocolVersion": 3,
                "confirmMode": if self.config.confirm_mode == ConfirmMode::Destructive { "destructive" } else { "off" },
                "workflowEnabled": self.workflow_store.is_some(),
                "toolsets": session_toolsets.iter().cloned().collect::<Vec<_>>(),
            })),
            "bunqueue_get_stats" => {
                self.send_broker_cmd(serde_json::json!({ "cmd": "Stats" }))
                    .await
            }
            "bunqueue_diagnose_queue" => async {
                let q = req_str(args, "queue")?;
                let qh = Queue::new(q, self.transport.clone());
                let counts = qh.get_job_counts().await?;
                let paused = qh.is_paused().await?;
                let dlq = qh.get_dlq_stats().await?;
                Ok(serde_json::json!({
                    "queue": q,
                    "paused": paused,
                    "counts": counts,
                    "dlq": dlq,
                }))
            }
            .await,
            "bunqueue_get_per_queue_stats" => match &self.transport {
                ClientTransport::Embedded(b) => async {
                    Ok(serde_json::json!({ "queues": b.dashboard_queues().await? }))
                }
                .await,
                ClientTransport::Tcp(c) => {
                    c.send(serde_json::json!({ "cmd": "DashboardQueues" }))
                        .await
                }
            },
            "bunqueue_get_memory_stats" => match &self.transport {
                ClientTransport::Embedded(b) => async {
                    Ok(serde_json::to_value(b.memory_stats().await?).unwrap_or_default())
                }
                .await,
                ClientTransport::Tcp(c) => c.send(serde_json::json!({ "cmd": "Metrics" })).await,
            },
            "bunqueue_get_storage_status" => {
                self.send_broker_cmd(serde_json::json!({ "cmd": "StorageStatus" }))
                    .await
            }
            "bunqueue_get_prometheus_metrics" => {
                self.send_broker_cmd(serde_json::json!({ "cmd": "Prometheus" }))
                    .await
            }
            "bunqueue_compact_memory" => {
                self.send_broker_cmd(serde_json::json!({ "cmd": "CompactMemory" }))
                    .await
            }
            _ => return None,
        };
        Some(res)
    }
}
