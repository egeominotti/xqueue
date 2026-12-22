//! CloudAgent remote command dispatcher & queue commands (`commandHandler.ts`, `commands/queues.ts`).

use super::CloudAgent;
use super::snapshot_items::map_command_job;
use xqueue_core::{DlqConfig, JobState, StallConfig};

impl CloudAgent {
    /// Execute a colon-delimited remote command and return `{ type: "command_result", id, success, data?, error? }`.
    pub(super) async fn execute_remote_command(&self, cmd: &serde_json::Value) -> serde_json::Value {
        let id = cmd.get("id").cloned().unwrap_or(serde_json::Value::Null);
        let action = cmd.get("action").and_then(|v| v.as_str()).unwrap_or("");

        let result: Result<serde_json::Value, String> = if action == "snapshot:get" {
            Ok(self.collect_snapshot(false, None).await)
        } else if let Some(res) = self.execute_job_or_dlq_command(action, cmd).await {
            res
        } else if let Some(res) = self.execute_integration_command(action, cmd).await {
            res
        } else {
            self.execute_queue_command(action, cmd).await
        };

        match result {
            Ok(data) => serde_json::json!({
                "type": "command_result",
                "id": id,
                "success": true,
                "data": data,
            }),
            Err(error) => serde_json::json!({
                "type": "command_result",
                "id": id,
                "success": false,
                "error": error,
            }),
        }
    }

    async fn execute_queue_command(
        &self,
        action: &str,
        cmd: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let queue = cmd.get("queue").and_then(|v| v.as_str()).unwrap_or("");
        match action {
            "queue:pause" => self
                .backend
                .pause(queue)
                .await
                .map(|_| serde_json::json!({ "queue": queue, "paused": true }))
                .map_err(|e| e.to_string()),
            "queue:resume" => self
                .backend
                .resume(queue)
                .await
                .map(|_| serde_json::json!({ "queue": queue, "paused": false }))
                .map_err(|e| e.to_string()),
            "queue:drain" => self
                .backend
                .drain(queue)
                .await
                .map(|drained| serde_json::json!({ "queue": queue, "drained": drained }))
                .map_err(|e| e.to_string()),
            "queue:obliterate" => self
                .backend
                .obliterate(queue, true, None)
                .await
                .map(|_| serde_json::json!({ "queue": queue, "obliterated": true }))
                .map_err(|e| e.to_string()),
            "queue:clean" => {
                let grace = cmd
                    .get("graceMs")
                    .or_else(|| cmd.get("grace"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                let state = cmd
                    .get("state")
                    .and_then(|v| v.as_str())
                    .and_then(JobState::from_str_opt);
                let limit = cmd
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize);
                self.backend
                    .clean(queue, grace, state, limit)
                    .await
                    .map(|ids| {
                        serde_json::json!({ "queue": queue, "cleaned": ids.len(), "ids": ids })
                    })
                    .map_err(|e| e.to_string())
            }
            "queue:promoteAll" => {
                let limit = cmd
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| n.min(10_000) as usize)
                    .unwrap_or(1_000);
                self.backend
                    .promote_jobs(queue, Some(limit))
                    .await
                    .map(|promoted| serde_json::json!({ "queue": queue, "promoted": promoted }))
                    .map_err(|e| e.to_string())
            }
            "queue:retryCompleted" => self
                .backend
                .retry_completed(queue, None, None, None)
                .await
                .map(|retried| serde_json::json!({ "queue": queue, "retried": retried }))
                .map_err(|e| e.to_string()),
            "queue:rateLimit" => {
                let max = cmd.get("max").and_then(|v| v.as_u64()).unwrap_or(100);
                self.backend
                    .set_rate_limit(queue, max, None, None)
                    .await
                    .map(|_| serde_json::json!({ "queue": queue, "rateLimit": max }))
                    .map_err(|e| e.to_string())
            }
            "queue:clearRateLimit" => self
                .backend
                .clear_rate_limit(queue)
                .await
                .map(|_| serde_json::json!({ "queue": queue, "rateLimit": null }))
                .map_err(|e| e.to_string()),
            "queue:concurrency" => {
                let conc = cmd.get("concurrency").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
                self.backend
                    .set_concurrency(queue, conc, None)
                    .await
                    .map(|_| serde_json::json!({ "queue": queue, "concurrency": conc }))
                    .map_err(|e| e.to_string())
            }
            "queue:clearConcurrency" => self
                .backend
                .clear_concurrency(queue)
                .await
                .map(|_| serde_json::json!({ "queue": queue, "concurrency": null }))
                .map_err(|e| e.to_string()),
            "queue:stallConfig" => {
                let mut cfg = self.backend.get_stall_config(queue).await.unwrap_or_default();
                if let Some(c) = cmd.get("config").and_then(|v| v.as_object()) {
                    if let Some(v) = c.get("enabled").and_then(|v| v.as_bool()) { cfg.enabled = v; }
                    if let Some(v) = c.get("stallInterval").and_then(|v| v.as_i64()) { cfg.stall_interval = v.max(100); }
                    if let Some(v) = c.get("maxStalls").and_then(|v| v.as_u64()) { cfg.max_stalls = v as u32; }
                    if let Some(v) = c.get("gracePeriod").and_then(|v| v.as_i64()) { cfg.grace_period = v.max(0); }
                }
                let out = serde_json::to_value(&cfg).unwrap_or_default();
                self.backend
                    .set_stall_config(queue, cfg)
                    .await
                    .map(|_| serde_json::json!({ "queue": queue, "stallConfig": out }))
                    .map_err(|e| e.to_string())
            }
            "queue:dlqConfig" => {
                let mut cfg = self.backend.get_dlq_config(queue).await.unwrap_or_default();
                if let Some(c) = cmd.get("config").and_then(|v| v.as_object()) {
                    if let Some(v) = c.get("autoRetry").and_then(|v| v.as_bool()) { cfg.auto_retry = v; }
                    if let Some(v) = c.get("autoRetryInterval").and_then(|v| v.as_i64()) { cfg.auto_retry_interval = v.max(1000); }
                    if let Some(v) = c.get("maxAutoRetries").and_then(|v| v.as_u64()) { cfg.max_auto_retries = v as u32; }
                    if let Some(v) = c.get("maxAge").and_then(|v| v.as_i64()) { cfg.max_age = Some(v); }
                    if let Some(v) = c.get("maxEntries").and_then(|v| v.as_u64()) { cfg.max_entries = v as usize; }
                }
                let out = serde_json::to_value(&cfg).unwrap_or_default();
                self.backend
                    .set_dlq_config(queue, cfg)
                    .await
                    .map(|_| serde_json::json!({ "queue": queue, "dlqConfig": out }))
                    .map_err(|e| e.to_string())
            }
            "queue:detail" => {
                let paused = self.backend.is_paused(queue).await.unwrap_or(false);
                let counts = self.backend.get_job_counts(queue).await.unwrap_or_default();
                let stall: StallConfig = self.backend.get_stall_config(queue).await.unwrap_or_default();
                let dlq_cfg: DlqConfig = self.backend.get_dlq_config(queue).await.unwrap_or_default();
                let dlq_entries: Vec<_> = self
                    .backend
                    .get_dlq(queue, Some(50), None)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .map(|e| serde_json::json!({
                        "jobId": e.job.id.to_string_owned(),
                        "reason": e.reason.as_str(),
                        "error": e.error,
                        "enteredAt": e.entered_at,
                        "retryCount": e.retry_count,
                    }))
                    .collect();
                let jobs: Vec<_> = self
                    .backend
                    .get_jobs(queue, None, 0, 50, true)
                    .await
                    .unwrap_or_default()
                    .iter()
                    .map(|j| map_command_job(j, self.config.include_job_data, &self.config.redact_fields))
                    .collect();
                Ok(serde_json::json!({
                    "queue": queue,
                    "paused": paused,
                    "counts": counts,
                    "stallConfig": {
                        "enabled": stall.enabled,
                        "stallInterval": stall.stall_interval,
                        "maxStalls": stall.max_stalls,
                    },
                    "dlqConfig": {
                        "maxRetries": dlq_cfg.max_auto_retries,
                        "maxAge": dlq_cfg.max_age.unwrap_or(0),
                    },
                    "dlqEntries": dlq_entries,
                    "jobs": jobs,
                }))
            }
            "queue:list" => {
                let dq = self.backend.dashboard_queues().await.unwrap_or_default();
                Ok(serde_json::json!({ "queues": dq }))
            }
            "stats:refresh" => self
                .backend
                .stats()
                .await
                .map(|s| serde_json::to_value(s).unwrap_or_default())
                .map_err(|e| e.to_string()),
            _ => Err(format!("Unknown command: {action}")),
        }
    }
}
