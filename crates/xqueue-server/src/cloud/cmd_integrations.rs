//! CloudAgent remote integration commands (`cron:*`, `webhook:*`, `s3:backup`).

use super::CloudAgent;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::{CronJob, now_ms};

impl CloudAgent {
    pub(super) async fn execute_integration_command(
        &self,
        action: &str,
        cmd: &serde_json::Value,
    ) -> Option<Result<serde_json::Value, String>> {
        let queue = cmd.get("queue").and_then(|v| v.as_str()).unwrap_or("");
        let res = match action {
            "cron:list" => self
                .backend
                .list_crons()
                .await
                .map(|crons| serde_json::json!({ "crons": crons }))
                .map_err(|e| e.to_string()),
            "cron:upsert" => {
                let name = cmd
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let _ = self.backend.delete_cron(&name).await;
                let data = cmd
                    .get("data")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                let data_mp = match encode_js_safe_value(&json_to_rmpv(&data)) {
                    Ok(v) => v.into_boxed_slice(),
                    Err(e) => return Some(Err(e.to_string())),
                };
                let cron = CronJob {
                    name,
                    job_name: "default".to_string(),
                    queue: queue.to_string(),
                    data_msgpack: data_mp,
                    schedule: cmd
                        .get("schedule")
                        .and_then(|v| v.as_str())
                        .map(ToString::to_string),
                    repeat_every: cmd.get("repeatEvery").and_then(|v| v.as_i64()),
                    priority: cmd.get("priority").and_then(|v| v.as_f64()).unwrap_or(0.0),
                    next_run: now_ms(),
                    executions: 0,
                    max_limit: cmd.get("maxLimit").and_then(|v| v.as_u64()),
                    timezone: cmd
                        .get("timezone")
                        .and_then(|v| v.as_str())
                        .map(ToString::to_string),
                    unique_key: None,
                    dedup: None,
                    skip_missed_on_restart: false,
                    skip_if_no_worker: false,
                    prevent_overlap: false,
                    job_options: None,
                    start_date: None,
                    end_date: None,
                    scheduler_key: None,
                };
                self.backend
                    .add_cron(cron, false)
                    .await
                    .map(|c| serde_json::json!({ "name": c.name, "nextRun": c.next_run }))
                    .map_err(|e| e.to_string())
            }
            "cron:delete" => {
                let name = cmd.get("name").and_then(|v| v.as_str()).unwrap_or("");
                self.backend
                    .delete_cron(name)
                    .await
                    .map(|deleted| serde_json::json!({ "deleted": deleted }))
                    .map_err(|e| e.to_string())
            }
            "webhook:list" => self
                .backend
                .list_webhooks()
                .await
                .map(|webhooks| serde_json::json!({ "webhooks": webhooks }))
                .map_err(|e| e.to_string()),
            "webhook:add" => {
                let url = cmd
                    .get("url")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let Some(arr) = cmd.get("events").and_then(|v| v.as_array()) else {
                    return Some(Err("events must be an array".to_string()));
                };
                let events: Vec<String> = arr
                    .iter()
                    .filter_map(|v| v.as_str().map(ToString::to_string))
                    .collect();
                let q = cmd
                    .get("queue")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string);
                let sec = cmd
                    .get("secret")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string);
                self.backend
                    .add_webhook(url, events, q, sec)
                    .await
                    .map(|w| serde_json::json!({ "id": w.id, "url": w.url, "events": w.events }))
                    .map_err(|e| e.to_string())
            }
            "webhook:remove" => {
                let wid = cmd.get("webhookId").and_then(|v| v.as_str()).unwrap_or("");
                self.backend
                    .remove_webhook(wid)
                    .await
                    .map(|removed| serde_json::json!({ "removed": removed }))
                    .map_err(|e| e.to_string())
            }
            "webhook:set-enabled" => {
                let wid = cmd.get("webhookId").and_then(|v| v.as_str()).unwrap_or("");
                let enabled = cmd.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
                self.backend
                    .set_webhook_enabled(wid, enabled)
                    .await
                    .map(|updated| serde_json::json!({ "updated": updated }))
                    .map_err(|e| e.to_string())
            }
            "s3:backup" => match &self.s3_backup {
                Some(mgr) => mgr
                    .backup_now()
                    .await
                    .map(|meta| serde_json::to_value(meta).unwrap_or_default())
                    .map_err(|e| e.to_string()),
                None => Err("S3 backup not configured".to_string()),
            },
            _ => return None,
        };
        Some(res)
    }
}
