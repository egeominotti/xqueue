//! MCP static resources (5) and resource URI templates (2) matching `src/mcp/resources.ts`.

use super::McpContext;
use serde_json::{Map, Value, json};
use xqueue_client::Queue;
use xqueue_core::JobState;
use xqueue_core::error::{XQueueError, XResult};

const MAX_SUMMARY_ROWS: usize = 50;

pub(super) fn percent_decode_queue(raw: &str) -> XResult<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(XQueueError::Validation("Invalid percent-encoding in queue name".into()));
            }
            let hi = hex_val(bytes[i + 1])
                .ok_or_else(|| XQueueError::Validation("Invalid hex escape in queue name".into()))?;
            let lo = hex_val(bytes[i + 2])
                .ok_or_else(|| XQueueError::Validation("Invalid hex escape in queue name".into()))?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(out)
        .map_err(|_| XQueueError::Validation("Invalid UTF-8 in queue name".into()))?;
    if decoded.is_empty() || decoded.len() > 1024 {
        return Err(XQueueError::Validation("Invalid queue name".into()));
    }
    Ok(decoded)
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

impl McpContext {
    /// List all 5 static resources with descriptions matching `src/mcp/resources.ts`.
    pub fn list_resources(&self) -> Vec<Value> {
        vec![
            json!({
                "uri": "bunqueue://stats",
                "name": "stats",
                "description": "Overall queue server statistics",
                "mimeType": "application/json"
            }),
            json!({
                "uri": "bunqueue://queues",
                "name": "queues",
                "description": "All queues with job counts per state",
                "mimeType": "application/json"
            }),
            json!({
                "uri": "bunqueue://crons",
                "name": "crons",
                "description": "All scheduled cron jobs",
                "mimeType": "application/json"
            }),
            json!({
                "uri": "bunqueue://workers",
                "name": "workers",
                "description": "Active workers and their status",
                "mimeType": "application/json"
            }),
            json!({
                "uri": "bunqueue://webhooks",
                "name": "webhooks",
                "description": "Registered webhooks",
                "mimeType": "application/json"
            }),
        ]
    }

    /// List both resource URI templates with descriptions matching `src/mcp/resources.ts`.
    pub fn list_resource_templates(&self) -> Vec<Value> {
        vec![
            json!({
                "uriTemplate": "bunqueue://queue/{queue}",
                "name": "queue-diagnosis",
                "description": "Scoped read-only queue diagnosis with bounded safe samples",
                "mimeType": "application/json"
            }),
            json!({
                "uriTemplate": "bunqueue://queue/{queue}/jobs/{state}/{offset}/{limit}",
                "name": "queue-jobs-page",
                "description": "Scoped safe job page; state all or a supported job state; limit 1..100",
                "mimeType": "application/json"
            }),
        ]
    }

    pub(super) async fn list_queue_names(&self) -> XResult<Vec<String>> {
        let r = self.send_broker_cmd(json!({ "cmd": "ListQueues" })).await?;
        Ok(r.get("queues")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Read a static or templated `bunqueue://` resource URI.
    pub async fn read_resource(&self, uri: &str) -> XResult<Value> {
        let data = match uri {
            "bunqueue://stats" => self.send_broker_cmd(json!({ "cmd": "Stats" })).await?,
            "bunqueue://queues" => self.read_queues_with_counts().await?,
            "bunqueue://crons" => self.send_broker_cmd(json!({ "cmd": "CronList" })).await?,
            "bunqueue://workers" => self.send_broker_cmd(json!({ "cmd": "ListWorkers" })).await?,
            "bunqueue://webhooks" => self.send_broker_cmd(json!({ "cmd": "ListWebhooks" })).await?,
            other => self.read_templated_resource(other).await?,
        };
        Ok(json!({
            "contents": [{
                "uri": uri,
                "mimeType": "application/json",
                "text": serde_json::to_string_pretty(&data).unwrap_or_else(|_| "{}".into()),
            }]
        }))
    }

    async fn read_queues_with_counts(&self) -> XResult<Value> {
        let queues = self.list_queue_names().await?;
        let total = queues.len();
        let mut details = Vec::with_capacity(total.min(MAX_SUMMARY_ROWS));
        for q in queues.into_iter().take(MAX_SUMMARY_ROWS) {
            let counts = Queue::new(&q, self.transport.clone())
                .get_job_counts()
                .await
                .unwrap_or_default();
            details.push(json!({
                "name": q,
                "waiting": counts.waiting,
                "prioritized": counts.prioritized,
                "delayed": counts.delayed,
                "active": counts.active,
                "completed": counts.completed,
                "failed": counts.failed,
                "waiting-children": counts.waiting_children,
                "paused": counts.paused,
            }));
        }
        if total > details.len() {
            details.push(json!({
                "truncated": true,
                "total": total,
                "shown": details.len(),
            }));
        }
        Ok(Value::Array(details))
    }

    async fn read_templated_resource(&self, uri: &str) -> XResult<Value> {
        let Some(rest) = uri.strip_prefix("bunqueue://queue/") else {
            return Err(XQueueError::NotFound(format!("Unknown resource URI: {uri}")));
        };
        let parts: Vec<&str> = rest.split('/').collect();
        match parts.as_slice() {
            [raw_queue] => {
                let queue = percent_decode_queue(raw_queue)?;
                let qh = Queue::new(&queue, self.transport.clone());
                let counts = qh.get_job_counts().await?;
                let paused = qh.is_paused().await?;
                let dlq = qh.get_dlq_stats().await?;
                let mut lim_args = Map::new();
                lim_args.insert("queue".into(), json!(&queue));
                let limits = match self.dispatch_dlq_limits("bunqueue_get_queue_limits", &lim_args).await {
                    Some(Ok(v)) => v,
                    _ => Value::Null,
                };
                Ok(json!({
                    "queue": queue,
                    "counts": counts,
                    "paused": paused,
                    "dlq": dlq,
                    "limits": limits,
                }))
            }
            [raw_queue, "jobs", state, offset_str, limit_str] => {
                let queue = percent_decode_queue(raw_queue)?;
                let offset = offset_str.parse::<usize>().map_err(|_| {
                    XQueueError::Validation(format!("Invalid queue page offset '{offset_str}'"))
                })?;
                let limit = limit_str.parse::<usize>().map_err(|_| {
                    XQueueError::Validation(format!("Invalid queue page limit '{limit_str}'"))
                })?;
                if !(1..=100).contains(&limit) {
                    return Err(XQueueError::Validation(
                        "Invalid queue page parameters: limit must be between 1 and 100".into(),
                    ));
                }
                let state_opt = if *state == "all" {
                    None
                } else {
                    match JobState::from_str_opt(state) {
                        Some(st) if st != JobState::Unknown => Some(st),
                        _ => {
                            return Err(XQueueError::Validation(format!(
                                "Invalid queue page parameters: unsupported state '{state}'"
                            )));
                        }
                    }
                };
                let mut args = Map::new();
                args.insert("queue".into(), json!(queue));
                args.insert("offset".into(), json!(offset));
                args.insert("limit".into(), json!(limit));
                if let Some(st) = state_opt {
                    args.insert("state".into(), json!(st.as_str()));
                }
                self.dispatch_queues("bunqueue_list_jobs_page", &args)
                    .await
                    .unwrap_or_else(|| Err(XQueueError::Internal("list_jobs_page missing".into())))
            }
            _ => Err(XQueueError::NotFound(format!("Unknown resource URI: {uri}"))),
        }
    }
}
