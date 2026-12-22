//! CloudAgent remote job & DLQ commands (`commands/jobs.ts`).

use super::CloudAgent;
use super::redact::filter_cloud_payload;
use super::snapshot_items::map_command_job;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::{CompactJobId, JobInput, JobState};

fn parse_page(cmd: &serde_json::Value) -> (usize, usize, Vec<JobState>) {
    let limit = cmd.get("limit").and_then(|v| v.as_u64()).unwrap_or(50) as usize;
    let offset = cmd.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
    let states = match cmd.get("state").and_then(|v| v.as_str()) {
        Some(s) if !s.trim().is_empty() => s
            .split(',')
            .filter_map(|p| JobState::from_str_opt(p.trim()))
            .collect(),
        _ => vec![
            JobState::Waiting,
            JobState::Active,
            JobState::Delayed,
            JobState::Completed,
            JobState::Failed,
        ],
    };
    (limit, offset, states)
}

impl CloudAgent {
    pub(super) async fn execute_job_or_dlq_command(
        &self,
        action: &str,
        cmd: &serde_json::Value,
    ) -> Option<Result<serde_json::Value, String>> {
        let queue = cmd.get("queue").and_then(|v| v.as_str()).unwrap_or("");
        let job_id_str = cmd.get("jobId").and_then(|v| v.as_str()).unwrap_or("");
        let jid = CompactJobId::from_str_smart(job_id_str);
        let inc = self.config.include_job_data;
        let red = &self.config.redact_fields;

        let res: Result<serde_json::Value, String> = match action {
            "job:get" => match self.backend.get_job(&jid).await {
                Ok(None) => Ok(serde_json::json!({ "job": null })),
                Ok(Some(job)) => {
                    let mut view = map_command_job(&job, inc, red);
                    let logs = self
                        .backend
                        .get_logs(&jid, None, None, true)
                        .await
                        .map(|(l, _)| l)
                        .unwrap_or_default();
                    let raw_res = if inc {
                        self.backend
                            .get_result(&jid)
                            .await
                            .ok()
                            .flatten()
                            .and_then(|b| filter_cloud_payload(msgpack_bytes_to_json(&b), inc, red))
                    } else {
                        None
                    };
                    if let Some(m) = view.as_object_mut() {
                        m.insert("logs".into(), serde_json::to_value(logs).unwrap_or_default());
                        m.insert("result".into(), raw_res.unwrap_or(serde_json::Value::Null));
                    }
                    Ok(serde_json::json!({ "job": view }))
                }
                Err(e) => Err(e.to_string()),
            },
            "job:cancel" => match self.backend.cancel(&jid).await {
                Ok(()) => Ok(serde_json::json!({ "cancelled": true })),
                Err(_) => Ok(serde_json::json!({ "cancelled": false })),
            },
            "job:promote" => match self.backend.promote(&jid).await {
                Ok(()) => Ok(serde_json::json!({ "promoted": true })),
                Err(_) => Ok(serde_json::json!({ "promoted": false })),
            },
            "job:discard" => match self.backend.discard(&jid, None).await {
                Ok(()) => Ok(serde_json::json!({ "discarded": true })),
                Err(_) => Ok(serde_json::json!({ "discarded": false })),
            },
            "job:retry" => {
                if queue.is_empty() {
                    Ok(serde_json::json!({ "retried": 0 }))
                } else {
                    let target = (!job_id_str.is_empty()).then_some(&jid);
                    self.backend
                        .retry_dlq(queue, target, None, None)
                        .await
                        .map(|count| serde_json::json!({ "retried": count }))
                        .map_err(|e| e.to_string())
                }
            }
            "job:push" => {
                let data = cmd.get("data").cloned().unwrap_or_else(|| serde_json::json!({}));
                let mp = encode_js_safe_value(&json_to_rmpv(&data))
                    .map_err(|e| e.to_string())
                    .map(Vec::into_boxed_slice);
                match mp {
                    Ok(data_msgpack) => {
                        let mut input = JobInput {
                            name: cmd
                                .get("name")
                                .and_then(|v| v.as_str())
                                .unwrap_or("default")
                                .to_string(),
                            data_msgpack,
                            ..JobInput::default()
                        };
                        if let Some(p) = cmd.get("priority").and_then(|v| v.as_f64()) {
                            input.priority = p;
                        }
                        if let Some(d) = cmd.get("delay").and_then(|v| v.as_i64()) {
                            input.delay = d.max(0);
                        }
                        self.backend
                            .push(queue, input)
                            .await
                            .map(|j| serde_json::json!({ "jobId": j.id.to_string_owned(), "queue": queue }))
                            .map_err(|e| e.to_string())
                    }
                    Err(e) => Err(e),
                }
            }
            "job:priority" => {
                let prio = cmd.get("priority").and_then(|v| v.as_f64()).unwrap_or(0.0);
                self.backend
                    .change_priority(&jid, prio, None)
                    .await
                    .map(|_| serde_json::json!({ "changed": true }))
                    .map_err(|e| e.to_string())
            }
            "job:delay" => {
                let Some(delay) = cmd.get("delay").and_then(|v| v.as_i64()) else {
                    return Some(Err("delay must be a finite number".into()));
                };
                self.backend
                    .change_delay(&jid, delay.max(0), None)
                    .await
                    .map(|_| serde_json::json!({ "delayed": true }))
                    .map_err(|e| e.to_string())
            }
            "job:updateData" => {
                let data = cmd.get("data").cloned().unwrap_or(serde_json::Value::Null);
                match encode_js_safe_value(&json_to_rmpv(&data)) {
                    Ok(mp) => self
                        .backend
                        .update_job_data(&jid, mp.into_boxed_slice())
                        .await
                        .map(|_| serde_json::json!({ "updated": true }))
                        .map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                }
            }
            "job:clearLogs" => {
                let keep = cmd.get("keepLogs").and_then(|v| v.as_u64()).map(|n| n as usize);
                self.backend
                    .clear_logs(&jid, keep)
                    .await
                    .map(|_| serde_json::json!({ "cleared": true }))
                    .map_err(|e| e.to_string())
            }
            "job:logs" => self
                .backend
                .get_logs(&jid, None, None, true)
                .await
                .map(|(logs, _)| serde_json::json!({ "logs": logs }))
                .map_err(|e| e.to_string()),
            "job:result" => {
                let r = if inc {
                    self.backend
                        .get_result(&jid)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|b| filter_cloud_payload(msgpack_bytes_to_json(&b), inc, red))
                } else {
                    None
                };
                Ok(serde_json::json!({ "result": r }))
            }
            "job:list" => {
                let (limit, offset, states) = parse_page(cmd);
                let jobs = self
                    .backend
                    .get_jobs(queue, Some(states), offset, limit, true)
                    .await
                    .unwrap_or_default();
                let counts = self.backend.get_job_counts(queue).await.unwrap_or_default();
                let mapped: Vec<_> = jobs.iter().map(|j| map_command_job(j, inc, red)).collect();
                Ok(serde_json::json!({
                    "jobs": mapped,
                    "total": counts.waiting + counts.prioritized + counts.delayed,
                    "offset": offset,
                    "limit": limit,
                }))
            }
            "job:listAll" => {
                let (limit, offset, states) = parse_page(cmd);
                let qnames = self.backend.list_queues().await.unwrap_or_default();
                let mut all = Vec::new();
                for q in qnames {
                    if let Ok(jobs) = self
                        .backend
                        .get_jobs(&q, Some(states.clone()), 0, 500, true)
                        .await
                    {
                        all.extend(jobs.iter().map(|j| map_command_job(j, inc, red)));
                    }
                }
                all.sort_by(|a, b| b["timestamp"].as_i64().cmp(&a["timestamp"].as_i64()));
                let total = all.len();
                let page: Vec<_> = all.into_iter().skip(offset).take(limit).collect();
                Ok(serde_json::json!({ "jobs": page, "total": total, "offset": offset, "limit": limit }))
            }
            "dlq:get" => self
                .backend
                .get_dlq(queue, cmd.get("limit").and_then(|v| v.as_u64()).map(|n| n as usize), None)
                .await
                .map(|entries| {
                    let list: Vec<_> = entries
                        .iter()
                        .map(|e| {
                            let mut v = xqueue_core::codec::dlq_entry_to_json_value(e);
                            if !inc {
                                if let Some(jm) = v.get_mut("job").and_then(|j| j.as_object_mut()) {
                                    jm.remove("data");
                                }
                            } else if !red.is_empty() {
                                if let Some(d) = v.pointer_mut("/job/data") {
                                    super::redact::redact_json_value(d, red);
                                }
                            }
                            v
                        })
                        .collect();
                    let total = list.len();
                    serde_json::json!({ "entries": list, "total": total })
                })
                .map_err(|e| e.to_string()),
            "dlq:retry" => {
                let target = (!job_id_str.is_empty()).then_some(&jid);
                self.backend
                    .retry_dlq(queue, target, None, None)
                    .await
                    .map(|count| serde_json::json!({ "retried": count }))
                    .map_err(|e| e.to_string())
            }
            "dlq:purge" => self
                .backend
                .purge_dlq(queue)
                .await
                .map(|count| serde_json::json!({ "purged": count }))
                .map_err(|e| e.to_string()),
            _ => return None,
        };
        Some(res)
    }
}
