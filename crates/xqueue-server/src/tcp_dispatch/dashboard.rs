//! Dashboard overview and per-queue telemetry command handlers.

use super::DispatchContext;
use super::parse::{get_bool, get_i64, get_str};
use super::reply::{DispatchReply, error_reply, json_data, json_error};
use rmpv::Value;
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::now_ms;

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "DashboardOverview" => match b.dashboard_overview().await {
            Ok(ov) => {
                // TCP `DashboardOverview` returns `crons` as a flat array matching
                // `bunqueue-ref/src/infrastructure/server/handlers/dashboard.ts:116-123`
                // (HTTP `/dashboard` wraps it into `{ total, list, truncated }`).
                let crons = if let Some(list) = ov.crons.get("list").and_then(|v| v.as_array()) {
                    serde_json::Value::Array(list.clone())
                } else if ov.crons.is_array() {
                    ov.crons
                } else {
                    serde_json::json!([])
                };
                let mut payload = serde_json::json!({
                    "stats": {
                        "waiting": ov.stats.waiting,
                        "active": ov.stats.active,
                        "delayed": ov.stats.delayed,
                        "completed": ov.stats.completed,
                        "dlq": ov.stats.dlq,
                        "totalPushed": ov.stats.total_pushed,
                        "totalPulled": ov.stats.total_pulled,
                        "totalCompleted": ov.stats.total_completed,
                        "totalFailed": ov.stats.total_failed,
                        "uptime": ov.stats.uptime,
                    },
                    "throughput": ov.throughput,
                    "latency": ov.latency,
                    "memory": ov.memory,
                    "collections": ov.collections,
                    "workers": ov.workers,
                    "crons": crons,
                    "storage": ov.storage,
                    "timestamp": ov.timestamp,
                });
                if let (Some(cl), Some(m)) = (ov.cluster, payload.as_object_mut()) {
                    m.insert("cluster".into(), cl);
                }
                json_data(payload, req_id)
            }
            Err(e) => error_reply(e, req_id),
        },
        "DashboardQueues" => match b.dashboard_queues().await {
            Ok(queues) => json_data(
                serde_json::json!({ "queues": queues, "timestamp": now_ms() }),
                req_id,
            ),
            Err(e) => error_reply(e, req_id),
        },
        "DashboardQueue" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let include_jobs = get_bool(entries, "includeJobs").unwrap_or(false);
            let jobs_limit = get_i64(entries, "jobsLimit").unwrap_or(10).clamp(0, 50) as usize;
            let fetch_jobs = include_jobs && jobs_limit > 0;
            match b.dashboard_queue(queue, fetch_jobs, jobs_limit).await {
                Ok(dq) => {
                    let dlq_preview: Vec<serde_json::Value> = dq
                        .dlq_preview
                        .iter()
                        .map(|e| {
                            serde_json::json!({
                                "id": e.job.id.to_string(),
                                "data": msgpack_bytes_to_json(&e.job.data_msgpack),
                                "attempts": e.job.attempts,
                                "createdAt": e.job.created_at,
                            })
                        })
                        .collect();
                    let mut payload = serde_json::json!({
                        "name": dq.name,
                        "counts": dq.counts,
                        "paused": dq.paused,
                        "priorityCounts": dq.priority_counts,
                        "dlqPreview": dlq_preview,
                        "timestamp": dq.timestamp,
                    });
                    if let Some(m) = payload.as_object_mut() {
                        if let Some(jobs) = dq.jobs {
                            m.insert("jobs".into(), jobs);
                        } else if include_jobs {
                            m.insert(
                                "jobs".into(),
                                serde_json::json!({
                                    "waiting": [],
                                    "active": [],
                                    "delayed": [],
                                    "paused": [],
                                }),
                            );
                        }
                    }
                    json_data(payload, req_id)
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
