//! Flat HTTP dashboard endpoints matching `httpDashboardEndpoints.ts:76-285`.

use super::helpers::{client_storage_status, err_resp, json_resp, pct_decode};
use super::server::HttpState;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use std::collections::HashMap;
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::now_ms;
use xqueue_core::validation::validate_queue_name;

pub(super) async fn handle_dashboard_route(
    state: &HttpState,
    method: &Method,
    query: &HashMap<String, String>,
    segs: &[&str],
    req_origin: Option<&str>,
) -> Response {
    match segs {
        ["dashboard"] if *method == Method::GET => match state.backend.dashboard_overview().await {
            Ok(ov) => {
                let storage = client_storage_status(&ov.storage);
                let mut body = serde_json::json!({
                    "ok": true,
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
                    "crons": ov.crons,
                    "storage": storage,
                    "timestamp": ov.timestamp,
                });
                if let (Some(cl), Some(m)) = (ov.cluster, body.as_object_mut()) {
                    m.insert("cluster".into(), cl);
                }
                json_resp(body, StatusCode::OK, &state.cors, req_origin)
            }
            Err(_) => err_resp(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal server error",
                &state.cors,
                req_origin,
            ),
        },
        ["dashboard", "queues"] if *method == Method::GET => {
            let limit = query
                .get("limit")
                .and_then(|v| v.parse::<i64>().ok())
                .filter(|&n| n != 0)
                .unwrap_or(100)
                .clamp(1, 500) as usize;
            let offset = query
                .get("offset")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(0)
                .max(0) as usize;
            let all_queues = state.backend.dashboard_queues().await.unwrap_or_default();
            let total = all_queues.len();
            let queues: Vec<serde_json::Value> = all_queues
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|q| {
                    serde_json::json!({
                        "name": q.name,
                        "waiting": q.waiting,
                        "delayed": q.delayed,
                        "active": q.active,
                        "dlq": q.dlq,
                        "paused": q.paused,
                    })
                })
                .collect();
            json_resp(
                serde_json::json!({
                    "ok": true,
                    "queues": queues,
                    "total": total,
                    "limit": limit,
                    "offset": offset,
                    "timestamp": now_ms(),
                }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["dashboard", "queues", raw_q] if *method == Method::GET => {
            let queue = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            if let Err(e) = validate_queue_name(&queue) {
                return err_resp(
                    StatusCode::BAD_REQUEST,
                    e.to_string(),
                    &state.cors,
                    req_origin,
                );
            }
            let include_jobs = query.get("includeJobs").map(|s| s == "true").unwrap_or(false);
            match state.backend.dashboard_queue(&queue, include_jobs, 10).await {
                Ok(dq) => {
                    let dlq_preview: Vec<serde_json::Value> = dq
                        .dlq_preview
                        .iter()
                        .map(|e| {
                            serde_json::json!({
                                "id": e.job.id.to_string_owned(),
                                "data": msgpack_bytes_to_json(&e.job.data_msgpack),
                                "attempts": e.job.attempts,
                                "createdAt": e.job.created_at,
                            })
                        })
                        .collect();
                    let mut body = serde_json::json!({
                        "ok": true,
                        "name": dq.name,
                        "counts": dq.counts,
                        "paused": dq.paused,
                        "priorityCounts": dq.priority_counts,
                        "dlqPreview": dlq_preview,
                        "timestamp": dq.timestamp,
                    });
                    if let (Some(jobs), Some(m)) = (dq.jobs, body.as_object_mut()) {
                        m.insert("jobs".into(), jobs);
                    }
                    json_resp(body, StatusCode::OK, &state.cors, req_origin)
                }
                Err(e) => err_resp(
                    StatusCode::BAD_REQUEST,
                    e.to_string(),
                    &state.cors,
                    req_origin,
                ),
            }
        }
        _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
    }
}
