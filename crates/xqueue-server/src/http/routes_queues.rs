//! Queue listing, summary, status, control, and worker inspection HTTP routes.

use super::helpers::{err_resp, json_resp, pct_decode, read_json_body, run_cmd};
use super::routes_queue_cfg::handle_queue_cfg_route;
use super::routes_queue_jobs::handle_queue_jobs_route;
use super::server::HttpState;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, Uri};
use axum::response::Response;
use std::collections::HashMap;

pub(super) async fn handle_queues_route(
    state: &HttpState,
    method: &Method,
    uri: &Uri,
    query: &HashMap<String, String>,
    segs: &[&str],
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    match segs {
        ["queues"] if *method == Method::GET => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "ListQueues" })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        // Bare JSON array matching `httpRouteQueues.ts:35-37` & `application/queue-manager/stats.ts:9-54`:
        // `[{ name, paused, counts: { waiting, prioritized, active, completed, failed, delayed } }]`
        ["queues", "summary"] if *method == Method::GET => {
            let dq_list = state.backend.dashboard_queues().await.unwrap_or_default();
            let mut summary = Vec::with_capacity(dq_list.len());
            for dq in dq_list {
                let jc = state
                    .backend
                    .get_job_counts(&dq.name)
                    .await
                    .unwrap_or_default();
                summary.push(serde_json::json!({
                    "name": dq.name,
                    "paused": dq.paused,
                    "counts": {
                        "waiting": dq.waiting,
                        "prioritized": dq.prioritized,
                        "active": dq.active,
                        "completed": jc.completed,
                        "failed": jc.failed,
                        "delayed": dq.delayed,
                    },
                }));
            }
            json_resp(
                serde_json::Value::Array(summary),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["queues", _, "jobs"] | ["queues", _, "jobs", _] => {
            handle_queue_jobs_route(state, method, uri, query, segs, req, req_origin).await
        }
        ["queues", raw_q, "counts"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(state, serde_json::json!({ "cmd": "GetJobCounts", "queue": q })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "count"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(state, serde_json::json!({ "cmd": "Count", "queue": q })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "priority-counts"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "GetCountsPerPriority", "queue": q }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "paused"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(state, serde_json::json!({ "cmd": "IsPaused", "queue": q })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, action @ ("pause" | "resume" | "drain" | "obliterate")]
            if *method == Method::POST =>
        {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let cmd = match *action {
                "pause" => "Pause",
                "resume" => "Resume",
                "drain" => "Drain",
                _ => "Obliterate",
            };
            let r = run_cmd(state, serde_json::json!({ "cmd": cmd, "queue": q })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, action @ ("clean" | "promote-jobs" | "retry-completed")]
            if *method == Method::POST =>
        {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            let cmd = match *action {
                "clean" => "Clean",
                "promote-jobs" => "PromoteJobs",
                _ => "RetryCompleted",
            };
            body.insert("cmd".into(), serde_json::json!(cmd));
            body.insert("queue".into(), serde_json::json!(q));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "workers"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let workers: Vec<serde_json::Value> = state
                .backend
                .list_workers()
                .await
                .unwrap_or_default()
                .into_iter()
                .filter(|(w, active)| *active && w.queues.contains(&q))
                .map(|(w, _)| {
                    serde_json::json!({
                        "id": w.id,
                        "name": w.name,
                        "queues": w.queues,
                        "concurrency": w.concurrency,
                        "registeredAt": w.registered_at,
                        "lastSeen": w.last_seen,
                        "activeJobs": w.active_jobs,
                        "processedJobs": w.processed_jobs,
                        "failedJobs": w.failed_jobs,
                    })
                })
                .collect();
            json_resp(
                serde_json::json!({ "ok": true, "workers": workers }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        _ => handle_queue_cfg_route(state, method, query, segs, req, req_origin).await,
    }
}
