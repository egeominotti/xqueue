//! Debug, metrics, stats, crons, webhooks, and workers HTTP routes.

use super::helpers::{cmd_json_resp, err_resp, json_resp, pct_decode, read_json_body, run_cmd};
use super::server::HttpState;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use xqueue_engine::prometheus::process_rss_bytes;

fn rss_mib() -> u64 {
    (process_rss_bytes() as f64 / 1024.0 / 1024.0).round() as u64
}

pub(super) async fn handle_resources_route(
    state: &HttpState,
    method: &Method,
    segs: &[&str],
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    match segs {
        // ---- DEBUG & MONITORING ----
        ["gc"] if *method == Method::POST => {
            let before_mb = rss_mib();
            let _ = state.backend.compact_memory().await;
            let after_mb = rss_mib();
            json_resp(
                serde_json::json!({
                    "ok": true,
                    "before": { "heapUsed": before_mb, "heapTotal": before_mb, "rss": before_mb },
                    "after": { "heapUsed": after_mb, "heapTotal": after_mb, "rss": after_mb },
                }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["heapstats"] if *method == Method::GET => {
            let mem_mb = rss_mib();
            let collections = state.backend.memory_stats().await.unwrap_or_default();
            json_resp(
                serde_json::json!({
                    "ok": true,
                    "memory": { "heapUsed": mem_mb, "heapTotal": mem_mb, "rss": mem_mb },
                    "heap": {
                        "objectCount": 0,
                        "protectedCount": 0,
                        "globalCount": 0,
                    },
                    "collections": collections,
                    "topObjectTypes": [],
                }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["stats"] if *method == Method::GET => {
            let s = state.backend.stats().await.unwrap_or_default();
            let collections = state.backend.memory_stats().await.unwrap_or_default();
            let mem_mb = rss_mib();
            json_resp(
                serde_json::json!({
                    "ok": true,
                    "stats": {
                        "waiting": s.waiting,
                        "prioritized": s.prioritized,
                        "delayed": s.delayed,
                        "active": s.active,
                        "dlq": s.dlq,
                        "completed": s.completed,
                        "waiting-children": s.waiting_children,
                        "totalPushed": s.total_pushed,
                        "totalPulled": s.total_pulled,
                        "totalCompleted": s.total_completed,
                        "totalFailed": s.total_failed,
                        "uptime": s.uptime,
                        "cronJobs": s.cron_jobs,
                        "cronPending": s.cron_pending,
                        "pushPerSec": s.push_per_sec,
                        "pullPerSec": s.pull_per_sec,
                        "completePerSec": s.complete_per_sec,
                        "failPerSec": s.fail_per_sec,
                    },
                    "memory": {
                        "heapUsed": mem_mb,
                        "heapTotal": mem_mb,
                        "rss": mem_mb,
                        "external": 0,
                        "arrayBuffers": 0,
                    },
                    "collections": collections,
                }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["metrics"] if *method == Method::GET => {
            let s = state.backend.stats().await.unwrap_or_default();
            json_resp(
                serde_json::json!({
                    "ok": true,
                    "metrics": {
                        "totalPushed": s.total_pushed,
                        "totalPulled": s.total_pulled,
                        "totalCompleted": s.total_completed,
                        "totalFailed": s.total_failed,
                    }
                }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["ping"] if *method == Method::GET => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "Ping" })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["storage"] if *method == Method::GET => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "StorageStatus" })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }

        // ---- CRONS ----
        ["crons"] if *method == Method::GET => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "CronList" })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["crons"] if *method == Method::POST => {
            let mut body = match read_json_body(req, false).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("Cron"));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ["crons", raw_name] if *method == Method::GET => {
            let name = match pct_decode(raw_name) {
                Ok(n) => n,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(state, serde_json::json!({ "cmd": "CronGet", "name": name })).await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ["crons", raw_name] if *method == Method::DELETE => {
            let name = match pct_decode(raw_name) {
                Ok(n) => n,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(state, serde_json::json!({ "cmd": "CronDelete", "name": name })).await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }

        // ---- WEBHOOKS ----
        ["webhooks"] if *method == Method::GET => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "ListWebhooks" })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["webhooks"] if *method == Method::POST => {
            let mut body = match read_json_body(req, false).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("AddWebhook"));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ["webhooks", id] if *method == Method::DELETE => {
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "RemoveWebhook", "webhookId": id }),
            )
            .await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ["webhooks", id, "enabled"] if *method == Method::PUT => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("SetWebhookEnabled"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }

        // ---- WORKERS ----
        ["workers"] if *method == Method::GET => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "ListWorkers" })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["workers"] if *method == Method::POST => {
            let mut body = match read_json_body(req, false).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("RegisterWorker"));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ["workers", id] if *method == Method::DELETE => {
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "UnregisterWorker", "workerId": id }),
            )
            .await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ["workers", id, "heartbeat"] if *method == Method::POST => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("Heartbeat"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }

        _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
    }
}
