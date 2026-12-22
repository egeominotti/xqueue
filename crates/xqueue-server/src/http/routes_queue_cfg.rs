//! Queue DLQ, rate-limit, concurrency, stall-config, and dlq-config HTTP routes.

use super::helpers::{err_resp, json_resp, pct_decode, read_json_body, run_cmd};
use super::server::HttpState;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use std::collections::HashMap;
use xqueue_core::codec::dlq_entry_to_json_value;

fn parse_optional_trunc_int(raw: Option<&String>) -> Option<i64> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let f = s.parse::<f64>().ok()?;
    if f.is_finite() {
        Some(f.trunc() as i64)
    } else {
        None
    }
}

pub(super) async fn handle_queue_cfg_route(
    state: &HttpState,
    method: &Method,
    query: &HashMap<String, String>,
    segs: &[&str],
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    match segs {
        ["queues", raw_q, "dlq", "stats"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let stats = state.backend.get_dlq_stats(&q).await.unwrap_or_default();
            json_resp(
                serde_json::json!({ "ok": true, "stats": stats }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["queues", raw_q, "dlq"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let all = state.backend.get_dlq(&q, None, None).await.unwrap_or_default();
            let total = all.len();
            let offset = parse_optional_trunc_int(query.get("offset"))
                .unwrap_or(0)
                .max(0) as usize;
            let limit = parse_optional_trunc_int(query.get("limit"));
            let entries: Vec<serde_json::Value> = match limit {
                Some(lim) => all
                    .iter()
                    .skip(offset)
                    .take(lim.max(0) as usize)
                    .map(dlq_entry_to_json_value)
                    .collect(),
                None => all
                    .iter()
                    .skip(offset)
                    .map(dlq_entry_to_json_value)
                    .collect(),
            };
            json_resp(
                serde_json::json!({ "ok": true, "entries": entries, "total": total }),
                StatusCode::OK,
                &state.cors,
                req_origin,
            )
        }
        ["queues", raw_q, "dlq", "retry"] if *method == Method::POST => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("RetryDlq"));
            body.insert("queue".into(), serde_json::json!(q));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "dlq", "purge"] if *method == Method::POST => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(state, serde_json::json!({ "cmd": "PurgeDlq", "queue": q })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "rate-limit"] if *method == Method::PUT => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("RateLimit"));
            body.insert("queue".into(), serde_json::json!(q));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "rate-limit"] if *method == Method::DELETE => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "RateLimitClear", "queue": q }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "concurrency"] if *method == Method::PUT => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            if let Some(c) = body.get("concurrency").cloned() {
                body.insert("limit".into(), c);
            }
            body.insert("cmd".into(), serde_json::json!("SetConcurrency"));
            body.insert("queue".into(), serde_json::json!(q));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "concurrency"] if *method == Method::DELETE => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "ClearConcurrency", "queue": q }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "stall-config"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "GetStallConfig", "queue": q }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "stall-config"] if *method == Method::PUT => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            let cfg = body
                .get("config")
                .cloned()
                .unwrap_or(serde_json::Value::Object(body));
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "SetStallConfig", "queue": q, "config": cfg }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "dlq-config"] if *method == Method::GET => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "GetDlqConfig", "queue": q }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "dlq-config"] if *method == Method::PUT => {
            let q = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            let cfg = body
                .get("config")
                .cloned()
                .unwrap_or(serde_json::Value::Object(body));
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "SetDlqConfig", "queue": q, "config": cfg }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
    }
}
