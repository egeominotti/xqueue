//! Top-level `/jobs/*` router covering batch operations, custom ID lookup, get, and cancel.

use super::fast_batch_ack::try_fast_http_ack_batch;
use super::helpers::{
    cmd_json_resp, err_resp, json_resp, pct_decode, read_json_body, read_json_body_bytes, run_cmd,
};
use super::routes_job_adv::handle_job_adv_route;
use super::routes_job_ctrl::handle_job_ctrl_route;
use super::server::HttpState;
use axum::body::Body;
use axum::http::header::HeaderMap;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use std::collections::HashMap;

pub(super) async fn handle_jobs_route(
    state: HttpState,
    method: &Method,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    segs: &[&str],
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    match segs {
        ["jobs", "ack-batch"] if *method == Method::POST => {
            let bytes = match read_json_body_bytes(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            if let Some(resp) = try_fast_http_ack_batch(&state, &bytes, req_origin) {
                return resp;
            }
            let mut body = if bytes.is_empty() {
                serde_json::Map::new()
            } else {
                match serde_json::from_slice::<serde_json::Value>(&bytes) {
                    Ok(serde_json::Value::Object(m)) => m,
                    Ok(_) => return err_resp(StatusCode::BAD_REQUEST, "Invalid JSON body (expected object)", &state.cors, req_origin),
                    Err(_) => return err_resp(StatusCode::BAD_REQUEST, "Invalid JSON body", &state.cors, req_origin),
                }
            };
            body.insert("cmd".into(), serde_json::json!("ACKB"));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ["jobs", action @ ("extend-locks" | "heartbeat-batch")] if *method == Method::POST => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            let cmd = if *action == "extend-locks" { "ExtendLocks" } else { "JobHeartbeatB" };
            body.insert("cmd".into(), serde_json::json!(cmd));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ["jobs", "custom", raw_cid] if *method == Method::GET => {
            let cid = match pct_decode(raw_cid) {
                Ok(c) => c,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let r = run_cmd(
                &state,
                serde_json::json!({ "cmd": "GetJobByCustomId", "customId": cid }),
            )
            .await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ["jobs", id] if *method == Method::GET => {
            let r = run_cmd(&state, serde_json::json!({ "cmd": "GetJob", "id": id })).await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        // DELETE /jobs/:id ALWAYS returns HTTP 200 with `{ ok: true/false }` matching xqueue!
        ["jobs", id] if *method == Method::DELETE => {
            let r = run_cmd(&state, serde_json::json!({ "cmd": "Cancel", "id": id })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["jobs", id, action] => match *action {
            "ack" | "fail" | "promote" | "data" | "state" | "result" | "progress" | "priority"
            | "discard" | "move-to-delayed" | "delay" => {
                handle_job_ctrl_route(&state, method, id, action, req, req_origin).await
            }
            "children" | "logs" | "heartbeat" | "wait" | "extend-lock" | "move-to-wait"
            | "stream" => {
                handle_job_adv_route(state, method, headers, query, id, action, req, req_origin)
                    .await
            }
            _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
        },
        _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
    }
}
