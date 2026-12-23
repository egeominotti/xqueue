//! Queue job push, pull, bulk push, batch pull, and job listing HTTP routes.

use super::fast_push::try_fast_http_push;
use super::helpers::{
    cmd_json_resp, err_resp, json_resp, parse_query_multi, pct_decode, read_json_body, run_cmd,
};
use super::server::HttpState;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, Uri};
use axum::response::Response;
use std::collections::HashMap;
use xqueue_core::{MAX_BATCH_COMMAND_ITEMS, MAX_PULL_TIMEOUT_MS};

fn parse_non_neg_digits(raw: &str) -> Option<i64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<i64>().ok()
}

pub(super) async fn handle_queue_jobs_route(
    state: &HttpState,
    method: &Method,
    uri: &Uri,
    query: &HashMap<String, String>,
    segs: &[&str],
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    match segs {
        ["queues", raw_q, "jobs"] => {
            let queue = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            if *method == Method::POST {
                let mut body = match read_json_body(req, false).await {
                    Ok(b) => b,
                    Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
                };
                if let Some(resp) = try_fast_http_push(state, &queue, &body, req_origin) {
                    return resp;
                }
                // Fixed 19-field allowlist matching `http-routes/queueJobs.ts:44-72` (zero-clone moves)
                let mut cmd = serde_json::Map::with_capacity(body.len() + 3);
                cmd.insert("cmd".into(), serde_json::Value::String("PUSH".into()));
                cmd.insert("queue".into(), serde_json::Value::String(queue));
                let name_val = match body.remove("name") {
                    Some(v @ serde_json::Value::String(_)) => v,
                    _ => serde_json::Value::String("default".into()),
                };
                cmd.insert("name".into(), name_val);
                if let Some(v) = body.remove("maxAttempts").or_else(|| body.remove("attempts")) {
                    cmd.insert("maxAttempts".into(), v);
                }
                for key in [
                    "data",
                    "priority",
                    "delay",
                    "backoff",
                    "timeout",
                    "jobId",
                    "removeOnComplete",
                    "removeOnFail",
                    "durable",
                    "ttl",
                    "uniqueKey",
                    "groupId",
                    "dependsOn",
                    "tags",
                    "weight",
                    "lifo",
                    "repeat",
                ] {
                    if let Some(v) = body.remove(key) {
                        cmd.insert(key.into(), v);
                    }
                }
                let r = run_cmd(state, serde_json::Value::Object(cmd)).await;
                return cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin);
            }
            if *method == Method::GET {
                let timeout = match query.get("timeout") {
                    None => 0i64,
                    Some(raw) => match parse_non_neg_digits(raw.trim()) {
                        Some(n) if (n as u64) <= MAX_PULL_TIMEOUT_MS => n,
                        _ => {
                            return err_resp(
                                StatusCode::BAD_REQUEST,
                                format!("timeout must be an integer between 0 and {MAX_PULL_TIMEOUT_MS}"),
                                &state.cors,
                                req_origin,
                            );
                        }
                    },
                };
                let mut cmd = serde_json::json!({
                    "cmd": "PULL",
                    "queue": queue,
                    "timeout": timeout,
                });
                if let Some(m) = cmd.as_object_mut() {
                    if let Some(raw) = query.get("minWaitMs") {
                        match parse_non_neg_digits(raw) {
                            Some(v) => {
                                m.insert("minWaitMs".into(), serde_json::json!(v));
                            }
                            None => {
                                return err_resp(
                                    StatusCode::BAD_REQUEST,
                                    "minWaitMs must be a non-negative integer",
                                    &state.cors,
                                    req_origin,
                                );
                            }
                        }
                    }
                    if let Some(raw) = query.get("minWaiting") {
                        match parse_non_neg_digits(raw) {
                            Some(v) => {
                                m.insert("minWaiting".into(), serde_json::json!(v));
                            }
                            None => {
                                return err_resp(
                                    StatusCode::BAD_REQUEST,
                                    "minWaiting must be a non-negative integer",
                                    &state.cors,
                                    req_origin,
                                );
                            }
                        }
                    }
                    let tags: Vec<String> = parse_query_multi(uri, "tags")
                        .into_iter()
                        .flat_map(|s| s.split(',').map(ToString::to_string).collect::<Vec<_>>())
                        .collect();
                    if !tags.is_empty() {
                        m.insert("tags".into(), serde_json::json!(tags));
                    }
                    if let Some(wn) = query.get("workerName") {
                        m.insert("workerName".into(), serde_json::json!(wn));
                    }
                }
                let r = run_cmd(state, cmd).await;
                return json_resp(r, StatusCode::OK, &state.cors, req_origin);
            }
            err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin)
        }
        ["queues", raw_q, "jobs", "bulk"] if *method == Method::POST => {
            let queue = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let body = match read_json_body(req, false).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            let jobs = match body.get("jobs") {
                None => Vec::new(),
                Some(serde_json::Value::Array(arr)) => {
                    if arr.len() > MAX_BATCH_COMMAND_ITEMS {
                        return err_resp(
                            StatusCode::BAD_REQUEST,
                            format!(
                                "Batch size exceeds maximum of {MAX_BATCH_COMMAND_ITEMS} jobs"
                            ),
                            &state.cors,
                            req_origin,
                        );
                    }
                    let mut normalized = Vec::with_capacity(arr.len());
                    for item in arr {
                        let Some(obj) = item.as_object() else {
                            return err_resp(
                                StatusCode::BAD_REQUEST,
                                "Each job must be an object",
                                &state.cors,
                                req_origin,
                            );
                        };
                        let mut cloned = obj.clone();
                        if !matches!(cloned.get("name"), Some(serde_json::Value::String(_))) {
                            cloned.insert("name".into(), serde_json::json!("default"));
                        }
                        normalized.push(serde_json::Value::Object(cloned));
                    }
                    normalized
                }
                _ => {
                    return err_resp(
                        StatusCode::BAD_REQUEST,
                        "jobs must be an array",
                        &state.cors,
                        req_origin,
                    );
                }
            };
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "PUSHB", "queue": queue, "jobs": jobs }),
            )
            .await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ["queues", raw_q, "jobs", "pull-batch"] if *method == Method::POST => {
            let queue = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("PULLB"));
            body.insert("queue".into(), serde_json::json!(queue));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ["queues", raw_q, "jobs", "list"] if *method == Method::GET => {
            let queue = match pct_decode(raw_q) {
                Ok(q) => q,
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
            };
            let mut states: Vec<String> = Vec::new();
            for k in ["state", "status", "states"] {
                for raw in parse_query_multi(uri, k) {
                    for s in raw.split(',').map(str::trim).filter(|x| !x.is_empty()) {
                        states.push(s.to_string());
                    }
                }
            }
            let asc_vals = parse_query_multi(uri, "asc");
            let asc_opt = if asc_vals.is_empty() {
                None
            } else if asc_vals.len() > 1 {
                return err_resp(
                    StatusCode::BAD_REQUEST,
                    "asc must be \"true\" or \"false\"",
                    &state.cors,
                    req_origin,
                );
            } else {
                match asc_vals[0].as_str() {
                    "true" => Some(true),
                    "false" => Some(false),
                    _ => {
                        return err_resp(
                            StatusCode::BAD_REQUEST,
                            "asc must be \"true\" or \"false\"",
                            &state.cors,
                            req_origin,
                        );
                    }
                }
            };
            let mut cmd = serde_json::json!({ "cmd": "GetJobs", "queue": queue });
            if let Some(m) = cmd.as_object_mut() {
                if !states.is_empty() {
                    m.insert("state".into(), serde_json::json!(states));
                }
                if let Some(lim) = query.get("limit").and_then(|s| s.parse::<i64>().ok()) {
                    m.insert("limit".into(), serde_json::json!(lim));
                }
                if let Some(off) = query.get("offset").and_then(|s| s.parse::<i64>().ok()) {
                    m.insert("offset".into(), serde_json::json!(off));
                }
                if let Some(asc) = asc_opt {
                    m.insert("asc".into(), serde_json::json!(asc));
                }
            }
            let r = run_cmd(state, cmd).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
    }
}
