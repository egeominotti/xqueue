//! Advanced per-job HTTP routes (`/jobs/:id/{children,logs,heartbeat,wait,extend-lock,move-to-wait,stream}`).

use super::helpers::{cmd_json_resp, err_resp, json_resp, pct_decode, read_json_body, run_cmd};
use super::server::HttpState;
use super::sse_stream::{build_job_stream_sse_response, is_service_unavailable_error};
use axum::body::Body;
use axum::http::header::HeaderMap;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use std::collections::HashMap;

const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;

/// Parse an optional non-negative safe integer query/header parameter (`jobStreamSseCodec.ts:6-11`).
/// Returns `Ok(None)` if absent or blank, `Ok(Some(n))` if valid, `Err(())` if malformed/negative/overflow.
fn parse_optional_non_neg_safe_int(raw: Option<&str>) -> Result<Option<u64>, ()> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    let parsed = s.parse::<u64>().map_err(|_| ())?;
    if parsed > MAX_SAFE_INT {
        return Err(());
    }
    Ok(Some(parsed))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_job_adv_route(
    state: HttpState,
    method: &Method,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    raw_id: &str,
    action: &str,
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    match (action, method.as_str()) {
        ("children", "GET") => {
            let r = run_cmd(
                &state,
                serde_json::json!({ "cmd": "GetChildrenValues", "id": raw_id }),
            )
            .await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ("logs", "GET") => {
            let r = run_cmd(&state, serde_json::json!({ "cmd": "GetLogs", "id": raw_id })).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ("logs", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("AddLog"));
            body.insert("id".into(), serde_json::json!(raw_id));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("logs", "DELETE") => {
            let r = run_cmd(
                &state,
                serde_json::json!({ "cmd": "ClearLogs", "id": raw_id }),
            )
            .await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ("heartbeat", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("JobHeartbeat"));
            body.insert("id".into(), serde_json::json!(raw_id));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("wait", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("WaitJob"));
            body.insert("id".into(), serde_json::json!(raw_id));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            json_resp(r, StatusCode::OK, &state.cors, req_origin)
        }
        ("extend-lock", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("ExtendLock"));
            body.insert("id".into(), serde_json::json!(raw_id));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("move-to-wait", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("MoveToWait"));
            body.insert("id".into(), serde_json::json!(raw_id));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("stream", "POST") => {
            let id = match pct_decode(raw_id) {
                Ok(i) => i,
                Err(_) => {
                    return err_resp(
                        StatusCode::BAD_REQUEST,
                        "Invalid job ID encoding",
                        &state.cors,
                        req_origin,
                    );
                }
            };
            let mut body = match read_json_body(req, false).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("StreamChunk"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(&state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("stream", "GET") => {
            let id = match pct_decode(raw_id) {
                Ok(i) => i,
                Err(_) => {
                    return err_resp(
                        StatusCode::BAD_REQUEST,
                        "Invalid job ID encoding",
                        &state.cors,
                        req_origin,
                    );
                }
            };
            if id.is_empty() || id.len() > 256 {
                return err_resp(
                    StatusCode::BAD_REQUEST,
                    "Job ID must be a non-empty string",
                    &state.cors,
                    req_origin,
                );
            }
            // Prioritize `?afterSeq=` over `Last-Event-ID` header (`jobStreamSse.ts:41-55`).
            let query_after_raw = query.get("afterSeq").map(String::as_str);
            let header_after_raw = headers.get("last-event-id").and_then(|v| v.to_str().ok());
            let selected_after = match query_after_raw.map(str::trim).filter(|s| !s.is_empty()) {
                Some(q) => Some(q),
                None => header_after_raw.map(str::trim).filter(|s| !s.is_empty()),
            };
            let after_seq = match parse_optional_non_neg_safe_int(selected_after) {
                Ok(v) => v.unwrap_or(0),
                Err(()) => {
                    return err_resp(
                        StatusCode::BAD_REQUEST,
                        "afterSeq must be a non-negative safe integer",
                        &state.cors,
                        req_origin,
                    );
                }
            };
            if query.get("mode").map(|s| s == "json").unwrap_or(false) {
                let limit_opt = match parse_optional_non_neg_safe_int(
                    query.get("limit").map(String::as_str),
                ) {
                    Ok(Some(0)) | Err(()) => {
                        return err_resp(
                            StatusCode::BAD_REQUEST,
                            "limit must be a positive safe integer",
                            &state.cors,
                            req_origin,
                        );
                    }
                    Ok(v) => v,
                };
                let mut cmd = serde_json::json!({
                    "cmd": "GetJobStream",
                    "id": id,
                    "afterSeq": after_seq,
                });
                if let (Some(lim), Some(m)) = (limit_opt, cmd.as_object_mut()) {
                    m.insert("limit".into(), serde_json::json!(lim));
                }
                let r = run_cmd(&state, cmd).await;
                let ok = r.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
                let status = if ok {
                    StatusCode::OK
                } else if r
                    .get("error")
                    .and_then(|v| v.as_str())
                    .map(is_service_unavailable_error)
                    .unwrap_or(false)
                {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::BAD_REQUEST
                };
                return json_resp(r, status, &state.cors, req_origin);
            }
            build_job_stream_sse_response(state, id, after_seq, req_origin).await
        }
        _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
    }
}
