//! Zero-AST synchronous HTTP REST fast path for plain `POST /queues/:queue/jobs`.
//! Bypasses `serde_json::Value -> rmpv::Value -> JobInput -> Box::pin -> to_job_view`
//! by encoding JSON `data` directly to JS-safe MessagePack bytes and invoking
//! `CoreBackend::try_push_plain_sync` directly. Any non-plain option or validation edge
//! case seamlessly returns `None` to fall back to `run_cmd`.

use super::helpers::{apply_cors_headers, err_resp};
use super::server::HttpState;
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::Response;
use serde_json::{Map, Value};
use xqueue_core::codec::json_to_msgpack_bytes;
use xqueue_core::validation::{clamp_duration_ms, validate_queue_name};
use xqueue_core::{MAX_SAFE_INTEGER, PlainJobInput};

const MAX_FAST_DATA_BYTES: usize = 4 * 1024 * 1024;

const FALLBACK_KEYS: &[&str] = &[
    "backoff",
    "jobId",
    "removeOnComplete",
    "removeOnFail",
    "durable",
    "ttl",
    "uniqueKey",
    "groupId",
    "dependsOn",
    "tags",
    "repeat",
];

fn opt_finite_f64(val: &Value) -> Option<f64> {
    let n = val.as_f64()?;
    n.is_finite().then_some(n)
}

/// Attempt zero-`rmpv` synchronous push for a plain `POST /queues/:queue/jobs` request.
/// Returns `None` if any non-plain option or unusual type is present so the full `run_cmd`
/// pipeline handles it with 100% parity.
pub(super) fn try_fast_http_push(
    state: &HttpState,
    queue: &str,
    body: &Map<String, Value>,
    req_origin: Option<&str>,
) -> Option<Response> {
    if !state.backend.supports_sync_fast_path() {
        return None;
    }
    for &k in FALLBACK_KEYS {
        if let Some(v) = body.get(k)
            && !v.is_null()
        {
            return None;
        }
    }
    if let Err(e) = validate_queue_name(queue) {
        return Some(err_resp(
            StatusCode::BAD_REQUEST,
            e.to_string(),
            &state.cors,
            req_origin,
        ));
    }

    let name = match body.get("name") {
        Some(Value::String(s)) => {
            if s.is_empty() || s.len() > 256 || s.bytes().any(|b| b < 0x20 || b == 0x7f) {
                return None;
            }
            s.clone()
        }
        _ => "default".to_string(),
    };

    let priority = match body.get("priority") {
        None | Some(Value::Null) => 0.0,
        Some(v) => opt_finite_f64(v)?,
    };

    let delay = match body.get("delay") {
        None | Some(Value::Null) => 0,
        Some(v) => clamp_duration_ms(opt_finite_f64(v)?).ok()?,
    };

    let max_attempts = match body.get("maxAttempts").or_else(|| body.get("attempts")) {
        None | Some(Value::Null) => 3u32,
        Some(v) => opt_finite_f64(v)?.ceil().clamp(1.0, i32::MAX as f64) as u32,
    };

    let timeout = match body.get("timeout") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let d = clamp_duration_ms(opt_finite_f64(v)?).ok()?;
            if d < 0 {
                return None;
            }
            Some(d)
        }
    };

    let lifo = match body.get("lifo") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return None,
    };

    let weight = match body.get("weight") {
        None | Some(Value::Null) => 1u64,
        Some(v) => {
            let w = v.as_i64()?;
            if w <= 0 || w > MAX_SAFE_INTEGER {
                return None;
            }
            w as u64
        }
    };

    let data_msgpack = match body.get("data") {
        None | Some(Value::Null) => vec![0xc0].into_boxed_slice(),
        Some(v) => {
            let encoded = json_to_msgpack_bytes(v).ok()?;
            if encoded.len() > MAX_FAST_DATA_BYTES {
                return None;
            }
            encoded
        }
    };

    let input = PlainJobInput {
        name,
        data_msgpack,
        priority,
        delay,
        max_attempts,
        timeout,
        lifo,
        weight,
    };

    let res = state.backend.try_push_plain_sync(queue, input)?;
    match res {
        Ok(id) => {
            let bytes = id.with_str(|s| {
                let mut buf = Vec::with_capacity(20 + s.len());
                buf.extend_from_slice(b"{\"ok\":true,\"id\":\"");
                buf.extend_from_slice(s.as_bytes());
                buf.extend_from_slice(b"\"}");
                buf
            });
            let resp = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(bytes))
                .unwrap();
            Some(apply_cors_headers(resp, &state.cors, req_origin))
        }
        Err(e) => Some(err_resp(
            StatusCode::BAD_REQUEST,
            e.to_string(),
            &state.cors,
            req_origin,
        )),
    }
}
