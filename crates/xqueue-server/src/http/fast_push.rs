//! Zero-AST, zero-`serde_json::Value` synchronous HTTP REST fast path for plain
//! `POST /queues/:queue/jobs`. Streams raw JSON bytes directly into a compact
//! `PlainJobInput` (`CompactStr` + `CompactBytes`, stack-encoded JS-safe MessagePack)
//! and invokes `CoreBackend::try_push_plain_sync` directly. Any non-plain option or
//! validation edge case falls back seamlessly to the 19-field `run_cmd` allowlist.

use super::fast_push_json::{
    DataBuf, MAX_FAST_DATA_BYTES, MsgpackJsonSeed, NullOnlySeed, ZeroCopyStr,
};
use super::helpers::{
    apply_cors_headers, cmd_json_resp, err_resp, pct_decode_cow, read_json_body_bytes, run_cmd,
};
use super::server::HttpState;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, Visitor};
use std::fmt;
use xqueue_core::validation::{clamp_duration_ms, validate_queue_name};
use xqueue_core::{CompactBytes, CompactStr, MAX_SAFE_INTEGER, PlainJobInput};

pub(super) struct FastPushBodyVisitor {
    pub(super) reject_unknown: bool,
}

impl<'de> Visitor<'de> for FastPushBodyVisitor {
    type Value = PlainJobInput;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("plain job push object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<PlainJobInput, A::Error> {
        let mut name = CompactStr::from_str_slice("default");
        let mut data_buf = DataBuf::new();
        let mut has_data = false;
        let mut priority = 0.0f64;
        let mut delay = 0i64;
        let mut max_attempts = 3u32;
        let mut has_max_attempts = false;
        let mut timeout: Option<i64> = None;
        let mut lifo = false;
        let mut weight = 1u64;

        while let Some(key) = map.next_key::<ZeroCopyStr<'de>>()? {
            match key.0.as_ref() {
                "name" => {
                    let s: Option<ZeroCopyStr<'de>> = map.next_value()?;
                    if let Some(ZeroCopyStr(s)) = s {
                        if s.is_empty()
                            || s.len() > 256
                            || s.bytes().any(|b| b < 0x20 || b == 0x7f)
                        {
                            return Err(de::Error::custom("fallback"));
                        }
                        name = CompactStr::from_str_slice(&s);
                    } else {
                        name = CompactStr::from_str_slice("default");
                    }
                }
                "data" => {
                    data_buf.clear();
                    map.next_value_seed(MsgpackJsonSeed(&mut data_buf))?;
                    if data_buf.len() > MAX_FAST_DATA_BYTES {
                        return Err(de::Error::custom("fallback"));
                    }
                    has_data = true;
                }
                "priority" => {
                    if let Some(n) = map.next_value::<Option<f64>>()? {
                        if !n.is_finite() {
                            return Err(de::Error::custom("fallback"));
                        }
                        priority = n;
                    }
                }
                "delay" => {
                    if let Some(n) = map.next_value::<Option<f64>>()? {
                        if !n.is_finite() {
                            return Err(de::Error::custom("fallback"));
                        }
                        delay = clamp_duration_ms(n).map_err(|_| de::Error::custom("fallback"))?;
                    }
                }
                "maxAttempts" => {
                    if let Some(n) = map.next_value::<Option<f64>>()? {
                        if !n.is_finite() {
                            return Err(de::Error::custom("fallback"));
                        }
                        max_attempts = n.ceil().clamp(1.0, i32::MAX as f64) as u32;
                        has_max_attempts = true;
                    }
                }
                "attempts" => {
                    if let Some(n) = map.next_value::<Option<f64>>()? {
                        if !n.is_finite() {
                            return Err(de::Error::custom("fallback"));
                        }
                        if !has_max_attempts {
                            max_attempts = n.ceil().clamp(1.0, i32::MAX as f64) as u32;
                        }
                    }
                }
                "timeout" => {
                    if let Some(n) = map.next_value::<Option<f64>>()? {
                        if !n.is_finite() {
                            return Err(de::Error::custom("fallback"));
                        }
                        let d = clamp_duration_ms(n).map_err(|_| de::Error::custom("fallback"))?;
                        if d < 0 {
                            return Err(de::Error::custom("fallback"));
                        }
                        timeout = Some(d);
                    }
                }
                "lifo" => {
                    if let Some(b) = map.next_value::<Option<bool>>()? {
                        lifo = b;
                    }
                }
                "weight" => {
                    if let Some(w) = map.next_value::<Option<i64>>()? {
                        if w <= 0 || w > MAX_SAFE_INTEGER {
                            return Err(de::Error::custom("fallback"));
                        }
                        weight = w as u64;
                    }
                }
                "backoff" | "jobId" | "removeOnComplete" | "removeOnFail" | "durable" | "ttl"
                | "uniqueKey" | "groupId" | "dependsOn" | "tags" | "repeat" => {
                    map.next_value_seed(NullOnlySeed)?;
                }
                _ => {
                    if self.reject_unknown {
                        return Err(de::Error::custom("fallback"));
                    }
                    let _ = map.next_value::<IgnoredAny>()?;
                }
            }
        }

        let data_msgpack = if has_data {
            CompactBytes::from_slice(data_buf.as_slice())
        } else {
            CompactBytes::from_slice(&[0xc0])
        };

        Ok(PlainJobInput {
            name,
            data_msgpack,
            priority,
            delay,
            max_attempts,
            timeout,
            lifo,
            weight,
            durable: false,
        })
    }
}

/// Zero-AST streaming parser for plain `POST /queues/:queue/jobs` JSON bodies.
#[inline]
pub(super) fn try_parse_plain_http_push(bytes: &[u8]) -> Option<PlainJobInput> {
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let input = de
        .deserialize_map(FastPushBodyVisitor { reject_unknown: false })
        .ok()?;
    de.end().ok()?;
    Some(input)
}

fn try_fast_http_push_bytes(
    state: &HttpState,
    queue: &str,
    bytes: &[u8],
    req_origin: Option<&str>,
) -> Option<Response> {
    if !state.backend.supports_sync_fast_path() {
        return None;
    }
    let input = try_parse_plain_http_push(bytes)?;
    if let Err(e) = validate_queue_name(queue) {
        return Some(err_resp(
            StatusCode::BAD_REQUEST,
            e.to_string(),
            &state.cors,
            req_origin,
        ));
    }
    let res = state.backend.try_push_plain_sync(queue, input)?;
    match res {
        Ok(id) => {
            let body_bytes = id.with_str(|s| {
                let mut buf = Vec::with_capacity(20 + s.len());
                buf.extend_from_slice(b"{\"ok\":true,\"id\":\"");
                buf.extend_from_slice(s.as_bytes());
                buf.extend_from_slice(b"\"}");
                buf
            });
            let resp = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body_bytes))
                .unwrap();
            Some(apply_cors_headers(resp, &state.cors, req_origin))
        }
        Err(e) => Some(cmd_json_resp(
            crate::tcp_dispatch::error_reply(e, None).into_json(),
            StatusCode::BAD_REQUEST,
            &state.cors,
            req_origin,
        )),
    }
}

/// Direct zero-clone entry point for `POST /queues/:raw_q/jobs`.
pub(super) async fn handle_post_queue_job(
    state: &HttpState,
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    let raw_q = req
        .uri()
        .path()
        .strip_prefix("/queues/")
        .and_then(|rest| rest.strip_suffix("/jobs"))
        .unwrap_or("");
    let queue = match pct_decode_cow(raw_q) {
        Ok(q) => q.into_owned(),
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
    };
    let bytes = match read_json_body_bytes(req, false).await {
        Ok(b) => b,
        Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
    };
    if let Some(resp) = try_fast_http_push_bytes(state, &queue, &bytes, req_origin) {
        return resp;
    }
    let mut body = match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(serde_json::Value::Object(map)) => map,
        Ok(_) => {
            return err_resp(
                StatusCode::BAD_REQUEST,
                "Invalid JSON body (expected object)",
                &state.cors,
                req_origin,
            );
        }
        Err(_) => {
            return err_resp(
                StatusCode::BAD_REQUEST,
                "Invalid JSON body",
                &state.cors,
                req_origin,
            );
        }
    };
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
    cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
}
