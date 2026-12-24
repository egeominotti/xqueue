//! Zero-AST synchronous HTTP REST fast paths for `POST /queues/:q/jobs/bulk`,
//! `POST /queues/:q/jobs/pull-batch`, and `POST /jobs/ack-batch`.
//! Eliminates `serde_json::Value` + `rmpv::Value` double-tree conversion while preserving
//! 100% identical response schemas, CORS headers, and error codes (falling back on any
//! non-plain option or validation edge case BEFORE invoking the backend).

use super::fast_push::FastPushBodyVisitor;
use super::fast_push_json::ZeroCopyStr;
use super::helpers::{apply_cors_headers, cmd_json_resp, err_resp};
use super::server::HttpState;
use crate::tcp_dispatch::error_reply;
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::Response;
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use std::fmt;
use xqueue_core::codec::msgpack_slice_to_json_bytes;
use xqueue_core::validation::validate_queue_name;
use xqueue_core::{MAX_BATCH_COMMAND_ITEMS, MAX_PULLB_COUNT, PlainJobInput, PullOptions};

pub(super) fn ok_json_bytes(body: Vec<u8>, state: &HttpState, req_origin: Option<&str>) -> Response {
    let resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap();
    apply_cors_headers(resp, &state.cors, req_origin)
}

// --- 1. POST /queues/:q/jobs/bulk ---

struct PlainJobSeed;
impl<'de> DeserializeSeed<'de> for PlainJobSeed {
    type Value = PlainJobInput;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<PlainJobInput, D::Error> {
        de.deserialize_map(FastPushBodyVisitor { reject_unknown: true })
    }
}

struct PlainJobsSeqSeed;
impl<'de> DeserializeSeed<'de> for PlainJobsSeqSeed {
    type Value = Vec<PlainJobInput>;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Vec<PlainJobInput>, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Vec<PlainJobInput>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("plain jobs array")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(128));
                while let Some(item) = seq.next_element_seed(PlainJobSeed)? {
                    if out.len() >= MAX_BATCH_COMMAND_ITEMS {
                        return Err(de::Error::custom("fallback"));
                    }
                    out.push(item);
                }
                Ok(out)
            }
        }
        de.deserialize_seq(V)
    }
}

struct BulkBodyVisitor;
impl<'de> Visitor<'de> for BulkBodyVisitor {
    type Value = Vec<PlainJobInput>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bulk push body")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut jobs = Vec::new();
        while let Some(key) = map.next_key::<ZeroCopyStr<'de>>()? {
            if key.0.as_ref() == "jobs" {
                jobs = map.next_value_seed(PlainJobsSeqSeed)?;
            } else {
                let _ = map.next_value::<de::IgnoredAny>()?;
            }
        }
        Ok(jobs)
    }
}

pub(super) fn try_fast_http_bulk_push(
    state: &HttpState,
    queue: &str,
    bytes: &[u8],
    req_origin: Option<&str>,
) -> Option<Response> {
    if !state.backend.supports_sync_fast_path() {
        return None;
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let inputs = de.deserialize_map(BulkBodyVisitor).ok()?;
    de.end().ok()?;
    if let Err(e) = validate_queue_name(queue) {
        return Some(err_resp(StatusCode::BAD_REQUEST, e.to_string(), &state.cors, req_origin));
    }
    let res = state.backend.try_push_plain_batch_sync(queue, inputs)?;
    Some(match res {
        Ok(ids) => {
            let mut out = Vec::with_capacity(24 + ids.len() * 39);
            out.extend_from_slice(b"{\"ok\":true,\"ids\":[");
            for (i, id) in ids.iter().enumerate() {
                if i > 0 { out.push(b','); }
                out.push(b'"');
                id.with_str(|s| out.extend_from_slice(s.as_bytes()));
                out.push(b'"');
            }
            out.extend_from_slice(b"]}");
            ok_json_bytes(out, state, req_origin)
        }
        Err(e) => cmd_json_resp(
            error_reply(e, None).into_json(),
            StatusCode::BAD_REQUEST,
            &state.cors,
            req_origin,
        ),
    })
}

// --- 2. POST /queues/:q/jobs/pull-batch ---

struct FastPullBody {
    count: usize,
    owner: Option<String>,
    lock_ttl_ms: Option<i64>,
    tags: Vec<String>,
}

struct PullBatchVisitor;
impl<'de> Visitor<'de> for PullBatchVisitor {
    type Value = FastPullBody;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("pull-batch body")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut count: Option<usize> = None;
        let mut owner: Option<String> = None;
        let mut lock_ttl_ms: Option<i64> = None;
        let mut tags: Vec<String> = Vec::new();
        while let Some(key) = map.next_key::<ZeroCopyStr<'de>>()? {
            match key.0.as_ref() {
                "count" => {
                    let Some(c) = map.next_value::<Option<f64>>()? else {
                        return Err(de::Error::custom("fallback"));
                    };
                    if !c.is_finite() || c.fract() != 0.0 || c < 1.0 || c > MAX_PULLB_COUNT as f64 {
                        return Err(de::Error::custom("fallback"));
                    }
                    count = Some(c as usize);
                }
                "owner" => owner = map.next_value::<Option<String>>()?,
                "lockTtl" => {
                    if let Some(v) = map.next_value::<Option<f64>>()? {
                        if !v.is_finite() || v <= 0.0 || v > i64::MAX as f64 {
                            return Err(de::Error::custom("fallback"));
                        }
                        lock_ttl_ms = Some(v.trunc() as i64);
                    }
                }
                "timeout" => {
                    if let Some(v) = map.next_value::<Option<f64>>()? && v != 0.0 {
                        return Err(de::Error::custom("fallback"));
                    }
                }
                "tags" => {
                    if let Some(v) = map.next_value::<Option<Vec<String>>>()? {
                        tags = v;
                    }
                }
                _ => return Err(de::Error::custom("fallback")),
            }
        }
        let count = count.ok_or_else(|| de::Error::custom("fallback"))?;
        Ok(FastPullBody { count, owner, lock_ttl_ms, tags })
    }
}

pub(super) fn try_fast_http_pull_batch(
    state: &HttpState,
    queue: &str,
    bytes: &[u8],
    req_origin: Option<&str>,
) -> Option<Response> {
    if !state.backend.supports_sync_fast_path()
        || bytes.is_empty()
        || state.draining.load(std::sync::atomic::Ordering::Acquire)
    {
        return None;
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let body = de.deserialize_map(PullBatchVisitor).ok()?;
    de.end().ok()?;
    if validate_queue_name(queue).is_err() {
        return None;
    }
    let has_owner = body.owner.is_some();
    let opts = PullOptions {
        timeout_ms: 0,
        owner: body.owner,
        lock_ttl_ms: body.lock_ttl_ms,
        tags: body.tags,
        ..PullOptions::default()
    };
    let mut mp_frame = Vec::with_capacity(64 + body.count.min(64) * 640);
    let res = state
        .backend
        .try_pull_batch_encoded_sync(queue, body.count, opts, has_owner, None, &mut mp_frame)?;
    Some(match res {
        Ok(()) => {
            let payload = mp_frame.get(4..).unwrap_or(&[]);
            let mut json_out = Vec::with_capacity(payload.len().saturating_mul(2));
            if msgpack_slice_to_json_bytes(payload, &mut json_out).is_ok() {
                ok_json_bytes(json_out, state, req_origin)
            } else {
                let v = xqueue_core::codec::msgpack_bytes_to_json(payload);
                super::helpers::json_resp(v, StatusCode::OK, &state.cors, req_origin)
            }
        }
        Err(e) => super::helpers::json_resp(
            error_reply(e, None).into_json(),
            StatusCode::OK,
            &state.cors,
            req_origin,
        ),
    })
}
