//! Protocol v3 reply builders, error envelopes, and fast-path MessagePack encoders.

use std::io::Write;
use xqueue_core::codec::{
    encode_dlq_entry_into, encode_job_into, encode_js_safe_value, json_to_rmpv,
    msgpack_bytes_to_json,
};
use xqueue_core::error::XQueueError;
use xqueue_core::{DlqEntry, Job};

/// Output of dispatching a single command: either pre-encoded MessagePack bytes (fast path)
/// or a JSON value (encoded with JS-safe int64 -> f64 for TCP, or serialized directly for HTTP/WS).
pub enum DispatchReply {
    MsgPack(Vec<u8>),
    Json(serde_json::Value),
}

impl DispatchReply {
    pub fn into_msgpack(self) -> Vec<u8> {
        match self {
            Self::MsgPack(b) => b,
            Self::Json(v) => encode_js_safe_value(&json_to_rmpv(&v)).unwrap_or_else(|_| {
                let err = serde_json::json!({ "ok": false, "error": "Internal server error" });
                encode_js_safe_value(&json_to_rmpv(&err)).unwrap_or_default()
            }),
        }
    }

    pub fn into_json(self) -> serde_json::Value {
        match self {
            Self::Json(v) => v,
            Self::MsgPack(b) => msgpack_bytes_to_json(&b),
        }
    }
}

pub(super) fn with_req_id(mut obj: serde_json::Value, req_id: Option<&str>) -> serde_json::Value {
    if let (Some(rid), Some(map)) = (req_id, obj.as_object_mut()) {
        map.insert("reqId".into(), serde_json::Value::String(rid.to_string()));
    }
    obj
}

pub fn json_ok(req_id: Option<&str>) -> DispatchReply {
    let mut buf = Vec::with_capacity(32);
    let fields = if req_id.is_some() { 2 } else { 1 };
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

pub fn json_ok_id(id: &str, req_id: Option<&str>) -> DispatchReply {
    let mut buf = Vec::with_capacity(64 + id.len());
    let fields = if req_id.is_some() { 3 } else { 2 };
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "id");
    let _ = rmp::encode::write_str(&mut buf, id);
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

pub(super) fn encode_ok_ids_reply(
    ids: &[xqueue_core::CompactJobId],
    req_id: Option<&str>,
) -> DispatchReply {
    let mut buf = Vec::with_capacity(32 + ids.len() * 40);
    let fields = if req_id.is_some() { 3 } else { 2 };
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "ids");
    let _ = rmp::encode::write_array_len(&mut buf, ids.len() as u32);
    for id in ids {
        id.with_str(|s| {
            let _ = rmp::encode::write_str(&mut buf, s);
        });
    }
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

pub fn json_data(data: serde_json::Value, req_id: Option<&str>) -> DispatchReply {
    DispatchReply::Json(with_req_id(
        serde_json::json!({ "ok": true, "data": data }),
        req_id,
    ))
}

pub fn json_error(msg: impl Into<String>, req_id: Option<&str>) -> DispatchReply {
    DispatchReply::Json(with_req_id(
        serde_json::json!({ "ok": false, "error": msg.into() }),
        req_id,
    ))
}

pub fn error_reply(err: XQueueError, req_id: Option<&str>) -> DispatchReply {
    match err {
        XQueueError::Relay(re) => {
            let v = serde_json::json!({
                "ok": false,
                "error": re.to_string(),
                "relayErrorCode": re.code as i32,
            });
            DispatchReply::Json(with_req_id(v, req_id))
        }
        other => {
            let msg = match &other {
                XQueueError::Storage(_) | XQueueError::Internal(_) => {
                    tracing::error!(error = %other, "Internal broker error");
                    "Internal server error".to_string()
                }
                _ => other.to_string(),
            };
            DispatchReply::Json(with_req_id(
                serde_json::json!({ "ok": false, "error": msg }),
                req_id,
            ))
        }
    }
}

/// Fast-path direct MessagePack response writer for `{ ok: true, job: <Job|null>, token?: <str|null>, reqId? }`.
pub(super) fn encode_pull_reply(
    job: Option<&Job>,
    token: Option<Option<&str>>,
    req_id: Option<&str>,
) -> DispatchReply {
    let mut buf = Vec::with_capacity(512);
    let mut fields = 2u32;
    if token.is_some() { fields += 1; }
    if req_id.is_some() { fields += 1; }
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "job");
    match job {
        Some(j) => { let _ = encode_job_into(&mut buf, j, false); }
        None => { let _ = rmp::encode::write_nil(&mut buf); }
    }
    if let Some(tok_opt) = token {
        let _ = rmp::encode::write_str(&mut buf, "token");
        match tok_opt {
            Some(t) => { let _ = rmp::encode::write_str(&mut buf, t); }
            None => { let _ = rmp::encode::write_nil(&mut buf); }
        }
    }
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

/// Fast-path direct MessagePack response writer for `{ ok: true, jobs: [...], tokens?: [...], reqId? }`.
pub(super) fn encode_jobs_reply(
    jobs: &[Job],
    tokens: Option<&[Option<String>]>,
    include_view_fields: bool,
    req_id: Option<&str>,
) -> DispatchReply {
    let mut buf = Vec::with_capacity(64 + jobs.len() * 512);
    let mut fields = 2u32;
    if tokens.is_some() { fields += 1; }
    if req_id.is_some() { fields += 1; }
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "jobs");
    let _ = rmp::encode::write_array_len(&mut buf, jobs.len() as u32);
    for j in jobs {
        let _ = encode_job_into(&mut buf, j, include_view_fields);
    }
    if let Some(toks) = tokens {
        let _ = rmp::encode::write_str(&mut buf, "tokens");
        let _ = rmp::encode::write_array_len(&mut buf, toks.len() as u32);
        for t in toks {
            match t {
                Some(s) => { let _ = rmp::encode::write_str(&mut buf, s); }
                None => { let _ = rmp::encode::write_nil(&mut buf); }
            }
        }
    }
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

pub(super) fn encode_single_job_view_reply(job: &Job, req_id: Option<&str>) -> DispatchReply {
    let mut buf = Vec::with_capacity(512);
    let fields = if req_id.is_some() { 3 } else { 2 };
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "job");
    let _ = encode_job_into(&mut buf, job, true);
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

pub(super) fn encode_dlq_reply(entries: &[DlqEntry], req_id: Option<&str>) -> DispatchReply {
    let mut buf = Vec::with_capacity(128 + entries.len() * 384);
    let fields = if req_id.is_some() { 4 } else { 3 };
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "jobs");
    let _ = rmp::encode::write_array_len(&mut buf, entries.len() as u32);
    for e in entries {
        let _ = encode_job_into(&mut buf, &e.job, false);
    }
    let _ = rmp::encode::write_str(&mut buf, "entries");
    let _ = rmp::encode::write_array_len(&mut buf, entries.len() as u32);
    for e in entries {
        let _ = encode_dlq_entry_into(&mut buf, e);
    }
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

pub(super) fn encode_push_flow_reply(jobs: &[Job], req_id: Option<&str>) -> DispatchReply {
    let mut buf = Vec::with_capacity(128 + jobs.len() * 640);
    let fields = if req_id.is_some() { 3 } else { 2 };
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "data");
    let _ = rmp::encode::write_map_len(&mut buf, 1);
    let _ = rmp::encode::write_str(&mut buf, "jobs");
    let _ = rmp::encode::write_array_len(&mut buf, jobs.len() as u32);
    for j in jobs {
        let _ = encode_job_into(&mut buf, j, false);
    }
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

pub(super) fn encode_value_result_reply(
    key: &str,
    id: Option<&str>,
    extra_completed: Option<bool>,
    raw_msgpack: Option<&[u8]>,
    req_id: Option<&str>,
) -> DispatchReply {
    let mut buf = Vec::with_capacity(128);
    let mut fields = 1u32;
    if id.is_some() { fields += 1; }
    if extra_completed.is_some() { fields += 1; }
    if raw_msgpack.is_some() { fields += 1; }
    if req_id.is_some() { fields += 1; }
    let _ = rmp::encode::write_map_len(&mut buf, fields);
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    if let Some(i) = id {
        let _ = rmp::encode::write_str(&mut buf, "id");
        let _ = rmp::encode::write_str(&mut buf, i);
    }
    if let Some(c) = extra_completed {
        let _ = rmp::encode::write_str(&mut buf, "completed");
        let _ = rmp::encode::write_bool(&mut buf, c);
    }
    if let Some(raw) = raw_msgpack {
        let _ = rmp::encode::write_str(&mut buf, key);
        let _ = buf.write_all(raw);
    }
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}
