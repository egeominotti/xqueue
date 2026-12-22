//! Job logs, job streams (`StreamChunk`, `GetJobStream`), and job lease heartbeats (`JobHeartbeat`, `JobHeartbeatB`).

use super::DispatchContext;
use super::parse::{
    coerce_numeric, get_str, is_raw_field_ext_zero, map_get, parse_lock_duration, parse_safe_int,
    parse_strict_number,
};
use super::reply::{DispatchReply, error_reply, json_data, json_error, json_ok};
use rmpv::Value;
use xqueue_core::codec::rmpv_to_json;
use xqueue_core::{CompactJobId, MAX_BATCH_COMMAND_ITEMS};

const MAX_STREAM_CHUNKS: usize = 1_024;

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "AddLog" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let Some(msg) = get_str(entries, "message") else {
                return json_error("message is required", req_id);
            };
            let level = get_str(entries, "level").unwrap_or("info").to_string();
            let keep_logs = match map_get(entries, "keepLogs") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_strict_number(v) {
                    Some(n) if n.is_finite() && n >= 0.0 => Some(n.floor() as usize),
                    _ => {
                        return json_error(
                            "keepLogs must be a non-negative finite number",
                            req_id,
                        );
                    }
                },
            };
            match b
                .add_log(
                    &CompactJobId::from_str_smart(id_str),
                    msg.to_string(),
                    level,
                    keep_logs,
                )
                .await
            {
                Ok(true) => json_data(serde_json::json!({ "added": true }), req_id),
                Ok(false) => json_error("Job not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetLogs" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let start = match map_get(entries, "start") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_strict_number(v) {
                    Some(n) => Some(n.max(0.0).trunc() as usize),
                    None => return json_error("start must be a number", req_id),
                },
            };
            let end = match map_get(entries, "end") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_strict_number(v) {
                    Some(n) => Some(n.trunc() as i64),
                    None => return json_error("end must be a number", req_id),
                },
            };
            let asc = match map_get(entries, "asc") {
                None | Some(Value::Nil) => true,
                Some(Value::Boolean(b)) => *b,
                Some(_) => return json_error("asc must be a boolean", req_id),
            };
            match b
                .get_logs(&CompactJobId::from_str_smart(id_str), start, end, asc)
                .await
            {
                Ok((logs, count)) => {
                    json_data(serde_json::json!({ "logs": logs, "count": count }), req_id)
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        "ClearLogs" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let keep_logs = match map_get(entries, "keepLogs") {
                None | Some(Value::Nil) => None,
                Some(v) => match coerce_numeric(v) {
                    Some(n) if !n.is_nan() => {
                        if n > 0.0 {
                            Some(n.floor().min(usize::MAX as f64) as usize)
                        } else {
                            Some(0)
                        }
                    }
                    _ => return json_error("keepLogs must be a number", req_id),
                },
            };
            match b
                .clear_logs(&CompactJobId::from_str_smart(id_str), keep_logs)
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "StreamChunk" => {
            let Some(id_str) = get_str(entries, "id").filter(|s| !s.is_empty() && s.len() <= 256)
            else {
                return json_error("Job ID must be a non-empty string", req_id);
            };
            let raw_data = match map_get(entries, "data") {
                None => return json_error("Stream chunk data is required", req_id),
                Some(Value::Ext(0, _)) => {
                    return json_error("Stream chunk data is required", req_id);
                }
                Some(Value::Nil) if is_raw_field_ext_zero(raw_frame, "data") => {
                    return json_error("Stream chunk data is required", req_id);
                }
                Some(v) => rmpv_to_json(v),
            };
            let event = match map_get(entries, "event") {
                None | Some(Value::Nil) => "chunk".to_string(),
                Some(v) => match v.as_str() {
                    Some(s) => s.to_string(),
                    None => return json_error("Stream event name must be a string", req_id),
                },
            };
            let token = match map_get(entries, "token") {
                None | Some(Value::Nil) => None,
                Some(v) => match v.as_str().filter(|s| !s.is_empty() && s.len() <= 256) {
                    Some(s) => Some(s),
                    None => return json_error("token must be a non-empty string", req_id),
                },
            };
            match b
                .stream_chunk(&CompactJobId::from_str_smart(id_str), raw_data, event, token)
                .await
            {
                Ok(chunk) => json_data(
                    serde_json::json!({
                        "seq": chunk.seq,
                        "event": chunk.event,
                        "timestamp": chunk.timestamp,
                    }),
                    req_id,
                ),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetJobStream" => {
            let Some(id_str) = get_str(entries, "id").filter(|s| !s.is_empty() && s.len() <= 256)
            else {
                return json_error("Job ID must be a non-empty string", req_id);
            };
            let after_seq = match map_get(entries, "afterSeq") {
                None | Some(Value::Nil) => 0u64,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 0 => n as u64,
                    _ => {
                        return json_error("afterSeq must be a non-negative safe integer", req_id);
                    }
                },
            };
            let limit = match map_get(entries, "limit") {
                None | Some(Value::Nil) => MAX_STREAM_CHUNKS,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 1 => (n as usize).min(MAX_STREAM_CHUNKS),
                    _ => return json_error("limit must be a positive safe integer", req_id),
                },
            };
            match b
                .get_job_stream(&CompactJobId::from_str_smart(id_str), after_seq, limit)
                .await
            {
                Ok(snap) => json_data(serde_json::to_value(snap).unwrap_or_default(), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "JobHeartbeat" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let token = get_str(entries, "token");
            let duration = match map_get(entries, "duration") {
                None | Some(Value::Nil) => None,
                Some(v) => {
                    let d = match parse_lock_duration(v, "duration") {
                        Ok(n) => n,
                        Err(e) => return error_reply(e, req_id),
                    };
                    if d == 0.0 {
                        Some(0i64)
                    } else {
                        if token.is_none_or(str::is_empty) {
                            return json_error(
                                "Job not found or not active (or invalid token)",
                                req_id,
                            );
                        }
                        Some((d.ceil().min(i64::MAX as f64) as i64).max(1))
                    }
                }
            };
            match b
                .job_heartbeat(&CompactJobId::from_str_smart(id_str), token, duration)
                .await
            {
                Ok(true) => json_data(serde_json::json!({ "ok": true }), req_id),
                Ok(false) => json_error("Job not found or not active (or invalid token)", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "JobHeartbeatB" => {
            let Some(Value::Array(raw_ids)) = map_get(entries, "ids") else {
                return json_error("JobHeartbeatB ids must be an array", req_id);
            };
            if raw_ids.len() > MAX_BATCH_COMMAND_ITEMS {
                return json_error(
                    format!("JobHeartbeatB exceeds maximum batch size of {MAX_BATCH_COMMAND_ITEMS}"),
                    req_id,
                );
            }
            let mut ids = Vec::with_capacity(raw_ids.len());
            for item in raw_ids {
                let Some(s) = item.as_str().filter(|s| !s.is_empty()) else {
                    return json_error("JobHeartbeatB ids must contain non-empty strings", req_id);
                };
                ids.push(CompactJobId::from_str_smart(s));
            }
            let tokens = match map_get(entries, "tokens") {
                None | Some(Value::Nil) => None,
                Some(Value::Array(arr)) => {
                    let mut out = Vec::with_capacity(arr.len());
                    for item in arr {
                        match item {
                            Value::Nil => out.push(None),
                            Value::String(s) => out.push(s.as_str().map(ToString::to_string)),
                            _ => {
                                return json_error(
                                    "JobHeartbeatB tokens must contain strings",
                                    req_id,
                                );
                            }
                        }
                    }
                    Some(out)
                }
                _ => return json_error("JobHeartbeatB tokens must be an array", req_id),
            };
            match b.job_heartbeat_batch(ids, tokens).await {
                Ok((count, stale)) => {
                    if stale.is_empty() {
                        json_data(serde_json::json!({ "ok": true, "count": count }), req_id)
                    } else {
                        json_data(
                            serde_json::json!({ "ok": true, "count": count, "stale": stale }),
                            req_id,
                        )
                    }
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
