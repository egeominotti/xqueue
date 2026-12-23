//! Synchronous inline fast-path command dispatcher for hot non-blocking Protocol v3 commands
//! (`PUSH`, `PUSHB`, `ACK`, `ACKB`, `GetState`, `Ping`), bypassing `tokio::spawn`, `Box::pin`,
//! and `serde_json::Value` allocations whenever the active `CoreBackend` supports sync hooks.

use super::DispatchContext;
use super::parse::{extract_optional_result, get_str, map_get, raw_results_array};
use super::reply::{
    DispatchReply, encode_ok_ids_reply, error_reply, json_data, json_error, json_ok, json_ok_id,
};
use rmpv::Value;
use xqueue_core::codec::{
    encode_js_safe_value, extract_fast_push_data_slice, parse_job_input_from_map,
    parse_keep_jobs_policy,
};
use xqueue_core::validation::validate_queue_name;
use xqueue_core::{
    CompactJobId, JobInput, KeepJobsPolicy, MAX_BATCH_COMMAND_ITEMS, TransitionOutcome, now_ms,
};

/// A pre-validated plain `PUSH` frame eligible for single-lock same-queue micro-batching.
pub struct PlainPushItem {
    pub queue: String,
    pub input: JobInput,
    pub req_id: Option<String>,
}

/// Attempt to parse a `PUSH` frame into a plain micro-batchable `JobInput`.
/// Returns `None` if validation fails or any dedup/customId/dependency/durable option is set,
/// so the caller falls back to per-frame handling with exact error isolation.
pub fn try_parse_plain_push(
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    req_id: Option<&str>,
) -> Option<PlainPushItem> {
    let queue = get_str(entries, "queue")?;
    validate_queue_name(queue).ok()?;
    let raw_data = raw_frame
        .and_then(extract_fast_push_data_slice)
        .map(|ex| ex.data_slice);
    let mut input = parse_job_input_from_map(entries, raw_data, true).ok()?;
    if input.durable
        || input.custom_id.is_some()
        || input.unique_key.is_some()
        || input.debounce_id.is_some()
        || !input.depends_on.is_empty()
        || input.parent_id.is_some()
        || input.group_max_size.is_some()
    {
        return None;
    }
    xqueue_core::validation::validate_and_normalize_job_input(&mut input).ok()?;
    Some(PlainPushItem {
        queue: queue.to_string(),
        input,
        req_id: req_id.map(ToString::to_string),
    })
}

/// Synchronously execute hot non-blocking commands inline when supported by `ctx.backend`.
/// Returns `None` when async dispatch is required (e.g. `PostgresEngine`, `durable: true`,
/// blocking `PULL`/`WaitJob`, or uncommon commands).
pub fn try_dispatch_sync(
    cmd: &str,
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> Option<DispatchReply> {
    let b = &ctx.backend;
    match cmd {
        "Ping" => Some(encode_ping_reply(req_id)),
        "GetState" => {
            let Some(id_str) = get_str(entries, "id") else {
                return Some(json_error("Job ID is required", req_id));
            };
            let st = b.try_get_state_sync(&CompactJobId::from_str_smart(id_str))?;
            Some(encode_state_reply(id_str, st.as_str(), req_id))
        }
        "PUSH" => {
            let Some(queue) = get_str(entries, "queue") else {
                return Some(json_error("Queue name is required", req_id));
            };
            if let Err(e) = validate_queue_name(queue) {
                return Some(error_reply(e, req_id));
            }
            let raw_data = raw_frame
                .and_then(extract_fast_push_data_slice)
                .map(|ex| ex.data_slice);
            let input = match parse_job_input_from_map(entries, raw_data, true) {
                Ok(inp) => inp,
                Err(e) => return Some(error_reply(e, req_id)),
            };
            let res = b.try_push_sync(queue, input)?;
            Some(match res {
                Ok(id) => id.with_str(|s| json_ok_id(s, req_id)),
                Err(e) => error_reply(e, req_id),
            })
        }
        "PUSHB" => {
            let Some(queue) = get_str(entries, "queue") else {
                return Some(json_error("Queue name is required", req_id));
            };
            if let Err(e) = validate_queue_name(queue) {
                return Some(error_reply(e, req_id));
            }
            let Some(Value::Array(raw_jobs)) = map_get(entries, "jobs") else {
                return Some(json_error("jobs must be an array", req_id));
            };
            if raw_jobs.len() > MAX_BATCH_COMMAND_ITEMS {
                return Some(json_error(
                    format!("Batch size exceeds maximum of {MAX_BATCH_COMMAND_ITEMS} jobs"),
                    req_id,
                ));
            }
            let mut inputs = Vec::with_capacity(raw_jobs.len());
            for item in raw_jobs {
                let Value::Map(jm) = item else {
                    return Some(json_error("Each job must be an object", req_id));
                };
                match parse_job_input_from_map(jm, None, false) {
                    Ok(inp) => inputs.push(inp),
                    Err(e) => return Some(error_reply(e, req_id)),
                }
            }
            let res = b.try_push_batch_sync(queue, inputs)?;
            Some(match res {
                Ok(ids) => encode_ok_ids_reply(&ids, req_id),
                Err(e) => error_reply(e, req_id),
            })
        }
        "ACK" => {
            let Some(id_str) = get_str(entries, "id").filter(|s| !s.is_empty()) else {
                return Some(json_error("ACK id must be a non-empty string", req_id));
            };
            let roc = match map_get(entries, "removeOnComplete") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_keep_jobs_policy(v, "removeOnComplete") {
                    Ok(p) => Some(p),
                    Err(e) => return Some(error_reply(e, req_id)),
                },
            };
            let result_mp = extract_optional_result(entries, "result", raw_frame);
            let token = get_str(entries, "token");
            let res = b.try_ack_sync(&CompactJobId::from_str_smart(id_str), result_mp, token, roc)?;
            Some(match res {
                Ok(TransitionOutcome::AlreadyFinalized) => json_data(
                    serde_json::json!({ "applied": false, "reason": "already-finalized" }),
                    req_id,
                ),
                Ok(TransitionOutcome::Applied) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            })
        }
        "ACKB" => handle_ackb_sync(entries, raw_frame, ctx, req_id),
        "PUSHF" => {
            if !b.supports_sync_fast_path() { return None; }
            let flow_inputs = match super::core_push::parse_push_flow_inputs(entries, req_id) {
                Ok(v) => v,
                Err(reply) => return Some(reply),
            };
            let mut buf = Vec::new();
            let res = b.try_push_flow_encoded_sync(flow_inputs, req_id, &mut buf)?;
            Some(match res {
                Ok(()) => DispatchReply::MsgPack(buf),
                Err(e) => error_reply(e, req_id),
            })
        }
        "RelayPublish" | "RelayAck" => {
            super::fast_relay::try_dispatch_relay_sync(cmd, entries, ctx, req_id)
        }
        _ => None,
    }
}

fn handle_ackb_sync(
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> Option<DispatchReply> {
    let Some(Value::Array(raw_ids)) = map_get(entries, "ids") else {
        return Some(json_error("ACKB ids must be an array", req_id));
    };
    if raw_ids.len() > MAX_BATCH_COMMAND_ITEMS {
        return Some(json_error(
            format!("ACKB exceeds maximum batch size of {MAX_BATCH_COMMAND_ITEMS}"),
            req_id,
        ));
    }
    let mut ids = Vec::with_capacity(raw_ids.len());
    for item in raw_ids {
        let Some(s) = item.as_str().filter(|s| !s.is_empty()) else {
            return Some(json_error("ACKB ids must contain non-empty strings", req_id));
        };
        ids.push(CompactJobId::from_str_smart(s));
    }
    let results = match map_get(entries, "results") {
        None | Some(Value::Nil) => None,
        Some(Value::Array(arr)) if arr.len() == ids.len() => {
            let raw_arr = if arr.iter().any(Value::is_nil) {
                raw_results_array(raw_frame)
            } else {
                None
            };
            Some(
                arr.iter()
                    .enumerate()
                    .map(|(i, v)| match v {
                        Value::Ext(0, _) => None,
                        Value::Nil => {
                            let is_undef = raw_arr
                                .as_ref()
                                .and_then(|ra| ra.get(i))
                                .is_some_and(|rv| matches!(rv, Value::Ext(0, _)));
                            if is_undef { None } else { Some(vec![0xc0].into_boxed_slice()) }
                        }
                        other => encode_js_safe_value(other).ok().map(Vec::into_boxed_slice),
                    })
                    .collect(),
            )
        }
        Some(Value::Array(_)) => {
            return Some(json_error("ACKB results length must match ids length", req_id));
        }
        _ => return Some(json_error("ACKB results must be an array", req_id)),
    };
    let tokens = match map_get(entries, "tokens") {
        None | Some(Value::Nil) => None,
        Some(Value::Array(arr)) if arr.len() == ids.len() => {
            Some(arr.iter().map(|v| v.as_str().map(ToString::to_string)).collect())
        }
        Some(Value::Array(_)) => {
            return Some(json_error("ACKB tokens length must match ids length", req_id));
        }
        _ => return Some(json_error("ACKB tokens must be an array", req_id)),
    };
    let rocs = match map_get(entries, "removeOnCompletes") {
        None | Some(Value::Nil) => None,
        Some(Value::Array(arr)) if arr.len() == ids.len() => {
            let mut out: Vec<Option<KeepJobsPolicy>> = Vec::with_capacity(arr.len());
            for (i, v) in arr.iter().enumerate() {
                if v.is_nil() {
                    out.push(None);
                } else {
                    match parse_keep_jobs_policy(v, &format!("removeOnCompletes[{i}]")) {
                        Ok(p) => out.push(Some(p)),
                        Err(e) => return Some(error_reply(e, req_id)),
                    }
                }
            }
            Some(out)
        }
        Some(Value::Array(_)) => return Some(json_error("ACKB removeOnCompletes length must match ids length", req_id)),
        _ => return Some(json_error("ACKB removeOnCompletes must be an array", req_id)),
    };
    let res = ctx.backend.try_ack_batch_sync(ids, results, tokens, rocs)?;
    Some(match res {
        Ok(out) if out.ignored_ids.is_empty() => json_ok(req_id),
        Ok(out) => json_data(
            serde_json::json!({ "ignoredIds": out.ignored_ids, "ignoredIndices": out.ignored_indices }),
            req_id,
        ),
        Err(e) => error_reply(e, req_id),
    })
}

fn encode_ping_reply(req_id: Option<&str>) -> DispatchReply {
    let mut buf = Vec::with_capacity(64);
    let _ = rmp::encode::write_map_len(&mut buf, if req_id.is_some() { 3 } else { 2 });
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "data");
    let _ = rmp::encode::write_map_len(&mut buf, 2);
    let _ = rmp::encode::write_str(&mut buf, "pong");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "time");
    let _ = rmp::encode::write_u64(&mut buf, now_ms().max(0) as u64);
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}

fn encode_state_reply(id: &str, state: &str, req_id: Option<&str>) -> DispatchReply {
    let mut buf = Vec::with_capacity(64 + id.len());
    let _ = rmp::encode::write_map_len(&mut buf, if req_id.is_some() { 4 } else { 3 });
    let _ = rmp::encode::write_str(&mut buf, "ok");
    let _ = rmp::encode::write_bool(&mut buf, true);
    let _ = rmp::encode::write_str(&mut buf, "id");
    let _ = rmp::encode::write_str(&mut buf, id);
    let _ = rmp::encode::write_str(&mut buf, "state");
    let _ = rmp::encode::write_str(&mut buf, state);
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut buf, "reqId");
        let _ = rmp::encode::write_str(&mut buf, rid);
    }
    DispatchReply::MsgPack(buf)
}
