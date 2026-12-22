//! Job lock extension, child dependency, and deduplication management command handlers.

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_lock_duration};
use super::reply::{DispatchReply, error_reply, json_data, json_error, json_ok, with_req_id};
use rmpv::Value;
use xqueue_core::{CompactJobId, DEFAULT_LOCK_TTL_MS, MAX_BATCH_COMMAND_ITEMS};

const LOCK_NOT_EXTENDED_ERROR: &str = "Lock not found or invalid token";

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "ExtendLock" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let duration_opt = match map_get(entries, "duration") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_lock_duration(v, "duration") {
                    Ok(n) => Some(n),
                    Err(e) => return error_reply(e, req_id),
                },
            };
            let Some(tok) = get_str(entries, "token").filter(|s| !s.is_empty()) else {
                return json_error(LOCK_NOT_EXTENDED_ERROR, req_id);
            };
            let jid = CompactJobId::from_str_smart(id_str);
            if duration_opt == Some(0.0) {
                match b.job_heartbeat(&jid, Some(tok), Some(0)).await {
                    Ok(true) => json_ok(req_id),
                    Ok(false) => json_error(LOCK_NOT_EXTENDED_ERROR, req_id),
                    Err(e) => error_reply(e, req_id),
                }
            } else {
                let dur_ms = match duration_opt {
                    None => DEFAULT_LOCK_TTL_MS,
                    Some(d) => (d.ceil().min(i64::MAX as f64) as i64).max(1),
                };
                match b.extend_lock(&jid, Some(tok), dur_ms).await {
                    Ok(()) => json_ok(req_id),
                    Err(e) => error_reply(e, req_id),
                }
            }
        }
        "ExtendLocks" => {
            let Some(Value::Array(raw_ids)) = map_get(entries, "ids") else {
                return json_error("ExtendLocks ids and tokens must be arrays", req_id);
            };
            let Some(Value::Array(raw_tokens)) = map_get(entries, "tokens") else {
                return json_error("ExtendLocks ids and tokens must be arrays", req_id);
            };
            if raw_ids.len() > MAX_BATCH_COMMAND_ITEMS {
                return json_error(
                    format!("ExtendLocks exceeds maximum batch size of {MAX_BATCH_COMMAND_ITEMS}"),
                    req_id,
                );
            }
            let mut ids = Vec::with_capacity(raw_ids.len());
            for item in raw_ids {
                let Some(s) = item.as_str() else {
                    return json_error("ExtendLocks ids must contain strings", req_id);
                };
                ids.push(CompactJobId::from_str_smart(s));
            }
            let raw_durs: Option<&[Value]> = match map_get(entries, "durations") {
                None | Some(Value::Nil) => None,
                Some(Value::Array(arr)) => Some(arr.as_slice()),
                _ => return json_error("ExtendLocks durations must be an array", req_id),
            };
            // Validate every duration before extending any lease!
            let mut parsed_durs: Vec<Option<f64>> = Vec::with_capacity(ids.len());
            for idx in 0..ids.len() {
                let d_opt = match raw_durs.and_then(|a| a.get(idx)) {
                    None | Some(Value::Nil) => None,
                    Some(v) => match parse_lock_duration(v, "duration") {
                        Ok(n) => Some(n),
                        Err(e) => return json_error(format!("durations[{idx}]: {e}"), req_id),
                    },
                };
                parsed_durs.push(d_opt);
            }
            let mut count = 0usize;
            for (idx, jid) in ids.iter().enumerate() {
                let Some(tok) = raw_tokens
                    .get(idx)
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let ok = if parsed_durs[idx] == Some(0.0) {
                    b.job_heartbeat(jid, Some(tok), Some(0))
                        .await
                        .unwrap_or(false)
                } else {
                    let dur_ms = match parsed_durs[idx] {
                        None => DEFAULT_LOCK_TTL_MS,
                        Some(d) => (d.ceil().min(i64::MAX as f64) as i64).max(1),
                    };
                    b.extend_lock(jid, Some(tok), dur_ms).await.is_ok()
                };
                if ok {
                    count += 1;
                }
            }
            DispatchReply::Json(with_req_id(
                serde_json::json!({ "ok": true, "count": count }),
                req_id,
            ))
        }
        "GetFailedChildrenValues" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b
                .get_failed_children_values(&CompactJobId::from_str_smart(id_str))
                .await
            {
                Ok(values) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "values": values }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetIgnoredChildrenFailures" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b
                .get_ignored_children_failures(&CompactJobId::from_str_smart(id_str))
                .await
            {
                Ok(values) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "values": values }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveChildDependency" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b
                .remove_child_dependency(&CompactJobId::from_str_smart(id_str))
                .await
            {
                Ok(removed) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "removed": removed }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveUnprocessedChildren" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b
                .remove_unprocessed_children(&CompactJobId::from_str_smart(id_str))
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveDeduplicationKey" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let Some(dedup_id) = get_str(entries, "deduplicationId") else {
                return json_error("deduplicationId is required", req_id);
            };
            match b.remove_deduplication_key(queue, dedup_id).await {
                Ok(count) => json_data(serde_json::json!({ "count": count }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveJobDeduplicationKey" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b
                .remove_job_deduplication_key(&CompactJobId::from_str_smart(id_str))
                .await
            {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
