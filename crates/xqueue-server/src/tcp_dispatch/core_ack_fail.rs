//! Core settlement command handlers (`ACK`, `ACKB`, `FAIL`).

use super::DispatchContext;
use super::parse::{
    extract_optional_result, get_bool, get_f64, get_str, map_get, raw_results_array,
};
use super::reply::{DispatchReply, error_reply, json_data, json_error, json_ok};
use rmpv::Value;
use xqueue_core::codec::{encode_js_safe_value, parse_keep_jobs_policy};
use xqueue_core::{CompactJobId, KeepJobsPolicy, MAX_BATCH_COMMAND_ITEMS, TransitionOutcome};

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "ACK" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("ACK id must be a non-empty string", req_id);
            };
            if id_str.is_empty() {
                return json_error("ACK id must be a non-empty string", req_id);
            }
            let roc = match map_get(entries, "removeOnComplete") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_keep_jobs_policy(v, "removeOnComplete") {
                    Ok(p) => Some(p),
                    Err(e) => return error_reply(e, req_id),
                },
            };
            let result_mp = extract_optional_result(entries, "result", raw_frame);
            let token = get_str(entries, "token");
            let jid = CompactJobId::from_str_smart(id_str);
            match b.ack(&jid, result_mp, token, roc).await {
                Ok(TransitionOutcome::AlreadyFinalized) => json_data(
                    serde_json::json!({
                        "applied": false,
                        "reason": "already-finalized"
                    }),
                    req_id,
                ),
                Ok(TransitionOutcome::Applied) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ACKB" => {
            let Some(Value::Array(raw_ids)) = map_get(entries, "ids") else {
                return json_error("ACKB ids must be an array", req_id);
            };
            if raw_ids.len() > MAX_BATCH_COMMAND_ITEMS {
                return json_error(
                    format!("ACKB exceeds maximum batch size of {MAX_BATCH_COMMAND_ITEMS}"),
                    req_id,
                );
            }
            let mut ids = Vec::with_capacity(raw_ids.len());
            for item in raw_ids {
                let Some(s) = item.as_str() else {
                    return json_error("ACKB ids must contain non-empty strings", req_id);
                };
                if s.is_empty() {
                    return json_error("ACKB ids must contain non-empty strings", req_id);
                }
                ids.push(CompactJobId::from_str_smart(s));
            }
            let results = match map_get(entries, "results") {
                None | Some(Value::Nil) => None,
                Some(Value::Array(arr)) => {
                    if arr.len() != ids.len() {
                        return json_error("ACKB results length must match ids length", req_id);
                    }
                    let has_nil = arr.iter().any(Value::is_nil);
                    let raw_arr = if has_nil {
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
                                    if is_undef {
                                        None
                                    } else {
                                        Some(vec![0xc0].into_boxed_slice())
                                    }
                                }
                                other => encode_js_safe_value(other).ok().map(Vec::into_boxed_slice),
                            })
                            .collect(),
                    )
                }
                _ => return json_error("ACKB results must be an array", req_id),
            };
            let tokens = match map_get(entries, "tokens") {
                None | Some(Value::Nil) => None,
                Some(Value::Array(arr)) => {
                    if arr.len() != ids.len() {
                        return json_error("ACKB tokens length must match ids length", req_id);
                    }
                    Some(arr.iter().map(|v| v.as_str().map(ToString::to_string)).collect())
                }
                _ => return json_error("ACKB tokens must be an array", req_id),
            };
            let rocs = match map_get(entries, "removeOnCompletes") {
                None | Some(Value::Nil) => None,
                Some(Value::Array(arr)) => {
                    if arr.len() != ids.len() {
                        return json_error(
                            "ACKB removeOnCompletes length must match ids length",
                            req_id,
                        );
                    }
                    let mut out: Vec<Option<KeepJobsPolicy>> = Vec::with_capacity(arr.len());
                    for (i, v) in arr.iter().enumerate() {
                        if v.is_nil() {
                            out.push(None);
                        } else {
                            match parse_keep_jobs_policy(v, &format!("removeOnCompletes[{i}]")) {
                                Ok(p) => out.push(Some(p)),
                                Err(e) => return error_reply(e, req_id),
                            }
                        }
                    }
                    Some(out)
                }
                _ => return json_error("ACKB removeOnCompletes must be an array", req_id),
            };
            match b.ack_batch(ids, results, tokens, rocs).await {
                Ok(out) => {
                    if out.ignored_ids.is_empty() {
                        json_ok(req_id)
                    } else {
                        json_data(
                            serde_json::json!({
                                "ignoredIds": out.ignored_ids,
                                "ignoredIndices": out.ignored_indices,
                            }),
                            req_id,
                        )
                    }
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        "FAIL" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("FAIL id must be a non-empty string", req_id);
            };
            if id_str.is_empty() {
                return json_error("FAIL id must be a non-empty string", req_id);
            }
            let err_msg = match map_get(entries, "error") {
                None | Some(Value::Nil) => None,
                Some(v) => match v.as_str() {
                    Some(s) => Some(s.to_string()),
                    None => return json_error("FAIL error must be a string", req_id),
                },
            };
            let token = get_str(entries, "token");
            let unrecoverable = get_bool(entries, "unrecoverable").unwrap_or(false);
            let stack = map_get(entries, "stack").and_then(|v| {
                v.as_array().map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(ToString::to_string))
                        .take(100)
                        .collect()
                })
            });
            let rof = match map_get(entries, "removeOnFail") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_keep_jobs_policy(v, "removeOnFail") {
                    Ok(p) => Some(p),
                    Err(e) => return error_reply(e, req_id),
                },
            };
            let retry_delay = match map_get(entries, "retryDelay") {
                None | Some(Value::Nil) => None,
                Some(_) => {
                    let Some(d) = get_f64(entries, "retryDelay") else {
                        return json_error(
                            "FAIL retryDelay must be a non-negative finite number",
                            req_id,
                        );
                    };
                    if !d.is_finite() || d < 0.0 {
                        return json_error(
                            "FAIL retryDelay must be a non-negative finite number",
                            req_id,
                        );
                    }
                    Some(d as i64)
                }
            };
            let jid = CompactJobId::from_str_smart(id_str);
            match b
                .fail(&jid, err_msg, token, unrecoverable, stack, rof, retry_delay)
                .await
            {
                Ok(TransitionOutcome::AlreadyFinalized) => json_data(
                    serde_json::json!({
                        "applied": false,
                        "reason": "already-finalized"
                    }),
                    req_id,
                ),
                Ok(TransitionOutcome::Applied) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
