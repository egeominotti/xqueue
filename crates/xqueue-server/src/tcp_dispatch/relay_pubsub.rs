//! Relay pub/sub, inbox read, ack, and retained message mutation command handlers.

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_safe_int};
use super::reply::{DispatchReply, error_reply, json_data, json_error};
use rmpv::Value;
use xqueue_core::error::{RelayError, RelayErrorCode};
use xqueue_core::relay::{DEFAULT_RELAY_MAX_MESSAGE_SIZE, validate_relay_id};

fn require_relay_id<'a>(
    entries: &'a [(Value, Value)],
    key: &str,
) -> Result<&'a str, RelayError> {
    let Some(s) = get_str(entries, key) else {
        return Err(RelayError::new(
            RelayErrorCode::InvalidId,
            format!("{key} must be a non-empty string"),
        ));
    };
    validate_relay_id(s, key)?;
    Ok(s)
}

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "RelayAddSubscription" => {
            let (Some(ns), Some(nid), Some(eid), Some(pat)) = (
                get_str(entries, "namespace"),
                get_str(entries, "nodeId"),
                get_str(entries, "endpointId"),
                get_str(entries, "pattern"),
            ) else {
                return json_error(
                    "namespace, nodeId, endpointId, and pattern are required",
                    req_id,
                );
            };
            match b.relay_add_subscription(ns, nid, eid, pat).await {
                Ok(retained) => json_data(serde_json::json!({ "retained": retained }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayRemoveSubscription" => {
            let (Some(ns), Some(nid), Some(eid)) = (
                get_str(entries, "namespace"),
                get_str(entries, "nodeId"),
                get_str(entries, "endpointId"),
            ) else {
                return json_error("namespace, nodeId, and endpointId are required", req_id);
            };
            let pat = get_str(entries, "pattern");
            match b.relay_remove_subscription(ns, nid, eid, pat).await {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayPublish" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let (Some(topic), Some(data)) = (get_str(entries, "topic"), get_str(entries, "data"))
            else {
                return json_error("namespace, topic, and data are required", req_id);
            };
            let retain_ms = match map_get(entries, "retainMs") {
                None | Some(Value::Nil) => 0i64,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 0 => n,
                    _ => return json_error("retainMs must be a non-negative safe integer", req_id),
                },
            };
            let max_size = match map_get(entries, "maxSize") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 1 => {
                        Some((n as usize).min(DEFAULT_RELAY_MAX_MESSAGE_SIZE))
                    }
                    _ => return json_error("maxSize must be a positive safe integer", req_id),
                },
            };
            match b
                .relay_publish(ns, topic, data.to_string(), retain_ms, max_size)
                .await
            {
                Ok(res) => json_data(serde_json::to_value(res).unwrap_or_default(), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayReadInbox" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let nid = match require_relay_id(entries, "nodeId") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let after_seq = match map_get(entries, "afterSeq") {
                None | Some(Value::Nil) => 0u64,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 0 => n as u64,
                    _ => return json_error("afterSeq must be a non-negative safe integer", req_id),
                },
            };
            let limit = match map_get(entries, "limit") {
                None | Some(Value::Nil) => 0usize,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 1 => n as usize,
                    _ => return json_error("limit must be a positive safe integer", req_id),
                },
            };
            match b.relay_read_inbox(ns, nid, after_seq, limit).await {
                Ok(entries) => json_data(serde_json::json!({ "entries": entries }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayAck" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let nid = match require_relay_id(entries, "nodeId") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let Some(up_to) = map_get(entries, "upToSeq")
                .and_then(parse_safe_int)
                .filter(|&n| n >= 0)
            else {
                return json_error("upToSeq must be a non-negative safe integer", req_id);
            };
            match b.relay_ack(ns, nid, up_to as u64).await {
                Ok(acked) => json_data(serde_json::json!({ "acked": acked }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayDeleteRetained" => {
            let (Some(ns), Some(topic)) = (get_str(entries, "namespace"), get_str(entries, "topic"))
            else {
                return json_error("namespace and topic are required", req_id);
            };
            match b.relay_delete_retained(ns, topic).await {
                Ok(deleted) => json_data(serde_json::json!({ "deleted": deleted }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
