//! Relay node lifecycle command handlers (`RelayRegisterNode`, `RelayHeartbeat`, `RelayUnregisterNode`, `RelaySweepNodes`).

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_safe_int};
use super::reply::{DispatchReply, error_reply, json_data, json_error};
use rmpv::Value;
use xqueue_core::codec::rmpv_to_json;
use xqueue_core::error::{RelayError, RelayErrorCode};
use xqueue_core::relay::{RelayNodeInfo, validate_relay_id};

const MAX_RELAY_INBOX_MAX_LENGTH: i64 = 2_147_483_647;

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
        "RelayRegisterNode" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let nid = match require_relay_id(entries, "nodeId") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let Some(lease) = map_get(entries, "leaseDurationMs")
                .and_then(parse_safe_int)
                .filter(|&n| n >= 1)
            else {
                return json_error("leaseDurationMs must be a positive safe integer", req_id);
            };
            let Some(max_len) = map_get(entries, "inboxMaxLength")
                .and_then(parse_safe_int)
                .filter(|&n| (1..=MAX_RELAY_INBOX_MAX_LENGTH).contains(&n))
            else {
                return json_error(
                    format!(
                        "inboxMaxLength must be a positive safe integer <= {MAX_RELAY_INBOX_MAX_LENGTH}"
                    ),
                    req_id,
                );
            };
            let info = map_get(entries, "info")
                .map(|v| {
                    serde_json::from_value::<RelayNodeInfo>(rmpv_to_json(v)).unwrap_or_default()
                })
                .unwrap_or_default();
            match b
                .relay_register_node(ns, nid, info, lease, max_len as usize)
                .await
            {
                Ok(st) => json_data(serde_json::to_value(st).unwrap_or_default(), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayHeartbeat" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let nid = match require_relay_id(entries, "nodeId") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let Some(lease) = map_get(entries, "leaseDurationMs")
                .and_then(parse_safe_int)
                .filter(|&n| n >= 1)
            else {
                return json_error("leaseDurationMs must be a positive safe integer", req_id);
            };
            match b.relay_heartbeat(ns, nid, lease).await {
                Ok(res) => json_data(serde_json::to_value(res).unwrap_or_default(), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayUnregisterNode" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let nid = match require_relay_id(entries, "nodeId") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            match b.relay_unregister_node(ns, nid).await {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelaySweepNodes" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            match b.relay_sweep_nodes(ns).await {
                Ok(swept) => json_data(serde_json::json!({ "swept": swept }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
