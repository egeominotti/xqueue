//! Zero-`tokio::spawn`, zero-`serde_json::Value` synchronous inline fast-path for
//! `RelayPublish` and `RelayAck` on in-memory / SQLite backends.

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_safe_int};
use super::reply::{DispatchReply, error_reply, json_error};
use rmpv::Value;
use xqueue_core::codec::write_js_safe_u64;
use xqueue_core::error::{RelayError, RelayErrorCode};
use xqueue_core::relay::{DEFAULT_RELAY_MAX_MESSAGE_SIZE, validate_relay_id};

pub(super) fn try_dispatch_relay_sync(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> Option<DispatchReply> {
    if !ctx.backend.supports_sync_fast_path() {
        return None;
    }
    match cmd {
        "RelayPublish" => {
            let Some(ns) = get_str(entries, "namespace") else {
                let e = RelayError::new(
                    RelayErrorCode::InvalidId,
                    "namespace must be a non-empty string",
                );
                return Some(error_reply(e.into(), req_id));
            };
            if let Err(e) = validate_relay_id(ns, "namespace") {
                return Some(error_reply(e.into(), req_id));
            }
            let (Some(topic), Some(data)) = (get_str(entries, "topic"), get_str(entries, "data"))
            else {
                return Some(json_error(
                    "namespace, topic, and data are required",
                    req_id,
                ));
            };
            let retain_ms = match map_get(entries, "retainMs") {
                None | Some(Value::Nil) => 0i64,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 0 => n,
                    _ => {
                        return Some(json_error(
                            "retainMs must be a non-negative safe integer",
                            req_id,
                        ));
                    }
                },
            };
            let max_size = match map_get(entries, "maxSize") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 1 => {
                        Some((n as usize).min(DEFAULT_RELAY_MAX_MESSAGE_SIZE))
                    }
                    _ => {
                        return Some(json_error(
                            "maxSize must be a positive safe integer",
                            req_id,
                        ));
                    }
                },
            };
            match ctx
                .backend
                .relay()
                .publish(ns, topic, data.to_string(), retain_ms, max_size)
            {
                Ok(res) => Some(encode_relay_publish_reply(
                    &res.mid,
                    res.nodes as u64,
                    res.endpoints as u64,
                    req_id,
                )),
                Err(e) => Some(error_reply(e, req_id)),
            }
        }
        "RelayAck" => {
            let Some(ns) = get_str(entries, "namespace") else {
                let e = RelayError::new(
                    RelayErrorCode::InvalidId,
                    "namespace must be a non-empty string",
                );
                return Some(error_reply(e.into(), req_id));
            };
            if let Err(e) = validate_relay_id(ns, "namespace") {
                return Some(error_reply(e.into(), req_id));
            }
            let Some(nid) = get_str(entries, "nodeId") else {
                let e = RelayError::new(
                    RelayErrorCode::InvalidId,
                    "nodeId must be a non-empty string",
                );
                return Some(error_reply(e.into(), req_id));
            };
            if let Err(e) = validate_relay_id(nid, "nodeId") {
                return Some(error_reply(e.into(), req_id));
            }
            let Some(up_to) = map_get(entries, "upToSeq")
                .and_then(parse_safe_int)
                .filter(|&n| n >= 0)
            else {
                return Some(json_error(
                    "upToSeq must be a non-negative safe integer",
                    req_id,
                ));
            };
            match ctx.backend.relay().ack(ns, nid, up_to as u64) {
                Ok(acked) => Some(encode_relay_ack_reply(acked as u64, req_id)),
                Err(e) => Some(error_reply(e, req_id)),
            }
        }
        _ => None,
    }
}

fn encode_relay_publish_reply(
    mid: &str,
    nodes: u64,
    endpoints: u64,
    req_id: Option<&str>,
) -> DispatchReply {
    let mut w = Vec::with_capacity(96 + mid.len());
    let _ = rmp::encode::write_map_len(&mut w, if req_id.is_some() { 3 } else { 2 });
    let _ = rmp::encode::write_str(&mut w, "ok");
    let _ = rmp::encode::write_bool(&mut w, true);
    let _ = rmp::encode::write_str(&mut w, "data");
    let _ = rmp::encode::write_map_len(&mut w, 3);
    let _ = rmp::encode::write_str(&mut w, "mid");
    let _ = rmp::encode::write_str(&mut w, mid);
    let _ = rmp::encode::write_str(&mut w, "nodes");
    let _ = write_js_safe_u64(&mut w, nodes);
    let _ = rmp::encode::write_str(&mut w, "endpoints");
    let _ = write_js_safe_u64(&mut w, endpoints);
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut w, "reqId");
        let _ = rmp::encode::write_str(&mut w, rid);
    }
    DispatchReply::MsgPack(w)
}

fn encode_relay_ack_reply(acked: u64, req_id: Option<&str>) -> DispatchReply {
    let mut w = Vec::with_capacity(64);
    let _ = rmp::encode::write_map_len(&mut w, if req_id.is_some() { 3 } else { 2 });
    let _ = rmp::encode::write_str(&mut w, "ok");
    let _ = rmp::encode::write_bool(&mut w, true);
    let _ = rmp::encode::write_str(&mut w, "data");
    let _ = rmp::encode::write_map_len(&mut w, 1);
    let _ = rmp::encode::write_str(&mut w, "acked");
    let _ = write_js_safe_u64(&mut w, acked);
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(&mut w, "reqId");
        let _ = rmp::encode::write_str(&mut w, rid);
    }
    DispatchReply::MsgPack(w)
}
