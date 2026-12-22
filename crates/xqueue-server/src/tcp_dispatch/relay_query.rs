//! Relay inspection and query command handlers.

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_safe_int};
use super::reply::{DispatchReply, error_reply, json_data, json_error};
use rmpv::Value;
use xqueue_core::error::{RelayError, RelayErrorCode};
use xqueue_core::relay::{RelaySubscriptionFilter, validate_relay_id};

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

fn parse_slice(entries: &[(Value, Value)]) -> Result<(i64, i64), String> {
    let start = match map_get(entries, "start") {
        None | Some(Value::Nil) => 0i64,
        Some(v) => parse_safe_int(v).ok_or_else(|| "start must be a safe integer".to_string())?,
    };
    let end = match map_get(entries, "end") {
        None | Some(Value::Nil) => -1i64,
        Some(v) => parse_safe_int(v).ok_or_else(|| "end must be a safe integer".to_string())?,
    };
    Ok((start, end))
}

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "RelayGetCounts" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            match b.relay_get_counts(ns).await {
                Ok(c) => json_data(serde_json::to_value(c).unwrap_or_default(), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayGetNodes" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let (start, end) = match parse_slice(entries) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b.relay_get_nodes(ns, start, end).await {
                Ok(nodes) => json_data(serde_json::json!({ "nodes": nodes }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayGetSubscriptions" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let filter = match map_get(entries, "filter") {
                None | Some(Value::Nil) => None,
                Some(Value::Map(fm)) => {
                    if let Some(nid) = get_str(fm, "nodeId") {
                        Some(RelaySubscriptionFilter::NodeId(nid.to_string()))
                    } else if let Some(pat) = get_str(fm, "pattern") {
                        Some(RelaySubscriptionFilter::Pattern(pat.to_string()))
                    } else {
                        return json_error(
                            "filter must specify string nodeId or pattern",
                            req_id,
                        );
                    }
                }
                _ => return json_error("filter must be an object with nodeId or pattern", req_id),
            };
            let (start, end) = match parse_slice(entries) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b
                .relay_get_subscriptions(ns, filter.as_ref(), start, end)
                .await
            {
                Ok(subs) => json_data(serde_json::json!({ "subscriptions": subs }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayGetPatterns" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let (start, end) = match parse_slice(entries) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b.relay_get_patterns(ns, start, end).await {
                Ok(patterns) => json_data(serde_json::json!({ "patterns": patterns }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayGetRetained" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let (start, end) = match parse_slice(entries) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b.relay_get_retained(ns, start, end).await {
                Ok(retained) => json_data(serde_json::json!({ "retained": retained }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RelayGetNamespaces" => match b.relay_get_namespaces().await {
            Ok(namespaces) => json_data(serde_json::json!({ "namespaces": namespaces }), req_id),
            Err(e) => error_reply(e, req_id),
        },
        "RelayGetNodeConnections" => {
            let ns = match require_relay_id(entries, "namespace") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            let nid = match require_relay_id(entries, "nodeId") {
                Ok(v) => v,
                Err(e) => return error_reply(e.into(), req_id),
            };
            match b.relay_get_node_connections(ns, nid).await {
                Ok(connections) => {
                    json_data(serde_json::json!({ "connections": connections }), req_id)
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
