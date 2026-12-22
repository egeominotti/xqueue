//! TCP `SubscribeEvents` and `UnsubscribeEvents` transport subscription handlers.

use super::writer::{BoundedFrameWriter, ConnSubscriptions};
use crate::tcp_dispatch::{error_reply, json_error, json_ok, map_get};
use parking_lot::Mutex;
use rmpv::Value;
use std::collections::HashSet;
use std::sync::Arc;
use xqueue_core::validation::validate_queue_name;
use xqueue_engine::backend::BrokerBackend;

pub(super) fn handle_unsubscribe_events(
    req_id: Option<&str>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    if let Some(t) = subs.lock().event_task.take() {
        t.abort();
    }
    let _ = fw.send_payload(&json_ok(req_id).into_msgpack());
}

const MAX_EVENT_TYPES: usize = 32;
const MAX_EVENT_TYPE_LEN: usize = 64;
const MAX_LAST_EVENT_ID_LEN: usize = 128;

pub(super) fn handle_subscribe_events(
    entries: &[(Value, Value)],
    req_id: Option<&str>,
    backend: &Arc<dyn BrokerBackend>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    let Some(queue) = map_get(entries, "queue").and_then(|v| v.as_str()) else {
        let _ = fw.send_payload(&json_error("Queue name is required", req_id).into_msgpack());
        return;
    };
    if let Err(e) = validate_queue_name(queue) {
        let _ = fw.send_payload(&error_reply(e, req_id).into_msgpack());
        return;
    }
    let event_types: Option<HashSet<String>> = match map_get(entries, "eventTypes") {
        None | Some(Value::Nil) => None,
        Some(Value::Array(arr)) => {
            if arr.is_empty() || arr.len() > MAX_EVENT_TYPES {
                let _ = fw.send_payload(
                    &json_error(
                        format!(
                            "eventTypes must be an array of 1 to {MAX_EVENT_TYPES} event type names"
                        ),
                        req_id,
                    )
                    .into_msgpack(),
                );
                return;
            }
            let mut set = HashSet::with_capacity(arr.len());
            for item in arr {
                let Some(s) = item
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= MAX_EVENT_TYPE_LEN)
                else {
                    let _ = fw.send_payload(
                        &json_error(
                            format!(
                                "eventTypes must be an array of 1 to {MAX_EVENT_TYPES} event type names"
                            ),
                            req_id,
                        )
                        .into_msgpack(),
                    );
                    return;
                };
                set.insert(s.to_string());
            }
            Some(set)
        }
        Some(_) => {
            let _ = fw.send_payload(
                &json_error(
                    format!(
                        "eventTypes must be an array of 1 to {MAX_EVENT_TYPES} event type names"
                    ),
                    req_id,
                )
                .into_msgpack(),
            );
            return;
        }
    };
    let last_event_id = match map_get(entries, "lastEventId") {
        None | Some(Value::Nil) => None,
        Some(v) => match v.as_str() {
            Some(s) if s.len() <= MAX_LAST_EVENT_ID_LEN => Some(s),
            _ => {
                let _ = fw.send_payload(
                    &json_error(
                        format!(
                            "lastEventId must be a string of at most {MAX_LAST_EVENT_ID_LEN} characters"
                        ),
                        req_id,
                    )
                    .into_msgpack(),
                );
                return;
            }
        },
    };

    // Subscribe live channel BEFORE reading replay window so zero events are missed!
    let mut live_rx = backend.events().subscribe();
    let replay = match last_event_id {
        Some(lid) if lid != "$" => backend.events().get_events_since(queue, lid),
        _ => Vec::new(),
    };

    // 1) Queue ACK strictly BEFORE any replay or live event frame!
    if !fw.send_payload(&json_ok(req_id).into_msgpack()) {
        return;
    }

    // 2) Replay historical events matching filter, deduplicating seen IDs
    let mut seen = HashSet::new();
    for ev in replay {
        if let Some(ref eid) = ev.event_id {
            seen.insert(eid.clone());
        }
        let matches = event_types
            .as_ref()
            .is_none_or(|f| f.contains(ev.event_type.as_str()));
        if matches {
            let frame = serde_json::json!({ "type": "event", "event": ev });
            if !fw.send_json(&frame) {
                return;
            }
        }
    }

    // 3) Spawn live forwarder task
    let q_owned = queue.to_string();
    let fw_c = fw.clone();
    let task = tokio::spawn(async move {
        loop {
            match live_rx.recv().await {
                Ok(ev) => {
                    if ev.queue != q_owned {
                        continue;
                    }
                    if let Some(ref eid) = ev.event_id {
                        if !seen.is_empty() && seen.remove(eid) {
                            continue;
                        }
                    }
                    let matches = event_types
                        .as_ref()
                        .is_none_or(|f| f.contains(ev.event_type.as_str()));
                    if matches {
                        let frame = serde_json::json!({ "type": "event", "event": ev });
                        if !fw_c.send_json(&frame) {
                            break;
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    if let Some(prev) = subs.lock().event_task.replace(task) {
        prev.abort();
    }
}
