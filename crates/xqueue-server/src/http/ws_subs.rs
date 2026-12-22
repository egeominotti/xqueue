//! WebSocket `Subscribe`/`Unsubscribe` wildcard pattern registry & command handlers
//! matching `ws/constants.ts:36-151` and `ws/subscriptions.ts:19-65`.

use std::collections::HashSet;

pub(super) fn is_valid_ws_pattern(pattern: &str) -> bool {
    matches!(
        pattern,
        "*" | "job:pushed"
            | "job:active"
            | "job:completed"
            | "job:failed"
            | "job:removed"
            | "job:promoted"
            | "job:progress"
            | "job:delayed"
            | "job:stalled"
            | "job:retried"
            | "job:discarded"
            | "job:priority-changed"
            | "job:data-updated"
            | "job:delay-changed"
            | "job:timeout"
            | "job:lock-expired"
            | "job:deduplicated"
            | "job:waiting-children"
            | "job:dependencies-resolved"
            | "job:moved-to-delayed"
            | "job:expired"
            | "job:*"
            | "queue:created"
            | "queue:removed"
            | "queue:paused"
            | "queue:resumed"
            | "queue:drained"
            | "queue:cleaned"
            | "queue:obliterated"
            | "queue:counts"
            | "queue:idle"
            | "queue:threshold"
            | "queue:*"
            | "groups:paused"
            | "groups:resumed"
            | "groups:*"
            | "dlq:added"
            | "dlq:retried"
            | "dlq:retry-all"
            | "dlq:purged"
            | "dlq:auto-retried"
            | "dlq:expired"
            | "dlq:*"
            | "flow:completed"
            | "flow:failed"
            | "flow:*"
            | "cron:created"
            | "cron:updated"
            | "cron:deleted"
            | "cron:fired"
            | "cron:missed"
            | "cron:skipped"
            | "cron:*"
            | "worker:connected"
            | "worker:disconnected"
            | "worker:heartbeat"
            | "worker:idle"
            | "worker:removed-stale"
            | "worker:overloaded"
            | "worker:error"
            | "worker:*"
            | "ratelimit:set"
            | "ratelimit:cleared"
            | "ratelimit:hit"
            | "ratelimit:rejected"
            | "concurrency:set"
            | "concurrency:cleared"
            | "concurrency:rejected"
            | "ratelimit:*"
            | "concurrency:*"
            | "webhook:added"
            | "webhook:removed"
            | "webhook:fired"
            | "webhook:failed"
            | "webhook:enabled"
            | "webhook:disabled"
            | "webhook:*"
            | "batch:pushed"
            | "batch:pulled"
            | "batch:*"
            | "client:connected"
            | "client:disconnected"
            | "client:*"
            | "auth:failed"
            | "auth:*"
            | "cleanup:orphans-removed"
            | "cleanup:stale-deps-removed"
            | "cleanup:*"
            | "health:status"
            | "health:*"
            | "stats:snapshot"
            | "stats:*"
            | "storage:status"
            | "storage:backup-started"
            | "storage:backup-completed"
            | "storage:backup-failed"
            | "storage:size-warning"
            | "storage:*"
            | "server:started"
            | "server:shutdown"
            | "server:recovered"
            | "server:memory-warning"
            | "server:*"
            | "memory:compacted"
            | "memory:*"
            | "config:stall-changed"
            | "config:dlq-changed"
            | "config:*"
    )
}

pub(super) fn matches_ws_subscription(event: &str, subs: &HashSet<String>) -> bool {
    if subs.contains("*") || subs.contains(event) {
        return true;
    }
    if let Some((prefix, _)) = event.split_once(':') {
        return subs.contains(&format!("{prefix}:*"));
    }
    false
}

fn with_optional_req_id(mut obj: serde_json::Value, req_id: Option<&str>) -> serde_json::Value {
    if let (Some(rid), Some(m)) = (req_id, obj.as_object_mut()) {
        m.insert("reqId".into(), serde_json::json!(rid));
    }
    obj
}

pub(super) fn handle_ws_subscribe(
    subs: &mut Option<HashSet<String>>,
    val: &serde_json::Value,
    req_id: Option<&str>,
) -> serde_json::Value {
    let Some(events_arr) = val.get("events").and_then(|v| v.as_array()) else {
        return with_optional_req_id(
            serde_json::json!({ "ok": false, "error": "events must be a non-empty array" }),
            req_id,
        );
    };
    if events_arr.is_empty() {
        return with_optional_req_id(
            serde_json::json!({ "ok": false, "error": "events must be a non-empty array" }),
            req_id,
        );
    }
    let mut invalid = Vec::new();
    let mut parsed = Vec::with_capacity(events_arr.len());
    for item in events_arr {
        match item.as_str() {
            Some(s) if is_valid_ws_pattern(s) => parsed.push(s.to_string()),
            Some(s) => invalid.push(s.to_string()),
            None => invalid.push(item.to_string()),
        }
    }
    if !invalid.is_empty() {
        return with_optional_req_id(
            serde_json::json!({ "ok": false, "error": format!("Invalid: {}", invalid.join(", ")) }),
            req_id,
        );
    }
    let set = subs.get_or_insert_with(HashSet::new);
    for ev in parsed {
        set.insert(ev);
    }
    let subscribed: Vec<String> = set.iter().cloned().collect();
    with_optional_req_id(
        serde_json::json!({ "ok": true, "subscribed": subscribed }),
        req_id,
    )
}

pub(super) fn handle_ws_unsubscribe(
    subs: &mut Option<HashSet<String>>,
    val: &serde_json::Value,
    req_id: Option<&str>,
) -> serde_json::Value {
    let Some(set) = subs.as_mut() else {
        return with_optional_req_id(serde_json::json!({ "ok": true, "subscribed": [] }), req_id);
    };
    match val.get("events").and_then(|v| v.as_array()) {
        Some(arr) if !arr.is_empty() => {
            for item in arr {
                if let Some(s) = item.as_str() {
                    set.remove(s);
                }
            }
        }
        _ => set.clear(),
    }
    let subscribed: Vec<String> = set.iter().cloned().collect();
    with_optional_req_id(
        serde_json::json!({ "ok": true, "subscribed": subscribed }),
        req_id,
    )
}
