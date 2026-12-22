//! Shared SSE/WebSocket event name mapping, compact payloads, and periodic telemetry snapshots
//! matching `ws/constants.ts`, `ws/snapshots.ts`, and `sseHandler.ts`.

use super::server::HttpState;
use std::sync::atomic::Ordering;
use xqueue_core::{EventType, JobEvent, now_ms};
use xqueue_engine::backend::BrokerBackend;
use xqueue_engine::prometheus::process_rss_bytes;

/// Map internal `JobEvent::event_type` string to typed WS/SSE event name (`ws/constants.ts:19-34`).
pub(super) fn ws_event_name_for(raw: &str) -> String {
    let mapped = match raw {
        "pushed" => Some(EventType::Pushed.ws_event_name()),
        "pulled" => Some(EventType::Pulled.ws_event_name()),
        "completed" => Some(EventType::Completed.ws_event_name()),
        "failed" => Some(EventType::Failed.ws_event_name()),
        "progress" => Some(EventType::Progress.ws_event_name()),
        "stalled" => Some(EventType::Stalled.ws_event_name()),
        "removed" => Some(EventType::Removed.ws_event_name()),
        "delayed" => Some(EventType::Delayed.ws_event_name()),
        "duplicated" => Some(EventType::Duplicated.ws_event_name()),
        "retried" => Some(EventType::Retried.ws_event_name()),
        "waiting-children" => Some(EventType::WaitingChildren.ws_event_name()),
        "drained" => Some(EventType::Drained.ws_event_name()),
        "paused" => Some(EventType::Paused.ws_event_name()),
        "resumed" => Some(EventType::Resumed.ws_event_name()),
        "groups:paused" => Some(EventType::GroupsPaused.ws_event_name()),
        "groups:resumed" => Some(EventType::GroupsResumed.ws_event_name()),
        "cleaned" => Some(EventType::Cleaned.ws_event_name()),
        "custom" => Some(EventType::Custom.ws_event_name()),
        _ => None,
    };
    match mapped {
        Some(s) => s.to_string(),
        None if raw.contains(':') => raw.to_string(),
        None => format!("job:{raw}"),
    }
}

/// Compact SSE event payload matching `sseHandler.ts:116-127` (`prev` NOT `prevState`!).
pub(super) fn compact_sse_event_payload(ev: &JobEvent) -> serde_json::Value {
    let mut m = serde_json::Map::new();
    m.insert("queue".into(), serde_json::json!(ev.queue));
    m.insert("jobId".into(), serde_json::json!(ev.job_id));
    m.insert("timestamp".into(), serde_json::json!(ev.timestamp));
    if let Some(ref err) = ev.error {
        m.insert("error".into(), serde_json::json!(err));
    }
    if let Some(prog) = ev.progress {
        m.insert("progress".into(), serde_json::json!(prog));
    }
    if let Some(ref prev) = ev.prev_state {
        m.insert("prev".into(), serde_json::json!(prev));
    }
    if let Some(delay) = ev.delay {
        m.insert("delay".into(), serde_json::json!(delay));
    }
    if let Some(ref gid) = ev.group_id {
        m.insert("groupId".into(), serde_json::json!(gid));
    }
    if let Some(ref name) = ev.name {
        m.insert("name".into(), serde_json::json!(name));
    }
    if let Some(count) = ev.count {
        m.insert("count".into(), serde_json::json!(count));
    }
    serde_json::Value::Object(m)
}

/// Compact WS subscribed event `data` object matching `wsHandler.ts:115-124`.
pub(super) fn compact_ws_event_data(ev: &JobEvent) -> serde_json::Value {
    let mut m = serde_json::Map::new();
    m.insert("queue".into(), serde_json::json!(ev.queue));
    m.insert("jobId".into(), serde_json::json!(ev.job_id));
    if let Some(ref err) = ev.error {
        m.insert("error".into(), serde_json::json!(err));
    }
    if let Some(prog) = ev.progress {
        m.insert("progress".into(), serde_json::json!(prog));
    }
    if let Some(ref prev) = ev.prev_state {
        m.insert("prev".into(), serde_json::json!(prev));
    }
    if let Some(delay) = ev.delay {
        m.insert("delay".into(), serde_json::json!(delay));
    }
    if let Some(ref gid) = ev.group_id {
        m.insert("groupId".into(), serde_json::json!(gid));
    }
    serde_json::Value::Object(m)
}

/// Build `stats:snapshot` payload (`ws/snapshots.ts:37-71`).
pub(super) async fn build_stats_snapshot(backend: &dyn BrokerBackend) -> Option<serde_json::Value> {
    let stats = backend.stats().await.ok()?;
    let workers = backend.list_workers().await.unwrap_or_default();
    let crons_len = backend.list_crons().await.map(|c| c.len()).unwrap_or(0);
    let dq = backend.dashboard_queues().await.unwrap_or_default();

    let total_workers = workers.len();
    let active_workers = workers.iter().filter(|(_, active)| *active).count();

    let mut queues_map = serde_json::Map::new();
    for q in dq {
        queues_map.insert(
            q.name,
            serde_json::json!({
                "waiting": q.waiting,
                "active": q.active,
                "delayed": q.delayed,
                "dlq": q.dlq,
                "paused": q.paused,
            }),
        );
    }

    Some(serde_json::json!({
        "waiting": stats.waiting,
        "active": stats.active,
        "delayed": stats.delayed,
        "completed": stats.completed,
        "dlq": stats.dlq,
        "totalPushed": stats.total_pushed,
        "totalCompleted": stats.total_completed,
        "totalFailed": stats.total_failed,
        "pushPerSec": stats.push_per_sec,
        "pullPerSec": stats.pull_per_sec,
        "uptime": stats.uptime,
        "queues": queues_map,
        "workers": { "total": total_workers, "active": active_workers },
        "cronJobs": crons_len,
    }))
}

/// Build `health:status` payload (`ws/snapshots.ts:73-89`).
pub(super) async fn build_health_snapshot(state: &HttpState, channel: &str) -> serde_json::Value {
    let storage = state.backend.storage_status().await.unwrap_or_default();
    let ok = !storage.disk_full && storage.error.is_none();
    let rss_mb = (process_rss_bytes() as f64 / 1024.0 / 1024.0).round() as u64;
    let uptime_s = now_ms().saturating_sub(state.started_at_ms).max(0) / 1000;
    let count = if channel == "sse" {
        state.counters.sse.load(Ordering::Relaxed)
    } else {
        state.counters.ws.load(Ordering::Relaxed)
    };
    let mut conns = serde_json::Map::new();
    conns.insert(channel.to_string(), serde_json::json!(count));
    serde_json::json!({
        "ok": ok,
        "uptime": uptime_s,
        "memory": { "rss": rss_mb, "heapUsed": rss_mb },
        "connections": conns,
    })
}

/// Build `storage:status` payload (`ws/snapshots.ts:91-96`).
pub(super) async fn build_storage_snapshot(backend: &dyn BrokerBackend) -> serde_json::Value {
    let collections = backend.memory_stats().await.unwrap_or_default();
    let disk_full = backend
        .storage_status()
        .await
        .map(|s| s.disk_full)
        .unwrap_or(false);
    serde_json::json!({
        "collections": collections,
        "diskFull": disk_full,
    })
}

/// Build `queue:counts` payload (`ws/broadcastTimers.ts:44-54`).
pub(super) async fn build_queue_counts_payload(
    backend: &dyn BrokerBackend,
    queue: &str,
) -> Option<serde_json::Value> {
    let c = backend.get_job_counts(queue).await.ok()?;
    Some(serde_json::json!({
        "queue": queue,
        "waiting": c.waiting,
        "prioritized": c.prioritized,
        "active": c.active,
        "completed": c.completed,
        "failed": c.failed,
        "delayed": c.delayed,
    }))
}
