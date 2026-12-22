//! Snapshot fetching (live TCP broker + `--demo` synthetic mode) for `xqueue top`.

use xqueue_client::ClientTransport;
use xqueue_core::now_ms;

#[derive(Debug, Clone, Default, serde::Serialize)]
pub(super) struct TopSnapshot {
    pub waiting: u64,
    pub active: u64,
    pub delayed: u64,
    pub completed: u64,
    pub dlq: u64,
    pub push_per_sec: f64,
    pub pull_per_sec: f64,
    pub rss_mb: u64,
    pub queues: Vec<serde_json::Value>,
    pub workers: Vec<serde_json::Value>,
    pub crons: Vec<serde_json::Value>,
    pub webhooks: Vec<serde_json::Value>,
    pub nodes: Vec<serde_json::Value>,
    pub timestamp: i64,
}

pub(super) async fn fetch_snapshot(tr: Option<&ClientTransport>, demo: bool) -> TopSnapshot {
    if demo || tr.is_none() {
        let t = (now_ms() / 1000) as u64;
        return TopSnapshot {
            waiting: 42 + (t % 17),
            active: 8 + (t % 5),
            delayed: 12,
            completed: 14_200 + t * 3,
            dlq: 2,
            push_per_sec: 1250.0 + (t % 200) as f64,
            pull_per_sec: 1245.0 + (t % 190) as f64,
            rss_mb: 14,
            queues: vec![
                serde_json::json!({"name": "emails", "waiting": 24, "active": 4, "delayed": 5, "dlq": 0, "paused": false}),
                serde_json::json!({"name": "payments", "waiting": 18, "active": 4, "delayed": 7, "dlq": 2, "paused": false}),
            ],
            workers: vec![
                serde_json::json!({"id": "wrk-demo-1", "name": "mail-worker", "queues": ["emails"], "activeJobs": 4, "processedJobs": 8900, "status": "active"}),
            ],
            crons: vec![
                serde_json::json!({"name": "daily-digest", "queue": "emails", "schedule": "0 9 * * *", "executions": 30}),
            ],
            webhooks: vec![],
            nodes: vec![
                serde_json::json!({"brokerId": "xqueue-demo-1", "status": "online", "uptimeMs": 3600000}),
            ],
            timestamp: now_ms(),
        };
    }

    let mut snap = TopSnapshot {
        timestamp: now_ms(),
        ..Default::default()
    };
    if let Some(ClientTransport::Tcp(c)) = tr {
        if let Ok(ov) = c.send(serde_json::json!({ "cmd": "DashboardOverview" })).await {
            if let Some(d) = ov.get("data") {
                snap.waiting = d.pointer("/stats/waiting").and_then(|v| v.as_u64()).unwrap_or(0);
                snap.active = d.pointer("/stats/active").and_then(|v| v.as_u64()).unwrap_or(0);
                snap.delayed = d.pointer("/stats/delayed").and_then(|v| v.as_u64()).unwrap_or(0);
                snap.completed = d.pointer("/stats/completed").and_then(|v| v.as_u64()).unwrap_or(0);
                snap.dlq = d.pointer("/stats/dlq").and_then(|v| v.as_u64()).unwrap_or(0);
                snap.push_per_sec = d.pointer("/throughput/pushPerSec").and_then(|v| v.as_f64()).unwrap_or(0.0);
                snap.pull_per_sec = d.pointer("/throughput/pullPerSec").and_then(|v| v.as_f64()).unwrap_or(0.0);
                snap.rss_mb = d.pointer("/memory/rss").and_then(|v| v.as_u64()).unwrap_or(0);
                if let Some(ws) = d.pointer("/workers/list").and_then(|v| v.as_array()) {
                    snap.workers = ws.clone();
                }
                if let Some(cs) = d
                    .get("crons")
                    .and_then(|v| v.as_array())
                    .or_else(|| d.pointer("/crons/list").and_then(|v| v.as_array()))
                {
                    snap.crons = cs.clone();
                }
                if let Some(ns) = d.pointer("/cluster/nodes").and_then(|v| v.as_array()) {
                    snap.nodes = ns.clone();
                }
            }
        }
        if let Ok(qs) = c.send(serde_json::json!({ "cmd": "DashboardQueues" })).await {
            if let Some(arr) = qs.pointer("/data/queues").and_then(|v| v.as_array()) {
                snap.queues = arr.clone();
            }
        }
        if let Ok(wh) = c.send(serde_json::json!({ "cmd": "ListWebhooks" })).await {
            if let Some(arr) = wh.pointer("/data/webhooks").and_then(|v| v.as_array()) {
                snap.webhooks = arr.clone();
            }
        }
    }
    snap
}
