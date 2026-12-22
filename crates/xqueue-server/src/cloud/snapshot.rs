//! Single `CloudSnapshot` collector matching `snapshotCollector.ts:86-184`.

use super::CloudAgent;
use super::snapshot_items::{
    map_snapshot_crons, map_snapshot_dlq_entry, map_snapshot_job, map_snapshot_workers,
    map_top_errors,
};
use crate::config::BUNQUEUE_COMPAT_VERSION;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use xqueue_core::{JobState, now_ms};
use xqueue_engine::prometheus::process_rss_bytes;

const ALL_STATES: [JobState; 8] = [
    JobState::Waiting,
    JobState::Active,
    JobState::Delayed,
    JobState::Failed,
    JobState::Completed,
    JobState::Prioritized,
    JobState::Paused,
    JobState::WaitingChildren,
];

fn round_mib_2(bytes: u64) -> f64 {
    ((bytes as f64 / (1024.0 * 1024.0)) * 100.0).round() / 100.0
}

fn hostname_str() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

impl CloudAgent {
    pub(super) async fn collect_snapshot(
        &self,
        is_shutdown: bool,
        events: Option<Vec<serde_json::Value>>,
    ) -> serde_json::Value {
        let ts = now_ms();
        let seq = self.sequence_id.fetch_add(1, Ordering::Relaxed) + 1;
        let ov = self.backend.dashboard_overview().await.ok();
        let stats = self.backend.stats().await.unwrap_or_default();
        let mem_stats = self.backend.memory_stats().await.unwrap_or_default();
        let storage_raw = self.backend.storage_status().await.unwrap_or_default();
        let storage_err = match &storage_raw.error {
            None => None,
            Some(e) if storage_raw.disk_full => Some(e.clone()),
            Some(_) => Some("Internal server error".to_string()),
        };

        let dq_list = self.backend.dashboard_queues().await.unwrap_or_default();
        let mut queues = Vec::with_capacity(dq_list.len());
        let mut queue_configs = serde_json::Map::new();
        let mut recent_jobs = Vec::new();
        let mut dlq_entries = Vec::new();
        let mut err_map: HashMap<String, (usize, String, i64)> = HashMap::new();
        let mut paused_queues = 0usize;

        for dq in &dq_list {
            if dq.paused {
                paused_queues += 1;
            }
            let jc = self.backend.get_job_counts(&dq.name).await.unwrap_or_default();
            queues.push(serde_json::json!({
                "name": dq.name,
                "waiting": dq.waiting,
                "prioritized": dq.prioritized,
                "delayed": dq.delayed,
                "active": dq.active,
                "completed": jc.completed,
                "failed": jc.failed,
                "waiting-children": jc.waiting_children,
                "paused": dq.paused,
            }));

            let stall = self.backend.get_stall_config(&dq.name).await.unwrap_or_default();
            let dlq_cfg = self.backend.get_dlq_config(&dq.name).await.unwrap_or_default();
            let limits = self
                .backend
                .get_queue_limits(&dq.name, None)
                .await
                .unwrap_or_default();
            queue_configs.insert(
                dq.name.clone(),
                serde_json::json!({
                    "paused": dq.paused,
                    "rateLimit": limits.rate_limit,
                    "concurrencyLimit": limits.concurrency_limit,
                    "concurrencyActive": dq.active,
                    "stallConfig": {
                        "enabled": stall.enabled,
                        "stallInterval": stall.stall_interval,
                        "maxStalls": stall.max_stalls,
                        "gracePeriod": stall.grace_period,
                    },
                    "dlqConfig": {
                        "autoRetry": dlq_cfg.auto_retry,
                        "autoRetryInterval": dlq_cfg.auto_retry_interval,
                        "maxRetries": dlq_cfg.max_auto_retries,
                        "maxAge": dlq_cfg.max_age.unwrap_or(0),
                        "maxEntries": dlq_cfg.max_entries,
                    },
                }),
            );

            for st in ALL_STATES {
                if let Ok(jobs) = self
                    .backend
                    .get_jobs(&dq.name, Some(vec![st]), 0, 100, true)
                    .await
                {
                    for job in &jobs {
                        recent_jobs.push(map_snapshot_job(
                            job,
                            st,
                            self.config.include_job_data,
                            &self.config.redact_fields,
                        ));
                    }
                }
            }

            if let Ok(dlq_list) = self.backend.get_dlq(&dq.name, Some(100), None).await {
                for entry in &dlq_list {
                    dlq_entries.push(map_snapshot_dlq_entry(
                        entry,
                        self.config.include_job_data,
                        &self.config.redact_fields,
                        &mut err_map,
                    ));
                }
            }
        }

        let top_errors = map_top_errors(err_map);
        let workers_raw = self.backend.list_workers().await.unwrap_or_default();
        let active_workers = workers_raw.iter().filter(|(_, active)| *active).count();
        let worker_details = map_snapshot_workers(&workers_raw, ts);
        let crons = map_snapshot_crons(
            self.backend.list_crons().await.unwrap_or_default(),
            self.config.include_job_data,
            &self.config.redact_fields,
        );
        let webhooks = self.backend.list_webhooks().await.unwrap_or_default();
        let rss_mib = round_mib_2(process_rss_bytes());
        let (tcp_c, ws_c, sse_c) = self
            .counters
            .as_ref()
            .map(|c| {
                (
                    c.tcp.load(Ordering::Relaxed),
                    c.ws.load(Ordering::Relaxed),
                    c.sse.load(Ordering::Relaxed),
                )
            })
            .unwrap_or((0, 0, 0));

        let mut snap = serde_json::json!({
            "instanceId": self.config.instance_id,
            "instanceName": self.config.instance_name,
            "version": BUNQUEUE_COMPAT_VERSION,
            "hostname": hostname_str(),
            "pid": std::process::id(),
            "startedAt": self.started_at_ms,
            "timestamp": ts,
            "sequenceId": seq,
            "stats": {
                "waiting": stats.waiting,
                "prioritized": stats.prioritized,
                "delayed": stats.delayed,
                "active": stats.active,
                "dlq": stats.dlq,
                "completed": stats.completed,
                "waiting-children": stats.waiting_children,
                "stalled": mem_stats.stalled_candidates,
                "paused": paused_queues,
                "totalPushed": stats.total_pushed.to_string(),
                "totalPulled": stats.total_pulled.to_string(),
                "totalCompleted": stats.total_completed.to_string(),
                "totalFailed": stats.total_failed.to_string(),
                "uptime": stats.uptime,
                "cronJobs": stats.cron_jobs,
                "cronPending": stats.cron_pending,
            },
            "throughput": ov.as_ref().map(|o| o.throughput.clone()).unwrap_or_else(|| serde_json::json!({
                "pushPerSec": stats.push_per_sec,
                "pullPerSec": stats.pull_per_sec,
                "completePerSec": stats.complete_per_sec,
                "failPerSec": stats.fail_per_sec,
            })),
            "latency": ov.as_ref().map(|o| o.latency.clone()).unwrap_or_else(|| serde_json::json!({})),
            "memory": { "heapUsed": rss_mib, "heapTotal": rss_mib, "rss": rss_mib, "external": 0.0 },
            "collections": {
                "jobIndex": mem_stats.job_index,
                "completedJobs": mem_stats.completed_jobs,
                "jobResults": mem_stats.job_results,
                "jobLogs": mem_stats.job_logs,
                "customIdMap": mem_stats.custom_id_map,
                "jobLocks": mem_stats.job_locks,
                "processingTotal": mem_stats.processing_total,
                "queuedTotal": mem_stats.total_queued,
                "temporalIndexTotal": mem_stats.temporal_index_total,
                "delayedHeapTotal": mem_stats.delayed_heap_total,
            },
            "queues": queues,
            "workers": { "total": workers_raw.len(), "active": active_workers },
            "crons": crons,
            "storage": { "diskFull": storage_raw.disk_full, "error": storage_err },
            "connections": { "tcp": tcp_c, "ws": ws_c, "sse": sse_c },
            "recentJobs": recent_jobs,
            "dlqEntries": dlq_entries,
            "topErrors": top_errors,
            "workerDetails": worker_details,
            "queueConfigs": queue_configs,
            "webhooks": webhooks,
        });
        if let Some(m) = snap.as_object_mut() {
            if is_shutdown {
                m.insert("shutdown".into(), serde_json::json!(true));
            }
            if let Some(ev) = events {
                if !ev.is_empty() {
                    m.insert("events".into(), serde_json::Value::Array(ev));
                }
            }
        }
        snap
    }
}
