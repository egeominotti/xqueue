//! Dashboard overview, queue summaries, and per-queue detailed inspection snapshots.

use crate::backend::{BrokerOverviewSnapshot, DashboardQueueSnapshot, DashboardQueuesEntry};
use crate::memory_engine::ShardedMemoryEngine;
use crate::prometheus::process_rss_bytes;
use std::collections::HashMap;
use xqueue_core::error::XResult;
use xqueue_core::{JobState, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn dashboard_queues_impl(&self) -> Vec<DashboardQueuesEntry> {
        let now = now_ms();
        let mut active_by_queue: HashMap<xqueue_core::CompactStr, u64> = HashMap::new();
        for p in &self.processing_shards {
            for e in p.read().active.values() {
                *active_by_queue.entry(e.queue_name.clone()).or_insert(0) += 1;
            }
        }
        let mut list = Vec::new();
        for s in &self.shards {
            let shard = s.read();
            for (name, q) in &shard.queues {
                let (w, p, d, _) = q.queue_bucket_counts(now);
                list.push(DashboardQueuesEntry {
                    name: name.clone(),
                    waiting: w,
                    prioritized: p,
                    delayed: d,
                    active: *active_by_queue.get(name.as_str()).unwrap_or(&0),
                    dlq: q.dlq.len() as u64,
                    paused: q.paused,
                });
            }
        }
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub(crate) fn dashboard_overview_impl(&self) -> BrokerOverviewSnapshot {
        const DASHBOARD_LIST_CAP: usize = 100;
        let now = now_ms();
        let stats = self.stats_impl();
        let rss_mib = ((process_rss_bytes() as f64) / (1024.0 * 1024.0)).round() as u64;
        let wlist = self.workers.list();
        let wstats = self.workers.stats();
        let workers_truncated = wlist.len() > DASHBOARD_LIST_CAP;
        let worker_views: Vec<serde_json::Value> = wlist
            .into_iter()
            .take(DASHBOARD_LIST_CAP)
            .map(|(w, active)| {
                serde_json::json!({
                    "id": w.id,
                    "name": w.name,
                    "queues": w.queues,
                    "concurrency": w.concurrency,
                    "hostname": w.hostname,
                    "pid": w.pid,
                    "status": if active { "active" } else { "stale" },
                    "registeredAt": w.registered_at,
                    "lastSeen": w.last_seen,
                    "activeJobs": w.active_jobs,
                    "processedJobs": w.processed_jobs,
                    "failedJobs": w.failed_jobs,
                    "uptime": now.saturating_sub(w.registered_at).max(0),
                })
            })
            .collect();

        let clist = self.crons.list();
        let crons_total = clist.len();
        let crons_truncated = crons_total > DASHBOARD_LIST_CAP;
        let cron_views: Vec<serde_json::Value> = clist
            .into_iter()
            .take(DASHBOARD_LIST_CAP)
            .map(|c| {
                serde_json::json!({
                    "name": c.name,
                    "queue": c.queue,
                    "schedule": c.schedule,
                    "repeatEvery": c.repeat_every,
                    "nextRun": c.next_run,
                    "executions": c.executions,
                })
            })
            .collect();

        BrokerOverviewSnapshot {
            throughput: serde_json::json!({
                "pushPerSec": stats.push_per_sec,
                "pullPerSec": stats.pull_per_sec,
                "completePerSec": stats.complete_per_sec,
                "failPerSec": stats.fail_per_sec,
            }),
            latency: serde_json::json!({
                "averages": {
                    "pushMs": self.push_latency.avg_ms(),
                    "pullMs": self.pull_latency.avg_ms(),
                    "ackMs": self.ack_latency.avg_ms(),
                },
                "percentiles": {
                    "push": {
                        "p50": self.push_latency.percentile_ms(0.50),
                        "p95": self.push_latency.percentile_ms(0.95),
                        "p99": self.push_latency.percentile_ms(0.99),
                    },
                    "pull": {
                        "p50": self.pull_latency.percentile_ms(0.50),
                        "p95": self.pull_latency.percentile_ms(0.95),
                        "p99": self.pull_latency.percentile_ms(0.99),
                    },
                    "ack": {
                        "p50": self.ack_latency.percentile_ms(0.50),
                        "p95": self.ack_latency.percentile_ms(0.95),
                        "p99": self.ack_latency.percentile_ms(0.99),
                    }
                }
            }),
            memory: serde_json::json!({
                "heapUsed": rss_mib,
                "heapTotal": rss_mib,
                "rss": rss_mib,
            }),
            collections: self.memory_stats_impl(),
            workers: serde_json::json!({
                "total": wstats.total,
                "active": wstats.active,
                "list": worker_views,
                "truncated": workers_truncated,
            }),
            crons: serde_json::json!({
                "total": crons_total,
                "list": cron_views,
                "truncated": crons_truncated,
            }),
            storage: self.persistence.storage_status(),
            cluster: None,
            stats,
            timestamp: now,
        }
    }

    pub(crate) fn dashboard_queue_impl(
        &self,
        queue: &str,
        include_jobs: bool,
        jobs_limit: usize,
    ) -> XResult<DashboardQueueSnapshot> {
        let counts = self.get_job_counts_impl(queue)?;
        let paused = self.is_paused_impl(queue)?;
        let priority_counts = self.get_counts_per_priority_impl(queue)?;
        let dlq_preview = self.get_dlq_impl(queue, Some(10), None)?;
        let lim = jobs_limit.clamp(1, 50);
        let jobs = if include_jobs {
            let waiting: Vec<serde_json::Value> = self
                .get_jobs_impl(queue, Some(vec![JobState::Waiting]), 0, lim, true)?
                .iter()
                .map(compact_job_summary)
                .collect();
            let active: Vec<serde_json::Value> = self
                .get_jobs_impl(queue, Some(vec![JobState::Active]), 0, lim, true)?
                .iter()
                .map(compact_job_summary)
                .collect();
            let delayed: Vec<serde_json::Value> = self
                .get_jobs_impl(queue, Some(vec![JobState::Delayed]), 0, lim, true)?
                .iter()
                .map(compact_job_summary)
                .collect();
            let paused_jobs: Vec<serde_json::Value> = if paused {
                self.get_jobs_impl(queue, Some(vec![JobState::Paused]), 0, lim, true)?
                    .iter()
                    .map(compact_job_summary)
                    .collect()
            } else {
                Vec::new()
            };
            Some(serde_json::json!({
                "waiting": waiting,
                "active": active,
                "delayed": delayed,
                "paused": paused_jobs,
            }))
        } else {
            None
        };
        Ok(DashboardQueueSnapshot {
            name: queue.to_string(),
            counts,
            paused,
            priority_counts,
            dlq_preview,
            jobs,
            timestamp: now_ms(),
        })
    }
}

/// 6-field compact job summary matching `src/infrastructure/server/handlers/dashboard.ts:248-265`.
fn compact_job_summary(j: &xqueue_core::Job) -> serde_json::Value {
    serde_json::json!({
        "id": j.id.to_string_owned(),
        "priority": j.priority,
        "createdAt": j.created_at,
        "runAt": j.run_at,
        "attempts": j.attempts,
        "progress": j.progress,
    })
}
