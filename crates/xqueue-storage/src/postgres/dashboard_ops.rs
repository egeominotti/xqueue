//! PostgreSQL multi-broker cluster dashboard overview and queue snapshot queries.

use super::PostgresEngine;
use xqueue_core::error::XResult;
use xqueue_core::{Job, JobState, now_ms};
use xqueue_engine::backend::{
    BrokerOverviewSnapshot, DashboardQueueSnapshot, DashboardQueuesEntry,
};
use xqueue_engine::prometheus::process_rss_bytes;

const DASHBOARD_LIST_CAP: usize = 100;

/// 6-field compact job summary matching `bunqueue-ref/src/infrastructure/server/handlers/dashboard.ts:248-265`.
fn compact_job_summary(j: &Job) -> serde_json::Value {
    serde_json::json!({
        "id": j.id.to_string_owned(),
        "priority": j.priority,
        "createdAt": j.created_at,
        "runAt": j.run_at,
        "attempts": j.attempts,
        "progress": j.progress,
    })
}

impl PostgresEngine {
    pub(crate) async fn dashboard_overview_impl(&self) -> XResult<BrokerOverviewSnapshot> {
        let now = now_ms();
        let stats = self.stats_impl().await?;
        let rss_mib = ((process_rss_bytes() as f64) / (1024.0 * 1024.0)).round() as u64;
        let workers = self.list_workers_impl().await?;
        let crons = self.list_crons_impl().await?;
        let collections = self.memory_stats_impl().await?;
        let client = self.get_conn().await?;

        // Build PostgreSQL cluster broker inventory with real activeLeases & workers counts!
        let stale_threshold_ms = self.config.lease_duration_ms * 2;
        let broker_rows = client
            .query(
                "WITH db_now AS (
                    SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms
                 ), lease_counts AS (
                    SELECT lease_broker_id AS broker_id, COUNT(*)::int AS active_leases
                    FROM bunqueue_jobs
                    WHERE namespace = $1 AND state = 'active' AND lease_broker_id IS NOT NULL
                    GROUP BY lease_broker_id
                 ), worker_counts AS (
                    SELECT broker_id, COUNT(*)::int AS workers
                    FROM bunqueue_workers
                    WHERE namespace = $1 AND last_seen >= (SELECT now_ms FROM db_now) - 30000
                    GROUP BY broker_id
                 )
                 SELECT b.broker_id, b.started_at, b.heartbeat_at, (SELECT now_ms FROM db_now),
                        COALESCE(l.active_leases, 0)::int, COALESCE(w.workers, 0)::int
                 FROM bunqueue_brokers b
                 LEFT JOIN lease_counts l ON l.broker_id = b.broker_id
                 LEFT JOIN worker_counts w ON w.broker_id = b.broker_id
                 WHERE b.namespace = $1
                 ORDER BY b.broker_id ASC",
                &[&self.config.namespace],
            )
            .await
            .unwrap_or_default();

        let nodes: Vec<serde_json::Value> = broker_rows
            .into_iter()
            .map(|r| {
                let bid: String = r.get(0);
                let started: i64 = r.get(1);
                let hb: i64 = r.get(2);
                let db_now: i64 = r.get(3);
                let active_leases: i32 = r.get(4);
                let broker_workers: i32 = r.get(5);
                let hb_age = db_now.saturating_sub(hb).max(0);
                serde_json::json!({
                    "brokerId": bid,
                    "startedAt": started,
                    "heartbeatAt": hb,
                    "uptimeMs": db_now.saturating_sub(started).max(0),
                    "heartbeatAgeMs": hb_age,
                    "status": if hb_age <= stale_threshold_ms { "online" } else { "stale" },
                    "activeLeases": active_leases,
                    "workers": broker_workers,
                    "isSelf": bid == self.config.broker_id,
                })
            })
            .collect();

        let cluster = Some(serde_json::json!({
            "mode": "postgres",
            "namespace": self.config.namespace,
            "brokerId": self.config.broker_id,
            "staleThresholdMs": stale_threshold_ms,
            "nodes": nodes,
        }));

        let workers_total = workers.len();
        let active_workers = workers.iter().filter(|(_, a)| *a).count();
        let workers_truncated = workers_total > DASHBOARD_LIST_CAP;
        let worker_views: Vec<serde_json::Value> = workers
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

        let crons_total = crons.len();
        let crons_truncated = crons_total > DASHBOARD_LIST_CAP;
        let cron_views: Vec<serde_json::Value> = crons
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

        Ok(BrokerOverviewSnapshot {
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
            collections,
            workers: serde_json::json!({
                "total": workers_total,
                "active": active_workers,
                "list": worker_views,
                "truncated": workers_truncated,
            }),
            crons: serde_json::json!({
                "total": crons_total,
                "list": cron_views,
                "truncated": crons_truncated,
            }),
            storage: self.storage_status_impl().await?,
            cluster,
            stats,
            timestamp: now,
        })
    }

    pub(crate) async fn dashboard_queues_impl(&self) -> XResult<Vec<DashboardQueuesEntry>> {
        let names = self.list_queues_impl().await?;
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let c = self.get_job_counts_impl(&name).await?;
            let paused = self.is_paused_impl(&name).await?;
            out.push(DashboardQueuesEntry {
                name,
                waiting: c.waiting,
                prioritized: c.prioritized,
                delayed: c.delayed,
                active: c.active,
                dlq: c.failed,
                paused,
            });
        }
        Ok(out)
    }

    pub(crate) async fn dashboard_queue_impl(
        &self,
        queue: &str,
        include_jobs: bool,
        jobs_limit: usize,
    ) -> XResult<DashboardQueueSnapshot> {
        let counts = self.get_job_counts_impl(queue).await?;
        let paused = self.is_paused_impl(queue).await?;
        let priority_counts = self.get_counts_per_priority_impl(queue).await?;
        let dlq_preview = self.get_dlq_impl(queue, Some(10), None).await?;
        let lim = jobs_limit.clamp(1, 50);
        let jobs = if include_jobs {
            let waiting: Vec<serde_json::Value> = self
                .get_jobs_impl(queue, Some(vec![JobState::Waiting]), 0, lim, true)
                .await?
                .iter()
                .map(compact_job_summary)
                .collect();
            let active: Vec<serde_json::Value> = self
                .get_jobs_impl(queue, Some(vec![JobState::Active]), 0, lim, true)
                .await?
                .iter()
                .map(compact_job_summary)
                .collect();
            let delayed: Vec<serde_json::Value> = self
                .get_jobs_impl(queue, Some(vec![JobState::Delayed]), 0, lim, true)
                .await?
                .iter()
                .map(compact_job_summary)
                .collect();
            let paused_jobs: Vec<serde_json::Value> = if paused {
                self.get_jobs_impl(queue, Some(vec![JobState::Paused]), 0, lim, true)
                    .await?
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
