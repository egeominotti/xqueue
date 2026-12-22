//! PostgreSQL broker statistics, metrics, custom events, memory stats, and Prometheus rendering.

use super::PostgresEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    EventType, JobEvent, QueueMetricsMeta, QueueMetricsResponse, StorageHealthStatus, now_ms,
};
use xqueue_engine::backend::{
    BrokerStatsSnapshot, GlobalMetricsSnapshot, MemoryStatsSnapshot, PrometheusBackupMetrics,
};
use xqueue_engine::prometheus::{format_prometheus_metrics, process_rss_bytes};

impl PostgresEngine {
    pub(crate) async fn stats_impl(&self) -> XResult<BrokerStatsSnapshot> {
        let now = now_ms();
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT state, COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 GROUP BY state",
                &[&self.config.namespace],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let cron_row = client
            .query_one(
                "SELECT COUNT(*)::bigint,
                        COUNT(*) FILTER (WHERE next_run > 0 AND (max_limit IS NULL OR executions < max_limit))::bigint
                 FROM bunqueue_crons WHERE namespace = $1",
                &[&self.config.namespace],
            )
            .await
            .ok();
        let (cron_jobs, cron_pending) = cron_row
            .map(|r| (r.get::<_, i64>(0).max(0) as usize, r.get::<_, i64>(1).max(0) as usize))
            .unwrap_or((0, 0));

        let (tp, tu, tc, tf) = self.throughput.totals();
        let rates = self.throughput.sample_rates(now);
        let mut snap = BrokerStatsSnapshot {
            // Uptime in milliseconds matching `bunqueue` (`monitoring_ops.rs:47`)
            uptime: now.saturating_sub(self.started_at_ms),
            cron_jobs,
            cron_pending,
            push_per_sec: rates.push_per_sec,
            pull_per_sec: rates.pull_per_sec,
            complete_per_sec: rates.complete_per_sec,
            fail_per_sec: rates.fail_per_sec,
            total_pushed: tp,
            total_pulled: tu,
            total_completed: tc,
            total_failed: tf,
            ..Default::default()
        };
        for r in rows {
            let st: String = r.get(0);
            let c = r.get::<_, i64>(1).max(0) as u64;
            match st.as_str() {
                "waiting" => snap.waiting = c,
                "prioritized" => snap.prioritized = c,
                "delayed" => snap.delayed = c,
                "active" => snap.active = c,
                "completed" => snap.completed = c,
                "waiting-children" => snap.waiting_children = c,
                "failed" => {
                    snap.dlq = c;
                    snap.failed = c;
                }
                _ => {}
            }
        }
        Ok(snap)
    }

    pub(crate) async fn global_metrics_impl(&self) -> XResult<GlobalMetricsSnapshot> {
        let (tp, tu, tc, tf) = self.throughput.totals();
        Ok(GlobalMetricsSnapshot {
            total_pushed: tp,
            total_pulled: tu,
            total_completed: tc,
            total_failed: tf,
            avg_latency_ms: self.push_latency.avg_ms(),
            avg_processing_ms: self.ack_latency.avg_ms(),
            memory_usage_mb: (process_rss_bytes() as f64) / (1024.0 * 1024.0),
            sqlite_size_mb: 0.0,
            active_connections: 0,
        })
    }

    pub(crate) async fn queue_metrics_impl(
        &self,
        queue: &str,
        metric_type: &str,
        _start: usize,
        _end: i64,
    ) -> XResult<QueueMetricsResponse> {
        let client = self.get_conn().await?;
        let meta_row = client
            .query_opt(
                "SELECT total_count, prev_ts, prev_count FROM bunqueue_metric_totals
                 WHERE namespace = $1 AND queue = $2 AND metric_type = $3",
                &[&self.config.namespace, &queue, &metric_type],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let meta = match meta_row {
            Some(r) => QueueMetricsMeta {
                count: r.get::<_, i64>(0).max(0) as u64,
                prev_ts: r.get(1),
                prev_count: r.get::<_, i64>(2).max(0) as u64,
            },
            None => QueueMetricsMeta::default(),
        };
        Ok(QueueMetricsResponse {
            meta,
            data: Vec::new(),
            count: 0,
        })
    }

    pub(crate) async fn trim_events_impl(&self, queue: &str, max_length: usize) -> XResult<usize> {
        Ok(self.events.trim_events(queue, max_length))
    }

    pub(crate) async fn publish_custom_event_impl(
        &self,
        queue: &str,
        event_name: String,
        mut payload: serde_json::Value,
    ) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        if event_name.is_empty() || event_name.len() > 128 {
            return Err(XQueueError::validation(
                "eventName must be 1..=128 characters",
            ));
        }
        let job_id = payload
            .get("jobId")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let merged = match payload {
            serde_json::Value::Object(ref mut map) => {
                map.insert("eventName".to_string(), serde_json::json!(&event_name));
                payload
            }
            serde_json::Value::Null => serde_json::json!({ "eventName": &event_name }),
            other => serde_json::json!({ "eventName": &event_name, "data": other }),
        };
        self.events.emit(JobEvent {
            event_type: EventType::Custom.as_str().to_string(),
            queue: queue.to_string(),
            job_id,
            timestamp: now_ms(),
            data: Some(merged),
            custom_event_name: Some(event_name),
            ..Default::default()
        });
        Ok(())
    }

    pub(crate) async fn prometheus_metrics_impl(
        &self,
        tcp_conns: usize,
        ws_conns: usize,
        sse_conns: usize,
        backup: &PrometheusBackupMetrics,
    ) -> XResult<String> {
        let stats = self.stats_impl().await?;
        let queues = self.dashboard_queues_impl().await?;
        let wstats = self.workers.stats();
        let (wh_t, wh_e) = self.webhooks.counts();
        let storage = self.storage_status_impl().await?;
        let crons = stats.cron_jobs;
        Ok(format_prometheus_metrics(
            &stats,
            &queues,
            self.config.metrics_max_queues,
            &wstats,
            crons,
            wh_t,
            wh_e,
            &storage,
            None,
            (self.started_at_ms as f64) / 1000.0,
            tcp_conns,
            ws_conns,
            sse_conns,
            &self.push_latency,
            &self.pull_latency,
            &self.ack_latency,
            backup,
        ))
    }

    pub(crate) async fn storage_status_impl(&self) -> XResult<StorageHealthStatus> {
        Ok(self.health.lock().clone())
    }

    pub(crate) async fn memory_stats_impl(&self) -> XResult<MemoryStatsSnapshot> {
        let client = self.get_conn().await?;
        let ns = &self.config.namespace;
        let row = client
            .query_one(
                "SELECT
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1)::bigint,
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND state = 'completed')::bigint,
                    (SELECT COUNT(*) FROM bunqueue_completions WHERE namespace = $1 AND result IS NOT NULL)::bigint,
                    (SELECT COUNT(DISTINCT job_id) FROM bunqueue_job_logs WHERE namespace = $1)::bigint,
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND custom_id IS NOT NULL)::bigint,
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND state = 'active' AND lease_token IS NOT NULL)::bigint,
                    (SELECT COUNT(*) FROM bunqueue_completions WHERE namespace = $1)::bigint,
                    (SELECT COUNT(DISTINCT job_id) FROM bunqueue_job_streams WHERE namespace = $1)::bigint,
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND state = 'active')::bigint,
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND state IN ('waiting','prioritized','delayed'))::bigint,
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND state = 'waiting-children')::bigint,
                    (SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND state = 'delayed')::bigint",
                &[ns],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let u = |idx: usize| row.get::<_, i64>(idx).max(0) as usize;
        Ok(MemoryStatsSnapshot {
            job_index: u(0),
            completed_jobs: u(1),
            job_results: u(2),
            job_logs: u(3),
            custom_id_map: u(4),
            job_locks: u(5),
            removed_results: 0,
            dep_completions: u(6),
            job_streams: u(7).max(self.pg_stream_hub.read().len()),
            client_jobs: 0,
            client_jobs_total: 0,
            pending_dep_checks: 0,
            stalled_candidates: 0,
            processing_total: u(8),
            total_queued: u(9),
            waiting_deps_total: u(10),
            temporal_index_total: u(9),
            delayed_heap_total: u(11),
        })
    }

    pub(crate) async fn compact_memory_impl(&self) -> XResult<()> {
        self.pg_stream_hub
            .write()
            .retain(|_, (_, tx)| tx.receiver_count() > 0);
        Ok(())
    }
}
