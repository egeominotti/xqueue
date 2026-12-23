//! Monitoring, telemetry, Prometheus exposition, custom events, and memory compaction operations.

use crate::backend::{
    BrokerStatsSnapshot, GlobalMetricsSnapshot, MemoryStatsSnapshot, PrometheusBackupMetrics,
};
use crate::memory_engine::ShardedMemoryEngine;
use crate::prometheus::{format_prometheus_metrics, process_rss_bytes};
use xqueue_core::error::XResult;
use xqueue_core::{EventType, JobEvent, QueueMetricsResponse, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn stats_impl(&self) -> BrokerStatsSnapshot {
        let now = now_ms();
        let mut waiting = 0u64;
        let mut prioritized = 0u64;
        let mut delayed = 0u64;
        let mut waiting_children = 0u64;
        let mut dlq = 0u64;
        let mut completed = 0u64;
        for shard_lock in &self.shards {
            let shard = shard_lock.read();
            for q in shard.queues.values() {
                let (w, p, d, wc) = q.queue_bucket_counts(now);
                waiting += w;
                prioritized += p;
                delayed += d;
                waiting_children += wc;
                dlq += q.dlq.len() as u64;
                completed += q.completed_count;
            }
        }
        let mut active = 0u64;
        for proc_lock in &self.processing_shards {
            active += proc_lock.read().active.len() as u64;
        }
        let (tp, tu, tc, tf) = self.throughput.totals();
        let rates = self.throughput.sample_rates(now);
        BrokerStatsSnapshot {
            waiting,
            prioritized,
            active,
            delayed,
            dlq,
            completed,
            failed: dlq,
            waiting_children,
            uptime: now.saturating_sub(self.started_at_ms),
            cron_jobs: self.crons.len(),
            cron_pending: self.crons.pending_count(),
            push_per_sec: rates.push_per_sec,
            pull_per_sec: rates.pull_per_sec,
            complete_per_sec: rates.complete_per_sec,
            fail_per_sec: rates.fail_per_sec,
            total_pushed: tp,
            total_pulled: tu,
            total_completed: tc,
            total_failed: tf,
        }
    }

    pub(crate) fn global_metrics_impl(&self) -> GlobalMetricsSnapshot {
        let (tp, tu, tc, tf) = self.throughput.totals();
        let rss_mb = (process_rss_bytes() as f64) / (1024.0 * 1024.0);
        let sqlite_mb = self
            .persistence
            .database_size_bytes()
            .map(|b| (b as f64) / (1024.0 * 1024.0))
            .unwrap_or(0.0);
        GlobalMetricsSnapshot {
            total_pushed: tp,
            total_pulled: tu,
            total_completed: tc,
            total_failed: tf,
            avg_latency_ms: self.push_latency.avg_ms(),
            avg_processing_ms: self.ack_latency.avg_ms(),
            memory_usage_mb: rss_mb,
            sqlite_size_mb: sqlite_mb,
            active_connections: 0,
        }
    }

    pub(crate) fn queue_metrics_impl(
        &self,
        queue: &str,
        metric_type: &str,
        start: usize,
        end: i64,
    ) -> XResult<QueueMetricsResponse> {
        xqueue_core::validation::validate_queue_name(queue)?;
        Ok(self.events.get_queue_metrics(queue, metric_type, start, end))
    }

    pub(crate) fn trim_events_impl(&self, queue: &str, max_length: usize) -> XResult<usize> {
        xqueue_core::validation::validate_queue_name(queue)?;
        Ok(self.events.trim_events(queue, max_length))
    }

    pub(crate) fn publish_custom_event_impl(
        &self,
        queue: &str,
        event_name: String,
        mut payload: serde_json::Value,
    ) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        if event_name.is_empty() || event_name.len() > 128 {
            return Err(xqueue_core::XQueueError::validation(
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

    pub(crate) fn prometheus_metrics_impl(
        &self,
        tcp_conns: usize,
        ws_conns: usize,
        sse_conns: usize,
        backup: &PrometheusBackupMetrics,
    ) -> String {
        let stats = self.stats_impl();
        let queues = self.dashboard_queues_impl();
        let wstats = self.workers.stats();
        let (wh_total, wh_enabled) = self.webhooks.counts();
        let storage = self.persistence.storage_status();
        let db_size = self.persistence.database_size_bytes();
        format_prometheus_metrics(
            &stats,
            &queues,
            self.config.metrics_max_queues,
            &wstats,
            self.crons.len(),
            wh_total,
            wh_enabled,
            &storage,
            db_size,
            (self.started_at_ms as f64) / 1000.0,
            tcp_conns,
            ws_conns,
            sse_conns,
            &self.push_latency,
            &self.pull_latency,
            &self.ack_latency,
            backup,
        )
    }

    pub(crate) fn memory_stats_impl(&self) -> MemoryStatsSnapshot {
        let mut total_queued = 0usize;
        let mut waiting_deps_total = 0usize;
        let mut temporal_index_total = 0usize;
        let mut delayed_heap_total = 0usize;
        for s in &self.shards {
            for q in s.read().queues.values() {
                total_queued += q.slab.len();
                waiting_deps_total += q.waiting_deps.len();
                temporal_index_total += q.temporal.len();
                delayed_heap_total += q.delayed_heap.len() + q.groups.delayed_count();
            }
        }
        let mut processing_total = 0usize;
        let mut job_locks = 0usize;
        let mut stalled_candidates = 0usize;
        for p in &self.processing_shards {
            let ps = p.read();
            processing_total += ps.active.len();
            job_locks += ps.active.values().filter(|e| e.lock.is_some()).count();
            stalled_candidates += ps.stalled_candidates.len();
        }
        let (client_jobs, client_jobs_total) = {
            let cj = self.client_jobs.read();
            (cj.len(), cj.values().map(|s| s.len()).sum())
        };
        MemoryStatsSnapshot {
            job_index: self.job_index.len(),
            completed_jobs: self.completed_jobs.read().len(),
            job_results: self.job_results.read().len(),
            job_logs: self.job_logs.read().len(),
            custom_id_map: self.custom_id_map.read().len(),
            job_locks,
            removed_results: self.removed_results.lock().len(),
            dep_completions: self.dep_completions.read().len(),
            job_streams: self.streams.len(),
            client_jobs,
            client_jobs_total,
            pending_dep_checks: 0,
            stalled_candidates,
            processing_total,
            total_queued,
            waiting_deps_total,
            temporal_index_total,
            delayed_heap_total,
        }
    }

    pub(crate) fn compact_memory_impl(&self) {
        for s in &self.shards {
            let mut shard = s.write();
            for q in shard.queues.values_mut() {
                q.slab.compact_if_empty();
            }
        }
        self.job_index.shrink_if_oversized();
        self.removed_results.lock().evict_expired(now_ms());
    }
}
