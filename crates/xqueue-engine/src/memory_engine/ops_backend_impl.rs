//! `OpsBackend` port adapter for `ShardedMemoryEngine` (28 group ops, cron, logs/streams,
//! workers/webhooks, monitoring, telemetry, and dashboard).

use crate::backend::{
    BrokerOverviewSnapshot, BrokerStatsSnapshot, DashboardQueueSnapshot, DashboardQueuesEntry,
    GlobalMetricsSnapshot, MemoryStatsSnapshot, OpsBackend, PrometheusBackupMetrics,
};
use crate::memory_engine::ShardedMemoryEngine;
use async_trait::async_trait;
use std::collections::HashMap;
use xqueue_core::error::XResult;
use xqueue_core::{
    CompactJobId, CronJob, GroupMetaOptions, GroupRateLimit, GroupStatus, GroupStatusCountEntry,
    GroupStatusEntry, GroupsCountByStatus, Job, JobLogEntry, JobStreamChunk, JobStreamSnapshot,
    QueueMetricsResponse, StorageHealthStatus, Webhook, WorkerInfo,
};

#[async_trait]
impl OpsBackend for ShardedMemoryEngine {
    // --- 28 Job Group Commands ---
    async fn get_group_jobs_count(&self, queue: &str, group_id: &str) -> XResult<usize> {
        self.get_group_jobs_count_impl(queue, group_id)
    }
    async fn get_groups_jobs_count(&self, queue: &str, max_count: Option<usize>) -> XResult<usize> {
        self.get_groups_jobs_count_impl(queue, max_count)
    }
    async fn get_group_active_count(&self, queue: &str, group_id: &str) -> XResult<usize> {
        self.get_group_active_count_impl(queue, group_id)
    }
    async fn set_group_rate_limit(&self, queue: &str, group_id: &str, max: u64, duration: i64) -> XResult<()> {
        self.set_group_rate_limit_impl(queue, group_id, max, duration)
    }
    async fn get_group_rate_limit(&self, queue: &str, group_id: &str) -> XResult<Option<GroupRateLimit>> {
        self.get_group_rate_limit_impl(queue, group_id)
    }
    async fn remove_group_rate_limit(&self, queue: &str, group_id: &str) -> XResult<bool> {
        self.remove_group_rate_limit_impl(queue, group_id)
    }
    async fn get_group_rate_limit_ttl(&self, queue: &str, group_id: &str, max_jobs: Option<u64>) -> XResult<i64> {
        self.get_group_rate_limit_ttl_impl(queue, group_id, max_jobs)
    }
    async fn set_group_concurrency(
        &self,
        queue: &str,
        group_id: &str,
        concurrency: usize,
        ttl_seconds: Option<f64>,
    ) -> XResult<()> {
        self.set_group_concurrency_impl(queue, group_id, concurrency, ttl_seconds)
    }
    async fn get_group_concurrency(&self, queue: &str, group_id: &str) -> XResult<Option<usize>> {
        self.get_group_concurrency_impl(queue, group_id)
    }
    async fn remove_group_concurrency(&self, queue: &str, group_id: &str) -> XResult<bool> {
        self.remove_group_concurrency_impl(queue, group_id)
    }
    async fn pause_group(&self, queue: &str, group_id: &str) -> XResult<bool> {
        self.pause_group_impl(queue, group_id)
    }
    async fn resume_group(&self, queue: &str, group_id: &str) -> XResult<bool> {
        self.resume_group_impl(queue, group_id)
    }
    async fn is_group_paused(&self, queue: &str, group_id: &str) -> XResult<bool> {
        self.is_group_paused_impl(queue, group_id)
    }
    async fn rate_limit_group(&self, queue: &str, group_id: &str, duration_ms: i64) -> XResult<()> {
        self.rate_limit_group_impl(queue, group_id, duration_ms)
    }
    async fn get_groups(&self, queue: &str, start: i64, end: i64) -> XResult<Vec<GroupStatusEntry>> {
        self.get_groups_impl(queue, start, end)
    }
    async fn get_groups_by_status(
        &self,
        queue: &str,
        status: GroupStatus,
        start: i64,
        end: i64,
    ) -> XResult<Vec<GroupStatusCountEntry>> {
        self.get_groups_by_status_impl(queue, status, start, end)
    }
    async fn get_groups_count(&self, queue: &str) -> XResult<usize> {
        self.get_groups_count_impl(queue)
    }
    async fn get_groups_count_by_status(&self, queue: &str) -> XResult<GroupsCountByStatus> {
        self.get_groups_count_by_status_impl(queue)
    }
    async fn get_group_status(&self, queue: &str, group_id: &str) -> XResult<Option<GroupStatus>> {
        self.get_group_status_impl(queue, group_id)
    }
    async fn get_group_jobs(&self, queue: &str, group_id: &str, start: i64, end: i64) -> XResult<Vec<Job>> {
        self.get_group_jobs_impl(queue, group_id, start, end)
    }
    async fn get_counts_per_priority_for_group(
        &self,
        queue: &str,
        group_id: &str,
        priorities: Option<Vec<i64>>,
    ) -> XResult<HashMap<String, u64>> {
        self.get_counts_per_priority_for_group_impl(queue, group_id, priorities)
    }
    async fn delete_group(&self, queue: &str, group_id: &str) -> XResult<()> {
        self.delete_group_impl(queue, group_id)
    }
    async fn delete_groups(&self, queue: &str) -> XResult<()> { self.delete_groups_impl(queue) }
    async fn get_group_meta(&self, queue: &str, group_id: &str) -> XResult<Option<GroupMetaOptions>> {
        self.get_group_meta_impl(queue, group_id)
    }
    async fn remove_group_meta(&self, queue: &str, group_id: &str) -> XResult<bool> {
        self.remove_group_meta_impl(queue, group_id)
    }
    async fn remove_orphaned_jobs(&self, queue: &str, count: Option<usize>, limit: Option<usize>) -> XResult<usize> {
        self.remove_orphaned_jobs_impl(queue, count, limit)
    }
    async fn repair_maxed_group(&self, queue: &str, group_id: &str, concurrency: Option<usize>) -> XResult<()> {
        self.repair_maxed_group_impl(queue, group_id, concurrency)
    }
    async fn repair_stalled_key(&self, queue: &str) -> XResult<()> {
        self.repair_stalled_key_impl(queue)
    }

    // --- Cron ---
    async fn add_cron(&self, cron: CronJob, immediately: bool) -> XResult<CronJob> {
        self.add_cron_impl(cron, immediately).await
    }
    async fn get_cron(&self, name: &str) -> XResult<Option<CronJob>> { Ok(self.get_cron_impl(name)) }
    async fn delete_cron(&self, name: &str) -> XResult<bool> { Ok(self.delete_cron_impl(name)) }
    async fn list_crons(&self) -> XResult<Vec<CronJob>> { Ok(self.list_crons_impl()) }

    // --- Logs & Streams ---
    async fn add_log(&self, id: &CompactJobId, message: String, level: String, keep_logs: Option<usize>) -> XResult<bool> {
        self.add_log_impl(id, message, level, keep_logs)
    }
    async fn get_logs(&self, id: &CompactJobId, start: Option<usize>, end: Option<i64>, asc: bool) -> XResult<(Vec<JobLogEntry>, usize)> {
        self.get_logs_impl(id, start, end, asc)
    }
    async fn clear_logs(&self, id: &CompactJobId, keep_logs: Option<usize>) -> XResult<()> {
        self.clear_logs_impl(id, keep_logs)
    }
    async fn stream_chunk(&self, id: &CompactJobId, data: serde_json::Value, event: String, token: Option<&str>) -> XResult<JobStreamChunk> {
        self.stream_chunk_impl(id, data, event, token)
    }
    async fn get_job_stream(&self, id: &CompactJobId, after_seq: u64, limit: usize) -> XResult<JobStreamSnapshot> {
        self.get_job_stream_impl(id, after_seq, limit)
    }
    async fn subscribe_job_stream(
        &self,
        id: &CompactJobId,
        after_seq: u64,
    ) -> XResult<(
        JobStreamSnapshot,
        Option<tokio::sync::broadcast::Receiver<crate::streams::JobStreamMessage>>,
    )> {
        Ok(self.subscribe_job_stream_impl(id, after_seq))
    }

    // --- Workers & Webhooks ---
    async fn register_worker(
        &self,
        worker_id: Option<String>,
        name: String,
        queues: Vec<String>,
        concurrency: usize,
        hostname: Option<String>,
        pid: Option<u32>,
        started_at: Option<i64>,
        client_id: Option<String>,
    ) -> XResult<WorkerInfo> {
        self.register_worker_impl(worker_id, name, queues, concurrency, hostname, pid, started_at, client_id)
    }
    async fn unregister_worker(&self, worker_id: &str) -> XResult<bool> {
        Ok(self.unregister_worker_impl(worker_id))
    }
    async fn worker_heartbeat(&self, worker_id: &str, active_jobs: Option<u64>, processed: Option<u64>, failed: Option<u64>) -> XResult<bool> {
        Ok(self.worker_heartbeat_impl(worker_id, active_jobs, processed, failed))
    }
    async fn list_workers(&self) -> XResult<Vec<(WorkerInfo, bool)>> { Ok(self.list_workers_impl()) }
    async fn add_webhook(&self, url: String, events: Vec<String>, queue: Option<String>, secret: Option<String>) -> XResult<Webhook> {
        self.add_webhook_impl(url, events, queue, secret)
    }
    async fn remove_webhook(&self, id: &str) -> XResult<bool> { Ok(self.remove_webhook_impl(id)) }
    async fn list_webhooks(&self) -> XResult<Vec<Webhook>> { Ok(self.list_webhooks_impl()) }
    async fn set_webhook_enabled(&self, id: &str, enabled: bool) -> XResult<bool> {
        Ok(self.set_webhook_enabled_impl(id, enabled))
    }

    // --- Monitoring, Telemetry & Dashboard ---
    async fn stats(&self) -> XResult<BrokerStatsSnapshot> { Ok(self.stats_impl()) }
    async fn global_metrics(&self) -> XResult<GlobalMetricsSnapshot> { Ok(self.global_metrics_impl()) }
    async fn queue_metrics(&self, queue: &str, metric_type: &str, start: usize, end: i64) -> XResult<QueueMetricsResponse> {
        self.queue_metrics_impl(queue, metric_type, start, end)
    }
    async fn trim_events(&self, queue: &str, max_length: usize) -> XResult<usize> {
        self.trim_events_impl(queue, max_length)
    }
    async fn publish_custom_event(&self, queue: &str, event_name: String, payload: serde_json::Value) -> XResult<()> {
        self.publish_custom_event_impl(queue, event_name, payload)
    }
    async fn prometheus_metrics(&self, tcp_conns: usize, ws_conns: usize, sse_conns: usize, backup: &PrometheusBackupMetrics) -> XResult<String> {
        Ok(self.prometheus_metrics_impl(tcp_conns, ws_conns, sse_conns, backup))
    }
    async fn storage_status(&self) -> XResult<StorageHealthStatus> { Ok(self.persistence.storage_status()) }
    async fn memory_stats(&self) -> XResult<MemoryStatsSnapshot> { Ok(self.memory_stats_impl()) }
    async fn compact_memory(&self) -> XResult<()> { self.compact_memory_impl(); Ok(()) }
    async fn dashboard_overview(&self) -> XResult<BrokerOverviewSnapshot> { Ok(self.dashboard_overview_impl()) }
    async fn dashboard_queues(&self) -> XResult<Vec<DashboardQueuesEntry>> { Ok(self.dashboard_queues_impl()) }
    async fn dashboard_queue(&self, queue: &str, include_jobs: bool, jobs_limit: usize) -> XResult<DashboardQueueSnapshot> {
        self.dashboard_queue_impl(queue, include_jobs, jobs_limit)
    }
}
