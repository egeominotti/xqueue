//! `OpsBackend` ISP port implementation for `PostgresEngine`.

use super::PostgresEngine;
use async_trait::async_trait;
use std::collections::HashMap;
use xqueue_core::error::XResult;
use xqueue_core::{
    CompactJobId, CronJob, GroupMetaOptions, GroupRateLimit, GroupStatus, GroupStatusCountEntry,
    GroupStatusEntry, GroupsCountByStatus, Job, JobLogEntry, JobStreamChunk, JobStreamSnapshot,
    QueueMetricsResponse, StorageHealthStatus, Webhook, WorkerInfo,
};
use xqueue_engine::backend::{
    BrokerOverviewSnapshot, BrokerStatsSnapshot, DashboardQueueSnapshot, DashboardQueuesEntry,
    GlobalMetricsSnapshot, MemoryStatsSnapshot, OpsBackend, PrometheusBackupMetrics,
};

#[async_trait]
impl OpsBackend for PostgresEngine {
    // --- 28 Job Group Commands ---
    async fn get_group_jobs_count(&self, queue: &str, group_id: &str) -> XResult<usize> { self.get_group_jobs_count_impl(queue, group_id).await }
    async fn get_groups_jobs_count(&self, queue: &str, max_count: Option<usize>) -> XResult<usize> { self.get_groups_jobs_count_impl(queue, max_count).await }
    async fn get_group_active_count(&self, queue: &str, group_id: &str) -> XResult<usize> { self.get_group_active_count_impl(queue, group_id).await }
    async fn set_group_rate_limit(&self, queue: &str, group_id: &str, max: u64, duration: i64) -> XResult<()> { self.set_group_rate_limit_impl(queue, group_id, max, duration).await }
    async fn get_group_rate_limit(&self, queue: &str, group_id: &str) -> XResult<Option<GroupRateLimit>> { self.get_group_rate_limit_impl(queue, group_id).await }
    async fn remove_group_rate_limit(&self, queue: &str, group_id: &str) -> XResult<bool> { self.remove_group_rate_limit_impl(queue, group_id).await }
    async fn get_group_rate_limit_ttl(&self, queue: &str, group_id: &str, max_jobs: Option<u64>) -> XResult<i64> { self.get_group_rate_limit_ttl_impl(queue, group_id, max_jobs).await }
    async fn set_group_concurrency(&self, queue: &str, group_id: &str, concurrency: usize, ttl_seconds: Option<f64>) -> XResult<()> {
        self.set_group_concurrency_impl(queue, group_id, concurrency, ttl_seconds).await
    }
    async fn get_group_concurrency(&self, queue: &str, group_id: &str) -> XResult<Option<usize>> { self.get_group_concurrency_impl(queue, group_id).await }
    async fn remove_group_concurrency(&self, queue: &str, group_id: &str) -> XResult<bool> { self.remove_group_concurrency_impl(queue, group_id).await }
    async fn pause_group(&self, queue: &str, group_id: &str) -> XResult<bool> { self.pause_group_impl(queue, group_id).await }
    async fn resume_group(&self, queue: &str, group_id: &str) -> XResult<bool> { self.resume_group_impl(queue, group_id).await }
    async fn is_group_paused(&self, queue: &str, group_id: &str) -> XResult<bool> { self.is_group_paused_impl(queue, group_id).await }
    async fn rate_limit_group(&self, queue: &str, group_id: &str, duration_ms: i64) -> XResult<()> { self.rate_limit_group_impl(queue, group_id, duration_ms).await }
    async fn get_groups(&self, queue: &str, start: i64, end: i64) -> XResult<Vec<GroupStatusEntry>> { self.get_groups_impl(queue, start, end).await }
    async fn get_groups_by_status(&self, queue: &str, status: GroupStatus, start: i64, end: i64) -> XResult<Vec<GroupStatusCountEntry>> {
        self.get_groups_by_status_impl(queue, status, start, end).await
    }
    async fn get_groups_count(&self, queue: &str) -> XResult<usize> { self.get_groups_count_impl(queue).await }
    async fn get_groups_count_by_status(&self, queue: &str) -> XResult<GroupsCountByStatus> { self.get_groups_count_by_status_impl(queue).await }
    async fn get_group_status(&self, queue: &str, group_id: &str) -> XResult<Option<GroupStatus>> { self.get_group_status_impl(queue, group_id).await }
    async fn get_group_jobs(&self, queue: &str, group_id: &str, start: i64, end: i64) -> XResult<Vec<Job>> { self.get_group_jobs_impl(queue, group_id, start, end).await }
    async fn get_counts_per_priority_for_group(&self, queue: &str, group_id: &str, priorities: Option<Vec<i64>>) -> XResult<HashMap<String, u64>> {
        self.get_counts_per_priority_for_group_impl(queue, group_id, priorities).await
    }
    async fn delete_group(&self, queue: &str, group_id: &str) -> XResult<()> { self.delete_group_impl(queue, group_id).await }
    async fn delete_groups(&self, queue: &str) -> XResult<()> { self.delete_groups_impl(queue).await }
    async fn get_group_meta(&self, queue: &str, group_id: &str) -> XResult<Option<GroupMetaOptions>> { self.get_group_meta_impl(queue, group_id).await }
    async fn remove_group_meta(&self, queue: &str, group_id: &str) -> XResult<bool> { self.remove_group_meta_impl(queue, group_id).await }
    async fn remove_orphaned_jobs(&self, queue: &str, count: Option<usize>, limit: Option<usize>) -> XResult<usize> { self.remove_orphaned_jobs_impl(queue, count, limit).await }
    async fn repair_maxed_group(&self, queue: &str, group_id: &str, concurrency: Option<usize>) -> XResult<()> { self.repair_maxed_group_impl(queue, group_id, concurrency).await }
    async fn repair_stalled_key(&self, queue: &str) -> XResult<()> { self.repair_stalled_key_impl(queue).await }

    // --- Cron ---
    async fn add_cron(&self, cron: CronJob, immediately: bool) -> XResult<CronJob> { self.add_cron_impl(cron, immediately).await }
    async fn get_cron(&self, name: &str) -> XResult<Option<CronJob>> { self.get_cron_impl(name).await }
    async fn delete_cron(&self, name: &str) -> XResult<bool> { self.delete_cron_impl(name).await }
    async fn list_crons(&self) -> XResult<Vec<CronJob>> { self.list_crons_impl().await }

    // --- Logs & Streams ---
    async fn add_log(&self, id: &CompactJobId, message: String, level: String, keep_logs: Option<usize>) -> XResult<bool> { self.add_log_impl(id, message, level, keep_logs).await }
    async fn get_logs(&self, id: &CompactJobId, start: Option<usize>, end: Option<i64>, asc: bool) -> XResult<(Vec<JobLogEntry>, usize)> { self.get_logs_impl(id, start, end, asc).await }
    async fn clear_logs(&self, id: &CompactJobId, keep_logs: Option<usize>) -> XResult<()> { self.clear_logs_impl(id, keep_logs).await }
    async fn stream_chunk(&self, id: &CompactJobId, data: serde_json::Value, event: String, token: Option<&str>) -> XResult<JobStreamChunk> { self.stream_chunk_impl(id, data, event, token).await }
    async fn get_job_stream(&self, id: &CompactJobId, after_seq: u64, limit: usize) -> XResult<JobStreamSnapshot> { self.get_job_stream_impl(id, after_seq, limit).await }
    async fn subscribe_job_stream(
        &self,
        id: &CompactJobId,
        after_seq: u64,
    ) -> XResult<(
        JobStreamSnapshot,
        Option<tokio::sync::broadcast::Receiver<xqueue_engine::streams::JobStreamMessage>>,
    )> {
        self.subscribe_job_stream_impl(id, after_seq).await
    }

    // --- Workers & Webhooks ---
    #[allow(clippy::too_many_arguments)]
    async fn register_worker(&self, worker_id: Option<String>, name: String, queues: Vec<String>, concurrency: usize, hostname: Option<String>, pid: Option<u32>, started_at: Option<i64>, client_id: Option<String>) -> XResult<WorkerInfo> {
        self.register_worker_impl(worker_id, name, queues, concurrency, hostname, pid, started_at, client_id).await
    }
    async fn unregister_worker(&self, worker_id: &str) -> XResult<bool> { self.unregister_worker_impl(worker_id).await }
    async fn worker_heartbeat(&self, worker_id: &str, active_jobs: Option<u64>, processed: Option<u64>, failed: Option<u64>) -> XResult<bool> {
        self.worker_heartbeat_impl(worker_id, active_jobs, processed, failed).await
    }
    async fn list_workers(&self) -> XResult<Vec<(WorkerInfo, bool)>> { self.list_workers_impl().await }
    async fn add_webhook(&self, url: String, events: Vec<String>, queue: Option<String>, secret: Option<String>) -> XResult<Webhook> {
        self.add_webhook_impl(url, events, queue, secret).await
    }
    async fn remove_webhook(&self, id: &str) -> XResult<bool> { self.remove_webhook_impl(id).await }
    async fn list_webhooks(&self) -> XResult<Vec<Webhook>> { self.list_webhooks_impl().await }
    async fn set_webhook_enabled(&self, id: &str, enabled: bool) -> XResult<bool> { self.set_webhook_enabled_impl(id, enabled).await }

    // --- Monitoring, Telemetry & Dashboard ---
    async fn stats(&self) -> XResult<BrokerStatsSnapshot> { self.stats_impl().await }
    async fn global_metrics(&self) -> XResult<GlobalMetricsSnapshot> { self.global_metrics_impl().await }
    async fn queue_metrics(&self, queue: &str, metric_type: &str, start: usize, end: i64) -> XResult<QueueMetricsResponse> { self.queue_metrics_impl(queue, metric_type, start, end).await }
    async fn trim_events(&self, queue: &str, max_length: usize) -> XResult<usize> { self.trim_events_impl(queue, max_length).await }
    async fn publish_custom_event(&self, queue: &str, event_name: String, payload: serde_json::Value) -> XResult<()> { self.publish_custom_event_impl(queue, event_name, payload).await }
    async fn prometheus_metrics(&self, tcp_conns: usize, ws_conns: usize, sse_conns: usize, backup: &PrometheusBackupMetrics) -> XResult<String> {
        self.prometheus_metrics_impl(tcp_conns, ws_conns, sse_conns, backup).await
    }
    async fn storage_status(&self) -> XResult<StorageHealthStatus> { self.storage_status_impl().await }
    async fn memory_stats(&self) -> XResult<MemoryStatsSnapshot> { self.memory_stats_impl().await }
    async fn compact_memory(&self) -> XResult<()> { self.compact_memory_impl().await }
    async fn dashboard_overview(&self) -> XResult<BrokerOverviewSnapshot> { self.dashboard_overview_impl().await }
    async fn dashboard_queues(&self) -> XResult<Vec<DashboardQueuesEntry>> { self.dashboard_queues_impl().await }
    async fn dashboard_queue(&self, queue: &str, include_jobs: bool, jobs_limit: usize) -> XResult<DashboardQueueSnapshot> {
        self.dashboard_queue_impl(queue, include_jobs, jobs_limit).await
    }
}
