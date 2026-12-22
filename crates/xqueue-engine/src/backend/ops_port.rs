//! Groups (28 ops), Cron, Logs/Streams, Workers/Webhooks, Monitoring & Dashboard Port.

use crate::backend::snapshots::{
    BrokerOverviewSnapshot, BrokerStatsSnapshot, DashboardQueueSnapshot, DashboardQueuesEntry,
    GlobalMetricsSnapshot, MemoryStatsSnapshot, PrometheusBackupMetrics,
};
use async_trait::async_trait;
use std::collections::HashMap;
use xqueue_core::error::XResult;
use xqueue_core::{
    CompactJobId, CronJob, GroupMetaOptions, GroupRateLimit, GroupStatus, GroupStatusCountEntry,
    GroupStatusEntry, GroupsCountByStatus, Job, JobLogEntry, JobStreamChunk, JobStreamSnapshot,
    QueueMetricsResponse, StorageHealthStatus, Webhook, WorkerInfo,
};

#[async_trait]
pub trait OpsBackend: Send + Sync {
    // --- 28 Job Group Commands ---
    async fn get_group_jobs_count(&self, queue: &str, group_id: &str) -> XResult<usize>;
    async fn get_groups_jobs_count(&self, queue: &str, max_count: Option<usize>) -> XResult<usize>;
    async fn get_group_active_count(&self, queue: &str, group_id: &str) -> XResult<usize>;
    async fn set_group_rate_limit(&self, queue: &str, group_id: &str, max: u64, duration: i64) -> XResult<()>;
    async fn get_group_rate_limit(&self, queue: &str, group_id: &str) -> XResult<Option<GroupRateLimit>>;
    async fn remove_group_rate_limit(&self, queue: &str, group_id: &str) -> XResult<bool>;
    async fn get_group_rate_limit_ttl(&self, queue: &str, group_id: &str, max_jobs: Option<u64>) -> XResult<i64>;
    async fn set_group_concurrency(
        &self,
        queue: &str,
        group_id: &str,
        concurrency: usize,
        ttl_seconds: Option<f64>,
    ) -> XResult<()>;
    async fn get_group_concurrency(&self, queue: &str, group_id: &str) -> XResult<Option<usize>>;
    async fn remove_group_concurrency(&self, queue: &str, group_id: &str) -> XResult<bool>;
    async fn pause_group(&self, queue: &str, group_id: &str) -> XResult<bool>;
    async fn resume_group(&self, queue: &str, group_id: &str) -> XResult<bool>;
    async fn is_group_paused(&self, queue: &str, group_id: &str) -> XResult<bool>;
    async fn rate_limit_group(&self, queue: &str, group_id: &str, duration_ms: i64) -> XResult<()>;
    async fn get_groups(&self, queue: &str, start: i64, end: i64) -> XResult<Vec<GroupStatusEntry>>;
    async fn get_groups_by_status(
        &self,
        queue: &str,
        status: GroupStatus,
        start: i64,
        end: i64,
    ) -> XResult<Vec<GroupStatusCountEntry>>;
    async fn get_groups_count(&self, queue: &str) -> XResult<usize>;
    async fn get_groups_count_by_status(&self, queue: &str) -> XResult<GroupsCountByStatus>;
    async fn get_group_status(&self, queue: &str, group_id: &str) -> XResult<Option<GroupStatus>>;
    async fn get_group_jobs(&self, queue: &str, group_id: &str, start: i64, end: i64) -> XResult<Vec<Job>>;
    async fn get_counts_per_priority_for_group(
        &self,
        queue: &str,
        group_id: &str,
        priorities: Option<Vec<i64>>,
    ) -> XResult<HashMap<String, u64>>;
    async fn delete_group(&self, queue: &str, group_id: &str) -> XResult<()>;
    async fn delete_groups(&self, queue: &str) -> XResult<()>;
    async fn get_group_meta(&self, queue: &str, group_id: &str) -> XResult<Option<GroupMetaOptions>>;
    async fn remove_group_meta(&self, queue: &str, group_id: &str) -> XResult<bool>;
    async fn remove_orphaned_jobs(
        &self,
        queue: &str,
        count: Option<usize>,
        limit: Option<usize>,
    ) -> XResult<usize>;
    async fn repair_maxed_group(
        &self,
        queue: &str,
        group_id: &str,
        concurrency: Option<usize>,
    ) -> XResult<()>;
    async fn repair_stalled_key(&self, queue: &str) -> XResult<()>;

    // --- Cron ---
    async fn add_cron(&self, cron: CronJob, immediately: bool) -> XResult<CronJob>;
    async fn get_cron(&self, name: &str) -> XResult<Option<CronJob>>;
    async fn delete_cron(&self, name: &str) -> XResult<bool>;
    async fn list_crons(&self) -> XResult<Vec<CronJob>>;

    // --- Logs & Streams ---
    async fn add_log(
        &self,
        id: &CompactJobId,
        message: String,
        level: String,
        keep_logs: Option<usize>,
    ) -> XResult<bool>;
    async fn get_logs(
        &self,
        id: &CompactJobId,
        start: Option<usize>,
        end: Option<i64>,
        asc: bool,
    ) -> XResult<(Vec<JobLogEntry>, usize)>;
    async fn clear_logs(&self, id: &CompactJobId, keep_logs: Option<usize>) -> XResult<()>;
    async fn stream_chunk(
        &self,
        id: &CompactJobId,
        data: serde_json::Value,
        event: String,
        token: Option<&str>,
    ) -> XResult<JobStreamChunk>;
    async fn get_job_stream(
        &self,
        id: &CompactJobId,
        after_seq: u64,
        limit: usize,
    ) -> XResult<JobStreamSnapshot>;

    /// Subscribe to a job stream resolving live/completed/removed/failed/unknown state cleanly.
    async fn subscribe_job_stream(
        &self,
        id: &CompactJobId,
        after_seq: u64,
    ) -> XResult<(
        JobStreamSnapshot,
        Option<tokio::sync::broadcast::Receiver<crate::streams::JobStreamMessage>>,
    )> {
        let snap = self.get_job_stream(id, after_seq, crate::streams::MAX_CHUNKS_PER_JOB).await?;
        Ok((snap, None))
    }

    // --- Workers & Webhooks ---
    #[allow(clippy::too_many_arguments)]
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
    ) -> XResult<WorkerInfo>;
    async fn unregister_worker(&self, worker_id: &str) -> XResult<bool>;
    async fn worker_heartbeat(
        &self,
        worker_id: &str,
        active_jobs: Option<u64>,
        processed: Option<u64>,
        failed: Option<u64>,
    ) -> XResult<bool>;
    async fn list_workers(&self) -> XResult<Vec<(WorkerInfo, bool)>>;
    async fn add_webhook(
        &self,
        url: String,
        events: Vec<String>,
        queue: Option<String>,
        secret: Option<String>,
    ) -> XResult<Webhook>;
    async fn remove_webhook(&self, id: &str) -> XResult<bool>;
    async fn list_webhooks(&self) -> XResult<Vec<Webhook>>;
    async fn set_webhook_enabled(&self, id: &str, enabled: bool) -> XResult<bool>;

    // --- Monitoring, Telemetry & Dashboard ---
    async fn stats(&self) -> XResult<BrokerStatsSnapshot>;
    async fn global_metrics(&self) -> XResult<GlobalMetricsSnapshot>;
    async fn queue_metrics(
        &self,
        queue: &str,
        metric_type: &str,
        start: usize,
        end: i64,
    ) -> XResult<QueueMetricsResponse>;
    async fn trim_events(&self, queue: &str, max_length: usize) -> XResult<usize>;
    async fn publish_custom_event(
        &self,
        queue: &str,
        event_name: String,
        payload: serde_json::Value,
    ) -> XResult<()>;
    async fn prometheus_metrics(
        &self,
        tcp_conns: usize,
        ws_conns: usize,
        sse_conns: usize,
        backup: &PrometheusBackupMetrics,
    ) -> XResult<String>;
    async fn storage_status(&self) -> XResult<StorageHealthStatus>;
    async fn memory_stats(&self) -> XResult<MemoryStatsSnapshot>;
    async fn compact_memory(&self) -> XResult<()>;
    async fn dashboard_overview(&self) -> XResult<BrokerOverviewSnapshot>;
    async fn dashboard_queues(&self) -> XResult<Vec<DashboardQueuesEntry>>;
    async fn dashboard_queue(
        &self,
        queue: &str,
        include_jobs: bool,
        jobs_limit: usize,
    ) -> XResult<DashboardQueueSnapshot>;
}
