//! Read-only broker snapshot DTOs and engine configuration types.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use xqueue_core::{DlqEntry, JobCounts, StorageHealthStatus};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageDriverKind {
    Memory,
    Sqlite,
    Postgres,
}

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub shard_count: usize,
    pub max_completed_jobs: usize,
    pub completed_retention_ms: Option<i64>,
    pub removed_result_retention_ms: i64,
    pub max_removed_results: usize,
    pub default_lock_ttl_ms: i64,
    pub worker_timeout_ms: i64,
    pub webhook_validate_urls: bool,
    pub webhook_max_retries: u32,
    pub webhook_retry_delay_ms: u64,
    pub metrics_max_queues: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            shard_count: xqueue_core::shard_count(),
            max_completed_jobs: 50_000,
            completed_retention_ms: None,
            removed_result_retention_ms: 60_000,
            max_removed_results: 1_000,
            default_lock_ttl_ms: xqueue_core::DEFAULT_LOCK_TTL_MS,
            worker_timeout_ms: 30_000,
            webhook_validate_urls: true,
            webhook_max_retries: 3,
            webhook_retry_delay_ms: 1_000,
            metrics_max_queues: 100,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerStatsSnapshot {
    pub waiting: u64,
    pub prioritized: u64,
    pub active: u64,
    pub delayed: u64,
    pub dlq: u64,
    pub completed: u64,
    pub failed: u64,
    #[serde(rename = "waiting-children", alias = "waitingChildren")]
    pub waiting_children: u64,
    pub uptime: i64,
    pub cron_jobs: usize,
    pub cron_pending: usize,
    pub push_per_sec: f64,
    pub pull_per_sec: f64,
    pub complete_per_sec: f64,
    pub fail_per_sec: f64,
    pub total_pushed: u64,
    pub total_pulled: u64,
    pub total_completed: u64,
    pub total_failed: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalMetricsSnapshot {
    pub total_pushed: u64,
    pub total_pulled: u64,
    pub total_completed: u64,
    pub total_failed: u64,
    pub avg_latency_ms: f64,
    pub avg_processing_ms: f64,
    pub memory_usage_mb: f64,
    pub sqlite_size_mb: f64,
    pub active_connections: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryStatsSnapshot {
    pub job_index: usize,
    pub completed_jobs: usize,
    pub job_results: usize,
    pub job_logs: usize,
    pub custom_id_map: usize,
    pub job_locks: usize,
    pub removed_results: usize,
    pub dep_completions: usize,
    pub job_streams: usize,
    pub client_jobs: usize,
    pub client_jobs_total: usize,
    pub pending_dep_checks: usize,
    pub stalled_candidates: usize,
    pub processing_total: usize,
    #[serde(rename = "queuedTotal")]
    pub total_queued: usize,
    pub waiting_deps_total: usize,
    pub temporal_index_total: usize,
    pub delayed_heap_total: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrometheusBackupMetrics {
    pub enabled: bool,
    pub scheduler_running: bool,
    pub in_progress: bool,
    pub interval_seconds: u64,
    pub retention: usize,
    pub attempts_total: u64,
    pub successes_total: u64,
    pub failures_total: u64,
    pub overlap_rejections_total: u64,
    pub consecutive_failures: u64,
    pub last_success_timestamp_seconds: u64,
    pub last_failure_timestamp_seconds: u64,
    pub last_duration_seconds: f64,
    pub last_size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DashboardQueuesEntry {
    pub name: String,
    pub waiting: u64,
    pub prioritized: u64,
    pub delayed: u64,
    pub active: u64,
    pub dlq: u64,
    pub paused: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DashboardQueueSnapshot {
    pub name: String,
    pub counts: JobCounts,
    pub paused: bool,
    pub priority_counts: HashMap<String, u64>,
    pub dlq_preview: Vec<DlqEntry>,
    pub jobs: Option<serde_json::Value>,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerOverviewSnapshot {
    pub stats: BrokerStatsSnapshot,
    pub throughput: serde_json::Value,
    pub latency: serde_json::Value,
    pub memory: serde_json::Value,
    pub collections: MemoryStatsSnapshot,
    pub workers: serde_json::Value,
    pub crons: serde_json::Value,
    pub storage: StorageHealthStatus,
    pub cluster: Option<serde_json::Value>,
    pub timestamp: i64,
}
