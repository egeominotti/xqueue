use super::policy::{BackoffConfig, DeduplicationPolicy, KeepJobsPolicy};
use serde::{Deserialize, Serialize};

/// Cron backoff option supporting either a plain ms number or a full `BackoffConfig` object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CronBackoff {
    FixedMs(f64),
    Config(BackoffConfig),
}

/// Cron / JobScheduler definition.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CronJobOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backoff: Option<CronBackoff>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backoff_config: Option<BackoffConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delay: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stall_timeout: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remove_on_complete: Option<KeepJobsPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remove_on_fail: Option<KeepJobsPolicy>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CronJob {
    pub name: String,
    pub job_name: String,
    pub queue: String,
    #[serde(skip)]
    pub data_msgpack: Box<[u8]>,
    pub schedule: Option<String>,
    pub repeat_every: Option<i64>,
    pub priority: f64,
    pub timezone: Option<String>,
    pub next_run: i64,
    pub executions: u64,
    pub max_limit: Option<u64>,
    pub unique_key: Option<String>,
    pub dedup: Option<DeduplicationPolicy>,
    pub skip_missed_on_restart: bool,
    pub skip_if_no_worker: bool,
    pub prevent_overlap: bool,
    pub job_options: Option<CronJobOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_date: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_date: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduler_key: Option<String>,
}

/// Worker registry entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerInfo {
    pub id: String,
    pub name: String,
    pub queues: Vec<String>,
    pub concurrency: usize,
    pub hostname: String,
    pub pid: u32,
    pub registered_at: i64,
    pub last_seen: i64,
    pub active_jobs: u64,
    pub processed_jobs: u64,
    pub failed_jobs: u64,
    pub current_job: Option<String>,
    #[serde(skip)]
    pub client_id: Option<String>,
}

/// Webhook registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Webhook {
    pub id: String,
    pub url: String,
    pub events: Vec<String>,
    pub queue: Option<String>,
    #[serde(skip_serializing)]
    pub secret: Option<String>,
    pub created_at: i64,
    pub last_triggered: Option<i64>,
    pub success_count: u64,
    pub failure_count: u64,
    pub enabled: bool,
}

pub const WEBHOOK_EVENTS: &[&str] = &[
    "job.pushed",
    "job.started",
    "job.completed",
    "job.failed",
    "job.progress",
];
