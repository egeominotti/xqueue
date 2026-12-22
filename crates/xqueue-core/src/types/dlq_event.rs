use super::job::Job;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// Failure reason taxonomy matching `FailureReason` in bunqueue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureReason {
    ExplicitFail,
    MaxAttemptsExceeded,
    Timeout,
    Stalled,
    TtlExpired,
    WorkerLost,
    Unknown,
}

impl FailureReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ExplicitFail => "explicit_fail",
            Self::MaxAttemptsExceeded => "max_attempts_exceeded",
            Self::Timeout => "timeout",
            Self::Stalled => "stalled",
            Self::TtlExpired => "ttl_expired",
            Self::WorkerLost => "worker_lost",
            Self::Unknown => "unknown",
        }
    }
}

/// Per-attempt history stored inside DLQ entries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptRecord {
    pub attempt: u32,
    pub started_at: i64,
    pub failed_at: i64,
    pub reason: FailureReason,
    pub error: Option<String>,
    pub duration: i64,
}

/// Dead Letter Queue entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DlqEntry {
    pub job: Job,
    pub entered_at: i64,
    pub reason: FailureReason,
    pub error: Option<String>,
    pub attempts: Vec<AttemptRecord>,
    pub retry_count: u32,
    pub last_retry_at: Option<i64>,
    pub next_retry_at: Option<i64>,
    pub expires_at: Option<i64>,
}

/// Preserved DLQ retry metadata for active auto-retried jobs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DlqRetryState {
    pub entered_at: i64,
    pub reason: FailureReason,
    pub error: Option<String>,
    pub attempts: Vec<AttemptRecord>,
    pub retry_count: u32,
    pub last_retry_at: Option<i64>,
    pub expires_at: Option<i64>,
}

/// Per-queue DLQ policy configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DlqConfig {
    pub auto_retry: bool,
    pub auto_retry_interval: i64,
    pub max_auto_retries: u32,
    pub max_age: Option<i64>,
    pub max_entries: usize,
}

impl Default for DlqConfig {
    fn default() -> Self {
        Self {
            auto_retry: false,
            auto_retry_interval: 3_600_000,
            max_auto_retries: 3,
            max_age: Some(604_800_000),
            max_entries: 10_000,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DlqFilter {
    pub reason: Option<FailureReason>,
    pub older_than: Option<i64>,
    pub newer_than: Option<i64>,
    pub retriable: Option<bool>,
    pub expired: Option<bool>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DlqStats {
    pub total: usize,
    pub by_reason: HashMap<String, usize>,
    #[serde(default)]
    pub by_queue: BTreeMap<String, usize>,
    pub pending_retry: usize,
    pub expired: usize,
    pub oldest_entry: Option<i64>,
    pub newest_entry: Option<i64>,
}

/// All 18 queue lifecycle event types matching bunqueue's `EventType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EventType {
    #[serde(rename = "pushed")]
    Pushed,
    #[serde(rename = "pulled")]
    Pulled,
    #[serde(rename = "completed")]
    Completed,
    #[serde(rename = "failed")]
    Failed,
    #[serde(rename = "progress")]
    Progress,
    #[serde(rename = "stalled")]
    Stalled,
    #[serde(rename = "removed")]
    Removed,
    #[serde(rename = "delayed")]
    Delayed,
    #[serde(rename = "duplicated")]
    Duplicated,
    #[serde(rename = "retried")]
    Retried,
    #[serde(rename = "waiting-children")]
    WaitingChildren,
    #[serde(rename = "drained")]
    Drained,
    #[serde(rename = "paused")]
    Paused,
    #[serde(rename = "resumed")]
    Resumed,
    #[serde(rename = "groups:paused")]
    GroupsPaused,
    #[serde(rename = "groups:resumed")]
    GroupsResumed,
    #[serde(rename = "cleaned")]
    Cleaned,
    #[serde(rename = "custom")]
    Custom,
}

impl EventType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pushed => "pushed",
            Self::Pulled => "pulled",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Progress => "progress",
            Self::Stalled => "stalled",
            Self::Removed => "removed",
            Self::Delayed => "delayed",
            Self::Duplicated => "duplicated",
            Self::Retried => "retried",
            Self::WaitingChildren => "waiting-children",
            Self::Drained => "drained",
            Self::Paused => "paused",
            Self::Resumed => "resumed",
            Self::GroupsPaused => "groups:paused",
            Self::GroupsResumed => "groups:resumed",
            Self::Cleaned => "cleaned",
            Self::Custom => "custom",
        }
    }

    pub fn ws_event_name(self) -> &'static str {
        match self {
            Self::Pushed => "job:pushed",
            Self::Pulled => "job:active",
            Self::Completed => "job:completed",
            Self::Failed => "job:failed",
            Self::Progress => "job:progress",
            Self::Stalled => "job:stalled",
            Self::Removed => "job:removed",
            Self::Delayed => "job:delayed",
            Self::Duplicated => "job:duplicated",
            Self::Retried => "job:retried",
            Self::WaitingChildren => "job:waiting-children",
            Self::Drained => "queue:drained",
            Self::Paused => "queue:paused",
            Self::Resumed => "queue:resumed",
            Self::GroupsPaused => "groups:paused",
            Self::GroupsResumed => "groups:resumed",
            Self::Cleaned => "queue:cleaned",
            Self::Custom => "queue:custom",
        }
    }
}

/// Queue event emitted on TCP `SubscribeEvents`, SSE `/events`, and WS `/ws`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobEvent {
    pub event_type: String,
    pub queue: String,
    pub job_id: String,
    pub timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(rename = "prev", skip_serializing_if = "Option::is_none")]
    pub prev_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delay: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempts_made: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduplication_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduplicated_job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom_event_name: Option<String>,
}
