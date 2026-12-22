use super::options::{JobTelemetry, JobTimelineEntry};
use super::policy::{BackoffConfig, KeepJobsPolicy, RepeatConfig};
use crate::id::CompactJobId;
use serde::{Deserialize, Serialize};

/// Job lifecycle states matching `JobState` in bunqueue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum JobState {
    #[serde(rename = "waiting")]
    Waiting = 0,
    #[serde(rename = "prioritized")]
    Prioritized = 1,
    #[serde(rename = "delayed")]
    Delayed = 2,
    #[serde(rename = "active")]
    Active = 3,
    #[serde(rename = "completed")]
    Completed = 4,
    #[serde(rename = "failed")]
    Failed = 5,
    #[serde(rename = "waiting-children")]
    WaitingChildren = 6,
    #[serde(rename = "paused")]
    Paused = 7,
    #[serde(rename = "unknown")]
    Unknown = 8,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Prioritized => "prioritized",
            Self::Delayed => "delayed",
            Self::Active => "active",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::WaitingChildren => "waiting-children",
            Self::Paused => "paused",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "waiting" => Some(Self::Waiting),
            "prioritized" => Some(Self::Prioritized),
            "delayed" => Some(Self::Delayed),
            "active" => Some(Self::Active),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "waiting-children" => Some(Self::WaitingChildren),
            "paused" => Some(Self::Paused),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Waiting,
            1 => Self::Prioritized,
            2 => Self::Delayed,
            3 => Self::Active,
            4 => Self::Completed,
            5 => Self::Failed,
            6 => Self::WaitingChildren,
            7 => Self::Paused,
            _ => Self::Unknown,
        }
    }
}

/// Full Job view returned on wire/APIs (all 47 mandatory + 11 optional bunqueue fields).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    pub id: CompactJobId,
    pub queue: String,
    pub name: String,
    /// Raw MessagePack payload bytes (encoded verbatim on TCP wire; decoded on HTTP JSON).
    #[serde(skip)]
    pub data_msgpack: Box<[u8]>,
    pub priority: f64,
    pub created_at: i64,
    pub lifo: bool,
    pub run_at: i64,
    pub started_at: Option<i64>,
    pub completed_at: Option<i64>,
    pub attempts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempts_started: Option<u32>,
    pub max_attempts: u32,
    pub backoff: f64,
    pub backoff_config: Option<BackoffConfig>,
    pub ttl: Option<i64>,
    pub timeout: Option<i64>,
    pub unique_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cron_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manually_parked: Option<bool>,
    pub custom_id: Option<String>,
    pub depends_on: Vec<CompactJobId>,
    pub parent_id: Option<CompactJobId>,
    pub children_ids: Vec<CompactJobId>,
    pub children_completed: u32,
    pub tags: Vec<String>,
    pub group_id: Option<String>,
    pub progress: u8,
    pub progress_message: Option<String>,
    pub stacktrace: Option<Vec<String>>,
    pub remove_on_complete: KeepJobsPolicy,
    pub remove_on_fail: KeepJobsPolicy,
    pub repeat: Option<RepeatConfig>,
    pub last_heartbeat: i64,
    pub stall_timeout: Option<i64>,
    pub stall_count: u32,
    pub stack_trace_limit: usize,
    pub keep_logs: Option<usize>,
    pub size_limit: Option<usize>,
    pub fail_parent_on_failure: bool,
    pub remove_dependency_on_failure: bool,
    pub continue_parent_on_failure: bool,
    pub ignore_dependency_on_failure: bool,
    pub deduplication_ttl: Option<i64>,
    pub deduplication_extend: bool,
    pub deduplication_replace: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduplication_keep_last_if_active: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduplication_next_job: Option<CompactJobId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduplication_reschedule: Option<bool>,
    pub debounce_id: Option<String>,
    pub debounce_ttl: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weight: Option<u64>,
    pub durable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub processed_by: Option<String>,
    #[serde(skip)]
    pub checkpoint_result_msgpack: Option<Box<[u8]>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred_failure: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<JobTelemetry>,
    pub timeline: Vec<JobTimelineEntry>,
    /// Optional view enrichments populated by GetJob/GetJobs/GetJobByCustomId/GetGroupJobs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<JobState>,
    #[serde(skip)]
    pub returnvalue_msgpack: Option<Box<[u8]>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed_reason: Option<String>,
    /// Internal group FIFO ordering ordinal (not serialized to wire).
    #[serde(skip)]
    pub group_fifo_order: u64,
}

/// Queue counts across all 8 buckets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobCounts {
    pub waiting: u64,
    pub prioritized: u64,
    pub delayed: u64,
    pub active: u64,
    pub completed: u64,
    pub failed: u64,
    #[serde(rename = "waiting-children")]
    pub waiting_children: u64,
    pub paused: u64,
}
