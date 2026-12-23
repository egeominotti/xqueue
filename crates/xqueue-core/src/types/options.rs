use super::DEFAULT_STACK_TRACE_LIMIT;
use super::policy::{BackoffConfig, DeduplicationPolicy, KeepJobsPolicy, RepeatConfig};
use crate::id::CompactJobId;
use crate::slab::{CompactBytes, CompactStr};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// OpenTelemetry job propagation options.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobTelemetry {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub omit_context: Option<bool>,
}

/// Single job lifecycle timeline entry (capped at `MAX_TIMELINE_ENTRIES = 20`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobTimelineEntry {
    pub state: Cow<'static, str>,
    pub timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker: Option<CompactStr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Log entry attached to a job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobLogEntry {
    pub timestamp: i64,
    pub level: String,
    pub message: String,
}

/// Compact plain job creation input for the zero-AST hot path (`PUSH`/`PUSHB`).
/// Uses inline-or-heap `CompactStr` / `CompactBytes` (zero heap alloc for <= 22B names & payloads).
#[derive(Debug, Clone)]
pub struct PlainJobInput {
    pub name: CompactStr,
    pub data_msgpack: CompactBytes,
    pub priority: f64,
    pub delay: i64,
    pub max_attempts: u32,
    pub timeout: Option<i64>,
    pub lifo: bool,
    pub durable: bool,
    pub weight: u64,
}

impl PlainJobInput {
    #[inline]
    pub fn into_job_input(self) -> JobInput {
        JobInput {
            name: self.name.into_string(),
            data_msgpack: self.data_msgpack.into_boxed_slice(),
            priority: self.priority,
            delay: self.delay,
            max_attempts: self.max_attempts,
            timeout: self.timeout,
            lifo: self.lifo,
            durable: self.durable,
            weight: self.weight,
            ..JobInput::default()
        }
    }
}

/// Normalized job creation input.
#[derive(Debug, Clone, PartialEq)]
pub struct JobInput {
    pub name: String,
    /// Raw validated MessagePack bytes for the user payload (`data`).
    pub data_msgpack: Box<[u8]>,
    pub priority: f64,
    pub delay: i64,
    pub max_attempts: u32,
    pub backoff: f64,
    pub backoff_config: Option<BackoffConfig>,
    pub ttl: Option<i64>,
    pub timeout: Option<i64>,
    pub unique_key: Option<String>,
    pub custom_id: Option<String>,
    pub depends_on: Vec<CompactJobId>,
    pub parent_id: Option<CompactJobId>,
    pub children_ids: Vec<CompactJobId>,
    pub tags: Vec<String>,
    pub group_id: Option<String>,
    pub group_max_size: Option<usize>,
    pub lifo: bool,
    pub remove_on_complete: KeepJobsPolicy,
    pub remove_on_fail: KeepJobsPolicy,
    pub durable: bool,
    pub repeat: Option<RepeatConfig>,
    pub stall_timeout: Option<i64>,
    pub stack_trace_limit: usize,
    pub keep_logs: Option<usize>,
    pub size_limit: Option<usize>,
    pub fail_parent_on_failure: bool,
    pub remove_dependency_on_failure: bool,
    pub continue_parent_on_failure: bool,
    pub ignore_dependency_on_failure: bool,
    pub dedup: Option<DeduplicationPolicy>,
    pub deferred_failure: Option<String>,
    pub debounce_id: Option<String>,
    pub debounce_ttl: Option<i64>,
    pub weight: u64,
    pub telemetry: Option<JobTelemetry>,
    pub timestamp: Option<i64>,
    pub cron_name: Option<String>,
}

impl Default for JobInput {
    fn default() -> Self {
        // Default payload = msgpack Nil (0xc0)
        Self {
            name: "default".to_string(),
            data_msgpack: vec![0xc0].into_boxed_slice(),
            priority: 0.0,
            delay: 0,
            max_attempts: 3,
            backoff: 1000.0,
            backoff_config: None,
            ttl: None,
            timeout: None,
            unique_key: None,
            custom_id: None,
            depends_on: Vec::new(),
            parent_id: None,
            children_ids: Vec::new(),
            tags: Vec::new(),
            group_id: None,
            group_max_size: None,
            lifo: false,
            remove_on_complete: KeepJobsPolicy::Bool(false),
            remove_on_fail: KeepJobsPolicy::Bool(false),
            durable: false,
            repeat: None,
            stall_timeout: None,
            stack_trace_limit: DEFAULT_STACK_TRACE_LIMIT,
            keep_logs: None,
            size_limit: None,
            fail_parent_on_failure: false,
            remove_dependency_on_failure: false,
            continue_parent_on_failure: false,
            ignore_dependency_on_failure: false,
            dedup: None,
            deferred_failure: None,
            debounce_id: None,
            debounce_ttl: None,
            weight: 1,
            telemetry: None,
            timestamp: None,
            cron_name: None,
        }
    }
}

/// Job lease lock record (zero-alloc inline UUIDv7 token & compact owner).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobLock {
    pub job_id: CompactJobId,
    pub token: CompactJobId,
    pub owner: CompactStr,
    pub created_at: i64,
    pub expires_at: i64,
    pub last_renewal_at: i64,
    pub renewal_count: u32,
    pub ttl: i64,
}

impl JobLock {
    /// Generation fence matching `isLeaseFromEarlierGeneration`: `job.started_at > lock.created_at`.
    #[inline]
    pub fn is_from_earlier_generation(&self, job_started_at: Option<i64>) -> bool {
        matches!(job_started_at, Some(started) if started > self.created_at)
    }
}

/// Atomic `PUSHF` flow node input.
#[derive(Debug, Clone, PartialEq)]
pub struct AtomicFlowJobInput {
    pub id: CompactJobId,
    pub queue: String,
    pub input: JobInput,
}

/// Optional field mutations accepted by `MoveToDelayed` and `MoveToWait`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FieldsToUpdate {
    pub data_msgpack: Option<Box<[u8]>>,
    pub progress: Option<u8>,
    pub progress_message: Option<Option<String>>,
    pub deferred_failure: Option<Option<String>>,
    pub priority: Option<f64>,
    pub delay: Option<i64>,
    pub max_attempts: Option<u32>,
    pub backoff: Option<f64>,
    pub backoff_config: Option<BackoffConfig>,
}
