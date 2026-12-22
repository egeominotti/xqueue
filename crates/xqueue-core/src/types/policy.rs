use crate::id::CompactJobId;
use serde::{Deserialize, Serialize};

/// Default per-call age eviction cap matching BullMQ `DEFAULT_KEEP_JOBS_LIMIT`.
pub const DEFAULT_KEEP_JOBS_LIMIT: usize = 1_000;

/// Backoff configuration (`fixed`, `exponential`, or custom worker strategy).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackoffConfig {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default = "default_backoff_delay")]
    pub delay: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_delay: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jitter: Option<f64>,
}

fn default_backoff_delay() -> f64 {
    1000.0
}

impl BackoffConfig {
    pub fn fixed(delay: f64) -> Self {
        Self {
            kind: "fixed".to_string(),
            delay,
            max_delay: None,
            jitter: None,
        }
    }

    pub fn exponential(delay: f64) -> Self {
        Self {
            kind: "exponential".to_string(),
            delay,
            max_delay: None,
            jitter: None,
        }
    }
}

/// Retention policy (`removeOnComplete` / `removeOnFail`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum KeepJobsPolicy {
    Bool(bool),
    Count(i64),
    Rule {
        #[serde(skip_serializing_if = "Option::is_none")]
        age: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        count: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<i64>,
    },
}

impl Default for KeepJobsPolicy {
    fn default() -> Self {
        Self::Bool(false)
    }
}

impl KeepJobsPolicy {
    /// True when a policy is explicitly active (anything other than `Bool(false)`).
    pub fn is_active(&self) -> bool {
        !matches!(self, Self::Bool(false))
    }

    /// Returns true if the job should be removed immediately on terminal transition.
    pub fn removes_immediately(&self) -> bool {
        match self {
            Self::Bool(b) => *b,
            Self::Count(c) => *c == 0,
            Self::Rule { count: Some(0), .. } => true,
            _ => false,
        }
    }
}

/// Resolve effective retention from job-level and worker-level policies.
/// A non-false job policy takes precedence; otherwise the worker policy applies
/// (`bunqueue-ref/src/domain/types/jobs/retention.ts:132-138`).
pub fn resolve_effective_keep_jobs(
    job_policy: &KeepJobsPolicy,
    worker_override: Option<&KeepJobsPolicy>,
) -> KeepJobsPolicy {
    if job_policy.is_active() {
        job_policy.clone()
    } else {
        worker_override.cloned().unwrap_or_default()
    }
}

/// Repeat job configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepeatConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub every: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_date: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_date: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub immediately: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prev_millis: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

/// Deduplication policy attached alongside `uniqueKey`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeduplicationPolicy {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl: Option<i64>,
    #[serde(default)]
    pub extend: bool,
    #[serde(default)]
    pub replace: bool,
    #[serde(default)]
    pub keep_last_if_active: bool,
    #[serde(default)]
    pub reschedule: bool,
}

/// Per-queue stall detection configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StallConfig {
    pub enabled: bool,
    pub stall_interval: i64,
    pub max_stalls: u32,
    pub grace_period: i64,
}

impl Default for StallConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            stall_interval: 30_000,
            max_stalls: 3,
            grace_period: 5_000,
        }
    }
}

/// Flow child-failure policy mode (strict precedence: Fail > Continue > Ignore > Remove).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FlowFailureMode {
    Fail,
    Continue,
    Ignore,
    Remove,
}

impl FlowFailureMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::Continue => "continue",
            Self::Ignore => "ignore",
            Self::Remove => "remove",
        }
    }

    pub fn from_flags(
        fail_parent: bool,
        continue_parent: bool,
        ignore_dep: bool,
        remove_dep: bool,
    ) -> Option<Self> {
        if fail_parent {
            Some(Self::Fail)
        } else if continue_parent {
            Some(Self::Continue)
        } else if ignore_dep {
            Some(Self::Ignore)
        } else if remove_dep {
            Some(Self::Remove)
        } else {
            None
        }
    }
}

/// Outbox record for durable parent/child failure propagation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FlowFailureRecord {
    pub parent_id: CompactJobId,
    pub child_id: CompactJobId,
    pub child_queue: String,
    pub mode: FlowFailureMode,
    pub error: String,
    pub created_at: i64,
}
