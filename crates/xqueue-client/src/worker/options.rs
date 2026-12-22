//! Worker errors, callback type aliases, and normalized `WorkerOptions`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use xqueue_core::{GroupPullOptions, KeepJobsPolicy, MAX_PULL_TIMEOUT_MS};

/// Processor outcome errors matching BullMQ / bunqueue worker error semantics.
#[derive(Debug, Clone)]
pub enum WorkerError {
    /// Standard retriable failure (triggers backoff & retries up to `maxAttempts`).
    Retriable(String),
    /// Immediately moves job to failed/DLQ without further retries.
    Unrecoverable(String),
    /// Re-schedules job as delayed without counting as an unrecoverable failure.
    Delayed { delay_ms: i64, reason: Option<String> },
}

impl WorkerError {
    pub fn retriable(msg: impl Into<String>) -> Self {
        Self::Retriable(msg.into())
    }
    pub fn unrecoverable(msg: impl Into<String>) -> Self {
        Self::Unrecoverable(msg.into())
    }
    pub fn delayed(delay_ms: i64) -> Self {
        Self::Delayed {
            delay_ms,
            reason: None,
        }
    }
}

impl<E: std::fmt::Display> From<E> for WorkerError {
    fn from(e: E) -> Self {
        Self::Retriable(e.to_string())
    }
}

pub type BoxJobFuture =
    Pin<Box<dyn Future<Output = Result<serde_json::Value, WorkerError>> + Send>>;
pub type BackoffStrategyFn = Arc<dyn Fn(u32, &str) -> i64 + Send + Sync>;
pub type LockRenewalFailedFn = Arc<dyn Fn(String) + Send + Sync>;

/// Worker configuration matching bunqueue's `WorkerOptions` with the 4 mandatory duration clamps.
#[derive(Clone)]
pub struct WorkerOptions {
    pub name: String,
    pub concurrency: usize,
    pub lock_duration_ms: i64,
    pub heartbeat_interval_ms: u64,
    pub pull_timeout_ms: u64,
    pub batch_size: usize,
    pub min_wait_ms: i64,
    pub min_waiting: usize,
    pub tags: Vec<String>,
    pub group: Option<GroupPullOptions>,
    pub remove_on_complete: Option<KeepJobsPolicy>,
    pub remove_on_fail: Option<KeepJobsPolicy>,
    pub backoff_strategy: Option<BackoffStrategyFn>,
    pub on_lock_renewal_failed: Option<LockRenewalFailedFn>,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            name: format!("worker-{}", &xqueue_core::generate_uuid_v7_string()[..8]),
            concurrency: 1,
            lock_duration_ms: 30_000,
            heartbeat_interval_ms: 10_000,
            pull_timeout_ms: 5_000,
            batch_size: 1,
            min_wait_ms: 0,
            min_waiting: 0,
            tags: Vec::new(),
            group: None,
            remove_on_complete: None,
            remove_on_fail: None,
            backoff_strategy: None,
            on_lock_renewal_failed: None,
        }
    }
}

impl WorkerOptions {
    /// Enforce the 4 mandatory SDK duration clamps matching bunqueue's `worker.ts`.
    pub fn normalized(mut self) -> Self {
        self.concurrency = self.concurrency.max(1);
        self.lock_duration_ms = self.lock_duration_ms.clamp(1_000, 86_400_000);
        let max_hb = ((self.lock_duration_ms as u64) / 2).max(250);
        self.heartbeat_interval_ms = self.heartbeat_interval_ms.clamp(250, max_hb);
        self.pull_timeout_ms = self.pull_timeout_ms.clamp(100, MAX_PULL_TIMEOUT_MS);
        self.batch_size = self.batch_size.clamp(1, 100);
        self
    }
}
