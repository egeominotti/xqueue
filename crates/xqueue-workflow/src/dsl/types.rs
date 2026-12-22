//! Core DSL callback types, execution contexts, retry backoff, and step options.

use crate::store::ExecutionState;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub type BoxStepFuture =
    Pin<Box<dyn Future<Output = Result<serde_json::Value, String>> + Send>>;
pub type StepHandlerFn = Arc<dyn Fn(StepContext) -> BoxStepFuture + Send + Sync>;
pub type CompensateFn = Arc<dyn Fn(CompensateContext) -> BoxStepFuture + Send + Sync>;
pub type PredicateFn = Arc<dyn Fn(&StepContext) -> bool + Send + Sync>;
pub type BranchKeyFn = Arc<dyn Fn(&StepContext) -> String + Send + Sync>;
pub type ItemsFn = Arc<dyn Fn(&StepContext) -> Vec<serde_json::Value> + Send + Sync>;
pub type InputMapperFn = Arc<dyn Fn(&StepContext) -> serde_json::Value + Send + Sync>;
pub type SleepUntilFn = Arc<dyn Fn(&StepContext) -> i64 + Send + Sync>;
pub type RetryIfFn = Arc<dyn Fn(&str, u32) -> bool + Send + Sync>;

/// Exponential retry backoff options matching bunqueue `RetryBackoffOptions` (`stepTypes.ts:62-69`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryBackoff {
    pub base_ms: u64,
    pub max_ms: u64,
    pub jitter: bool,
}

impl Default for RetryBackoff {
    fn default() -> Self {
        Self {
            base_ms: 500,
            max_ms: 30_000,
            jitter: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepContext {
    pub execution_id: String,
    pub workflow_name: String,
    pub input: serde_json::Value,
    pub steps: BTreeMap<String, serde_json::Value>,
    pub signals: BTreeMap<String, serde_json::Value>,
    pub iteration: usize,
    pub item: Option<serde_json::Value>,
    /// Stable forward idempotency key (`{runId}:{stepName}#{occ}:forward`).
    #[serde(default)]
    pub idempotency_key: String,
    /// Present only on compensation contexts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forward_idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompensateContext {
    pub execution_id: String,
    pub step_name: String,
    pub step_result: serde_json::Value,
    pub input: serde_json::Value,
    pub steps: BTreeMap<String, serde_json::Value>,
    pub failure_reason: String,
    /// Stable compensation idempotency key (`{runId}:{stepName}#{occ}:compensate`).
    #[serde(default)]
    pub idempotency_key: String,
    /// Forward idempotency key used by the step being reversed.
    #[serde(default)]
    pub forward_idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iteration: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<serde_json::Value>,
}

#[derive(Clone, Default)]
pub struct StepOptions {
    pub retry: u32,
    pub timeout_ms: Option<u64>,
    pub backoff: Option<RetryBackoff>,
    pub retry_if: Option<RetryIfFn>,
    pub compensate: Option<CompensateFn>,
}

/// Options for cancelling a live execution (`executionTypes.ts:116-121`).
#[derive(Debug, Clone)]
pub struct CancelOptions {
    pub reason: Option<String>,
    pub compensate: bool,
}

impl Default for CancelOptions {
    fn default() -> Self {
        Self {
            reason: None,
            compensate: true,
        }
    }
}

/// Outcome of `WorkflowEngine::cancel` (`executionTypes.ts:124-129`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelResult {
    pub cancelled: bool,
    pub state: ExecutionState,
}
