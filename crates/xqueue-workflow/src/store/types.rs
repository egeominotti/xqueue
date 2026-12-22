//! Durable workflow storage domain types, schema versions, and `WorkflowStore` port trait.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use xqueue_core::error::XResult;

pub const SQLITE_WORKFLOW_SCHEMA_VERSION: i32 = 3;
pub const POSTGRES_WORKFLOW_SCHEMA_VERSION: i32 = 2;

/// Exact workflow execution states matching bunqueue v2.10.2 (`executionTypes.ts:4-14`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ExecutionState {
    Running,
    Waiting,
    Completed,
    Failed,
    Cancelled,
    Compensating,
    CompensationStuck,
}

impl ExecutionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Compensating => "compensating",
            Self::CompensationStuck => "compensation-stuck",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "running" => Some(Self::Running),
            "waiting" => Some(Self::Waiting),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            "compensating" => Some(Self::Compensating),
            "compensation-stuck" => Some(Self::CompensationStuck),
            _ => None,
        }
    }

    pub fn is_live(self) -> bool {
        matches!(self, Self::Running | Self::Waiting)
    }
}

/// Orthogonal rollback outcome matching bunqueue v2.10.2 (`executionTypes.ts:17-24`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RollbackStatus {
    Completed,
    NotApplicable,
    Stuck,
}

impl RollbackStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::NotApplicable => "not-applicable",
            Self::Stuck => "stuck",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "completed" => Some(Self::Completed),
            "not-applicable" => Some(Self::NotApplicable),
            "stuck" => Some(Self::Stuck),
            _ => None,
        }
    }
}

/// Compact persisted metadata stored alongside each `StepRecord`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepMeta {
    #[serde(default)]
    pub compensatable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_item: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_index: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepRecord {
    pub idempotency_key: String,
    pub step_name: String,
    pub occurrence: usize,
    pub direction: String, // "forward" | "compensate" | "decision" | "wait"
    pub status: String,    // "running" | "completed" | "failed" | "compensated" | "compensation-failed" | "compensation-skipped"
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
    pub completed_at: i64,
    #[serde(default)]
    pub compensatable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_item: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_index: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_at: Option<i64>,
}

impl StepRecord {
    pub fn meta(&self) -> StepMeta {
        StepMeta {
            compensatable: self.compensatable,
            child_execution_id: self.child_execution_id.clone(),
            loop_item: self.loop_item.clone(),
            loop_index: self.loop_index,
            started_at: self.started_at,
            wake_at: self.wake_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowExecution {
    pub id: String,
    pub workflow_name: String,
    pub definition_hash: String,
    pub state: ExecutionState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback_status: Option<RollbackStatus>,
    #[serde(default)]
    pub cancelled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<usize>,
    pub input: serde_json::Value,
    pub steps: BTreeMap<String, serde_json::Value>,
    pub signals: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub decisions: BTreeMap<String, serde_json::Value>,
    pub waiting_for_signal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_since: Option<i64>,
    pub wake_at: Option<i64>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_execution_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub archived: bool,
}

impl WorkflowExecution {
    pub fn needs_rollback(&self) -> bool {
        matches!(
            self.state,
            ExecutionState::Failed | ExecutionState::Cancelled
        ) && self.rollback_status.is_none()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStats {
    pub total: usize,
    pub running: usize,
    pub waiting: usize,
    pub completed: usize,
    pub failed: usize,
    pub cancelled: usize,
    pub compensating: usize,
    pub compensation_stuck: usize,
    pub needs_rollback: usize,
    pub archived: usize,
}

#[async_trait]
pub trait WorkflowStore: Send + Sync {
    async fn save_execution(&self, exec: &WorkflowExecution) -> XResult<()>;
    async fn get_execution(&self, id: &str) -> XResult<Option<WorkflowExecution>>;
    async fn list_executions(
        &self,
        workflow_name: Option<&str>,
        state: Option<ExecutionState>,
        limit: usize,
    ) -> XResult<Vec<WorkflowExecution>>;
    async fn record_step(&self, execution_id: &str, step: &StepRecord) -> XResult<()>;
    async fn get_steps(&self, execution_id: &str) -> XResult<Vec<StepRecord>>;
    async fn get_step_by_key(
        &self,
        execution_id: &str,
        idempotency_key: &str,
    ) -> XResult<Option<StepRecord>>;
    async fn save_signal(
        &self,
        execution_id: &str,
        event_name: &str,
        payload: &serde_json::Value,
    ) -> XResult<()>;
    async fn get_signals(&self, execution_id: &str) -> XResult<BTreeMap<String, serde_json::Value>>;
    async fn try_acquire_lease(&self, execution_id: &str, owner: &str, ttl_ms: i64) -> XResult<bool>;
    async fn release_lease(&self, execution_id: &str, owner: &str) -> XResult<()>;
    async fn stats(&self) -> XResult<WorkflowStats>;
    async fn cleanup_older_than(&self, cutoff_ms: i64, archive_only: bool) -> XResult<usize>;
}
