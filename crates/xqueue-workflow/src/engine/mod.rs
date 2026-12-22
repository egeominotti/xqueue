//! Durable Workflow & Saga Execution Engine with deterministic step replay,
//! `{runId}:{stepName}#{occ}:{direction}` idempotency keys, SHA-256 revision guard,
//! reverse compensation honoring `pivot` boundaries, recursive sub-workflow unwind,
//! and `compensation-stuck` recovery.

mod compensation;
mod compensation_child;
mod control_flow;
mod dispatch;
mod recovery;
mod runner;
mod step_exec;
mod sub_workflow;
mod unwind_plan;
mod wait_sleep;

use crate::dsl::{RetryBackoff, StepContext, Workflow};
use crate::store::{StepRecord, WorkflowExecution, WorkflowStats, WorkflowStore};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use xqueue_core::{generate_uuid_v7_string, now_ms};

/// Default bound applied to a compensator whose step declined to set one (`unwindPlan.ts:53`).
pub const DEFAULT_COMPENSATE_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowHealth {
    pub healthy: bool,
    pub registered_workflows: usize,
    pub stats: WorkflowStats,
}

pub(super) enum NodeOutcome {
    Continue,
    ParkedWaiting {
        signal: Option<String>,
        wake_at: Option<i64>,
        waiting_since: Option<i64>,
    },
    Failed(String),
}

pub(super) struct RunTracker {
    occurrences: HashMap<String, usize>,
    node_counter: usize,
}

impl RunTracker {
    pub(super) fn new() -> Self {
        Self {
            occurrences: HashMap::new(),
            node_counter: 0,
        }
    }

    pub(super) fn next_occ(&mut self, name: &str) -> usize {
        let entry = self.occurrences.entry(name.to_string()).or_insert(0);
        *entry += 1;
        *entry
    }

    pub(super) fn next_node_idx(&mut self) -> usize {
        let idx = self.node_counter;
        self.node_counter += 1;
        idx
    }
}

pub(super) struct ExecFrame {
    pub(super) iteration: usize,
    pub(super) item: Option<serde_json::Value>,
    pub(super) in_loop: bool,
}

pub(super) struct RunState<'a> {
    pub(super) exec: &'a mut WorkflowExecution,
    pub(super) tracker: &'a mut RunTracker,
}

impl RunState<'_> {
    pub(super) fn step_context(
        &self,
        iteration: usize,
        item: Option<serde_json::Value>,
        idempotency_key: String,
    ) -> StepContext {
        let mut steps = self.exec.steps.clone();
        if let Some(ref it) = item {
            steps.insert("__item".into(), it.clone());
            steps.insert("__index".into(), serde_json::json!(iteration));
        }
        StepContext {
            execution_id: self.exec.id.clone(),
            workflow_name: self.exec.workflow_name.clone(),
            input: self.exec.input.clone(),
            steps,
            signals: self.exec.signals.clone(),
            iteration,
            item,
            idempotency_key,
            forward_idempotency_key: None,
        }
    }
}

pub(super) fn completed_step_record(
    idempotency_key: String,
    step_name: String,
    occurrence: usize,
    direction: &str,
    result: serde_json::Value,
    compensatable: bool,
) -> StepRecord {
    StepRecord {
        idempotency_key,
        step_name,
        occurrence,
        direction: direction.into(),
        status: "completed".into(),
        result: Some(result),
        error: None,
        completed_at: now_ms(),
        compensatable,
        child_execution_id: None,
        loop_item: None,
        loop_index: None,
        started_at: None,
        wake_at: None,
    }
}

/// Exponential retry backoff matching bunqueue `retryBackoffDelay` (`runnerTiming.ts:15-35`).
pub(super) fn retry_backoff_delay_ms(attempt: u32, backoff: Option<&RetryBackoff>) -> u64 {
    let cfg = backoff.cloned().unwrap_or_default();
    let shift = attempt.saturating_sub(1).min(30);
    let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    let delay = cfg.base_ms.saturating_mul(factor).min(cfg.max_ms);
    if cfg.jitter && delay > 0 {
        let extra = rand::random::<f64>() * (delay as f64) * 0.5;
        delay.saturating_add(extra as u64)
    } else {
        delay
    }
}

/// Durable Workflow / Saga Engine.
pub struct WorkflowEngine {
    pub(super) store: Arc<dyn WorkflowStore>,
    pub(super) workflows: RwLock<HashMap<String, Workflow>>,
    pub(super) versions: RwLock<HashMap<String, HashMap<String, Workflow>>>,
    pub(super) owner_id: String,
}

impl WorkflowEngine {
    pub fn new(store: Arc<dyn WorkflowStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            workflows: RwLock::new(HashMap::new()),
            versions: RwLock::new(HashMap::new()),
            owner_id: format!("wf-eng-{}", &generate_uuid_v7_string()[..12]),
        })
    }

    /// Register primary workflow definition (used for new `start()` calls and hash lookup).
    pub fn register(&self, workflow: Workflow) {
        self.register_with_options(workflow, false);
    }

    /// Register a legacy workflow revision (`{ legacy: true }`) so in-flight executions from
    /// previous revisions finish and compensate cleanly during rolling deployments.
    pub fn register_legacy(&self, workflow: Workflow) {
        self.register_with_options(workflow, true);
    }

    pub fn register_with_options(&self, workflow: Workflow, legacy: bool) {
        let sealed = if workflow.sealed {
            workflow
        } else {
            workflow.seal()
        };
        let hash = sealed.definition_hash();
        self.versions
            .write()
            .entry(sealed.name.clone())
            .or_default()
            .insert(hash, sealed.clone());
        if !legacy {
            self.workflows.write().insert(sealed.name.clone(), sealed);
        }
    }

    /// Resolve exact definition for an execution (checks primary + legacy revisions by hash).
    pub(super) fn resolve_workflow(&self, exec: &WorkflowExecution) -> Option<Workflow> {
        if !exec.definition_hash.is_empty() {
            if let Some(exact) = self
                .versions
                .read()
                .get(&exec.workflow_name)
                .and_then(|m| m.get(&exec.definition_hash))
                .cloned()
            {
                return Some(exact);
            }
        }
        self.workflows.read().get(&exec.workflow_name).cloned()
    }

    pub fn store(&self) -> &Arc<dyn WorkflowStore> {
        &self.store
    }
}
