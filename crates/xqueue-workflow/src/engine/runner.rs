//! Execution lifecycle entrypoints (`start`, `signal`, `cancel`, `drive_execution`).

use super::unwind_plan::build_unwind_records;
use super::{NodeOutcome, RunTracker, WorkflowEngine};
use crate::dsl::{CancelOptions, CancelResult, Workflow};
use crate::store::{ExecutionState, RollbackStatus, WorkflowExecution};
use std::collections::BTreeMap;
use std::sync::Arc;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{generate_uuid_v7_string, now_ms};

impl WorkflowEngine {
    /// Start a new durable workflow execution and drive it until completion, wait, or failure/compensation.
    pub async fn start(
        self: &Arc<Self>,
        workflow_name: &str,
        input: serde_json::Value,
    ) -> XResult<WorkflowExecution> {
        self.start_with_parent(workflow_name, input, None).await
    }

    pub(super) async fn create_execution(
        &self,
        workflow_name: &str,
        input: serde_json::Value,
        parent_execution_id: Option<String>,
    ) -> XResult<WorkflowExecution> {
        let wf = self
            .workflows
            .read()
            .get(workflow_name)
            .cloned()
            .ok_or_else(|| {
                XQueueError::NotFound(format!("Workflow '{workflow_name}' is not registered"))
            })?;
        let now = now_ms();
        let exec = WorkflowExecution {
            id: generate_uuid_v7_string(),
            workflow_name: wf.name.clone(),
            definition_hash: wf.definition_hash(),
            state: ExecutionState::Running,
            rollback_status: None,
            cancelled: false,
            committed_at: None,
            input,
            steps: BTreeMap::new(),
            signals: BTreeMap::new(),
            decisions: BTreeMap::new(),
            waiting_for_signal: None,
            waiting_since: None,
            wake_at: None,
            error: None,
            parent_execution_id,
            created_at: now,
            updated_at: now,
            archived: false,
        };
        self.store.save_execution(&exec).await?;
        Ok(exec)
    }

    pub(super) async fn start_with_parent(
        self: &Arc<Self>,
        workflow_name: &str,
        input: serde_json::Value,
        parent_execution_id: Option<String>,
    ) -> XResult<WorkflowExecution> {
        let exec = self
            .create_execution(workflow_name, input, parent_execution_id)
            .await?;
        self.drive_execution(&exec.id).await
    }

    /// Deliver an external signal to a waiting execution and immediately resume it.
    pub async fn signal(
        self: &Arc<Self>,
        execution_id: &str,
        event_name: &str,
        payload: serde_json::Value,
    ) -> XResult<WorkflowExecution> {
        self.store
            .save_signal(execution_id, event_name, &payload)
            .await?;
        if let Some(mut exec) = self.store.get_execution(execution_id).await?
            && exec.state.is_live() {
                exec.signals.insert(event_name.to_string(), payload);
                if exec.waiting_for_signal.as_deref() == Some(event_name) {
                    exec.waiting_for_signal = None;
                    exec.wake_at = None;
                    exec.state = ExecutionState::Running;
                    exec.updated_at = now_ms();
                    self.store.save_execution(&exec).await?;
                }
            }
        self.drive_execution(execution_id).await
    }

    pub(super) fn mint_lease_owner(&self) -> String {
        format!("{}:{}", self.owner_id, generate_uuid_v7_string())
    }

    /// Cancel a live (`running` / `waiting`) execution and optionally run reverse compensation
    /// (`cancelExecution.ts:30-95`).
    pub async fn cancel(
        self: &Arc<Self>,
        execution_id: &str,
        options: CancelOptions,
    ) -> XResult<CancelResult> {
        let lease_owner = self.mint_lease_owner();
        if !self
            .store
            .try_acquire_lease(execution_id, &lease_owner, 60_000)
            .await?
        {
            return Err(XQueueError::Validation(format!(
                "Execution '{execution_id}' is currently leased by another runner"
            )));
        }
        let res = async {
            let mut exec = self
                .store
                .get_execution(execution_id)
                .await?
                .ok_or_else(|| {
                    XQueueError::NotFound(format!("Execution '{execution_id}' not found"))
                })?;
            if !exec.state.is_live() {
                return Ok(CancelResult {
                    cancelled: false,
                    state: exec.state,
                });
            }
            let reason = options
                .reason
                .unwrap_or_else(|| "Cancelled by caller".into());
            exec.cancelled = true;
            exec.error = Some(reason.clone());
            exec.waiting_for_signal = None;
            exec.waiting_since = None;
            exec.wake_at = None;
            exec.updated_at = now_ms();

            if options.compensate
                && let Some(wf) = self.resolve_workflow(&exec)
            {
                let steps = self.store.get_steps(&exec.id).await?;
                if !build_unwind_records(&exec, &steps, &wf).is_empty() {
                    exec.state = ExecutionState::Compensating;
                    self.store.save_execution(&exec).await?;
                    self.run_compensations(&mut exec, &wf, &reason, false)
                        .await?;
                    return Ok(CancelResult {
                        cancelled: true,
                        state: exec.state,
                    });
                }
            }

            exec.state = ExecutionState::Cancelled;
            exec.rollback_status = Some(RollbackStatus::NotApplicable);
            self.store.save_execution(&exec).await?;
            Ok(CancelResult {
                cancelled: true,
                state: exec.state,
            })
        }
        .await;
        let _ = self.store.release_lease(execution_id, &lease_owner).await;
        res
    }

    /// Resume a `Running`/`Waiting` execution, finish an interrupted rollback, or crash-recover,
    /// enforcing the SHA-256 `definitionHash` compatibility guard (with `{ legacy: true }` support).
    pub async fn drive_execution(
        self: &Arc<Self>,
        execution_id: &str,
    ) -> XResult<WorkflowExecution> {
        let lease_owner = self.mint_lease_owner();
        if !self
            .store
            .try_acquire_lease(execution_id, &lease_owner, 60_000)
            .await?
        {
            return self
                .store
                .get_execution(execution_id)
                .await?
                .ok_or_else(|| {
                    XQueueError::NotFound(format!("Execution '{execution_id}' not found"))
                });
        }
        let res = self.drive_execution_leased(execution_id).await;
        let _ = self.store.release_lease(execution_id, &lease_owner).await;
        res
    }

    async fn drive_execution_leased(
        self: &Arc<Self>,
        execution_id: &str,
    ) -> XResult<WorkflowExecution> {
        let mut exec = self
            .store
            .get_execution(execution_id)
            .await?
            .ok_or_else(|| XQueueError::NotFound(format!("Execution '{execution_id}' not found")))?;
        if exec.state == ExecutionState::Completed
            || exec.state == ExecutionState::CompensationStuck
            || (matches!(exec.state, ExecutionState::Failed | ExecutionState::Cancelled)
                && exec.rollback_status.is_some())
        {
            return Ok(exec);
        }

        let wf = self.resolve_workflow(&exec).ok_or_else(|| {
            XQueueError::NotFound(format!("Workflow '{}' is not registered", exec.workflow_name))
        })?;
        let cur_hash = wf.definition_hash();
        if !exec.definition_hash.is_empty() && exec.definition_hash != cur_hash {
            return Err(XQueueError::Validation(format!(
                "Workflow '{}' definition hash mismatch (stored={}, registered={})",
                wf.name, exec.definition_hash, cur_hash
            )));
        }

        if exec.state == ExecutionState::Compensating || exec.needs_rollback() {
            let reason = exec
                .error
                .clone()
                .unwrap_or_else(|| "recovered rollback".into());
            self.run_compensations(&mut exec, &wf, &reason, false).await?;
            return Ok(exec);
        }

        let signals = self.store.get_signals(execution_id).await?;
        for (k, v) in signals {
            exec.signals.insert(k, v);
        }
        let mut tracker = RunTracker::new();
        exec.state = ExecutionState::Running;
        exec.waiting_for_signal = None;
        exec.wake_at = None;
        exec.updated_at = now_ms();
        self.store.save_execution(&exec).await?;

        let outcome = self
            .execute_nodes(&wf.nodes, &mut exec, &mut tracker, 0, None, false)
            .await;

        match outcome {
            Ok(NodeOutcome::Continue) => {
                exec.state = ExecutionState::Completed;
                exec.waiting_since = None;
                exec.updated_at = now_ms();
                self.store.save_execution(&exec).await?;
            }
            Ok(NodeOutcome::ParkedWaiting {
                signal,
                wake_at,
                waiting_since,
            }) => {
                exec.state = ExecutionState::Waiting;
                exec.waiting_for_signal = signal;
                exec.wake_at = wake_at;
                exec.waiting_since = waiting_since;
                exec.updated_at = now_ms();
                self.store.save_execution(&exec).await?;
            }
            Ok(NodeOutcome::Failed(reason)) => {
                self.fail_and_compensate(&mut exec, &wf, reason).await?;
            }
            Err(e) => {
                self.fail_and_compensate(&mut exec, &wf, e.to_string())
                    .await?;
            }
        }
        Ok(exec)
    }

    async fn fail_and_compensate(
        self: &Arc<Self>,
        exec: &mut WorkflowExecution,
        wf: &Workflow,
        reason: String,
    ) -> XResult<()> {
        exec.error = Some(reason.clone());
        exec.waiting_for_signal = None;
        exec.waiting_since = None;
        exec.wake_at = None;
        exec.state = if exec.cancelled {
            ExecutionState::Cancelled
        } else {
            ExecutionState::Failed
        };
        exec.updated_at = now_ms();
        self.store.save_execution(exec).await?;
        self.run_compensations(exec, wf, &reason, false).await
    }
}
