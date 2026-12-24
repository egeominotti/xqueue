//! Pivot-aware reverse saga compensation, stuck-compensation resume, and operator abandonment
//! matching xqueue `compensator.ts`, `compensationPass.ts`, and `rollbackControl.ts`.

use super::compensation_child::build_compensate_ctx;
use super::unwind_plan::{
    UnwindAction, build_unwind_records, comp_record_key, decide_unwind_action, index_comp_records,
    owes_outcome,
};
use super::WorkflowEngine;
use crate::dsl::Workflow;
use crate::store::{ExecutionState, RollbackStatus, WorkflowExecution};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::now_ms;

impl WorkflowEngine {
    /// Retry remaining reverse compensations for a `compensation-stuck` execution.
    pub async fn resume_compensation(
        self: &Arc<Self>,
        execution_id: &str,
    ) -> XResult<WorkflowExecution> {
        let lease_owner = self.mint_lease_owner();
        if !self.store.try_acquire_lease(execution_id, &lease_owner, 60_000).await? {
            return Err(XQueueError::Validation(format!(
                "Execution '{execution_id}' is currently leased by another runner"
            )));
        }
        let res = async {
            let mut exec = self
                .store
                .get_execution(execution_id)
                .await?
                .ok_or_else(|| XQueueError::NotFound(format!("Execution '{execution_id}' not found")))?;
            if exec.state != ExecutionState::CompensationStuck {
                return Err(XQueueError::Validation(format!(
                    "Execution '{execution_id}' is in state '{}', not 'compensation-stuck'",
                    exec.state.as_str()
                )));
            }
            let wf = self.resolve_workflow(&exec).ok_or_else(|| {
                XQueueError::NotFound(format!("Workflow '{}' not registered", exec.workflow_name))
            })?;
            let cur_hash = wf.definition_hash();
            if !exec.definition_hash.is_empty() && exec.definition_hash != cur_hash {
                return Err(XQueueError::Validation(format!(
                    "Workflow '{}' definition hash mismatch (stored={}, registered={})",
                    wf.name, exec.definition_hash, cur_hash
                )));
            }
            let reason = exec
                .error
                .clone()
                .unwrap_or_else(|| "compensation resumed".into());
            self.run_compensations(&mut exec, &wf, &reason, true).await?;
            Ok(exec)
        }
        .await;
        let _ = self.store.release_lease(execution_id, &lease_owner).await;
        res
    }

    /// Operator escape hatch (`compensator.ts:207-232`): record `compensation-skipped` for every
    /// unreached eligible step and finalize the run as `Failed`/`Cancelled` + `RollbackStatus::Stuck`.
    pub async fn abandon_compensation(
        self: &Arc<Self>,
        execution_id: &str,
        note: Option<String>,
    ) -> XResult<WorkflowExecution> {
        let lease_owner = self.mint_lease_owner();
        if !self.store.try_acquire_lease(execution_id, &lease_owner, 60_000).await? {
            return Err(XQueueError::Validation(format!(
                "Execution '{execution_id}' is currently leased by another runner"
            )));
        }
        let res = async {
            let mut exec = self
                .store
                .get_execution(execution_id)
                .await?
                .ok_or_else(|| XQueueError::NotFound(format!("Execution '{execution_id}' not found")))?;
            if exec.state != ExecutionState::CompensationStuck {
                return Err(XQueueError::Validation(format!(
                    "Execution '{execution_id}' is not in 'compensation-stuck' state"
                )));
            }
            let wf = self.resolve_workflow(&exec).ok_or_else(|| {
                XQueueError::NotFound(format!("Workflow '{}' not registered", exec.workflow_name))
            })?;
            let all_steps = self.store.get_steps(&exec.id).await?;
            let existing_comps = index_comp_records(&all_steps);
            let eligible = build_unwind_records(&exec, &all_steps, &wf);
            let skip_reason = "unwind abandoned by operator".to_string();

            for rec in &eligible {
                let comp_key = comp_record_key(&exec.id, &rec.step_name, rec.occurrence);
                if existing_comps.contains_key(&comp_key) || !owes_outcome(&wf, rec, None) {
                    continue;
                }
                self.record_comp_outcome(
                    &exec.id,
                    rec,
                    comp_key,
                    "compensation-skipped",
                    None,
                    Some(skip_reason.clone()),
                )
                .await?;
            }

            exec.state = if exec.cancelled {
                ExecutionState::Cancelled
            } else {
                ExecutionState::Failed
            };
            exec.rollback_status = Some(RollbackStatus::Stuck);
            if let Some(n) = note {
                exec.error = Some(n);
            }
            exec.updated_at = now_ms();
            self.store.save_execution(&exec).await?;
            Ok(exec)
        }
        .await;
        let _ = self.store.release_lease(execution_id, &lease_owner).await;
        res
    }

    pub(super) fn run_compensations<'a>(
        self: &'a Arc<Self>,
        exec: &'a mut WorkflowExecution,
        wf: &'a Workflow,
        failure_reason: &'a str,
        retry_failed: bool,
    ) -> Pin<Box<dyn Future<Output = XResult<()>> + Send + 'a>> {
        Box::pin(async move {
            let all_steps = self.store.get_steps(&exec.id).await?;
            let existing_comps = index_comp_records(&all_steps);
            let eligible = build_unwind_records(exec, &all_steps, wf);

            if eligible.is_empty() {
                exec.rollback_status = Some(RollbackStatus::NotApplicable);
                if !matches!(
                    exec.state,
                    ExecutionState::Failed | ExecutionState::Cancelled | ExecutionState::Completed
                ) {
                    exec.state = if exec.cancelled {
                        ExecutionState::Cancelled
                    } else {
                        ExecutionState::Failed
                    };
                }
                exec.updated_at = now_ms();
                self.store.save_execution(exec).await?;
                return Ok(());
            }

            exec.state = ExecutionState::Compensating;
            exec.updated_at = now_ms();
            self.store.save_execution(exec).await?;

            let mut halted_at: Option<String> = None;
            for rec in &eligible {
                let comp_key = comp_record_key(&exec.id, &rec.step_name, rec.occurrence);
                let existing = existing_comps.get(&comp_key);
                match decide_unwind_action(wf, rec, existing, halted_at.is_some(), retry_failed) {
                    UnwindAction::Stop => break,
                    UnwindAction::Skip => continue,
                    UnwindAction::HaltFailed => {
                        halted_at = Some(rec.step_name.clone());
                    }
                    UnwindAction::HaltVanished(err_msg) => {
                        self.record_comp_outcome(
                            &exec.id,
                            rec,
                            comp_key,
                            "compensation-failed",
                            None,
                            Some(err_msg.clone()),
                        )
                        .await?;
                        exec.error = Some(err_msg);
                        halted_at = Some(rec.step_name.clone());
                    }
                    UnwindAction::UnwindChild => {
                        match self.unwind_child(&exec.id, rec, retry_failed).await {
                            Ok(()) => {
                                self.record_comp_outcome(
                                    &exec.id,
                                    rec,
                                    comp_key,
                                    "compensated",
                                    Some(serde_json::json!({ "unwound": true })),
                                    None,
                                )
                                .await?;
                            }
                            Err(err_msg) => {
                                self.record_comp_outcome(
                                    &exec.id,
                                    rec,
                                    comp_key,
                                    "compensation-failed",
                                    None,
                                    Some(err_msg.clone()),
                                )
                                .await?;
                                exec.error = Some(err_msg);
                                halted_at = Some(rec.step_name.clone());
                            }
                        }
                    }
                    UnwindAction::Compensate { comp_fn, timeout_ms } => {
                        let cctx = build_compensate_ctx(exec, rec, &comp_key, failure_reason);
                        let res = match tokio::time::timeout(
                            std::time::Duration::from_millis(timeout_ms),
                            (comp_fn)(cctx),
                        )
                        .await
                        {
                            Ok(r) => r,
                            Err(_) => Err(format!(
                                "Compensation for '{}' timed out after {timeout_ms}ms",
                                rec.step_name
                            )),
                        };
                        match res {
                            Ok(val) => {
                                self.record_comp_outcome(
                                    &exec.id,
                                    rec,
                                    comp_key,
                                    "compensated",
                                    Some(val),
                                    None,
                                )
                                .await?;
                            }
                            Err(comp_err) => {
                                let msg = format!(
                                    "Compensation for '{}' failed: {comp_err} (original failure: {failure_reason})",
                                    rec.step_name
                                );
                                self.record_comp_outcome(
                                    &exec.id,
                                    rec,
                                    comp_key,
                                    "compensation-failed",
                                    None,
                                    Some(msg.clone()),
                                )
                                .await?;
                                exec.error = Some(msg);
                                halted_at = Some(rec.step_name.clone());
                            }
                        }
                    }
                }
            }

            if halted_at.is_some() {
                exec.state = ExecutionState::CompensationStuck;
                exec.rollback_status = Some(RollbackStatus::Stuck);
            } else {
                exec.state = if exec.cancelled {
                    ExecutionState::Cancelled
                } else {
                    ExecutionState::Failed
                };
                exec.rollback_status = Some(RollbackStatus::Completed);
            }
            exec.updated_at = now_ms();
            self.store.save_execution(exec).await?;
            Ok(())
        })
    }
}
