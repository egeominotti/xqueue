//! Recursive nested-saga child sub-workflow compensation (`compensationChild.ts`)
//! and compensation step-record / context helpers.

use super::WorkflowEngine;
use crate::dsl::CompensateContext;
use crate::store::{ExecutionState, RollbackStatus, StepRecord, WorkflowExecution};
use std::sync::Arc;
use xqueue_core::error::XResult;
use xqueue_core::now_ms;

impl WorkflowEngine {
    /// Recursively unwind a child sub-workflow (`compensationChild.ts:44-170`), propagating
    /// committed-child errors, abandoned-child errors, live-child errors, and stuck children.
    pub(super) async fn unwind_child(
        self: &Arc<Self>,
        parent_id: &str,
        record: &StepRecord,
        retry_failed: bool,
    ) -> Result<(), String> {
        let Some(ref child_id) = record.child_execution_id else {
            return Err("sub-workflow record carries no child execution id".into());
        };
        if child_id == parent_id {
            return Err(format!(
                "sub-workflow record references its own execution \"{child_id}\""
            ));
        }

        let mut child = self
            .store
            .get_execution(child_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("child execution \"{child_id}\" not found"))?;

        let child_wf = self.resolve_workflow(&child).ok_or_else(|| {
            format!("child workflow \"{}\" is not registered", child.workflow_name)
        })?;

        if matches!(
            child.state,
            ExecutionState::Failed | ExecutionState::Cancelled
        ) && child.rollback_status == Some(RollbackStatus::Stuck)
        {
            return Err(format!(
                "child \"{}\" ({child_id}) has an explicitly abandoned rollback; \
                 it is terminal and cannot be resumed through an ancestor",
                child.workflow_name
            ));
        }

        if child.state.is_live() {
            return Err(format!(
                "child \"{}\" ({child_id}) is still {}; it cannot be rolled back until it stops",
                child.workflow_name,
                child.state.as_str()
            ));
        }

        let cur_hash = child_wf.definition_hash();
        if !child.definition_hash.is_empty() && child.definition_hash != cur_hash {
            return Err(format!(
                "child workflow \"{}\" definition hash mismatch (stored={}, registered={})",
                child_wf.name, child.definition_hash, cur_hash
            ));
        }

        if child.committed_at.is_some() {
            return Err(format!(
                "child \"{}\" ({child_id}) is committed past its pivot; nothing was rolled back",
                child.workflow_name
            ));
        }

        if matches!(
            child.state,
            ExecutionState::Failed | ExecutionState::Cancelled
        ) && matches!(
            child.rollback_status,
            Some(RollbackStatus::Completed | RollbackStatus::NotApplicable)
        ) {
            return Ok(());
        }

        let reason = child
            .error
            .clone()
            .unwrap_or_else(|| format!("parent execution '{parent_id}' rolling back"));
        self.run_compensations(&mut child, &child_wf, &reason, retry_failed)
            .await
            .map_err(|e| e.to_string())?;

        let settled = self
            .store
            .get_execution(child_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("child execution \"{child_id}\" disappeared during rollback"))?;

        if matches!(
            settled.state,
            ExecutionState::Failed | ExecutionState::Cancelled
        ) && settled.rollback_status == Some(RollbackStatus::Stuck)
        {
            return Err(format!(
                "child \"{}\" ({child_id}) has an explicitly abandoned rollback; \
                 it is terminal and cannot be resumed through an ancestor",
                settled.workflow_name
            ));
        }
        if settled.rollback_status == Some(RollbackStatus::Stuck)
            || settled.state == ExecutionState::CompensationStuck
        {
            return Err(format!(
                "child \"{}\" ({child_id}) parked mid-rollback",
                settled.workflow_name
            ));
        }
        if settled.rollback_status == Some(RollbackStatus::NotApplicable)
            && settled.committed_at.is_some()
        {
            return Err(format!(
                "child \"{}\" ({child_id}) is committed past its pivot; nothing was rolled back",
                settled.workflow_name
            ));
        }
        Ok(())
    }

    pub(super) async fn record_comp_outcome(
        &self,
        execution_id: &str,
        rec: &StepRecord,
        comp_key: String,
        status: &str,
        result: Option<serde_json::Value>,
        error: Option<String>,
    ) -> XResult<()> {
        self.store
            .record_step(
                execution_id,
                &StepRecord {
                    idempotency_key: comp_key,
                    step_name: rec.step_name.clone(),
                    occurrence: rec.occurrence,
                    direction: "compensate".into(),
                    status: status.into(),
                    result,
                    error,
                    completed_at: now_ms(),
                    compensatable: rec.compensatable,
                    child_execution_id: rec.child_execution_id.clone(),
                    loop_item: rec.loop_item.clone(),
                    loop_index: rec.loop_index,
                    started_at: None,
                    wake_at: None,
                },
            )
            .await
    }
}

pub(super) fn build_compensate_ctx(
    exec: &WorkflowExecution,
    rec: &StepRecord,
    comp_key: &str,
    failure_reason: &str,
) -> CompensateContext {
    let mut steps = exec.steps.clone();
    let step_result = rec.result.clone().unwrap_or(serde_json::Value::Null);
    steps.insert(rec.step_name.clone(), step_result.clone());
    if let Some(idx) = rec.loop_index {
        steps.insert("__index".into(), serde_json::json!(idx));
        if let Some(ref it) = rec.loop_item {
            steps.insert("__item".into(), it.clone());
        }
    }
    CompensateContext {
        execution_id: exec.id.clone(),
        step_name: rec.step_name.clone(),
        step_result,
        input: exec.input.clone(),
        steps,
        failure_reason: failure_reason.to_string(),
        idempotency_key: comp_key.to_string(),
        forward_idempotency_key: rec.idempotency_key.clone(),
        iteration: rec.loop_index,
        item: rec.loop_item.clone(),
    }
}
