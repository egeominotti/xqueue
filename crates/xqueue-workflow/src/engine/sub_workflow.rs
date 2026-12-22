//! Durable child sub-workflow execution with pre-start child claim and `sub:<name>` journaling.

use super::{ExecFrame, NodeOutcome, RunState, WorkflowEngine, completed_step_record};
use crate::dsl::InputMapperFn;
use crate::store::{ExecutionState, StepRecord};
use std::sync::Arc;
use xqueue_core::error::XResult;
use xqueue_core::now_ms;

impl WorkflowEngine {
    pub(super) async fn exec_sub_workflow(
        self: &Arc<Self>,
        name: &str,
        workflow_name: &str,
        input_mapper: Option<&InputMapperFn>,
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let rec_name = if name.starts_with("sub:") {
            name.to_string()
        } else {
            format!("sub:{name}")
        };
        let key = format!("{}:{rec_name}#{occ}:forward", state.exec.id);
        let prev = self.store.get_step_by_key(&state.exec.id, &key).await?;
        if let Some(ref p) = prev {
            if p.status == "completed" {
                let val = p.result.clone().unwrap_or(serde_json::Value::Null);
                state.exec.steps.insert(name.to_string(), val.clone());
                state.exec.steps.insert(rec_name, val);
                return Ok(NodeOutcome::Continue);
            }
        }

        let dec_key = format!("subWorkflow:{name}#{occ}:input");
        let child_in = if let Some(saved) = state.exec.decisions.get(&dec_key) {
            saved.clone()
        } else {
            let sctx = state.step_context(frame.iteration, frame.item.clone(), key.clone());
            let v = input_mapper
                .map(|f| (f)(&sctx))
                .unwrap_or_else(|| state.exec.input.clone());
            state.exec.decisions.insert(dec_key, v.clone());
            state.exec.updated_at = now_ms();
            self.store.save_execution(state.exec).await?;
            v
        };

        let child_id = if let Some(cid) = prev.and_then(|p| p.child_execution_id) {
            cid
        } else {
            let created = self
                .create_execution(workflow_name, child_in, Some(state.exec.id.clone()))
                .await?;
            let claimed = StepRecord {
                idempotency_key: key.clone(),
                step_name: rec_name.clone(),
                occurrence: occ,
                direction: "forward".into(),
                status: "running".into(),
                result: None,
                error: None,
                completed_at: now_ms(),
                compensatable: true,
                child_execution_id: Some(created.id.clone()),
                loop_item: None,
                loop_index: None,
                started_at: Some(now_ms()),
                wake_at: None,
            };
            self.store.record_step(&state.exec.id, &claimed).await?;
            created.id
        };

        let child_exec = self.drive_execution(&child_id).await?;
        if child_exec.state != ExecutionState::Completed {
            let err = child_exec.error.unwrap_or_else(|| {
                format!(
                    "Sub-workflow '{workflow_name}' ended in state '{}'",
                    child_exec.state.as_str()
                )
            });
            let failed_rec = StepRecord {
                idempotency_key: key,
                step_name: rec_name,
                occurrence: occ,
                direction: "forward".into(),
                status: "failed".into(),
                result: None,
                error: Some(err.clone()),
                completed_at: now_ms(),
                compensatable: true,
                child_execution_id: Some(child_exec.id),
                loop_item: None,
                loop_index: None,
                started_at: None,
                wake_at: None,
            };
            self.store.record_step(&state.exec.id, &failed_rec).await?;
            return Ok(NodeOutcome::Failed(err));
        }

        let val = serde_json::json!({
            "executionId": child_exec.id,
            "steps": child_exec.steps,
        });
        let mut rec = completed_step_record(
            key,
            rec_name.clone(),
            occ,
            "forward",
            val.clone(),
            true,
        );
        rec.child_execution_id = Some(child_exec.id);
        self.store.record_step(&state.exec.id, &rec).await?;
        state.exec.steps.insert(name.to_string(), val.clone());
        state.exec.steps.insert(rec_name, val);
        state.exec.updated_at = now_ms();
        self.store.save_execution(state.exec).await?;
        Ok(NodeOutcome::Continue)
    }
}
