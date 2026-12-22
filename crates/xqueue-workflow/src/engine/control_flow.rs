//! Branch and durable-decision loop node execution (`Branch`, `DoUntil`, `DoWhile`, `ForEach`).

use super::{ExecFrame, NodeOutcome, RunState, WorkflowEngine};
use crate::dsl::{BranchKeyFn, ItemsFn, PredicateFn, WorkflowNode};
use std::collections::BTreeMap;
use std::sync::Arc;
use xqueue_core::error::XResult;
use xqueue_core::now_ms;

impl WorkflowEngine {
    pub(super) async fn exec_branch(
        self: &Arc<Self>,
        name: &str,
        selector: &BranchKeyFn,
        paths: &BTreeMap<String, Vec<WorkflowNode>>,
        default_path: Option<&[WorkflowNode]>,
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let dec_key = format!("branch:{name}#{occ}");
        let chosen = if let Some(prev) = state.exec.decisions.get(&dec_key).and_then(|v| v.as_str())
        {
            prev.to_string()
        } else {
            let sctx = state.step_context(frame.iteration, frame.item.clone(), String::new());
            let k = (selector)(&sctx);
            state
                .exec
                .decisions
                .insert(dec_key, serde_json::json!(k));
            state.exec.updated_at = now_ms();
            self.store.save_execution(state.exec).await?;
            k
        };
        let Some(sub_nodes) = paths.get(&chosen).map(Vec::as_slice).or(default_path) else {
            return Ok(NodeOutcome::Failed(format!(
                "Branch '{name}' resolved unknown path \"{chosen}\""
            )));
        };
        self.execute_nodes(
            sub_nodes,
            state.exec,
            state.tracker,
            frame.iteration,
            frame.item.clone(),
            frame.in_loop,
        )
        .await
    }

    pub(super) async fn exec_do_until(
        self: &Arc<Self>,
        name: &str,
        condition: &PredicateFn,
        max_iterations: usize,
        body: &[WorkflowNode],
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let mut iter = 0usize;
        loop {
            if iter >= max_iterations {
                return Ok(NodeOutcome::Failed(format!(
                    "doUntil exceeded maxIterations ({max_iterations})"
                )));
            }
            let out = self
                .execute_nodes(body, state.exec, state.tracker, iter, frame.item.clone(), true)
                .await?;
            if !matches!(out, NodeOutcome::Continue) {
                return Ok(out);
            }
            iter += 1;
            let dec_key = format!("doUntil:{name}#{occ}:{iter}");
            let should_stop =
                if let Some(b) = state.exec.decisions.get(&dec_key).and_then(|v| v.as_bool()) {
                    b
                } else {
                    let sctx = state.step_context(iter, frame.item.clone(), String::new());
                    let res = (condition)(&sctx);
                    state.exec.decisions.insert(dec_key, serde_json::json!(res));
                    state.exec.updated_at = now_ms();
                    self.store.save_execution(state.exec).await?;
                    res
                };
            if should_stop {
                state
                    .exec
                    .steps
                    .insert(name.to_string(), serde_json::json!({ "iterations": iter }));
                break;
            }
        }
        Ok(NodeOutcome::Continue)
    }

    pub(super) async fn exec_do_while(
        self: &Arc<Self>,
        name: &str,
        condition: &PredicateFn,
        max_iterations: usize,
        body: &[WorkflowNode],
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let mut iter = 0usize;
        loop {
            let dec_key = format!("doWhile:{name}#{occ}:{iter}");
            let should_continue =
                if let Some(b) = state.exec.decisions.get(&dec_key).and_then(|v| v.as_bool()) {
                    b
                } else {
                    let sctx = state.step_context(iter, frame.item.clone(), String::new());
                    let res = (condition)(&sctx);
                    state.exec.decisions.insert(dec_key, serde_json::json!(res));
                    state.exec.updated_at = now_ms();
                    self.store.save_execution(state.exec).await?;
                    res
                };
            if !should_continue {
                state
                    .exec
                    .steps
                    .insert(name.to_string(), serde_json::json!({ "iterations": iter }));
                break;
            }
            if iter >= max_iterations {
                return Ok(NodeOutcome::Failed(format!(
                    "doWhile exceeded maxIterations ({max_iterations})"
                )));
            }
            let out = self
                .execute_nodes(body, state.exec, state.tracker, iter, frame.item.clone(), true)
                .await?;
            if !matches!(out, NodeOutcome::Continue) {
                return Ok(out);
            }
            iter += 1;
        }
        Ok(NodeOutcome::Continue)
    }

    pub(super) async fn exec_for_each(
        self: &Arc<Self>,
        name: &str,
        items: &ItemsFn,
        max_iterations: usize,
        body: &[WorkflowNode],
        state: &mut RunState<'_>,
        frame: &ExecFrame,
    ) -> XResult<NodeOutcome> {
        let _ = state.tracker.next_node_idx();
        let occ = state.tracker.next_occ(name);
        let dec_key = format!("forEach:{name}#{occ}:items");
        let list = if let Some(arr) = state.exec.decisions.get(&dec_key).and_then(|v| v.as_array())
        {
            arr.clone()
        } else {
            let sctx = state.step_context(frame.iteration, frame.item.clone(), String::new());
            let evaluated = (items)(&sctx);
            state
                .exec
                .decisions
                .insert(dec_key, serde_json::Value::Array(evaluated.clone()));
            state.exec.updated_at = now_ms();
            self.store.save_execution(state.exec).await?;
            evaluated
        };

        if list.len() > max_iterations {
            return Ok(NodeOutcome::Failed(format!(
                "forEach items ({}) exceeds maxIterations ({max_iterations})",
                list.len()
            )));
        }
        let count = list.len();
        for (idx, elem) in list.into_iter().enumerate() {
            let out = self
                .execute_nodes(body, state.exec, state.tracker, idx, Some(elem), true)
                .await?;
            if !matches!(out, NodeOutcome::Continue) {
                return Ok(out);
            }
        }
        state
            .exec
            .steps
            .insert(name.to_string(), serde_json::json!({ "count": count }));
        Ok(NodeOutcome::Continue)
    }
}
