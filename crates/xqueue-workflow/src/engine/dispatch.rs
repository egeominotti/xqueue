//! Recursive node dispatcher for all 12 Workflow DSL node variants.

use super::{ExecFrame, NodeOutcome, RunState, RunTracker, WorkflowEngine};
use crate::dsl::WorkflowNode;
use crate::store::WorkflowExecution;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use xqueue_core::error::XResult;

impl WorkflowEngine {
    pub(super) fn execute_nodes<'a>(
        self: &'a Arc<Self>,
        nodes: &'a [WorkflowNode],
        exec: &'a mut WorkflowExecution,
        tracker: &'a mut RunTracker,
        iteration: usize,
        item: Option<serde_json::Value>,
        in_loop: bool,
    ) -> Pin<Box<dyn Future<Output = XResult<NodeOutcome>> + Send + 'a>> {
        Box::pin(async move {
            let mut state = RunState { exec, tracker };
            let frame = ExecFrame {
                iteration,
                item,
                in_loop,
            };
            for node in nodes {
                let out = match node {
                    WorkflowNode::Pivot { name } => self.exec_pivot(name, &mut state).await?,
                    WorkflowNode::Step {
                        name,
                        handler,
                        options,
                    } => {
                        self.exec_step(name, handler, options, &mut state, &frame)
                            .await?
                    }
                    WorkflowNode::Branch {
                        name,
                        selector,
                        paths,
                        default_path,
                    } => {
                        self.exec_branch(
                            name,
                            selector,
                            paths,
                            default_path.as_deref(),
                            &mut state,
                            &frame,
                        )
                        .await?
                    }
                    WorkflowNode::Parallel { name, branches } => {
                        self.exec_parallel(name, branches, &mut state, &frame)
                            .await?
                    }
                    WorkflowNode::SubWorkflow {
                        name,
                        workflow_name,
                        input_mapper,
                    } => {
                        self.exec_sub_workflow(
                            name,
                            workflow_name,
                            input_mapper.as_ref(),
                            &mut state,
                            &frame,
                        )
                        .await?
                    }
                    WorkflowNode::WaitFor {
                        name,
                        event_name,
                        timeout_ms,
                    } => {
                        self.exec_wait_for(name, event_name, *timeout_ms, &mut state)
                            .await?
                    }
                    WorkflowNode::DoUntil {
                        name,
                        condition,
                        max_iterations,
                        body,
                    } => {
                        self.exec_do_until(name, condition, *max_iterations, body, &mut state, &frame)
                            .await?
                    }
                    WorkflowNode::DoWhile {
                        name,
                        condition,
                        max_iterations,
                        body,
                    } => {
                        self.exec_do_while(name, condition, *max_iterations, body, &mut state, &frame)
                            .await?
                    }
                    WorkflowNode::ForEach {
                        name,
                        items,
                        max_iterations,
                        body,
                    } => {
                        self.exec_for_each(name, items, *max_iterations, body, &mut state, &frame)
                            .await?
                    }
                    WorkflowNode::Map { name, transform } => {
                        self.exec_map(name, transform, &mut state, &frame).await?
                    }
                    WorkflowNode::Sleep { name, duration_ms } => {
                        self.exec_sleep(name, *duration_ms, &mut state).await?
                    }
                    WorkflowNode::SleepUntil { name, resolver, .. } => {
                        self.exec_sleep_until(name, resolver, &mut state, &frame)
                            .await?
                    }
                };
                if !matches!(out, NodeOutcome::Continue) {
                    return Ok(out);
                }
            }
            Ok(NodeOutcome::Continue)
        })
    }
}
