//! All 12 durable Workflow DSL node variants and their structural hash descriptors.

use super::types::{
    BranchKeyFn, InputMapperFn, ItemsFn, PredicateFn, SleepUntilFn, StepHandlerFn, StepOptions,
};
use std::collections::BTreeMap;

/// All 12 durable Workflow DSL node types matching bunqueue v2.10.2 `Workflow`.
#[derive(Clone)]
pub enum WorkflowNode {
    Step {
        name: String,
        handler: StepHandlerFn,
        options: StepOptions,
    },
    Branch {
        name: String,
        selector: BranchKeyFn,
        paths: BTreeMap<String, Vec<WorkflowNode>>,
        default_path: Option<Vec<WorkflowNode>>,
    },
    Parallel {
        name: String,
        branches: Vec<(String, StepHandlerFn, StepOptions)>,
    },
    SubWorkflow {
        name: String,
        workflow_name: String,
        input_mapper: Option<InputMapperFn>,
    },
    WaitFor {
        name: String,
        event_name: String,
        timeout_ms: Option<u64>,
    },
    DoUntil {
        name: String,
        condition: PredicateFn,
        max_iterations: usize,
        body: Vec<WorkflowNode>,
    },
    DoWhile {
        name: String,
        condition: PredicateFn,
        max_iterations: usize,
        body: Vec<WorkflowNode>,
    },
    ForEach {
        name: String,
        items: ItemsFn,
        max_iterations: usize,
        body: Vec<WorkflowNode>,
    },
    /// Context transform node matching bunqueue `MapDefinition` (`stepTypes.ts:227-237`).
    Map {
        name: String,
        transform: StepHandlerFn,
    },
    Sleep {
        name: String,
        duration_ms: u64,
    },
    SleepUntil {
        name: String,
        resolver: SleepUntilFn,
        static_timestamp_ms: Option<i64>,
    },
    /// Irreversible saga pivot boundary: once committed, backward compensation is disabled.
    Pivot {
        name: String,
    },
}

impl WorkflowNode {
    pub(super) fn structural_descriptor(&self) -> serde_json::Value {
        match self {
            Self::Step { name, options, .. } => serde_json::json!({
                "kind": "step",
                "name": name,
                "retry": options.retry,
                "hasCompensate": options.compensate.is_some(),
            }),
            Self::Branch {
                name,
                paths,
                default_path,
                ..
            } => {
                let mut pm = serde_json::Map::new();
                for (k, nodes) in paths {
                    pm.insert(
                        k.clone(),
                        serde_json::Value::Array(
                            nodes.iter().map(Self::structural_descriptor).collect(),
                        ),
                    );
                }
                serde_json::json!({
                    "kind": "branch",
                    "name": name,
                    "paths": pm,
                    "hasDefault": default_path.is_some(),
                })
            }
            Self::Parallel { name, branches } => serde_json::json!({
                "kind": "parallel",
                "name": name,
                "branches": branches.iter().map(|(n, _, o)| serde_json::json!({
                    "name": n,
                    "hasCompensate": o.compensate.is_some(),
                })).collect::<Vec<_>>(),
            }),
            Self::SubWorkflow {
                name,
                workflow_name,
                ..
            } => serde_json::json!({
                "kind": "subWorkflow",
                "name": name,
                "workflowName": workflow_name,
            }),
            Self::WaitFor {
                name,
                event_name,
                timeout_ms,
            } => serde_json::json!({
                "kind": "waitFor",
                "name": name,
                "eventName": event_name,
                "timeoutMs": timeout_ms,
            }),
            Self::DoUntil {
                name,
                max_iterations,
                body,
                ..
            } => serde_json::json!({
                "kind": "doUntil",
                "name": name,
                "maxIterations": max_iterations,
                "body": body.iter().map(Self::structural_descriptor).collect::<Vec<_>>(),
            }),
            Self::DoWhile {
                name,
                max_iterations,
                body,
                ..
            } => serde_json::json!({
                "kind": "doWhile",
                "name": name,
                "maxIterations": max_iterations,
                "body": body.iter().map(Self::structural_descriptor).collect::<Vec<_>>(),
            }),
            Self::ForEach {
                name,
                max_iterations,
                body,
                ..
            } => serde_json::json!({
                "kind": "forEach",
                "name": name,
                "maxIterations": max_iterations,
                "body": body.iter().map(Self::structural_descriptor).collect::<Vec<_>>(),
            }),
            Self::Map { name, .. } => serde_json::json!({
                "kind": "map",
                "name": name,
            }),
            Self::Sleep { name, duration_ms } => serde_json::json!({
                "kind": "sleep",
                "name": name,
                "durationMs": duration_ms,
            }),
            Self::SleepUntil {
                name,
                static_timestamp_ms,
                ..
            } => serde_json::json!({
                "kind": "sleepUntil",
                "name": name,
                "timestampMs": static_timestamp_ms,
            }),
            Self::Pivot { name } => serde_json::json!({
                "kind": "pivot",
                "name": name,
            }),
        }
    }
}
