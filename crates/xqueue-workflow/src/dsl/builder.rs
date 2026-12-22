//! Fluent durable `Workflow` builder and deterministic SHA-256 definition sealing.

use super::node::WorkflowNode;
use super::types::{BoxStepFuture, InputMapperFn, StepContext, StepHandlerFn, StepOptions};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;

pub const DEFAULT_FOREACH_MAX_ITERATIONS: usize = 1_000;

/// Fluent durable Workflow / Saga builder.
#[derive(Clone)]
pub struct Workflow {
    pub name: String,
    pub revision: String,
    pub nodes: Vec<WorkflowNode>,
    pub sealed: bool,
    pub definition_hash: Option<String>,
}

impl Workflow {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            revision: "1".into(),
            nodes: Vec::new(),
            sealed: false,
            definition_hash: None,
        }
    }

    pub fn with_revision(mut self, revision: impl Into<String>) -> Self {
        self.revision = revision.into();
        self
    }

    pub fn step<F>(mut self, name: impl Into<String>, handler: F, options: StepOptions) -> Self
    where
        F: Fn(StepContext) -> BoxStepFuture + Send + Sync + 'static,
    {
        self.nodes.push(WorkflowNode::Step {
            name: name.into(),
            handler: Arc::new(handler),
            options,
        });
        self
    }

    pub fn branch<F>(
        mut self,
        name: impl Into<String>,
        selector: F,
        paths: BTreeMap<String, Vec<WorkflowNode>>,
        default_path: Option<Vec<WorkflowNode>>,
    ) -> Self
    where
        F: Fn(&StepContext) -> String + Send + Sync + 'static,
    {
        self.nodes.push(WorkflowNode::Branch {
            name: name.into(),
            selector: Arc::new(selector),
            paths,
            default_path,
        });
        self
    }

    pub fn parallel(
        mut self,
        name: impl Into<String>,
        branches: Vec<(String, StepHandlerFn, StepOptions)>,
    ) -> Self {
        self.nodes.push(WorkflowNode::Parallel {
            name: name.into(),
            branches,
        });
        self
    }

    pub fn sub_workflow(
        mut self,
        name: impl Into<String>,
        workflow_name: impl Into<String>,
        input_mapper: Option<InputMapperFn>,
    ) -> Self {
        self.nodes.push(WorkflowNode::SubWorkflow {
            name: name.into(),
            workflow_name: workflow_name.into(),
            input_mapper,
        });
        self
    }

    pub fn wait_for(
        mut self,
        name: impl Into<String>,
        event_name: impl Into<String>,
        timeout_ms: Option<u64>,
    ) -> Self {
        self.nodes.push(WorkflowNode::WaitFor {
            name: name.into(),
            event_name: event_name.into(),
            timeout_ms,
        });
        self
    }

    pub fn do_until<F>(
        mut self,
        name: impl Into<String>,
        condition: F,
        max_iterations: usize,
        body: Vec<WorkflowNode>,
    ) -> Self
    where
        F: Fn(&StepContext) -> bool + Send + Sync + 'static,
    {
        self.nodes.push(WorkflowNode::DoUntil {
            name: name.into(),
            condition: Arc::new(condition),
            max_iterations: max_iterations.max(1),
            body,
        });
        self
    }

    pub fn do_while<F>(
        mut self,
        name: impl Into<String>,
        condition: F,
        max_iterations: usize,
        body: Vec<WorkflowNode>,
    ) -> Self
    where
        F: Fn(&StepContext) -> bool + Send + Sync + 'static,
    {
        self.nodes.push(WorkflowNode::DoWhile {
            name: name.into(),
            condition: Arc::new(condition),
            max_iterations: max_iterations.max(1),
            body,
        });
        self
    }

    pub fn for_each<F>(
        self,
        name: impl Into<String>,
        items: F,
        body: Vec<WorkflowNode>,
    ) -> Self
    where
        F: Fn(&StepContext) -> Vec<serde_json::Value> + Send + Sync + 'static,
    {
        self.for_each_with_max(name, items, DEFAULT_FOREACH_MAX_ITERATIONS, body)
    }

    pub fn for_each_with_max<F>(
        mut self,
        name: impl Into<String>,
        items: F,
        max_iterations: usize,
        body: Vec<WorkflowNode>,
    ) -> Self
    where
        F: Fn(&StepContext) -> Vec<serde_json::Value> + Send + Sync + 'static,
    {
        self.nodes.push(WorkflowNode::ForEach {
            name: name.into(),
            items: Arc::new(items),
            max_iterations: max_iterations.max(1),
            body,
        });
        self
    }

    /// Context transform node matching bunqueue `Workflow.map(name, transform)` (`mapRunner.ts:14-77`).
    pub fn map<F>(mut self, name: impl Into<String>, transform: F) -> Self
    where
        F: Fn(StepContext) -> BoxStepFuture + Send + Sync + 'static,
    {
        self.nodes.push(WorkflowNode::Map {
            name: name.into(),
            transform: Arc::new(transform),
        });
        self
    }

    /// Convenience helper for mapping an extracted array through an async element mapper.
    pub fn map_items<F, M>(self, name: impl Into<String>, items: F, mapper: M) -> Self
    where
        F: Fn(&StepContext) -> Vec<serde_json::Value> + Send + Sync + 'static,
        M: Fn(StepContext) -> BoxStepFuture + Send + Sync + 'static,
    {
        let items = Arc::new(items);
        let mapper = Arc::new(mapper);
        self.map(name, move |ctx| {
            let items = Arc::clone(&items);
            let mapper = Arc::clone(&mapper);
            Box::pin(async move {
                let list = (items)(&ctx);
                let mut out = Vec::with_capacity(list.len());
                for (idx, elem) in list.into_iter().enumerate() {
                    let mut sub = ctx.clone();
                    sub.iteration = idx;
                    sub.item = Some(elem);
                    out.push((mapper)(sub).await?);
                }
                Ok(serde_json::Value::Array(out))
            })
        })
    }

    pub fn sleep(mut self, name: impl Into<String>, duration_ms: u64) -> Self {
        self.nodes.push(WorkflowNode::Sleep {
            name: name.into(),
            duration_ms,
        });
        self
    }

    pub fn sleep_until(mut self, name: impl Into<String>, timestamp_ms: i64) -> Self {
        self.nodes.push(WorkflowNode::SleepUntil {
            name: name.into(),
            resolver: Arc::new(move |_| timestamp_ms),
            static_timestamp_ms: Some(timestamp_ms),
        });
        self
    }

    pub fn sleep_until_fn<F>(mut self, name: impl Into<String>, resolver: F) -> Self
    where
        F: Fn(&StepContext) -> i64 + Send + Sync + 'static,
    {
        self.nodes.push(WorkflowNode::SleepUntil {
            name: name.into(),
            resolver: Arc::new(resolver),
            static_timestamp_ms: None,
        });
        self
    }

    pub fn pivot(mut self, name: impl Into<String>) -> Self {
        self.nodes.push(WorkflowNode::Pivot { name: name.into() });
        self
    }

    /// Seal the workflow and compute its deterministic SHA-256 `definitionHash`.
    pub fn seal(mut self) -> Self {
        let desc = serde_json::json!({
            "name": self.name,
            "revision": self.revision,
            "nodes": self.nodes.iter().map(WorkflowNode::structural_descriptor).collect::<Vec<_>>(),
        });
        let raw = serde_json::to_vec(&desc).unwrap_or_default();
        let mut h = Sha256::new();
        h.update(&raw);
        self.definition_hash = Some(hex::encode(h.finalize()));
        self.sealed = true;
        self
    }

    pub fn definition_hash(&self) -> String {
        if let Some(ref h) = self.definition_hash {
            h.clone()
        } else {
            self.clone().seal().definition_hash.unwrap_or_default()
        }
    }
}
