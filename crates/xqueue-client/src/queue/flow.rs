//! Atomic DAG `FlowProducer` (`PUSHF`) and tree flattening.

use super::AddJobOptions;
use crate::transport::ClientTransport;
use xqueue_core::error::XResult;
use xqueue_core::{AtomicFlowJobInput, CompactJobId, generate_job_id};

/// Flow tree node for `FlowProducer::add` (atomic `PUSHF` single-transaction DAG commit).
#[derive(Debug, Clone)]
pub struct FlowNode {
    pub name: String,
    pub queue_name: String,
    pub data: serde_json::Value,
    pub opts: AddJobOptions,
    pub children: Vec<FlowNode>,
}

/// Atomic DAG FlowProducer (`PUSHF`).
#[derive(Clone)]
pub struct FlowProducer {
    transport: ClientTransport,
}

impl FlowProducer {
    pub fn new(transport: ClientTransport) -> Self {
        Self { transport }
    }

    /// Atomically commit a nested flow tree in topological order (children before parents).
    pub async fn add(&self, root: FlowNode) -> XResult<Vec<String>> {
        let mut flat: Vec<(CompactJobId, String, String, serde_json::Value, AddJobOptions)> =
            Vec::new();
        flatten_flow_node(root, &mut flat);

        match &self.transport {
            ClientTransport::Embedded(b) => {
                let mut inputs = Vec::with_capacity(flat.len());
                for (id, queue, name, data, opts) in flat {
                    let inp = opts.to_job_input(&name, &data)?;
                    inputs.push(AtomicFlowJobInput { id, queue, input: inp });
                }
                let jobs = b.push_flow(inputs).await?;
                Ok(jobs.into_iter().map(|j| j.id.to_string()).collect())
            }
            ClientTransport::Tcp(c) => {
                let wire_jobs: Vec<serde_json::Value> = flat
                    .into_iter()
                    .map(|(id, queue, name, data, opts)| {
                        let inp = opts.to_wire_map(&name, &data);
                        serde_json::json!({
                            "id": id.to_string(),
                            "queue": queue,
                            "input": serde_json::Value::Object(inp),
                        })
                    })
                    .collect();
                let r = c
                    .send(serde_json::json!({ "cmd": "PUSHF", "jobs": wire_jobs }))
                    .await?;
                Ok(r.pointer("/data/jobs")
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|j| j.get("id").and_then(|s| s.as_str()).map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_default())
            }
        }
    }
}

fn flatten_flow_node(
    mut node: FlowNode,
    out: &mut Vec<(CompactJobId, String, String, serde_json::Value, AddJobOptions)>,
) -> CompactJobId {
    let mut child_ids = Vec::with_capacity(node.children.len());
    for child in std::mem::take(&mut node.children) {
        child_ids.push(flatten_flow_node(child, out).to_string());
    }
    let id = node
        .opts
        .job_id
        .as_deref()
        .map(CompactJobId::from_str_smart)
        .unwrap_or_else(generate_job_id);
    for cid in child_ids {
        if !node.opts.depends_on.contains(&cid) {
            node.opts.depends_on.push(cid);
        }
    }
    out.push((id.clone(), node.queue_name, node.name, node.data, node.opts));
    id
}
