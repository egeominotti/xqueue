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
        let mut flat: Vec<FlattenedNode> = Vec::new();
        flatten_flow_node(root, None, &mut flat);

        match &self.transport {
            ClientTransport::Embedded(b) => {
                let mut inputs = Vec::with_capacity(flat.len());
                for item in flat {
                    let mut inp = item.opts.to_job_input(&item.name, &item.data)?;
                    inp.parent_id = item.parent_id;
                    inp.children_ids = item.children_ids;
                    inputs.push(AtomicFlowJobInput {
                        id: item.id,
                        queue: item.queue,
                        input: inp,
                    });
                }
                let jobs = b.push_flow(inputs).await?;
                Ok(jobs.into_iter().map(|j| j.id.to_string()).collect())
            }
            ClientTransport::Tcp(c) => {
                let wire_jobs: Vec<serde_json::Value> = flat
                    .into_iter()
                    .map(|item| {
                        let mut inp = item.opts.to_wire_map(&item.name, &item.data);
                        if let Some(ref pid) = item.parent_id {
                            inp.insert("parentId".into(), serde_json::json!(pid.to_string()));
                        }
                        if !item.children_ids.is_empty() {
                            let cids: Vec<String> =
                                item.children_ids.iter().map(ToString::to_string).collect();
                            inp.insert("childrenIds".into(), serde_json::json!(cids));
                        }
                        serde_json::json!({
                            "id": item.id.to_string(),
                            "queue": item.queue,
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
                            .filter_map(|j| {
                                j.get("id")
                                    .and_then(|s| s.as_str())
                                    .map(ToString::to_string)
                            })
                            .collect()
                    })
                    .unwrap_or_default())
            }
        }
    }
}

struct FlattenedNode {
    id: CompactJobId,
    queue: String,
    name: String,
    data: serde_json::Value,
    opts: AddJobOptions,
    parent_id: Option<CompactJobId>,
    children_ids: Vec<CompactJobId>,
}

fn flatten_flow_node(
    mut node: FlowNode,
    parent: Option<(&CompactJobId, &str)>,
    out: &mut Vec<FlattenedNode>,
) -> CompactJobId {
    let id = node
        .opts
        .job_id
        .as_deref()
        .map(CompactJobId::from_str_smart)
        .unwrap_or_else(generate_job_id);
    let mut child_ids = Vec::with_capacity(node.children.len());
    for child in std::mem::take(&mut node.children) {
        let cid = flatten_flow_node(child, Some((&id, node.queue_name.as_str())), out);
        let cid_s = cid.to_string();
        if !node.opts.depends_on.contains(&cid_s) {
            node.opts.depends_on.push(cid_s);
        }
        child_ids.push(cid);
    }
    let mut obj = match node.data {
        serde_json::Value::Object(m) => m,
        _ => serde_json::Map::new(),
    };
    if let Some((pid, pq)) = parent {
        obj.insert("__parentId".into(), serde_json::json!(pid.to_string()));
        obj.insert("__parentQueue".into(), serde_json::json!(pq));
    }
    if !child_ids.is_empty() {
        let cids: Vec<String> = child_ids.iter().map(ToString::to_string).collect();
        obj.insert("__childrenIds".into(), serde_json::json!(cids));
    }
    out.push(FlattenedNode {
        id: id.clone(),
        queue: node.queue_name,
        name: node.name,
        data: serde_json::Value::Object(obj),
        opts: node.opts,
        parent_id: parent.map(|(pid, _)| pid.clone()),
        children_ids: child_ids,
    });
    id
}
