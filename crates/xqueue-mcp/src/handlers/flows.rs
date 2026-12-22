//! MCP handlers for the `flows` toolset (5 tools) matching `flowTools.ts` & `jobTools.ts`.

use super::{McpContext, arg_str, parse_add_opts, req_str};
use serde_json::{Map, Value, json};
use xqueue_client::{AddJobOptions, FlowNode, FlowProducer, Queue};
use xqueue_core::error::{XQueueError, XResult};

fn parse_flow_opts(m: &Map<String, Value>) -> XResult<AddJobOptions> {
    if let Some(raw_opts) = m.get("opts") {
        let obj = raw_opts
            .as_object()
            .ok_or_else(|| XQueueError::Validation("opts must be an object".into()))?;
        for forbidden in ["deduplication", "uniqueKey", "dedup", "tags", "durable"] {
            if obj.contains_key(forbidden) {
                return Err(XQueueError::Validation(format!(
                    "Option '{forbidden}' is not supported inside flow opts"
                )));
            }
        }
        return parse_add_opts(obj);
    }
    parse_add_opts(m)
}

fn req_queue_name(m: &Map<String, Value>) -> XResult<String> {
    arg_str(m, "queueName")
        .or_else(|| arg_str(m, "queue"))
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| XQueueError::Validation("Missing required argument 'queueName'".into()))
}

fn parse_flow_step(obj: &Map<String, Value>, default_name: &str) -> XResult<FlowNode> {
    Ok(FlowNode {
        name: arg_str(obj, "name").unwrap_or(default_name).to_string(),
        queue_name: req_queue_name(obj)?,
        data: obj.get("data").cloned().unwrap_or(Value::Null),
        opts: parse_flow_opts(obj)?,
        children: Vec::new(),
    })
}

fn parse_flow_node(m: &Map<String, Value>) -> XResult<FlowNode> {
    let children = match m.get("children").and_then(Value::as_array) {
        Some(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for c in arr {
                let obj = c
                    .as_object()
                    .ok_or_else(|| XQueueError::Validation("flow child must be an object".into()))?;
                out.push(parse_flow_node(obj)?);
            }
            out
        }
        None => Vec::new(),
    };
    let mut node = parse_flow_step(m, "flow-node")?;
    node.children = children;
    Ok(node)
}

impl McpContext {
    pub(super) async fn dispatch_flows(
        &self,
        name: &str,
        args: &Map<String, Value>,
    ) -> Option<XResult<Value>> {
        let res = match name {
            "bunqueue_add_flow" => async {
                let root = parse_flow_node(args)?;
                let ids = FlowProducer::new(self.transport.clone()).add(root).await?;
                Ok(json!({ "ids": ids, "jobIds": ids }))
            }
            .await,
            "bunqueue_add_flow_chain" => async {
                let steps = args
                    .get("steps")
                    .and_then(Value::as_array)
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| {
                        XQueueError::Validation("steps must be a non-empty array".into())
                    })?;
                let mut prev: Option<FlowNode> = None;
                for s in steps {
                    let obj = s
                        .as_object()
                        .ok_or_else(|| XQueueError::Validation("step must be an object".into()))?;
                    let mut node = parse_flow_step(obj, "step")?;
                    if let Some(child) = prev.take() {
                        node.children.push(child);
                    }
                    prev = Some(node);
                }
                let Some(root) = prev else {
                    return Ok(json!({ "ids": [], "jobIds": [] }));
                };
                let ids = FlowProducer::new(self.transport.clone()).add(root).await?;
                Ok(json!({ "ids": ids, "jobIds": ids }))
            }
            .await,
            "bunqueue_add_flow_bulk_then" => async {
                let parallel = args
                    .get("parallel")
                    .and_then(Value::as_array)
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| {
                        XQueueError::Validation("parallel must be a non-empty array".into())
                    })?;
                let final_obj = args
                    .get("final")
                    .and_then(Value::as_object)
                    .ok_or_else(|| XQueueError::Validation("final must be an object".into()))?;
                let mut children = Vec::with_capacity(parallel.len());
                for p in parallel {
                    let obj = p.as_object().ok_or_else(|| {
                        XQueueError::Validation("parallel item must be an object".into())
                    })?;
                    children.push(parse_flow_step(obj, "task")?);
                }
                let mut root = parse_flow_step(final_obj, "join")?;
                root.children = children;
                let ids = FlowProducer::new(self.transport.clone()).add(root).await?;
                Ok(json!({ "ids": ids, "jobIds": ids }))
            }
            .await,
            "bunqueue_get_flow" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let q = Queue::new("_", self.transport.clone());
                let job = q.get_job(id).await?;
                let children = q.get_children_values(id).await?;
                Ok(json!({ "job": job, "childrenValues": children }))
            }
            .await,
            "bunqueue_get_children_values" => async {
                let id = req_str(args, "parentJobId")
                    .or_else(|_| req_str(args, "jobId"))
                    .or_else(|_| req_str(args, "id"))?;
                let values = Queue::new("_", self.transport.clone())
                    .get_children_values(id)
                    .await?;
                Ok(json!({ "parentJobId": id, "children": values, "values": values }))
            }
            .await,
            _ => return None,
        };
        Some(res)
    }
}
