//! MCP handlers for the opt-in `workflows` toolset (3 tools, requires `BUNQUEUE_MCP_WORKFLOW_DB`).

use super::{McpContext, arg_str, arg_u64, req_str};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_workflow::{ExecutionState, WorkflowStore};

impl McpContext {
    pub(super) async fn dispatch_workflows(
        &self,
        name: &str,
        args: &serde_json::Map<String, serde_json::Value>,
    ) -> Option<XResult<serde_json::Value>> {
        let res = match name {
            "bunqueue_list_workflow_executions" => async {
                let store = self
                    .workflow_store
                    .as_ref()
                    .ok_or_else(|| XQueueError::Validation("Workflow DB not configured".into()))?;
                let wf = arg_str(args, "workflowName");
                let state = arg_str(args, "state").and_then(ExecutionState::from_str_opt);
                let limit = arg_u64(args, "limit").unwrap_or(50) as usize;
                let list = store.list_executions(wf, state, limit).await?;
                Ok(serde_json::json!({ "executions": list, "count": list.len() }))
            }
            .await,
            "bunqueue_get_workflow_execution" => async {
                let store = self
                    .workflow_store
                    .as_ref()
                    .ok_or_else(|| XQueueError::Validation("Workflow DB not configured".into()))?;
                let id = req_str(args, "executionId")?;
                let exec = store.get_execution(id).await?;
                let steps = store.get_steps(id).await?;
                Ok(serde_json::json!({ "execution": exec, "steps": steps }))
            }
            .await,
            "bunqueue_signal_workflow" => async {
                let store = self
                    .workflow_store
                    .as_ref()
                    .ok_or_else(|| XQueueError::Validation("Workflow DB not configured".into()))?;
                let id = req_str(args, "executionId")?;
                let ev = req_str(args, "event").or_else(|_| req_str(args, "eventName"))?;
                let payload = args.get("payload").cloned().unwrap_or(serde_json::Value::Null);
                store.save_signal(id, ev, &payload).await?;
                Ok(serde_json::json!({ "signaled": true, "executionId": id, "event": ev }))
            }
            .await,
            _ => return None,
        };
        Some(res)
    }
}
