//! MCP handlers for the `job-control` toolset (7 tools).

use super::{McpContext, arg_str, req_str};
use xqueue_client::{ClientTransport, Queue};
use xqueue_core::CompactJobId;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::error::XResult;

impl McpContext {
    pub(super) async fn dispatch_job_control(
        &self,
        name: &str,
        args: &serde_json::Map<String, serde_json::Value>,
    ) -> Option<XResult<serde_json::Value>> {
        let res = match name {
            "bunqueue_cancel_job" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                Queue::new("_", self.transport.clone()).cancel(id).await?;
                Ok(serde_json::json!({ "cancelled": true, "jobId": id }))
            }
            .await,
            "bunqueue_discard_job" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        b.discard(&CompactJobId::from_str_smart(id), arg_str(args, "token"))
                            .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "Discard", "id": id, "token": arg_str(args, "token") }))
                            .await?;
                    }
                }
                Ok(serde_json::json!({ "discarded": true }))
            }
            .await,
            "bunqueue_promote_job" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                Queue::new("_", self.transport.clone()).promote(id).await?;
                Ok(serde_json::json!({ "promoted": true }))
            }
            .await,
            "bunqueue_update_job_data" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let data = args.get("data").cloned().unwrap_or(serde_json::Value::Null);
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let mp = encode_js_safe_value(&json_to_rmpv(&data))?.into_boxed_slice();
                        b.update_job_data(&CompactJobId::from_str_smart(id), mp)
                            .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "Update", "id": id, "data": data }))
                            .await?;
                    }
                }
                Ok(serde_json::json!({ "updated": true }))
            }
            .await,
            "bunqueue_change_job_priority" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let prio = args.get("priority").and_then(|v| v.as_f64()).unwrap_or(0.0);
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        b.change_priority(&CompactJobId::from_str_smart(id), prio, None)
                            .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "ChangePriority", "id": id, "priority": prio }))
                            .await?;
                    }
                }
                Ok(serde_json::json!({ "updated": true }))
            }
            .await,
            "bunqueue_move_to_delayed" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let delay = args.get("delay").and_then(|v| v.as_i64()).unwrap_or(1_000);
                let tok = arg_str(args, "token");
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        b.move_to_delayed(
                            &CompactJobId::from_str_smart(id),
                            delay,
                            tok,
                            None,
                            false,
                        )
                        .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "MoveToDelayed", "id": id, "delay": delay, "token": tok }))
                            .await?;
                    }
                }
                Ok(serde_json::json!({ "moved": true }))
            }
            .await,
            "bunqueue_change_delay" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let delay = args.get("delay").and_then(|v| v.as_i64()).unwrap_or(0);
                let tok = arg_str(args, "token");
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        b.change_delay(&CompactJobId::from_str_smart(id), delay, tok)
                            .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "ChangeDelay", "id": id, "delay": delay, "token": tok }))
                            .await?;
                    }
                }
                Ok(serde_json::json!({ "updated": true }))
            }
            .await,
            _ => return None,
        };
        Some(res)
    }
}
