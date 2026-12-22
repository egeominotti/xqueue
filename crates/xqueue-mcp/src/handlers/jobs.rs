//! MCP handlers for the `jobs` toolset (13 tools).

use super::{McpContext, arg_str, arg_u64, parse_add_opts, req_str};
use xqueue_client::{ClientTransport, Queue};
use xqueue_core::CompactJobId;
use xqueue_core::codec::job_to_json_value;
use xqueue_core::error::{XQueueError, XResult};

impl McpContext {
    pub(super) async fn dispatch_jobs(
        &self,
        name: &str,
        args: &serde_json::Map<String, serde_json::Value>,
    ) -> Option<XResult<serde_json::Value>> {
        let res = match name {
            "bunqueue_add_job" => self.handle_add_job(args).await,
            "bunqueue_add_jobs_bulk" => self.handle_add_jobs_bulk(args).await,
            "bunqueue_get_job" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let job = Queue::new("_", self.transport.clone()).get_job(id).await?;
                Ok(serde_json::json!({ "job": job }))
            }
            .await,
            "bunqueue_get_job_state" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let state = Queue::new("_", self.transport.clone())
                    .get_job_state(id)
                    .await?;
                Ok(serde_json::json!({ "jobId": id, "state": state.as_str() }))
            }
            .await,
            "bunqueue_get_job_result" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let result = Queue::new("_", self.transport.clone())
                    .get_result(id)
                    .await?;
                Ok(serde_json::json!({ "jobId": id, "result": result }))
            }
            .await,
            "bunqueue_get_job_by_custom_id" => async {
                let cid = req_str(args, "customId")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => Ok(serde_json::json!({
                        "job": b.get_job_by_custom_id(cid).await?.map(|j| job_to_json_value(&j))
                    })),
                    ClientTransport::Tcp(c) => {
                        let r = c
                            .send(serde_json::json!({ "cmd": "GetJobByCustomId", "customId": cid }))
                            .await?;
                        Ok(serde_json::json!({ "job": r.get("job") }))
                    }
                }
            }
            .await,
            "bunqueue_wait_for_job" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let timeout = arg_u64(args, "timeoutMs")
                    .or_else(|| arg_u64(args, "timeout"))
                    .unwrap_or(30_000);
                let (completed, result) = Queue::new("_", self.transport.clone())
                    .wait_job(id, timeout)
                    .await?;
                Ok(serde_json::json!({ "jobId": id, "completed": completed, "result": result }))
            }
            .await,
            "bunqueue_observe_job" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let q = Queue::new("_", self.transport.clone());
                let job = q.get_job(id).await?;
                let state = q.get_job_state(id).await?;
                let result = q.get_result(id).await?;
                Ok(serde_json::json!({
                    "jobId": id,
                    "state": state.as_str(),
                    "job": job,
                    "result": result,
                    "suggestedTools": ["bunqueue_get_job_logs", "bunqueue_get_dlq"],
                }))
            }
            .await,
            "bunqueue_get_progress" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let (p, m) = b.get_progress(&CompactJobId::from_str_smart(id)).await?;
                        Ok(serde_json::json!({ "jobId": id, "progress": p, "message": m }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "GetProgress", "id": id }))
                            .await
                    }
                }
            }
            .await,
            "bunqueue_update_progress" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let progress = arg_u64(args, "progress").unwrap_or(0).min(100) as u8;
                let msg = arg_str(args, "message").map(ToString::to_string);
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        b.update_progress(&CompactJobId::from_str_smart(id), progress, msg)
                            .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "Progress", "id": id, "progress": progress, "message": msg }))
                            .await?;
                    }
                }
                Ok(serde_json::json!({ "success": true, "updated": true, "jobId": id, "progress": progress }))
            }
            .await,
            "bunqueue_get_job_logs" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let (logs, count) = b
                            .get_logs(&CompactJobId::from_str_smart(id), None, None, true)
                            .await?;
                        Ok(serde_json::json!({ "jobId": id, "logs": logs, "count": count }))
                    }
                    ClientTransport::Tcp(c) => {
                        let r = c
                            .send(serde_json::json!({ "cmd": "GetLogs", "id": id }))
                            .await?;
                        Ok(r.get("data").cloned().unwrap_or(r))
                    }
                }
            }
            .await,
            "bunqueue_add_job_log" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let msg = req_str(args, "message")?;
                let lvl = arg_str(args, "level").unwrap_or("info");
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        b.add_log(
                            &CompactJobId::from_str_smart(id),
                            msg.into(),
                            lvl.into(),
                            None,
                        )
                        .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(serde_json::json!({ "cmd": "AddLog", "id": id, "message": msg, "level": lvl }))
                            .await?;
                    }
                }
                Ok(serde_json::json!({ "success": true, "added": true, "jobId": id }))
            }
            .await,
            "bunqueue_clear_job_logs" => async {
                let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
                let keep_logs = arg_u64(args, "keepLogs").map(|n| n as usize);
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        b.clear_logs(&CompactJobId::from_str_smart(id), keep_logs)
                            .await?;
                    }
                    ClientTransport::Tcp(c) => {
                        let mut cmd = serde_json::json!({ "cmd": "ClearLogs", "id": id });
                        if let Some(k) = keep_logs {
                            cmd["keepLogs"] = serde_json::json!(k);
                        }
                        c.send(cmd).await?;
                    }
                }
                Ok(serde_json::json!({ "success": true, "cleared": true, "jobId": id }))
            }
            .await,
            _ => return None,
        };
        Some(res)
    }

    async fn handle_add_job(
        &self,
        args: &serde_json::Map<String, serde_json::Value>,
    ) -> XResult<serde_json::Value> {
        let queue = req_str(args, "queue")?;
        let job_name = arg_str(args, "name").unwrap_or("default");
        let data = args.get("data").cloned().unwrap_or(serde_json::Value::Null);
        let opts = parse_add_opts(args)?;
        let id = Queue::new(queue, self.transport.clone())
            .add(job_name, data, opts)
            .await?;
        Ok(serde_json::json!({ "jobId": id, "queue": queue }))
    }

    async fn handle_add_jobs_bulk(
        &self,
        args: &serde_json::Map<String, serde_json::Value>,
    ) -> XResult<serde_json::Value> {
        let queue = req_str(args, "queue")?;
        let raw_jobs = args
            .get("jobs")
            .and_then(|v| v.as_array())
            .ok_or_else(|| XQueueError::Validation("jobs must be an array".into()))?;
        let mut list = Vec::with_capacity(raw_jobs.len());
        for item in raw_jobs {
            let obj = item
                .as_object()
                .ok_or_else(|| XQueueError::Validation("each job must be an object".into()))?;
            let jn = arg_str(obj, "name").unwrap_or("default").to_string();
            let data = obj.get("data").cloned().unwrap_or(serde_json::Value::Null);
            list.push((jn, data, parse_add_opts(obj)?));
        }
        let ids = Queue::new(queue, self.transport.clone())
            .add_bulk(list)
            .await?;
        Ok(serde_json::json!({ "ids": ids, "count": ids.len() }))
    }
}
