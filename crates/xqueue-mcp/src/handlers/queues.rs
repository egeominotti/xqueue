//! MCP handlers for the `queues` toolset (12 tools + `bunqueue_get_queue_stats`).

use super::{McpContext, arg_i64, arg_str, arg_u64, req_str};
use serde_json::{Map, Value, json};
use xqueue_client::{ClientTransport, Queue};
use xqueue_core::JobState;
use xqueue_core::codec::job_to_json_value;
use xqueue_core::error::{XQueueError, XResult};

fn parse_optional_state(raw: Option<&str>) -> XResult<Option<JobState>> {
    match raw {
        None => Ok(None),
        Some(s) => match JobState::from_str_opt(s) {
            Some(st) if st != JobState::Unknown => Ok(Some(st)),
            _ => Err(XQueueError::Validation(format!("Invalid job state '{s}'"))),
        },
    }
}

impl McpContext {
    pub(super) async fn dispatch_queues(
        &self,
        name: &str,
        args: &Map<String, Value>,
    ) -> Option<XResult<Value>> {
        let res = match name {
            "bunqueue_list_queues" => {
                self.send_broker_cmd(json!({ "cmd": "ListQueues" })).await
            }
            "bunqueue_count_jobs" => async {
                let q = req_str(args, "queue")?;
                let c = Queue::new(q, self.transport.clone()).count().await?;
                Ok(json!({ "queue": q, "count": c }))
            }
            .await,
            "bunqueue_get_jobs" => self.handle_get_jobs(args).await,
            "bunqueue_list_jobs_page" => self.handle_list_jobs_page(args).await,
            "bunqueue_get_job_counts" | "bunqueue_get_queue_stats" => async {
                let q = req_str(args, "queue")?;
                let counts = Queue::new(q, self.transport.clone()).get_job_counts().await?;
                Ok(serde_json::to_value(counts).unwrap_or_default())
            }
            .await,
            "bunqueue_get_counts_per_priority" => async {
                let q = req_str(args, "queue")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        Ok(json!({ "queue": q, "counts": b.get_counts_per_priority(q).await? }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "GetCountsPerPriority", "queue": q }))
                            .await
                    }
                }
            }
            .await,
            "bunqueue_is_paused" => async {
                let q = req_str(args, "queue")?;
                let paused = Queue::new(q, self.transport.clone()).is_paused().await?;
                Ok(json!({ "queue": q, "paused": paused }))
            }
            .await,
            "bunqueue_pause_queue" => async {
                let q = req_str(args, "queue")?;
                Queue::new(q, self.transport.clone()).pause().await?;
                Ok(json!({ "success": true, "queue": q, "paused": true }))
            }
            .await,
            "bunqueue_resume_queue" => async {
                let q = req_str(args, "queue")?;
                Queue::new(q, self.transport.clone()).resume().await?;
                Ok(json!({ "success": true, "queue": q, "paused": false }))
            }
            .await,
            "bunqueue_drain_queue" => async {
                let q = req_str(args, "queue")?;
                let n = Queue::new(q, self.transport.clone()).drain().await?;
                Ok(json!({ "success": true, "queue": q, "removed": n }))
            }
            .await,
            "bunqueue_clean_queue" => self.handle_clean_queue(args).await,
            "bunqueue_obliterate_queue" => async {
                let q = req_str(args, "queue")?;
                let force = args.get("force").and_then(Value::as_bool).unwrap_or(true);
                Queue::new(q, self.transport.clone()).obliterate(force).await?;
                Ok(json!({ "success": true, "queue": q, "obliterated": true }))
            }
            .await,
            _ => return None,
        };
        Some(res)
    }

    async fn fetch_jobs_slice(
        &self,
        queue: &str,
        state: Option<JobState>,
        offset: usize,
        limit: usize,
    ) -> XResult<Vec<Value>> {
        match &self.transport {
            ClientTransport::Embedded(b) => Ok(b
                .get_jobs(queue, state.map(|s| vec![s]), offset, limit, true)
                .await?
                .iter()
                .map(job_to_json_value)
                .collect()),
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({
                    "cmd": "GetJobs",
                    "queue": queue,
                    "offset": offset,
                    "limit": limit
                });
                if let Some(st) = state {
                    cmd["state"] = json!(st.as_str());
                }
                let r = c.send(cmd).await?;
                Ok(r.get("jobs")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default())
            }
        }
    }

    async fn handle_get_jobs(&self, args: &Map<String, Value>) -> XResult<Value> {
        let q = req_str(args, "queue")?;
        let state = parse_optional_state(arg_str(args, "state"))?;
        let start = arg_u64(args, "start")
            .or_else(|| arg_u64(args, "offset"))
            .unwrap_or(0) as usize;
        let limit = if let Some(end) = arg_u64(args, "end") {
            (end as usize).saturating_sub(start).min(1000)
        } else {
            arg_u64(args, "limit").unwrap_or(20).clamp(1, 1000) as usize
        };
        let jobs = self.fetch_jobs_slice(q, state, start, limit).await?;
        Ok(json!({ "queue": q, "count": jobs.len(), "jobs": jobs }))
    }

    async fn handle_list_jobs_page(&self, args: &Map<String, Value>) -> XResult<Value> {
        let q = req_str(args, "queue")?;
        let state = parse_optional_state(arg_str(args, "state"))?;
        let offset = arg_u64(args, "offset").unwrap_or(0) as usize;
        let limit = arg_u64(args, "limit").unwrap_or(20);
        if !(1..=100).contains(&limit) {
            return Err(XQueueError::Validation(
                "limit must be between 1 and 100".into(),
            ));
        }
        let limit = limit as usize;
        let include_data = args
            .get("includeData")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mut raw = self.fetch_jobs_slice(q, state, offset, limit + 1).await?;
        let has_more = raw.len() > limit;
        raw.truncate(limit);
        if !include_data {
            for item in &mut raw {
                if let Some(obj) = item.as_object_mut() {
                    obj.remove("data");
                }
            }
        }
        let next_offset = if has_more { Some(offset + raw.len()) } else { None };
        Ok(json!({
            "queue": q,
            "state": state.map(JobState::as_str),
            "offset": offset,
            "limit": limit,
            "count": raw.len(),
            "hasMore": has_more,
            "nextOffset": next_offset,
            "projection": if include_data { "summary-with-data" } else { "summary" },
            "jobs": raw,
        }))
    }

    async fn handle_clean_queue(&self, args: &Map<String, Value>) -> XResult<Value> {
        let q = req_str(args, "queue")?;
        let grace = arg_i64(args, "graceMs")
            .or_else(|| arg_i64(args, "grace"))
            .unwrap_or(0);
        if grace < 0 {
            return Err(XQueueError::Validation("graceMs must be >= 0".into()));
        }
        let state = match arg_str(args, "state") {
            None => None,
            Some("completed") => Some(JobState::Completed),
            Some("failed") => Some(JobState::Failed),
            Some(other) => {
                return Err(XQueueError::Validation(format!(
                    "clean_queue state must be 'completed' or 'failed' (got '{other}')"
                )));
            }
        };
        let limit = arg_u64(args, "limit").map(|n| n as usize);
        let qh = Queue::new(q, self.transport.clone());
        let targets: &[JobState] = match state {
            Some(JobState::Completed) => &[JobState::Completed],
            Some(JobState::Failed) => &[JobState::Failed],
            _ => &[JobState::Completed, JobState::Failed],
        };
        let mut ids = Vec::new();
        for &st in targets {
            let rem = limit.map(|l| l.saturating_sub(ids.len()));
            if rem == Some(0) {
                break;
            }
            ids.extend(qh.clean(grace, Some(st), rem).await?);
        }
        Ok(json!({ "success": true, "queue": q, "count": ids.len(), "removed": ids.len(), "ids": ids }))
    }
}
