//! Queue lifecycle, counts, cleaning, promotion, cancellation, and job scheduler operations.

use super::Queue;
use crate::transport::ClientTransport;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, CronJob, JobCounts, JobState};

impl Queue {
    pub async fn get_job_counts(&self) -> XResult<JobCounts> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.get_job_counts(&self.name).await,
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "GetJobCounts", "queue": self.name }))
                    .await?;
                serde_json::from_value(r.get("counts").cloned().unwrap_or_default())
                    .map_err(|e| XQueueError::Internal(e.to_string()))
            }
        }
    }

    pub async fn count(&self) -> XResult<u64> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.count(&self.name).await,
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "Count", "queue": self.name }))
                    .await?;
                Ok(r.get("count").and_then(|v| v.as_u64()).unwrap_or(0))
            }
        }
    }

    pub async fn pause(&self) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.pause(&self.name).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "Pause", "queue": self.name })).await?;
                Ok(())
            }
        }
    }

    pub async fn resume(&self) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.resume(&self.name).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "Resume", "queue": self.name })).await?;
                Ok(())
            }
        }
    }

    pub async fn is_paused(&self) -> XResult<bool> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.is_paused(&self.name).await,
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "IsPaused", "queue": self.name }))
                    .await?;
                Ok(r.get("paused").and_then(|v| v.as_bool()).unwrap_or(false))
            }
        }
    }

    pub async fn drain(&self) -> XResult<usize> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.drain(&self.name).await,
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "Drain", "queue": self.name }))
                    .await?;
                Ok(r.get("count").and_then(|v| v.as_u64()).unwrap_or(0) as usize)
            }
        }
    }

    pub async fn obliterate(&self, force: bool) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.obliterate(&self.name, force, None).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "Obliterate", "queue": self.name, "force": force }))
                    .await?;
                Ok(())
            }
        }
    }

    pub async fn cancel(&self, id: &str) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.cancel(&CompactJobId::from_str_smart(id)).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "Cancel", "id": id })).await?;
                Ok(())
            }
        }
    }

    pub async fn promote(&self, id: &str) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.promote(&CompactJobId::from_str_smart(id)).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "Promote", "id": id })).await?;
                Ok(())
            }
        }
    }

    pub async fn promote_jobs(&self, count: Option<usize>) -> XResult<usize> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.promote_jobs(&self.name, count).await,
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({ "cmd": "PromoteJobs", "queue": self.name });
                if let Some(n) = count {
                    cmd["count"] = serde_json::json!(n);
                }
                let r = c.send(cmd).await?;
                Ok(r.get("count").and_then(|v| v.as_u64()).unwrap_or(0) as usize)
            }
        }
    }

    pub async fn clean(
        &self,
        grace_ms: i64,
        state: Option<JobState>,
        limit: Option<usize>,
    ) -> XResult<Vec<String>> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.clean(&self.name, grace_ms, state, limit).await,
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({ "cmd": "Clean", "queue": self.name, "grace": grace_ms });
                if let Some(st) = state {
                    cmd["state"] = serde_json::json!(st.as_str());
                }
                if let Some(l) = limit {
                    cmd["limit"] = serde_json::json!(l);
                }
                let r = c.send(cmd).await?;
                Ok(r.get("ids")
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|x| x.as_str().map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_default())
            }
        }
    }

    pub async fn upsert_job_scheduler(
        &self,
        name: &str,
        schedule: Option<String>,
        repeat_every: Option<i64>,
        job_name: &str,
        data: serde_json::Value,
        immediately: bool,
    ) -> XResult<serde_json::Value> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let data_mp = encode_js_safe_value(&json_to_rmpv(&data))?.into_boxed_slice();
                let cron = CronJob {
                    name: name.to_string(),
                    job_name: job_name.to_string(),
                    queue: self.name.clone(),
                    data_msgpack: data_mp,
                    schedule,
                    repeat_every,
                    priority: 0.0,
                    next_run: 0,
                    executions: 0,
                    max_limit: None,
                    timezone: None,
                    unique_key: None,
                    dedup: None,
                    skip_missed_on_restart: true,
                    skip_if_no_worker: false,
                    prevent_overlap: true,
                    job_options: None,
                    start_date: None,
                    end_date: None,
                    scheduler_key: Some(name.to_string()),
                };
                let saved = b.add_cron(cron, immediately).await?;
                Ok(serde_json::to_value(saved).unwrap_or_default())
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({
                    "cmd": "Cron",
                    "name": name,
                    "jobName": job_name,
                    "queue": self.name,
                    "data": data,
                    "immediately": immediately,
                    "schedulerKey": name,
                });
                if let Some(s) = schedule {
                    cmd["schedule"] = serde_json::json!(s);
                }
                if let Some(e) = repeat_every {
                    cmd["repeatEvery"] = serde_json::json!(e);
                }
                let r = c.send(cmd).await?;
                Ok(r.get("cron").cloned().unwrap_or_default())
            }
        }
    }
}
