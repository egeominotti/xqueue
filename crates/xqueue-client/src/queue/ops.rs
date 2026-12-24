//! Core job enqueueing, lookup, result waiting, and dependency child queries for `Queue`.

use super::{AddJobOptions, Queue};
use crate::transport::ClientTransport;
use std::collections::HashMap;
use xqueue_core::codec::job_to_json_value;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, JobState};

impl Queue {
    pub async fn add(
        &self,
        name: &str,
        data: serde_json::Value,
        opts: AddJobOptions,
    ) -> XResult<String> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let job = b.push(&self.name, opts.to_job_input(name, &data)?).await?;
                Ok(job.id.to_string())
            }
            ClientTransport::Tcp(c) => {
                let mut m = opts.to_wire_map(name, &data);
                m.insert("cmd".into(), serde_json::json!("PUSH"));
                m.insert("queue".into(), serde_json::json!(self.name));
                let r = c.send(serde_json::Value::Object(m)).await?;
                r.get("id")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string)
                    .ok_or_else(|| XQueueError::Internal("Missing id in PUSH reply".into()))
            }
        }
    }

    pub async fn add_bulk(
        &self,
        jobs: Vec<(String, serde_json::Value, AddJobOptions)>,
    ) -> XResult<Vec<String>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let mut inputs = Vec::with_capacity(jobs.len());
                for (name, data, opts) in jobs {
                    inputs.push(opts.to_job_input(&name, &data)?);
                }
                let ids = b.push_batch(&self.name, inputs).await?;
                Ok(ids.into_iter().map(|id| id.to_string()).collect())
            }
            ClientTransport::Tcp(c) => {
                let list: Vec<serde_json::Value> = jobs
                    .into_iter()
                    .map(|(name, data, opts)| {
                        let mut m = opts.to_wire_map(&name, &data);
                        if let Some(jid) = m.remove("jobId") {
                            m.insert("customId".into(), jid);
                        }
                        serde_json::Value::Object(m)
                    })
                    .collect();
                let r = c
                    .send(serde_json::json!({
                        "cmd": "PUSHB",
                        "queue": self.name,
                        "jobs": list,
                    }))
                    .await?;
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

    pub async fn get_job(&self, id: &str) -> XResult<Option<serde_json::Value>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let jid = CompactJobId::from_str_smart(id);
                Ok(b.get_job(&jid).await?.map(|j| job_to_json_value(&j)))
            }
            ClientTransport::Tcp(c) => {
                match c.send(serde_json::json!({ "cmd": "GetJob", "id": id })).await {
                    Ok(r) => Ok(r.get("job").cloned().filter(|v| !v.is_null())),
                    Err(XQueueError::NotFound(_)) => Ok(None),
                    Err(XQueueError::Validation(ref m))
                        if m.to_ascii_lowercase().contains("not found") =>
                    {
                        Ok(None)
                    }
                    Err(e) => Err(e),
                }
            }
        }
    }

    pub async fn get_job_state(&self, id: &str) -> XResult<JobState> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.get_state(&CompactJobId::from_str_smart(id)).await,
            ClientTransport::Tcp(c) => {
                let r = c.send(serde_json::json!({ "cmd": "GetState", "id": id })).await?;
                Ok(r.get("state")
                    .and_then(|v| v.as_str())
                    .and_then(JobState::from_str_opt)
                    .unwrap_or(JobState::Unknown))
            }
        }
    }

    pub async fn get_result(&self, id: &str) -> XResult<Option<serde_json::Value>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let res = b.get_result(&CompactJobId::from_str_smart(id)).await?;
                Ok(res.map(|bytes| xqueue_core::codec::msgpack_bytes_to_json(&bytes)))
            }
            ClientTransport::Tcp(c) => {
                let r = c.send(serde_json::json!({ "cmd": "GetResult", "id": id })).await?;
                Ok(r.get("result").cloned().filter(|v| !v.is_null()))
            }
        }
    }

    pub async fn wait_job(
        &self,
        id: &str,
        timeout_ms: u64,
    ) -> XResult<(bool, Option<serde_json::Value>)> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let (done, res) = b
                    .wait_job(&CompactJobId::from_str_smart(id), timeout_ms)
                    .await?;
                Ok((
                    done,
                    res.map(|bytes| xqueue_core::codec::msgpack_bytes_to_json(&bytes)),
                ))
            }
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({
                        "cmd": "WaitJob",
                        "id": id,
                        "timeout": timeout_ms,
                    }))
                    .await?;
                let done = r.get("completed").and_then(|v| v.as_bool()).unwrap_or(false);
                Ok((done, r.get("result").cloned()))
            }
        }
    }

    pub async fn get_children_values(&self, id: &str) -> XResult<HashMap<String, serde_json::Value>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.get_children_values(&CompactJobId::from_str_smart(id)).await
            }
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "GetChildrenValues", "id": id }))
                    .await?;
                Ok(serde_json::from_value(
                    r.pointer("/data/values").cloned().unwrap_or_else(|| serde_json::json!({})),
                )
                .unwrap_or_default())
            }
        }
    }

    pub async fn get_failed_children_values(&self, id: &str) -> XResult<HashMap<String, String>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.get_failed_children_values(&CompactJobId::from_str_smart(id))
                    .await
            }
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "GetFailedChildrenValues", "id": id }))
                    .await?;
                Ok(serde_json::from_value(
                    r.get("values").cloned().unwrap_or_else(|| serde_json::json!({})),
                )
                .unwrap_or_default())
            }
        }
    }
}
