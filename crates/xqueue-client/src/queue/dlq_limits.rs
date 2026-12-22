//! Dead-letter queue, rate limits, concurrency, stall config, and group limits for `Queue`.

use super::Queue;
use crate::transport::ClientTransport;
use xqueue_core::codec::dlq_entry_to_json_value;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, DlqConfig, DlqEntry, DlqStats, GroupRateLimit, StallConfig};

impl Queue {
    pub async fn get_dlq(&self, count: Option<usize>) -> XResult<Vec<serde_json::Value>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let list: Vec<DlqEntry> = b.get_dlq(&self.name, count, None).await?;
                Ok(list.iter().map(dlq_entry_to_json_value).collect())
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({ "cmd": "Dlq", "queue": self.name });
                if let Some(n) = count {
                    cmd["count"] = serde_json::json!(n);
                }
                let r = c.send(cmd).await?;
                Ok(r.get("entries")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default())
            }
        }
    }

    pub async fn get_dlq_stats(&self) -> XResult<DlqStats> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.get_dlq_stats(&self.name).await,
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "GetDlqStats", "queue": self.name }))
                    .await?;
                serde_json::from_value(r.pointer("/data/stats").cloned().unwrap_or_default())
                    .map_err(|e| XQueueError::Internal(e.to_string()))
            }
        }
    }

    pub async fn retry_dlq(&self, job_id: Option<&str>, count: Option<usize>) -> XResult<usize> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let jid = job_id.map(CompactJobId::from_str_smart);
                b.retry_dlq(&self.name, jid.as_ref(), count, None).await
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({ "cmd": "RetryDlq", "queue": self.name });
                if let Some(id) = job_id {
                    cmd["jobId"] = serde_json::json!(id);
                }
                if let Some(n) = count {
                    cmd["count"] = serde_json::json!(n);
                }
                let r = c.send(cmd).await?;
                Ok(r.get("count").and_then(|v| v.as_u64()).unwrap_or(0) as usize)
            }
        }
    }

    pub async fn purge_dlq(&self) -> XResult<usize> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.purge_dlq(&self.name).await,
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "PurgeDlq", "queue": self.name }))
                    .await?;
                Ok(r.get("count").and_then(|v| v.as_u64()).unwrap_or(0) as usize)
            }
        }
    }

    pub async fn set_rate_limit(&self, limit: u64, duration_ms: Option<i64>) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.set_rate_limit(&self.name, limit, duration_ms, None).await,
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({ "cmd": "RateLimit", "queue": self.name, "limit": limit });
                if let Some(d) = duration_ms {
                    cmd["duration"] = serde_json::json!(d);
                }
                c.send(cmd).await?;
                Ok(())
            }
        }
    }

    pub async fn set_concurrency(&self, limit: usize) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.set_concurrency(&self.name, limit, None).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "SetConcurrency", "queue": self.name, "limit": limit }))
                    .await?;
                Ok(())
            }
        }
    }

    pub async fn set_stall_config(&self, config: StallConfig) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.set_stall_config(&self.name, config).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "SetStallConfig", "queue": self.name, "config": config }))
                    .await?;
                Ok(())
            }
        }
    }

    pub async fn set_dlq_config(&self, config: DlqConfig) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.set_dlq_config(&self.name, config).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({ "cmd": "SetDlqConfig", "queue": self.name, "config": config }))
                    .await?;
                Ok(())
            }
        }
    }

    pub async fn set_group_rate_limit(&self, group_id: &str, max: u64, duration: i64) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.set_group_rate_limit(&self.name, group_id, max, duration).await,
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({
                    "cmd": "SetGroupRateLimit",
                    "queue": self.name,
                    "groupId": group_id,
                    "max": max,
                    "duration": duration,
                }))
                .await?;
                Ok(())
            }
        }
    }

    pub async fn get_group_rate_limit(&self, group_id: &str) -> XResult<Option<GroupRateLimit>> {
        match &self.transport {
            ClientTransport::Embedded(b) => b.get_group_rate_limit(&self.name, group_id).await,
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({
                        "cmd": "GetGroupRateLimit",
                        "queue": self.name,
                        "groupId": group_id,
                    }))
                    .await?;
                let lim = r.pointer("/data/limit").cloned().unwrap_or(serde_json::Value::Null);
                if lim.is_null() {
                    Ok(None)
                } else {
                    Ok(serde_json::from_value(lim).ok())
                }
            }
        }
    }
}
