//! Active job handle (`JobContext`) passed into Worker processor closures.

use crate::transport::ClientTransport;
use xqueue_core::CompactJobId;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::error::XResult;

/// Active job handle passed into a Worker processor closure.
#[derive(Clone)]
pub struct JobContext {
    pub id: String,
    pub queue: String,
    pub name: String,
    pub data: serde_json::Value,
    pub attempts_made: u32,
    pub max_attempts: u32,
    pub priority: f64,
    pub token: Option<String>,
    pub(super) transport: ClientTransport,
}

impl JobContext {
    pub async fn update_progress(&self, progress: u8, message: Option<String>) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.update_progress(&CompactJobId::from_str_smart(&self.id), progress, message)
                    .await
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({
                    "cmd": "Progress",
                    "id": self.id,
                    "progress": progress,
                });
                if let Some(m) = message {
                    cmd["message"] = serde_json::json!(m);
                }
                c.send(cmd).await?;
                Ok(())
            }
        }
    }

    pub async fn log(&self, message: impl Into<String>, level: Option<&str>) -> XResult<()> {
        let msg = message.into();
        let lvl = level.unwrap_or("info").to_string();
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.add_log(&CompactJobId::from_str_smart(&self.id), msg, lvl, None)
                    .await?;
                Ok(())
            }
            ClientTransport::Tcp(c) => {
                c.send(serde_json::json!({
                    "cmd": "AddLog",
                    "id": self.id,
                    "message": msg,
                    "level": lvl,
                }))
                .await?;
                Ok(())
            }
        }
    }

    pub async fn stream_chunk(&self, data: serde_json::Value, event: Option<&str>) -> XResult<()> {
        let ev = event.unwrap_or("chunk").to_string();
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.stream_chunk(
                    &CompactJobId::from_str_smart(&self.id),
                    data,
                    ev,
                    self.token.as_deref(),
                )
                .await?;
                Ok(())
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({
                    "cmd": "StreamChunk",
                    "id": self.id,
                    "data": data,
                    "event": ev,
                });
                if let Some(ref t) = self.token {
                    cmd["token"] = serde_json::json!(t);
                }
                c.send(cmd).await?;
                Ok(())
            }
        }
    }

    pub async fn update_result(&self, result: serde_json::Value) -> XResult<bool> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let mp = encode_js_safe_value(&json_to_rmpv(&result))?.into_boxed_slice();
                b.update_result(
                    &CompactJobId::from_str_smart(&self.id),
                    mp,
                    self.token.as_deref(),
                )
                .await
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({
                    "cmd": "UpdateResult",
                    "id": self.id,
                    "result": result,
                });
                if let Some(ref t) = self.token {
                    cmd["token"] = serde_json::json!(t);
                }
                let r = c.send(cmd).await?;
                Ok(r.get("applied").and_then(|v| v.as_bool()).unwrap_or(false))
            }
        }
    }

    pub async fn extend_lock(&self, duration_ms: i64) -> XResult<()> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.extend_lock(
                    &CompactJobId::from_str_smart(&self.id),
                    self.token.as_deref(),
                    duration_ms,
                )
                .await
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({
                    "cmd": "ExtendLock",
                    "id": self.id,
                    "duration": duration_ms,
                });
                if let Some(ref t) = self.token {
                    cmd["token"] = serde_json::json!(t);
                }
                c.send(cmd).await?;
                Ok(())
            }
        }
    }

    pub async fn get_children_values(
        &self,
    ) -> XResult<std::collections::HashMap<String, serde_json::Value>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.get_children_values(&CompactJobId::from_str_smart(&self.id))
                    .await
            }
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({ "cmd": "GetChildrenValues", "id": self.id }))
                    .await?;
                Ok(serde_json::from_value(
                    r.pointer("/data/values")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({})),
                )
                .unwrap_or_default())
            }
        }
    }
}
