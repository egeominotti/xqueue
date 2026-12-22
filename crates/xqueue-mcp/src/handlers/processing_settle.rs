//! MCP handlers for `processing` settlement & lock tools (ack, fail, heartbeat, extend_lock).

use super::processing::parse_batch_ids_tokens;
use super::{McpContext, arg_i64, arg_str, req_str};
use serde_json::{Map, Value, json};
use xqueue_client::ClientTransport;
use xqueue_core::CompactJobId;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::error::XResult;

impl McpContext {
    pub(super) async fn handle_ack_job(&self, args: &Map<String, Value>) -> XResult<Value> {
        let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
        let tok = arg_str(args, "token");
        let res = args.get("result").cloned();
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let mp = res.and_then(|v| {
                    encode_js_safe_value(&json_to_rmpv(&v))
                        .ok()
                        .map(Vec::into_boxed_slice)
                });
                b.ack(&CompactJobId::from_str_smart(id), mp, tok, None).await?;
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({ "cmd": "ACK", "id": id });
                if let Some(t) = tok {
                    cmd["token"] = json!(t);
                }
                if let Some(r) = res {
                    cmd["result"] = r;
                }
                c.send(cmd).await?;
            }
        }
        Ok(json!({ "success": true, "acked": true, "jobId": id }))
    }

    pub(super) async fn handle_ack_job_batch(&self, args: &Map<String, Value>) -> XResult<Value> {
        let (ids, tokens) = parse_batch_ids_tokens(args)?;
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let cids = ids.iter().map(|s| CompactJobId::from_str_smart(s)).collect();
                let out = b.ack_batch(cids, None, tokens, None).await?;
                let ignored = out.ignored_indices.len();
                let applied = ids.len().saturating_sub(ignored);
                Ok(json!({
                    "success": ignored == 0,
                    "count": applied,
                    "acked": applied,
                    "ignoredIds": out.ignored_ids,
                    "ignoredIndices": out.ignored_indices,
                }))
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({ "cmd": "ACKB", "ids": ids });
                if let Some(t) = tokens {
                    cmd["tokens"] = json!(t);
                }
                let r = c.send(cmd).await?;
                let ignored_ids = r
                    .pointer("/data/ignoredIds")
                    .or_else(|| r.get("ignoredIds"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let ignored_indices = r
                    .pointer("/data/ignoredIndices")
                    .or_else(|| r.get("ignoredIndices"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let applied = ids.len().saturating_sub(ignored_indices.len());
                Ok(json!({
                    "success": ignored_indices.is_empty(),
                    "count": applied,
                    "acked": applied,
                    "ignoredIds": ignored_ids,
                    "ignoredIndices": ignored_indices,
                }))
            }
        }
    }

    pub(super) async fn handle_fail_job(&self, args: &Map<String, Value>) -> XResult<Value> {
        let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
        let err = arg_str(args, "error").map(ToString::to_string);
        let tok = arg_str(args, "token");
        let unrecoverable = args
            .get("unrecoverable")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.fail(
                    &CompactJobId::from_str_smart(id),
                    err,
                    tok,
                    unrecoverable,
                    None,
                    None,
                    None,
                )
                .await?;
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({ "cmd": "FAIL", "id": id });
                if let Some(e) = err {
                    cmd["error"] = json!(e);
                }
                if let Some(t) = tok {
                    cmd["token"] = json!(t);
                }
                if unrecoverable {
                    cmd["unrecoverable"] = json!(true);
                }
                c.send(cmd).await?;
            }
        }
        Ok(json!({ "success": true, "failed": true, "jobId": id }))
    }

    pub(super) async fn handle_job_heartbeat(&self, args: &Map<String, Value>) -> XResult<Value> {
        let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
        let tok = arg_str(args, "token");
        let dur = arg_i64(args, "duration");
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let ok = b
                    .job_heartbeat(&CompactJobId::from_str_smart(id), tok, dur)
                    .await?;
                Ok(json!({ "success": ok, "ok": ok, "jobId": id }))
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({ "cmd": "JobHeartbeat", "id": id });
                if let Some(t) = tok {
                    cmd["token"] = json!(t);
                }
                if let Some(d) = dur {
                    cmd["duration"] = json!(d);
                }
                let r = c.send(cmd).await?;
                let ok = r.get("ok").and_then(Value::as_bool).unwrap_or(true);
                Ok(json!({ "success": ok, "ok": ok, "jobId": id }))
            }
        }
    }

    pub(super) async fn handle_job_heartbeat_batch(
        &self,
        args: &Map<String, Value>,
    ) -> XResult<Value> {
        let (ids, tokens) = parse_batch_ids_tokens(args)?;
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let cids = ids.iter().map(|s| CompactJobId::from_str_smart(s)).collect();
                let (cnt, stale) = b.job_heartbeat_batch(cids, tokens).await?;
                Ok(json!({ "success": true, "acknowledged": cnt, "count": cnt, "stale": stale }))
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({ "cmd": "JobHeartbeatB", "ids": ids });
                if let Some(t) = tokens {
                    cmd["tokens"] = json!(t);
                }
                let r = c.send(cmd).await?;
                let cnt = r
                    .pointer("/data/count")
                    .or_else(|| r.get("count"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let stale = r
                    .pointer("/data/stale")
                    .or_else(|| r.get("stale"))
                    .cloned()
                    .unwrap_or_else(|| json!([]));
                Ok(json!({ "success": true, "acknowledged": cnt, "count": cnt, "stale": stale }))
            }
        }
    }

    pub(super) async fn handle_extend_lock(&self, args: &Map<String, Value>) -> XResult<Value> {
        let id = req_str(args, "jobId").or_else(|_| req_str(args, "id"))?;
        let dur = arg_i64(args, "duration").unwrap_or(30_000);
        let tok = arg_str(args, "token");
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.extend_lock(&CompactJobId::from_str_smart(id), tok, dur)
                    .await?;
            }
            ClientTransport::Tcp(c) => {
                c.send(json!({ "cmd": "ExtendLock", "id": id, "duration": dur, "token": tok }))
                    .await?;
            }
        }
        Ok(json!({ "success": true, "extended": true, "jobId": id }))
    }
}
