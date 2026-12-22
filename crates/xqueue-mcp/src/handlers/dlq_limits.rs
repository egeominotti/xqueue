//! MCP handlers for `dlq` (5) and `limits` (5) toolsets.

use super::{McpContext, arg_i64, arg_str, arg_u64, req_str};
use serde_json::{Map, Value, json};
use xqueue_client::{ClientTransport, Queue};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, DlqFilter, FailureReason};

fn parse_failure_reason(raw: &str) -> XResult<FailureReason> {
    match raw {
        "explicit_fail" => Ok(FailureReason::ExplicitFail),
        "max_attempts_exceeded" => Ok(FailureReason::MaxAttemptsExceeded),
        "timeout" => Ok(FailureReason::Timeout),
        "stalled" => Ok(FailureReason::Stalled),
        "ttl_expired" => Ok(FailureReason::TtlExpired),
        "worker_lost" => Ok(FailureReason::WorkerLost),
        "unknown" => Ok(FailureReason::Unknown),
        other => Err(XQueueError::Validation(format!(
            "Invalid DLQ failure reason '{other}'"
        ))),
    }
}

impl McpContext {
    pub(super) async fn dispatch_dlq_limits(
        &self,
        name: &str,
        args: &Map<String, Value>,
    ) -> Option<XResult<Value>> {
        let res = match name {
            "bunqueue_get_dlq" => self.handle_get_dlq(args).await,
            "bunqueue_get_dlq_stats" => async {
                let q = req_str(args, "queue")?;
                let stats = Queue::new(q, self.transport.clone()).get_dlq_stats().await?;
                Ok(serde_json::to_value(stats).unwrap_or_default())
            }
            .await,
            "bunqueue_retry_dlq" => async {
                let q = req_str(args, "queue")?;
                let jid = arg_str(args, "jobId");
                let count = arg_u64(args, "count").map(|n| n as usize);
                let retried = Queue::new(q, self.transport.clone())
                    .retry_dlq(jid, count)
                    .await?;
                Ok(json!({ "success": true, "queue": q, "retried": retried }))
            }
            .await,
            "bunqueue_purge_dlq" => async {
                let q = req_str(args, "queue")?;
                let purged = Queue::new(q, self.transport.clone()).purge_dlq().await?;
                Ok(json!({ "success": true, "queue": q, "purged": purged }))
            }
            .await,
            "bunqueue_retry_completed" => async {
                let q = req_str(args, "queue")?;
                let id = arg_str(args, "jobId").or_else(|| arg_str(args, "id"));
                let count = arg_u64(args, "count").map(|n| n as usize);
                let n = match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let cid = id.map(CompactJobId::from_str_smart);
                        b.retry_completed(q, cid.as_ref(), count, None).await?
                    }
                    ClientTransport::Tcp(c) => {
                        let mut cmd = json!({ "cmd": "RetryCompleted", "queue": q });
                        if let Some(i) = id {
                            cmd["id"] = json!(i);
                        }
                        if let Some(cnt) = count {
                            cmd["count"] = json!(cnt);
                        }
                        let r = c.send(cmd).await?;
                        r.get("count").and_then(Value::as_u64).unwrap_or(0) as usize
                    }
                };
                Ok(json!({ "success": true, "queue": q, "retried": n }))
            }
            .await,
            "bunqueue_set_rate_limit" => async {
                let q = req_str(args, "queue")?;
                let limit = arg_u64(args, "limit").unwrap_or(100);
                let dur = arg_i64(args, "duration");
                Queue::new(q, self.transport.clone())
                    .set_rate_limit(limit, dur)
                    .await?;
                Ok(json!({ "success": true, "queue": q, "limit": limit, "durationMs": dur.unwrap_or(1000) }))
            }
            .await,
            "bunqueue_clear_rate_limit" => async {
                let q = req_str(args, "queue")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => b.clear_rate_limit(q).await?,
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "RateLimitClear", "queue": q })).await?;
                    }
                }
                Ok(json!({ "success": true, "cleared": true, "queue": q }))
            }
            .await,
            "bunqueue_set_concurrency" => async {
                let q = req_str(args, "queue")?;
                let limit = arg_u64(args, "limit")
                    .or_else(|| arg_u64(args, "concurrency"))
                    .unwrap_or(10) as usize;
                Queue::new(q, self.transport.clone())
                    .set_concurrency(limit)
                    .await?;
                Ok(json!({ "success": true, "queue": q, "concurrency": limit }))
            }
            .await,
            "bunqueue_clear_concurrency" => async {
                let q = req_str(args, "queue")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => b.clear_concurrency(q).await?,
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "ClearConcurrency", "queue": q }))
                            .await?;
                    }
                }
                Ok(json!({ "success": true, "cleared": true, "queue": q }))
            }
            .await,
            "bunqueue_get_queue_limits" => async {
                let q = req_str(args, "queue")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => Ok(
                        serde_json::to_value(b.get_queue_limits(q, None).await?).unwrap_or_default(),
                    ),
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "GetQueueLimits", "queue": q })).await
                    }
                }
            }
            .await,
            _ => return None,
        };
        Some(res)
    }

    pub(super) async fn handle_get_dlq(&self, args: &Map<String, Value>) -> XResult<Value> {
        let q = req_str(args, "queue")?;
        let limit = arg_u64(args, "limit")
            .or_else(|| arg_u64(args, "count"))
            .unwrap_or(20);
        if !(1..=100).contains(&limit) {
            return Err(XQueueError::Validation(
                "limit must be between 1 and 100".into(),
            ));
        }
        let limit = limit as usize;
        let offset = arg_u64(args, "offset").unwrap_or(0) as usize;
        let reason_str = arg_str(args, "reason");
        let reason = reason_str.map(parse_failure_reason).transpose()?;
        let filter = if reason.is_some() || offset > 0 {
            Some(DlqFilter {
                reason,
                offset: (offset > 0).then_some(offset),
                ..Default::default()
            })
        } else {
            None
        };
        let mut entries: Vec<Value> = match &self.transport {
            ClientTransport::Embedded(b) => b
                .get_dlq(q, Some(limit + 1), filter)
                .await?
                .into_iter()
                .filter_map(|e| serde_json::to_value(e).ok())
                .collect(),
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({ "cmd": "Dlq", "queue": q, "count": limit + 1 });
                if let Some(ref f) = filter {
                    let mut fm = Map::new();
                    if let Some(r) = f.reason {
                        fm.insert("reason".into(), json!(r.as_str()));
                    }
                    if let Some(off) = f.offset {
                        fm.insert("offset".into(), json!(off));
                    }
                    cmd["filter"] = Value::Object(fm);
                }
                let r = c.send(cmd).await?;
                r.get("entries")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default()
            }
        };
        let has_more = entries.len() > limit;
        entries.truncate(limit);
        let mut out = json!({
            "queue": q,
            "offset": offset,
            "count": entries.len(),
            "hasMore": has_more,
            "entries": entries,
        });
        if let Some(rs) = reason_str {
            out["reason"] = json!(rs);
        }
        Ok(out)
    }
}
