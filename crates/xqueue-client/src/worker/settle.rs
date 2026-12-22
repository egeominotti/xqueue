//! Worker job pulling and settlement (`ACK`, `FAIL`, `MoveToDelayed`) helpers.

use super::{JobContext, WorkerOptions};
use crate::queue::keep_jobs_to_json;
use crate::transport::ClientTransport;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::XResult;
use xqueue_core::{CompactJobId, KeepJobsPolicy, PullOptions};

pub(super) async fn pull_one(
    transport: &ClientTransport,
    queue: &str,
    owner: &str,
    opts: &WorkerOptions,
) -> Option<(JobContext, Option<String>)> {
    match transport {
        ClientTransport::Embedded(b) => {
            let po = PullOptions {
                timeout_ms: opts.pull_timeout_ms,
                owner: Some(owner.to_string()),
                worker_name: Some(opts.name.clone()),
                lock_ttl_ms: Some(opts.lock_duration_ms),
                detach: false,
                min_wait_ms: opts.min_wait_ms,
                min_waiting: opts.min_waiting,
                tags: opts.tags.clone(),
                group: opts.group.clone(),
                client_id: None,
            };
            let (job, tok) = b.pull(queue, po).await.ok()??;
            let data = msgpack_bytes_to_json(&job.data_msgpack);
            Some((
                JobContext {
                    id: job.id.to_string(),
                    queue: job.queue,
                    name: job.name,
                    data,
                    attempts_made: job.attempts,
                    max_attempts: job.max_attempts,
                    priority: job.priority,
                    token: tok.clone(),
                    transport: transport.clone(),
                },
                tok,
            ))
        }
        ClientTransport::Tcp(c) => {
            let mut cmd = serde_json::json!({
                "cmd": "PULL",
                "queue": queue,
                "timeout": opts.pull_timeout_ms,
                "owner": owner,
                "lockTtl": opts.lock_duration_ms,
                "workerName": opts.name,
            });
            if opts.min_wait_ms > 0 {
                cmd["minWaitMs"] = serde_json::json!(opts.min_wait_ms);
            }
            if opts.min_waiting > 0 {
                cmd["minWaiting"] = serde_json::json!(opts.min_waiting);
            }
            if !opts.tags.is_empty() {
                cmd["tags"] = serde_json::json!(opts.tags);
            }
            if let Some(ref g) = opts.group {
                let mut gm = serde_json::Map::new();
                if let Some(c) = g.concurrency {
                    gm.insert("concurrency".into(), serde_json::json!(c));
                }
                if let Some(ref l) = g.limit {
                    gm.insert("limit".into(), serde_json::to_value(l).unwrap_or_default());
                }
                if let Some(ref a) = g.affinity {
                    gm.insert("affinity".into(), serde_json::json!(a));
                } else if g.affinity_ungrouped {
                    gm.insert("affinity".into(), serde_json::Value::Null);
                }
                if let Some(ref b) = g.batch {
                    gm.insert("batch".into(), serde_json::to_value(b).unwrap_or_default());
                }
                cmd["group"] = serde_json::Value::Object(gm);
            }
            let r = c.send(cmd).await.ok()?;
            let job = r.get("job")?;
            if job.is_null() {
                return None;
            }
            let tok = r.get("token").and_then(|v| v.as_str()).map(ToString::to_string);
            Some((
                JobContext {
                    id: job.get("id")?.as_str()?.to_string(),
                    queue: job
                        .get("queue")
                        .and_then(|v| v.as_str())
                        .unwrap_or(queue)
                        .to_string(),
                    name: job
                        .get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("default")
                        .to_string(),
                    data: job.get("data").cloned().unwrap_or(serde_json::Value::Null),
                    attempts_made: job.get("attempts").and_then(|v| v.as_u64()).unwrap_or(0) as u32,
                    max_attempts: job
                        .get("maxAttempts")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(3) as u32,
                    priority: job.get("priority").and_then(|v| v.as_f64()).unwrap_or(0.0),
                    token: tok.clone(),
                    transport: transport.clone(),
                },
                tok,
            ))
        }
    }
}

pub(super) async fn settle_ack(
    transport: &ClientTransport,
    id: &str,
    result: serde_json::Value,
    token: Option<&str>,
    roc: Option<&KeepJobsPolicy>,
) -> XResult<()> {
    match transport {
        ClientTransport::Embedded(b) => {
            let mp = if result.is_null() {
                None
            } else {
                Some(encode_js_safe_value(&json_to_rmpv(&result))?.into_boxed_slice())
            };
            b.ack(&CompactJobId::from_str_smart(id), mp, token, roc.cloned())
                .await?;
            Ok(())
        }
        ClientTransport::Tcp(c) => {
            let mut cmd = serde_json::json!({ "cmd": "ACK", "id": id, "result": result });
            if let Some(t) = token {
                cmd["token"] = serde_json::json!(t);
            }
            if let Some(p) = roc {
                cmd["removeOnComplete"] = keep_jobs_to_json(p);
            }
            c.send(cmd).await?;
            Ok(())
        }
    }
}

pub(super) async fn settle_fail(
    transport: &ClientTransport,
    id: &str,
    error: &str,
    token: Option<&str>,
    unrecoverable: bool,
    rof: Option<&KeepJobsPolicy>,
    retry_delay: Option<i64>,
) -> XResult<()> {
    match transport {
        ClientTransport::Embedded(b) => {
            b.fail(
                &CompactJobId::from_str_smart(id),
                Some(error.to_string()),
                token,
                unrecoverable,
                None,
                rof.cloned(),
                retry_delay,
            )
            .await?;
            Ok(())
        }
        ClientTransport::Tcp(c) => {
            let mut cmd = serde_json::json!({
                "cmd": "FAIL",
                "id": id,
                "error": error,
                "unrecoverable": unrecoverable,
            });
            if let Some(t) = token {
                cmd["token"] = serde_json::json!(t);
            }
            if let Some(p) = rof {
                cmd["removeOnFail"] = keep_jobs_to_json(p);
            }
            if let Some(d) = retry_delay {
                cmd["retryDelay"] = serde_json::json!(d);
            }
            c.send(cmd).await?;
            Ok(())
        }
    }
}

pub(super) async fn settle_move_delayed(
    transport: &ClientTransport,
    id: &str,
    delay_ms: i64,
    token: Option<&str>,
) -> XResult<()> {
    match transport {
        ClientTransport::Embedded(b) => {
            b.move_to_delayed(
                &CompactJobId::from_str_smart(id),
                delay_ms.max(0),
                token,
                None,
                true,
            )
            .await
        }
        ClientTransport::Tcp(c) => {
            let mut cmd = serde_json::json!({
                "cmd": "MoveToDelayed",
                "id": id,
                "delay": delay_ms.max(0),
            });
            if let Some(t) = token {
                cmd["token"] = serde_json::json!(t);
            }
            c.send(cmd).await?;
            Ok(())
        }
    }
}
