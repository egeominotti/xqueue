//! MCP handlers for `processing` pull tools (`pull_job`, `pull_job_batch`) and dispatch.

use super::{McpContext, arg_i64, arg_str, arg_u64, req_str};
use serde_json::{Map, Value, json};
use xqueue_client::ClientTransport;
use xqueue_core::codec::job_to_json_value;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::PullOptions;

fn parse_pull_args(args: &Map<String, Value>) -> XResult<(u64, Option<String>, Option<i64>)> {
    let timeout_ms = arg_u64(args, "timeoutMs")
        .or_else(|| arg_u64(args, "timeout"))
        .unwrap_or(0);
    if timeout_ms > 30_000 {
        return Err(XQueueError::Validation(
            "timeoutMs must be between 0 and 30000".into(),
        ));
    }
    let owner = arg_str(args, "owner").map(ToString::to_string);
    let lock_ttl = arg_i64(args, "lockTtl");
    if owner.is_none() && lock_ttl.is_some() {
        return Err(XQueueError::Validation("lockTtl requires owner".into()));
    }
    if let Some(ttl) = lock_ttl
        && !(1_000..=86_400_000).contains(&ttl)
    {
        return Err(XQueueError::Validation(
            "lockTtl must be between 1000 and 86400000".into(),
        ));
    }
    Ok((timeout_ms, owner, lock_ttl))
}

pub(super) type BatchIdsTokens = (Vec<String>, Option<Vec<Option<String>>>);

pub(super) fn parse_batch_ids_tokens(args: &Map<String, Value>) -> XResult<BatchIdsTokens> {
    let raw_ids = args
        .get("jobIds")
        .or_else(|| args.get("ids"))
        .and_then(Value::as_array)
        .ok_or_else(|| XQueueError::Validation("Missing required argument 'jobIds'".into()))?;
    let ids: Vec<String> = raw_ids
        .iter()
        .filter_map(|x| x.as_str().filter(|s| !s.is_empty()).map(ToString::to_string))
        .collect();
    if ids.is_empty() || ids.len() != raw_ids.len() {
        return Err(XQueueError::Validation(
            "jobIds must be a non-empty array of non-empty strings".into(),
        ));
    }
    let tokens = match args.get("tokens") {
        None | Some(Value::Null) => None,
        Some(Value::Array(arr)) => {
            if arr.len() != ids.len() {
                return Err(XQueueError::Validation(
                    "tokens must have exactly one entry per jobId".into(),
                ));
            }
            Some(
                arr.iter()
                    .map(|x| x.as_str().filter(|s| !s.is_empty()).map(ToString::to_string))
                    .collect(),
            )
        }
        _ => return Err(XQueueError::Validation("tokens must be an array".into())),
    };
    Ok((ids, tokens))
}

fn attach_token(mut job: Value, token: Option<&str>) -> Value {
    if let (Some(tok), Some(obj)) = (token, job.as_object_mut()) {
        obj.insert("token".into(), json!(tok));
    }
    job
}

impl McpContext {
    pub(super) async fn dispatch_processing(
        &self,
        name: &str,
        args: &Map<String, Value>,
    ) -> Option<XResult<Value>> {
        let res = match name {
            "bunqueue_pull_job" => self.handle_pull_job(args).await,
            "bunqueue_pull_job_batch" => self.handle_pull_job_batch(args).await,
            "bunqueue_ack_job" => self.handle_ack_job(args).await,
            "bunqueue_ack_job_batch" => self.handle_ack_job_batch(args).await,
            "bunqueue_fail_job" => self.handle_fail_job(args).await,
            "bunqueue_job_heartbeat" => self.handle_job_heartbeat(args).await,
            "bunqueue_job_heartbeat_batch" => self.handle_job_heartbeat_batch(args).await,
            "bunqueue_extend_lock" => self.handle_extend_lock(args).await,
            _ => return None,
        };
        Some(res)
    }

    async fn handle_pull_job(&self, args: &Map<String, Value>) -> XResult<Value> {
        let queue = req_str(args, "queue")?;
        let (timeout_ms, owner, lock_ttl_ms) = parse_pull_args(args)?;
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let opts = PullOptions {
                    timeout_ms,
                    owner,
                    lock_ttl_ms,
                    ..Default::default()
                };
                Ok(match b.pull(queue, opts).await? {
                    Some((j, tok)) => {
                        let job = attach_token(job_to_json_value(&j), tok.as_deref());
                        json!({ "job": job, "token": tok })
                    }
                    None => json!({ "job": null }),
                })
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({ "cmd": "PULL", "queue": queue, "timeout": timeout_ms });
                if let Some(o) = owner {
                    cmd["owner"] = json!(o);
                }
                if let Some(ttl) = lock_ttl_ms {
                    cmd["lockTtl"] = json!(ttl);
                }
                let mut r = c.send(cmd).await?;
                if let Some(tok) = r.get("token").and_then(Value::as_str).map(ToString::to_string)
                    && let Some(job) = r.get_mut("job").and_then(Value::as_object_mut)
                {
                    job.insert("token".into(), json!(tok));
                }
                Ok(r)
            }
        }
    }

    async fn handle_pull_job_batch(&self, args: &Map<String, Value>) -> XResult<Value> {
        let queue = req_str(args, "queue")?;
        let count = arg_u64(args, "count").unwrap_or(10).clamp(1, 1000) as usize;
        let (timeout_ms, owner, lock_ttl_ms) = parse_pull_args(args)?;
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let opts = PullOptions {
                    timeout_ms,
                    owner,
                    lock_ttl_ms,
                    ..Default::default()
                };
                let items = b.pull_batch(queue, count, opts).await?;
                let mut jobs = Vec::with_capacity(items.len());
                let mut tokens = Vec::with_capacity(items.len());
                for (j, tok) in items {
                    jobs.push(attach_token(job_to_json_value(&j), tok.as_deref()));
                    tokens.push(tok);
                }
                Ok(json!({ "count": jobs.len(), "jobs": jobs, "tokens": tokens }))
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({
                    "cmd": "PULLB",
                    "queue": queue,
                    "count": count,
                    "timeout": timeout_ms,
                });
                if let Some(o) = owner {
                    cmd["owner"] = json!(o);
                }
                if let Some(ttl) = lock_ttl_ms {
                    cmd["lockTtl"] = json!(ttl);
                }
                let mut r = c.send(cmd).await?;
                let toks: Vec<Option<String>> = r
                    .get("tokens")
                    .and_then(Value::as_array)
                    .map(|a| a.iter().map(|v| v.as_str().map(ToString::to_string)).collect())
                    .unwrap_or_default();
                if let Some(jobs) = r.get_mut("jobs").and_then(Value::as_array_mut) {
                    for (idx, job) in jobs.iter_mut().enumerate() {
                        if let Some(Some(tok)) = toks.get(idx)
                            && let Some(obj) = job.as_object_mut()
                        {
                            obj.insert("token".into(), json!(tok));
                        }
                    }
                    let count = jobs.len();
                    if let Some(root) = r.as_object_mut() {
                        root.insert("count".into(), json!(count));
                    }
                }
                Ok(r)
            }
        }
    }
}
