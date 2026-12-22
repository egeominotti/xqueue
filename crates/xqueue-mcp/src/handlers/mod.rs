//! Execution handlers for ALL 85 MCP tools (79 primary + 3 workflow + 3 dynamic meta-tools),
//! 5 static resources, 2 URI templates, 3 operational prompts, and `--doctor` diagnostics.

mod confirm_impact;
mod context;
mod cron;
mod dlq_limits;
mod dynamic_meta;
mod flows;
mod http_handler;
mod http_ssrf;
mod http_worker;
mod job_control;
mod jobs;
mod monitoring;
mod processing;
mod processing_settle;
mod prompts;
mod queues;
mod resources;
mod workers_webhooks;
mod workflows;

pub use context::McpContext;
pub use http_handler::{HttpHandlerRegistry, HttpHandlerSpec, RegisteredHttpHandler};

use serde_json::{Map, Value};
use xqueue_client::AddJobOptions;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{BackoffConfig, DeduplicationPolicy, KeepJobsPolicy};

pub(super) fn tool_ok(data: Value) -> Value {
    serde_json::json!({
        "isError": false,
        "content": [{
            "type": "text",
            "text": serde_json::to_string_pretty(&data).unwrap_or_else(|_| "{}".into()),
        }],
        "structuredContent": data,
    })
}

pub(super) fn tool_error(msg: impl Into<String>) -> Value {
    let m = msg.into();
    serde_json::json!({
        "isError": true,
        "content": [{ "type": "text", "text": m }],
    })
}

pub(super) fn arg_str<'a>(m: &'a Map<String, Value>, k: &str) -> Option<&'a str> {
    m.get(k).and_then(|v| v.as_str())
}

pub(super) fn req_str<'a>(m: &'a Map<String, Value>, k: &str) -> XResult<&'a str> {
    arg_str(m, k).ok_or_else(|| XQueueError::Validation(format!("Missing required argument '{k}'")))
}

pub(super) fn arg_u64(m: &Map<String, Value>, k: &str) -> Option<u64> {
    m.get(k).and_then(|v| v.as_u64())
}

pub(super) fn arg_i64(m: &Map<String, Value>, k: &str) -> Option<i64> {
    m.get(k).and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
            .or_else(|| v.as_f64().filter(|f| f.is_finite()).map(|f| f as i64))
    })
}

pub(super) fn parse_backoff_value(v: &Value) -> XResult<(Option<f64>, Option<BackoffConfig>)> {
    if let Some(n) = v.as_f64() {
        if !n.is_finite() || !(0.0..=86_400_000.0).contains(&n) {
            return Err(XQueueError::Validation(
                "backoff must be between 0 and 86400000 ms".into(),
            ));
        }
        return Ok((Some(n), None));
    }
    if let Some(obj) = v.as_object() {
        let kind = obj
            .get("type")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                XQueueError::Validation("backoff.type must be a non-empty string".into())
            })?
            .to_string();
        let delay = obj.get("delay").and_then(Value::as_f64).unwrap_or(1000.0);
        if !delay.is_finite() || !(0.0..=86_400_000.0).contains(&delay) {
            return Err(XQueueError::Validation(
                "backoff.delay must be between 0 and 86400000 ms".into(),
            ));
        }
        let max_delay = obj.get("maxDelay").and_then(Value::as_f64);
        if let Some(md) = max_delay
            && (!md.is_finite() || !(0.0..=86_400_000.0).contains(&md))
        {
            return Err(XQueueError::Validation(
                "backoff.maxDelay must be between 0 and 86400000 ms".into(),
            ));
        }
        let jitter = obj.get("jitter").and_then(Value::as_f64);
        if let Some(j) = jitter
            && (!j.is_finite() || !(0.0..=1.0).contains(&j))
        {
            return Err(XQueueError::Validation(
                "backoff.jitter must be between 0 and 1".into(),
            ));
        }
        let cfg = BackoffConfig {
            kind,
            delay,
            max_delay,
            jitter,
        };
        return Ok((Some(delay), Some(cfg)));
    }
    Err(XQueueError::Validation(
        "backoff must be a number or { type, delay?, maxDelay?, jitter? }".into(),
    ))
}

pub(super) fn parse_keep_jobs(v: &Value, field: &str) -> XResult<KeepJobsPolicy> {
    if let Some(b) = v.as_bool() {
        return Ok(KeepJobsPolicy::Bool(b));
    }
    if let Some(n) = v.as_i64() {
        if n < -1 {
            return Err(XQueueError::Validation(format!("{field} integer must be >= -1")));
        }
        return Ok(KeepJobsPolicy::Count(n));
    }
    if let Some(obj) = v.as_object() {
        let age = obj.get("age").and_then(Value::as_f64);
        if let Some(a) = age
            && (!a.is_finite() || a < 0.0)
        {
            return Err(XQueueError::Validation(format!("{field}.age must be >= 0")));
        }
        let count = obj.get("count").and_then(Value::as_i64);
        if let Some(c) = count
            && c < -1
        {
            return Err(XQueueError::Validation(format!("{field}.count must be >= -1")));
        }
        let limit = obj.get("limit").and_then(Value::as_i64);
        if let Some(l) = limit
            && l < 1
        {
            return Err(XQueueError::Validation(format!("{field}.limit must be >= 1")));
        }
        return Ok(KeepJobsPolicy::Rule { age, count, limit });
    }
    Err(XQueueError::Validation(format!(
        "{field} must be boolean, integer >= -1, or {{ age?, count?, limit? }}"
    )))
}

pub(super) fn parse_dedup_fields(
    m: &Map<String, Value>,
) -> XResult<(Option<String>, Option<DeduplicationPolicy>)> {
    if let Some(d_val) = m.get("deduplication") {
        let obj = d_val
            .as_object()
            .ok_or_else(|| XQueueError::Validation("deduplication must be an object".into()))?;
        let id = arg_str(obj, "id")
            .filter(|s| !s.is_empty() && s.len() <= 1024)
            .ok_or_else(|| {
                XQueueError::Validation("deduplication.id must be a non-empty string".into())
            })?
            .to_string();
        let ttl = arg_i64(obj, "ttl");
        let extend = obj.get("extend").and_then(Value::as_bool).unwrap_or(false);
        let replace = obj.get("replace").and_then(Value::as_bool).unwrap_or(false);
        if extend && ttl.is_none() {
            return Err(XQueueError::Validation(
                "deduplication.extend requires deduplication.ttl".into(),
            ));
        }
        let pol = if ttl.is_some() || extend || replace {
            Some(DeduplicationPolicy {
                ttl,
                extend,
                replace,
                keep_last_if_active: false,
                reschedule: false,
            })
        } else {
            None
        };
        return Ok((Some(id), pol));
    }
    let unique_key = arg_str(m, "uniqueKey").map(ToString::to_string);
    let dedup = match m.get("dedup") {
        Some(v) => Some(serde_json::from_value::<DeduplicationPolicy>(v.clone()).map_err(|e| {
            XQueueError::Validation(format!("Invalid dedup policy: {e}"))
        })?),
        None => None,
    };
    Ok((unique_key, dedup))
}

pub(super) fn parse_add_opts(m: &Map<String, Value>) -> XResult<AddJobOptions> {
    let (backoff, backoff_config) = match m.get("backoff") {
        Some(v) if !v.is_null() => parse_backoff_value(v)?,
        _ => (None, None),
    };
    let (unique_key, dedup) = parse_dedup_fields(m)?;
    let remove_on_complete = match m.get("removeOnComplete") {
        Some(v) if !v.is_null() => Some(parse_keep_jobs(v, "removeOnComplete")?),
        _ => None,
    };
    let remove_on_fail = match m.get("removeOnFail") {
        Some(v) if !v.is_null() => Some(parse_keep_jobs(v, "removeOnFail")?),
        _ => None,
    };
    let tags = match m.get("tags") {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|x| x.as_str().map(ToString::to_string))
            .collect(),
        _ => Vec::new(),
    };
    Ok(AddJobOptions {
        priority: m.get("priority").and_then(Value::as_f64).unwrap_or(0.0),
        delay: arg_i64(m, "delay").unwrap_or(0),
        attempts: m
            .get("maxAttempts")
            .or_else(|| m.get("attempts"))
            .and_then(Value::as_u64)
            .map(|n| n as u32),
        backoff,
        backoff_config,
        ttl: arg_i64(m, "ttl"),
        timeout: arg_i64(m, "timeout"),
        stall_timeout: arg_i64(m, "stallTimeout"),
        job_id: arg_str(m, "jobId")
            .or_else(|| arg_str(m, "customId"))
            .map(ToString::to_string),
        unique_key,
        dedup,
        group_id: arg_str(m, "groupId").map(ToString::to_string),
        tags,
        remove_on_complete,
        remove_on_fail,
        durable: m.get("durable").and_then(Value::as_bool).unwrap_or(false),
        lifo: m.get("lifo").and_then(Value::as_bool).unwrap_or(false),
        weight: arg_u64(m, "weight").map(|w| w as u32).unwrap_or(0),
        ..Default::default()
    })
}
