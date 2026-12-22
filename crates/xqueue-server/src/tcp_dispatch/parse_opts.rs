//! Structured `PullOptions` and `GroupPullOptions` parser matching bunqueue v2.10.2.

use super::DispatchContext;
use super::parse::{
    get_bool, get_str, map_get, parse_lock_duration, parse_safe_int, parse_strict_number,
};
use rmpv::Value;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::validation::validate_worker_name;
use xqueue_core::{
    GroupBatchPullOptions, GroupPullOptions, GroupRateLimit, MAX_PULL_TIMEOUT_MS, PullOptions,
};

pub(super) fn parse_pull_options(
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
) -> XResult<PullOptions> {
    let timeout_ms = match map_get(entries, "timeout") {
        None | Some(Value::Nil) => 0u64,
        Some(v) => {
            let Some(n) = parse_strict_number(v) else {
                return Err(XQueueError::Validation("timeout must be a number".into()));
            };
            if !n.is_finite() {
                return Err(XQueueError::Validation(
                    "timeout must be a finite number".into(),
                ));
            }
            if !(0.0..=MAX_PULL_TIMEOUT_MS as f64).contains(&n) {
                return Err(XQueueError::Validation(format!(
                    "timeout must be between 0 and {MAX_PULL_TIMEOUT_MS}"
                )));
            }
            n.trunc() as u64
        }
    };
    let owner = get_str(entries, "owner").map(ToString::to_string);
    let lock_ttl_ms = match map_get(entries, "lockTtl") {
        None | Some(Value::Nil) => None,
        Some(v) => {
            let n = parse_lock_duration(v, "lockTtl")?;
            Some(n.trunc().min(i64::MAX as f64) as i64)
        }
    };
    let detach = get_bool(entries, "detach").unwrap_or(false);
    let min_wait_ms = match map_get(entries, "minWaitMs") {
        None | Some(Value::Nil) => 0,
        Some(v) => match parse_safe_int(v) {
            Some(n) if n >= 0 => n,
            _ => {
                return Err(XQueueError::Validation(
                    "minWaitMs must be a non-negative integer".into(),
                ));
            }
        },
    };
    let min_waiting = match map_get(entries, "minWaiting") {
        None | Some(Value::Nil) => 0,
        Some(v) => match parse_safe_int(v) {
            Some(n) if n >= 0 => n as usize,
            _ => {
                return Err(XQueueError::Validation(
                    "minWaiting must be a non-negative integer".into(),
                ));
            }
        },
    };
    let tags = match map_get(entries, "tags") {
        None | Some(Value::Nil) => Vec::new(),
        Some(Value::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| XQueueError::Validation("tags must contain strings".into()))?;
                out.push(s.to_string());
            }
            out
        }
        _ => return Err(XQueueError::Validation("tags must be an array".into())),
    };
    let worker_name = match map_get(entries, "workerName") {
        None | Some(Value::Nil) => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| XQueueError::Validation("workerName must be a string".into()))?;
            validate_worker_name(s)?;
            Some(s.trim().to_string())
        }
    };
    let group = parse_group_pull_options(entries)?;

    Ok(PullOptions {
        timeout_ms,
        owner,
        lock_ttl_ms,
        detach,
        min_wait_ms,
        min_waiting,
        tags,
        worker_name,
        client_id: ctx.client_id.clone(),
        group,
    })
}

fn parse_group_pull_options(entries: &[(Value, Value)]) -> XResult<Option<GroupPullOptions>> {
    let Some(raw) = map_get(entries, "group") else {
        return Ok(None);
    };
    if raw.is_nil() {
        return Ok(None);
    }
    let Value::Map(gm) = raw else {
        return Err(XQueueError::Validation("group must be an object".into()));
    };
    let concurrency = match map_get(gm, "concurrency") {
        None | Some(Value::Nil) => None,
        Some(v) => match parse_safe_int(v) {
            Some(c) if c > 0 => Some(c as usize),
            _ => {
                return Err(XQueueError::Validation(
                    "group.concurrency must be a positive safe integer".into(),
                ));
            }
        },
    };
    let limit = match map_get(gm, "limit") {
        None | Some(Value::Nil) => None,
        Some(Value::Map(lm)) => {
            let max = map_get(lm, "max").and_then(parse_safe_int).unwrap_or(0);
            let dur = map_get(lm, "duration").and_then(parse_safe_int).unwrap_or(0);
            if max <= 0 || dur <= 0 {
                return Err(XQueueError::Validation(
                    "group.limit.max and group.limit.duration must be positive safe integers"
                        .into(),
                ));
            }
            Some(GroupRateLimit {
                max: max as u64,
                duration: dur,
            })
        }
        Some(_) => return Err(XQueueError::Validation("group.limit must be an object".into())),
    };
    let (affinity, affinity_ungrouped) = match map_get(gm, "affinity") {
        None => (None, false),
        Some(Value::Nil) => (None, true),
        Some(Value::String(s)) => (Some(s.as_str().unwrap_or("").to_string()), false),
        Some(_) => {
            return Err(XQueueError::Validation(
                "group.affinity must be a string or null".into(),
            ));
        }
    };
    let batch = match map_get(gm, "batch") {
        None | Some(Value::Nil) => None,
        Some(Value::Map(bm)) => {
            let Some(min_sz) = map_get(bm, "minSize").and_then(parse_safe_int).filter(|&n| n > 0)
            else {
                return Err(XQueueError::Validation(
                    "group.batch.minSize must be a positive safe integer".into(),
                ));
            };
            let Some(tout) = map_get(bm, "timeoutMs")
                .and_then(parse_safe_int)
                .filter(|&n| n >= 0)
            else {
                return Err(XQueueError::Validation(
                    "group.batch.timeoutMs must be a non-negative safe integer".into(),
                ));
            };
            Some(GroupBatchPullOptions {
                min_size: min_sz as usize,
                timeout_ms: tout,
            })
        }
        Some(_) => return Err(XQueueError::Validation("group.batch must be an object".into())),
    };
    Ok(Some(GroupPullOptions {
        concurrency,
        limit,
        affinity,
        affinity_ungrouped,
        batch,
    }))
}
