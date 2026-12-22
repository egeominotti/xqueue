//! Wire map extraction, scalar validation, progress normalization, and raw msgpack helpers.

use rmpv::Value;
use std::io::Cursor;
use xqueue_core::codec::{encode_js_safe_value, msgpack_bytes_to_json, rmpv_to_json};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CronJob, DlqFilter, FailureReason, MAX_JOB_DURATION_MS, MAX_SAFE_INTEGER};

pub(super) use super::parse_fields::parse_fields_to_update;
pub(super) use super::parse_opts::parse_pull_options;

/// Map `rmpv::Value::Map` lookup helper.
pub fn map_get<'a>(entries: &'a [(Value, Value)], key: &str) -> Option<&'a Value> {
    for (k, v) in entries {
        if k.as_str() == Some(key) {
            return Some(v);
        }
    }
    None
}

pub(super) fn get_str<'a>(entries: &'a [(Value, Value)], key: &str) -> Option<&'a str> {
    map_get(entries, key).and_then(|v| v.as_str())
}

pub(super) fn get_i64(entries: &[(Value, Value)], key: &str) -> Option<i64> {
    parse_safe_int(map_get(entries, key)?)
}

pub(super) fn get_f64(entries: &[(Value, Value)], key: &str) -> Option<f64> {
    parse_strict_number(map_get(entries, key)?)
}

pub(super) fn get_bool(entries: &[(Value, Value)], key: &str) -> Option<bool> {
    map_get(entries, key).and_then(|v| v.as_bool())
}

/// Extract a numeric `Value` (`Integer` / `F32` / `F64`) without coercing strings or booleans.
pub(super) fn parse_strict_number(v: &Value) -> Option<f64> {
    match v {
        Value::Integer(int) => int
            .as_i64()
            .map(|i| i as f64)
            .or_else(|| int.as_u64().map(|u| u as f64))
            .or_else(|| int.as_f64()),
        Value::F32(f) => Some(f64::from(*f)),
        Value::F64(f) => Some(*f),
        _ => None,
    }
}

/// Coerce plain decimal numeric strings (`^\s*[+-]?\d+(\.\d+)?\s*$`) or numbers to `f64`.
pub(super) fn coerce_numeric(v: &Value) -> Option<f64> {
    if let Some(n) = parse_strict_number(v) {
        return Some(n);
    }
    let s = v.as_str()?.trim();
    if s.is_empty() {
        return None;
    }
    let bytes = s.as_bytes();
    let mut i = usize::from(matches!(bytes[0], b'+' | b'-'));
    let start_digits = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == start_digits {
        return None;
    }
    if i < bytes.len() {
        if bytes[i] != b'.' {
            return None;
        }
        i += 1;
        let frac_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == frac_start || i != bytes.len() {
            return None;
        }
    }
    s.parse::<f64>().ok()
}

/// Parse an exact JavaScript safe integer (`-2^53+1 ..= 2^53-1`).
pub(super) fn parse_safe_int(v: &Value) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&i).then_some(i)
    } else if let Some(u) = v.as_u64() {
        (u <= MAX_SAFE_INTEGER as u64).then_some(u as i64)
    } else if let Some(f) = v.as_f64() {
        (f.is_finite()
            && f.fract() == 0.0
            && (-(MAX_SAFE_INTEGER as f64)..=MAX_SAFE_INTEGER as f64).contains(&f))
            .then_some(f as i64)
    } else {
        None
    }
}

/// Parse a finite number for `ChangeDelay` / `MoveToDelayed`, allowing negatives, floats, and numeric strings.
pub(super) fn parse_delay_arg(entries: &[(Value, Value)], key: &str) -> XResult<i64> {
    match map_get(entries, key) {
        None | Some(Value::Nil) => Err(XQueueError::Validation(format!("{key} is required"))),
        Some(v) => {
            let Some(n) = coerce_numeric(v) else {
                return Err(XQueueError::Validation(format!("{key} must be a number")));
            };
            if !n.is_finite() {
                return Err(XQueueError::Validation(format!(
                    "{key} must be a finite number"
                )));
            }
            let cap = MAX_JOB_DURATION_MS as f64;
            Ok(n.clamp(-cap, cap).trunc() as i64)
        }
    }
}

/// Validate a non-negative finite lock duration (`lockTtl`, `duration`) allowing `0` and floats.
pub(super) fn parse_lock_duration(v: &Value, name: &str) -> XResult<f64> {
    let Some(n) = parse_strict_number(v) else {
        return Err(XQueueError::Validation(format!("{name} must be a number")));
    };
    if !n.is_finite() {
        return Err(XQueueError::Validation(format!(
            "{name} must be a finite number"
        )));
    }
    if n < 0.0 {
        return Err(XQueueError::Validation(format!(
            "{name} must be a non-negative finite number"
        )));
    }
    Ok(n)
}

/// Validate optional `ttlSeconds` for `SetConcurrency` and `SetGroupConcurrency`.
pub(super) fn validate_concurrency_ttl_seconds(entries: &[(Value, Value)]) -> XResult<Option<f64>> {
    match map_get(entries, "ttlSeconds") {
        None | Some(Value::Nil) => Ok(None),
        Some(v) => {
            let Some(n) = parse_strict_number(v) else {
                return Err(XQueueError::Validation(
                    "ttlSeconds must be a positive finite number".into(),
                ));
            };
            let max_ms = (MAX_SAFE_INTEGER as f64) - 1e13;
            let ttl_ms = (n * 1000.0).ceil();
            if !n.is_finite() || n <= 0.0 || !ttl_ms.is_finite() || ttl_ms <= 0.0 || ttl_ms > max_ms
            {
                return Err(XQueueError::Validation(
                    "ttlSeconds must be a positive finite number".into(),
                ));
            }
            Ok(Some(n))
        }
    }
}

/// Normalize arbitrary `Progress` values without erroring (`mutations.ts:99-125`).
pub(super) fn normalize_progress(val: Option<&Value>, message: Option<String>) -> (u8, Option<String>) {
    match val {
        None | Some(Value::Nil) | Some(Value::Ext(0, _)) => (0, message),
        Some(Value::Boolean(b)) => (u8::from(*b), message),
        Some(v @ (Value::Integer(_) | Value::F32(_) | Value::F64(_))) => {
            let n = parse_strict_number(v).unwrap_or(0.0);
            let p = if n.is_nan() {
                0
            } else {
                n.clamp(0.0, 100.0).round() as u8
            };
            (p, message)
        }
        Some(v @ (Value::Map(_) | Value::Array(_))) => {
            let msg = message.or_else(|| serde_json::to_string(&rmpv_to_json(v)).ok());
            (0, msg)
        }
        Some(Value::String(s)) => {
            let raw = s.as_str().unwrap_or("");
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return (0, message);
            }
            if let Ok(n) = trimmed.parse::<f64>()
                && !n.is_nan()
            {
                return (n.clamp(0.0, 100.0).round() as u8, message);
            }
            (0, message.or_else(|| Some(raw.to_string())))
        }
        _ => (0, message),
    }
}

/// Inspect un-normalized raw MessagePack frame to check if a top-level map field is `Ext(0)` (`undefined`).
pub(super) fn is_raw_field_ext_zero(raw_frame: Option<&[u8]>, key: &str) -> bool {
    let Some(bytes) = raw_frame else {
        return false;
    };
    let mut cur = Cursor::new(bytes);
    let Ok(Value::Map(m)) = rmpv::decode::read_value(&mut cur) else {
        return false;
    };
    matches!(map_get(&m, key), Some(Value::Ext(0, _)))
}

/// Decode un-normalized raw `"results"` array from a raw MessagePack frame (for `ACKB`).
pub(super) fn raw_results_array(raw_frame: Option<&[u8]>) -> Option<Vec<Value>> {
    let bytes = raw_frame?;
    let mut cur = Cursor::new(bytes);
    let Value::Map(m) = rmpv::decode::read_value(&mut cur).ok()? else {
        return None;
    };
    match map_get(&m, "results") {
        Some(Value::Array(arr)) => Some(arr.clone()),
        _ => None,
    }
}

/// Extract optional `"result"` preserving explicit `null` (`0xc0`) while treating absent/`Ext(0)` as `None`.
pub(super) fn extract_optional_result(
    entries: &[(Value, Value)],
    key: &str,
    raw_frame: Option<&[u8]>,
) -> Option<Box<[u8]>> {
    match map_get(entries, key)? {
        Value::Ext(0, _) => None,
        Value::Nil => {
            if is_raw_field_ext_zero(raw_frame, key) {
                None
            } else {
                Some(vec![0xc0].into_boxed_slice())
            }
        }
        v => encode_js_safe_value(v).ok().map(Vec::into_boxed_slice),
    }
}

pub(super) fn parse_dlq_filter(val: &Value) -> Option<DlqFilter> {
    let Value::Map(m) = val else { return None };
    let reason = get_str(m, "reason").map(|s| match s {
        "explicit_fail" => FailureReason::ExplicitFail,
        "max_attempts_exceeded" => FailureReason::MaxAttemptsExceeded,
        "timeout" => FailureReason::Timeout,
        "stalled" => FailureReason::Stalled,
        "ttl_expired" => FailureReason::TtlExpired,
        "worker_lost" => FailureReason::WorkerLost,
        _ => FailureReason::Unknown,
    });
    Some(DlqFilter {
        reason,
        older_than: get_i64(m, "olderThan"),
        newer_than: get_i64(m, "newerThan"),
        retriable: get_bool(m, "retriable"),
        expired: get_bool(m, "expired"),
        limit: get_i64(m, "limit").map(|n| n.max(0) as usize),
        offset: get_i64(m, "offset").map(|n| n.max(0) as usize),
    })
}

pub(super) fn cron_to_json(c: &CronJob) -> serde_json::Value {
    let mut obj = serde_json::json!({
        "name": c.name, "jobName": c.job_name, "queue": c.queue,
        "data": msgpack_bytes_to_json(&c.data_msgpack), "schedule": c.schedule,
        "repeatEvery": c.repeat_every, "nextRun": c.next_run, "executions": c.executions,
        "maxLimit": c.max_limit, "timezone": c.timezone, "priority": c.priority,
        "jobOptions": c.job_options,
    });
    if let Some(m) = obj.as_object_mut() {
        if let Some(sd) = c.start_date { m.insert("startDate".into(), serde_json::json!(sd)); }
        if let Some(ed) = c.end_date { m.insert("endDate".into(), serde_json::json!(ed)); }
        if let Some(ref sk) = c.scheduler_key { m.insert("schedulerKey".into(), serde_json::json!(sk)); }
    }
    obj
}
