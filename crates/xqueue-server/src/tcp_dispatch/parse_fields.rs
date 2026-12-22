//! BullMQ v6 `fieldsToUpdate` validation and parsing for `MoveToDelayed` and `MoveToWait`.

use super::parse::{get_str, map_get, normalize_progress, parse_strict_number};
use rmpv::Value;
use xqueue_core::codec::encode_js_safe_value;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{BackoffConfig, FieldsToUpdate, MAX_DEFERRED_FAILURE_LEN, MAX_JOB_DURATION_MS};

const MAX_JOB_ATTEMPTS: f64 = 2_147_483_647.0;

fn has_forbidden_keys(entries: &[(Value, Value)]) -> bool {
    entries
        .iter()
        .any(|(k, _)| matches!(k.as_str(), Some("__proto__" | "constructor" | "prototype")))
}

fn apply_option_source(source: &[(Value, Value)], out: &mut FieldsToUpdate) {
    if let Some(p) = map_get(source, "priority")
        .and_then(parse_strict_number)
        .filter(|n| n.is_finite())
    {
        out.priority = Some(p);
    }
    if let Some(d) = map_get(source, "delay")
        .and_then(parse_strict_number)
        .filter(|n| n.is_finite() && *n >= 0.0)
    {
        let cap = MAX_JOB_DURATION_MS as f64;
        out.delay = Some(d.min(cap).trunc() as i64);
    }
    let raw_attempts = map_get(source, "maxAttempts").or_else(|| map_get(source, "attempts"));
    if let Some(a) = raw_attempts
        .and_then(parse_strict_number)
        .filter(|n| n.is_finite())
    {
        let count = if a <= 1.0 {
            1u32
        } else {
            a.ceil().min(MAX_JOB_ATTEMPTS) as u32
        };
        out.max_attempts = Some(count);
    }
    if let Some(raw_b) = map_get(source, "backoff") {
        if let Some(n) = parse_strict_number(raw_b).filter(|n| n.is_finite() && *n >= 0.0) {
            out.backoff = Some(n);
            out.backoff_config = None;
        } else if let Value::Map(bm) = raw_b
            && let Some(kind) = get_str(bm, "type").filter(|s| !s.trim().is_empty())
        {
            let delay = map_get(bm, "delay")
                .and_then(parse_strict_number)
                .filter(|n| n.is_finite() && *n >= 0.0)
                .unwrap_or(1000.0);
            let max_delay = map_get(bm, "maxDelay")
                .and_then(parse_strict_number)
                .filter(|n| n.is_finite() && *n >= 0.0);
            let jitter = map_get(bm, "jitter")
                .and_then(parse_strict_number)
                .filter(|n| n.is_finite())
                .map(|j| j.clamp(0.0, 1.0));
            out.backoff = Some(delay);
            out.backoff_config = Some(BackoffConfig {
                kind: kind.to_string(),
                delay,
                max_delay,
                jitter,
            });
        }
    }
}

/// Validate and parse BullMQ v6 `fieldsToUpdate` (nested `opts`, `attempts` alias, float/object `progress`, forbidden keys).
pub(super) fn parse_fields_to_update(entries: &[(Value, Value)]) -> XResult<Option<FieldsToUpdate>> {
    let Some(raw) = map_get(entries, "fieldsToUpdate") else {
        return Ok(None);
    };
    if raw.is_nil() {
        return Ok(None);
    }
    let Value::Map(fm) = raw else {
        return Err(XQueueError::Validation(
            "fieldsToUpdate must be a plain object".into(),
        ));
    };
    if has_forbidden_keys(fm) {
        return Err(XQueueError::Validation(
            "fieldsToUpdate contains forbidden key".into(),
        ));
    }
    let nested_opts = match map_get(fm, "opts") {
        None | Some(Value::Nil) => None,
        Some(Value::Map(om)) => {
            if has_forbidden_keys(om) {
                return Err(XQueueError::Validation(
                    "fieldsToUpdate.opts contains forbidden key".into(),
                ));
            }
            Some(om.as_slice())
        }
        Some(_) => {
            return Err(XQueueError::Validation(
                "fieldsToUpdate.opts must be a plain object".into(),
            ));
        }
    };
    let mut out = FieldsToUpdate::default();
    if let Some(d) = map_get(fm, "data") {
        out.data_msgpack = Some(encode_js_safe_value(d)?.into_boxed_slice());
    }
    if let Some(pv) = map_get(fm, "progress") {
        if let Some(n) = parse_strict_number(pv)
            && !n.is_finite()
        {
            return Err(XQueueError::Validation(
                "fieldsToUpdate.progress must be a finite number".into(),
            ));
        }
        let explicit_msg = get_str(fm, "progressMessage").map(ToString::to_string);
        let (p, m) = normalize_progress(Some(pv), explicit_msg);
        out.progress = Some(p);
        if m.is_some() {
            out.progress_message = Some(m);
        }
    }
    if let Some(pm) = map_get(fm, "progressMessage") {
        if pm.is_nil() {
            out.progress_message = Some(None);
        } else if let Some(s) = pm.as_str() {
            out.progress_message = Some(Some(s.to_string()));
        }
    }
    if let Some(df) = map_get(fm, "deferredFailure") {
        if df.is_nil() {
            out.deferred_failure = Some(None);
        } else if let Some(s) = df.as_str() {
            if s.len() > MAX_DEFERRED_FAILURE_LEN {
                return Err(XQueueError::Validation(format!(
                    "fieldsToUpdate.deferredFailure exceeds maximum length of {MAX_DEFERRED_FAILURE_LEN}"
                )));
            }
            out.deferred_failure = if s.is_empty() {
                Some(None)
            } else {
                Some(Some(s.to_string()))
            };
        } else {
            return Err(XQueueError::Validation(
                "fieldsToUpdate.deferredFailure must be a string".into(),
            ));
        }
    }
    if let Some(om) = nested_opts {
        apply_option_source(om, &mut out);
    }
    apply_option_source(fm, &mut out);
    Ok(Some(out))
}
