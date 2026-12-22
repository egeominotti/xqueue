use crate::error::{XQueueError, XResult};
use crate::types::{BackoffConfig, JobInput, KeepJobsPolicy};
use rmpv::Value;

/// Parse `KeepJobsPolicy` from a wire `rmpv::Value`.
pub fn parse_keep_jobs_policy(val: &Value, field: &str) -> XResult<KeepJobsPolicy> {
    match val {
        Value::Nil => Ok(KeepJobsPolicy::Bool(false)),
        Value::Boolean(b) => Ok(KeepJobsPolicy::Bool(*b)),
        Value::Integer(i) => {
            let n = i
                .as_i64()
                .ok_or_else(|| XQueueError::validation(format!("Invalid {field} count")))?;
            if n < -1 {
                return Err(XQueueError::validation(format!(
                    "{field} count must be >= -1"
                )));
            }
            Ok(KeepJobsPolicy::Count(n))
        }
        Value::F32(f) => {
            let v = *f as f64;
            if !v.is_finite() || v.fract() != 0.0 || v < -1.0 {
                return Err(XQueueError::validation(format!(
                    "{field} count must be an integer >= -1"
                )));
            }
            Ok(KeepJobsPolicy::Count(v as i64))
        }
        Value::F64(f) => {
            if !f.is_finite() || f.fract() != 0.0 || *f < -1.0 {
                return Err(XQueueError::validation(format!(
                    "{field} count must be an integer >= -1"
                )));
            }
            Ok(KeepJobsPolicy::Count(*f as i64))
        }
        Value::Map(entries) => {
            let mut age = None;
            let mut count = None;
            let mut limit = None;
            for (k, v) in entries {
                let Some(ks) = k.as_str() else { continue };
                match ks {
                    "age" if !v.is_nil() => {
                        let a = as_f64_strict(v).ok_or_else(|| {
                            XQueueError::validation(format!("Invalid {field}.age"))
                        })?;
                        if !a.is_finite() || a < 0.0 {
                            return Err(XQueueError::validation(format!(
                                "{field}.age must be >= 0"
                            )));
                        }
                        age = Some(a);
                    }
                    "count" if !v.is_nil() => {
                        let c = as_i64_strict(v).ok_or_else(|| {
                            XQueueError::validation(format!("Invalid {field}.count"))
                        })?;
                        if c < -1 {
                            return Err(XQueueError::validation(format!(
                                "{field}.count must be >= -1"
                            )));
                        }
                        count = Some(c);
                    }
                    "limit" if !v.is_nil() => {
                        let l = as_i64_strict(v).ok_or_else(|| {
                            XQueueError::validation(format!("Invalid {field}.limit"))
                        })?;
                        if l < 1 {
                            return Err(XQueueError::validation(format!(
                                "{field}.limit must be >= 1"
                            )));
                        }
                        limit = Some(l);
                    }
                    _ => {}
                }
            }
            Ok(KeepJobsPolicy::Rule { age, count, limit })
        }
        _ => Err(XQueueError::validation(format!(
            "Invalid {field} retention policy"
        ))),
    }
}

#[inline]
pub fn as_f64_strict(v: &Value) -> Option<f64> {
    match v {
        Value::Integer(i) => i.as_f64(),
        Value::F32(f) => Some(*f as f64),
        Value::F64(f) => Some(*f),
        _ => None,
    }
}

#[inline]
pub fn as_i64_strict(v: &Value) -> Option<i64> {
    match v {
        Value::Integer(i) => i.as_i64(),
        Value::F32(f) if f.is_finite() && f.fract() == 0.0 => Some(*f as i64),
        Value::F64(f)
            if f.is_finite()
                && f.fract() == 0.0
                && *f >= i64::MIN as f64
                && *f <= i64::MAX as f64 =>
        {
            Some(*f as i64)
        }
        _ => None,
    }
}

pub(super) fn parse_backoff_value(v: &Value, input: &mut JobInput) -> XResult<()> {
    match v {
        Value::Map(bmap) => {
            let mut kind: Option<String> = None;
            let mut delay = 1000.0;
            let mut max_delay = None;
            let mut jitter = None;
            for (bk, bv) in bmap {
                let Some(bks) = bk.as_str() else { continue };
                if bv.is_nil() {
                    continue;
                }
                match bks {
                    "type" => {
                        let s = bv.as_str().ok_or_else(|| {
                            XQueueError::validation("backoff.type must be a non-empty string")
                        })?;
                        if s.trim().is_empty() {
                            return Err(XQueueError::validation(
                                "backoff.type must be a non-empty string",
                            ));
                        }
                        kind = Some(s.to_string());
                    }
                    "delay" => {
                        delay = as_f64_strict(bv).ok_or_else(|| {
                            XQueueError::validation("backoff.delay must be a number")
                        })?;
                    }
                    "maxDelay" => {
                        max_delay = Some(as_f64_strict(bv).ok_or_else(|| {
                            XQueueError::validation("backoff.maxDelay must be a number")
                        })?);
                    }
                    "jitter" => {
                        jitter = Some(as_f64_strict(bv).ok_or_else(|| {
                            XQueueError::validation("backoff.jitter must be a number")
                        })?);
                    }
                    _ => {}
                }
            }
            let kind = kind.ok_or_else(|| {
                XQueueError::validation("backoff.type must be a non-empty string")
            })?;
            let cfg = BackoffConfig {
                kind,
                delay,
                max_delay,
                jitter,
            };
            input.backoff = cfg.delay;
            input.backoff_config = Some(cfg);
        }
        _ => {
            let b = as_f64_strict(v)
                .ok_or_else(|| XQueueError::validation("backoff must be a number or object"))?;
            input.backoff = b;
        }
    }
    Ok(())
}
