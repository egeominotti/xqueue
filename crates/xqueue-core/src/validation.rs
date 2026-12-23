//! Canonical option & argument validation matching xqueue's `validateJobOptions` & bounds.

use crate::error::{XQueueError, XResult};
use crate::types::{
    BackoffConfig, DeduplicationPolicy, JobInput, KeepJobsPolicy, MAX_BACKOFF_DELAY_MS,
    MAX_DEFERRED_FAILURE_LEN, MAX_GROUP_ID_LEN, MAX_GROUP_PRIORITY, MAX_JOB_DURATION_MS,
    MAX_QUEUE_NAME_LEN, MAX_SAFE_INTEGER, MAX_TAG_UTF16_LEN, MAX_TAGS, MAX_TELEMETRY_METADATA_LEN,
};
use ahash::AHashSet;

/// Validate queue name: non-empty, <= 256 chars, `^[a-zA-Z0-9_\-.:]+$`.
pub fn validate_queue_name(queue: &str) -> XResult<()> {
    if queue.is_empty() {
        return Err(XQueueError::validation("Queue name cannot be empty"));
    }
    if queue.len() > MAX_QUEUE_NAME_LEN {
        return Err(XQueueError::validation(format!(
            "Queue name exceeds maximum length of {MAX_QUEUE_NAME_LEN}"
        )));
    }
    if !queue
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
    {
        return Err(XQueueError::validation(format!(
            "Invalid queue name '{queue}': only [a-zA-Z0-9_-.:] allowed"
        )));
    }
    Ok(())
}

/// Validate group ID: non-empty, <= 256 UTF-16 code units, no NUL character.
pub fn validate_group_id(group_id: &str) -> XResult<()> {
    if group_id.is_empty() { return Err(XQueueError::validation("groupId cannot be empty")); }
    let len = if group_id.is_ascii() { group_id.len() } else { group_id.encode_utf16().count() };
    if len > MAX_GROUP_ID_LEN {
        return Err(XQueueError::validation(format!("groupId exceeds maximum length of {MAX_GROUP_ID_LEN}")));
    }
    if group_id.as_bytes().contains(&0) {
        return Err(XQueueError::validation("groupId cannot contain NUL characters"));
    }
    Ok(())
}

#[inline]
fn validate_single_tag(t: &str) -> XResult<()> {
    if t.is_empty() { return Err(XQueueError::validation("Tag cannot be empty")); }
    if t.as_bytes().contains(&0) { return Err(XQueueError::validation("Tag cannot contain NUL characters")); }
    let len = if t.is_ascii() { t.len() } else { t.encode_utf16().count() };
    if len > MAX_TAG_UTF16_LEN {
        return Err(XQueueError::validation(format!("Tag exceeds maximum length of {MAX_TAG_UTF16_LEN}")));
    }
    Ok(())
}

/// Validate and deduplicate capability tags in place (zero allocs for <= 16 tags).
pub fn validate_and_dedup_tags_in_place(tags: &mut Vec<String>) -> XResult<()> {
    if tags.len() > MAX_TAGS {
        return Err(XQueueError::validation(format!("tags cannot exceed {MAX_TAGS} entries")));
    }
    for t in tags.iter() { validate_single_tag(t)?; }
    if tags.len() <= 1 { return Ok(()); }
    if tags.len() <= 16 {
        let mut w = 1usize;
        for i in 1..tags.len() {
            if !tags[..w].iter().any(|p| p == &tags[i]) {
                if w != i { tags.swap(w, i); }
                w += 1;
            }
        }
        tags.truncate(w);
        return Ok(());
    }
    let mut keep = vec![false; tags.len()];
    {
        let mut seen: AHashSet<&str> = AHashSet::with_capacity(tags.len());
        for (i, t) in tags.iter().enumerate() { keep[i] = seen.insert(t.as_str()); }
    }
    let mut idx = 0usize;
    tags.retain(|_| { let k = keep[idx]; idx += 1; k });
    Ok(())
}

/// Validate and deduplicate capability tags (preserving insertion order).
pub fn validate_and_dedup_tags(tags: &[String]) -> XResult<Vec<String>> {
    let mut out = tags.to_vec();
    validate_and_dedup_tags_in_place(&mut out)?;
    Ok(out)
}

/// Validate optional `workerName`: trimmed, non-empty, 1..=256 UTF-16 code units, no NUL.
pub fn validate_worker_name(name: &str) -> XResult<String> {
    let trimmed = name.trim();
    if trimmed.is_empty() { return Err(XQueueError::validation("workerName cannot be empty")); }
    if trimmed.as_bytes().contains(&0) {
        return Err(XQueueError::validation("workerName cannot contain NUL characters"));
    }
    let len = if trimmed.is_ascii() { trimmed.len() } else { trimmed.encode_utf16().count() };
    if len > 256 {
        return Err(XQueueError::validation("workerName exceeds maximum length of 256"));
    }
    Ok(trimmed.to_string())
}

/// Clamp finite millisecond duration to `[-MAX_JOB_DURATION_MS, MAX_JOB_DURATION_MS]`.
#[inline]
pub fn clamp_duration_ms(v: f64) -> XResult<i64> {
    if !v.is_finite() {
        return Err(XQueueError::validation("Duration must be a finite number"));
    }
    let clamped = v.clamp(-(MAX_JOB_DURATION_MS as f64), MAX_JOB_DURATION_MS as f64);
    Ok(clamped.trunc() as i64)
}

/// Validate `BackoffConfig` bounds (rejects jitter outside `[0, 1]`, negative delay, maxDelay > 24h).
pub fn validate_backoff_config(cfg: &BackoffConfig) -> XResult<()> {
    if cfg.kind.trim().is_empty() {
        return Err(XQueueError::validation(
            "backoff.type must be a non-empty string",
        ));
    }
    if !cfg.delay.is_finite() || cfg.delay < 0.0 {
        return Err(XQueueError::validation(
            "backoff.delay must be a finite number >= 0",
        ));
    }
    if let Some(max_d) = cfg.max_delay
        && (!max_d.is_finite() || max_d < 0.0 || max_d > MAX_BACKOFF_DELAY_MS as f64)
    {
        return Err(XQueueError::validation(format!(
            "backoff.maxDelay must be in 0..={MAX_BACKOFF_DELAY_MS}"
        )));
    }
    if let Some(j) = cfg.jitter
        && (!j.is_finite() || !(0.0..=1.0).contains(&j))
    {
        return Err(XQueueError::validation(
            "backoff.jitter must be a finite number in 0..=1",
        ));
    }
    Ok(())
}

/// Validate `KeepJobsPolicy` bounds.
pub fn validate_keep_jobs(policy: &KeepJobsPolicy, field: &str) -> XResult<()> {
    match policy {
        KeepJobsPolicy::Bool(_) => Ok(()),
        KeepJobsPolicy::Count(c) if *c < -1 => {
            Err(XQueueError::validation(format!("{field} count must be >= -1")))
        }
        KeepJobsPolicy::Count(_) => Ok(()),
        KeepJobsPolicy::Rule { age, count, limit } => {
            if age.is_some_and(|a| !a.is_finite() || a < 0.0) {
                return Err(XQueueError::validation(format!("{field}.age must be a finite number >= 0")));
            }
            if count.is_some_and(|c| c < -1) {
                return Err(XQueueError::validation(format!("{field}.count must be >= -1")));
            }
            if limit.is_some_and(|l| l < 1) {
                return Err(XQueueError::validation(format!("{field}.limit must be >= 1")));
            }
            Ok(())
        }
    }
}

/// Validate `JobInput` options matching xqueue's `validateJobOptions` and normalize bounds.
pub fn validate_and_normalize_job_input(input: &mut JobInput) -> XResult<()> {
    if !input.priority.is_finite() {
        return Err(XQueueError::validation("priority must be a finite number"));
    }
    if let Some(ref gid) = input.group_id {
        validate_group_id(gid)?;
        if input.priority.fract() != 0.0
            || input.priority < 0.0
            || input.priority > MAX_GROUP_PRIORITY as f64
        {
            return Err(XQueueError::validation(format!(
                "Grouped job priority must be an integer in 0..={MAX_GROUP_PRIORITY}"
            )));
        }
    }
    if let Some(ms) = input.group_max_size
        && (ms == 0 || ms as i64 > MAX_SAFE_INTEGER)
    {
        return Err(XQueueError::validation(
            "groupMaxSize must be a positive safe integer",
        ));
    }

    if input.delay != 0 {
        input.delay = input.delay.clamp(-MAX_JOB_DURATION_MS, MAX_JOB_DURATION_MS);
    }
    if input.max_attempts == 0 {
        input.max_attempts = 1;
    } else if input.max_attempts > i32::MAX as u32 {
        input.max_attempts = i32::MAX as u32;
    }
    if !input.backoff.is_finite() || input.backoff < 0.0 {
        return Err(XQueueError::validation("backoff must be a finite number >= 0"));
    }
    if let Some(ref cfg) = input.backoff_config {
        validate_backoff_config(cfg)?;
    }
    if let Some(ttl) = input.ttl {
        if ttl < 0 { return Err(XQueueError::validation("ttl must be >= 0")); }
        input.ttl = Some(ttl.min(MAX_JOB_DURATION_MS));
    }
    if let Some(timeout) = input.timeout {
        if timeout < 0 { return Err(XQueueError::validation("timeout must be >= 0")); }
        input.timeout = Some(timeout.min(MAX_JOB_DURATION_MS));
    }
    if input.weight == 0 || input.weight > MAX_SAFE_INTEGER as u64 {
        return Err(XQueueError::validation(format!(
            "weight must be a positive safe integer in 1..={MAX_SAFE_INTEGER}"
        )));
    }

    if let Some(ref df) = input.deferred_failure {
        let len = if df.is_ascii() { df.len() } else { df.encode_utf16().count() };
        if len > MAX_DEFERRED_FAILURE_LEN {
            return Err(XQueueError::validation(format!(
                "deferredFailure exceeds maximum length of {MAX_DEFERRED_FAILURE_LEN}"
            )));
        }
    }
    if let Some(ref tel) = input.telemetry
        && let Some(ref meta) = tel.metadata
    {
        let len = if meta.is_ascii() { meta.len() } else { meta.encode_utf16().count() };
        if len > MAX_TELEMETRY_METADATA_LEN {
            return Err(XQueueError::validation(format!(
                "telemetry.metadata exceeds maximum length of {MAX_TELEMETRY_METADATA_LEN}"
            )));
        }
    }

    if !input.tags.is_empty() {
        validate_and_dedup_tags_in_place(&mut input.tags)?;
    }

    validate_keep_jobs(&input.remove_on_complete, "removeOnComplete")?;
    validate_keep_jobs(&input.remove_on_fail, "removeOnFail")?;

    if let Some(ref mut dedup) = input.dedup
        && let Some(ttl) = dedup.ttl
    {
        dedup.ttl = Some(ttl.clamp(-MAX_JOB_DURATION_MS, MAX_JOB_DURATION_MS));
    }

    if let Some(ref mut rep) = input.repeat
        && let Some(ev) = rep.every
    {
        if ev <= 0 {
            return Err(XQueueError::validation(
                "repeat.every must be a positive finite number",
            ));
        }
        rep.every = Some(ev.min(MAX_JOB_DURATION_MS));
    }

    if let Some(ts) = input.timestamp
        && !(-MAX_JOB_DURATION_MS..=MAX_JOB_DURATION_MS).contains(&ts)
    {
        return Err(XQueueError::validation("timestamp out of bounds"));
    }

    // Mutually exclusive flow child-failure policies when explicitly combined in PUSHF (checked in PUSHF too).
    Ok(())
}

/// Validate a deduplication policy struct.
pub fn normalize_dedup_policy(d: &mut DeduplicationPolicy) {
    if let Some(ttl) = d.ttl {
        d.ttl = Some(ttl.clamp(-MAX_JOB_DURATION_MS, MAX_JOB_DURATION_MS));
    }
}
