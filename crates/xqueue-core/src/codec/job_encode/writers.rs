use super::encode_job::encode_job_into;
use crate::codec::js_safe::{msgpack_bytes_to_json, write_js_safe_i64, write_js_safe_u64};
use crate::types::{BackoffConfig, DlqEntry, Job, JobTelemetry, JobTimelineEntry, KeepJobsPolicy};
use std::io::Write;

#[inline]
pub(super) fn write_str_fast<W: Write>(w: &mut W, s: &str) -> std::io::Result<()> {
    let b = s.as_bytes();
    let len = b.len();
    if len < 32 {
        w.write_all(&[0xa0 | (len as u8)])?;
        return w.write_all(b);
    }
    if len <= 255 {
        w.write_all(&[0xd9, len as u8])?;
        return w.write_all(b);
    }
    rmp::encode::write_str(w, s).map_err(|e| std::io::Error::other(e.to_string()))
}

#[inline]
pub(super) fn write_raw_kv_i64<W: Write>(w: &mut W, raw_k: &[u8], v: i64) -> std::io::Result<()> {
    w.write_all(raw_k)?;
    write_js_safe_i64(w, v)
}

#[inline]
pub(super) fn write_raw_kv_opt_i64<W: Write>(
    w: &mut W,
    raw_k: &[u8],
    v: Option<i64>,
) -> std::io::Result<()> {
    w.write_all(raw_k)?;
    match v {
        Some(n) => write_js_safe_i64(w, n),
        None => w.write_all(&[0xc0]),
    }
}

#[inline]
pub(super) fn write_raw_kv_u64<W: Write>(w: &mut W, raw_k: &[u8], v: u64) -> std::io::Result<()> {
    w.write_all(raw_k)?;
    write_js_safe_u64(w, v)
}

#[inline]
pub(super) fn write_raw_kv_f64_compact<W: Write>(
    w: &mut W,
    raw_k: &[u8],
    v: f64,
) -> std::io::Result<()> {
    w.write_all(raw_k)?;
    if v.fract() == 0.0 && v >= i32::MIN as f64 && v <= i32::MAX as f64 {
        rmp::encode::write_sint(w, v as i64)?;
    } else {
        rmp::encode::write_f64(w, v)?;
    }
    Ok(())
}

#[inline]
pub(super) fn write_kv_str<W: Write>(w: &mut W, k: &str, v: &str) -> std::io::Result<()> {
    write_str_fast(w, k)?;
    write_str_fast(w, v)
}

#[inline]
pub(super) fn write_kv_opt_str<W: Write>(
    w: &mut W,
    k: &str,
    v: Option<&str>,
) -> std::io::Result<()> {
    write_str_fast(w, k)?;
    match v {
        Some(s) => write_str_fast(w, s),
        None => w.write_all(&[0xc0]),
    }
}

#[inline]
pub(super) fn write_kv_bool<W: Write>(w: &mut W, k: &str, v: bool) -> std::io::Result<()> {
    write_str_fast(w, k)?;
    w.write_all(&[if v { 0xc3 } else { 0xc2 }])
}

#[inline]
pub(super) fn write_kv_i64<W: Write>(w: &mut W, k: &str, v: i64) -> std::io::Result<()> {
    write_str_fast(w, k)?;
    write_js_safe_i64(w, v)
}

#[inline]
pub(super) fn write_kv_opt_i64<W: Write>(
    w: &mut W,
    k: &str,
    v: Option<i64>,
) -> std::io::Result<()> {
    write_str_fast(w, k)?;
    match v {
        Some(n) => write_js_safe_i64(w, n),
        None => w.write_all(&[0xc0]),
    }
}

#[inline]
pub(super) fn write_kv_u64<W: Write>(w: &mut W, k: &str, v: u64) -> std::io::Result<()> {
    write_str_fast(w, k)?;
    write_js_safe_u64(w, v)
}

#[inline]
pub(super) fn write_kv_f64_compact<W: Write>(w: &mut W, k: &str, v: f64) -> std::io::Result<()> {
    write_str_fast(w, k)?;
    if v.fract() == 0.0 && v >= i32::MIN as f64 && v <= i32::MAX as f64 {
        rmp::encode::write_sint(w, v as i64)?;
    } else {
        rmp::encode::write_f64(w, v)?;
    }
    Ok(())
}

pub(super) fn write_backoff_config<W: Write>(
    w: &mut W,
    cfg: Option<&BackoffConfig>,
) -> std::io::Result<()> {
    write_str_fast(w, "backoffConfig")?;
    match cfg {
        Some(cfg) => {
            let n = 2u32 + u32::from(cfg.max_delay.is_some()) + u32::from(cfg.jitter.is_some());
            rmp::encode::write_map_len(w, n)?;
            write_kv_str(w, "type", &cfg.kind)?;
            write_kv_f64_compact(w, "delay", cfg.delay)?;
            if let Some(md) = cfg.max_delay { write_kv_f64_compact(w, "maxDelay", md)?; }
            if let Some(j) = cfg.jitter { write_kv_f64_compact(w, "jitter", j)?; }
        }
        None => w.write_all(&[0xc0])?,
    }
    Ok(())
}

pub(super) fn write_inline_timeline<W: Write>(
    w: &mut W,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    worker: Option<&str>,
) -> std::io::Result<()> {
    let count = u32::from(started_at.is_some()) + u32::from(completed_at.is_some());
    w.write_all(b"\xa8timeline")?;
    rmp::encode::write_array_len(w, count)?;
    let n = 3u32 + u32::from(worker.is_some());
    if let Some(st) = started_at {
        rmp::encode::write_map_len(w, n)?;
        w.write_all(b"\xa5state\xa6active")?;
        write_raw_kv_i64(w, b"\xa9timestamp", st)?;
        w.write_all(b"\xa7attempt\x01")?;
        if let Some(wk) = worker { w.write_all(b"\xa6worker")?; write_str_fast(w, wk)?; }
    }
    if let Some(ct) = completed_at {
        rmp::encode::write_map_len(w, n)?;
        w.write_all(b"\xa5state\xa9completed")?;
        write_raw_kv_i64(w, b"\xa9timestamp", ct)?;
        w.write_all(b"\xa7attempt\x01")?;
        if let Some(wk) = worker { w.write_all(b"\xa6worker")?; write_str_fast(w, wk)?; }
    }
    Ok(())
}

pub(super) fn write_timeline<W: Write>(
    w: &mut W,
    timeline: &[JobTimelineEntry],
) -> std::io::Result<()> {
    w.write_all(b"\xa8timeline")?;
    rmp::encode::write_array_len(w, timeline.len() as u32)?;
    for entry in timeline {
        let n = 2u32
            + u32::from(entry.attempt.is_some())
            + u32::from(entry.worker.is_some())
            + u32::from(entry.error.is_some());
        rmp::encode::write_map_len(w, n)?;
        write_kv_str(w, "state", &entry.state)?;
        write_kv_i64(w, "timestamp", entry.timestamp)?;
        if let Some(att) = entry.attempt { write_kv_u64(w, "attempt", att as u64)?; }
        if let Some(ref wk) = entry.worker { write_kv_str(w, "worker", wk)?; }
        if let Some(ref err) = entry.error { write_kv_str(w, "error", err)?; }
    }
    Ok(())
}

pub(super) fn write_telemetry<W: Write>(w: &mut W, tel: &JobTelemetry) -> std::io::Result<()> {
    let n = u32::from(tel.metadata.is_some()) + u32::from(tel.omit_context.is_some());
    write_str_fast(w, "telemetry")?;
    rmp::encode::write_map_len(w, n)?;
    if let Some(ref m) = tel.metadata { write_kv_str(w, "metadata", m)?; }
    if let Some(oc) = tel.omit_context { write_kv_bool(w, "omitContext", oc)?; }
    Ok(())
}

/// Encode a `DlqEntry` directly into MessagePack bytes.
pub fn encode_dlq_entry_into<W: Write>(w: &mut W, entry: &DlqEntry) -> std::io::Result<()> {
    rmp::encode::write_map_len(w, 9)?;
    rmp::encode::write_str(w, "job")?;
    encode_job_into(w, &entry.job, false)?;
    write_kv_i64(w, "enteredAt", entry.entered_at)?;
    write_kv_str(w, "reason", entry.reason.as_str())?;
    write_kv_opt_str(w, "error", entry.error.as_deref())?;
    rmp::encode::write_str(w, "attempts")?;
    rmp::encode::write_array_len(w, entry.attempts.len() as u32)?;
    for a in &entry.attempts {
        rmp::encode::write_map_len(w, 6)?;
        write_kv_u64(w, "attempt", a.attempt as u64)?;
        write_kv_i64(w, "startedAt", a.started_at)?;
        write_kv_i64(w, "failedAt", a.failed_at)?;
        write_kv_str(w, "reason", a.reason.as_str())?;
        write_kv_opt_str(w, "error", a.error.as_deref())?;
        write_kv_i64(w, "duration", a.duration)?;
    }
    write_kv_u64(w, "retryCount", entry.retry_count as u64)?;
    write_kv_opt_i64(w, "lastRetryAt", entry.last_retry_at)?;
    write_kv_opt_i64(w, "nextRetryAt", entry.next_retry_at)?;
    write_kv_opt_i64(w, "expiresAt", entry.expires_at)?;
    Ok(())
}

pub(super) fn write_keep_jobs_policy<W: Write>(
    w: &mut W,
    key: &str,
    policy: &KeepJobsPolicy,
) -> std::io::Result<()> {
    match policy {
        KeepJobsPolicy::Bool(b) => write_kv_bool(w, key, *b),
        KeepJobsPolicy::Count(c) => write_kv_i64(w, key, *c),
        KeepJobsPolicy::Rule { age, count, limit } => {
            let n = u32::from(age.is_some())
                + u32::from(count.is_some())
                + u32::from(limit.is_some());
            rmp::encode::write_str(w, key)?;
            rmp::encode::write_map_len(w, n)?;
            if let Some(a) = age {
                write_kv_f64_compact(w, "age", *a)?;
            }
            if let Some(c) = count {
                write_kv_i64(w, "count", *c)?;
            }
            if let Some(l) = limit {
                write_kv_i64(w, "limit", *l)?;
            }
            Ok(())
        }
    }
}

/// Materialize a `Job` as `serde_json::Value` including decoded `data` (for HTTP REST & MCP).
pub fn job_to_json_value(job: &Job) -> serde_json::Value {
    let mut val = serde_json::to_value(job).unwrap_or(serde_json::Value::Null);
    if let serde_json::Value::Object(ref mut map) = val {
        map.insert("data".to_string(), msgpack_bytes_to_json(&job.data_msgpack));
        if let Some(ref cp) = job.checkpoint_result_msgpack {
            map.insert("checkpointResult".to_string(), msgpack_bytes_to_json(cp));
        }
        if let Some(ref rv) = job.returnvalue_msgpack {
            map.insert("returnvalue".to_string(), msgpack_bytes_to_json(rv));
        }
    }
    val
}

/// Materialize a `DlqEntry` as `serde_json::Value` with `entry.job.data` decoded via `job_to_json_value`.
pub fn dlq_entry_to_json_value(entry: &DlqEntry) -> serde_json::Value {
    let mut val = serde_json::to_value(entry).unwrap_or(serde_json::Value::Null);
    if let serde_json::Value::Object(ref mut map) = val {
        map.insert("job".to_string(), job_to_json_value(&entry.job));
    }
    val
}
