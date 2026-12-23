//! Zero-JSON compact binary codec (`XQP2`) for PostgreSQL `xqueue_jobs.payload`.
//! Eliminates `serde_json` on hot `PUSH`/`PUSHB`/`PULLB`/`ACKB` paths with 100% lossless
//! round-trip fidelity (rare nested options spill into a single trailing JSON blob only if set).

use serde::{Deserialize, Serialize};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    BackoffConfig, CompactJobId, Job, JobState, JobTelemetry, JobTimelineEntry, KeepJobsPolicy,
    RepeatConfig,
};

pub(super) const PG_JOB_MAGIC_V2: &[u8; 4] = b"XQP2";

#[derive(Default, Serialize, Deserialize)]
struct ColdFields {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backoff_config: Option<BackoffConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    manually_parked: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stacktrace: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    remove_on_complete: Option<KeepJobsPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    remove_on_fail: Option<KeepJobsPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repeat: Option<RepeatConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keep_logs: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    size_limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deduplication_keep_last_if_active: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deduplication_reschedule: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    telemetry: Option<JobTelemetry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    timeline: Vec<JobTimelineEntry>,
}

#[inline]
fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}
#[inline]
fn put_str(out: &mut Vec<u8>, s: &str) { put_bytes(out, s.as_bytes()); }
#[inline]
fn put_id(out: &mut Vec<u8>, id: &CompactJobId) { id.with_str(|s| put_str(out, s)); }
#[inline]
fn trunc_err() -> XQueueError { XQueueError::Storage("Truncated XQP2 payload".into()) }

#[inline]
fn get_u8(b: &[u8], p: &mut usize) -> XResult<u8> {
    let v = *b.get(*p).ok_or_else(trunc_err)?;
    *p += 1;
    Ok(v)
}
#[inline]
fn get_u16(b: &[u8], p: &mut usize) -> XResult<u16> {
    let s = b.get(*p..*p + 2).ok_or_else(trunc_err)?;
    *p += 2;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}
#[inline]
fn get_u32(b: &[u8], p: &mut usize) -> XResult<u32> {
    let s = b.get(*p..*p + 4).ok_or_else(trunc_err)?;
    *p += 4;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}
#[inline]
fn get_u64(b: &[u8], p: &mut usize) -> XResult<u64> {
    let s = b.get(*p..*p + 8).ok_or_else(trunc_err)?;
    *p += 8;
    Ok(u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]))
}
#[inline]
fn get_i64(b: &[u8], p: &mut usize) -> XResult<i64> { Ok(get_u64(b, p)? as i64) }
#[inline]
fn get_f64(b: &[u8], p: &mut usize) -> XResult<f64> { Ok(f64::from_bits(get_u64(b, p)?)) }

#[inline]
fn get_bytes<'a>(b: &'a [u8], p: &mut usize) -> XResult<&'a [u8]> {
    let len = get_u32(b, p)? as usize;
    let end = p.checked_add(len).ok_or_else(trunc_err)?;
    let s = b.get(*p..end).ok_or_else(trunc_err)?;
    *p = end;
    Ok(s)
}
#[inline]
fn get_str(b: &[u8], p: &mut usize) -> XResult<String> {
    std::str::from_utf8(get_bytes(b, p)?)
        .map(str::to_owned)
        .map_err(|e| XQueueError::Storage(format!("Invalid XQP2 UTF-8: {e}")))
}
#[inline]
fn get_id(b: &[u8], p: &mut usize) -> XResult<CompactJobId> {
    let s = std::str::from_utf8(get_bytes(b, p)?)
        .map_err(|e| XQueueError::Storage(format!("Invalid XQP2 id UTF-8: {e}")))?;
    Ok(CompactJobId::from_str_smart(s))
}
fn get_id_vec(b: &[u8], p: &mut usize) -> XResult<Vec<CompactJobId>> {
    let n = get_u32(b, p)? as usize;
    let mut v = Vec::with_capacity(n.min(4096));
    for _ in 0..n { v.push(get_id(b, p)?); }
    Ok(v)
}
fn get_str_vec(b: &[u8], p: &mut usize) -> XResult<Vec<String>> {
    let n = get_u32(b, p)? as usize;
    let mut v = Vec::with_capacity(n.min(4096));
    for _ in 0..n { v.push(get_str(b, p)?); }
    Ok(v)
}

pub(super) fn encode_xqp2_job(job: &Job) -> Vec<u8> {
    let roc_nb = !matches!(job.remove_on_complete, KeepJobsPolicy::Bool(_));
    let rof_nb = !matches!(job.remove_on_fail, KeepJobsPolicy::Bool(_));
    let has_cold = roc_nb || rof_nb || job.backoff_config.is_some()
        || job.manually_parked.is_some() || job.stacktrace.is_some() || job.repeat.is_some()
        || job.keep_logs.is_some() || job.size_limit.is_some()
        || job.deduplication_keep_last_if_active.is_some()
        || job.deduplication_reschedule.is_some() || job.telemetry.is_some() || !job.timeline.is_empty();
    let flags: u16 = u16::from(job.lifo) | (u16::from(job.fail_parent_on_failure) << 1)
        | (u16::from(job.remove_dependency_on_failure) << 2) | (u16::from(job.continue_parent_on_failure) << 3)
        | (u16::from(job.ignore_dependency_on_failure) << 4) | (u16::from(job.deduplication_extend) << 5)
        | (u16::from(job.deduplication_replace) << 6) | (u16::from(job.durable) << 7)
        | (u16::from(matches!(job.remove_on_complete, KeepJobsPolicy::Bool(true))) << 8)
        | (u16::from(matches!(job.remove_on_fail, KeepJobsPolicy::Bool(true))) << 9);

    let opt: u32 = u32::from(job.started_at.is_some())
        | (u32::from(job.completed_at.is_some()) << 1) | (u32::from(job.attempts_started.is_some()) << 2)
        | (u32::from(job.ttl.is_some()) << 3) | (u32::from(job.timeout.is_some()) << 4)
        | (u32::from(job.stall_timeout.is_some()) << 5) | (u32::from(job.unique_key.is_some()) << 6)
        | (u32::from(job.cron_name.is_some()) << 7) | (u32::from(job.custom_id.is_some()) << 8)
        | (u32::from(job.group_id.is_some()) << 9) | (u32::from(job.progress_message.is_some()) << 10)
        | (u32::from(job.processed_by.is_some()) << 11) | (u32::from(job.deferred_failure.is_some()) << 12)
        | (u32::from(job.failed_reason.is_some()) << 13) | (u32::from(job.debounce_id.is_some()) << 14)
        | (u32::from(job.debounce_ttl.is_some()) << 15) | (u32::from(job.deduplication_ttl.is_some()) << 16)
        | (u32::from(job.weight.is_some()) << 17) | (u32::from(job.parent_id.is_some()) << 18)
        | (u32::from(job.deduplication_next_job.is_some()) << 19)
        | (u32::from(job.checkpoint_result_msgpack.is_some()) << 20)
        | (u32::from(!job.depends_on.is_empty()) << 21) | (u32::from(!job.children_ids.is_empty()) << 22)
        | (u32::from(!job.tags.is_empty()) << 23) | (u32::from(has_cold) << 24);

    let mut out = Vec::with_capacity(144 + job.queue.len() + job.name.len() + job.data_msgpack.len());
    out.extend_from_slice(PG_JOB_MAGIC_V2);
    out.extend_from_slice(&flags.to_le_bytes());
    out.extend_from_slice(&opt.to_le_bytes());
    out.push(job.progress);
    out.push(job.state.map_or(0, |s| (s as u8) + 1));
    out.extend_from_slice(&job.priority.to_bits().to_le_bytes());
    out.extend_from_slice(&job.created_at.to_le_bytes());
    out.extend_from_slice(&job.run_at.to_le_bytes());
    out.extend_from_slice(&job.backoff.to_bits().to_le_bytes());
    out.extend_from_slice(&job.last_heartbeat.to_le_bytes());
    out.extend_from_slice(&job.attempts.to_le_bytes());
    out.extend_from_slice(&job.max_attempts.to_le_bytes());
    out.extend_from_slice(&job.children_completed.to_le_bytes());
    out.extend_from_slice(&job.stall_count.to_le_bytes());
    out.extend_from_slice(&(job.stack_trace_limit as u32).to_le_bytes());
    put_id(&mut out, &job.id);
    put_str(&mut out, &job.queue);
    put_str(&mut out, &job.name);
    put_bytes(&mut out, &job.data_msgpack);

    if let Some(v) = job.started_at { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(v) = job.completed_at { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(v) = job.attempts_started { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(v) = job.ttl { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(v) = job.timeout { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(v) = job.stall_timeout { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(ref s) = job.unique_key { put_str(&mut out, s); }
    if let Some(ref s) = job.cron_name { put_str(&mut out, s); }
    if let Some(ref s) = job.custom_id { put_str(&mut out, s); }
    if let Some(ref s) = job.group_id { put_str(&mut out, s); }
    if let Some(ref s) = job.progress_message { put_str(&mut out, s); }
    if let Some(ref s) = job.processed_by { put_str(&mut out, s); }
    if let Some(ref s) = job.deferred_failure { put_str(&mut out, s); }
    if let Some(ref s) = job.failed_reason { put_str(&mut out, s); }
    if let Some(ref s) = job.debounce_id { put_str(&mut out, s); }
    if let Some(v) = job.debounce_ttl { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(v) = job.deduplication_ttl { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(v) = job.weight { out.extend_from_slice(&v.to_le_bytes()); }
    if let Some(ref id) = job.parent_id { put_id(&mut out, id); }
    if let Some(ref id) = job.deduplication_next_job { put_id(&mut out, id); }
    if let Some(ref cp) = job.checkpoint_result_msgpack { put_bytes(&mut out, cp); }
    if !job.depends_on.is_empty() {
        out.extend_from_slice(&(job.depends_on.len() as u32).to_le_bytes());
        for d in &job.depends_on { put_id(&mut out, d); }
    }
    if !job.children_ids.is_empty() {
        out.extend_from_slice(&(job.children_ids.len() as u32).to_le_bytes());
        for c in &job.children_ids { put_id(&mut out, c); }
    }
    if !job.tags.is_empty() {
        out.extend_from_slice(&(job.tags.len() as u32).to_le_bytes());
        for t in &job.tags { put_str(&mut out, t); }
    }
    if has_cold {
        let cold = ColdFields {
            backoff_config: job.backoff_config.clone(), manually_parked: job.manually_parked,
            stacktrace: job.stacktrace.clone(),
            remove_on_complete: roc_nb.then(|| job.remove_on_complete.clone()),
            remove_on_fail: rof_nb.then(|| job.remove_on_fail.clone()),
            repeat: job.repeat.clone(), keep_logs: job.keep_logs, size_limit: job.size_limit,
            deduplication_keep_last_if_active: job.deduplication_keep_last_if_active,
            deduplication_reschedule: job.deduplication_reschedule,
            telemetry: job.telemetry.clone(), timeline: job.timeline.clone(),
        };
        let _ = serde_json::to_writer(&mut out, &cold);
    }
    out
}

pub(super) fn decode_xqp2_job(b: &[u8]) -> XResult<Job> {
    let mut p = 4usize;
    let flags = get_u16(b, &mut p)?;
    let opt = get_u32(b, &mut p)?;
    let progress = get_u8(b, &mut p)?;
    let st_raw = get_u8(b, &mut p)?;
    let state = (st_raw > 0).then(|| JobState::from_u8(st_raw - 1));
    let (priority, created_at, run_at, backoff, last_heartbeat) = (
        get_f64(b, &mut p)?, get_i64(b, &mut p)?, get_i64(b, &mut p)?,
        get_f64(b, &mut p)?, get_i64(b, &mut p)?,
    );
    let (attempts, max_attempts, children_completed, stall_count, stack_trace_limit) = (
        get_u32(b, &mut p)?, get_u32(b, &mut p)?, get_u32(b, &mut p)?,
        get_u32(b, &mut p)?, get_u32(b, &mut p)? as usize,
    );
    let id = get_id(b, &mut p)?;
    let queue = get_str(b, &mut p)?;
    let name = get_str(b, &mut p)?;
    let data_msgpack = get_bytes(b, &mut p)?.to_vec().into_boxed_slice();

    let started_at = if opt & (1 << 0) != 0 { Some(get_i64(b, &mut p)?) } else { None };
    let completed_at = if opt & (1 << 1) != 0 { Some(get_i64(b, &mut p)?) } else { None };
    let attempts_started = if opt & (1 << 2) != 0 { Some(get_u32(b, &mut p)?) } else { None };
    let ttl = if opt & (1 << 3) != 0 { Some(get_i64(b, &mut p)?) } else { None };
    let timeout = if opt & (1 << 4) != 0 { Some(get_i64(b, &mut p)?) } else { None };
    let stall_timeout = if opt & (1 << 5) != 0 { Some(get_i64(b, &mut p)?) } else { None };
    let unique_key = if opt & (1 << 6) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let cron_name = if opt & (1 << 7) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let custom_id = if opt & (1 << 8) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let group_id = if opt & (1 << 9) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let progress_message = if opt & (1 << 10) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let processed_by = if opt & (1 << 11) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let deferred_failure = if opt & (1 << 12) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let failed_reason = if opt & (1 << 13) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let debounce_id = if opt & (1 << 14) != 0 { Some(get_str(b, &mut p)?) } else { None };
    let debounce_ttl = if opt & (1 << 15) != 0 { Some(get_i64(b, &mut p)?) } else { None };
    let deduplication_ttl = if opt & (1 << 16) != 0 { Some(get_i64(b, &mut p)?) } else { None };
    let weight = if opt & (1 << 17) != 0 { Some(get_u64(b, &mut p)?) } else { None };
    let parent_id = if opt & (1 << 18) != 0 { Some(get_id(b, &mut p)?) } else { None };
    let deduplication_next_job = if opt & (1 << 19) != 0 { Some(get_id(b, &mut p)?) } else { None };
    let checkpoint_result_msgpack = if opt & (1 << 20) != 0 {
        Some(get_bytes(b, &mut p)?.to_vec().into_boxed_slice())
    } else { None };
    let depends_on = if opt & (1 << 21) != 0 { get_id_vec(b, &mut p)? } else { Vec::new() };
    let children_ids = if opt & (1 << 22) != 0 { get_id_vec(b, &mut p)? } else { Vec::new() };
    let tags = if opt & (1 << 23) != 0 { get_str_vec(b, &mut p)? } else { Vec::new() };
    let cold: ColdFields = if opt & (1 << 24) != 0 {
        serde_json::from_slice(&b[p..])
            .map_err(|e| XQueueError::Storage(format!("Decode XQP2 cold fields failed: {e}")))?
    } else {
        ColdFields::default()
    };

    Ok(Job {
        id, queue, name, data_msgpack, priority, created_at, run_at, started_at, completed_at,
        lifo: flags & (1 << 0) != 0, attempts, attempts_started, max_attempts, backoff,
        backoff_config: cold.backoff_config, ttl, timeout, unique_key, cron_name,
        manually_parked: cold.manually_parked, custom_id, depends_on, parent_id, children_ids,
        children_completed, tags, group_id, progress, progress_message, stacktrace: cold.stacktrace,
        remove_on_complete: cold.remove_on_complete.unwrap_or(KeepJobsPolicy::Bool(flags & (1 << 8) != 0)),
        remove_on_fail: cold.remove_on_fail.unwrap_or(KeepJobsPolicy::Bool(flags & (1 << 9) != 0)),
        repeat: cold.repeat, last_heartbeat, stall_timeout, stall_count, stack_trace_limit,
        keep_logs: cold.keep_logs, size_limit: cold.size_limit,
        fail_parent_on_failure: flags & (1 << 1) != 0,
        remove_dependency_on_failure: flags & (1 << 2) != 0,
        continue_parent_on_failure: flags & (1 << 3) != 0,
        ignore_dependency_on_failure: flags & (1 << 4) != 0,
        deduplication_ttl, deduplication_extend: flags & (1 << 5) != 0,
        deduplication_replace: flags & (1 << 6) != 0,
        deduplication_keep_last_if_active: cold.deduplication_keep_last_if_active,
        deduplication_next_job, deduplication_reschedule: cold.deduplication_reschedule,
        debounce_id, debounce_ttl, weight, durable: flags & (1 << 7) != 0,
        processed_by, checkpoint_result_msgpack, deferred_failure,
        telemetry: cold.telemetry, timeline: cold.timeline,
        state, returnvalue_msgpack: None, failed_reason, group_fifo_order: 0,
    })
}
