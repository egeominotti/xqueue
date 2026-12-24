//! Zero-copy direct MessagePack encoder from `&JobRecord` + `&SymbolInterner`
//! (eliminates `JobRecord::to_job_view` struct materialization, `data_msgpack` clone,
//! and per-field `String`/`Vec` allocations on the `PULLB` hot path).

use super::plain_blocks::{
    is_plain_mid, is_plain_mid_except_tags_group, is_plain_tail, plain_mid_bytes,
    plain_mid_post_group_bytes, plain_mid_pre_tags_bytes, plain_tail_bytes,
};
use super::writers::{
    write_backoff_config, write_inline_timeline, write_keep_jobs_policy, write_kv_bool,
    write_kv_opt_i64, write_kv_opt_str, write_kv_str, write_kv_u64, write_raw_kv_f64_compact,
    write_raw_kv_i64, write_raw_kv_opt_i64, write_raw_kv_u64, write_str_fast, write_telemetry,
    write_timeline,
};
use crate::id::{NameId, SymbolInterner, TagId};
use crate::slab::{JobFlags, JobRecord, UNLINKED};
use crate::types::DEFAULT_STACK_TRACE_LIMIT;
use std::io::Write;

#[inline]
fn write_tags_and_group<W: Write>(
    w: &mut W,
    rec: &JobRecord,
    interner: &SymbolInterner,
    tags_hint: Option<(&[TagId], &[&str])>,
) -> std::io::Result<()> {
    w.write_all(b"\xa4tags")?;
    let tags = rec.tags_slice();
    if tags.is_empty() {
        w.write_all(&[0x90])?;
    } else if let Some((hids, hstrs)) = tags_hint
        && hids == tags
    {
        rmp::encode::write_array_len(w, hstrs.len() as u32)?;
        for &s in hstrs {
            write_str_fast(w, s)?;
        }
    } else {
        interner.with_resolved_tags(tags, |resolved| -> std::io::Result<()> {
            rmp::encode::write_array_len(w, resolved.len() as u32)?;
            for &s in resolved {
                write_str_fast(w, s)?;
            }
            Ok(())
        })?;
    }
    w.write_all(b"\xa7groupId")?;
    if rec.group_sym == UNLINKED {
        w.write_all(&[0xc0])
    } else {
        interner.with_resolved(rec.group_sym, |opt| -> std::io::Result<()> {
            match opt {
                Some(s) => write_str_fast(w, s),
                None => w.write_all(&[0xc0]),
            }
        })
    }
}

/// Serialize a `&JobRecord` directly into MessagePack bytes with output bit-for-bit identical
/// to `encode_job_into(w, &rec.to_job_view(interner), false)`.
pub fn encode_job_record_into<W: Write>(
    w: &mut W,
    rec: &JobRecord,
    queue: &str,
    interner: &SymbolInterner,
) -> std::io::Result<()> {
    encode_job_record_with_batch_hints_into(w, rec, queue, interner, None, None, None)
}

/// Batch-optimized variant accepting pre-resolved `(NameId, &str)` and `(worker_sym, &str)`
/// hints so `PULLB 50` skips ~100 `SymbolInterner` read-lock lookups per batch.
pub fn encode_job_record_with_hints_into<W: Write>(
    w: &mut W,
    rec: &JobRecord,
    queue: &str,
    interner: &SymbolInterner,
    name_hint: Option<(NameId, &str)>,
    worker_hint: Option<(u32, &str)>,
) -> std::io::Result<()> {
    encode_job_record_with_batch_hints_into(w, rec, queue, interner, name_hint, worker_hint, None)
}

/// Extended batch-optimized variant also accepting pre-resolved `tags` hint (`w10` hot path).
#[allow(clippy::too_many_arguments)]
pub fn encode_job_record_with_batch_hints_into<W: Write>(
    w: &mut W,
    rec: &JobRecord,
    queue: &str,
    interner: &SymbolInterner,
    name_hint: Option<(NameId, &str)>,
    worker_hint: Option<(u32, &str)>,
    tags_hint: Option<(&[TagId], &[&str])>,
) -> std::io::Result<()> {
    let ex = rec.extras.as_deref();
    let att_started_val = rec.attempts_started_u32();
    let attempts_started = (att_started_val > 0).then_some(att_started_val);
    let cron_name = ex.and_then(|e| e.cron_name.as_deref());
    let manually_parked = rec.flags.has(JobFlags::MANUALLY_PARKED);
    let dedup_keep_last = rec.flags.has(JobFlags::DEDUP_KEEP_LAST_IF_ACTIVE);
    let dedup_next = ex.and_then(|e| e.deduplication_next_job_id.as_ref());
    let dedup_resched = rec.flags.has(JobFlags::DEDUP_RESCHEDULE);
    let weight = ex.map(|e| e.weight).unwrap_or(1);
    let has_processed_by =
        rec.processed_by_sym != UNLINKED || ex.is_some_and(|e| e.processed_by.is_some());
    let checkpoint = ex.and_then(|e| e.checkpoint_result_msgpack.as_deref());
    let deferred_failure = ex.and_then(|e| e.deferred_failure.as_deref());
    let telemetry = ex.and_then(|e| e.telemetry.as_deref());

    let mut map_len: u32 = 47;
    if attempts_started.is_some() { map_len += 1; }
    if cron_name.is_some() { map_len += 1; }
    if manually_parked { map_len += 1; }
    if dedup_keep_last { map_len += 1; }
    if dedup_next.is_some() { map_len += 1; }
    if dedup_resched { map_len += 1; }
    if weight > 1 { map_len += 1; }
    if has_processed_by { map_len += 1; }
    if checkpoint.is_some() { map_len += 1; }
    if deferred_failure.is_some() { map_len += 1; }
    if telemetry.is_some() { map_len += 1; }

    rmp::encode::write_map_len(w, map_len)?;

    // 1. id
    w.write_all(b"\xa2id")?;
    rec.id.with_str(|s| write_str_fast(w, s))?;
    // 2. queue
    w.write_all(b"\xa5queue")?;
    write_str_fast(w, queue)?;
    // 3. name
    w.write_all(b"\xa4name")?;
    if let Some((hid, hstr)) = name_hint
        && hid == rec.name
    {
        write_str_fast(w, hstr)?;
    } else {
        interner.with_resolved(rec.name.0, |opt| write_str_fast(w, opt.unwrap_or("default")))?;
    }
    // 4. data (zero-copy raw MessagePack splice)
    w.write_all(b"\xa4data")?;
    if rec.data_msgpack.is_empty() {
        w.write_all(&[0xc0])?;
    } else {
        w.write_all(&rec.data_msgpack)?;
    }
    // 5..13
    write_raw_kv_f64_compact(w, b"\xa8priority", rec.priority)?;
    write_raw_kv_i64(w, b"\xa9createdAt", rec.created_at)?;
    w.write_all(if rec.flags.has(JobFlags::LIFO) { b"\xa4lifo\xc3" } else { b"\xa4lifo\xc2" })?;
    write_raw_kv_i64(w, b"\xa5runAt", rec.run_at)?;
    write_raw_kv_opt_i64(w, b"\xa9startedAt", rec.started_at())?;
    write_raw_kv_opt_i64(w, b"\xabcompletedAt", rec.completed_at())?;
    write_raw_kv_u64(w, b"\xa8attempts", rec.attempts as u64)?;
    write_raw_kv_u64(w, b"\xabmaxAttempts", rec.max_attempts_u32() as u64)?;
    write_raw_kv_f64_compact(w, b"\xa7backoff", rec.backoff_f64())?;

    // 14..30 (fast static memcpy for plain AND grouped/tagged jobs!)
    if is_plain_mid(rec, ex) {
        w.write_all(plain_mid_bytes())?;
    } else if is_plain_mid_except_tags_group(rec, ex) {
        w.write_all(plain_mid_pre_tags_bytes())?;
        write_tags_and_group(w, rec, interner, tags_hint)?;
        w.write_all(plain_mid_post_group_bytes())?;
    } else {
        write_backoff_config(w, ex.and_then(|e| e.backoff_config.as_deref()))?;
        write_kv_opt_i64(w, "ttl", ex.and_then(|e| e.ttl))?;
        write_kv_opt_i64(w, "timeout", ex.and_then(|e| e.timeout))?;
        write_kv_opt_str(w, "uniqueKey", ex.and_then(|e| e.unique_key.as_deref()))?;
        write_kv_opt_str(w, "customId", ex.and_then(|e| e.custom_id.as_deref()))?;
        rmp::encode::write_str(w, "dependsOn")?;
        let deps = ex.map(|e| e.depends_on.as_slice()).unwrap_or(&[]);
        rmp::encode::write_array_len(w, deps.len() as u32)?;
        for dep in deps { dep.with_str(|s| rmp::encode::write_str(w, s))?; }
        rmp::encode::write_str(w, "parentId")?;
        match ex.and_then(|e| e.parent_id.as_ref()) {
            Some(p) => p.with_str(|s| rmp::encode::write_str(w, s))?,
            None => rmp::encode::write_nil(w)?,
        }
        rmp::encode::write_str(w, "childrenIds")?;
        let children = ex.map(|e| e.children_ids.as_slice()).unwrap_or(&[]);
        rmp::encode::write_array_len(w, children.len() as u32)?;
        for c in children { c.with_str(|s| rmp::encode::write_str(w, s))?; }
        write_kv_u64(w, "childrenCompleted", ex.map(|e| e.children_completed).unwrap_or(0) as u64)?;
        write_tags_and_group(w, rec, interner, tags_hint)?;
        write_kv_u64(w, "progress", rec.progress as u64)?;
        write_kv_opt_str(w, "progressMessage", ex.and_then(|e| e.progress_message.as_deref()))?;
        rmp::encode::write_str(w, "stacktrace")?;
        match ex.and_then(|e| e.stacktrace.as_ref()) {
            Some(st) => {
                rmp::encode::write_array_len(w, st.len() as u32)?;
                for line in st { rmp::encode::write_str(w, line)?; }
            }
            None => rmp::encode::write_nil(w)?,
        }
        write_keep_jobs_policy(w, "removeOnComplete", &rec.remove_on_complete_policy())?;
        write_keep_jobs_policy(w, "removeOnFail", &rec.remove_on_fail_policy())?;
        rmp::encode::write_str(w, "repeat")?;
        match ex.and_then(|e| e.repeat.as_deref()) {
            Some(rep) => {
                let j = serde_json::to_value(rep).unwrap_or(serde_json::Value::Null);
                let rmpv_val = crate::codec::js_safe::json_to_rmpv(&j);
                crate::codec::js_safe::encode_js_safe_value_into(w, &rmpv_val)?;
            }
            None => rmp::encode::write_nil(w)?,
        }
    }

    // 31..47 (fast static memcpy for fields 32..46!)
    write_raw_kv_i64(w, b"\xadlastHeartbeat", rec.last_heartbeat())?;
    if is_plain_tail(rec, ex) {
        w.write_all(plain_tail_bytes())?;
    } else {
        write_kv_opt_i64(w, "stallTimeout", ex.and_then(|e| e.stall_timeout))?;
        write_kv_u64(w, "stallCount", rec.stall_count as u64)?;
        write_kv_u64(w, "stackTraceLimit", ex.map(|e| e.stack_trace_limit).unwrap_or(DEFAULT_STACK_TRACE_LIMIT) as u64)?;
        write_kv_opt_i64(w, "keepLogs", ex.and_then(|e| e.keep_logs.map(|v| v as i64)))?;
        write_kv_opt_i64(w, "sizeLimit", ex.and_then(|e| e.size_limit.map(|v| v as i64)))?;
        write_kv_bool(w, "failParentOnFailure", rec.flags.has(JobFlags::FAIL_PARENT_ON_FAILURE))?;
        write_kv_bool(w, "removeDependencyOnFailure", rec.flags.has(JobFlags::REMOVE_DEP_ON_FAILURE))?;
        write_kv_bool(w, "continueParentOnFailure", rec.flags.has(JobFlags::CONTINUE_PARENT_ON_FAILURE))?;
        write_kv_bool(w, "ignoreDependencyOnFailure", rec.flags.has(JobFlags::IGNORE_DEP_ON_FAILURE))?;
        write_kv_opt_i64(w, "deduplicationTtl", ex.and_then(|e| e.deduplication_ttl))?;
        write_kv_bool(w, "deduplicationExtend", rec.flags.has(JobFlags::DEDUP_EXTEND))?;
        write_kv_bool(w, "deduplicationReplace", rec.flags.has(JobFlags::DEDUP_REPLACE))?;
        write_kv_opt_str(w, "debounceId", ex.and_then(|e| e.debounce_id.as_deref()))?;
        write_kv_opt_i64(w, "debounceTtl", ex.and_then(|e| e.debounce_ttl))?;
        write_kv_bool(w, "durable", rec.flags.has(JobFlags::DURABLE))?;
    }
    if rec.uses_inline_timeline() {
        let st = rec.started_at();
        let ct = rec.completed_at();
        if let Some((ws, wstr)) = worker_hint
            && rec.processed_by_sym == ws
        {
            write_inline_timeline(w, st, ct, Some(wstr))?;
        } else if rec.processed_by_sym != UNLINKED {
            interner.with_resolved(rec.processed_by_sym, |wk| write_inline_timeline(w, st, ct, wk))?;
        } else {
            write_inline_timeline(w, st, ct, ex.and_then(|e| e.processed_by.as_deref()))?;
        }
    } else {
        write_timeline(w, ex.map(|e| e.timeline.as_slice()).unwrap_or(&[]))?;
    }

    // Optional fields (up to 11)
    if let Some(a) = attempts_started { write_kv_u64(w, "attemptsStarted", a as u64)?; }
    if let Some(cn) = cron_name { write_kv_str(w, "cronName", cn)?; }
    if manually_parked { write_kv_bool(w, "manuallyParked", true)?; }
    if dedup_keep_last { write_kv_bool(w, "deduplicationKeepLastIfActive", true)?; }
    if let Some(nj) = dedup_next {
        rmp::encode::write_str(w, "deduplicationNextJob")?;
        nj.with_str(|s| rmp::encode::write_str(w, s))?;
    }
    if dedup_resched { write_kv_bool(w, "deduplicationReschedule", true)?; }
    if weight > 1 { write_kv_u64(w, "weight", weight)?; }
    if let Some((ws, wstr)) = worker_hint
        && rec.processed_by_sym == ws
    {
        write_kv_str(w, "processedBy", wstr)?;
    } else if rec.processed_by_sym != UNLINKED {
        interner.with_resolved(rec.processed_by_sym, |opt| -> std::io::Result<()> {
            if let Some(pb) = opt { write_kv_str(w, "processedBy", pb)?; }
            Ok(())
        })?;
    } else if let Some(pb) = ex.and_then(|e| e.processed_by.as_deref()) {
        write_kv_str(w, "processedBy", pb)?;
    }
    if let Some(cp) = checkpoint {
        rmp::encode::write_str(w, "checkpointResult")?;
        w.write_all(cp)?;
    }
    if let Some(df) = deferred_failure { write_kv_str(w, "deferredFailure", df)?; }
    if let Some(tel) = telemetry { write_telemetry(w, tel)?; }
    Ok(())
}
