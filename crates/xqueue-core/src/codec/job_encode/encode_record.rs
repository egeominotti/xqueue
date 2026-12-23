//! Zero-copy direct MessagePack encoder from `&JobRecord` + `&SymbolInterner`
//! (eliminates `JobRecord::to_job_view` struct materialization, `data_msgpack` clone,
//! and per-field `String`/`Vec` allocations on the `PULLB` hot path).

use super::plain_blocks::{is_plain_mid, is_plain_tail, plain_mid_bytes, plain_tail_bytes};
use super::writers::{
    write_backoff_config, write_keep_jobs_policy, write_kv_bool, write_kv_f64_compact,
    write_kv_i64, write_kv_opt_i64, write_kv_opt_str, write_kv_str, write_kv_u64, write_telemetry,
    write_timeline,
};
use crate::id::SymbolInterner;
use crate::slab::{JobFlags, JobRecord, UNLINKED};
use crate::types::DEFAULT_STACK_TRACE_LIMIT;
use std::io::Write;

/// Serialize a `&JobRecord` directly into MessagePack bytes with output bit-for-bit identical
/// to `encode_job_into(w, &rec.to_job_view(interner), false)`.
pub fn encode_job_record_into<W: Write>(
    w: &mut W,
    rec: &JobRecord,
    queue: &str,
    interner: &SymbolInterner,
) -> std::io::Result<()> {
    let ex = rec.extras.as_deref();
    let attempts_started = ex.and_then(|e| (e.attempts_started > 0).then_some(e.attempts_started));
    let cron_name = ex.and_then(|e| e.cron_name.as_deref());
    let manually_parked = rec.flags.has(JobFlags::MANUALLY_PARKED);
    let dedup_keep_last = rec.flags.has(JobFlags::DEDUP_KEEP_LAST_IF_ACTIVE);
    let dedup_next = ex.and_then(|e| e.deduplication_next_job_id.as_ref());
    let dedup_resched = rec.flags.has(JobFlags::DEDUP_RESCHEDULE);
    let weight = ex.map(|e| e.weight).unwrap_or(1);
    let processed_by = ex.and_then(|e| e.processed_by.as_deref());
    let checkpoint = ex.and_then(|e| e.checkpoint_result_msgpack.as_deref());
    let deferred_failure = ex.and_then(|e| e.deferred_failure.as_deref());
    let telemetry = ex.and_then(|e| e.telemetry.as_ref());

    let mut map_len: u32 = 47;
    if attempts_started.is_some() { map_len += 1; }
    if cron_name.is_some() { map_len += 1; }
    if manually_parked { map_len += 1; }
    if dedup_keep_last { map_len += 1; }
    if dedup_next.is_some() { map_len += 1; }
    if dedup_resched { map_len += 1; }
    if weight > 1 { map_len += 1; }
    if processed_by.is_some() { map_len += 1; }
    if checkpoint.is_some() { map_len += 1; }
    if deferred_failure.is_some() { map_len += 1; }
    if telemetry.is_some() { map_len += 1; }

    rmp::encode::write_map_len(w, map_len)?;

    // 1. id
    rmp::encode::write_str(w, "id")?;
    rec.id.with_str(|s| rmp::encode::write_str(w, s))?;
    // 2. queue
    write_kv_str(w, "queue", queue)?;
    // 3. name
    rmp::encode::write_str(w, "name")?;
    interner.with_resolved(rec.name.0, |opt| {
        rmp::encode::write_str(w, opt.unwrap_or("default"))
    })?;
    // 4. data (zero-copy raw MessagePack splice)
    rmp::encode::write_str(w, "data")?;
    if rec.data_msgpack.is_empty() {
        rmp::encode::write_nil(w)?;
    } else {
        w.write_all(&rec.data_msgpack)?;
    }
    // 5..13
    write_kv_f64_compact(w, "priority", rec.priority)?;
    write_kv_i64(w, "createdAt", rec.created_at)?;
    write_kv_bool(w, "lifo", rec.flags.has(JobFlags::LIFO))?;
    write_kv_i64(w, "runAt", rec.run_at)?;
    write_kv_opt_i64(w, "startedAt", ex.and_then(|e| e.started_at))?;
    write_kv_opt_i64(w, "completedAt", ex.and_then(|e| e.completed_at))?;
    write_kv_u64(w, "attempts", rec.attempts as u64)?;
    write_kv_u64(w, "maxAttempts", rec.max_attempts_u32() as u64)?;
    write_kv_f64_compact(w, "backoff", rec.backoff_f64())?;

    // 14..30 (fast static memcpy for plain jobs!)
    if is_plain_mid(rec, ex) {
        w.write_all(plain_mid_bytes())?;
    } else {
        write_backoff_config(w, ex.and_then(|e| e.backoff_config.as_ref()))?;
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
        rmp::encode::write_str(w, "tags")?;
        let tags = rec.tags_slice();
        if tags.is_empty() {
            rmp::encode::write_array_len(w, 0)?;
        } else {
            let mut resolved = smallvec::SmallVec::<[String; 4]>::new();
            for t in tags {
                if let Some(s) = interner.resolve(t.0) { resolved.push(s); }
            }
            rmp::encode::write_array_len(w, resolved.len() as u32)?;
            for s in &resolved { rmp::encode::write_str(w, s)?; }
        }
        rmp::encode::write_str(w, "groupId")?;
        if rec.group_sym == UNLINKED {
            rmp::encode::write_nil(w)?;
        } else {
            interner.with_resolved(rec.group_sym, |opt| -> std::io::Result<()> {
                match opt { Some(s) => rmp::encode::write_str(w, s)?, None => rmp::encode::write_nil(w)? }
                Ok(())
            })?;
        }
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
        match ex.and_then(|e| e.repeat.as_ref()) {
            Some(rep) => {
                let j = serde_json::to_value(rep).unwrap_or(serde_json::Value::Null);
                let rmpv_val = crate::codec::js_safe::json_to_rmpv(&j);
                crate::codec::js_safe::encode_js_safe_value_into(w, &rmpv_val)?;
            }
            None => rmp::encode::write_nil(w)?,
        }
    }

    // 31..47 (fast static memcpy for fields 32..46!)
    write_kv_i64(w, "lastHeartbeat", ex.map(|e| e.last_heartbeat).unwrap_or(rec.created_at))?;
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
    write_timeline(w, ex.map(|e| e.timeline.as_slice()).unwrap_or(&[]))?;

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
    if let Some(pb) = processed_by { write_kv_str(w, "processedBy", pb)?; }
    if let Some(cp) = checkpoint {
        rmp::encode::write_str(w, "checkpointResult")?;
        w.write_all(cp)?;
    }
    if let Some(df) = deferred_failure { write_kv_str(w, "deferredFailure", df)?; }
    if let Some(tel) = telemetry { write_telemetry(w, tel)?; }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::encode_job_record_into;
    use crate::codec::job_encode::encode_job_into;
    use crate::codec::js_safe::{encode_js_safe_value, json_to_msgpack_bytes, json_to_rmpv};
    use crate::id::{CompactJobId, SymbolInterner};
    use crate::slab::JobRecord;
    use crate::types::{BackoffConfig, JobInput, JobTelemetry, JobTimelineEntry, PlainJobInput};

    #[test]
    fn encode_job_record_matches_encode_job_bit_for_bit() {
        let interner = SymbolInterner::new();
        let qid = interner.intern_queue("emails");
        let plain_id = CompactJobId::from_str_smart("0196a1b2-c3d4-7e5f-8000-000000000001");
        let plain_rec = JobRecord::from_plain(
            plain_id,
            qid,
            PlainJobInput {
                name: "welcome".into(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({"a": 1, "ts": 1700000000000i64})).unwrap().into(),
                priority: 5.0,
                delay: 0,
                max_attempts: 4,
                timeout: Some(5000),
                lifo: true,
                durable: false,
                weight: 2,
            },
            1_700_000_000_000,
            &interner,
        );
        let mut a = Vec::new();
        let mut b = Vec::new();
        encode_job_record_into(&mut a, &plain_rec, "emails", &interner).unwrap();
        encode_job_into(&mut b, &plain_rec.to_job_view(&interner), false).unwrap();
        assert_eq!(a, b);

        let rich_id = CompactJobId::from_str_smart("0196a1b2-c3d4-7e5f-8000-000000000002");
        let mut rich_rec = JobRecord::from_input(
            rich_id,
            qid,
            JobInput {
                name: "rich".to_string(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({"k": [1, "x", null, true]})).unwrap(),
                group_id: Some("tenant-7".to_string()),
                tags: vec!["gpu".to_string(), "eu".to_string()],
                backoff_config: Some(BackoffConfig { kind: "exponential".to_string(), delay: 250.0, max_delay: Some(5000.0), jitter: Some(0.1) }),
                telemetry: Some(JobTelemetry { metadata: Some("trace-1".to_string()), omit_context: Some(false) }),
                weight: 3,
                ..JobInput::default()
            },
            1_700_000_000_500,
            &interner,
        );
        rich_rec.extras_mut().attempts_started = 1;
        rich_rec.extras_mut().processed_by = Some("w-1".into());
        rich_rec.push_timeline(JobTimelineEntry {
            state: std::borrow::Cow::Borrowed("active"),
            timestamp: 1_700_000_000_600,
            attempt: Some(1),
            worker: Some("w-1".into()),
            error: None,
        });
        let mut c = Vec::new();
        let mut d = Vec::new();
        encode_job_record_into(&mut c, &rich_rec, "emails", &interner).unwrap();
        encode_job_into(&mut d, &rich_rec.to_job_view(&interner), false).unwrap();
        assert_eq!(c, d);
    }

    #[test]
    fn json_to_msgpack_direct_matches_rmpv_pipeline() {
        let sample = serde_json::json!({
            "small": 42,
            "neg": -7,
            "bigTs": 1766500000000i64,
            "flt": 3.25,
            "arr": [null, true, false, "hi", {"nested": 9007199254740991i64}]
        });
        let direct = json_to_msgpack_bytes(&sample).unwrap();
        let via_rmpv = encode_js_safe_value(&json_to_rmpv(&sample)).unwrap();
        assert_eq!(direct.as_ref(), via_rmpv.as_slice());
    }
}
