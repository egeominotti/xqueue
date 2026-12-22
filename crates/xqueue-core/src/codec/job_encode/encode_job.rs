use super::writers::{
    write_backoff_config, write_keep_jobs_policy, write_kv_bool, write_kv_f64_compact,
    write_kv_i64, write_kv_opt_i64, write_kv_opt_str, write_kv_str, write_kv_u64, write_telemetry,
    write_timeline,
};
use crate::types::Job;
use std::io::Write;

/// Directly serialize a `Job` into MessagePack bytes with ZERO intermediate `rmpv::Value::Map`
/// allocation and ZERO decode/re-encode of `job.data_msgpack`!
pub fn encode_job_into<W: Write>(
    w: &mut W,
    job: &Job,
    include_view_fields: bool,
) -> std::io::Result<()> {
    // 47 always-present fields
    let mut map_len: u32 = 47;
    if job.attempts_started.is_some() {
        map_len += 1;
    }
    if job.cron_name.is_some() {
        map_len += 1;
    }
    if job.manually_parked.is_some() {
        map_len += 1;
    }
    if job.deduplication_keep_last_if_active.is_some() {
        map_len += 1;
    }
    if job.deduplication_next_job.is_some() {
        map_len += 1;
    }
    if job.deduplication_reschedule.is_some() {
        map_len += 1;
    }
    if job.weight.is_some_and(|wt| wt > 1) {
        map_len += 1;
    }
    if job.processed_by.is_some() {
        map_len += 1;
    }
    if job.checkpoint_result_msgpack.is_some() {
        map_len += 1;
    }
    if job.deferred_failure.is_some() {
        map_len += 1;
    }
    if job.telemetry.is_some() {
        map_len += 1;
    }
    if include_view_fields {
        if job.state.is_some() {
            map_len += 1;
        }
        if job.returnvalue_msgpack.is_some() {
            map_len += 1;
        }
        if job.failed_reason.is_some() {
            map_len += 1;
        }
    }

    rmp::encode::write_map_len(w, map_len)?;

    // 1. id
    rmp::encode::write_str(w, "id")?;
    job.id.with_str(|s| rmp::encode::write_str(w, s))?;
    // 2. queue
    write_kv_str(w, "queue", &job.queue)?;
    // 3. name
    write_kv_str(w, "name", &job.name)?;
    // 4. data (ZERO-COPY RAW MSGPACK SPLICE!)
    rmp::encode::write_str(w, "data")?;
    if job.data_msgpack.is_empty() {
        rmp::encode::write_nil(w)?;
    } else {
        w.write_all(&job.data_msgpack)?;
    }
    // 5. priority
    write_kv_f64_compact(w, "priority", job.priority)?;
    // 6. createdAt
    write_kv_i64(w, "createdAt", job.created_at)?;
    // 7. lifo
    write_kv_bool(w, "lifo", job.lifo)?;
    // 8. runAt
    write_kv_i64(w, "runAt", job.run_at)?;
    // 9. startedAt
    write_kv_opt_i64(w, "startedAt", job.started_at)?;
    // 10. completedAt
    write_kv_opt_i64(w, "completedAt", job.completed_at)?;
    // 11. attempts
    write_kv_u64(w, "attempts", job.attempts as u64)?;
    // 12. maxAttempts
    write_kv_u64(w, "maxAttempts", job.max_attempts as u64)?;
    // 13. backoff
    write_kv_f64_compact(w, "backoff", job.backoff)?;
    // 14. backoffConfig
    write_backoff_config(w, job.backoff_config.as_ref())?;
    // 15. ttl
    write_kv_opt_i64(w, "ttl", job.ttl)?;
    // 16. timeout
    write_kv_opt_i64(w, "timeout", job.timeout)?;
    // 17. uniqueKey
    write_kv_opt_str(w, "uniqueKey", job.unique_key.as_deref())?;
    // 18. customId
    write_kv_opt_str(w, "customId", job.custom_id.as_deref())?;
    // 19. dependsOn
    rmp::encode::write_str(w, "dependsOn")?;
    rmp::encode::write_array_len(w, job.depends_on.len() as u32)?;
    for dep in &job.depends_on {
        dep.with_str(|s| rmp::encode::write_str(w, s))?;
    }
    // 20. parentId
    rmp::encode::write_str(w, "parentId")?;
    match &job.parent_id {
        Some(p) => p.with_str(|s| rmp::encode::write_str(w, s))?,
        None => rmp::encode::write_nil(w)?,
    }
    // 21. childrenIds
    rmp::encode::write_str(w, "childrenIds")?;
    rmp::encode::write_array_len(w, job.children_ids.len() as u32)?;
    for c in &job.children_ids {
        c.with_str(|s| rmp::encode::write_str(w, s))?;
    }
    // 22. childrenCompleted
    write_kv_u64(w, "childrenCompleted", job.children_completed as u64)?;
    // 23. tags
    rmp::encode::write_str(w, "tags")?;
    rmp::encode::write_array_len(w, job.tags.len() as u32)?;
    for t in &job.tags {
        rmp::encode::write_str(w, t)?;
    }
    // 24. groupId
    write_kv_opt_str(w, "groupId", job.group_id.as_deref())?;
    // 25. progress
    write_kv_u64(w, "progress", job.progress as u64)?;
    // 26. progressMessage
    write_kv_opt_str(w, "progressMessage", job.progress_message.as_deref())?;
    // 27. stacktrace
    rmp::encode::write_str(w, "stacktrace")?;
    match &job.stacktrace {
        Some(st) => {
            rmp::encode::write_array_len(w, st.len() as u32)?;
            for line in st {
                rmp::encode::write_str(w, line)?;
            }
        }
        None => rmp::encode::write_nil(w)?,
    }
    // 28. removeOnComplete
    write_keep_jobs_policy(w, "removeOnComplete", &job.remove_on_complete)?;
    // 29. removeOnFail
    write_keep_jobs_policy(w, "removeOnFail", &job.remove_on_fail)?;
    // 30. repeat
    rmp::encode::write_str(w, "repeat")?;
    match &job.repeat {
        Some(rep) => {
            let j = serde_json::to_value(rep).unwrap_or(serde_json::Value::Null);
            let rmpv_val = crate::codec::js_safe::json_to_rmpv(&j);
            crate::codec::js_safe::encode_js_safe_value_into(w, &rmpv_val)?;
        }
        None => rmp::encode::write_nil(w)?,
    }
    // 31. lastHeartbeat
    write_kv_i64(w, "lastHeartbeat", job.last_heartbeat)?;
    // 32. stallTimeout
    write_kv_opt_i64(w, "stallTimeout", job.stall_timeout)?;
    // 33. stallCount
    write_kv_u64(w, "stallCount", job.stall_count as u64)?;
    // 34. stackTraceLimit
    write_kv_u64(w, "stackTraceLimit", job.stack_trace_limit as u64)?;
    // 35. keepLogs
    write_kv_opt_i64(w, "keepLogs", job.keep_logs.map(|v| v as i64))?;
    // 36. sizeLimit
    write_kv_opt_i64(w, "sizeLimit", job.size_limit.map(|v| v as i64))?;
    // 37. failParentOnFailure
    write_kv_bool(w, "failParentOnFailure", job.fail_parent_on_failure)?;
    // 38. removeDependencyOnFailure
    write_kv_bool(
        w,
        "removeDependencyOnFailure",
        job.remove_dependency_on_failure,
    )?;
    // 39. continueParentOnFailure
    write_kv_bool(w, "continueParentOnFailure", job.continue_parent_on_failure)?;
    // 40. ignoreDependencyOnFailure
    write_kv_bool(
        w,
        "ignoreDependencyOnFailure",
        job.ignore_dependency_on_failure,
    )?;
    // 41. deduplicationTtl
    write_kv_opt_i64(w, "deduplicationTtl", job.deduplication_ttl)?;
    // 42. deduplicationExtend
    write_kv_bool(w, "deduplicationExtend", job.deduplication_extend)?;
    // 43. deduplicationReplace
    write_kv_bool(w, "deduplicationReplace", job.deduplication_replace)?;
    // 44. debounceId
    write_kv_opt_str(w, "debounceId", job.debounce_id.as_deref())?;
    // 45. debounceTtl
    write_kv_opt_i64(w, "debounceTtl", job.debounce_ttl)?;
    // 46. durable
    write_kv_bool(w, "durable", job.durable)?;
    // 47. timeline
    write_timeline(w, &job.timeline)?;

    // Optional fields (up to 11)
    if let Some(as_cnt) = job.attempts_started {
        write_kv_u64(w, "attemptsStarted", as_cnt as u64)?;
    }
    if let Some(ref cn) = job.cron_name {
        write_kv_str(w, "cronName", cn)?;
    }
    if let Some(mp) = job.manually_parked {
        write_kv_bool(w, "manuallyParked", mp)?;
    }
    if let Some(kl) = job.deduplication_keep_last_if_active {
        write_kv_bool(w, "deduplicationKeepLastIfActive", kl)?;
    }
    if let Some(ref nj) = job.deduplication_next_job {
        rmp::encode::write_str(w, "deduplicationNextJob")?;
        nj.with_str(|s| rmp::encode::write_str(w, s))?;
    }
    if let Some(rs) = job.deduplication_reschedule {
        write_kv_bool(w, "deduplicationReschedule", rs)?;
    }
    if let Some(wt) = job.weight
        && wt > 1
    {
        write_kv_u64(w, "weight", wt)?;
    }
    if let Some(ref pb) = job.processed_by {
        write_kv_str(w, "processedBy", pb)?;
    }
    if let Some(ref cp) = job.checkpoint_result_msgpack {
        rmp::encode::write_str(w, "checkpointResult")?;
        w.write_all(cp)?;
    }
    if let Some(ref df) = job.deferred_failure {
        write_kv_str(w, "deferredFailure", df)?;
    }
    if let Some(ref tel) = job.telemetry {
        write_telemetry(w, tel)?;
    }

    // View enrichments
    if include_view_fields {
        if let Some(st) = job.state {
            write_kv_str(w, "state", st.as_str())?;
        }
        if let Some(ref rv) = job.returnvalue_msgpack {
            rmp::encode::write_str(w, "returnvalue")?;
            w.write_all(rv)?;
        }
        if let Some(ref fr) = job.failed_reason {
            write_kv_str(w, "failedReason", fr)?;
        }
    }

    Ok(())
}
