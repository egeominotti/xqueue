//! PostgreSQL `bunqueue_jobs.payload` codec and `JobInput` builder.

use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, DlqEntry, Job, JobInput, JobState};

/// Serializable envelope stored in `bunqueue_jobs.payload BYTEA`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PgJobPayload {
    job: Job,
    data_b64: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint_b64: Option<String>,
}

pub(crate) fn encode_pg_job(job: &Job) -> Vec<u8> {
    use base64::Engine;
    let env = PgJobPayload {
        job: job.clone(),
        data_b64: base64::engine::general_purpose::STANDARD.encode(&job.data_msgpack),
        checkpoint_b64: job
            .checkpoint_result_msgpack
            .as_deref()
            .map(|b| base64::engine::general_purpose::STANDARD.encode(b)),
    };
    let j = serde_json::to_value(&env).unwrap_or(serde_json::Value::Null);
    encode_js_safe_value(&json_to_rmpv(&j)).unwrap_or_else(|_| vec![0xc0])
}

pub(crate) fn decode_pg_job(bytes: &[u8]) -> XResult<Job> {
    use base64::Engine;
    let j = msgpack_bytes_to_json(bytes);
    let env: PgJobPayload = serde_json::from_value(j)
        .map_err(|e| XQueueError::Storage(format!("Decode PG job payload failed: {e}")))?;
    let mut job = env.job;
    job.data_msgpack = base64::engine::general_purpose::STANDARD
        .decode(&env.data_b64)
        .unwrap_or_default()
        .into_boxed_slice();
    job.checkpoint_result_msgpack = env.checkpoint_b64.and_then(|s| {
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .ok()
            .map(Vec::into_boxed_slice)
    });
    Ok(job)
}

pub(crate) fn encode_dlq_entry(entry: &DlqEntry) -> Vec<u8> {
    encode_js_safe_value(&json_to_rmpv(
        &serde_json::to_value(entry).unwrap_or(serde_json::Value::Null),
    ))
    .unwrap_or_else(|_| vec![0xc0])
}

pub(crate) fn decode_dlq_entry(bytes: &[u8]) -> Option<DlqEntry> {
    serde_json::from_value(msgpack_bytes_to_json(bytes)).ok()
}

pub(crate) fn build_job_from_input(queue: &str, id: CompactJobId, input: JobInput, now: i64) -> Job {
    let created_at = input.timestamp.unwrap_or(now);
    let run_at = created_at.saturating_add(input.delay);
    let state = if !input.depends_on.is_empty() {
        JobState::WaitingChildren
    } else if run_at > now {
        JobState::Delayed
    } else if input.priority > 0.0 && input.group_id.is_none() {
        JobState::Prioritized
    } else {
        JobState::Waiting
    };
    Job {
        id,
        queue: queue.to_string(),
        name: input.name,
        data_msgpack: input.data_msgpack,
        priority: input.priority,
        created_at,
        lifo: input.lifo && input.group_id.is_none(),
        run_at,
        started_at: None,
        completed_at: None,
        attempts: 0,
        attempts_started: None,
        max_attempts: input.max_attempts,
        backoff: input.backoff,
        backoff_config: input.backoff_config,
        ttl: input.ttl,
        timeout: input.timeout,
        unique_key: input.unique_key,
        cron_name: input.cron_name,
        manually_parked: None,
        custom_id: input.custom_id,
        depends_on: input.depends_on,
        parent_id: input.parent_id,
        children_ids: input.children_ids,
        children_completed: 0,
        tags: input.tags,
        group_id: input.group_id,
        progress: 0,
        progress_message: None,
        stacktrace: None,
        remove_on_complete: input.remove_on_complete,
        remove_on_fail: input.remove_on_fail,
        repeat: input.repeat,
        last_heartbeat: created_at,
        stall_timeout: input.stall_timeout,
        stall_count: 0,
        stack_trace_limit: input.stack_trace_limit,
        keep_logs: input.keep_logs,
        size_limit: input.size_limit,
        fail_parent_on_failure: input.fail_parent_on_failure,
        remove_dependency_on_failure: input.remove_dependency_on_failure,
        continue_parent_on_failure: input.continue_parent_on_failure,
        ignore_dependency_on_failure: input.ignore_dependency_on_failure,
        deduplication_ttl: input.dedup.as_ref().and_then(|d| d.ttl),
        deduplication_extend: input.dedup.as_ref().is_some_and(|d| d.extend),
        deduplication_replace: input.dedup.as_ref().is_some_and(|d| d.replace),
        deduplication_keep_last_if_active: input
            .dedup
            .as_ref()
            .filter(|d| d.keep_last_if_active)
            .map(|_| true),
        deduplication_next_job: None,
        deduplication_reschedule: input
            .dedup
            .as_ref()
            .filter(|d| d.reschedule)
            .map(|_| true),
        debounce_id: input.debounce_id,
        debounce_ttl: input.debounce_ttl,
        weight: if input.weight > 1 {
            Some(input.weight)
        } else {
            None
        },
        durable: input.durable,
        processed_by: None,
        checkpoint_result_msgpack: None,
        deferred_failure: input.deferred_failure,
        telemetry: input.telemetry,
        timeline: Vec::new(),
        state: Some(state),
        returnvalue_msgpack: None,
        failed_reason: None,
        group_fifo_order: 0,
    }
}
