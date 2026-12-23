//! SQLite msgpack blob encoding/decoding and `jobs` row deserialization.

use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use xqueue_core::codec::json_to_msgpack_bytes;
use xqueue_core::{
    BackoffConfig, CompactJobId, CronJobOptions, Job, JobState, JobTelemetry, JobTimelineEntry,
    KeepJobsPolicy, RepeatConfig,
};

/// Extended options blob matching xqueue's `jobOptionsBlob.ts`.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub(crate) struct ExtendedOptionsBlob {
    pub(crate) backoff_config: Option<BackoffConfig>,
    pub(crate) repeat: Option<RepeatConfig>,
    pub(crate) stack_trace_limit: Option<usize>,
    pub(crate) keep_logs: Option<usize>,
    pub(crate) size_limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) remove_on_complete: Option<KeepJobsPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) remove_on_fail: Option<KeepJobsPolicy>,
    pub(crate) deduplication_ttl: Option<i64>,
    pub(crate) deduplication_extend: bool,
    pub(crate) deduplication_replace: bool,
    pub(crate) deduplication_keep_last_if_active: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deduplication_next_job: Option<CompactJobId>,
    pub(crate) deduplication_reschedule: Option<bool>,
    pub(crate) debounce_id: Option<String>,
    pub(crate) debounce_ttl: Option<i64>,
    pub(crate) attempts_started: Option<u32>,
    pub(crate) deferred_failure: Option<String>,
    pub(crate) weight: Option<u64>,
    pub(crate) processed_by: Option<String>,
    pub(crate) telemetry: Option<JobTelemetry>,
    pub(crate) durable: bool,
    pub(crate) cron_name: Option<String>,
    pub(crate) manually_parked: Option<bool>,
    pub(crate) group_fifo_order: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CronOptionsBlob {
    pub(crate) job_options: Option<CronJobOptions>,
    #[serde(rename = "__bqCronMeta")]
    pub(crate) meta: CronWindowMeta,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CronWindowMeta {
    pub(crate) start_date: Option<i64>,
    pub(crate) end_date: Option<i64>,
    pub(crate) scheduler_key: Option<String>,
}

pub(crate) const SELECT_JOB_COLS: &str = r#"
    id, queue, name, data, priority, created_at, run_at, started_at, completed_at,
    attempts, max_attempts, backoff, ttl, timeout, unique_key, custom_id,
    depends_on, parent_id, children_ids, tags, state, lifo, group_id,
    progress, progress_msg, remove_on_complete, remove_on_fail,
    fail_parent_on_failure, remove_dependency_on_failure,
    continue_parent_on_failure, ignore_dependency_on_failure,
    stall_timeout, last_heartbeat, stall_count, timeline, stacktrace,
    dlq_retry_state, extended_options, checkpoint_result
"#;

pub(crate) fn encode_json_blob<T: Serialize>(v: &T) -> Vec<u8> {
    let j = serde_json::to_value(v).unwrap_or(serde_json::Value::Null);
    json_to_msgpack_bytes(&j)
        .map(Vec::from)
        .unwrap_or_else(|_| vec![0xc0])
}

pub(crate) fn decode_json_blob<T: for<'de> Deserialize<'de>>(bytes: Option<Vec<u8>>) -> Option<T> {
    let b = bytes?;
    if b.is_empty() {
        return None;
    }
    let j = xqueue_core::codec::msgpack_bytes_to_json(&b);
    serde_json::from_value(j).ok()
}

pub(crate) fn row_to_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    let id_str: String = row.get(0)?;
    let queue: String = row.get(1)?;
    let name: String = row
        .get::<_, Option<String>>(2)?
        .unwrap_or_else(|| "default".to_string());
    let data: Vec<u8> = row.get(3)?;
    let priority: i64 = row.get(4)?;
    let created_at: i64 = row.get(5)?;
    let run_at: i64 = row.get(6)?;
    let started_at: Option<i64> = row.get(7)?;
    let completed_at: Option<i64> = row.get(8)?;
    let attempts: i64 = row.get(9)?;
    let max_attempts: i64 = row.get(10)?;
    let backoff: i64 = row.get(11)?;
    let ttl: Option<i64> = row.get(12)?;
    let timeout: Option<i64> = row.get(13)?;
    let unique_key: Option<String> = row.get(14)?;
    let custom_id: Option<String> = row.get(15)?;
    let depends_raw: Option<Vec<u8>> = row.get(16)?;
    let parent_raw: Option<String> = row.get(17)?;
    let children_raw: Option<Vec<u8>> = row.get(18)?;
    let tags_raw: Option<Vec<u8>> = row.get(19)?;
    let state_str: String = row.get(20)?;
    let lifo: i64 = row.get(21)?;
    let group_id: Option<String> = row.get(22)?;
    let progress: i64 = row.get::<_, Option<i64>>(23)?.unwrap_or(0);
    let progress_message: Option<String> = row.get(24)?;
    let remove_on_complete: i64 = row.get::<_, Option<i64>>(25)?.unwrap_or(0);
    let remove_on_fail: i64 = row.get::<_, Option<i64>>(26)?.unwrap_or(0);
    let fail_parent: i64 = row.get(27)?;
    let remove_dep: i64 = row.get(28)?;
    let continue_parent: i64 = row.get(29)?;
    let ignore_dep: i64 = row.get(30)?;
    let stall_timeout: Option<i64> = row.get(31)?;
    let last_heartbeat: i64 = row.get::<_, Option<i64>>(32)?.unwrap_or(created_at);
    let stall_count: i64 = row.get(33)?;
    let timeline_raw: Option<Vec<u8>> = row.get(34)?;
    let stack_raw: Option<Vec<u8>> = row.get(35)?;
    let ext_raw: Option<Vec<u8>> = row.get(37)?;
    let checkpoint_raw: Option<Vec<u8>> = row.get(38)?;

    let ext: ExtendedOptionsBlob = decode_json_blob(ext_raw).unwrap_or_default();
    let depends_on: Vec<CompactJobId> = decode_json_blob::<Vec<String>>(depends_raw)
        .unwrap_or_default()
        .into_iter()
        .map(CompactJobId::from)
        .collect();
    let children_ids: Vec<CompactJobId> = decode_json_blob::<Vec<String>>(children_raw)
        .unwrap_or_default()
        .into_iter()
        .map(CompactJobId::from)
        .collect();
    let tags: Vec<String> = decode_json_blob(tags_raw).unwrap_or_default();
    let timeline: Vec<JobTimelineEntry> = decode_json_blob(timeline_raw).unwrap_or_default();
    let stacktrace: Option<Vec<String>> = decode_json_blob(stack_raw);

    Ok(Job {
        id: CompactJobId::from_str_smart(&id_str),
        queue,
        name,
        data_msgpack: data.into_boxed_slice(),
        priority: priority as f64,
        created_at,
        lifo: lifo != 0,
        run_at,
        started_at,
        completed_at,
        attempts: attempts.max(0) as u32,
        attempts_started: ext.attempts_started,
        max_attempts: max_attempts.max(1) as u32,
        backoff: backoff as f64,
        backoff_config: ext.backoff_config,
        ttl,
        timeout,
        unique_key,
        cron_name: ext.cron_name,
        manually_parked: ext.manually_parked,
        custom_id,
        depends_on,
        parent_id: parent_raw.map(CompactJobId::from),
        children_ids,
        children_completed: 0,
        tags,
        group_id,
        progress: progress.clamp(0, 100) as u8,
        progress_message,
        stacktrace,
        remove_on_complete: ext
            .remove_on_complete
            .unwrap_or(KeepJobsPolicy::Bool(remove_on_complete != 0)),
        remove_on_fail: ext
            .remove_on_fail
            .unwrap_or(KeepJobsPolicy::Bool(remove_on_fail != 0)),
        repeat: ext.repeat,
        last_heartbeat,
        stall_timeout,
        stall_count: stall_count.max(0) as u32,
        stack_trace_limit: ext
            .stack_trace_limit
            .unwrap_or(xqueue_core::DEFAULT_STACK_TRACE_LIMIT),
        keep_logs: ext.keep_logs,
        size_limit: ext.size_limit,
        fail_parent_on_failure: fail_parent != 0,
        remove_dependency_on_failure: remove_dep != 0,
        continue_parent_on_failure: continue_parent != 0,
        ignore_dependency_on_failure: ignore_dep != 0,
        deduplication_ttl: ext.deduplication_ttl,
        deduplication_extend: ext.deduplication_extend,
        deduplication_replace: ext.deduplication_replace,
        deduplication_keep_last_if_active: ext.deduplication_keep_last_if_active,
        deduplication_next_job: ext.deduplication_next_job,
        deduplication_reschedule: ext.deduplication_reschedule,
        debounce_id: ext.debounce_id,
        debounce_ttl: ext.debounce_ttl,
        weight: ext.weight,
        durable: ext.durable,
        processed_by: ext.processed_by,
        checkpoint_result_msgpack: checkpoint_raw.map(Vec::into_boxed_slice),
        deferred_failure: ext.deferred_failure,
        telemetry: ext.telemetry,
        timeline,
        state: JobState::from_str_opt(&state_str),
        returnvalue_msgpack: None,
        failed_reason: None,
        group_fifo_order: ext.group_fifo_order,
    })
}

/// Read, mutate, and re-encode a row's `extended_options` blob if the job row exists.
pub(crate) fn patch_extended_options(
    conn: &rusqlite::Connection,
    id_str: &str,
    mutate: impl FnOnce(&mut ExtendedOptionsBlob),
) -> rusqlite::Result<Option<Vec<u8>>> {
    let existing: Option<Option<Vec<u8>>> = conn
        .query_row(
            "SELECT extended_options FROM jobs WHERE id = ?1",
            [id_str],
            |r| r.get(0),
        )
        .optional()?;
    let Some(raw_opt) = existing else {
        return Ok(None);
    };
    let mut ext: ExtendedOptionsBlob = decode_json_blob(raw_opt).unwrap_or_default();
    mutate(&mut ext);
    Ok(Some(encode_json_blob(&ext)))
}
