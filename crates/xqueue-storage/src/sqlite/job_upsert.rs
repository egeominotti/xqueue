//! SQLite `jobs` upsert SQL statement and parameter binding.

use super::codec::{ExtendedOptionsBlob, encode_json_blob};
use rusqlite::params;
use std::borrow::Cow;
use std::sync::OnceLock;
use xqueue_core::{DEFAULT_STACK_TRACE_LIMIT, Job, JobState, KeepJobsPolicy};

static PLAIN_EXT_NON_DURABLE: OnceLock<Vec<u8>> = OnceLock::new();
static PLAIN_EXT_DURABLE: OnceLock<Vec<u8>> = OnceLock::new();

#[inline]
fn is_plain_default_ext(job: &Job) -> bool {
    job.backoff_config.is_none()
        && job.repeat.is_none()
        && job.stack_trace_limit == DEFAULT_STACK_TRACE_LIMIT
        && job.keep_logs.is_none()
        && job.size_limit.is_none()
        && matches!(job.remove_on_complete, KeepJobsPolicy::Bool(false))
        && matches!(job.remove_on_fail, KeepJobsPolicy::Bool(false))
        && job.deduplication_ttl.is_none()
        && !job.deduplication_extend
        && !job.deduplication_replace
        && job.deduplication_keep_last_if_active.is_none()
        && job.deduplication_next_job.is_none()
        && job.deduplication_reschedule.is_none()
        && job.debounce_id.is_none()
        && job.debounce_ttl.is_none()
        && job.attempts_started.is_none()
        && job.deferred_failure.is_none()
        && job.weight.is_none()
        && job.processed_by.is_none()
        && job.telemetry.is_none()
        && job.cron_name.is_none()
        && job.manually_parked.is_none()
        && job.group_fifo_order == 0
}

fn plain_ext_blob(durable: bool) -> &'static [u8] {
    let cell = if durable {
        &PLAIN_EXT_DURABLE
    } else {
        &PLAIN_EXT_NON_DURABLE
    };
    cell.get_or_init(|| {
        encode_json_blob(&ExtendedOptionsBlob {
            stack_trace_limit: Some(DEFAULT_STACK_TRACE_LIMIT),
            remove_on_complete: Some(KeepJobsPolicy::Bool(false)),
            remove_on_fail: Some(KeepJobsPolicy::Bool(false)),
            durable,
            ..ExtendedOptionsBlob::default()
        })
    })
    .as_slice()
}

/// Plain `INSERT INTO jobs` without `ON CONFLICT DO UPDATE` (avoids SQLite temp-btree /
/// statement-journal overhead on brand-new UUIDv7 durable inserts; callers fall back to
/// `UPSERT_JOB_SQL` if a duplicate primary key ever collides).
pub(crate) const INSERT_JOB_SQL: &str = r#"
INSERT INTO jobs (
    id, queue, name, data, priority, created_at, run_at, started_at, completed_at,
    attempts, max_attempts, backoff, ttl, timeout, unique_key, custom_id,
    depends_on, parent_id, children_ids, tags, state, lifo, group_id,
    progress, progress_msg, remove_on_complete, remove_on_fail,
    fail_parent_on_failure, remove_dependency_on_failure,
    continue_parent_on_failure, ignore_dependency_on_failure,
    stall_timeout, last_heartbeat, stall_count, timeline, stacktrace,
    dlq_retry_state, extended_options, checkpoint_result
) VALUES (
    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9,
    ?10, ?11, ?12, ?13, ?14, ?15, ?16,
    ?17, ?18, ?19, ?20, ?21, ?22, ?23,
    ?24, ?25, ?26, ?27,
    ?28, ?29,
    ?30, ?31,
    ?32, ?33, ?34, ?35, ?36,
    ?37, ?38, ?39
)
"#;

pub(crate) const UPSERT_JOB_SQL: &str = r#"
INSERT INTO jobs (
    id, queue, name, data, priority, created_at, run_at, started_at, completed_at,
    attempts, max_attempts, backoff, ttl, timeout, unique_key, custom_id,
    depends_on, parent_id, children_ids, tags, state, lifo, group_id,
    progress, progress_msg, remove_on_complete, remove_on_fail,
    fail_parent_on_failure, remove_dependency_on_failure,
    continue_parent_on_failure, ignore_dependency_on_failure,
    stall_timeout, last_heartbeat, stall_count, timeline, stacktrace,
    dlq_retry_state, extended_options, checkpoint_result
) VALUES (
    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9,
    ?10, ?11, ?12, ?13, ?14, ?15, ?16,
    ?17, ?18, ?19, ?20, ?21, ?22, ?23,
    ?24, ?25, ?26, ?27,
    ?28, ?29,
    ?30, ?31,
    ?32, ?33, ?34, ?35, ?36,
    ?37, ?38, ?39
) ON CONFLICT(id) DO UPDATE SET
    queue = excluded.queue,
    name = excluded.name,
    data = excluded.data,
    priority = excluded.priority,
    run_at = excluded.run_at,
    started_at = excluded.started_at,
    completed_at = excluded.completed_at,
    attempts = excluded.attempts,
    max_attempts = excluded.max_attempts,
    backoff = excluded.backoff,
    ttl = excluded.ttl,
    timeout = excluded.timeout,
    unique_key = excluded.unique_key,
    custom_id = excluded.custom_id,
    depends_on = excluded.depends_on,
    parent_id = excluded.parent_id,
    children_ids = excluded.children_ids,
    tags = excluded.tags,
    state = excluded.state,
    lifo = excluded.lifo,
    group_id = excluded.group_id,
    progress = excluded.progress,
    progress_msg = excluded.progress_msg,
    remove_on_complete = excluded.remove_on_complete,
    remove_on_fail = excluded.remove_on_fail,
    fail_parent_on_failure = excluded.fail_parent_on_failure,
    remove_dependency_on_failure = excluded.remove_dependency_on_failure,
    continue_parent_on_failure = excluded.continue_parent_on_failure,
    ignore_dependency_on_failure = excluded.ignore_dependency_on_failure,
    stall_timeout = excluded.stall_timeout,
    last_heartbeat = excluded.last_heartbeat,
    stall_count = excluded.stall_count,
    timeline = excluded.timeline,
    stacktrace = excluded.stacktrace,
    dlq_retry_state = excluded.dlq_retry_state,
    extended_options = excluded.extended_options,
    checkpoint_result = excluded.checkpoint_result
"#;

pub(crate) fn execute_upsert_job(
    stmt: &mut rusqlite::CachedStatement<'_>,
    job: &Job,
) -> rusqlite::Result<()> {
    let depends_blob = if job.depends_on.is_empty() {
        None
    } else {
        let strs: Vec<String> = job.depends_on.iter().map(|d| d.to_string_owned()).collect();
        Some(encode_json_blob(&strs))
    };
    let children_blob = if job.children_ids.is_empty() {
        None
    } else {
        let strs: Vec<String> = job
            .children_ids
            .iter()
            .map(|c| c.to_string_owned())
            .collect();
        Some(encode_json_blob(&strs))
    };
    let tags_blob = if job.tags.is_empty() {
        None
    } else {
        Some(encode_json_blob(&job.tags))
    };
    let timeline_blob = if job.timeline.is_empty() {
        None
    } else {
        Some(encode_json_blob(&job.timeline))
    };
    let stack_blob = job.stacktrace.as_ref().map(encode_json_blob);
    let ext_blob: Cow<'static, [u8]> = if is_plain_default_ext(job) {
        Cow::Borrowed(plain_ext_blob(job.durable))
    } else {
        let ext = ExtendedOptionsBlob {
            backoff_config: job.backoff_config.clone(),
            repeat: job.repeat.clone(),
            stack_trace_limit: Some(job.stack_trace_limit),
            keep_logs: job.keep_logs,
            size_limit: job.size_limit,
            remove_on_complete: Some(job.remove_on_complete.clone()),
            remove_on_fail: Some(job.remove_on_fail.clone()),
            deduplication_ttl: job.deduplication_ttl,
            deduplication_extend: job.deduplication_extend,
            deduplication_replace: job.deduplication_replace,
            deduplication_keep_last_if_active: job.deduplication_keep_last_if_active,
            deduplication_next_job: job.deduplication_next_job.clone(),
            deduplication_reschedule: job.deduplication_reschedule,
            debounce_id: job.debounce_id.clone(),
            debounce_ttl: job.debounce_ttl,
            attempts_started: job.attempts_started,
            deferred_failure: job.deferred_failure.clone(),
            weight: job.weight,
            processed_by: job.processed_by.clone(),
            telemetry: job.telemetry.clone(),
            durable: job.durable,
            cron_name: job.cron_name.clone(),
            manually_parked: job.manually_parked,
            group_fifo_order: job.group_fifo_order,
        };
        Cow::Owned(encode_json_blob(&ext))
    };
    let state_str = job.state.unwrap_or(JobState::Waiting).as_str();
    let parent_str = job.parent_id.as_ref().map(|p| p.to_string_owned());

    job.id.with_str(|id_str| {
        stmt.execute(params![
            id_str,
            job.queue,
            job.name,
            job.data_msgpack.as_ref(),
            job.priority as i64,
            job.created_at,
            job.run_at,
            job.started_at,
            job.completed_at,
            job.attempts as i64,
            job.max_attempts as i64,
            job.backoff as i64,
            job.ttl,
            job.timeout,
            job.unique_key,
            job.custom_id,
            depends_blob,
            parent_str,
            children_blob,
            tags_blob,
            state_str,
            i64::from(job.lifo),
            job.group_id,
            job.progress as i64,
            job.progress_message,
            i64::from(job.remove_on_complete.removes_immediately()),
            i64::from(job.remove_on_fail.removes_immediately()),
            i64::from(job.fail_parent_on_failure),
            i64::from(job.remove_dependency_on_failure),
            i64::from(job.continue_parent_on_failure),
            i64::from(job.ignore_dependency_on_failure),
            job.stall_timeout,
            job.last_heartbeat,
            job.stall_count as i64,
            timeline_blob,
            stack_blob,
            Option::<Vec<u8>>::None,
            ext_blob.as_ref(),
            job.checkpoint_result_msgpack.as_deref(),
        ])
    })?;
    Ok(())
}
