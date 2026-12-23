//! PostgreSQL `xqueue_jobs.payload` fast binary codec (`XQP1`) with transparent
//! legacy MessagePack fallback, plus `JobInput` builder.
//!
//! Eliminates per-job `Job::clone()`, Base64 encoding, `serde_json::Value` AST construction,
//! and `rmpv::Value` tree conversion on every PG19 `PUSH`, `PUSHB`, `PULLB`, and `ACKB`.

use super::codec_bin::{PG_JOB_MAGIC_V2, decode_xqp2_job, encode_xqp2_job};
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, DlqEntry, Job, JobInput, JobState};

const PG_JOB_MAGIC: &[u8; 4] = b"XQP1";
const PG_DLQ_MAGIC: &[u8; 4] = b"XQD1";
const NO_CHECKPOINT: u32 = u32::MAX;

/// Legacy envelope kept for read compatibility with pre-0.1.3 PG rows.
#[derive(Debug, Clone, serde::Deserialize)]
struct LegacyPgJobPayload {
    job: Job,
    data_b64: String,
    #[serde(default)]
    checkpoint_b64: Option<String>,
}

/// Encode `Job` into zero-JSON `XQP2` compact binary format.
pub(crate) fn encode_pg_job(job: &Job) -> Vec<u8> {
    encode_xqp2_job(job)
}

pub(crate) fn decode_pg_job(bytes: &[u8]) -> XResult<Job> {
    if bytes.len() >= 12 && &bytes[..4] == PG_JOB_MAGIC_V2 {
        return decode_xqp2_job(bytes);
    }
    if bytes.len() >= 12 && &bytes[..4] == PG_JOB_MAGIC {
        let data_len = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
        let data_end = 8usize.saturating_add(data_len);
        if data_end.saturating_add(4) > bytes.len() {
            return Err(XQueueError::Storage("Truncated XQP1 data section".into()));
        }
        let data_slice = &bytes[8..data_end];
        let cp_len_raw = u32::from_be_bytes([
            bytes[data_end],
            bytes[data_end + 1],
            bytes[data_end + 2],
            bytes[data_end + 3],
        ]);
        let (cp_opt, json_start) = if cp_len_raw == NO_CHECKPOINT {
            (None, data_end + 4)
        } else {
            let cp_start = data_end + 4;
            let cp_end = cp_start.saturating_add(cp_len_raw as usize);
            if cp_end > bytes.len() {
                return Err(XQueueError::Storage("Truncated XQP1 checkpoint section".into()));
            }
            (Some(bytes[cp_start..cp_end].to_vec().into_boxed_slice()), cp_end)
        };
        let mut job: Job = serde_json::from_slice(&bytes[json_start..])
            .map_err(|e| XQueueError::Storage(format!("Decode XQP1 job failed: {e}")))?;
        job.data_msgpack = data_slice.to_vec().into_boxed_slice();
        job.checkpoint_result_msgpack = cp_opt;
        return Ok(job);
    }

    // Legacy v0.1.0-0.1.2 MessagePack envelope fallback
    use base64::Engine;
    let j = msgpack_bytes_to_json(bytes);
    let env: LegacyPgJobPayload = serde_json::from_value(j)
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
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(PG_DLQ_MAGIC);
    let _ = serde_json::to_writer(&mut out, entry);
    out
}

pub(crate) fn decode_dlq_entry(bytes: &[u8]) -> Option<DlqEntry> {
    if bytes.len() >= 4 && &bytes[..4] == PG_DLQ_MAGIC {
        return serde_json::from_slice(&bytes[4..]).ok();
    }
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
        weight: if input.weight > 1 { Some(input.weight) } else { None },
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

#[cfg(test)]
mod tests {
    use super::*;
    use xqueue_core::codec::json_to_msgpack_bytes;

    #[test]
    fn xqp2_job_roundtrip_plain_and_full_cold_fields() {
        let id = CompactJobId::from_str_smart("0196a1b2-c3d4-7e5f-8000-000000000123");
        let mut job = build_job_from_input(
            "orders",
            id,
            JobInput {
                name: "charge".into(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({"amt": 99})).unwrap(),
                priority: 5.0,
                tags: vec!["vip".into(), "eu".into()],
                ..JobInput::default()
            },
            1_700_000_000_000,
        );
        job.checkpoint_result_msgpack = Some(vec![0x81, 0xa1, b'k', 0x01].into_boxed_slice());
        job.started_at = Some(1_700_000_000_050);
        job.attempts_started = Some(1);
        job.processed_by = Some("worker-1".into());
        let enc = encode_pg_job(&job);
        assert!(enc.starts_with(PG_JOB_MAGIC_V2));
        assert_eq!(decode_pg_job(&enc).unwrap(), job);

        // Full cold fields (KeepJobsPolicy::Config + timeline + stacktrace + manually_parked)
        job.remove_on_complete = xqueue_core::KeepJobsPolicy::Count(50);
        job.stacktrace = Some(vec!["err line 1".into()]);
        job.manually_parked = Some(true);
        job.keep_logs = Some(12);
        let enc_cold = encode_pg_job(&job);
        assert_eq!(decode_pg_job(&enc_cold).unwrap(), job);
    }
}
