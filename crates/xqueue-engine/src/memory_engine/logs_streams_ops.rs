//! Per-job structured log storage and active job streaming chunks/snapshots/subscriptions.

use crate::memory_engine::ShardedMemoryEngine;
use crate::streams::{JobStreamMessage, normalize_stream_event, validate_stream_chunk_bytes};
use tokio::sync::broadcast;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    CompactJobId, JobLocationKind, JobLogEntry, JobState, JobStreamChunk, JobStreamSnapshot,
    now_ms,
};

const MAX_LOGS_PER_JOB: usize = 100;
const MAX_KEEP_LOGS_CAP: usize = 10_000;

impl ShardedMemoryEngine {
    pub(crate) fn add_log_impl(
        &self,
        id: &CompactJobId,
        message: String,
        level: String,
        keep_logs: Option<usize>,
    ) -> XResult<bool> {
        if self.get_state_impl(id) == JobState::Unknown {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        }
        let cap = keep_logs.unwrap_or(MAX_LOGS_PER_JOB).min(MAX_KEEP_LOGS_CAP);
        let mut logs = self.job_logs.write();
        if cap == 0 {
            logs.insert(id.clone(), Vec::new());
            return Ok(true);
        }
        let entry = JobLogEntry {
            timestamp: now_ms(),
            level,
            message,
        };
        if let Some(list) = logs.get_mut(id) {
            list.push(entry);
            while list.len() > cap {
                list.remove(0);
            }
        } else {
            logs.insert(id.clone(), vec![entry]);
        }
        Ok(true)
    }

    pub(crate) fn get_logs_impl(
        &self,
        id: &CompactJobId,
        start: Option<usize>,
        end: Option<i64>,
        asc: bool,
    ) -> XResult<(Vec<JobLogEntry>, usize)> {
        let mut logs = self.job_logs.write();
        let Some(list) = logs.get(id) else {
            return Ok((Vec::new(), 0));
        };
        let total = list.len();
        let mut ordered = list.clone();
        if !asc {
            ordered.reverse();
        }
        let s = start.unwrap_or(0) as i64;
        let e = end.unwrap_or(-1);
        let sliced = xqueue_core::relay::slice_inclusive(&ordered, s, e);
        Ok((sliced, total))
    }

    pub(crate) fn clear_logs_impl(
        &self,
        id: &CompactJobId,
        keep_logs: Option<usize>,
    ) -> XResult<()> {
        let mut logs = self.job_logs.write();
        match keep_logs {
            Some(k) if k > 0 => {
                if let Some(list) = logs.get_mut(id)
                    && list.len() > k
                {
                    let drain_n = list.len() - k;
                    list.drain(0..drain_n);
                }
            }
            _ => {
                logs.remove(id);
            }
        }
        Ok(())
    }

    pub(crate) fn stream_chunk_impl(
        &self,
        id: &CompactJobId,
        data: serde_json::Value,
        event: String,
        token: Option<&str>,
    ) -> XResult<JobStreamChunk> {
        let norm_event = normalize_stream_event(&event)?;
        let byte_size = validate_stream_chunk_bytes(&data)?;
        let now = now_ms();
        let pidx = self.proc_shard_idx(id);
        {
            let pshard = self.processing_shards[pidx].read();
            let Some(entry) = pshard.active.get(id) else {
                return Err(XQueueError::domain(
                    format!("Job {id} is not active"),
                    Some(ErrorCode::JobNotInState),
                ));
            };
            if let Some(ref lock) = entry.lock {
                if let Some(tok) = token
                    && !lock.token.eq_str(tok)
                {
                    return Err(XQueueError::lock_mismatch("Invalid lock token"));
                }
                if now >= lock.expires_at {
                    return Err(XQueueError::lock_mismatch("Lock expired"));
                }
            }
        }
        Ok(self.streams.append_chunk_with_bytes(
            &id.to_string_owned(),
            norm_event,
            data,
            byte_size,
        ))
    }

    fn resolve_stream_state(
        &self,
        id: &CompactJobId,
        now: i64,
    ) -> (bool, JobState, Option<serde_json::Value>, Option<String>) {
        if let Some(loc) = self.job_index.get(id).map(|r| *r) {
            match loc.kind {
                JobLocationKind::Processing
                | JobLocationKind::Queue
                | JobLocationKind::WaitingDeps
                | JobLocationKind::WaitingChildren => {
                    return (false, self.get_state_impl(id), None, None);
                }
                JobLocationKind::Completed => {
                    let res = self
                        .get_result_impl(id)
                        .ok()
                        .flatten()
                        .map(|b| xqueue_core::codec::msgpack_bytes_to_json(&b));
                    return (true, JobState::Completed, res, None);
                }
                JobLocationKind::Dlq => {
                    let err = self.lookup_dlq_error(id, loc);
                    return (true, JobState::Failed, None, err);
                }
            }
        }

        // Check memory-only removedResults for `removeOnComplete` completed jobs!
        if let Some(opt_res) = self.removed_results.lock().get(id, now) {
            let res = opt_res.map(|b| xqueue_core::codec::msgpack_bytes_to_json(&b));
            return (true, JobState::Completed, res, None);
        }

        match self.get_state_impl(id) {
            JobState::Completed => {
                let res = self
                    .get_result_impl(id)
                    .ok()
                    .flatten()
                    .map(|b| xqueue_core::codec::msgpack_bytes_to_json(&b));
                (true, JobState::Completed, res, None)
            }
            JobState::Failed => {
                let err = self
                    .get_job_impl(id)
                    .ok()
                    .flatten()
                    .and_then(|j| j.failed_reason);
                (true, JobState::Failed, None, err)
            }
            JobState::Unknown => (true, JobState::Unknown, None, None),
            live => (false, live, None, None),
        }
    }

    fn lookup_dlq_error(
        &self,
        id: &CompactJobId,
        loc: xqueue_core::JobLocation,
    ) -> Option<String> {
        let sidx = loc.shard_idx as usize;
        let qname = self.interner.resolve(loc.queue_id.0)?;
        self.shards[sidx]
            .read()
            .queues
            .get(&qname)
            .and_then(|q| q.dlq.get(id))
            .and_then(|e| e.error.clone())
    }

    pub(crate) fn get_job_stream_impl(
        &self,
        id: &CompactJobId,
        after_seq: u64,
        limit: usize,
    ) -> XResult<JobStreamSnapshot> {
        let mut snap = self
            .streams
            .get_snapshot(&id.to_string_owned(), after_seq, limit);
        if snap.closed {
            return Ok(snap);
        }
        let (closed, st, res, err) = self.resolve_stream_state(id, now_ms());
        snap.closed = closed;
        snap.state = Some(st.as_str().to_string());
        if closed {
            snap.result = res;
            snap.error = err;
        }
        Ok(snap)
    }

    /// Resolve live/terminal/removed/unknown state and subscribe atomically without hanging on unknown jobs.
    pub fn subscribe_job_stream_impl(
        &self,
        id: &CompactJobId,
        after_seq: u64,
    ) -> (JobStreamSnapshot, Option<broadcast::Receiver<JobStreamMessage>>) {
        let id_str = id.to_string_owned();
        let (closed, st, res, err) = self.resolve_stream_state(id, now_ms());
        if closed {
            return self.streams.subscribe(
                &id_str,
                after_seq,
                Some((st.as_str().to_string(), res, err)),
            );
        }
        let (mut snap, rx) = self.streams.subscribe(&id_str, after_seq, None);
        if !snap.closed && snap.state.is_none() {
            snap.state = Some(st.as_str().to_string());
        }
        (snap, rx)
    }
}
