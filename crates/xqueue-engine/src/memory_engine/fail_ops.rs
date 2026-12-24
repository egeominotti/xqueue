//! Active job FAIL entry point: lease verification, timeout retirement, and retry requeuing.

use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::ActiveJobEntry;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    CompactJobId, EventType, FailureReason, JobEvent, JobLocation, JobRecord, JobState,
    JobTimelineEntry, KeepJobsPolicy, QueueId, TransitionOutcome, calculate_backoff, now_ms,
};

enum FailExtractResult {
    Entry(Box<ActiveJobEntry>),
    AlreadyFinalized,
    NotActive,
}

impl ShardedMemoryEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fail_internal(
        &self,
        id: &CompactJobId,
        error: Option<String>,
        token: Option<&str>,
        unrecoverable: bool,
        stack: Option<Vec<String>>,
        remove_on_fail_override: Option<KeepJobsPolicy>,
        retry_delay_ms: Option<i64>,
        reason: FailureReason,
        is_broker_timeout: bool,
    ) -> XResult<TransitionOutcome> {
        let now = now_ms();
        let entry = match self.extract_active_for_fail(id, token, is_broker_timeout)? {
            FailExtractResult::Entry(e) => *e,
            FailExtractResult::AlreadyFinalized => return Ok(TransitionOutcome::AlreadyFinalized),
            FailExtractResult::NotActive => {
                return Err(XQueueError::domain(
                    format!("Job {id} is not active"),
                    Some(ErrorCode::JobNotInState),
                ));
            }
        };

        let queue = entry.queue_name;
        let sidx = self.queue_shard_idx(&queue);
        let qid = self.interner.intern_queue(&queue);
        let mut rec = entry.record;
        let started_at = rec.started_at().unwrap_or(now);

        if let Some(ref cid) = entry.client_id {
            self.client_jobs.remove_job(cid.as_str(), id);
        }

        // Release concurrency & group slots
        {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(&queue, qid);
            q.concurrency.release(id);
            if let Some(gsym) = entry.group_sym {
                q.group_limiters.release_slot(gsym, id);
                q.active_group_holders.remove(id);
            }
        }

        // Persist first `stack_trace_limit` lines of stacktrace
        if let Some(mut st) = stack {
            let limit = rec
                .extras
                .as_deref()
                .map(|e| e.stack_trace_limit)
                .unwrap_or(xqueue_core::DEFAULT_STACK_TRACE_LIMIT);
            st.truncate(limit);
            rec.extras_mut().stacktrace = Some(st);
        }

        rec.attempts = rec.attempts.saturating_add(1);
        let max_attempts = rec.max_attempts_u32();
        let should_retry = !unrecoverable && (rec.attempts as u32) < max_attempts;
        let err_msg = error.unwrap_or_else(|| "Job failed".to_string());

        if should_retry {
            return self.requeue_failed_for_retry(
                id,
                &queue,
                sidx,
                qid,
                rec,
                err_msg,
                retry_delay_ms,
                now,
            );
        }

        self.commit_terminal_failure(
            id,
            &queue,
            sidx,
            qid,
            rec,
            started_at,
            max_attempts,
            unrecoverable,
            err_msg,
            remove_on_fail_override,
            reason,
            now,
        )
        .await
    }

    fn extract_active_for_fail(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        is_broker_timeout: bool,
    ) -> XResult<FailExtractResult> {
        let pidx = self.proc_shard_idx(id);
        let mut pshard = self.processing_shards[pidx].write();
        if let Some(entry) = pshard.active.get(id) {
            if !is_broker_timeout {
                if let Some(ref lock) = entry.lock {
                    if let Some(tok) = token {
                        if !lock.token.eq_str(tok) {
                            if pshard
                                .retired_timeout_tokens
                                .peek(id)
                                .is_some_and(|t| t.eq_str(tok))
                                || pshard
                                    .stall_retry_tokens
                                    .peek(id)
                                    .is_some_and(|t| t.eq_str(tok))
                            {
                                return Ok(FailExtractResult::AlreadyFinalized);
                            }
                            return Err(XQueueError::lock_mismatch("Invalid lock token"));
                        }
                    } else {
                        return Err(XQueueError::lock_mismatch(
                            "Lock token required for leased active job",
                        ));
                    }
                }
            } else {
                // Broker timeout retires the current delivery's lease token so a late worker ACK/FAIL returns already-finalized!
                let retired_tok = entry.lock.as_ref().map(|l| l.token.clone());
                if let Some(tok) = retired_tok {
                    pshard.retired_timeout_tokens.insert(id.clone(), tok);
                }
                pshard.timed_out_jobs.insert(id.clone());
            }
            pshard.stalled_candidates.remove(id);
            Ok(match pshard.active.remove(id) {
                Some(e) => FailExtractResult::Entry(Box::new(e)),
                None => FailExtractResult::NotActive,
            })
        } else {
            let is_retired = match token {
                Some(tok) => {
                    pshard
                        .retired_timeout_tokens
                        .peek(id)
                        .is_some_and(|t| t.eq_str(tok))
                        || pshard
                            .stall_retry_tokens
                            .peek(id)
                            .is_some_and(|t| t.eq_str(tok))
                }
                None => pshard.timed_out_jobs.contains(id),
            };
            if is_retired {
                Ok(FailExtractResult::AlreadyFinalized)
            } else {
                Ok(FailExtractResult::NotActive)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn requeue_failed_for_retry(
        &self,
        id: &CompactJobId,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        mut rec: JobRecord,
        err_msg: String,
        retry_delay_ms: Option<i64>,
        now: i64,
    ) -> XResult<TransitionOutcome> {
        let delay = match retry_delay_ms {
            Some(d) if d >= 0 => d,
            _ => calculate_backoff(
                rec.backoff_f64(),
                rec.extras
                    .as_deref()
                    .and_then(|e| e.backoff_config.as_deref()),
                rec.attempts as u32,
            ),
        };
        rec.run_at = if delay > 0 {
            now.saturating_add(delay)
        } else {
            rec.run_at.min(now)
        };
        rec.materialize_timeline(&self.interner);
        rec.set_started_at(None);
        rec.state = if delay > 0 {
            JobState::Delayed
        } else {
            JobState::Waiting
        };
        rec.push_timeline(JobTimelineEntry {
            state: std::borrow::Cow::Borrowed("retried"),
            timestamp: now,
            attempt: Some(rec.attempts as u32),
            worker: None,
            error: Some(err_msg.clone()),
        });

        let attempts_made = rec.attempts as u32;
        let view = rec.to_job_view(&self.interner);
        self.persistence.update_for_retry(&view)?;

        let slot = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            let slot = q.slab.insert(rec);
            q.enqueue_slot(slot, now, false, false);
            slot
        };
        self.job_index
            .insert(id.clone(), JobLocation::queue(sidx, qid, slot));
        let id_str = id.to_string_owned();
        self.streams.reopen_stream(&id_str);
        self.emit_rich_event(JobEvent {
            event_type: EventType::Failed.as_str().to_string(),
            queue: queue.to_string(),
            job_id: id_str.clone(),
            timestamp: now,
            error: Some(err_msg.clone()),
            group_id: view.group_id.clone(),
            terminal: Some(false),
            attempts_made: Some(attempts_made),
            ..Default::default()
        });
        self.emit_rich_event(JobEvent {
            event_type: EventType::Retried.as_str().to_string(),
            queue: queue.to_string(),
            job_id: id_str,
            timestamp: now,
            error: Some(err_msg),
            group_id: view.group_id,
            prev_state: Some("failed".to_string()),
            ..Default::default()
        });
        self.waiters.notify(queue, 1);
        Ok(TransitionOutcome::Applied)
    }
}
