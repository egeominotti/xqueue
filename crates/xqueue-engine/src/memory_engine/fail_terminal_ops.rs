//! Terminal failure commit: DLQ persistence, `KeepJobsPolicy` retention, stream close,
//! `FlowFailure` propagation, and `keepLastIfActive` successor enqueue.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::XResult;
use xqueue_core::{
    AttemptRecord, CompactJobId, EventType, FailureReason, FlowFailureMode, FlowFailureRecord,
    JobEvent, JobInput, JobLocation, JobLocationKind, JobRecord, JobState, JobTimelineEntry,
    KeepJobsPolicy, QueueId, TransitionOutcome,
};

impl ShardedMemoryEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_terminal_failure(
        &self,
        id: &CompactJobId,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        mut rec: JobRecord,
        started_at: i64,
        max_attempts: u32,
        unrecoverable: bool,
        err_msg: String,
        remove_on_fail_override: Option<KeepJobsPolicy>,
        reason: FailureReason,
        now: i64,
    ) -> XResult<TransitionOutcome> {
        rec.materialize_timeline(&self.interner);
        rec.state = JobState::Failed;
        rec.set_completed_at(Some(now));
        rec.push_timeline(JobTimelineEntry {
            state: std::borrow::Cow::Borrowed("failed"),
            timestamp: now,
            attempt: Some(rec.attempts as u32),
            worker: None,
            error: Some(err_msg.clone()),
        });

        let job_rof = rec.remove_on_fail_policy();
        let eff_policy = xqueue_core::resolve_effective_keep_jobs(
            &job_rof,
            remove_on_fail_override.as_ref(),
        );
        let remove_immediately = eff_policy.removes_immediately();
        let unique_key = rec
            .extras
            .as_deref()
            .and_then(|e| e.unique_key.as_deref().map(str::to_string));

        let mut job_view = rec.to_job_view(&self.interner);
        job_view.failed_reason = Some(err_msg.clone());
        let final_reason = if !unrecoverable
            && matches!(reason, FailureReason::ExplicitFail)
            && (rec.attempts as u32) >= max_attempts
            && max_attempts > 1
        {
            FailureReason::MaxAttemptsExceeded
        } else {
            reason
        };

        let attempt_rec = AttemptRecord {
            attempt: rec.attempts as u32,
            started_at,
            failed_at: now,
            reason: final_reason,
            error: Some(err_msg.clone()),
            duration: now.saturating_sub(started_at).max(0),
        };
        let dlq_entry = xqueue_core::dlq::build_dlq_entry(
            job_view.clone(),
            final_reason,
            Some(err_msg.clone()),
            now,
            vec![attempt_rec],
        );

        let flow_failure = job_view.parent_id.as_ref().and_then(|pid| {
            FlowFailureMode::from_flags(
                job_view.fail_parent_on_failure,
                job_view.continue_parent_on_failure,
                job_view.ignore_dependency_on_failure,
                job_view.remove_dependency_on_failure,
            )
            .map(|mode| FlowFailureRecord {
                parent_id: pid.clone(),
                child_id: id.clone(),
                child_queue: queue.to_string(),
                mode,
                error: err_msg.clone(),
                created_at: now,
            })
        });

        // Commit failure + flow_failure atomically to storage BEFORE updating RAM!
        self.persistence.commit_failed_job(
            id,
            queue,
            if remove_immediately {
                None
            } else {
                Some(&dlq_entry)
            },
            flow_failure.as_ref(),
        )?;
        let _ = self
            .persistence
            .record_metric_bucket(queue, "failed", now / 60_000, now);

        let attempts_made = rec.attempts as u32;
        let (dedup_next, evicted_dlq_ids): (Option<JobInput>, Vec<CompactJobId>) = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            if let Some(ref uk) = unique_key {
                q.unique_keys.release_if_owner(uk, id);
            }
            let mut evicted_ids = Vec::new();
            if !remove_immediately {
                if let Some(ev_id) = q.dlq.push(dlq_entry) {
                    evicted_ids.push(ev_id);
                }
                // Enforce KeepJobsPolicy count/age on DLQ if specified
                evicted_ids.extend(Self::apply_keep_jobs_dlq(
                    q,
                    &eff_policy,
                    now,
                    &self.job_index,
                ));
            }
            let next = q.pending_dedup_next.remove(id).or_else(|| {
                rec.extras
                    .as_deref()
                    .and_then(|e| e.deduplication_next_job.as_deref().cloned())
            });
            (next, evicted_ids)
        };
        for ev_id in evicted_dlq_ids {
            self.job_index.remove_if_kind(&ev_id, JobLocationKind::Dlq);
            let _ = self.persistence.delete_dlq_entry(queue, &ev_id);
        }

        if remove_immediately {
            self.job_index.remove(id);
        } else {
            self.job_index
                .insert(id.clone(), JobLocation::dlq(sidx, qid));
        }

        self.streams
            .close_stream(&id.to_string_owned(), "failed", None, Some(err_msg.clone()));
        self.notify_wait_job(id);
        self.throughput.inc_fail(1);
        self.events.record_failed_metric(queue, now);
        self.emit_rich_event(JobEvent {
            event_type: EventType::Failed.as_str().to_string(),
            queue: queue.to_string(),
            job_id: id.to_string_owned(),
            timestamp: now,
            error: Some(err_msg),
            group_id: job_view.group_id.clone(),
            terminal: Some(true),
            attempts_made: Some(attempts_made),
            ..Default::default()
        });
        self.waiters.notify(queue, 1);

        if let Some(ff) = flow_failure {
            self.apply_flow_failure_sync(ff, now);
        }
        if let Some(next_inp) = dedup_next {
            let _ = self.push_impl(queue, next_inp).await;
        }

        Ok(TransitionOutcome::Applied)
    }
}
