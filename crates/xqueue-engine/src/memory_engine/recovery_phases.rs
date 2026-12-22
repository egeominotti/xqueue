//! Recovery Phase 1 (metadata, queue/group states, DLQ) and Phase 2 (active crash recovery).

use crate::memory_engine::ShardedMemoryEngine;
use crate::persistence::{PersistedGroupState, PersistedQueueState};
use ahash::AHashSet;
use xqueue_core::limiter::QueueRateLimiter;
use xqueue_core::{
    CompactJobId, DlqEntry, FlowFailureMode, FlowFailureRecord, Job, JobLocation, JobState,
};

impl ShardedMemoryEngine {
    pub(crate) fn recover_phase1_metadata_and_dlq(
        &self,
        dependency_completions: Vec<(CompactJobId, bool)>,
        queue_states: Vec<PersistedQueueState>,
        group_states: Vec<PersistedGroupState>,
        completed_counts: Vec<(String, u64)>,
        dlq_entries: Vec<(String, DlqEntry)>,
        now: i64,
    ) -> AHashSet<CompactJobId> {
        {
            let mut dep_c = self.dep_completions.write();
            for (id, pinned) in dependency_completions {
                dep_c.mark_completed(id, pinned);
            }
        }
        for qs in queue_states {
            let sidx = self.queue_shard_idx(&qs.name);
            let qid = self.interner.intern_queue(&qs.name);
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(&qs.name, qid);
            q.paused = qs.paused;
            if let Some(sc) = qs.stall_config {
                q.stall_config = sc;
            }
            if let Some(dc) = qs.dlq_config {
                q.dlq.config = dc;
            }
            if let Some(rl) = qs.rate_limit {
                let expired = qs.rate_limit_expires_at.is_some_and(|e| now >= e);
                if !expired {
                    let ttl = qs.rate_limit_expires_at.map(|e| e - now);
                    q.rate_limiter = Some(QueueRateLimiter::new(
                        rl,
                        qs.rate_limit_duration.unwrap_or(1000),
                        ttl,
                        now,
                    ));
                }
            }
            if let Some(cl) = qs.concurrency_limit {
                let expired = qs.concurrency_expires_at.is_some_and(|e| now >= e);
                if !expired {
                    let ttl_s = qs
                        .concurrency_expires_at
                        .map(|e| ((e - now).max(1) as f64) / 1000.0);
                    q.concurrency.set_limit(cl, ttl_s, [], now);
                }
            }
        }
        for gs in group_states {
            let sidx = self.queue_shard_idx(&gs.queue);
            let qid = self.interner.intern_queue(&gs.queue);
            let gsym = self.interner.intern_group(&gs.group_id);
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(&gs.queue, qid);
            if gs.paused {
                q.group_limiters.pause_group(gsym);
            }
            if let (Some(max), Some(dur)) = (gs.rate_limit, gs.rate_duration) {
                q.group_limiters.set_rate_limit(gsym, max, dur);
            }
            if let Some(conc) = gs.concurrency_limit {
                let expired = gs.concurrency_expires_at.is_some_and(|e| now >= e);
                if !expired {
                    let ttl_s = gs
                        .concurrency_expires_at
                        .map(|e| ((e - now).max(1) as f64) / 1000.0);
                    q.group_limiters.set_concurrency(gsym, conc, ttl_s, now);
                }
            }
        }
        for (qname, cnt) in completed_counts {
            let sidx = self.queue_shard_idx(&qname);
            let qid = self.interner.intern_queue(&qname);
            let mut shard = self.shards[sidx].write();
            shard.get_or_create(&qname, qid).completed_count = cnt;
        }

        // Track DLQ IDs to suppress stale duplicates during active/pending recovery
        let mut dlq_ids: AHashSet<CompactJobId> = AHashSet::new();
        for (qname, entry) in dlq_entries {
            let id = entry.job.id.clone();
            dlq_ids.insert(id.clone());
            let sidx = self.queue_shard_idx(&qname);
            let qid = self.interner.intern_queue(&qname);
            {
                let mut shard = self.shards[sidx].write();
                shard.get_or_create(&qname, qid).dlq.push(entry);
            }
            self.job_index.insert(id, JobLocation::dlq(sidx, qid));
        }
        dlq_ids
    }

    pub(crate) fn recover_phase2_active_jobs(
        &self,
        active_jobs: Vec<Job>,
        dlq_ids: &AHashSet<CompactJobId>,
        recovered_flow_failures: &mut Vec<FlowFailureRecord>,
        now: i64,
    ) {
        for mut job in active_jobs {
            if dlq_ids.contains(&job.id) {
                let _ = self.persistence.delete_job(&job.id, None);
                continue;
            }
            // Discard preventOverlap cron jobs instead of requeuing
            if job.cron_name.is_some()
                && job
                    .unique_key
                    .as_deref()
                    .is_some_and(|u| u.starts_with("cron:"))
            {
                let _ = self.persistence.delete_job(&job.id, None);
                continue;
            }
            let sidx = self.queue_shard_idx(&job.queue);
            let qid = self.interner.intern_queue(&job.queue);
            let max_stalls = {
                let mut shard = self.shards[sidx].write();
                shard.get_or_create(&job.queue, qid).stall_config.max_stalls
            };
            job.stall_count += 1;
            job.attempts += 1;
            job.started_at = None;
            let exceeded = job.attempts >= job.max_attempts
                || (max_stalls > 0 && job.stall_count >= max_stalls);
            if exceeded {
                let ff = job.parent_id.as_ref().and_then(|pid| {
                    FlowFailureMode::from_flags(
                        job.fail_parent_on_failure,
                        job.continue_parent_on_failure,
                        job.ignore_dependency_on_failure,
                        job.remove_dependency_on_failure,
                    )
                    .map(|mode| FlowFailureRecord {
                        parent_id: pid.clone(),
                        child_id: job.id.clone(),
                        child_queue: job.queue.clone(),
                        mode,
                        error: "Job stalled during broker crash recovery".to_string(),
                        created_at: now,
                    })
                });
                let dlq_entry = xqueue_core::dlq::build_dlq_entry(
                    job.clone(),
                    xqueue_core::FailureReason::Stalled,
                    Some("Job stalled during broker crash recovery".to_string()),
                    now,
                    vec![],
                );
                let _ = self.persistence.commit_failed_job(
                    &job.id,
                    &job.queue,
                    Some(&dlq_entry),
                    ff.as_ref(),
                );
                if let Some(f) = ff {
                    recovered_flow_failures.push(f);
                }
                {
                    let mut shard = self.shards[sidx].write();
                    shard.get_or_create(&job.queue, qid).dlq.push(dlq_entry);
                }
                self.job_index
                    .insert(job.id.clone(), JobLocation::dlq(sidx, qid));
            } else {
                let delay = xqueue_core::calculate_backoff(
                    job.backoff,
                    job.backoff_config.as_ref(),
                    job.attempts,
                );
                job.run_at = now.saturating_add(delay);
                job.state = Some(if delay > 0 {
                    JobState::Delayed
                } else {
                    JobState::Waiting
                });
                let _ = self.persistence.update_for_retry(&job);
                self.restore_pending_job(job, now);
            }
        }
    }
}
