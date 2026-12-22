//! Post-claim publication into `ProcessingShard`s, TTL-expiry DLQ routing, active persistence,
//! and `deferredFailure` immediate rejection on pull delivery.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::pull_single::ClaimedCandidate;
use crate::shard::ActiveJobEntry;
use xqueue_core::{
    CompactJobId, DEFAULT_LOCK_TTL_MS, EventType, FailureReason, GroupSym, Job, JobLocation,
    JobLock, JobRecord, JobState, PullOptions, QueueId, SlotKey, generate_uuid_v7_string,
};

impl ShardedMemoryEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn finalize_claimed_batch(
        &self,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        opts: &PullOptions,
        now: i64,
        expired_records: Vec<JobRecord>,
        claimed_records: Vec<(JobRecord, Option<GroupSym>)>,
    ) -> Vec<ClaimedCandidate> {
        // Move TTL-expired jobs to DLQ (outside shard lock cleanly)
        for exp_rec in expired_records {
            let exp_id = exp_rec.id.clone();
            let view = exp_rec.to_job_view(&self.interner);
            let dlq_entry = xqueue_core::dlq::build_dlq_entry(
                view,
                FailureReason::TtlExpired,
                Some("Job TTL expired".to_string()),
                now,
                vec![],
            );
            let _ = self
                .persistence
                .commit_failed_job(&exp_id, queue, Some(&dlq_entry), None);
            {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(queue, qid);
                q.dlq.push(dlq_entry);
            }
            self.job_index
                .insert(exp_id.clone(), JobLocation::dlq(sidx, qid));
            self.notify_wait_job(&exp_id);
        }

        if claimed_records.is_empty() {
            return Vec::new();
        }

        // Publish claimed records into processing_shards & create lease locks!
        let lock_ttl = opts
            .lock_ttl_ms
            .filter(|&t| t > 0)
            .unwrap_or(self.config.default_lock_ttl_ms.max(DEFAULT_LOCK_TTL_MS));
        let mut out = Vec::with_capacity(claimed_records.len());

        for (rec, gsym_opt) in claimed_records {
            let id = rec.id.clone();
            let pidx = self.proc_shard_idx(&id);
            let deferred_failure = rec
                .extras
                .as_deref()
                .and_then(|e| e.deferred_failure.as_deref().map(str::to_string));
            let started_at = rec.started_at().unwrap_or(now);
            let attempts_started = rec.extras.as_deref().map(|e| e.attempts_started).unwrap_or(1);

            let (lock, token) = if let Some(ref owner) = opts.owner {
                let tok = generate_uuid_v7_string();
                let lk = JobLock {
                    job_id: id.clone(),
                    token: tok.clone(),
                    owner: owner.clone(),
                    created_at: now,
                    expires_at: now.saturating_add(lock_ttl),
                    last_renewal_at: now,
                    renewal_count: 0,
                    ttl: lock_ttl,
                };
                (Some(lk), Some(tok))
            } else {
                (None, None)
            };

            let mut view = rec.to_job_view(&self.interner);
            view.state = Some(JobState::Active);

            let client_id_owned = if opts.detach {
                None
            } else {
                opts.client_id.clone()
            };

            let deliv_gen = {
                let mut pshard = self.processing_shards[pidx].write();
                // Clear any previous delivery lock & retire its token
                if let Some(prev) = pshard.active.remove(&id)
                    && let Some(prev_lk) = prev.lock
                {
                    pshard.stale_active_tokens.insert(id.clone(), prev_lk.token);
                }
                let g = pshard.alloc_gen();
                pshard.active.insert(
                    id.clone(),
                    ActiveJobEntry {
                        record: rec,
                        queue_name: queue.to_string(),
                        lock,
                        delivery_gen: g,
                        client_id: client_id_owned.clone(),
                        group_sym: gsym_opt,
                    },
                );
                g
            };

            self.job_index.insert(
                id.clone(),
                JobLocation::processing(sidx, qid, SlotKey::NONE, deliv_gen),
            );
            if let Some(cid) = client_id_owned {
                self.client_jobs
                    .write()
                    .entry(cid)
                    .or_default()
                    .insert(id);
            }

            out.push(ClaimedCandidate {
                job: view,
                token,
                deferred_failure,
                started_at,
                attempts_started,
            });
        }

        out
    }

    pub(crate) async fn deliver_claimed_batch(
        &self,
        queue: &str,
        claimed: Vec<ClaimedCandidate>,
    ) -> Vec<(Job, Option<String>)> {
        // Persist active state before delivering to worker
        let active_updates: Vec<(CompactJobId, i64, Option<String>, u32)> = claimed
            .iter()
            .filter(|c| c.deferred_failure.is_none())
            .map(|c| {
                (
                    c.job.id.clone(),
                    c.started_at,
                    c.job.processed_by.clone(),
                    c.attempts_started,
                )
            })
            .collect();
        if active_updates.len() == 1 {
            let (ref id, st, ref pb, att) = active_updates[0];
            let _ = self.persistence.mark_active(id, st, pb.as_deref(), att);
        } else if !active_updates.is_empty() {
            let _ = self.persistence.mark_active_batch(&active_updates);
        }

        let mut delivered = Vec::with_capacity(claimed.len());
        for c in claimed {
            if let Some(df_err) = c.deferred_failure {
                // `deferredFailure`: immediately fail unrecoverably upon claim!
                let _ = self
                    .fail_internal(
                        &c.job.id,
                        Some(df_err),
                        c.token.as_deref(),
                        true,
                        None,
                        None,
                        None,
                        FailureReason::ExplicitFail,
                        false,
                    )
                    .await;
                continue;
            }
            self.emit_event(
                EventType::Pulled,
                queue,
                &c.job.id,
                None,
                None,
                None,
                c.job.group_id.clone(),
            );
            delivered.push((c.job, c.token));
        }
        delivered
    }
}
