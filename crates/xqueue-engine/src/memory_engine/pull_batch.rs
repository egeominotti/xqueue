//! Post-claim publication into `ProcessingShard`s, TTL-expiry DLQ routing, active persistence,
//! and `deferredFailure` immediate rejection on pull delivery.

use crate::backend::core_port::PulledBatch;
use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::pull_single::ClaimedCandidate;
use crate::shard::ActiveJobEntry;
use xqueue_core::error::XResult;
use xqueue_core::{
    CompactJobId, DEFAULT_LOCK_TTL_MS, EventType, FailureReason, GroupSym, Job, JobLocation,
    JobLocationKind, JobLock, JobRecord, JobState, PullOptions, QueueId, SlotKey,
    generate_uuid_v7_string,
};

impl ShardedMemoryEngine {
    /// Route TTL-expired jobs discovered during claim to DLQ (runs outside queue shard lock).
    pub(crate) fn finalize_expired_records(
        &self,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        now: i64,
        expired_records: Vec<JobRecord>,
    ) {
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
            let evicted_dlq = {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(queue, qid);
                q.dlq.push(dlq_entry)
            };
            if let Some(ev_id) = evicted_dlq {
                self.job_index.remove_if_kind(&ev_id, JobLocationKind::Dlq);
                let _ = self.persistence.delete_dlq_entry(queue, &ev_id);
            }
            self.job_index
                .insert(exp_id.clone(), JobLocation::dlq(sidx, qid));
            self.notify_wait_job(&exp_id);
        }
    }

    /// Publish claimed records into `processing_shards` and `job_index` while caller still holds
    /// `shards[sidx].write()`, strictly obeying `shards -> processing_shards` lock order.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_claimed_under_shard_lock(
        &self,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        opts: &PullOptions,
        now: i64,
        claimed_records: Vec<(JobRecord, Option<GroupSym>)>,
    ) -> Vec<ClaimedCandidate> {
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
                        queue_name: xqueue_core::CompactStr::from_str_slice(queue),
                        lock,
                        delivery_gen: g,
                        client_id: client_id_owned.as_deref().map(xqueue_core::CompactStr::from_str_slice),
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
        // Persist active state before delivering to worker (skip Vec/String clones in memory mode)
        if self.persistence.is_persistent() {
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
        }

        let mut delivered = Vec::with_capacity(claimed.len());
        let mut pulled_events = Vec::with_capacity(claimed.len());
        let ev_now = xqueue_core::now_ms();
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
            pulled_events.push(xqueue_core::JobEvent {
                event_type: EventType::Pulled.as_str().to_string(),
                queue: queue.to_string(),
                job_id: c.job.id.to_string_owned(),
                timestamp: ev_now,
                group_id: c.job.group_id.clone(),
                ..Default::default()
            });
            delivered.push((c.job, c.token));
        }
        if !pulled_events.is_empty() {
            self.emit_batch_rich_events(queue, pulled_events);
        }
        delivered
    }

    /// Synchronous non-blocking `PULLB` (`timeout_ms == 0`) fast path for `io_uring` workers.
    /// Returns `None` to fall back to async `pull_batch_impl` whenever long-poll, drain, or
    /// `deferredFailure` jobs may be present.
    pub(crate) fn try_pull_batch_sync_impl(
        &self,
        queue: &str,
        count: usize,
        opts: PullOptions,
    ) -> Option<XResult<PulledBatch>> {
        if opts.timeout_ms > 0
            || self.is_draining()
            || self.has_deferred_failure.load(std::sync::atomic::Ordering::Acquire)
            || !opts.tags.is_empty()
            || opts.worker_name.is_some()
        {
            return None;
        }
        let t0 = std::time::Instant::now();
        if let Err(e) = xqueue_core::validation::validate_queue_name(queue) {
            return Some(Err(e));
        }
        if count == 0 || count > xqueue_core::MAX_PULLB_COUNT {
            return Some(Err(xqueue_core::error::XQueueError::validation(format!(
                "PULLB count must be in 1..={}",
                xqueue_core::MAX_PULLB_COUNT
            ))));
        }
        let now = xqueue_core::now_ms();
        let (claimed, _) = self.try_claim_batch_sync(queue, count, &opts, &[], now);
        if claimed.is_empty() {
            return Some(Ok(Vec::new()));
        }
        if self.persistence.is_persistent() {
            let active_updates: Vec<(CompactJobId, i64, Option<String>, u32)> = claimed
                .iter()
                .map(|c| (c.job.id.clone(), c.started_at, c.job.processed_by.clone(), c.attempts_started))
                .collect();
            if active_updates.len() == 1 {
                let (ref id, st, ref pb, att) = active_updates[0];
                let _ = self.persistence.mark_active(id, st, pb.as_deref(), att);
            } else {
                let _ = self.persistence.mark_active_batch(&active_updates);
            }
        }
        let mut delivered = Vec::with_capacity(claimed.len());
        let mut pulled_events = Vec::with_capacity(claimed.len());
        for c in claimed {
            pulled_events.push(xqueue_core::JobEvent {
                event_type: EventType::Pulled.as_str().to_string(),
                queue: queue.to_string(),
                job_id: c.job.id.to_string_owned(),
                timestamp: now,
                group_id: c.job.group_id.clone(),
                ..Default::default()
            });
            delivered.push((c.job, c.token));
        }
        self.emit_batch_rich_events(queue, pulled_events);
        self.throughput.inc_pull(delivered.len() as u64);
        self.pull_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Some(Ok(delivered))
    }
}
