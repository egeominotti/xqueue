//! Synchronous shard candidate selection: ungrouped-before-grouped priority, tag matching,
//! `minWaitMs`, `minWaiting`, weighted TPM rate limiting, group lanes, and batch affinity.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::pull_single::ClaimedCandidate;
use crate::shard::QueueData;
use xqueue_core::group::GroupDequeueOutcome;
use xqueue_core::heap::{HeapSlotField, cmp_ready_ungrouped};
use xqueue_core::{
    CompactStr, GroupSym, JobRecord, JobState, JobTimelineEntry, PullOptions, QueueId, SlotKey,
    TagId,
};

impl ShardedMemoryEngine {
    /// Synchronous critical section inside shard lock + processing shard lock (strict lock order!).
    pub(crate) fn try_claim_batch_sync(
        &self,
        queue: &str,
        count: usize,
        opts: &PullOptions,
        required_tags: &[TagId],
        now: i64,
    ) -> (Vec<ClaimedCandidate>, Option<i64>) {
        self.try_claim_batch_with(queue, count, opts, required_tags, now, |sidx, qid, claimed| {
            self.publish_claimed_under_shard_lock(queue, sidx, qid, opts, now, claimed)
        })
    }

    /// Run candidate selection under `shards[sidx].write()` and invoke `publish` BEFORE releasing
    /// the shard write lock (obeying `shards -> processing_shards` lock order).
    pub(crate) fn try_claim_batch_with<R>(
        &self,
        queue: &str,
        count: usize,
        opts: &PullOptions,
        required_tags: &[TagId],
        now: i64,
        publish: impl FnOnce(usize, QueueId, Vec<(JobRecord, Option<GroupSym>)>) -> R,
    ) -> (R, Option<i64>) {
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);

        let resolved_worker_name: Option<CompactStr> = opts
            .worker_name
            .as_deref()
            .map(CompactStr::from_str_slice)
            .or_else(|| {
                opts.owner.as_deref().map(|o| {
                    self.workers
                        .name_for_owner(o)
                        .map(CompactStr::from)
                        .unwrap_or_else(|| CompactStr::from_str_slice(o))
                })
            });

        let mut claimed_records: Vec<(JobRecord, Option<GroupSym>)> = Vec::with_capacity(count);
        let mut expired_records: Vec<JobRecord> = Vec::new();
        let mut next_wake: Option<i64>;
        let out: R;

        {
            let mut shard = self.shards[sidx].write();
            let Some(q) = shard.queues.get_mut(queue) else {
                return (publish(sidx, qid, Vec::new()), None);
            };
            if q.paused {
                return (publish(sidx, qid, Vec::new()), None);
            }
            q.promote_due(now);
            q.expire_rate_limit_if_needed(now);
            next_wake = q.earliest_delayed_at();

            // `minWaiting` entry gate (counts ready non-expired jobs matching `tags`)
            if opts.min_waiting > 0 && q.count_ready_matching(now, required_tags) < opts.min_waiting {
                return (publish(sidx, qid, Vec::new()), next_wake);
            }

            let explicit_affinity_str = opts.group.as_ref().and_then(|g| g.affinity.as_deref());
            let explicit_affinity: Option<GroupSym> = explicit_affinity_str
                .and_then(|a| self.interner.lookup(a).map(GroupSym));
            if explicit_affinity_str.is_some() && explicit_affinity.is_none() {
                return (publish(sidx, qid, Vec::new()), next_wake);
            }
            let explicit_ungrouped = opts
                .group
                .as_ref()
                .is_some_and(|g| g.affinity_ungrouped && g.affinity.is_none());
            let has_group_batch = opts.group.as_ref().and_then(|g| g.batch.as_ref()).is_some();
            let mut batch_affinity: Option<Option<GroupSym>> = if explicit_ungrouped {
                Some(None)
            } else {
                explicit_affinity.map(Some)
            };

            for _ in 0..count {
                if !q.concurrency.can_acquire(now) {
                    if let Some(exp) = q.concurrency.expires_at {
                        next_wake = Some(next_wake.map_or(exp, |e| e.min(exp)));
                    }
                    break;
                }

                // Step A: Serve ready ungrouped ("plain") jobs first unless affinity pins a specific group!
                let allow_ungrouped = !matches!(batch_affinity, Some(Some(_)));
                let mut claimed_slot: Option<(SlotKey, Option<GroupSym>)> = if allow_ungrouped
                    && !q.ready_heap.is_empty()
                {
                    try_claim_ungrouped_slot(q, opts.min_wait_ms, required_tags, now, &mut next_wake, &mut expired_records)
                } else {
                    None
                };

                // Step B: If no ungrouped job claimed, try grouped lanes (unless batch locked to ungrouped!)
                if claimed_slot.is_none() && !matches!(batch_affinity, Some(None)) && !q.groups.is_empty() {
                    claimed_slot = try_claim_grouped_slot(
                        q, opts, required_tags, batch_affinity.flatten(), now, &mut next_wake, &mut expired_records,
                    );
                }

                let Some((slot_key, gsym_opt)) = claimed_slot else {
                    break;
                };

                // Lock batch affinity ONLY when `group.batch` is active (`pullFilter.ts:55-61`)
                if has_group_batch && batch_affinity.is_none() {
                    batch_affinity = Some(gsym_opt);
                }

                let Some(mut rec) = q.slab.remove(slot_key) else {
                    continue;
                };
                q.concurrency.acquire(rec.id.clone(), now);
                if let Some(gsym) = gsym_opt {
                    q.group_limiters.acquire_slot(gsym, rec.id.clone());
                    q.active_group_holders.insert(rec.id.clone(), gsym);
                }
                rec.state = JobState::Active;
                {
                    let ex = rec.extras_mut();
                    ex.started_at = Some(now);
                    ex.last_heartbeat = now;
                    ex.attempts_started = ex.attempts_started.saturating_add(1);
                    if let Some(ref wn) = resolved_worker_name {
                        ex.processed_by = Some(wn.clone());
                    }
                }
                rec.push_timeline(JobTimelineEntry {
                    state: std::borrow::Cow::Borrowed("active"),
                    timestamp: now,
                    attempt: Some(rec.attempts as u32 + 1),
                    worker: resolved_worker_name.clone(),
                    error: None,
                });

                claimed_records.push((rec, gsym_opt));
            }

            q.slab.compact_if_empty();
            out = publish(sidx, qid, claimed_records);
        }

        if !expired_records.is_empty() {
            self.finalize_expired_records(queue, sidx, qid, now, expired_records);
        }
        (out, next_wake)
    }
}

fn try_claim_ungrouped_slot(
    q: &mut QueueData,
    min_wait_ms: i64,
    required_tags: &[TagId],
    now: i64,
    next_wake: &mut Option<i64>,
    expired_records: &mut Vec<JobRecord>,
) -> Option<(SlotKey, Option<GroupSym>)> {
    let mut parked: Vec<SlotKey> = Vec::new();
    let mut claimed = None;

    while let Some(k) = q
        .ready_heap
        .pop(&mut q.slab, HeapSlotField::Primary, cmp_ready_ungrouped)
    {
        let (is_exp, tags_ok, run_at, weight) = match q.slab.get(k) {
            Some(r) => (
                r.is_ttl_expired(now),
                r.matches_tags(required_tags),
                r.run_at,
                r.weight(),
            ),
            None => continue,
        };
        if is_exp {
            dec_slot_tags(q, k);
            q.temporal.remove(k.index, &mut q.slab);
            if let Some(rec) = q.slab.remove(k) {
                expired_records.push(rec);
            }
            continue;
        }
        if !tags_ok {
            parked.push(k);
            continue;
        }
        if min_wait_ms > 0 {
            let mature_at = run_at.saturating_add(min_wait_ms);
            if mature_at > now {
                *next_wake = Some(next_wake.map_or(mature_at, |e| e.min(mature_at)));
                parked.push(k);
                continue;
            }
        }
        // Check queue-level weighted TPM rate limiter
        if let Some(ref mut rl) = q.rate_limiter
            && let Err(retry_at) = rl.try_acquire(weight, now)
        {
            *next_wake = Some(next_wake.map_or(retry_at, |e| e.min(retry_at)));
            parked.push(k);
            break;
        }
        // Claimed ungrouped job!
        dec_slot_tags(q, k);
        q.temporal.remove(k.index, &mut q.slab);
        claimed = Some((k, None));
        break;
    }

    // Restore any skipped candidates
    for pk in parked {
        q.ready_heap
            .push(pk, &mut q.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
    }
    claimed
}

fn dec_slot_tags(q: &mut QueueData, key: SlotKey) {
    if let Some(rec) = q.slab.get(key) {
        let tags: smallvec::SmallVec<[TagId; 4]> = rec.tags_slice().iter().copied().collect();
        for t in tags {
            if let Some(c) = q.tag_ready_counts.get_mut(&t) {
                *c = c.saturating_sub(1);
                if *c == 0 {
                    q.tag_ready_counts.remove(&t);
                }
            }
        }
    }
}

fn try_claim_grouped_slot(
    q: &mut QueueData,
    opts: &PullOptions,
    required_tags: &[TagId],
    aff_sym: Option<GroupSym>,
    now: i64,
    next_wake: &mut Option<i64>,
    expired_records: &mut Vec<JobRecord>,
) -> Option<(SlotKey, Option<GroupSym>)> {
    let mut group_expired = Vec::new();
    let mut claimed = None;

    match q.groups.dequeue_next_with_queue_rate(
        now,
        opts.min_wait_ms,
        required_tags,
        opts.group.as_ref(),
        aff_sym,
        &mut q.group_limiters,
        q.rate_limiter.as_mut(),
        &mut q.slab,
        &mut group_expired,
    ) {
        GroupDequeueOutcome::Claimed(k, gsym) => {
            q.temporal.remove(k.index, &mut q.slab);
            claimed = Some((k, Some(gsym)));
        }
        GroupDequeueOutcome::Empty { next_wake_at } => {
            if let Some(w) = next_wake_at {
                *next_wake = Some(next_wake.map_or(w, |e| e.min(w)));
            }
        }
    }
    for ek in group_expired {
        q.temporal.remove(ek.index, &mut q.slab);
        if let Some(rec) = q.slab.remove(ek) {
            expired_records.push(rec);
        }
    }
    claimed
}
