//! Batch ACK (`ACKB`) and cross-shard dependency resolution upon job completion.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    BatchAckOutcome, CompactJobId, JobLocation, JobState, KeepJobsPolicy, MAX_BATCH_COMMAND_ITEMS,
    TransitionOutcome,
};

impl ShardedMemoryEngine {
    pub(crate) fn ack_batch_sync(
        &self,
        ids: Vec<CompactJobId>,
        results: Option<Vec<Option<Box<[u8]>>>>,
        tokens: Option<Vec<Option<String>>>,
        remove_on_completes: Option<Vec<Option<KeepJobsPolicy>>>,
    ) -> XResult<BatchAckOutcome> {
        if ids.len() > MAX_BATCH_COMMAND_ITEMS {
            return Err(XQueueError::validation(format!(
                "ACKB size {} exceeds maximum {MAX_BATCH_COMMAND_ITEMS}",
                ids.len()
            )));
        }
        if let Some(ref r) = results
            && r.len() != ids.len()
        {
            return Err(XQueueError::validation(
                "ACKB results length must match ids length",
            ));
        }
        if let Some(ref t) = tokens
            && t.len() != ids.len()
        {
            return Err(XQueueError::validation(
                "ACKB tokens length must match ids length",
            ));
        }
        if let Some(ref roc) = remove_on_completes
            && roc.len() != ids.len()
        {
            return Err(XQueueError::validation(
                "ACKB removeOnCompletes length must match ids length",
            ));
        }

        if results.is_none() && remove_on_completes.is_none() && !self.persistence.is_persistent() {
            let tok_refs: Option<Vec<Option<&str>>> = tokens
                .as_ref()
                .map(|v| v.iter().map(|o| o.as_deref()).collect());
            return self.ack_batch_fast_memory(ids, tok_refs.as_deref());
        }

        let mut outcome = BatchAckOutcome::default();
        let mut results_iter = results.map(|v| v.into_iter());
        let mut tokens_iter = tokens.map(|v| v.into_iter());
        let mut roc_iter = remove_on_completes.map(|v| v.into_iter());

        for (idx, id) in ids.into_iter().enumerate() {
            let res = results_iter.as_mut().and_then(|it| it.next()).flatten();
            let tok = tokens_iter.as_mut().and_then(|it| it.next()).flatten();
            let roc = roc_iter.as_mut().and_then(|it| it.next()).flatten();
            match self.ack_sync(&id, res, tok.as_deref(), roc)? {
                TransitionOutcome::Applied => {}
                TransitionOutcome::AlreadyFinalized => {
                    outcome.ignored_ids.push(id.to_string_owned());
                    outcome.ignored_indices.push(idx);
                }
            }
        }
        Ok(outcome)
    }

    /// Zero-String-allocation borrowed-token `ACKB` entry point for `FastFrame::PlainAckBatch`.
    pub(crate) fn ack_batch_plain_sync(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Option<&[Option<&str>]>,
    ) -> XResult<BatchAckOutcome> {
        if ids.len() > MAX_BATCH_COMMAND_ITEMS {
            return Err(XQueueError::validation(format!(
                "ACKB size {} exceeds maximum {MAX_BATCH_COMMAND_ITEMS}",
                ids.len()
            )));
        }
        if let Some(ts) = tokens
            && ts.len() != ids.len()
        {
            return Err(XQueueError::validation(
                "ACKB tokens length must match ids length",
            ));
        }
        if !self.persistence.is_persistent() {
            return self.ack_batch_fast_memory(ids, tokens);
        }
        let mut outcome = BatchAckOutcome::default();
        for (idx, id) in ids.into_iter().enumerate() {
            let tok = tokens.and_then(|ts| ts.get(idx).copied().flatten());
            match self.ack_sync(&id, None, tok, None)? {
                TransitionOutcome::Applied => {}
                TransitionOutcome::AlreadyFinalized => {
                    outcome.ignored_ids.push(id.to_string_owned());
                    outcome.ignored_indices.push(idx);
                }
            }
        }
        Ok(outcome)
    }

    /// Resolve all jobs waiting on `completed_id` across shards and promote those whose deps are all satisfied.
    pub(crate) fn resolve_dependents_of(&self, completed_id: &CompactJobId, now: i64) {
        self.resolve_dependents_batch(std::slice::from_ref(completed_id), now);
    }

    /// Batched dependency resolution: visits ONLY shards with `shard_reverse_deps[sidx] > 0`,
    /// acquires `dep_completions -> completed_jobs -> shard` ONCE per active shard, and skips
    /// `to_job_view` materialization when running in non-persistent memory mode.
    pub(crate) fn resolve_dependents_batch(&self, completed_ids: &[CompactJobId], now: i64) {
        use std::sync::atomic::Ordering;
        if completed_ids.is_empty() || self.reverse_dep_edges.load(Ordering::Acquire) == 0 {
            return;
        }
        let is_persistent = self.persistence.is_persistent();
        let mut to_wake: ahash::AHashMap<String, usize> = ahash::AHashMap::new();

        for (sidx, shard_lock) in self.shards.iter().enumerate() {
            if self.shard_reverse_deps[sidx].load(Ordering::Acquire) == 0 {
                continue;
            }
            let dep_c = self.dep_completions.read();
            let comp = self.completed_jobs.read();
            let mut shard = shard_lock.write();
            for completed_id in completed_ids {
                if self.shard_reverse_deps[sidx].load(Ordering::Relaxed) == 0 {
                    break;
                }
                let Some(set) = self.take_reverse_deps_for(&mut shard, sidx, completed_id) else {
                    continue;
                };
                for (qname, waiter_id) in set {
                    let Some(q) = shard.queues.get_mut(&qname) else {
                        continue;
                    };
                    let Some(&slot) = q.waiting_deps.get(&waiter_id) else {
                        continue;
                    };
                    let all_done = q
                        .slab
                        .get(slot)
                        .map(|rec| {
                            rec.extras.as_deref().is_none_or(|ex| {
                                ex.depends_on.iter().all(|d| {
                                    d == completed_id || dep_c.contains(d) || comp.contains(d)
                                })
                            })
                        })
                        .unwrap_or(false);
                    if let Some(rec) = q.slab.get_mut(slot) {
                        rec.extras_mut().children_completed =
                            rec.extras_mut().children_completed.saturating_add(1);
                    }
                    if all_done {
                        q.waiting_deps.remove(&waiter_id);
                        let (run_at, prio, group_opt, tags) = match q.slab.get(slot) {
                            Some(r) => (
                                r.run_at,
                                r.priority,
                                r.group_sym_opt(),
                                r.tags_slice().to_vec(),
                            ),
                            None => continue,
                        };
                        if let Some(gsym) = group_opt {
                            if let Some(r) = q.slab.get_mut(slot) {
                                r.state = if run_at > now {
                                    JobState::Delayed
                                } else {
                                    JobState::Waiting
                                };
                            }
                            q.groups.push(slot, gsym, now, &mut q.slab);
                        } else if run_at > now {
                            if let Some(r) = q.slab.get_mut(slot) {
                                r.state = JobState::Delayed;
                            }
                            q.delayed_heap.push(
                                slot,
                                &mut q.slab,
                                xqueue_core::heap::HeapSlotField::Delayed,
                                xqueue_core::heap::cmp_delayed,
                            );
                        } else {
                            if let Some(r) = q.slab.get_mut(slot) {
                                r.state = if prio > 0.0 {
                                    JobState::Prioritized
                                } else {
                                    JobState::Waiting
                                };
                            }
                            for t in tags {
                                *q.tag_ready_counts.entry(t).or_insert(0) += 1;
                            }
                            q.ready_heap.push(
                                slot,
                                &mut q.slab,
                                xqueue_core::heap::HeapSlotField::Primary,
                                xqueue_core::heap::cmp_ready_ungrouped,
                            );
                        }
                        if is_persistent && let Some(r) = q.slab.get(slot) {
                            let view = r.to_job_view(&self.interner);
                            let _ = self.persistence.update_job_full(&view, r.state);
                        }
                        self.job_index
                            .insert(waiter_id, JobLocation::queue(sidx, q.id, slot));
                        *to_wake.entry(qname).or_insert(0) += 1;
                    }
                }
            }
        }
        {
            let mut dc = self.dep_completions.write();
            for id in completed_ids {
                dc.unpin(id);
            }
        }
        for (qname, n) in to_wake {
            self.waiters.notify(&qname, n);
        }
    }
}
