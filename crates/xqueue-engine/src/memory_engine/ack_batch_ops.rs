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

        if results.is_none()
            && remove_on_completes.is_none()
            && !self.persistence.is_persistent()
            && self.reverse_dep_edges.load(std::sync::atomic::Ordering::Acquire) == 0
        {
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
        if !self.persistence.is_persistent()
            && self.reverse_dep_edges.load(std::sync::atomic::Ordering::Acquire) == 0
        {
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
        let mut to_wake: Vec<(String, usize)> = Vec::new();
        for (sidx, shard_lock) in self.shards.iter().enumerate() {
            let waiting_list: Vec<(String, CompactJobId)> = {
                let mut shard = shard_lock.write();
                match shard.reverse_deps.remove(completed_id) {
                    Some(set) => {
                        self.reverse_dep_edges
                            .fetch_sub(set.len(), std::sync::atomic::Ordering::AcqRel);
                        set.into_iter().collect()
                    }
                    None => continue,
                }
            };
            let mut promoted_in_shard: Vec<(String, CompactJobId)> = Vec::new();
            {
                let dep_c = self.dep_completions.read();
                let comp = self.completed_jobs.read();
                let mut shard = shard_lock.write();
                for (qname, waiter_id) in waiting_list {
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
                        if let Some(r) = q.slab.get(slot) {
                            let view = r.to_job_view(&self.interner);
                            let _ = self.persistence.update_job_full(&view, r.state);
                        }
                        self.job_index
                            .insert(waiter_id.clone(), JobLocation::queue(sidx, q.id, slot));
                        promoted_in_shard.push((qname, waiter_id));
                    }
                }
            }
            for (qname, _) in promoted_in_shard {
                to_wake.push((qname, 1));
            }
        }
        // Unpin completion proof now that no waiting_deps reference it
        self.dep_completions.write().unpin(completed_id);
        for (qname, n) in to_wake {
            self.waiters.notify(&qname, n);
        }
    }
}
