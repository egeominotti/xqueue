//! Iterative 4-mode `FlowFailure` propagation (`fail > continue > ignore > remove`)
//! and dependency pruning with parent promotion, active-parent handling, and persistence.

use crate::memory_engine::ShardedMemoryEngine;
use std::collections::VecDeque;
use xqueue_core::{
    CompactJobId, EventType, FailureReason, FlowFailureMode, FlowFailureRecord, JobEvent,
    JobLocation, JobLocationKind, JobState,
};

impl ShardedMemoryEngine {
    /// Iterative 4-mode flow child-failure propagation (`fail > continue > ignore > remove`).
    /// Releases shard locks between parent levels to strictly preserve lock ordering & avoid deadlocks!
    pub(crate) fn apply_flow_failure_sync(&self, initial: FlowFailureRecord, now: i64) {
        let mut worklist = VecDeque::new();
        let mut visited = ahash::AHashSet::new();
        worklist.push_back(initial);

        while let Some(ff) = worklist.pop_front() {
            if !visited.insert((ff.parent_id.clone(), ff.child_id.clone())) {
                continue;
            }
            let Some(loc) = self.job_index.get(&ff.parent_id).map(|r| *r) else {
                let _ = self
                    .persistence
                    .delete_flow_failure(&ff.parent_id, &ff.child_id);
                continue;
            };
            let sidx = loc.shard_idx as usize;
            let Some(qname) = self.interner.resolve(loc.queue_id.0) else {
                continue;
            };
            let key_label = format!("{}:{}", ff.child_queue, ff.child_id);

            match ff.mode {
                FlowFailureMode::Fail => {
                    if let Some(next_ff) = self.fail_parent_from_child(&ff, loc, sidx, &qname, now)
                    {
                        worklist.push_back(next_ff);
                    }
                }
                FlowFailureMode::Continue => {
                    self.failed_children_values
                        .write()
                        .entry(ff.parent_id.clone())
                        .or_default()
                        .insert(key_label, ff.error.clone());
                    self.continue_parent_on_child_failure(&ff, loc, sidx, &qname, now);
                }
                FlowFailureMode::Ignore => {
                    self.ignored_children_failures
                        .write()
                        .entry(ff.parent_id.clone())
                        .or_default()
                        .insert(key_label, ff.error.clone());
                    self.remove_dep_and_maybe_promote(&ff.parent_id, &ff.child_id, sidx, &qname, now);
                }
                FlowFailureMode::Remove => {
                    self.remove_dep_and_maybe_promote(&ff.parent_id, &ff.child_id, sidx, &qname, now);
                    let _ = self
                        .persistence
                        .delete_flow_failure(&ff.parent_id, &ff.child_id);
                }
            }
        }
    }

    fn fail_parent_from_child(
        &self,
        ff: &FlowFailureRecord,
        loc: JobLocation,
        sidx: usize,
        qname: &str,
        now: i64,
    ) -> Option<FlowFailureRecord> {
        let removed_parent = if loc.kind == JobLocationKind::Processing {
            let pidx = self.proc_shard_idx(&ff.parent_id);
            let entry = self.processing_shards[pidx].write().active.remove(&ff.parent_id)?;
            if let Some(ref cid) = entry.client_id
                && let Some(set) = self.client_jobs.write().get_mut(cid.as_str())
            {
                set.remove(&ff.parent_id);
            }
            let mut shard = self.shards[sidx].write();
            if let Some(q) = shard.queues.get_mut(qname) {
                q.concurrency.release(&ff.parent_id);
                if let Some(gsym) = entry.group_sym {
                    q.group_limiters.release_slot(gsym, &ff.parent_id);
                    q.active_group_holders.remove(&ff.parent_id);
                }
            }
            entry.record
        } else if matches!(
            loc.kind,
            JobLocationKind::Queue
                | JobLocationKind::WaitingDeps
                | JobLocationKind::WaitingChildren
        ) {
            let mut shard = self.shards[sidx].write();
            shard.queues.get_mut(qname).and_then(|q| q.remove_slot(loc.slot))?
        } else {
            let _ = self
                .persistence
                .delete_flow_failure(&ff.parent_id, &ff.child_id);
            return None;
        };

        let mut parent_rec = removed_parent;
        let msg = format!("Child job {} failed: {}", ff.child_id, ff.error);
        parent_rec.state = JobState::Failed;
        parent_rec.extras_mut().completed_at = Some(now);
        let mut pview = parent_rec.to_job_view(&self.interner);
        pview.failed_reason = Some(msg.clone());
        let dlq_entry = xqueue_core::dlq::build_dlq_entry(
            pview.clone(),
            FailureReason::Unknown,
            Some(msg.clone()),
            now,
            vec![],
        );
        let next_ff = pview.parent_id.as_ref().and_then(|grandparent| {
            FlowFailureMode::from_flags(
                pview.fail_parent_on_failure,
                pview.continue_parent_on_failure,
                pview.ignore_dependency_on_failure,
                pview.remove_dependency_on_failure,
            )
            .map(|mode| FlowFailureRecord {
                parent_id: grandparent.clone(),
                child_id: pview.id.clone(),
                child_queue: qname.to_string(),
                mode,
                error: msg.clone(),
                created_at: now,
            })
        });
        let _ = self.persistence.commit_failed_job(
            &ff.parent_id,
            qname,
            Some(&dlq_entry),
            next_ff.as_ref(),
        );
        let _ = self
            .persistence
            .delete_flow_failure(&ff.parent_id, &ff.child_id);
        let evicted_dlq = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(qname, loc.queue_id);
            if let Some(ref uk) = pview.unique_key { q.unique_keys.release_if_owner(uk, &ff.parent_id); }
            q.dlq.push(dlq_entry)
        };
        if let Some(ev_id) = evicted_dlq {
            self.job_index.remove_if_kind(&ev_id, JobLocationKind::Dlq);
            let _ = self.persistence.delete_dlq_entry(qname, &ev_id);
        }
        self.job_index
            .insert(ff.parent_id.clone(), JobLocation::dlq(sidx, loc.queue_id));
        self.streams
            .close_stream(&ff.parent_id.to_string_owned(), "failed", None, Some(msg.clone()));
        self.notify_wait_job(&ff.parent_id);
        self.emit_rich_event(JobEvent {
            event_type: EventType::Failed.as_str().to_string(),
            queue: qname.to_string(),
            job_id: ff.parent_id.to_string_owned(),
            timestamp: now,
            error: Some(msg),
            group_id: pview.group_id,
            terminal: Some(true),
            attempts_made: Some(pview.attempts),
            ..Default::default()
        });
        next_ff
    }

    fn continue_parent_on_child_failure(
        &self,
        ff: &FlowFailureRecord,
        loc: JobLocation,
        sidx: usize,
        qname: &str,
        now: i64,
    ) {
        if loc.kind == JobLocationKind::Processing {
            let pidx = self.proc_shard_idx(&ff.parent_id);
            let view_opt = {
                let mut pshard = self.processing_shards[pidx].write();
                pshard.active.get_mut(&ff.parent_id).map(|e| {
                    e.record.extras_mut().depends_on.clear();
                    e.record.to_job_view(&self.interner)
                })
            };
            if let Some(view) = view_opt {
                let _ = self.persistence.update_job_full(&view, JobState::Active);
            }
            return;
        }
        let persisted: Option<(xqueue_core::Job, JobState)> = {
            let mut shard = self.shards[sidx].write();
            if let Some(q) = shard.queues.get_mut(qname)
                && let Some(slot) = q.waiting_deps.remove(&ff.parent_id)
            {
                if let Some(rec) = q.slab.get_mut(slot) {
                    rec.extras_mut().depends_on.clear();
                }
                q.enqueue_slot(slot, now, false, false);
                self.job_index
                    .insert(ff.parent_id.clone(), JobLocation::queue(sidx, q.id, slot));
                q.slab
                    .get(slot)
                    .map(|r| (r.to_job_view(&self.interner), r.state))
            } else {
                None
            }
        };
        if let Some((view, st)) = persisted {
            let _ = self.persistence.update_job_full(&view, st);
            self.waiters.notify(qname, 1);
        }
    }

    pub(crate) fn remove_dep_and_maybe_promote(
        &self,
        parent_id: &CompactJobId,
        child_id: &CompactJobId,
        sidx: usize,
        qname: &str,
        now: i64,
    ) {
        // Handle active (`Processing`) parent: prune child from depends_on & persist!
        if self
            .job_index
            .get(parent_id)
            .is_some_and(|loc| loc.kind == JobLocationKind::Processing)
        {
            let pidx = self.proc_shard_idx(parent_id);
            let view_opt = {
                let mut pshard = self.processing_shards[pidx].write();
                pshard.active.get_mut(parent_id).map(|e| {
                    e.record.extras_mut().depends_on.retain(|d| d != child_id);
                    e.record.to_job_view(&self.interner)
                })
            };
            if let Some(view) = view_opt {
                let _ = self.persistence.update_job_full(&view, JobState::Active);
            }
            return;
        }

        let (promoted, persisted): (bool, Option<(xqueue_core::Job, JobState)>) = {
            let dep_c = self.dep_completions.read();
            let comp = self.completed_jobs.read();
            let mut shard = self.shards[sidx].write();
            if let Some(set) = shard.reverse_deps.get_mut(child_id)
                && set.remove(&(qname.to_string(), parent_id.clone()))
            {
                self.reverse_dep_edges
                    .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            }
            if let Some(q) = shard.queues.get_mut(qname)
                && let Some(&slot) = q.waiting_deps.get(parent_id)
            {
                if let Some(rec) = q.slab.get_mut(slot) {
                    rec.extras_mut().depends_on.retain(|d| d != child_id);
                }
                let all_done = q
                    .slab
                    .get(slot)
                    .map(|r| {
                        r.extras.as_deref().is_none_or(|e| {
                            e.depends_on
                                .iter()
                                .all(|d| dep_c.contains(d) || comp.contains(d))
                        })
                    })
                    .unwrap_or(false);
                if all_done {
                    q.waiting_deps.remove(parent_id);
                    q.enqueue_slot(slot, now, false, false);
                    self.job_index
                        .insert(parent_id.clone(), JobLocation::queue(sidx, q.id, slot));
                }
                let snap = q
                    .slab
                    .get(slot)
                    .map(|r| (r.to_job_view(&self.interner), r.state));
                (all_done, snap)
            } else {
                (false, None)
            }
        };
        if let Some((view, st)) = persisted {
            let _ = self.persistence.update_job_full(&view, st);
        }
        if promoted {
            self.waiters.notify(qname, 1);
        }
    }
}
