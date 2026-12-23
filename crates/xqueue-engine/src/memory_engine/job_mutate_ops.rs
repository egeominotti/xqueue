//! In-place job mutation operations: cancel, progress, checkpoint result, data, parent, and priority.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::heap::{HeapSlotField, cmp_ready_ungrouped};
use xqueue_core::{CompactJobId, EventType, JobFlags, JobLocationKind, JobState};

impl ShardedMemoryEngine {
    /// Exact `Cancel` contract (Protocol §6.4):
    /// Removes pending (`waiting`/`prioritized`/`delayed`/`waiting-children`) or `completed` jobs
    /// (retaining payload-free completion proof). Refuses `active`/`failed` with
    /// `"Job cannot be cancelled: not in queue (current state: <state>)"`.
    pub(crate) fn cancel_impl(&self, id: &CompactJobId) -> XResult<()> {
        let Some(loc) = self.job_index.get(id).map(|r| *r) else {
            return Err(XQueueError::not_found(
                "Job not found or cannot be cancelled",
            ));
        };
        match loc.kind {
            JobLocationKind::Processing => Err(XQueueError::domain(
                "Job cannot be cancelled: not in queue (current state: active)",
                Some(ErrorCode::JobNotInState),
            )),
            JobLocationKind::Dlq => Err(XQueueError::domain(
                "Job cannot be cancelled: not in queue (current state: failed)",
                Some(ErrorCode::JobNotInState),
            )),
            JobLocationKind::Completed => {
                let qname = self.interner.resolve(loc.queue_id.0).unwrap_or_default();
                self.job_index.remove(id);
                self.completed_jobs.write().remove(id);
                self.completed_job_snapshots.write().remove(id);
                self.job_results.write().remove(id);
                self.removed_results.lock().remove(id);
                // Keep payload-free dependency completion proof
                self.dep_completions.write().mark_completed(id.clone(), false);
                let sidx = loc.shard_idx as usize;
                if let Some(q) = self.shards[sidx].write().queues.get_mut(&qname) {
                    q.completed_count = q.completed_count.saturating_sub(1);
                }
                let _ = self.persistence.delete_job(id, Some(&qname));
                self.emit_event(EventType::Removed, &qname, id, None, None, None, None);
                Ok(())
            }
            JobLocationKind::Queue
            | JobLocationKind::WaitingDeps
            | JobLocationKind::WaitingChildren => {
                let sidx = loc.shard_idx as usize;
                let Some(qname) = self.interner.resolve(loc.queue_id.0) else {
                    return Err(XQueueError::not_found(
                        "Job not found or cannot be cancelled",
                    ));
                };
                let removed = {
                    let mut shard = self.shards[sidx].write();
                    let Some(q) = shard.queues.get_mut(&qname) else {
                        return Err(XQueueError::not_found(
                            "Job not found or cannot be cancelled",
                        ));
                    };
                    let rec = q.remove_slot(loc.slot);
                    if let Some(ref r) = rec
                        && let Some(uk) = r.extras.as_deref().and_then(|e| e.unique_key.as_deref())
                    {
                        q.unique_keys.release_if_owner(uk, id);
                    }
                    rec
                };
                if removed.is_none() {
                    return Err(XQueueError::not_found(
                        "Job not found or cannot be cancelled",
                    ));
                }
                self.job_index.remove(id);
                let _ = self.persistence.delete_job(id, None);
                self.streams.close_stream(
                    &id.to_string_owned(),
                    "removed",
                    None,
                    Some("Cancelled".to_string()),
                );
                self.notify_wait_job(id);
                self.emit_event(EventType::Removed, &qname, id, None, None, None, None);
                Ok(())
            }
        }
    }

    pub(crate) fn update_progress_impl(
        &self,
        id: &CompactJobId,
        progress: u8,
        message: Option<String>,
    ) -> XResult<()> {
        let pidx = self.proc_shard_idx(id);
        let qname = {
            let mut pshard = self.processing_shards[pidx].write();
            let Some(entry) = pshard.active.get_mut(id) else {
                return Err(XQueueError::domain(
                    format!("Job {id} is not active"),
                    Some(ErrorCode::JobNotInState),
                ));
            };
            entry.record.progress = progress;
            entry.record.extras_mut().progress_message = message.clone().map(Into::into);
            entry.queue_name.clone()
        };
        self.emit_event(
            EventType::Progress,
            &qname,
            id,
            message.map(|m| serde_json::json!({ "message": m })),
            None,
            Some(progress),
            None,
        );
        Ok(())
    }

    pub(crate) fn update_result_impl(
        &self,
        id: &CompactJobId,
        result_msgpack: Box<[u8]>,
        token: Option<&str>,
    ) -> XResult<bool> {
        let pidx = self.proc_shard_idx(id);
        let applied = {
            let mut pshard = self.processing_shards[pidx].write();
            let Some(entry) = pshard.active.get_mut(id) else {
                return Ok(false);
            };
            if let Some(ref lock) = entry.lock
                && !token.is_some_and(|t| lock.token.eq_str(t))
            {
                return Err(XQueueError::lock_mismatch("Invalid lock token"));
            }
            entry.record.extras_mut().checkpoint_result_msgpack = Some(result_msgpack.clone());
            true
        };
        if applied {
            let _ = self
                .persistence
                .update_job_checkpoint(id, Some(&result_msgpack));
        }
        Ok(applied)
    }

    pub(crate) fn update_job_data_impl(
        &self,
        id: &CompactJobId,
        data_msgpack: Box<[u8]>,
    ) -> XResult<()> {
        let Some(loc) = self.job_index.get(id).map(|r| *r) else {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        };
        match loc.kind {
            JobLocationKind::Processing => {
                let pidx = self.proc_shard_idx(id);
                let mut pshard = self.processing_shards[pidx].write();
                let entry = pshard
                    .active
                    .get_mut(id)
                    .ok_or_else(|| XQueueError::not_found(format!("Job {id} not found")))?;
                entry.record.data_msgpack = data_msgpack.into();
                let view = entry.record.to_job_view(&self.interner);
                let _ = self.persistence.update_job_full(&view, JobState::Active);
                Ok(())
            }
            JobLocationKind::Queue
            | JobLocationKind::WaitingDeps
            | JobLocationKind::WaitingChildren => {
                let sidx = loc.shard_idx as usize;
                let qname = self
                    .interner
                    .resolve(loc.queue_id.0)
                    .ok_or_else(|| XQueueError::not_found("Job not found"))?;
                let mut shard = self.shards[sidx].write();
                let q = shard
                    .queues
                    .get_mut(&qname)
                    .ok_or_else(|| XQueueError::not_found("Job not found"))?;
                let rec = q
                    .slab
                    .get_mut(loc.slot)
                    .ok_or_else(|| XQueueError::not_found("Job not found"))?;
                rec.data_msgpack = data_msgpack.into();
                let view = rec.to_job_view(&self.interner);
                let st = rec.state;
                let _ = self.persistence.update_job_full(&view, st);
                Ok(())
            }
            _ => Err(XQueueError::domain(
                "Cannot update data of terminal job",
                Some(ErrorCode::JobNotInState),
            )),
        }
    }

    pub(crate) fn update_parent_impl(
        &self,
        child_id: &CompactJobId,
        parent_id: &CompactJobId,
    ) -> XResult<()> {
        let Some(loc) = self.job_index.get(child_id).map(|r| *r) else {
            return Err(XQueueError::not_found(format!(
                "Child job {child_id} not found"
            )));
        };
        let qname = self.interner.resolve(loc.queue_id.0).unwrap_or_default();
        match loc.kind {
            JobLocationKind::Queue
            | JobLocationKind::WaitingDeps
            | JobLocationKind::WaitingChildren => {
                let sidx = loc.shard_idx as usize;
                let mut shard = self.shards[sidx].write();
                if let Some(q) = shard.queues.get_mut(&qname)
                    && let Some(rec) = q.slab.get_mut(loc.slot)
                {
                    rec.extras_mut().parent_id = Some(parent_id.clone());
                    let view = rec.to_job_view(&self.interner);
                    let _ = self.persistence.update_job_full(&view, rec.state);
                }
            }
            JobLocationKind::Processing => {
                let pidx = self.proc_shard_idx(child_id);
                if let Some(e) = self.processing_shards[pidx]
                    .write()
                    .active
                    .get_mut(child_id)
                {
                    e.record.extras_mut().parent_id = Some(parent_id.clone());
                }
            }
            _ => {}
        }
        self.parent_children_map
            .write()
            .entry(parent_id.clone())
            .or_default()
            .push((child_id.clone(), qname));
        Ok(())
    }

    pub(crate) fn change_priority_impl(
        &self,
        id: &CompactJobId,
        priority: f64,
        lifo: Option<bool>,
    ) -> XResult<()> {
        if !priority.is_finite() {
            return Err(XQueueError::validation("priority must be finite"));
        }
        let Some(loc) = self.job_index.get(id).map(|r| *r) else {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        };
        if loc.kind != JobLocationKind::Queue {
            return Err(XQueueError::domain(
                "Can only change priority of queued jobs",
                Some(ErrorCode::JobNotInState),
            ));
        }
        let sidx = loc.shard_idx as usize;
        let qname = self
            .interner
            .resolve(loc.queue_id.0)
            .ok_or_else(|| XQueueError::not_found("Job not found"))?;
        let mut shard = self.shards[sidx].write();
        let q = shard
            .queues
            .get_mut(&qname)
            .ok_or_else(|| XQueueError::not_found("Job not found"))?;
        let rec = q
            .slab
            .get_mut(loc.slot)
            .ok_or_else(|| XQueueError::not_found("Job not found"))?;
        let is_grouped = rec.group_sym_opt().is_some();
        rec.priority = priority;
        if let Some(l) = lifo
            && !is_grouped
        {
            rec.flags.set(JobFlags::LIFO, l);
        }
        if rec.state != JobState::Delayed && !is_grouped {
            rec.state = if priority > 0.0 {
                JobState::Prioritized
            } else {
                JobState::Waiting
            };
            q.ready_heap
                .fix_key(loc.slot, &mut q.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
        }
        if let Some(r) = q.slab.get(loc.slot) {
            let view = r.to_job_view(&self.interner);
            let _ = self.persistence.update_job_full(&view, r.state);
        }
        Ok(())
    }
}
