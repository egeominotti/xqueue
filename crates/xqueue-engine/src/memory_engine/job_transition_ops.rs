//! Delayed-job promotion and `move_to_delayed` / `change_delay` state transitions.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::heap::{HeapSlotField, cmp_delayed, cmp_ready_ungrouped};
use xqueue_core::{
    CompactJobId, EventType, FieldsToUpdate, JobEvent, JobLocation, JobLocationKind, JobRecord,
    JobState, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn promote_impl(&self, id: &CompactJobId) -> XResult<()> {
        let now = now_ms();
        let Some(loc) = self.job_index.get(id).map(|r| *r) else {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        };
        if loc.kind != JobLocationKind::Queue {
            return Err(XQueueError::domain(
                "Job is not delayed",
                Some(ErrorCode::JobNotInState),
            ));
        }
        let sidx = loc.shard_idx as usize;
        let qname = self
            .interner
            .resolve(loc.queue_id.0)
            .ok_or_else(|| XQueueError::not_found("Job not found"))?;
        {
            let mut shard = self.shards[sidx].write();
            let q = shard
                .queues
                .get_mut(&qname)
                .ok_or_else(|| XQueueError::not_found("Job not found"))?;
            let Some(mut rec) = q.remove_slot(loc.slot) else {
                return Err(XQueueError::not_found("Job not found"));
            };
            rec.run_at = now;
            rec.state = if rec.priority > 0.0 && rec.group_sym_opt().is_none() {
                JobState::Prioritized
            } else {
                JobState::Waiting
            };
            let view = rec.to_job_view(&self.interner);
            let st = rec.state;
            let new_slot = q.slab.insert(rec);
            q.enqueue_slot(new_slot, now, false, false);
            self.job_index
                .insert(id.clone(), JobLocation::queue(sidx, loc.queue_id, new_slot));
            let _ = self.persistence.update_job_full(&view, st);
        }
        self.waiters.notify(&qname, 1);
        Ok(())
    }

    pub(crate) fn promote_jobs_impl(&self, queue: &str, count: Option<usize>) -> XResult<usize> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let cap = count.unwrap_or(usize::MAX);
        let promoted = {
            let mut shard = self.shards[sidx].write();
            let Some(q) = shard.queues.get_mut(queue) else {
                return Ok(0);
            };
            let mut n = 0usize;
            while n < cap {
                let Some(key) =
                    q.delayed_heap
                        .pop(&mut q.slab, HeapSlotField::Delayed, cmp_delayed)
                else {
                    break;
                };
                if let Some(rec) = q.slab.get_mut(key) {
                    rec.run_at = now;
                    rec.state = if rec.priority > 0.0 {
                        JobState::Prioritized
                    } else {
                        JobState::Waiting
                    };
                    let view = rec.to_job_view(&self.interner);
                    let _ = self.persistence.update_job_full(&view, rec.state);
                }
                if let Some(rec) = q.slab.get(key) {
                    let tags: smallvec::SmallVec<[xqueue_core::TagId; 4]> =
                        rec.tags_slice().iter().copied().collect();
                    for t in tags {
                        *q.tag_ready_counts.entry(t).or_insert(0) += 1;
                    }
                }
                q.ready_heap
                    .push(key, &mut q.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
                n += 1;
            }
            n
        };
        if promoted > 0 {
            self.waiters.notify(queue, promoted);
        }
        Ok(promoted)
    }

    pub(crate) fn move_to_delayed_impl(
        &self,
        id: &CompactJobId,
        delay_ms: i64,
        token: Option<&str>,
        fields: Option<FieldsToUpdate>,
        skip_attempt: bool,
    ) -> XResult<()> {
        let now = now_ms();
        let new_run_at = now.saturating_add(delay_ms.max(0));
        let Some(loc) = self.job_index.get(id).map(|r| *r) else {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        };
        match loc.kind {
            JobLocationKind::Processing => {
                let pidx = self.proc_shard_idx(id);
                let entry = {
                    let mut pshard = self.processing_shards[pidx].write();
                    let Some(e) = pshard.active.get(id) else {
                        return Err(XQueueError::not_found(format!("Job {id} not found")));
                    };
                    if let Some(ref lock) = e.lock
                        && token != Some(lock.token.as_str())
                    {
                        return Err(XQueueError::lock_mismatch("Invalid lock token"));
                    }
                    pshard.active.remove(id).unwrap()
                };
                let qname = entry.queue_name;
                let sidx = self.queue_shard_idx(&qname);
                let qid = self.interner.intern_queue(&qname);
                let mut rec = entry.record;
                if !skip_attempt {
                    rec.attempts = rec.attempts.saturating_add(1);
                }
                if let Some(f) = fields {
                    apply_fields_to_record(&mut rec, f);
                }
                rec.run_at = new_run_at;
                rec.extras_mut().started_at = None;
                rec.state = JobState::Delayed;
                let view = rec.to_job_view(&self.interner);
                self.persistence.update_job_full(&view, JobState::Delayed)?;
                if let Some(ref cid) = entry.client_id
                    && let Some(set) = self.client_jobs.write().get_mut(cid.as_str())
                {
                    set.remove(id);
                }
                let slot = {
                    let mut shard = self.shards[sidx].write();
                    let q = shard.get_or_create(&qname, qid);
                    q.concurrency.release(id);
                    if let Some(gsym) = entry.group_sym {
                        q.group_limiters.release_slot(gsym, id);
                        q.active_group_holders.remove(id);
                    }
                    let slot = q.slab.insert(rec);
                    q.enqueue_slot(slot, now, false, false);
                    slot
                };
                self.job_index
                    .insert(id.clone(), JobLocation::queue(sidx, qid, slot));
                self.emit_rich_event(JobEvent {
                    event_type: EventType::Delayed.as_str().to_string(),
                    queue: qname.to_string(),
                    job_id: id.to_string_owned(),
                    timestamp: now,
                    group_id: view.group_id,
                    delay: Some(delay_ms.max(0)),
                    ..Default::default()
                });
                self.waiters.notify(&qname, 1);
                Ok(())
            }
            JobLocationKind::Queue => {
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
                let Some(mut rec) = q.remove_slot(loc.slot) else {
                    return Err(XQueueError::not_found("Job not found"));
                };
                if let Some(f) = fields {
                    apply_fields_to_record(&mut rec, f);
                }
                rec.run_at = new_run_at;
                rec.state = JobState::Delayed;
                let view = rec.to_job_view(&self.interner);
                let _ = self.persistence.update_job_full(&view, JobState::Delayed);
                let slot = q.slab.insert(rec);
                q.enqueue_slot(slot, now, false, false);
                self.job_index
                    .insert(id.clone(), JobLocation::queue(sidx, loc.queue_id, slot));
                drop(shard);
                self.emit_rich_event(JobEvent {
                    event_type: EventType::Delayed.as_str().to_string(),
                    queue: qname,
                    job_id: id.to_string_owned(),
                    timestamp: now,
                    group_id: view.group_id,
                    delay: Some(delay_ms.max(0)),
                    ..Default::default()
                });
                Ok(())
            }
            _ => Err(XQueueError::domain(
                "Job cannot be moved to delayed",
                Some(ErrorCode::JobNotInState),
            )),
        }
    }

    pub(crate) fn change_delay_impl(
        &self,
        id: &CompactJobId,
        delay_ms: i64,
        token: Option<&str>,
    ) -> XResult<()> {
        self.move_to_delayed_impl(id, delay_ms, token, None, true)
    }
}

pub(crate) fn apply_fields_to_record(rec: &mut JobRecord, f: FieldsToUpdate) {
    if let Some(d) = f.data_msgpack {
        rec.data_msgpack = d.into();
    }
    if let Some(p) = f.progress {
        rec.progress = p;
    }
    if let Some(pm) = f.progress_message {
        rec.extras_mut().progress_message = pm.map(Into::into);
    }
    if let Some(df) = f.deferred_failure {
        rec.extras_mut().deferred_failure = df.map(Into::into);
    }
    if let Some(pr) = f.priority {
        rec.priority = pr;
    }
    if let Some(ma) = f.max_attempts {
        rec.max_attempts = ma.min(u16::MAX as u32) as u16;
        if ma > u16::MAX as u32 {
            rec.extras_mut().max_attempts_overflow = Some(ma);
        }
    }
    if let Some(b) = f.backoff {
        rec.set_backoff(b);
    }
    if let Some(bc) = f.backoff_config {
        rec.extras_mut().backoff_config = Some(bc);
    }
}
