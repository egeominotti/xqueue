//! Requeue transitions: `move_to_wait` (from active/DLQ/completed/delayed) and `move_to_waiting_children`.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::job_transition_ops::apply_fields_to_record;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    CompactJobId, FieldsToUpdate, JobFlags, JobLocation, JobLocationKind, JobRecord, JobState,
    now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn move_to_wait_impl(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        required_state: Option<JobState>,
        fields: Option<FieldsToUpdate>,
        reset_attempts_made: bool,
        reset_attempts_started: bool,
    ) -> XResult<()> {
        let now = now_ms();
        let Some(loc) = self.job_index.get(id).map(|r| *r) else {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        };
        if let Some(req) = required_state {
            let cur = self.get_state_impl(id);
            if cur != req {
                return Err(XQueueError::domain(
                    format!(
                        "Job {id} is in state '{}' (expected '{}')",
                        cur.as_str(),
                        req.as_str()
                    ),
                    Some(ErrorCode::JobNotInState),
                ));
            }
        }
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
                if reset_attempts_made {
                    rec.attempts = 0;
                }
                if reset_attempts_started {
                    rec.extras_mut().attempts_started = 0;
                }
                if let Some(f) = fields {
                    apply_fields_to_record(&mut rec, f);
                }
                rec.run_at = now;
                rec.extras_mut().started_at = None;
                rec.state = JobState::Waiting;
                let view = rec.to_job_view(&self.interner);
                let _ = self.persistence.mark_released(id);
                let _ = self.persistence.update_job_full(&view, JobState::Waiting);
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
                self.waiters.notify(&qname, 1);
                Ok(())
            }
            JobLocationKind::Dlq => {
                let sidx = loc.shard_idx as usize;
                let qname = self
                    .interner
                    .resolve(loc.queue_id.0)
                    .ok_or_else(|| XQueueError::not_found("Job not found"))?;
                let entry = {
                    let mut shard = self.shards[sidx].write();
                    shard
                        .queues
                        .get_mut(&qname)
                        .and_then(|q| q.dlq.remove(id))
                        .ok_or_else(|| XQueueError::not_found("Job not found in DLQ"))?
                };
                let mut rec = JobRecord::from_job(entry.job, &self.interner);
                if reset_attempts_made {
                    rec.attempts = 0;
                }
                if reset_attempts_started {
                    rec.extras_mut().attempts_started = 0;
                }
                if let Some(f) = fields {
                    apply_fields_to_record(&mut rec, f);
                }
                rec.run_at = now;
                rec.extras_mut().started_at = None;
                rec.extras_mut().completed_at = None;
                rec.state = JobState::Waiting;
                let view = rec.to_job_view(&self.interner);
                let _ = self.persistence.delete_dlq_entry(&qname, id);
                let _ = self.persistence.insert_job(&view, true, None);
                let slot = {
                    let mut shard = self.shards[sidx].write();
                    let q = shard.get_or_create(&qname, loc.queue_id);
                    let slot = q.slab.insert(rec);
                    q.enqueue_slot(slot, now, false, false);
                    slot
                };
                self.streams.reopen_stream(&id.to_string_owned());
                self.job_index
                    .insert(id.clone(), JobLocation::queue(sidx, loc.queue_id, slot));
                self.waiters.notify(&qname, 1);
                Ok(())
            }
            JobLocationKind::Completed => {
                let job = self
                    .get_job_impl(id)?
                    .ok_or_else(|| XQueueError::not_found("Completed job not found"))?;
                let qname = job.queue.clone();
                let sidx = self.queue_shard_idx(&qname);
                let qid = self.interner.intern_queue(&qname);
                self.completed_jobs.write().remove(id);
                self.completed_job_snapshots.write().remove(id);
                self.job_results.write().remove(id);
                let mut rec = JobRecord::from_job(job, &self.interner);
                if reset_attempts_made {
                    rec.attempts = 0;
                }
                if reset_attempts_started {
                    rec.extras_mut().attempts_started = 0;
                }
                if let Some(f) = fields {
                    apply_fields_to_record(&mut rec, f);
                }
                rec.run_at = now;
                rec.extras_mut().started_at = None;
                rec.extras_mut().completed_at = None;
                rec.state = JobState::Waiting;
                let view = rec.to_job_view(&self.interner);
                let _ = self.persistence.insert_job(&view, true, None);
                let slot = {
                    let mut shard = self.shards[sidx].write();
                    let q = shard.get_or_create(&qname, qid);
                    q.completed_count = q.completed_count.saturating_sub(1);
                    let slot = q.slab.insert(rec);
                    q.enqueue_slot(slot, now, false, false);
                    slot
                };
                self.streams.reopen_stream(&id.to_string_owned());
                self.job_index
                    .insert(id.clone(), JobLocation::queue(sidx, qid, slot));
                self.waiters.notify(&qname, 1);
                Ok(())
            }
            JobLocationKind::Queue => {
                // Delayed -> promote; waiting/prioritized -> no-op
                if self.get_state_impl(id) == JobState::Delayed {
                    self.promote_impl(id)
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn move_to_waiting_children_impl(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        child: Option<(CompactJobId, String)>,
    ) -> XResult<bool> {
        let now = now_ms();
        let pidx = self.proc_shard_idx(id);
        let entry = {
            let mut pshard = self.processing_shards[pidx].write();
            let Some(e) = pshard.active.get(id) else {
                return Err(XQueueError::domain(
                    "Job is not active",
                    Some(ErrorCode::JobNotInState),
                ));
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
        rec.extras_mut().started_at = None;
        rec.flags.set(JobFlags::MANUALLY_PARKED, true);
        rec.state = JobState::WaitingChildren;
        if let Some((cid, cqueue)) = child {
            rec.extras_mut().depends_on.push(cid.clone());
            self.parent_children_map
                .write()
                .entry(id.clone())
                .or_default()
                .push((cid.clone(), cqueue));
            if self.shards[sidx]
                .write()
                .reverse_deps
                .entry(cid)
                .or_default()
                .insert((qname.as_str().to_string(), id.clone()))
            {
                self.reverse_dep_edges
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
            }
        }
        let _ = self.persistence.mark_waiting_children(id, true);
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
            q.enqueue_slot(slot, now, false, true);
            slot
        };
        self.job_index
            .insert(id.clone(), JobLocation::waiting_children(sidx, qid, slot));
        self.waiters.notify(&qname, 1);
        Ok(true)
    }
}
