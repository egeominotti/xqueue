//! Job discard, `WaitJob` terminal awaiting, dependency cleanup, and deduplication key removal.

use crate::memory_engine::ShardedMemoryEngine;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    CompactJobId, EventType, FailureReason, JobLocation, JobLocationKind, JobState,
    MAX_WAIT_JOB_TIMEOUT_MS, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn discard_impl(&self, id: &CompactJobId, token: Option<&str>) -> XResult<()> {
        let now = now_ms();
        let Some(loc) = self.job_index.get(id).map(|r| *r) else {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        };
        let (mut rec, qname, client_id, group_sym) = match loc.kind {
            JobLocationKind::Processing => {
                let pidx = self.proc_shard_idx(id);
                let mut pshard = self.processing_shards[pidx].write();
                let Some(e) = pshard.active.get(id) else {
                    return Err(XQueueError::not_found(format!("Job {id} not found")));
                };
                if let Some(ref lock) = e.lock
                    && token != Some(lock.token.as_str())
                {
                    return Err(XQueueError::lock_mismatch("Invalid lock token"));
                }
                let e = pshard.active.remove(id).unwrap();
                (e.record, e.queue_name.into_string(), e.client_id, e.group_sym)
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
                let rec = shard
                    .queues
                    .get_mut(&qname)
                    .and_then(|q| q.remove_slot(loc.slot))
                    .ok_or_else(|| XQueueError::not_found("Job not found"))?;
                (rec, qname, None, None)
            }
            _ => {
                return Err(XQueueError::domain(
                    "Job cannot be discarded in current state",
                    Some(ErrorCode::JobNotInState),
                ));
            }
        };

        let sidx = self.queue_shard_idx(&qname);
        let qid = self.interner.intern_queue(&qname);
        rec.state = JobState::Failed;
        rec.extras_mut().completed_at = Some(now);
        let mut view = rec.to_job_view(&self.interner);
        view.failed_reason = Some("Discarded".to_string());
        let dlq_entry = xqueue_core::dlq::build_dlq_entry(
            view.clone(),
            FailureReason::ExplicitFail,
            Some("Discarded".to_string()),
            now,
            vec![],
        );
        self.persistence
            .commit_failed_job(id, &qname, Some(&dlq_entry), None)?;
        if let Some(ref cid) = client_id
            && let Some(set) = self.client_jobs.write().get_mut(cid.as_str())
        {
            set.remove(id);
        }
        let evicted_dlq = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(&qname, qid);
            q.concurrency.release(id);
            if let Some(gsym) = group_sym {
                q.group_limiters.release_slot(gsym, id);
                q.active_group_holders.remove(id);
            }
            if let Some(uk) = view.unique_key.as_deref() {
                q.unique_keys.release_if_owner(uk, id);
            }
            q.dlq.push(dlq_entry)
        };
        if let Some(ev_id) = evicted_dlq {
            self.job_index.remove_if_kind(&ev_id, JobLocationKind::Dlq);
            let _ = self.persistence.delete_dlq_entry(&qname, &ev_id);
        }
        self.job_index
            .insert(id.clone(), JobLocation::dlq(sidx, qid));
        self.streams.close_stream(
            &id.to_string_owned(),
            "failed",
            None,
            Some("Discarded".to_string()),
        );
        self.notify_wait_job(id);
        self.emit_event(
            EventType::Failed,
            &qname,
            id,
            None,
            Some("Discarded".to_string()),
            None,
            view.group_id,
        );
        self.waiters.notify(&qname, 1);
        Ok(())
    }

    pub(crate) async fn wait_job_impl(
        &self,
        id: &CompactJobId,
        timeout_ms: u64,
    ) -> XResult<(bool, Option<Box<[u8]>>)> {
        let clamped_ms = timeout_ms.min(MAX_WAIT_JOB_TIMEOUT_MS);
        let now = now_ms();

        // Register notifier BEFORE checking terminal state (zero missed-wakeup race!)
        let notify = Arc::new(Notify::new());
        self.wait_job_notifiers
            .entry(id.clone())
            .or_default()
            .push(Arc::clone(&notify));

        #[allow(clippy::type_complexity)]
        let check_done = || -> Option<XResult<(bool, Option<Box<[u8]>>)>> {
            // Check memory-only removedResults first (for removeOnComplete jobs!)
            if let Some(opt_res) = self.removed_results.lock().get(id, now_ms()) {
                return Some(Ok((true, opt_res)));
            }
            let st = self.get_state_impl(id);
            match st {
                JobState::Completed => {
                    let res = self.get_result_impl(id).ok().flatten();
                    Some(Ok((true, res)))
                }
                JobState::Failed => Some(Ok((false, None))),
                JobState::Unknown => Some(Err(XQueueError::not_found("Job not found"))),
                _ => None,
            }
        };

        if let Some(res) = check_done() {
            self.cleanup_wait_notifier(id, &notify);
            return res;
        }
        if clamped_ms == 0 {
            self.cleanup_wait_notifier(id, &notify);
            return Ok((false, None));
        }

        let _ = tokio::time::timeout(Duration::from_millis(clamped_ms), notify.notified()).await;
        self.cleanup_wait_notifier(id, &notify);
        let _ = now;

        if let Some(opt_res) = self.removed_results.lock().get(id, now_ms()) {
            return Ok((true, opt_res));
        }
        if self.get_state_impl(id) == JobState::Completed {
            return Ok((true, self.get_result_impl(id).ok().flatten()));
        }
        Ok((false, None))
    }

    fn cleanup_wait_notifier(&self, id: &CompactJobId, notify: &Arc<Notify>) {
        if let Some(mut entry) = self.wait_job_notifiers.get_mut(id) {
            entry.retain(|n| !Arc::ptr_eq(n, notify));
        }
        self.wait_job_notifiers.remove_if(id, |_, v| v.is_empty());
    }

    pub(crate) fn remove_child_dependency_impl(&self, id: &CompactJobId) -> XResult<bool> {
        let now = now_ms();
        let Some(job) = self.get_job_impl(id)? else {
            return Ok(false);
        };
        let Some(parent_id) = job.parent_id else {
            return Ok(false);
        };
        let Some(ploc) = self.job_index.get(&parent_id).map(|r| *r) else {
            return Ok(false);
        };
        let Some(pqname) = self.interner.resolve(ploc.queue_id.0) else {
            return Ok(false);
        };
        self.remove_dep_and_maybe_promote(&parent_id, id, ploc.shard_idx as usize, &pqname, now);
        Ok(true)
    }

    pub(crate) fn remove_unprocessed_children_impl(&self, id: &CompactJobId) -> XResult<()> {
        let children = self
            .parent_children_map
            .read()
            .get(id)
            .cloned()
            .unwrap_or_default();
        for (cid, _) in children {
            let st = self.get_state_impl(&cid);
            if matches!(
                st,
                JobState::Waiting
                    | JobState::Prioritized
                    | JobState::Delayed
                    | JobState::WaitingChildren
            ) {
                let _ = self.cancel_impl(&cid);
            }
        }
        Ok(())
    }

    pub(crate) fn remove_deduplication_key_impl(
        &self,
        queue: &str,
        dedup_id: &str,
    ) -> XResult<usize> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let removed = self.shards[sidx]
            .write()
            .queues
            .get_mut(queue)
            .is_some_and(|q| q.unique_keys.release(dedup_id));
        Ok(usize::from(removed))
    }

    pub(crate) fn remove_job_deduplication_key_impl(&self, id: &CompactJobId) -> XResult<bool> {
        let Some(job) = self.get_job_impl(id)? else {
            return Ok(false);
        };
        let Some(uk) = job.unique_key else {
            return Ok(false);
        };
        let sidx = self.queue_shard_idx(&job.queue);
        Ok(self.shards[sidx]
            .write()
            .queues
            .get_mut(&job.queue)
            .is_some_and(|q| q.unique_keys.release_if_owner(&uk, id)))
    }
}
