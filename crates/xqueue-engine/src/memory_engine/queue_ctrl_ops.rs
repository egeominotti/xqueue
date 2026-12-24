//! Queue control operations: pause, resume, is_paused, drain, obliterate, list_queues,
//! and persisted queue state snapshotting.

use crate::memory_engine::ShardedMemoryEngine;
use crate::persistence::PersistedQueueState;
use crate::shard::QueueData;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{CompactJobId, EventType};

impl ShardedMemoryEngine {
    pub(crate) fn pause_impl(&self, queue: &str) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let ps = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.paused = true;
            snapshot_queue_state(q)
        };
        self.persistence.save_queue_state(&ps)?;
        self.emit_event(
            EventType::Paused,
            queue,
            &CompactJobId::from_str_smart(""),
            None,
            None,
            None,
            None,
        );
        Ok(())
    }

    pub(crate) fn resume_impl(&self, queue: &str) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let (ps, ready_cnt) = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.paused = false;
            (
                snapshot_queue_state(q),
                q.ready_heap.len() + q.groups.ready_count(),
            )
        };
        self.persistence.save_queue_state(&ps)?;
        self.emit_event(
            EventType::Resumed,
            queue,
            &CompactJobId::from_str_smart(""),
            None,
            None,
            None,
            None,
        );
        if ready_cnt > 0 {
            self.waiters.notify(queue, ready_cnt);
        }
        Ok(())
    }

    pub(crate) fn is_paused_impl(&self, queue: &str) -> XResult<bool> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .map(|q| q.paused)
            .unwrap_or(false))
    }

    pub(crate) fn drain_impl(&self, queue: &str) -> XResult<usize> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let drained_ids: Vec<CompactJobId> = {
            let mut shard = self.shards[sidx].write();
            let Some(q) = shard.queues.get_mut(queue) else {
                return Ok(0);
            };
            let slots: Vec<xqueue_core::SlotKey> = q.slab.iter().map(|(k, _)| k).collect();
            let mut ids = Vec::with_capacity(slots.len());
            for k in slots {
                if let Some(rec) = q.remove_slot(k) {
                    if let Some(uk) = rec.extras.as_deref().and_then(|e| e.unique_key.as_deref()) {
                        q.unique_keys.release_if_owner(uk, &rec.id);
                    }
                    ids.push(rec.id);
                }
            }
            q.slab.compact_if_empty();
            ids
        };
        let count = drained_ids.len();
        for id in &drained_ids {
            self.job_index.remove(id);
            let _ = self.persistence.delete_job(id, None);
        }
        self.emit_event(
            EventType::Drained,
            queue,
            &CompactJobId::from_str_smart(""),
            Some(serde_json::json!({ "count": count })),
            None,
            None,
            None,
        );
        Ok(count)
    }

    pub(crate) fn obliterate_impl(
        &self,
        queue: &str,
        force: bool,
        _count: Option<usize>,
    ) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        // Reject when active jobs exist unless `force: true`
        let mut active_ids = Vec::new();
        for proc_lock in &self.processing_shards {
            let pshard = proc_lock.read();
            for (id, e) in &pshard.active {
                if e.queue_name == queue {
                    active_ids.push(id.clone());
                }
            }
        }
        if !active_ids.is_empty() && !force {
            return Err(XQueueError::domain(
                format!("Cannot obliterate queue '{queue}' with active jobs"),
                Some(ErrorCode::JobNotInState),
            ));
        }
        for id in active_ids {
            let pidx = self.proc_shard_idx(&id);
            self.processing_shards[pidx].write().active.remove(&id);
            self.job_index.remove(&id);
        }

        let sidx = self.queue_shard_idx(queue);
        let removed_ids: Vec<CompactJobId> = {
            let mut shard = self.shards[sidx].write();
            if let Some(mut q) = shard.queues.remove(queue) {
                let mut ids: Vec<CompactJobId> =
                    q.slab.iter().map(|(_, r)| r.id.clone()).collect();
                for e in q.dlq.clear() {
                    ids.push(e.job.id);
                }
                ids
            } else {
                Vec::new()
            }
        };
        for id in removed_ids {
            self.job_index.remove(&id);
            self.removed_results.lock().remove(&id);
        }
        // Clear completed snapshots belonging to this queue (strict lock order: completed_jobs -> completed_job_snapshots -> job_results)
        {
            let qid = self.interner.intern_queue(queue);
            let mut comp = self.completed_jobs.write();
            let mut snaps = self.completed_job_snapshots.write();
            let comp_ids: Vec<CompactJobId> = snaps
                .keys()
                .filter(|id| snaps.peek(id).is_some_and(|r| r.queue == qid))
                .cloned()
                .collect();
            let mut res = self.job_results.write();
            for id in comp_ids {
                snaps.remove(&id);
                comp.remove(&id);
                res.remove(&id);
                self.job_index.remove(&id);
            }
        }
        self.events.clear_queue(queue);
        let _ = self.persistence.delete_jobs_by_queue(queue);
        let _ = self.persistence.clear_dlq(queue);
        let _ = self.persistence.delete_queue_state(queue);
        Ok(())
    }

    pub(crate) fn list_queues_impl(&self) -> Vec<String> {
        let mut names = Vec::new();
        for shard_lock in &self.shards {
            let shard = shard_lock.read();
            for name in shard.queues.keys() {
                names.push(name.clone());
            }
        }
        names.sort();
        names
    }
}

pub(crate) fn snapshot_queue_state(q: &QueueData) -> PersistedQueueState {
    PersistedQueueState {
        name: q.name.clone(),
        paused: q.paused,
        rate_limit: q.rate_limiter.as_ref().map(|r| r.limit),
        rate_limit_duration: q.rate_limiter.as_ref().map(|r| r.duration_ms),
        rate_limit_expires_at: q.rate_limiter.as_ref().and_then(|r| r.expires_at),
        concurrency_limit: q.concurrency.limit,
        concurrency_expires_at: q.concurrency.expires_at,
        stall_config: Some(q.stall_config.clone()),
        dlq_config: Some(q.dlq.config.clone()),
    }
}
