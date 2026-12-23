//! Dead-Letter Queue (DLQ) inspection, retry, purge, removal, and completed-job retry operations.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::XResult;
use xqueue_core::{
    CompactJobId, DlqEntry, DlqFilter, DlqStats, JobLocation, JobRecord, JobState, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn get_dlq_impl(
        &self,
        queue: &str,
        count: Option<usize>,
        mut filter: Option<DlqFilter>,
    ) -> XResult<Vec<DlqEntry>> {
        xqueue_core::validation::validate_queue_name(queue)?;
        if let Some(c) = count {
            let f = filter.get_or_insert_with(DlqFilter::default);
            if f.limit.is_none() {
                f.limit = Some(c);
            }
        }
        let sidx = self.queue_shard_idx(queue);
        let shard = self.shards[sidx].read();
        Ok(shard
            .queues
            .get(queue)
            .map(|q| q.dlq.list(filter.as_ref(), now_ms()))
            .unwrap_or_default())
    }

    pub(crate) fn get_dlq_stats_impl(&self, queue: &str) -> XResult<DlqStats> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let shard = self.shards[sidx].read();
        Ok(shard
            .queues
            .get(queue)
            .map(|q| q.dlq.stats_for_queue(queue, now_ms()))
            .unwrap_or_else(|| xqueue_core::dlq::empty_dlq_stats(queue)))
    }

    pub(crate) fn retry_dlq_impl(
        &self,
        queue: &str,
        job_id: Option<&CompactJobId>,
        count: Option<usize>,
        filter: Option<DlqFilter>,
    ) -> XResult<usize> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let retried = {
            let mut shard = self.shards[sidx].write();
            let Some(q) = shard.queues.get_mut(queue) else {
                return Ok(0);
            };
            let taken = if let Some(jid) = job_id {
                q.dlq.remove(jid).into_iter().collect::<Vec<_>>()
            } else {
                q.dlq.take_matching(filter.as_ref(), count, now)
            };
            let n = taken.len();
            for entry in taken {
                let mut job = entry.job;
                job.attempts = 0;
                job.started_at = None;
                job.completed_at = None;
                job.run_at = now;
                job.state = Some(JobState::Waiting);
                let id = job.id.clone();
                let _ = self.persistence.delete_dlq_entry(queue, &id);
                let _ = self.persistence.insert_job(&job, true, None);
                let rec = JobRecord::from_job(job, &self.interner);
                let slot = q.slab.insert(rec);
                q.enqueue_slot(slot, now, false, false);
                self.streams.reopen_stream(&id.to_string_owned());
                self.job_index
                    .insert(id, JobLocation::queue(sidx, qid, slot));
            }
            n
        };
        if retried > 0 {
            self.waiters.notify(queue, retried);
        }
        Ok(retried)
    }

    pub(crate) fn purge_dlq_impl(&self, queue: &str) -> XResult<usize> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let cleared = {
            let mut shard = self.shards[sidx].write();
            shard
                .queues
                .get_mut(queue)
                .map(|q| q.dlq.clear())
                .unwrap_or_default()
        };
        let n = cleared.len();
        for e in cleared {
            self.job_index.remove(&e.job.id);
        }
        let _ = self.persistence.clear_dlq(queue);
        Ok(n)
    }

    pub(crate) fn remove_dlq_job_impl(
        &self,
        queue: &str,
        job_id: &CompactJobId,
    ) -> XResult<bool> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let removed = self.shards[sidx]
            .write()
            .queues
            .get_mut(queue)
            .and_then(|q| q.dlq.remove(job_id))
            .is_some();
        if removed {
            self.job_index.remove(job_id);
            let _ = self.persistence.delete_dlq_entry(queue, job_id);
        }
        Ok(removed)
    }

    pub(crate) fn retry_completed_impl(
        &self,
        queue: &str,
        id: Option<&CompactJobId>,
        count: Option<usize>,
        timestamp: Option<i64>,
    ) -> XResult<usize> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let targets: Vec<CompactJobId> = if let Some(jid) = id {
            vec![jid.clone()]
        } else {
            let qid = self.interner.intern_queue(queue);
            let snaps = self.completed_job_snapshots.read();
            let cap = count.unwrap_or(100);
            snaps
                .keys()
                .filter_map(|k| {
                    let rec = snaps.peek(k)?;
                    if rec.queue != qid {
                        return None;
                    }
                    if let Some(ts) = timestamp
                        && rec.completed_at().unwrap_or(rec.created_at) < ts
                    {
                        return None;
                    }
                    Some(k.clone())
                })
                .take(cap)
                .collect()
        };
        let mut retried = 0usize;
        for tid in targets {
            if self
                .move_to_wait_impl(&tid, None, Some(JobState::Completed), None, true, true)
                .is_ok()
            {
                retried += 1;
            }
        }
        Ok(retried)
    }
}
