//! Queue rate limit, concurrency limit, stall config, and DLQ config management.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::queue_ctrl_ops::snapshot_queue_state;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::limiter::QueueRateLimiter;
use xqueue_core::{DlqConfig, StallConfig, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn set_rate_limit_impl(
        &self,
        queue: &str,
        limit: u64,
        duration_ms: Option<i64>,
        ttl_ms: Option<i64>,
    ) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        if limit == 0 {
            return Err(XQueueError::validation("Rate limit must be > 0"));
        }
        let now = now_ms();
        let dur = duration_ms.filter(|&d| d > 0).unwrap_or(1_000);
        let ttl = ttl_ms.filter(|&t| t > 0);
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let ps = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.rate_limiter = Some(QueueRateLimiter::new(limit, dur, ttl, now));
            snapshot_queue_state(q)
        };
        self.persistence.save_queue_state(&ps)?;
        Ok(())
    }

    pub(crate) fn clear_rate_limit_impl(&self, queue: &str) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let ps = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.rate_limiter = None;
            snapshot_queue_state(q)
        };
        self.persistence.save_queue_state(&ps)?;
        self.waiters.notify(queue, 1);
        Ok(())
    }

    pub(crate) fn set_concurrency_impl(
        &self,
        queue: &str,
        limit: usize,
        ttl_seconds: Option<f64>,
    ) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        if limit == 0 {
            return Err(XQueueError::validation("Concurrency limit must be > 0"));
        }
        let now = now_ms();
        // Seed holder set with already-active jobs in this queue!
        let mut active_ids = Vec::new();
        for proc_lock in &self.processing_shards {
            let pshard = proc_lock.read();
            for (id, e) in &pshard.active {
                if e.queue_name == queue {
                    active_ids.push(id.clone());
                }
            }
        }
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let ps = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.concurrency.set_limit(limit, ttl_seconds, active_ids, now);
            snapshot_queue_state(q)
        };
        self.persistence.save_queue_state(&ps)?;
        Ok(())
    }

    pub(crate) fn clear_concurrency_impl(&self, queue: &str) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let ps = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.concurrency.clear_limit();
            snapshot_queue_state(q)
        };
        self.persistence.save_queue_state(&ps)?;
        self.waiters.notify(queue, 1);
        Ok(())
    }

    pub(crate) fn set_stall_config_impl(&self, queue: &str, config: StallConfig) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let ps = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.stall_config = config;
            snapshot_queue_state(q)
        };
        self.persistence.save_queue_state(&ps)?;
        Ok(())
    }

    pub(crate) fn get_stall_config_impl(&self, queue: &str) -> XResult<StallConfig> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .map(|q| q.stall_config.clone())
            .unwrap_or_default())
    }

    pub(crate) fn set_dlq_config_impl(&self, queue: &str, config: DlqConfig) -> XResult<()> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let ps = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.dlq.config = config;
            snapshot_queue_state(q)
        };
        self.persistence.save_queue_state(&ps)?;
        Ok(())
    }

    pub(crate) fn get_dlq_config_impl(&self, queue: &str) -> XResult<DlqConfig> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .map(|q| q.dlq.config.clone())
            .unwrap_or_default())
    }
}
