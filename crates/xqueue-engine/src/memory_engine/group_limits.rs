//! Group rate-limit and concurrency configuration operations.

use crate::memory_engine::ShardedMemoryEngine;
use crate::persistence::PersistedGroupState;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::validation::{validate_group_id, validate_queue_name};
use xqueue_core::{GroupRateLimit, GroupSym, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn save_group_persisted(&self, queue: &str, group_id: &str, gsym: GroupSym) {
        let sidx = self.queue_shard_idx(queue);
        let state = {
            let shard = self.shards[sidx].read();
            let Some(q) = shard.queues.get(queue) else {
                return;
            };
            let rl = q.group_limiters.get_rate_limit(gsym);
            let paused = q.group_limiters.is_paused(gsym);
            PersistedGroupState {
                queue: queue.to_string(),
                group_id: group_id.to_string(),
                rate_limit: rl.as_ref().map(|r| r.max),
                rate_duration: rl.as_ref().map(|r| r.duration),
                concurrency_limit: None,
                concurrency_expires_at: None,
                paused,
            }
        };
        let _ = self.persistence.save_group_state(&state);
    }

    pub(crate) fn set_group_rate_limit_impl(
        &self,
        queue: &str,
        group_id: &str,
        max: u64,
        duration: i64,
    ) -> XResult<()> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        if max == 0 || duration <= 0 {
            return Err(XQueueError::validation(
                "Group rate limit max and duration must be positive",
            ));
        }
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let gsym = self.interner.intern_group(group_id);
        {
            let mut shard = self.shards[sidx].write();
            shard
                .get_or_create(queue, qid)
                .group_limiters
                .set_rate_limit(gsym, max, duration);
        }
        self.save_group_persisted(queue, group_id, gsym);
        Ok(())
    }

    pub(crate) fn get_group_rate_limit_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<GroupRateLimit>> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(None);
        };
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .and_then(|q| q.group_limiters.get_rate_limit(gsym)))
    }

    pub(crate) fn remove_group_rate_limit_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<bool> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(false);
        };
        let sidx = self.queue_shard_idx(queue);
        let removed = self.shards[sidx]
            .write()
            .queues
            .get_mut(queue)
            .is_some_and(|q| q.group_limiters.remove_rate_limit(gsym));
        if removed {
            self.save_group_persisted(queue, group_id, gsym);
            self.waiters.notify(queue, 1);
        }
        Ok(removed)
    }

    pub(crate) fn get_group_rate_limit_ttl_impl(
        &self,
        queue: &str,
        group_id: &str,
        _max_jobs: Option<u64>,
    ) -> XResult<i64> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(0);
        };
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .write()
            .queues
            .get_mut(queue)
            .map(|q| q.group_limiters.rate_limit_ttl(gsym, now_ms()))
            .unwrap_or(0))
    }

    pub(crate) fn set_group_concurrency_impl(
        &self,
        queue: &str,
        group_id: &str,
        concurrency: usize,
        ttl_seconds: Option<f64>,
    ) -> XResult<()> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        if concurrency == 0 {
            return Err(XQueueError::validation(
                "Group concurrency must be a positive integer",
            ));
        }
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let gsym = self.interner.intern_group(group_id);
        {
            let mut shard = self.shards[sidx].write();
            shard
                .get_or_create(queue, qid)
                .group_limiters
                .set_concurrency(gsym, concurrency, ttl_seconds, now);
        }
        let exp = ttl_seconds
            .filter(|t| t.is_finite() && *t > 0.0)
            .map(|s| now.saturating_add((s * 1000.0).floor() as i64));
        let _ = self.persistence.save_group_state(&PersistedGroupState {
            queue: queue.to_string(),
            group_id: group_id.to_string(),
            concurrency_limit: Some(concurrency),
            concurrency_expires_at: exp,
            ..Default::default()
        });
        Ok(())
    }

    pub(crate) fn get_group_concurrency_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<usize>> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(None);
        };
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .write()
            .queues
            .get_mut(queue)
            .and_then(|q| q.group_limiters.get_concurrency(gsym, now_ms())))
    }

    pub(crate) fn remove_group_concurrency_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<bool> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(false);
        };
        let sidx = self.queue_shard_idx(queue);
        let removed = self.shards[sidx]
            .write()
            .queues
            .get_mut(queue)
            .is_some_and(|q| q.group_limiters.remove_concurrency(gsym));
        if removed {
            self.save_group_persisted(queue, group_id, gsym);
            self.waiters.notify(queue, 1);
        }
        Ok(removed)
    }
}
