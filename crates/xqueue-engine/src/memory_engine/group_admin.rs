//! Group lifecycle control (pause/resume/rate-limit-group), metadata, deletion, and repair operations.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::validation::{validate_group_id, validate_queue_name};
use xqueue_core::{CompactJobId, EventType, GroupMetaOptions, GroupSym, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn pause_group_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let gsym = self.interner.intern_group(group_id);
        let changed = {
            let mut shard = self.shards[sidx].write();
            shard
                .get_or_create(queue, qid)
                .group_limiters
                .pause_group(gsym)
        };
        if changed {
            self.save_group_persisted(queue, group_id, gsym);
            self.emit_event(
                EventType::GroupsPaused,
                queue,
                &CompactJobId::from_str_smart(""),
                None,
                None,
                None,
                Some(group_id.to_string()),
            );
        }
        Ok(changed)
    }

    pub(crate) fn resume_group_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(false);
        };
        let sidx = self.queue_shard_idx(queue);
        let changed = self.shards[sidx]
            .write()
            .queues
            .get_mut(queue)
            .is_some_and(|q| q.group_limiters.resume_group(gsym));
        if changed {
            self.save_group_persisted(queue, group_id, gsym);
            self.emit_event(
                EventType::GroupsResumed,
                queue,
                &CompactJobId::from_str_smart(""),
                None,
                None,
                None,
                Some(group_id.to_string()),
            );
            self.waiters.notify(queue, 1);
        }
        Ok(changed)
    }

    pub(crate) fn is_group_paused_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(false);
        };
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .is_some_and(|q| q.group_limiters.is_paused(gsym)))
    }

    pub(crate) fn rate_limit_group_impl(
        &self,
        queue: &str,
        group_id: &str,
        duration_ms: i64,
    ) -> XResult<()> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        if duration_ms <= 0 {
            return Err(XQueueError::validation(
                "RateLimitGroup duration must be positive",
            ));
        }
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let gsym = self.interner.intern_group(group_id);
        let mut shard = self.shards[sidx].write();
        shard
            .get_or_create(queue, qid)
            .group_limiters
            .rate_limit_group(gsym, duration_ms, now_ms());
        Ok(())
    }

    pub(crate) fn delete_group_impl(&self, queue: &str, group_id: &str) -> XResult<()> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(());
        };
        let sidx = self.queue_shard_idx(queue);
        let removed_ids: Vec<CompactJobId> = {
            let mut shard = self.shards[sidx].write();
            let Some(q) = shard.queues.get_mut(queue) else {
                return Ok(());
            };
            let keys = q.groups.group_job_keys(gsym, &q.slab);
            let mut ids = Vec::with_capacity(keys.len());
            for k in keys {
                if let Some(rec) = q.remove_slot(k) {
                    if let Some(uk) = rec.extras.as_deref().and_then(|e| e.unique_key.as_deref()) {
                        q.unique_keys.release_if_owner(uk, &rec.id);
                    }
                    ids.push(rec.id);
                }
            }
            q.group_limiters.delete_group(gsym);
            ids
        };
        for id in removed_ids {
            self.job_index.remove(&id);
            let _ = self.persistence.delete_job(&id, None);
        }
        let _ = self.persistence.delete_group_state(queue, group_id);
        Ok(())
    }

    pub(crate) fn delete_groups_impl(&self, queue: &str) -> XResult<()> {
        validate_queue_name(queue)?;
        let groups: Vec<String> = self
            .collect_all_group_statuses(queue)
            .into_iter()
            .map(|(id, _, _)| id)
            .collect();
        for g in groups {
            self.delete_group_impl(queue, &g)?;
        }
        Ok(())
    }

    pub(crate) fn get_group_meta_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<GroupMetaOptions>> {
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
            .and_then(|q| q.group_limiters.get_meta(gsym, now_ms())))
    }

    pub(crate) fn remove_group_meta_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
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
            .is_some_and(|q| q.group_limiters.remove_meta(gsym));
        if removed {
            let _ = self.persistence.delete_group_state(queue, group_id);
            self.waiters.notify(queue, 1);
        }
        Ok(removed)
    }

    pub(crate) fn remove_orphaned_jobs_impl(
        &self,
        queue: &str,
        count: Option<usize>,
        limit: Option<usize>,
    ) -> XResult<usize> {
        validate_queue_name(queue)?;
        let cap = limit.or(count).unwrap_or(1000);
        let sidx = self.queue_shard_idx(queue);
        let mut shard = self.shards[sidx].write();
        let Some(q) = shard.queues.get_mut(queue) else {
            return Ok(0);
        };
        let mut removed = 0usize;
        let orphaned: Vec<xqueue_core::SlotKey> = q
            .slab
            .iter()
            .filter(|(_, r)| !self.job_index.contains_key(&r.id))
            .take(cap)
            .map(|(k, _)| k)
            .collect();
        for k in orphaned {
            if q.remove_slot(k).is_some() {
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub(crate) fn repair_maxed_group_impl(
        &self,
        queue: &str,
        group_id: &str,
        concurrency: Option<usize>,
    ) -> XResult<()> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(());
        };
        // Reconcile group active holders against actual active entries in processing_shards!
        let mut live_ids = Vec::new();
        for p in &self.processing_shards {
            for (id, e) in &p.read().active {
                if e.queue_name == queue && e.group_sym == Some(gsym) {
                    live_ids.push(id.clone());
                }
            }
        }
        let sidx = self.queue_shard_idx(queue);
        {
            let mut shard = self.shards[sidx].write();
            if let Some(q) = shard.queues.get_mut(queue) {
                q.group_limiters.clear_active_holders(gsym);
                q.active_group_holders.retain(|_, g| *g != gsym);
                for id in live_ids {
                    q.group_limiters.acquire_slot(gsym, id.clone());
                    q.active_group_holders.insert(id, gsym);
                }
                if let Some(c) = concurrency {
                    q.group_limiters.set_concurrency(gsym, c, None, now_ms());
                }
            }
        }
        self.waiters.notify(queue, 1);
        Ok(())
    }

    pub(crate) fn repair_stalled_key_impl(&self, queue: &str) -> XResult<()> {
        validate_queue_name(queue)?;
        for p in &self.processing_shards {
            let mut pshard = p.write();
            let active_in_queue: ahash::AHashSet<CompactJobId> = pshard
                .active
                .iter()
                .filter(|(_, e)| e.queue_name == queue)
                .map(|(id, _)| id.clone())
                .collect();
            pshard
                .stalled_candidates
                .retain(|id, _| active_in_queue.contains(id));
        }
        Ok(())
    }
}
