//! Group discovery, status listing, job counting, and priority histogram queries.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::query_ops::enrich_job_view;
use std::collections::{BTreeSet, HashMap};
use xqueue_core::error::XResult;
use xqueue_core::relay::slice_inclusive;
use xqueue_core::validation::{validate_group_id, validate_queue_name};
use xqueue_core::{
    GroupStatus, GroupStatusCountEntry, GroupStatusEntry, GroupSym, GroupsCountByStatus, Job,
    JobState, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn get_group_jobs_count_impl(&self, queue: &str, group_id: &str) -> XResult<usize> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(0);
        };
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .map(|q| q.groups.group_pending_count(gsym))
            .unwrap_or(0))
    }

    pub(crate) fn get_groups_jobs_count_impl(
        &self,
        queue: &str,
        max_count: Option<usize>,
    ) -> XResult<usize> {
        validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let total = self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .map(|q| q.groups.total_pending())
            .unwrap_or(0);
        Ok(match max_count {
            Some(cap) => total.min(cap),
            None => total,
        })
    }

    pub(crate) fn get_group_active_count_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<usize> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(0);
        };
        let sidx = self.queue_shard_idx(queue);
        Ok(self.shards[sidx]
            .read()
            .queues
            .get(queue)
            .map(|q| q.group_limiters.active_count(gsym))
            .unwrap_or(0))
    }

    pub(crate) fn collect_all_group_statuses(&self, queue: &str) -> Vec<(String, GroupStatus, usize)> {
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let mut shard = self.shards[sidx].write();
        let Some(q) = shard.queues.get_mut(queue) else {
            return Vec::new();
        };
        let mut syms: BTreeSet<GroupSym> = BTreeSet::new();
        for g in q.groups.groups() {
            syms.insert(g);
        }
        for g in q.group_limiters.all_groups() {
            syms.insert(g);
        }
        let mut out = Vec::with_capacity(syms.len());
        for gsym in syms {
            if let Some(status) = q.groups.group_status(gsym, &mut q.group_limiters, now)
                && let Some(name) = self.interner.resolve(gsym.0)
            {
                let count = q.groups.group_pending_count(gsym);
                out.push((name, status, count));
            }
        }
        out.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        out
    }

    pub(crate) fn get_groups_impl(
        &self,
        queue: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<GroupStatusEntry>> {
        validate_queue_name(queue)?;
        let entries: Vec<GroupStatusEntry> = self
            .collect_all_group_statuses(queue)
            .into_iter()
            .map(|(id, status, _)| GroupStatusEntry { id, status })
            .collect();
        Ok(slice_inclusive(&entries, start, end))
    }

    pub(crate) fn get_groups_by_status_impl(
        &self,
        queue: &str,
        status: GroupStatus,
        start: i64,
        end: i64,
    ) -> XResult<Vec<GroupStatusCountEntry>> {
        validate_queue_name(queue)?;
        let entries: Vec<GroupStatusCountEntry> = self
            .collect_all_group_statuses(queue)
            .into_iter()
            .filter(|(_, st, _)| *st == status)
            .map(|(id, _, count)| GroupStatusCountEntry { id, count })
            .collect();
        Ok(slice_inclusive(&entries, start, end))
    }

    pub(crate) fn get_groups_count_impl(&self, queue: &str) -> XResult<usize> {
        validate_queue_name(queue)?;
        Ok(self.collect_all_group_statuses(queue).len())
    }

    pub(crate) fn get_groups_count_by_status_impl(
        &self,
        queue: &str,
    ) -> XResult<GroupsCountByStatus> {
        validate_queue_name(queue)?;
        let mut counts = GroupsCountByStatus::default();
        for (_, st, _) in self.collect_all_group_statuses(queue) {
            match st {
                GroupStatus::Limited => counts.limited += 1,
                GroupStatus::Maxed => counts.maxed += 1,
                GroupStatus::Paused => counts.paused += 1,
                GroupStatus::Waiting => counts.waiting += 1,
            }
        }
        Ok(counts)
    }

    pub(crate) fn get_group_status_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<GroupStatus>> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(None);
        };
        let sidx = self.queue_shard_idx(queue);
        let mut shard = self.shards[sidx].write();
        Ok(shard
            .queues
            .get_mut(queue)
            .and_then(|q| q.groups.group_status(gsym, &mut q.group_limiters, now_ms())))
    }

    pub(crate) fn get_group_jobs_impl(
        &self,
        queue: &str,
        group_id: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<Job>> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(Vec::new());
        };
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let shard = self.shards[sidx].read();
        let Some(q) = shard.queues.get(queue) else {
            return Ok(Vec::new());
        };
        let keys = q.groups.group_job_keys(gsym, &q.slab);
        let sliced = slice_inclusive(&keys, start, end);
        let mut jobs = Vec::with_capacity(sliced.len());
        for k in sliced {
            if let Some(rec) = q.slab.get(k) {
                let mut v = rec.to_job_view(&self.interner);
                v.state = Some(if rec.run_at > now {
                    JobState::Delayed
                } else {
                    JobState::Waiting
                });
                enrich_job_view(&mut v, None);
                jobs.push(v);
            }
        }
        Ok(jobs)
    }

    pub(crate) fn get_counts_per_priority_for_group_impl(
        &self,
        queue: &str,
        group_id: &str,
        priorities: Option<Vec<i64>>,
    ) -> XResult<HashMap<String, u64>> {
        validate_queue_name(queue)?;
        validate_group_id(group_id)?;
        let mut out = HashMap::new();
        if let Some(ref wanted) = priorities {
            for p in wanted {
                out.insert(p.to_string(), 0);
            }
        }
        let Some(gsym) = self.interner.lookup(group_id).map(GroupSym) else {
            return Ok(out);
        };
        let sidx = self.queue_shard_idx(queue);
        let shard = self.shards[sidx].read();
        let Some(q) = shard.queues.get(queue) else {
            return Ok(out);
        };
        for k in q.groups.group_job_keys(gsym, &q.slab) {
            if let Some(rec) = q.slab.get(k) {
                let p = rec.priority as i64;
                if priorities.as_ref().is_none_or(|w| w.contains(&p)) {
                    *out.entry(p.to_string()).or_insert(0) += 1;
                }
            }
        }
        Ok(out)
    }
}
