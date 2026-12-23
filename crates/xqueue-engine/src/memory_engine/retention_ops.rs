//! Completion-chained `repeat` scheduling and `KeepJobsPolicy` retention for completed and DLQ jobs.

use crate::memory_engine::ShardedMemoryEngine;
use ahash::AHashSet;
use xqueue_core::{
    CompactJobId, DEFAULT_KEEP_JOBS_LIMIT, Job, JobInput, JobLocationKind, KeepJobsPolicy,
};

impl ShardedMemoryEngine {
    pub(crate) fn schedule_repeat_successor_sync(
        &self,
        job: &Job,
        mut rep: xqueue_core::RepeatConfig,
        now: i64,
    ) {
        let next_count = rep.count.unwrap_or(0) + 1;
        if let Some(limit) = rep.limit
            && next_count >= limit
        {
            return;
        }
        let next_run = if let Some(ref pattern) = rep.pattern {
            match crate::cron::CronParser::next_run(pattern, now, rep.tz.as_deref()) {
                Ok(ts) => ts,
                Err(_) => return,
            }
        } else if let Some(every) = rep.every {
            if every <= 0 {
                return;
            }
            let base = rep.prev_millis.unwrap_or(job.run_at);
            let mut candidate = base.saturating_add(every);
            if candidate <= now {
                let skips = ((now - candidate) / every) + 1;
                candidate = candidate.saturating_add(skips.saturating_mul(every));
            }
            candidate
        } else {
            return;
        };

        if let Some(ed) = rep.end_date
            && next_run > ed
        {
            return;
        }
        rep.count = Some(next_count);
        rep.prev_millis = Some(next_run);
        let delay = (next_run - now).max(0);
        let inp = JobInput {
            name: job.name.clone(),
            data_msgpack: job.data_msgpack.clone(),
            priority: job.priority,
            delay,
            max_attempts: job.max_attempts,
            backoff: job.backoff,
            backoff_config: job.backoff_config.clone(),
            timeout: job.timeout,
            tags: job.tags.clone(),
            group_id: job.group_id.clone(),
            repeat: Some(rep),
            ..Default::default()
        };
        let _ = self.push_sync(&job.queue, inp);
    }

    fn parse_prune_params(policy: &KeepJobsPolicy) -> Option<(Option<usize>, Option<i64>, usize)> {
        match policy {
            KeepJobsPolicy::Bool(_) => None,
            KeepJobsPolicy::Count(c) if *c <= 0 => None,
            KeepJobsPolicy::Count(c) => Some((Some(*c as usize), None, DEFAULT_KEEP_JOBS_LIMIT)),
            KeepJobsPolicy::Rule { age, count, limit } => {
                if *count == Some(0) {
                    return None;
                }
                let max_count = count.and_then(|c| if c > 0 { Some(c as usize) } else { None });
                let max_age_ms = age
                    .filter(|a| a.is_finite() && *a >= 0.0)
                    .map(|a| (a * 1000.0).round() as i64);
                if max_count.is_none() && max_age_ms.is_none() {
                    return None;
                }
                let age_limit = limit
                    .map(|l| l.max(1) as usize)
                    .unwrap_or(DEFAULT_KEEP_JOBS_LIMIT);
                Some((max_count, max_age_ms, age_limit))
            }
        }
    }

    fn has_live_dependency_consumers(&self, id: &CompactJobId) -> bool {
        if self.dep_completions.read().is_pinned(id) {
            return true;
        }
        if self.reverse_dep_edges.load(std::sync::atomic::Ordering::Acquire) > 0
            && self
                .shards
                .iter()
                .any(|sl| sl.read().reverse_deps.get(id).is_some_and(|s| !s.is_empty()))
        {
            return true;
        }
        let parents = self.parent_children_map.read();
        for (parent_id, children) in parents.iter() {
            if children.iter().any(|(cid, _)| cid == id)
                && self.job_index.get(parent_id).is_some_and(|loc| {
                    matches!(
                        loc.kind,
                        JobLocationKind::Queue
                            | JobLocationKind::WaitingDeps
                            | JobLocationKind::WaitingChildren
                            | JobLocationKind::Processing
                    )
                })
            {
                return true;
            }
        }
        false
    }

    /// Enforce `KeepJobsPolicy` count/age retention over completed jobs in a queue (`C25`).
    /// Matches `src/application/operations/completedCleanup.ts:146-163`:
    /// - Age pass is capped by `limit` (default `1000`).
    /// - Count excess pass is independent of `age_deleted` and NOT capped by `limit`.
    /// - Jobs with live dependency consumers are protected from pruning.
    pub(crate) fn apply_keep_jobs_completed(&self, queue: &str, policy: &KeepJobsPolicy, now: i64) {
        let Some((max_count, max_age_ms, age_limit)) = Self::parse_prune_params(policy) else {
            return;
        };

        let qid = self.interner.intern_queue(queue);
        let mut completed_in_queue: Vec<(CompactJobId, i64)> = {
            let snaps = self.completed_job_snapshots.read();
            snaps
                .keys()
                .filter_map(|id| {
                    let rec = snaps.peek(id)?;
                    if rec.queue == qid && !self.has_live_dependency_consumers(id) {
                        Some((id.clone(), rec.completed_at().unwrap_or(rec.created_at)))
                    } else {
                        None
                    }
                })
                .collect()
        };
        // Oldest first with deterministic ID tie-breaker
        completed_in_queue.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));

        let mut age_deleted: AHashSet<CompactJobId> = AHashSet::new();
        let mut to_delete: Vec<CompactJobId> = Vec::new();
        if let Some(age_ms) = max_age_ms {
            let cutoff = now.saturating_sub(age_ms);
            for (id, ts) in &completed_in_queue {
                if age_deleted.len() >= age_limit {
                    break;
                }
                if *ts <= cutoff {
                    age_deleted.insert(id.clone());
                    to_delete.push(id.clone());
                }
            }
        }
        if let Some(keep) = max_count {
            let remaining = completed_in_queue.len().saturating_sub(age_deleted.len());
            if remaining > keep {
                let excess = remaining - keep;
                let mut count_deleted = 0usize;
                for (id, _) in &completed_in_queue {
                    if count_deleted >= excess {
                        break;
                    }
                    if !age_deleted.contains(id) {
                        to_delete.push(id.clone());
                        count_deleted += 1;
                    }
                }
            }
        }

        if to_delete.is_empty() {
            return;
        }
        let sidx = self.queue_shard_idx(queue);
        let mut comp = self.completed_jobs.write();
        let mut snaps = self.completed_job_snapshots.write();
        let mut res = self.job_results.write();
        let mut shard = self.shards[sidx].write();
        let mut q = shard.queues.get_mut(queue);
        for id in to_delete {
            comp.remove(&id);
            snaps.remove(&id);
            res.remove(&id);
            self.job_index.remove(&id);
            if let Some(ref mut qd) = q {
                qd.completed_count = qd.completed_count.saturating_sub(1);
            }
            let _ = self.persistence.delete_job(&id, None);
        }
    }

    /// Prune DLQ entries by `KeepJobsPolicy` (`src/domain/queue/dlqRetention.ts:19-39`),
    /// returning all evicted job IDs so the caller can persist `delete_dlq_entry`.
    pub(crate) fn apply_keep_jobs_dlq(
        q: &mut crate::shard::QueueData,
        policy: &KeepJobsPolicy,
        now: i64,
        job_index: &crate::shard::ShardedJobIndex,
    ) -> Vec<CompactJobId> {
        let Some((max_count, max_age_ms, age_limit)) = Self::parse_prune_params(policy) else {
            return Vec::new();
        };
        let mut age_removed: AHashSet<CompactJobId> = AHashSet::new();
        let mut to_remove = Vec::new();
        if let Some(age_ms) = max_age_ms {
            let cutoff = now.saturating_sub(age_ms);
            for e in q.dlq.iter() {
                if age_removed.len() >= age_limit {
                    break;
                }
                if e.entered_at <= cutoff {
                    age_removed.insert(e.job.id.clone());
                    to_remove.push(e.job.id.clone());
                }
            }
        }
        if let Some(keep) = max_count {
            let remaining = q.dlq.len().saturating_sub(age_removed.len());
            if remaining > keep {
                let excess = remaining - keep;
                let mut count_removed = 0usize;
                for e in q.dlq.iter() {
                    if count_removed >= excess {
                        break;
                    }
                    if !age_removed.contains(&e.job.id) {
                        to_remove.push(e.job.id.clone());
                        count_removed += 1;
                    }
                }
            }
        }
        for id in &to_remove {
            q.dlq.remove(id);
            job_index.remove(id);
        }
        to_remove
    }

    /// Clean up `job_index` and auxiliary flow maps for completed IDs evicted from
    /// `completed_jobs`. Must run after releasing `completed_jobs` to preserve lock order.
    pub(crate) fn evict_completed_metadata(&self, evicted: &[CompactJobId]) {
        if evicted.is_empty() {
            return;
        }
        self.job_index
            .remove_batch_if_kind(evicted, JobLocationKind::Completed);
        if !self.parent_children_map.read().is_empty() {
            let mut map = self.parent_children_map.write();
            for id in evicted {
                map.remove(id);
            }
        }
        if !self.failed_children_values.read().is_empty() {
            let mut map = self.failed_children_values.write();
            for id in evicted {
                map.remove(id);
            }
        }
        if !self.ignored_children_failures.read().is_empty() {
            let mut map = self.ignored_children_failures.write();
            for id in evicted {
                map.remove(id);
            }
        }
    }
}
