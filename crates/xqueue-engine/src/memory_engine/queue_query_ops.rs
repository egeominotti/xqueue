//! Queue-wide job listing and bucket count queries (`get_jobs`, `get_job_counts`,
//! `get_counts_per_priority`, `count`).

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::query_ops::enrich_job_view;
use std::collections::HashMap;
use xqueue_core::error::XResult;
use xqueue_core::{Job, JobCounts, JobState, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn get_jobs_impl(
        &self,
        queue: &str,
        states: Option<Vec<JobState>>,
        offset: usize,
        limit: usize,
        asc: bool,
    ) -> XResult<Vec<Job>> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let filter_set: Option<ahash::AHashSet<JobState>> =
            states.and_then(|v| if v.is_empty() { None } else { Some(v.into_iter().collect()) });
        let want = |st: JobState| -> bool {
            filter_set.as_ref().is_none_or(|set| set.contains(&st))
        };

        let mut results: Vec<Job> = Vec::new();
        {
            let shard = self.shards[sidx].read();
            if let Some(q) = shard.queues.get(queue) {
                let is_paused = q.paused;
                for slot in q.temporal.collect_slots(&q.slab, true) {
                    if let Some(rec) = q.slab.get(slot) {
                        let st = if q.waiting_deps.contains_key(&rec.id)
                            || q.waiting_children.contains_key(&rec.id)
                        {
                            JobState::WaitingChildren
                        } else if rec.run_at > now {
                            JobState::Delayed
                        } else if is_paused && filter_set.is_some() {
                            JobState::Paused
                        } else if rec.priority > 0.0 && rec.group_sym_opt().is_none() {
                            JobState::Prioritized
                        } else {
                            JobState::Waiting
                        };
                        if want(st) {
                            let mut v = rec.to_job_view(&self.interner);
                            v.state = Some(st);
                            enrich_job_view(&mut v, None);
                            results.push(v);
                        }
                    }
                }
                if want(JobState::Failed) {
                    for e in q.dlq.iter() {
                        let mut j = e.job.clone();
                        j.state = Some(JobState::Failed);
                        j.failed_reason = e.error.clone();
                        enrich_job_view(&mut j, None);
                        results.push(j);
                    }
                }
            }
        }

        if want(JobState::Active) {
            for proc_lock in &self.processing_shards {
                let pshard = proc_lock.read();
                for entry in pshard.active.values() {
                    if entry.queue_name == queue {
                        let mut v = entry.record.to_job_view(&self.interner);
                        v.state = Some(JobState::Active);
                        enrich_job_view(&mut v, None);
                        results.push(v);
                    }
                }
            }
        }

        if want(JobState::Completed) {
            let qid = self.interner.intern_queue(queue);
            let snaps = self.completed_job_snapshots.read();
            let mut res_map = self.job_results.write();
            for id in snaps.keys() {
                if let Some(rec) = snaps.peek(id)
                    && rec.queue == qid
                {
                    let mut cloned = rec.to_job_view(&self.interner);
                    cloned.state = Some(JobState::Completed);
                    let res = res_map.get(id).cloned();
                    enrich_job_view(&mut cloned, res);
                    results.push(cloned);
                }
            }
        }

        // Deterministic total order: (createdAt, id) ASC or DESC
        results.sort_by(|a, b| {
            let ord = a.created_at.cmp(&b.created_at).then_with(|| a.id.cmp(&b.id));
            if asc { ord } else { ord.reverse() }
        });

        if offset >= results.len() {
            return Ok(Vec::new());
        }
        let end = (offset + limit).min(results.len());
        Ok(results[offset..end].to_vec())
    }

    pub(crate) fn get_job_counts_impl(&self, queue: &str) -> XResult<JobCounts> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let (mut waiting, mut prioritized, delayed, wc, dlq, completed, paused_flag) = {
            let shard = self.shards[sidx].read();
            match shard.queues.get(queue) {
                Some(q) => {
                    let (w, p, d, wc) = q.queue_bucket_counts(now);
                    let comp = self
                        .persistence
                        .load_completed_count(queue)
                        .ok()
                        .flatten()
                        .unwrap_or(q.completed_count);
                    (w, p, d, wc, q.dlq.len() as u64, comp, q.paused)
                }
                None => (0, 0, 0, 0, 0, 0, false),
            }
        };
        let mut active = 0u64;
        for proc_lock in &self.processing_shards {
            let pshard = proc_lock.read();
            for e in pshard.active.values() {
                if e.queue_name == queue {
                    active += 1;
                }
            }
        }
        // Apply xqueue's `pausedView` adjustment: when paused, waiting+prioritized report under `paused`!
        let paused = if paused_flag {
            let p = waiting + prioritized;
            waiting = 0;
            prioritized = 0;
            p
        } else {
            0
        };
        Ok(JobCounts {
            waiting,
            prioritized,
            delayed,
            active,
            completed,
            failed: dlq,
            waiting_children: wc,
            paused,
        })
    }

    pub(crate) fn get_counts_per_priority_impl(
        &self,
        queue: &str,
    ) -> XResult<HashMap<String, u64>> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let shard = self.shards[sidx].read();
        let mut counts: HashMap<String, u64> = HashMap::new();
        if let Some(q) = shard.queues.get(queue) {
            // Count across ALL queued jobs (ready + delayed + grouped), skipping waiting-deps/children.
            for (_, r) in q.slab.iter() {
                if q.waiting_deps.contains_key(&r.id) || q.waiting_children.contains_key(&r.id) {
                    continue;
                }
                let key = if r.priority.fract() == 0.0 {
                    (r.priority as i64).to_string()
                } else {
                    r.priority.to_string()
                };
                *counts.entry(key).or_insert(0) += 1;
            }
        }
        Ok(counts)
    }

    pub(crate) fn count_impl(&self, queue: &str) -> XResult<u64> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let sidx = self.queue_shard_idx(queue);
        let shard = self.shards[sidx].read();
        Ok(shard
            .queues
            .get(queue)
            .map(|q| (q.pending_total() + q.waiting_deps.len() + q.waiting_children.len()) as u64)
            .unwrap_or(0))
    }
}
