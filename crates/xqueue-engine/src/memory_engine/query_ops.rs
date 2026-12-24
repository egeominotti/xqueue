//! Single-job and queue-metadata read queries: state, job lookup, customId, result,
//! progress, children values, queue limits, and deduplication IDs.

use crate::memory_engine::ShardedMemoryEngine;
use std::collections::HashMap;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{CompactJobId, Job, JobLocationKind, JobState, QueueLimitsView, now_ms};

/// Enrich a `Job` view with `returnvalue_msgpack` (falling back to `checkpoint_result_msgpack`
/// on non-completed jobs) and `failed_reason` (falling back to `stacktrace.last()` or latest timeline error).
pub(crate) fn enrich_job_view(job: &mut Job, result_msgpack: Option<Box<[u8]>>) {
    let is_completed = job.state == Some(JobState::Completed) || job.completed_at.is_some();
    if result_msgpack.is_some() {
        job.returnvalue_msgpack = result_msgpack;
    } else if !is_completed && job.returnvalue_msgpack.is_none() {
        job.returnvalue_msgpack = job.checkpoint_result_msgpack.clone();
    }
    if job.failed_reason.is_none() {
        job.failed_reason = job
            .stacktrace
            .as_ref()
            .and_then(|st| st.last().cloned())
            .or_else(|| {
                job.timeline
                    .iter()
                    .rev()
                    .find_map(|entry| entry.error.clone())
            });
    }
}

impl ShardedMemoryEngine {
    pub(crate) fn get_state_impl(&self, id: &CompactJobId) -> JobState {
        let now = now_ms();
        for _ in 0..4 {
            let Some(loc) = self.job_index.get(id).map(|r| *r) else {
                if self.completed_jobs.read().contains(id) {
                    return JobState::Completed;
                }
                if let Ok(Some(j)) = self.persistence.load_job(id) {
                    return j.state.unwrap_or(JobState::Unknown);
                }
                return JobState::Unknown;
            };
            match loc.kind {
                JobLocationKind::Processing => return JobState::Active,
                JobLocationKind::Completed => return JobState::Completed,
                JobLocationKind::Dlq => return JobState::Failed,
                JobLocationKind::WaitingDeps | JobLocationKind::WaitingChildren => {
                    return JobState::WaitingChildren;
                }
                JobLocationKind::Queue => {
                    let sidx = loc.shard_idx as usize;
                    let Some(qname) = self.interner.resolve(loc.queue_id.0) else {
                        return JobState::Unknown;
                    };
                    let state = self.shards[sidx]
                        .read()
                        .queues
                        .get(&qname)
                        .and_then(|q| q.slab.get(loc.slot))
                        .map(|rec| {
                            if rec.run_at > now {
                                JobState::Delayed
                            } else if rec.priority > 0.0 && rec.group_sym_opt().is_none() {
                                JobState::Prioritized
                            } else {
                                JobState::Waiting
                            }
                        });
                    if let Some(st) = state { return st; }
                    if self.job_index.get(id).map(|r| *r) != Some(loc) { continue; }
                    return JobState::Unknown;
                }
            }
        }
        JobState::Unknown
    }

    pub(crate) fn get_job_impl(&self, id: &CompactJobId) -> XResult<Option<Job>> {
        let now = now_ms();
        for _ in 0..4 {
            let Some(loc) = self.job_index.get(id).map(|r| *r) else {
                if let Some(mut j) = self.completed_job_snapshots.write().get(id).map(|r| r.to_job_view(&self.interner)) {
                    j.state = Some(JobState::Completed);
                    let res = self.job_results.write().get(id).cloned();
                    enrich_job_view(&mut j, res);
                    return Ok(Some(j));
                }
                let mut loaded = self.persistence.load_job(id)?;
                if let Some(ref mut j) = loaded {
                    let res = self.get_result_impl(id).ok().flatten();
                    enrich_job_view(j, res);
                }
                return Ok(loaded);
            };
            match loc.kind {
                JobLocationKind::Queue
                | JobLocationKind::WaitingDeps
                | JobLocationKind::WaitingChildren => {
                    let sidx = loc.shard_idx as usize;
                    let Some(qname) = self.interner.resolve(loc.queue_id.0) else {
                        return Ok(None);
                    };
                    let found = self.shards[sidx]
                        .read()
                        .queues
                        .get(&qname)
                        .and_then(|q| q.slab.get(loc.slot))
                        .map(|rec| {
                            let mut view = rec.to_job_view(&self.interner);
                            view.state = Some(match loc.kind {
                                JobLocationKind::WaitingDeps | JobLocationKind::WaitingChildren => {
                                    JobState::WaitingChildren
                                }
                                _ if rec.run_at > now => JobState::Delayed,
                                _ if rec.priority > 0.0 && rec.group_sym_opt().is_none() => {
                                    JobState::Prioritized
                                }
                                _ => JobState::Waiting,
                            });
                            enrich_job_view(&mut view, None);
                            view
                        });
                    if found.is_some() { return Ok(found); }
                    if self.job_index.get(id).map(|r| *r) != Some(loc) { continue; }
                    return Ok(None);
                }
                JobLocationKind::Processing => {
                    let pidx = self.proc_shard_idx(id);
                    let found = self.processing_shards[pidx].read().active.get(id).map(|entry| {
                        let mut view = entry.record.to_job_view(&self.interner);
                        view.state = Some(JobState::Active);
                        enrich_job_view(&mut view, None);
                        view
                    });
                    if found.is_some() { return Ok(found); }
                    if self.job_index.get(id).map(|r| *r) != Some(loc) { continue; }
                    return Ok(None);
                }
                JobLocationKind::Completed => {
                    let mut job =
                        if let Some(j) = self.completed_job_snapshots.write().get(id).map(|r| r.to_job_view(&self.interner)) {
                            j
                        } else if let Some(j) = self.persistence.load_job(id)? {
                            j
                        } else {
                            return Ok(None);
                        };
                    job.state = Some(JobState::Completed);
                    let res = self.get_result_impl(id).ok().flatten();
                    enrich_job_view(&mut job, res);
                    return Ok(Some(job));
                }
                JobLocationKind::Dlq => {
                    let sidx = loc.shard_idx as usize;
                    let Some(qname) = self.interner.resolve(loc.queue_id.0) else {
                        return Ok(None);
                    };
                    let found = self.shards[sidx]
                        .read()
                        .queues
                        .get(&qname)
                        .and_then(|q| q.dlq.get(id))
                        .map(|entry| {
                            let mut job = entry.job.clone();
                            job.state = Some(JobState::Failed);
                            job.failed_reason = entry.error.clone();
                            enrich_job_view(&mut job, None);
                            job
                        });
                    if found.is_some() { return Ok(found); }
                    if self.job_index.get(id).map(|r| *r) != Some(loc) { continue; }
                    return Ok(None);
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn get_job_by_custom_id_impl(&self, custom_id: &str) -> XResult<Option<Job>> {
        let mapped_id = self
            .custom_id_map
            .write()
            .get(&custom_id.to_string())
            .cloned();
        if let Some(mapped_id) = mapped_id {
            return self.get_job_impl(&mapped_id);
        }
        let target_id = CompactJobId::from_str_smart(custom_id);
        let found = self.get_job_impl(&target_id)?;
        Ok(found.filter(|j| j.custom_id.as_deref() == Some(custom_id)))
    }

    pub(crate) fn get_result_impl(&self, id: &CompactJobId) -> XResult<Option<Box<[u8]>>> {
        if let Some(res) = self.job_results.write().get(id).cloned() { return Ok(Some(res)); }
        if let Some(res) = self.dependency_results.write().get(id).cloned() { return Ok(Some(res)); }
        self.persistence.load_job_result(id)
    }

    pub(crate) fn get_progress_impl(&self, id: &CompactJobId) -> XResult<(u8, Option<String>)> {
        let pidx = self.proc_shard_idx(id);
        {
            let pshard = self.processing_shards[pidx].read();
            if let Some(entry) = pshard.active.get(id) {
                return Ok((
                    entry.record.progress,
                    entry
                        .record
                        .extras
                        .as_deref()
                        .and_then(|e| e.progress_message.as_deref().map(str::to_string)),
                ));
            }
        }
        let st = self.get_state_impl(id);
        if st == JobState::Unknown {
            Err(XQueueError::not_found("Job not found"))
        } else {
            Err(XQueueError::domain(
                format!("Job is not active (current state: {})", st.as_str()),
                Some(ErrorCode::JobNotInState),
            ))
        }
    }

    pub(crate) fn get_children_values_impl(
        &self,
        id: &CompactJobId,
    ) -> XResult<HashMap<String, serde_json::Value>> {
        let children = self
            .parent_children_map
            .read()
            .get(id)
            .cloned()
            .unwrap_or_default();
        let mut out = HashMap::new();
        let mut res_map = self.job_results.write();
        let mut dep_res = self.dependency_results.write();
        for (cid, cqueue) in children {
            if let Some(raw) = res_map
                .get(&cid)
                .cloned()
                .or_else(|| dep_res.get(&cid).cloned())
                .or_else(|| self.persistence.load_job_result(&cid).ok().flatten())
            {
                let key = format!("{cqueue}:{cid}");
                out.insert(key, xqueue_core::codec::msgpack_bytes_to_json(&raw));
            }
        }
        Ok(out)
    }

    pub(crate) fn get_queue_limits_impl(
        &self,
        queue: &str,
        max_jobs: Option<u64>,
    ) -> XResult<QueueLimitsView> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let mut shard = self.shards[sidx].write();
        let Some(q) = shard.queues.get_mut(queue) else {
            return Ok(QueueLimitsView::default());
        };
        q.expire_rate_limit_if_needed(now);
        let (rate_limit, rate_limit_ttl) = match q.rate_limiter.as_mut() {
            Some(rl) => (Some(rl.limit), rl.ttl_ms(max_jobs.unwrap_or(1), now)),
            None => (None, 0),
        };
        let maxed = q.concurrency.is_maxed(now);
        let concurrency_limit = q.concurrency.limit;
        Ok(QueueLimitsView {
            rate_limit,
            rate_limit_ttl,
            concurrency_limit,
            maxed,
        })
    }

    pub(crate) fn get_deduplication_job_id_impl(
        &self,
        queue: &str,
        dedup_id: &str,
    ) -> XResult<Option<String>> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let mut shard = self.shards[sidx].write();
        Ok(shard
            .queues
            .get_mut(queue)
            .and_then(|q| q.unique_keys.get_live(dedup_id, now))
            .map(|e| e.job_id.to_string_owned()))
    }
}
