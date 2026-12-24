//! Single-job push admission with global `customId` idempotency, deduplication delegation,
//! `groupMaxSize` check, dependency pinning, and persistence-before-RAM publication.

use crate::memory_engine::ShardedMemoryEngine;
use crate::persistence::AdmissionPersistence;
use std::time::Instant;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    CompactJobId, EventType, Job, JobEvent, JobInput, JobLocation, JobRecord, JobState,
    generate_job_id_for_shard, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn validate_push_dependencies(
        &self,
        deps: &[CompactJobId],
        self_id: Option<&CompactJobId>,
        batch_ids: Option<&ahash::AHashSet<CompactJobId>>,
    ) -> XResult<()> {
        if deps.is_empty() {
            return Ok(());
        }
        let dep_c = self.dep_completions.read();
        let comp = self.completed_jobs.read();
        for dep in deps {
            if self_id.is_some_and(|sid| sid == dep) {
                return Err(XQueueError::validation(format!(
                    "Job cannot depend on itself: {dep}"
                )));
            }
            let exists = batch_ids.is_some_and(|b| b.contains(dep))
                || self.job_index.contains_key(dep)
                || dep_c.contains(dep)
                || comp.contains(dep)
                || self.persistence.load_job(dep).ok().flatten().is_some();
            if !exists {
                return Err(XQueueError::validation(format!(
                    "Dependency job not found: {dep}"
                )));
            }
        }
        Ok(())
    }

    pub(crate) async fn push_impl(&self, queue: &str, input: JobInput) -> XResult<Job> {
        self.push_sync(queue, input)
    }

    pub(crate) fn push_sync(&self, queue: &str, mut input: JobInput) -> XResult<Job> {
        let t0 = Instant::now();
        xqueue_core::validation::validate_queue_name(queue)?;
        xqueue_core::validation::validate_and_normalize_job_input(&mut input)?;
        let self_id = input
            .custom_id
            .as_deref()
            .map(CompactJobId::from_str_smart);
        self.validate_push_dependencies(&input.depends_on, self_id.as_ref(), None)?;
        let now = now_ms();
        let (job, notify_ready, pushed_ev) = self.admit_single_job(queue, input, now)?;
        if pushed_ev {
            self.throughput.inc_push(1);
            self.emit_rich_event(JobEvent {
                event_type: EventType::Pushed.as_str().to_string(),
                queue: queue.to_string(),
                job_id: job.id.to_string_owned(),
                timestamp: now,
                name: Some(job.name.clone()),
                group_id: job.group_id.clone(),
                ..Default::default()
            });
            if !job.depends_on.is_empty() && job.state == Some(JobState::WaitingChildren) {
                self.emit_event(
                    EventType::WaitingChildren,
                    queue,
                    &job.id,
                    None,
                    None,
                    None,
                    job.group_id.clone(),
                );
            }
            if notify_ready {
                self.waiters.notify(queue, 1);
            }
        }
        self.push_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(job)
    }

    /// Core single-job admission under shard write lock with:
    /// - Global `customId` idempotency (returns existing live generation; retires terminal ID atomically)
    /// - 5-mode deduplication precedence (`keepLastIfActive > replace > reschedule > extend > reject`)
    /// - Atomic `groupMaxSize` capacity check
    /// - Persistence-before-RAM publication
    pub(crate) fn admit_single_job(
        &self,
        queue: &str,
        input: JobInput,
        now: i64,
    ) -> XResult<(Job, bool, bool)> {
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);

        // 1. Custom ID check (global identity across all queues)
        let mut retire_generation_id: Option<CompactJobId> = None;
        if let Some(ref cid) = input.custom_id {
            let existing_id_opt = self.custom_id_map.write().get(cid).cloned().or_else(|| {
                let candidate = CompactJobId::from_str_smart(cid);
                if self.job_index.contains_key(&candidate) {
                    Some(candidate)
                } else {
                    None
                }
            });
            if let Some(existing_id) = existing_id_opt {
                let state = self.get_state_impl(&existing_id);
                match state {
                    JobState::Waiting
                    | JobState::Prioritized
                    | JobState::Delayed
                    | JobState::Active
                    | JobState::WaitingChildren => {
                        // Return existing unfinished generation idempotently!
                        if let Some(existing_job) = self.get_job_impl(&existing_id)? {
                            return Ok((existing_job, false, false));
                        }
                    }
                    JobState::Completed | JobState::Failed => {
                        // Reuse terminal customId: atomically retire old generation!
                        retire_generation_id = Some(existing_id);
                    }
                    JobState::Unknown | JobState::Paused => {}
                }
            }
        }

        // 2. Check deduplication (`uniqueKey`) under shard write lock
        if let Some(ref ukey) = input.unique_key
            && let Some(outcome) =
                self.try_handle_unique_key_dedup(queue, sidx, qid, ukey, &input, now)?
        {
            return Ok(outcome);
        }

        // 3. Allocate ID and inspect dependencies
        let id = input
            .custom_id
            .as_deref()
            .map(CompactJobId::from_str_smart)
            .unwrap_or_else(|| generate_job_id_for_shard(sidx));
        let durable = input.durable;
        let unique_key = input.unique_key.clone();
        let dedup_ttl = input.dedup.as_ref().and_then(|d| d.ttl);
        let custom_id = input.custom_id.clone();
        let group_max_size = input.group_max_size;
        let parent_id = input.parent_id.clone();

        let (unmet_deps, completion_pins): (Vec<CompactJobId>, Vec<CompactJobId>) =
            if !input.depends_on.is_empty() {
                let dep_c = self.dep_completions.read();
                let comp = self.completed_jobs.read();
                let mut unmet = Vec::new();
                let mut pins = Vec::new();
                for dep in &input.depends_on {
                    if dep_c.contains(dep) || comp.contains(dep) {
                        pins.push(dep.clone());
                    } else {
                        unmet.push(dep.clone());
                    }
                }
                (unmet, pins)
            } else {
                (Vec::new(), Vec::new())
            };

        if input.deferred_failure.is_some() {
            self.has_deferred_failure
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let mut rec = JobRecord::from_input(id.clone(), qid, input, now, &self.interner);
        if unmet_deps.is_empty() && rec.state == JobState::WaitingChildren {
            rec.state = if rec.run_at > now {
                JobState::Delayed
            } else if rec.priority > 0.0 && rec.group_sym_opt().is_none() {
                JobState::Prioritized
            } else {
                JobState::Waiting
            };
        }
        let has_unmet = !unmet_deps.is_empty();
        let is_ready = !has_unmet && rec.run_at <= now;
        let group_sym = rec.group_sym_opt();
        let mut job_view = rec.to_job_view(&self.interner);
        job_view.state = Some(rec.state);

        // 4. Acquire required outer locks BEFORE shard write lock (strict global lock order):
        //    dep_completions -> completed_jobs -> completed_job_snapshots -> job_results -> shards[sidx]
        let need_dep_w = retire_generation_id.is_some() || !completion_pins.is_empty();
        let need_retire_w = retire_generation_id.is_some();
        let mut dep_c_guard = need_dep_w.then(|| self.dep_completions.write());
        let mut comp_guard = need_retire_w.then(|| self.completed_jobs.write());
        let mut snaps_guard = need_retire_w.then(|| self.completed_job_snapshots.write());
        let mut res_guard = need_retire_w.then(|| self.job_results.write());
        let mut shard = self.shards[sidx].write();
        let q = shard.get_or_create(queue, qid);

        if let (Some(gsym), Some(max_sz)) = (group_sym, group_max_size)
            && q.groups.group_pending_count(gsym) >= max_sz
        {
            return Err(XQueueError::GroupMaxSizeExceeded(format!(
                "Group has reached its maximum size of {max_sz}"
            )));
        }

        // Persist before mutating RAM
        let admission_meta = AdmissionPersistence {
            retire_generation_id: retire_generation_id.clone(),
            completion_pins: completion_pins.clone(),
        };
        self.persistence.insert_job(
            &job_view,
            durable || retire_generation_id.is_some(),
            Some(&admission_meta),
        )?;

        // Clean up retired terminal generation in RAM after storage commit
        if let Some(ref old_id) = retire_generation_id {
            q.dlq.remove(old_id);
            if let Some(ref mut g) = comp_guard { g.remove(old_id); }
            if let Some(ref mut g) = snaps_guard { g.remove(old_id); }
            if let Some(ref mut g) = res_guard { g.remove(old_id); }
            self.removed_results.lock().remove(old_id);
            if let Some(ref mut g) = dep_c_guard { g.remove(old_id); }
            self.job_index.remove(old_id);
            self.streams.reopen_stream(&old_id.to_string_owned());
        }

        // Pin dependency completions that are referenced by this job
        if let Some(ref mut dep_c) = dep_c_guard {
            for p in completion_pins {
                dep_c.pin(p);
            }
        }
        drop(res_guard);
        drop(snaps_guard);
        drop(comp_guard);
        drop(dep_c_guard);

        // Publish to RAM
        if let Some(uk) = unique_key {
            q.unique_keys.register(uk, id.clone(), dedup_ttl, now);
        }
        let slot = q.slab.insert(rec);
        q.enqueue_slot(slot, now, has_unmet, false);

        for dep in &unmet_deps {
            self.add_reverse_dep(&mut shard, sidx, dep.clone(), (queue.to_string(), id.clone()));
        }
        drop(shard);

        let loc = if has_unmet {
            JobLocation::waiting_deps(sidx, qid, slot)
        } else {
            JobLocation::queue(sidx, qid, slot)
        };
        self.job_index.insert(id.clone(), loc);

        if let Some(cid) = custom_id {
            self.custom_id_map.write().insert(cid, id.clone());
        }
        if let Some(pid) = parent_id {
            self.parent_children_map
                .write()
                .entry(pid)
                .or_default()
                .push((id, queue.to_string()));
        }

        Ok((job_view, is_ready, true))
    }
}
