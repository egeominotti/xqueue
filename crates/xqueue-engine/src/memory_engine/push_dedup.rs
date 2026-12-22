//! 5-strategy `uniqueKey` deduplication handler:
//! `keepLastIfActive > replace > reschedule > extend > reject`.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::heap::{HeapSlotField, cmp_delayed, cmp_ready_ungrouped};
use xqueue_core::{
    CompactJobId, EventType, Job, JobEvent, JobInput, JobLocation, JobLocationKind, JobRecord,
    JobState, QueueId, generate_job_id,
};

impl ShardedMemoryEngine {
    pub(crate) fn try_handle_unique_key_dedup(
        &self,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        ukey: &str,
        input: &JobInput,
        now: i64,
    ) -> XResult<Option<(Job, bool, bool)>> {
        let existing_id_opt = {
            let mut shard = self.shards[sidx].write();
            shard
                .queues
                .get_mut(queue)
                .and_then(|q| q.unique_keys.get_live(ukey, now).map(|e| e.job_id.clone()))
        };

        if let Some(existing_id) = existing_id_opt {
            return self.resolve_unique_key_collision(queue, sidx, qid, ukey, &existing_id, input, now);
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_unique_key_collision(
        &self,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        ukey: &str,
        existing_id: &CompactJobId,
        input: &JobInput,
        now: i64,
    ) -> XResult<Option<(Job, bool, bool)>> {
        let existing_loc = self.job_index.get(existing_id).map(|r| *r);
        let existing_is_active = matches!(existing_loc, Some(loc) if loc.kind == JobLocationKind::Processing);
        let existing_is_queued = matches!(existing_loc, Some(loc) if loc.kind == JobLocationKind::Queue);
        let dedup = input.dedup.clone().unwrap_or_default();

        // Precedence 1: keepLastIfActive (when active)
        if dedup.keep_last_if_active && existing_is_active {
            let mut next_inp = input.clone();
            if let Some(ref mut d) = next_inp.dedup {
                d.ttl = None;
                d.keep_last_if_active = true;
            }
            {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(queue, qid);
                q.pending_dedup_next.insert(existing_id.clone(), next_inp.clone());
                q.unique_keys.register(ukey.to_string(), existing_id.clone(), None, now);
            }
            let pidx = self.proc_shard_idx(existing_id);
            if let Some(active) = self.processing_shards[pidx].write().active.get_mut(existing_id) {
                let next_cid = next_inp.custom_id.as_deref().map(CompactJobId::from_str_smart);
                let ex = active.record.extras_mut();
                ex.deduplication_next_job = Some(Box::new(next_inp));
                ex.deduplication_next_job_id = next_cid;
            }
            self.emit_duplicated(queue, existing_id, ukey, input, "keepLastIfActive", now);
            if let Some(j) = self.get_job_impl(existing_id)? {
                return Ok(Some((j, false, false)));
            }
        }

        // Precedence 2: replace
        if dedup.replace {
            if input.depends_on.contains(existing_id) {
                return Err(XQueueError::domain(
                    "Cannot replace a job that this job depends on",
                    Some(ErrorCode::ParentJobCannotBeReplaced),
                ));
            }
            let has_consumers = self.shards[sidx]
                .read()
                .reverse_deps
                .get(existing_id)
                .is_some_and(|s| !s.is_empty());
            if has_consumers {
                return Err(XQueueError::domain(
                    "Cannot replace a job that has waiting dependents",
                    Some(ErrorCode::ParentJobCannotBeReplaced),
                ));
            }
            if !existing_is_active
                && let Some(loc) = existing_loc
                && matches!(
                    loc.kind,
                    JobLocationKind::Queue | JobLocationKind::WaitingDeps | JobLocationKind::WaitingChildren
                )
            {
                let new_id = input
                    .custom_id
                    .as_deref()
                    .map(CompactJobId::from_str_smart)
                    .unwrap_or_else(generate_job_id);
                let new_rec = JobRecord::from_input(new_id.clone(), qid, input.clone(), now, &self.interner);
                let new_view = new_rec.to_job_view(&self.interner);
                self.persistence.replace_job(existing_id, &new_view)?;
                let (ready, slot) = {
                    let mut shard = self.shards[sidx].write();
                    let q = shard.get_or_create(queue, qid);
                    q.remove_slot(loc.slot);
                    let ready = new_rec.run_at <= now;
                    let slot = q.slab.insert(new_rec);
                    q.unique_keys.register(ukey.to_string(), new_id.clone(), dedup.ttl, now);
                    q.enqueue_slot(slot, now, false, false);
                    (ready, slot)
                };
                self.job_index.remove(existing_id);
                self.job_index.insert(new_id.clone(), JobLocation::queue(sidx, qid, slot));
                if let Some(ref cid) = input.custom_id {
                    self.custom_id_map.write().insert(cid.clone(), new_id);
                }
                return Ok(Some((new_view, ready, true)));
            }
        }

        // Precedence 3: reschedule
        if dedup.reschedule && !dedup.replace {
            if existing_is_queued && let Some(loc) = existing_loc {
                let new_run_at = now.saturating_add(input.delay);
                if let Some(view) = self.reschedule_queued_slot(queue, sidx, qid, loc.slot, ukey, &dedup, new_run_at, now) {
                    let st = if new_run_at > now { JobState::Delayed } else { JobState::Waiting };
                    let _ = self.persistence.update_job_full(&view, st);
                    self.emit_duplicated(queue, existing_id, ukey, input, "reschedule", now);
                    return Ok(Some((view, new_run_at <= now, false)));
                }
            } else if existing_loc.is_some() {
                self.emit_duplicated(queue, existing_id, ukey, input, "reschedule", now);
                if let Some(j) = self.get_job_impl(existing_id)? {
                    return Ok(Some((j, false, false)));
                }
            }
        }

        // Precedence 4: extend
        if dedup.extend && !dedup.replace && !dedup.keep_last_if_active && let Some(ttl) = dedup.ttl {
            self.shards[sidx].write().get_or_create(queue, qid).unique_keys.extend_ttl(ukey, ttl, now);
            if existing_is_queued {
                self.emit_duplicated(queue, existing_id, ukey, input, "extend", now);
                if let Some(j) = self.get_job_impl(existing_id)? {
                    return Ok(Some((j, false, false)));
                }
            } else {
                return Err(XQueueError::domain("Duplicate unique_key (extended TTL)", None));
            }
        }

        // Precedence 5: reject (default) — skip & return existing job
        if !dedup.replace && existing_loc.is_some() {
            self.emit_duplicated(queue, existing_id, ukey, input, "default", now);
            if let Some(j) = self.get_job_impl(existing_id)? {
                return Ok(Some((j, false, false)));
            }
        }
        Ok(None)
    }

    fn emit_duplicated(
        &self,
        queue: &str,
        existing_id: &CompactJobId,
        ukey: &str,
        input: &JobInput,
        strategy: &str,
        now: i64,
    ) {
        let incoming_id = input
            .custom_id
            .clone()
            .unwrap_or_else(|| generate_job_id().to_string_owned());
        self.emit_rich_event(JobEvent {
            event_type: EventType::Duplicated.as_str().to_string(),
            queue: queue.to_string(),
            job_id: existing_id.to_string_owned(),
            timestamp: now,
            data: Some(serde_json::json!({ "strategy": strategy })),
            deduplication_id: Some(ukey.to_string()),
            deduplicated_job_id: Some(incoming_id),
            ..Default::default()
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn reschedule_queued_slot(
        &self,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        slot: xqueue_core::SlotKey,
        ukey: &str,
        dedup: &xqueue_core::DeduplicationPolicy,
        new_run_at: i64,
        now: i64,
    ) -> Option<Job> {
        let mut shard = self.shards[sidx].write();
        let q = shard.get_or_create(queue, qid);
        if dedup.extend
            && let Some(ttl) = dedup.ttl
            && !dedup.keep_last_if_active
        {
            q.unique_keys.extend_ttl(ukey, ttl, now);
        }
        let rec = q.slab.get_mut(slot)?;
        let was_grouped = rec.group_sym_opt().is_some();
        let old_delayed = rec.state == JobState::Delayed;
        rec.run_at = new_run_at;
        if !was_grouped {
            if old_delayed && new_run_at <= now {
                q.delayed_heap
                    .remove_key(slot, &mut q.slab, HeapSlotField::Delayed, cmp_delayed);
                if let Some(r) = q.slab.get_mut(slot) {
                    r.state = if r.priority > 0.0 {
                        JobState::Prioritized
                    } else {
                        JobState::Waiting
                    };
                }
                q.ready_heap
                    .push(slot, &mut q.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
            } else if !old_delayed && new_run_at > now {
                q.ready_heap
                    .remove_key(slot, &mut q.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
                if let Some(r) = q.slab.get_mut(slot) {
                    r.state = JobState::Delayed;
                }
                q.delayed_heap
                    .push(slot, &mut q.slab, HeapSlotField::Delayed, cmp_delayed);
            } else if old_delayed {
                q.delayed_heap
                    .fix_key(slot, &mut q.slab, HeapSlotField::Delayed, cmp_delayed);
            } else {
                q.ready_heap
                    .fix_key(slot, &mut q.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
            }
        }
        q.slab.get(slot).map(|r| r.to_job_view(&self.interner))
    }
}
