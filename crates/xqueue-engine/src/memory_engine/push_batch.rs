//! Batch push (`PUSHB`) with single-lock fast path and general per-job admission fallback.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use ahash::AHashSet;
use std::time::Instant;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    CompactJobId, EventType, JobEvent, JobInput, JobLocation, JobRecord, MAX_BATCH_COMMAND_ITEMS,
    generate_job_id_from_ts_seq, generate_uuid_v7_batch_u128, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn push_batch_sync(
        &self,
        queue: &str,
        mut inputs: Vec<JobInput>,
    ) -> XResult<Vec<CompactJobId>> {
        let t0 = Instant::now();
        xqueue_core::validation::validate_queue_name(queue)?;
        if inputs.len() > MAX_BATCH_COMMAND_ITEMS {
            return Err(XQueueError::validation(format!(
                "Batch size {} exceeds maximum {MAX_BATCH_COMMAND_ITEMS}",
                inputs.len()
            )));
        }
        // Preflight validate every entry + dependsOn existence (including intra-batch custom IDs)!
        let mut batch_custom_ids: AHashSet<CompactJobId> = AHashSet::new();
        for inp in &mut inputs {
            xqueue_core::validation::validate_and_normalize_job_input(inp)?;
            if let Some(ref cid) = inp.custom_id {
                batch_custom_ids.insert(CompactJobId::from_str_smart(cid));
            }
        }
        let batch_ids_ref = if batch_custom_ids.is_empty() {
            None
        } else {
            Some(&batch_custom_ids)
        };
        for inp in &inputs {
            if !inp.depends_on.is_empty() {
                let self_id = inp.custom_id.as_deref().map(CompactJobId::from_str_smart);
                self.validate_push_dependencies(&inp.depends_on, self_id.as_ref(), batch_ids_ref)?;
            }
        }
        let now = now_ms();
        let mut ids = Vec::with_capacity(inputs.len());
        let mut notify_count = 0usize;
        let mut pushed_count = 0u64;

        // Fast path: when all inputs have no custom_id, no unique_key, no depends_on, no group_max_size,
        // and no parent_id, batch-acquire the shard lock ONCE for blazing throughput!
        let can_fast_batch = inputs.iter().all(|i| {
            i.custom_id.is_none()
                && i.unique_key.is_none()
                && i.depends_on.is_empty()
                && i.parent_id.is_none()
                && i.group_max_size.is_none()
        });

        if can_fast_batch && !inputs.is_empty() {
            let sidx = self.queue_shard_idx(queue);
            let qid = self.interner.intern_queue(queue);
            let any_durable = inputs.iter().any(|i| i.durable);
            let mut records = Vec::with_capacity(inputs.len());
            let mut compact_events: Vec<CompactEvent> = Vec::with_capacity(inputs.len());
            let mut persisted_views = if self.persistence.is_persistent() {
                Some(Vec::with_capacity(inputs.len()))
            } else {
                None
            };

            let (start_ts, start_seq) = generate_uuid_v7_batch_u128(inputs.len(), now);
            for (i, inp) in inputs.into_iter().enumerate() {
                if inp.deferred_failure.is_some() {
                    self.has_deferred_failure
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                let id = generate_job_id_from_ts_seq(start_ts, start_seq, i, sidx);
                ids.push(id.clone());
                let rec = JobRecord::from_input(id.clone(), qid, inp, now, &self.interner);
                compact_events.push(CompactEvent {
                    event_type: EventType::Pushed,
                    timestamp: now,
                    seq: 0,
                    job_id: id,
                    name_id: Some(rec.name),
                    group_sym: rec.group_sym_opt(),
                    data_msgpack: None,
                });
                if let Some(ref mut pv) = persisted_views {
                    pv.push(rec.to_job_view(&self.interner));
                }
                records.push(rec);
            }

            // Persistence-before-RAM boundary
            if let Some(ref views) = persisted_views {
                self.persistence.insert_jobs_batch(views, any_durable)?;
            }

            {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(queue, qid);
                q.slab.reserve(records.len());
                let mut jidx = self.job_index.shard_write(sidx);
                jidx.reserve(records.len());
                for rec in records {
                    let id = rec.id.clone();
                    let ready = rec.run_at <= now;
                    let slot = q.slab.insert(rec);
                    q.enqueue_slot(slot, now, false, false);
                    jidx.insert(id, JobLocation::queue(sidx, qid, slot));
                    if ready {
                        notify_count += 1;
                    }
                    pushed_count += 1;
                }
            }

            self.emit_compact_batch(queue, compact_events);

            self.throughput.inc_push(pushed_count);
            if notify_count > 0 {
                self.waiters.notify(queue, notify_count);
            }
            self.push_latency
                .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
            return Ok(ids);
        }

        // General path: per-job admission honoring customId, dedup, groupMaxSize, dependencies
        for inp in inputs {
            let (job, ready, pushed_ev) = self.admit_single_job(queue, inp, now)?;
            if pushed_ev {
                pushed_count += 1;
                self.emit_rich_event(JobEvent {
                    event_type: EventType::Pushed.as_str().to_string(),
                    queue: queue.to_string(),
                    job_id: job.id.to_string_owned(),
                    timestamp: now,
                    name: Some(job.name.clone()),
                    group_id: job.group_id.clone(),
                    ..Default::default()
                });
                if ready {
                    notify_count += 1;
                }
            }
            ids.push(job.id);
        }

        if pushed_count > 0 {
            self.throughput.inc_push(pushed_count);
        }
        if notify_count > 0 {
            self.waiters.notify(queue, notify_count);
        }
        self.push_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(ids)
    }
}
