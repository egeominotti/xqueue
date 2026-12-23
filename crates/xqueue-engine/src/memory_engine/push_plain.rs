//! Zero-`to_job_view`, compact 64-byte `PlainJobInput` fast push & batch push paths
//! for `ShardedMemoryEngine`.

use crate::memory_engine::ShardedMemoryEngine;
use std::time::Instant;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    CompactJobId, EventType, JobEvent, JobLocation, JobRecord, MAX_BATCH_COMMAND_ITEMS,
    PlainJobInput, generate_job_id_for_shard, now_ms,
};

impl ShardedMemoryEngine {
    /// Fast single-job push from a pre-validated 64-byte `PlainJobInput`.
    /// Skips `customId`/`uniqueKey`/`dependsOn`/`groupMaxSize` checks and skips allocating a
    /// full `Job` view in memory mode.
    pub(crate) fn push_plain_sync(&self, queue: &str, input: PlainJobInput) -> XResult<CompactJobId> {
        let t0 = Instant::now();
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let id = generate_job_id_for_shard(sidx);
        let jname = input.name.clone();
        let rec = JobRecord::from_plain(id.clone(), qid, input, now, &self.interner);
        let is_ready = rec.run_at <= now;

        {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            if self.persistence.is_persistent() {
                let view = rec.to_job_view(&self.interner);
                self.persistence.insert_job(&view, false, None)?;
            }
            let slot = q.slab.insert(rec);
            q.enqueue_slot(slot, now, false, false);
            self.job_index
                .insert(id.clone(), JobLocation::queue(sidx, qid, slot));
        }

        self.throughput.inc_push(1);
        self.emit_rich_event(JobEvent {
            event_type: EventType::Pushed.as_str().to_string(),
            queue: queue.to_string(),
            job_id: id.to_string_owned(),
            timestamp: now,
            name: Some(jname),
            ..Default::default()
        });
        if is_ready {
            self.waiters.notify(queue, 1);
        }
        self.push_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(id)
    }

    /// Fast batch push from pre-validated 64-byte `PlainJobInput`s under a single shard lock
    /// and a single event-ring shard lock.
    pub(crate) fn push_plain_batch_sync(
        &self,
        queue: &str,
        inputs: Vec<PlainJobInput>,
    ) -> XResult<Vec<CompactJobId>> {
        let t0 = Instant::now();
        if inputs.len() > MAX_BATCH_COMMAND_ITEMS {
            return Err(XQueueError::validation(format!(
                "Batch size {} exceeds maximum {MAX_BATCH_COMMAND_ITEMS}",
                inputs.len()
            )));
        }
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let is_persistent = self.persistence.is_persistent();

        let mut ids = Vec::with_capacity(inputs.len());
        let mut records = Vec::with_capacity(inputs.len());
        let mut events = Vec::with_capacity(inputs.len());
        let mut persisted_views = if is_persistent {
            Some(Vec::with_capacity(inputs.len()))
        } else {
            None
        };

        for inp in inputs {
            let id = generate_job_id_for_shard(sidx);
            ids.push(id.clone());
            events.push(JobEvent {
                event_type: EventType::Pushed.as_str().to_string(),
                queue: queue.to_string(),
                job_id: id.to_string_owned(),
                timestamp: now,
                name: Some(inp.name.clone()),
                ..Default::default()
            });
            let rec = JobRecord::from_plain(id, qid, inp, now, &self.interner);
            if let Some(ref mut pv) = persisted_views {
                pv.push(rec.to_job_view(&self.interner));
            }
            records.push(rec);
        }

        if let Some(ref views) = persisted_views {
            self.persistence.insert_jobs_batch(views, false)?;
        }

        let mut notify_count = 0usize;
        let pushed_count = records.len() as u64;
        {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            for rec in records {
                let id = rec.id.clone();
                let ready = rec.run_at <= now;
                let slot = q.slab.insert(rec);
                q.enqueue_slot(slot, now, false, false);
                self.job_index
                    .insert(id, JobLocation::queue(sidx, qid, slot));
                if ready {
                    notify_count += 1;
                }
            }
        }

        self.emit_batch_rich_events(queue, events);
        self.throughput.inc_push(pushed_count);
        if notify_count > 0 {
            self.waiters.notify(queue, notify_count);
        }
        self.push_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(ids)
    }
}
