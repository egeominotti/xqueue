//! Zero-`to_job_view`, compact 64-byte `PlainJobInput` fast push & batch push paths
//! for `ShardedMemoryEngine`.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use std::time::Instant;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    CompactJobId, CompactStr, EventType, JobLocation, JobRecord, MAX_BATCH_COMMAND_ITEMS, NameId,
    PlainJobInput, generate_job_id_for_shard, generate_job_id_from_ts_seq,
    generate_uuid_v7_batch_u128, now_ms,
};

impl ShardedMemoryEngine {
    /// Fast single-job push from a pre-validated `PlainJobInput`.
    /// Skips `customId`/`uniqueKey`/`dependsOn`/`groupMaxSize` checks and skips allocating a
    /// full `Job` view or heap `JobEvent` strings in memory mode.
    pub(crate) fn push_plain_sync(&self, queue: &str, input: PlainJobInput) -> XResult<CompactJobId> {
        let t0 = Instant::now();
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let id = generate_job_id_for_shard(sidx);
        let durable = input.durable;
        let rec = JobRecord::from_plain(id.clone(), qid, input, now, &self.interner);
        let name_id = rec.name;
        let is_delayed = rec.run_at > now;

        {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            if self.persistence.is_persistent() {
                let view = rec.to_job_view(&self.interner);
                self.persistence.insert_job(&view, durable, None)?;
            }
            let slot = q.slab.insert(rec);
            q.enqueue_plain_slot(slot, is_delayed);
            self.job_index
                .insert(id.clone(), JobLocation::queue(sidx, qid, slot));
        }

        self.throughput.inc_push(1);
        self.emit_compact_one(
            queue,
            CompactEvent {
                event_type: EventType::Pushed,
                timestamp: now,
                seq: 0,
                job_id: id.clone(),
                name_id: Some(name_id),
                group_sym: None,
                data_msgpack: None,
            },
        );
        if !is_delayed {
            self.waiters.notify(queue, 1);
        }
        self.push_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(id)
    }

    /// Fast batch push from pre-validated `PlainJobInput`s under a single shard lock,
    /// single-CAS batch UUIDv7 allocation, cached job-name interning, and direct slab insertion.
    pub(crate) fn push_plain_batch_sync(
        &self,
        queue: &str,
        inputs: Vec<PlainJobInput>,
    ) -> XResult<Vec<CompactJobId>> {
        let t0 = Instant::now();
        let n = inputs.len();
        if n > MAX_BATCH_COMMAND_ITEMS {
            return Err(XQueueError::validation(format!(
                "Batch size {n} exceeds maximum {MAX_BATCH_COMMAND_ITEMS}"
            )));
        }
        if n == 0 {
            return Ok(Vec::new());
        }
        let now = now_ms();
        let sidx = self.queue_shard_idx(queue);
        let qid = self.interner.intern_queue(queue);
        let is_persistent = self.persistence.is_persistent();
        let (start_ts, start_seq) = generate_uuid_v7_batch_u128(n, now);

        let mut ids = Vec::with_capacity(n);
        let mut events = Vec::with_capacity(n);
        let mut last_name: Option<(CompactStr, NameId)> = None;
        let mut intern_cached = |name: &CompactStr| -> NameId {
            if let Some((ref prev, nid)) = last_name
                && prev.as_str() == name.as_str()
            {
                return nid;
            }
            let nid = self.interner.intern_name(name.as_str());
            last_name = Some((name.clone(), nid));
            nid
        };

        let mut notify_count = 0usize;
        if !is_persistent {
            // Direct slab insertion + single-lock shard-aligned `job_index` write in memory mode!
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.slab.reserve(n);
            q.ready_heap.reserve(n);
            let mut jidx = self.job_index.shard_write(sidx);
            jidx.reserve(n);
            for (i, inp) in inputs.into_iter().enumerate() {
                let id = generate_job_id_from_ts_seq(start_ts, start_seq, i, sidx);
                let name_id = intern_cached(&inp.name);
                let is_delayed = inp.delay > 0;
                let rec = JobRecord::from_plain_with_name_id(id.clone(), qid, name_id, inp, now);
                let slot = q.slab.insert(rec);
                q.enqueue_plain_slot(slot, is_delayed);
                jidx.insert(id.clone(), JobLocation::queue(sidx, qid, slot));
                if !is_delayed {
                    notify_count += 1;
                }
                events.push(CompactEvent {
                    event_type: EventType::Pushed,
                    timestamp: now,
                    seq: 0,
                    job_id: id.clone(),
                    name_id: Some(name_id),
                    group_sym: None,
                    data_msgpack: None,
                });
                ids.push(id);
            }
        } else {
            let any_durable = inputs.iter().any(|i| i.durable);
            let mut records = Vec::with_capacity(n);
            let mut persisted_views = Vec::with_capacity(n);
            for (i, inp) in inputs.into_iter().enumerate() {
                let id = generate_job_id_from_ts_seq(start_ts, start_seq, i, sidx);
                let name_id = intern_cached(&inp.name);
                let rec = JobRecord::from_plain_with_name_id(id.clone(), qid, name_id, inp, now);
                events.push(CompactEvent {
                    event_type: EventType::Pushed,
                    timestamp: now,
                    seq: 0,
                    job_id: id.clone(),
                    name_id: Some(name_id),
                    group_sym: None,
                    data_msgpack: None,
                });
                ids.push(id);
                persisted_views.push(rec.to_job_view(&self.interner));
                records.push(rec);
            }
            self.persistence
                .insert_jobs_batch(&persisted_views, any_durable)?;
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(queue, qid);
            q.slab.reserve(n);
            q.ready_heap.reserve(n);
            let mut jidx = self.job_index.shard_write(sidx);
            jidx.reserve(n);
            for rec in records {
                let id = rec.id.clone();
                let is_delayed = rec.run_at > now;
                let slot = q.slab.insert(rec);
                q.enqueue_plain_slot(slot, is_delayed);
                jidx.insert(id, JobLocation::queue(sidx, qid, slot));
                if !is_delayed {
                    notify_count += 1;
                }
            }
        }

        self.emit_compact_batch(queue, events);
        self.throughput.inc_push(n as u64);
        if notify_count > 0 {
            self.waiters.notify(queue, notify_count);
        }
        self.push_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(ids)
    }
}
