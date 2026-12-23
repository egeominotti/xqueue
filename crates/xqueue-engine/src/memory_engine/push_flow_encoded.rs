//! Zero-`Job`-materialization synchronous `PUSHF` wire encoder for non-persistent memory mode:
//! encodes each admitted `&JobRecord` directly into the MessagePack response buffer via
//! `encode_job_record_into` before moving it into the shard slab, eliminating `to_job_view`
//! and `Vec<CompactJobId>::clone` allocations.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::QueueShard;
use ahash::{AHashMap, AHashSet};
use parking_lot::RwLockWriteGuard;
use xqueue_core::codec::{encode_job_into, encode_job_record_into};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    AtomicFlowJobInput, CompactJobId, EventType, JobEvent, JobLocation, JobRecord, JobState,
    now_ms,
};

struct PreparedEncodedFlowNode {
    sidx: usize,
    queue: String,
    rec: JobRecord,
    unmet: Vec<CompactJobId>,
    group_max_size: Option<usize>,
}

impl ShardedMemoryEngine {
    pub(crate) fn try_push_flow_encoded_sync_impl(
        &self,
        mut jobs: Vec<AtomicFlowJobInput>,
        req_id: Option<&str>,
        out: &mut Vec<u8>,
    ) -> Option<XResult<()>> {
        if self.persistence.is_persistent() {
            return None;
        }
        Some(self.push_flow_encoded_inner(&mut jobs, req_id, out))
    }

    fn push_flow_encoded_inner(
        &self,
        jobs: &mut Vec<AtomicFlowJobInput>,
        req_id: Option<&str>,
        out: &mut Vec<u8>,
    ) -> XResult<()> {
        if jobs.is_empty() {
            write_flow_reply_header(out, 0, req_id);
            write_flow_reply_tail(out, req_id);
            return Ok(());
        }
        self.validate_push_flow_graph(jobs)?;
        let now = now_ms();

        let mut shard_indices: Vec<usize> =
            jobs.iter().map(|j| self.queue_shard_idx(&j.queue)).collect();
        shard_indices.sort_unstable();
        shard_indices.dedup();

        let mut locked_shards: Vec<(usize, RwLockWriteGuard<'_, QueueShard>)> =
            Vec::with_capacity(shard_indices.len());
        for &sidx in &shard_indices {
            locked_shards.push((sidx, self.shards[sidx].write()));
        }

        let taken = std::mem::take(jobs);
        let (admitted_inputs, dedup_snapshots, dedup_events) =
            self.resolve_flow_root_dedup(taken, &mut locked_shards, now);

        let mut prepared: Vec<PreparedEncodedFlowNode> = Vec::with_capacity(admitted_inputs.len());
        let mut completion_pins = Vec::new();
        if !admitted_inputs.is_empty() {
            self.assert_flow_ids_available(&admitted_inputs)?;
            let id_set: AHashSet<CompactJobId> =
                admitted_inputs.iter().map(|n| n.id.clone()).collect();
            {
                let dep_c = self.dep_completions.read();
                let comp = self.completed_jobs.read();
                for node in admitted_inputs {
                    let sidx = self.queue_shard_idx(&node.queue);
                    let qid = self.interner.intern_queue(&node.queue);
                    let group_max_size = node.input.group_max_size;
                    let mut unmet = Vec::new();
                    for dep in &node.input.depends_on {
                        if id_set.contains(dep) || (!dep_c.contains(dep) && !comp.contains(dep)) {
                            unmet.push(dep.clone());
                        } else {
                            completion_pins.push(dep.clone());
                        }
                    }
                    let mut rec = JobRecord::from_input(
                        node.id.clone(),
                        qid,
                        node.input,
                        now,
                        &self.interner,
                    );
                    rec.state = if !unmet.is_empty() {
                        JobState::WaitingChildren
                    } else if rec.run_at > now {
                        JobState::Delayed
                    } else if rec.priority > 0.0 && rec.group_sym_opt().is_none() {
                        JobState::Prioritized
                    } else {
                        JobState::Waiting
                    };
                    prepared.push(PreparedEncodedFlowNode {
                        sidx,
                        queue: node.queue,
                        rec,
                        unmet,
                        group_max_size,
                    });
                }
            }

            let mut group_counts: AHashMap<(String, xqueue_core::GroupSym), usize> =
                AHashMap::new();
            for p in &prepared {
                if p.rec.state == JobState::WaitingChildren {
                    continue;
                }
                if let Some(gsym) = p.rec.group_sym_opt() {
                    let cur = *group_counts.entry((p.queue.clone(), gsym)).or_insert_with(|| {
                        locked_shards
                            .iter()
                            .find(|(i, _)| *i == p.sidx)
                            .and_then(|(_, sh)| sh.queues.get(&p.queue))
                            .map(|q| q.groups.group_pending_count(gsym))
                            .unwrap_or(0)
                    });
                    if let Some(max_sz) = p.group_max_size
                        && cur >= max_sz
                    {
                        return Err(XQueueError::GroupMaxSizeExceeded(format!(
                            "Group has reached its maximum size of {max_sz}"
                        )));
                    }
                    group_counts.insert((p.queue.clone(), gsym), cur + 1);
                }
            }

            if !completion_pins.is_empty() {
                let mut dep_c = self.dep_completions.write();
                for p in completion_pins {
                    dep_c.pin(p);
                }
            }
        }

        let admitted_count = prepared.len();
        let total_jobs = admitted_count + dedup_snapshots.len();
        out.reserve(128 + total_jobs * 640);
        write_flow_reply_header(out, total_jobs, req_id);

        let mut notify_queues: AHashMap<String, usize> = AHashMap::new();
        let mut per_q: AHashMap<String, Vec<CompactEvent>> = AHashMap::new();

        for p in prepared {
            let PreparedEncodedFlowNode { sidx, queue: qname, rec, unmet, .. } = p;
            let _ = encode_job_record_into(out, &rec, &qname, &self.interner);

            let id = rec.id.clone();
            let qid = rec.queue;
            let name_id = rec.name;
            let gsym = rec.group_sym_opt();
            let is_waiting_children = rec.state == JobState::WaitingChildren;
            let has_unmet = !unmet.is_empty();
            let ready = !has_unmet && rec.run_at <= now;
            let (custom_id, parent_id, dedup_key, dedup_ttl) = match rec.extras.as_deref() {
                Some(ex) => (
                    ex.custom_id.as_deref().map(str::to_string),
                    ex.parent_id.clone(),
                    ex.unique_key
                        .as_deref()
                        .or(ex.debounce_id.as_deref())
                        .map(str::to_string),
                    ex.deduplication_ttl.or(ex.debounce_ttl),
                ),
                None => (None, None, None, None),
            };

            let (_, shard) = locked_shards
                .iter_mut()
                .find(|(i, _)| *i == sidx)
                .expect("shard locked");
            let q = shard.get_or_create(&qname, qid);
            if let Some(dk) = dedup_key {
                q.unique_keys.register(dk, id.clone(), dedup_ttl, now);
            }
            let slot = q.slab.insert(rec);
            q.enqueue_slot(slot, now, has_unmet, false);
            for dep in &unmet {
                if shard
                    .reverse_deps
                    .entry(dep.clone())
                    .or_default()
                    .insert((qname.clone(), id.clone()))
                {
                    self.reverse_dep_edges
                        .fetch_add(1, std::sync::atomic::Ordering::Release);
                }
            }
            let loc = if has_unmet {
                JobLocation::waiting_deps(sidx, qid, slot)
            } else {
                JobLocation::queue(sidx, qid, slot)
            };
            self.job_index.insert(id.clone(), loc);
            self.removed_results.lock().remove(&id);
            if let Some(cid) = custom_id {
                self.custom_id_map.write().insert(cid, id.clone());
            }
            if let Some(pid) = parent_id {
                self.parent_children_map
                    .write()
                    .entry(pid)
                    .or_default()
                    .push((id.clone(), qname.clone()));
            }
            if ready {
                *notify_queues.entry(qname.clone()).or_insert(0) += 1;
            }
            let list = per_q.entry(qname).or_default();
            list.push(CompactEvent {
                event_type: EventType::Pushed,
                timestamp: now,
                seq: 0,
                job_id: id.clone(),
                name_id: Some(name_id),
                group_sym: gsym,
            });
            if is_waiting_children {
                list.push(CompactEvent {
                    event_type: EventType::WaitingChildren,
                    timestamp: now,
                    seq: 0,
                    job_id: id,
                    name_id: None,
                    group_sym: gsym,
                });
            }
        }

        drop(locked_shards);

        for snap in &dedup_snapshots {
            let _ = encode_job_into(out, snap, false);
        }
        write_flow_reply_tail(out, req_id);

        for ev in dedup_events {
            self.emit_rich_event(JobEvent {
                event_type: EventType::Duplicated.as_str().to_string(),
                queue: ev.queue,
                job_id: ev.existing_id.to_string_owned(),
                timestamp: now,
                deduplication_id: Some(ev.dedup_id),
                deduplicated_job_id: Some(ev.incoming_id.to_string_owned()),
                ..Default::default()
            });
        }
        if admitted_count > 0 {
            self.throughput.inc_push(admitted_count as u64);
            for (qname, evs) in per_q {
                self.emit_compact_batch(&qname, evs);
            }
            for (qname, cnt) in notify_queues {
                self.waiters.notify(&qname, cnt);
            }
        }
        Ok(())
    }
}

#[inline]
fn write_flow_reply_header(out: &mut Vec<u8>, total_jobs: usize, req_id: Option<&str>) {
    let fields = if req_id.is_some() { 3 } else { 2 };
    let _ = rmp::encode::write_map_len(out, fields);
    let _ = rmp::encode::write_str(out, "ok");
    let _ = rmp::encode::write_bool(out, true);
    let _ = rmp::encode::write_str(out, "data");
    let _ = rmp::encode::write_map_len(out, 1);
    let _ = rmp::encode::write_str(out, "jobs");
    let _ = rmp::encode::write_array_len(out, total_jobs as u32);
}

#[inline]
fn write_flow_reply_tail(out: &mut Vec<u8>, req_id: Option<&str>) {
    if let Some(rid) = req_id {
        let _ = rmp::encode::write_str(out, "reqId");
        let _ = rmp::encode::write_str(out, rid);
    }
}
