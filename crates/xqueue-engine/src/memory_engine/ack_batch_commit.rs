//! Batched commit phase for `ACKB` supporting both in-memory and SQLite persistent modes,
//! optional per-job `result_msgpack` payloads, lazy `CompactEvent` JSON materialization,
//! and single-transaction `mark_completed_batch` + `record_metric_bucket_n`.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::ActiveJobEntry;
use ahash::AHashMap;
use std::sync::atomic::Ordering;
use xqueue_core::error::XResult;
use xqueue_core::{CompactJobId, CompactStr, EventType, JobFlags, JobLocation, JobRecord};

pub(super) struct PendingAckItem {
    pub(super) entry: ActiveJobEntry,
    pub(super) result: Option<Box<[u8]>>,
}

impl ShardedMemoryEngine {
    pub(super) fn commit_plain_ack_batch(
        &self,
        pending: &mut Vec<PendingAckItem>,
        now: i64,
    ) -> XResult<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let items = std::mem::take(pending);
        let total = items.len() as u64;
        let is_persistent = self.persistence.is_persistent();
        let any_rev_deps = self.reverse_dep_edges.load(Ordering::Acquire) > 0;

        // Persistence-before-RAM boundary: commit ALL completed rows in 1 SQLite transaction!
        if is_persistent {
            let mut persist_items = Vec::with_capacity(items.len());
            for item in &items {
                let id = &item.entry.record.id;
                let remove_imm = item.entry.record.flags.has(JobFlags::REMOVE_ON_COMPLETE);
                let has_dep = any_rev_deps && self.any_shard_has_dependents(id);
                persist_items.push((
                    id.clone(),
                    item.entry.queue_name.as_str().to_string(),
                    now,
                    item.result.clone(),
                    remove_imm,
                    has_dep,
                ));
            }
            if let Err(err) = self.persistence.mark_completed_batch(&persist_items) {
                for item in items {
                    let id = item.entry.record.id.clone();
                    let pidx = self.proc_shard_idx(&id);
                    self.processing_shards[pidx].write().active.insert(id, item.entry);
                }
                return Err(err);
            }
        }

        let has_streams = !self.streams.is_empty();
        let has_wait_jobs = !self.wait_job_notifiers.is_empty();

        // Fast single-queue grouping: avoid AHashMap + N queue_name clones in the 99.9% case!
        let all_same_queue = items
            .first()
            .is_some_and(|first| items.iter().all(|i| i.entry.queue_name == first.entry.queue_name));
        let groups: Vec<(CompactStr, Vec<PendingAckItem>)> = if all_same_queue {
            let q = items[0].entry.queue_name.clone();
            vec![(q, items)]
        } else {
            let mut by_queue: AHashMap<CompactStr, Vec<PendingAckItem>> = AHashMap::new();
            for item in items {
                by_queue
                    .entry(item.entry.queue_name.clone())
                    .or_default()
                    .push(item);
            }
            by_queue.into_iter().collect()
        };

        let mut client_removals: Vec<(CompactStr, CompactJobId)> = Vec::new();
        let mut dep_ids: Vec<CompactJobId> = Vec::with_capacity(total as usize);
        let mut kept_ids: Vec<CompactJobId> = Vec::with_capacity(total as usize);
        let mut kept_recs: Vec<(CompactJobId, JobRecord)> = Vec::with_capacity(total as usize);
        let mut kept_results: Vec<(CompactJobId, Box<[u8]>)> = Vec::new();
        let mut dep_results: Vec<(CompactJobId, Box<[u8]>)> = Vec::new();
        let mut removed_items: Vec<(CompactJobId, Option<Box<[u8]>>)> = Vec::new();
        let mut stream_closes: Vec<(CompactJobId, Option<Box<[u8]>>)> = Vec::new();
        let minute = now / 60_000;

        for (queue, q_items) in groups {
            let sidx = self.queue_shard_idx(&queue);
            let qid = self.interner.intern_queue(&queue);
            let q_len = q_items.len();
            let mut completed_events = Vec::with_capacity(q_len);

            {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(&queue, qid);
                let mut local_jidx = self.job_index.shard_write(sidx);
                for PendingAckItem { mut entry, result } in q_items {
                    let id = entry.record.id.clone();
                    q.concurrency.release(&id);
                    if let Some(gsym) = entry.group_sym {
                        q.group_limiters.release_slot(gsym, &id);
                        q.active_group_holders.remove(&id);
                    }
                    let remove_imm = entry.record.flags.has(JobFlags::REMOVE_ON_COMPLETE);
                    let has_parent = entry
                        .record
                        .extras
                        .as_deref()
                        .is_some_and(|e| e.parent_id.is_some());
                    if let Some(cid) = entry.client_id {
                        client_removals.push((cid, id.clone()));
                    }
                    dep_ids.push(id.clone());
                    let ev_data = result.clone();
                    if has_streams {
                        stream_closes.push((id.clone(), result.clone()));
                    }
                    if remove_imm {
                        if let Some(ref res) = result {
                            dep_results.push((id.clone(), res.clone()));
                        }
                        removed_items.push((id.clone(), result));
                    } else {
                        q.completed_count += 1;
                        entry.record.mark_completed_inline(now, &self.interner);
                        if self.job_index.shard_idx(&id) == sidx {
                            local_jidx.insert(id.clone(), JobLocation::completed(sidx, qid));
                        } else {
                            drop(local_jidx);
                            self.job_index
                                .insert(id.clone(), JobLocation::completed(sidx, qid));
                            local_jidx = self.job_index.shard_write(sidx);
                        }
                        if let Some(res) = result {
                            if has_parent || any_rev_deps {
                                dep_results.push((id.clone(), res.clone()));
                            }
                            kept_results.push((id.clone(), res));
                        }
                        kept_ids.push(id.clone());
                        kept_recs.push((id.clone(), entry.record));
                    }
                    completed_events.push(CompactEvent {
                        event_type: EventType::Completed,
                        timestamp: now,
                        seq: 0,
                        job_id: id,
                        name_id: None,
                        group_sym: entry.group_sym,
                        data_msgpack: ev_data,
                    });
                }
            }

            if is_persistent {
                let _ = self.persistence.record_metric_bucket_n(
                    &queue,
                    "completed",
                    minute,
                    now,
                    q_len as u64,
                );
            }
            self.events
                .record_completed_metric_n(&queue, now, q_len as u64);
            self.emit_compact_batch(&queue, completed_events);
            self.waiters.notify(&queue, q_len);
        }

        if !client_removals.is_empty() {
            self.client_jobs.remove_batch(client_removals);
        }
        {
            let mut dc = self.dep_completions.write();
            dc.reserve(dep_ids.len());
            for id in &dep_ids {
                dc.mark_completed(id.clone(), any_rev_deps);
            }
        }
        if !dep_results.is_empty() {
            let mut dr = self.dependency_results.write();
            for (id, res) in dep_results {
                dr.insert(id, res);
            }
        }
        if !kept_results.is_empty() {
            let mut jr = self.job_results.write();
            for (id, res) in kept_results {
                jr.insert(id, res);
            }
        }
        let mut evicted_completed = Vec::new();
        if !kept_ids.is_empty() {
            let mut cj = self.completed_jobs.write();
            cj.reserve(kept_ids.len());
            for id in kept_ids {
                cj.insert_into(id, &mut evicted_completed);
            }
        }
        if !evicted_completed.is_empty() {
            self.evict_completed_metadata(&evicted_completed);
        }
        if !kept_recs.is_empty() {
            let mut snaps = self.completed_job_snapshots.write();
            snaps.reserve(kept_recs.len());
            for (id, rec) in kept_recs {
                snaps.insert(id, rec);
            }
        }
        if !removed_items.is_empty() {
            let mut rr = self.removed_results.lock();
            for (id, res) in &removed_items {
                rr.record(id.clone(), res.clone(), now);
            }
            drop(rr);
            let mut cj = self.completed_jobs.write();
            let mut snaps = self.completed_job_snapshots.write();
            let mut res_map = self.job_results.write();
            for (id, _) in removed_items {
                self.job_index.remove(&id);
                cj.remove(&id);
                snaps.remove(&id);
                res_map.remove(&id);
            }
        }
        if has_streams {
            for (id, res_opt) in stream_closes {
                let rj = res_opt
                    .as_deref()
                    .map(xqueue_core::codec::msgpack_bytes_to_json);
                self.streams
                    .close_stream(&id.to_string_owned(), "completed", rj, None);
            }
        }
        if has_wait_jobs {
            for id in &dep_ids {
                self.notify_wait_job(id);
            }
        }
        if any_rev_deps {
            self.resolve_dependents_batch(&dep_ids, now);
        }
        self.throughput.inc_complete(total);
        Ok(())
    }
}
