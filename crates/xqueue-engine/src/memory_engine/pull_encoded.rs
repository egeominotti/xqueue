//! Zero-copy `PULLB` wire encoder: encodes claimed `&JobRecord`s directly into a framed
//! MessagePack reply before moving each record into `ProcessingShard`, eliminating
//! `JobRecord::to_job_view`, `data_msgpack` cloning, and per-event `JobEvent` Strings.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::{ActiveJobEntry, ProcessingShard};
use std::sync::atomic::Ordering;
use xqueue_core::codec::encode_job_record_with_hints_into;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::slab::UNLINKED;
use xqueue_core::{
    CompactJobId, CompactStr, DEFAULT_LOCK_TTL_MS, EventType, GroupSym, JobLocation, JobLock,
    JobRecord, MAX_FRAME_SIZE, MAX_PULLB_COUNT, NameId, PullOptions, QueueId, SlotKey,
    generate_job_id_from_ts_seq, generate_uuid_v7_batch_u128, now_ms,
};

#[inline]
fn insert_active_entry(
    pshard: &mut ProcessingShard,
    id: &CompactJobId,
    mut entry: ActiveJobEntry,
) -> u32 {
    if let Some(prev) = pshard.active.remove(id)
        && let Some(prev_lk) = prev.lock
    {
        pshard.stale_active_tokens.insert(id.clone(), prev_lk.token);
    }
    let g = pshard.alloc_gen();
    entry.delivery_gen = g;
    pshard.active.insert(id.clone(), entry);
    g
}

struct EncodedClaimSummary {
    count: usize,
    frame_too_large: Option<usize>,
    active_updates: Vec<(CompactJobId, i64, Option<String>, u32)>,
    events: Vec<CompactEvent>,
}

impl ShardedMemoryEngine {
    /// Synchronous non-blocking `PULLB` (`timeout_ms == 0`) directly encoding a 4-byte BE
    /// length-prefixed MessagePack frame `{ ok: true, jobs: [...], (tokens: [...]), (reqId: ...) }`
    /// into `out` with zero `Job` struct materialization.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_pull_batch_encoded_sync_impl(
        &self,
        queue: &str,
        count: usize,
        opts: PullOptions,
        has_owner: bool,
        req_id: Option<&str>,
        out: &mut Vec<u8>,
    ) -> Option<XResult<()>> {
        if opts.timeout_ms > 0
            || self.is_draining()
            || self.has_deferred_failure.load(Ordering::Acquire)
            || !opts.tags.is_empty()
            || opts.worker_name.is_some()
        {
            return None;
        }
        let t0 = std::time::Instant::now();
        if let Err(e) = xqueue_core::validation::validate_queue_name(queue) {
            return Some(Err(e));
        }
        if count == 0 || count > MAX_PULLB_COUNT {
            return Some(Err(XQueueError::validation(format!(
                "PULLB count must be in 1..={MAX_PULLB_COUNT}"
            ))));
        }
        let now = now_ms();
        let is_persistent = self.persistence.is_persistent();

        let (summary, _) =
            self.try_claim_batch_with(queue, count, &opts, &[], now, |sidx, qid, claimed| {
                self.publish_and_encode_claimed(
                    queue, sidx, qid, &opts, now, has_owner, req_id, is_persistent, claimed, out,
                )
            });

        if let Some(requested) = summary.frame_too_large {
            return Some(Err(XQueueError::FrameTooLarge { requested, max: MAX_FRAME_SIZE }));
        }
        if summary.count > 0 {
            if is_persistent && !summary.active_updates.is_empty() {
                if summary.active_updates.len() == 1 {
                    let (ref id, st, ref pb, att) = summary.active_updates[0];
                    let _ = self.persistence.mark_active(id, st, pb.as_deref(), att);
                } else {
                    let _ = self.persistence.mark_active_batch(&summary.active_updates);
                }
            }
            self.emit_compact_batch(queue, summary.events);
            self.throughput.inc_pull(summary.count as u64);
            self.pull_latency.observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        }
        Some(Ok(()))
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_and_encode_claimed(
        &self,
        queue: &str,
        sidx: usize,
        qid: QueueId,
        opts: &PullOptions,
        now: i64,
        has_owner: bool,
        req_id: Option<&str>,
        is_persistent: bool,
        claimed_records: Vec<(JobRecord, Option<GroupSym>)>,
        out: &mut Vec<u8>,
    ) -> EncodedClaimSummary {
        let count = claimed_records.len();
        out.reserve(64 + count * 224);
        let frame_start = out.len();
        out.extend_from_slice(&[0u8; 4]);

        let fields = 2u32 + u32::from(has_owner) + u32::from(req_id.is_some());
        let _ = rmp::encode::write_map_len(out, fields);
        let _ = rmp::encode::write_str(out, "ok");
        let _ = rmp::encode::write_bool(out, true);
        let _ = rmp::encode::write_str(out, "jobs");
        let _ = rmp::encode::write_array_len(out, count as u32);

        let lock_ttl = opts
            .lock_ttl_ms
            .filter(|&t| t > 0)
            .unwrap_or(self.config.default_lock_ttl_ms.max(DEFAULT_LOCK_TTL_MS));
        let client_id_compact = (!opts.detach)
            .then(|| opts.client_id.as_deref().map(CompactStr::from_str_slice))
            .flatten();
        let queue_compact = CompactStr::from_str_slice(queue);

        let mut tokens: Vec<Option<CompactJobId>> =
            if has_owner { Vec::with_capacity(count) } else { Vec::new() };
        let mut active_updates =
            if is_persistent { Vec::with_capacity(count) } else { Vec::new() };
        let mut events = Vec::with_capacity(count);
        let mut tracked_ids =
            if client_id_compact.is_some() { Vec::with_capacity(count) } else { Vec::new() };

        let owner_compact = opts.owner.as_deref().map(CompactStr::from_str_slice);
        let tok_batch = (owner_compact.is_some() && count > 0)
            .then(|| generate_uuid_v7_batch_u128(count, now));
        // Resolve worker & job name symbols once per batch (eliminates ~100 RwLock reads/PULLB 50).
        let worker_sym_hint: Option<(u32, String)> = claimed_records
            .first()
            .filter(|(r, _)| r.processed_by_sym != UNLINKED)
            .and_then(|(r, _)| {
                self.interner
                    .resolve(r.processed_by_sym)
                    .map(|s| (r.processed_by_sym, s))
            });
        let worker_hint_ref = worker_sym_hint.as_ref().map(|(s, n)| (*s, n.as_str()));
        let mut name_cache: Option<(NameId, String)> = None;
        // Co-located fast path: hold `processing_shards[sidx]` + `job_index[sidx]` ONCE
        // for all shard-pinned UUIDv7 jobs (99.99% of jobs). Lock order: shards -> proc -> job_index.
        let mut local_pshard = (count > 0).then(|| self.processing_shards[sidx].write());
        let mut local_jidx = (count > 0).then(|| self.job_index.shard_write(sidx));

        for (idx, (rec, gsym_opt)) in claimed_records.into_iter().enumerate() {
            if name_cache.as_ref().is_none_or(|(nid, _)| *nid != rec.name) {
                let s = self
                    .interner
                    .resolve(rec.name.0)
                    .unwrap_or_else(|| "default".to_string());
                name_cache = Some((rec.name, s));
            }
            let nh = name_cache.as_ref().map(|(nid, s)| (*nid, s.as_str()));
            let _ = encode_job_record_with_hints_into(
                out,
                &rec,
                queue,
                &self.interner,
                nh,
                worker_hint_ref,
            );

            let id = rec.id.clone();
            let pidx = self.proc_shard_idx(&id);
            if is_persistent {
                let started_at = rec.started_at().unwrap_or(now);
                let pb = rec.resolved_processed_by(&self.interner).map(CompactStr::into_string);
                let att = rec.attempts_started_u32().max(1);
                active_updates.push((id.clone(), started_at, pb, att));
            }
            let (lock, tok_id_opt) = if let Some(ref owner_c) = owner_compact {
                let (ts, seq) = tok_batch.unwrap();
                let tok_id = generate_job_id_from_ts_seq(ts, seq, idx, sidx);
                let lk = JobLock {
                    job_id: id.clone(),
                    token: tok_id.clone(),
                    owner: owner_c.clone(),
                    created_at: now,
                    expires_at: now.saturating_add(lock_ttl),
                    last_renewal_at: now,
                    renewal_count: 0,
                    ttl: lock_ttl,
                };
                (Some(lk), Some(tok_id))
            } else {
                (None, None)
            };
            if has_owner {
                tokens.push(tok_id_opt);
            }

            let entry = ActiveJobEntry {
                record: rec,
                queue_name: queue_compact.clone(),
                lock,
                delivery_gen: 0,
                client_id: client_id_compact.clone(),
                group_sym: gsym_opt,
            };
            if pidx == sidx {
                let g = insert_active_entry(local_pshard.as_mut().unwrap(), &id, entry);
                local_jidx
                    .as_mut()
                    .unwrap()
                    .insert(id.clone(), JobLocation::processing(sidx, qid, SlotKey::NONE, g));
            } else {
                drop(local_jidx.take());
                drop(local_pshard.take());
                let g = {
                    let mut pshard = self.processing_shards[pidx].write();
                    insert_active_entry(&mut pshard, &id, entry)
                };
                self.job_index
                    .insert(id.clone(), JobLocation::processing(sidx, qid, SlotKey::NONE, g));
                local_pshard = Some(self.processing_shards[sidx].write());
                local_jidx = Some(self.job_index.shard_write(sidx));
            }

            if client_id_compact.is_some() {
                tracked_ids.push(id.clone());
            }
            events.push(CompactEvent {
                event_type: EventType::Pulled,
                timestamp: now,
                seq: 0,
                job_id: id,
                name_id: None,
                group_sym: gsym_opt,
            });
        }
        drop(local_jidx);
        drop(local_pshard);

        // Sharded single-lock per batch (zero global contention across worker connections!)
        if let Some(cid) = client_id_compact
            && !tracked_ids.is_empty()
        {
            self.client_jobs.insert_batch(cid, tracked_ids);
        }

        if has_owner {
            let _ = rmp::encode::write_str(out, "tokens");
            let _ = rmp::encode::write_array_len(out, tokens.len() as u32);
            for tok in &tokens {
                match tok {
                    Some(tid) => {
                        let _ = tid.with_str(|s| rmp::encode::write_str(out, s));
                    }
                    None => {
                        let _ = rmp::encode::write_nil(out);
                    }
                }
            }
        }
        if let Some(rid) = req_id {
            let _ = rmp::encode::write_str(out, "reqId");
            let _ = rmp::encode::write_str(out, rid);
        }

        let payload_len = out.len() - frame_start - 4;
        if payload_len > MAX_FRAME_SIZE {
            out.truncate(frame_start);
            return EncodedClaimSummary {
                count: 0,
                frame_too_large: Some(payload_len),
                active_updates: Vec::new(),
                events: Vec::new(),
            };
        }
        out[frame_start..frame_start + 4].copy_from_slice(&(payload_len as u32).to_be_bytes());

        EncodedClaimSummary {
            count,
            frame_too_large: None,
            active_updates,
            events,
        }
    }
}
