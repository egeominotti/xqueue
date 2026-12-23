//! Zero-copy `PULLB` wire encoder: encodes claimed `&JobRecord`s directly into a framed
//! MessagePack reply before moving each record into `ProcessingShard`, eliminating
//! `JobRecord::to_job_view`, `data_msgpack` cloning, and per-event `JobEvent` Strings.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::ActiveJobEntry;
use std::sync::atomic::Ordering;
use xqueue_core::codec::encode_job_record_into;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    CompactJobId, DEFAULT_LOCK_TTL_MS, EventType, GroupSym, JobLocation, JobLock, JobRecord,
    MAX_FRAME_SIZE, MAX_PULLB_COUNT, PullOptions, QueueId, SlotKey, generate_uuid_v7_string,
    now_ms,
};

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
                    queue,
                    sidx,
                    qid,
                    &opts,
                    now,
                    has_owner,
                    req_id,
                    is_persistent,
                    claimed,
                    out,
                )
            });

        if let Some(requested) = summary.frame_too_large {
            return Some(Err(XQueueError::FrameTooLarge {
                requested,
                max: MAX_FRAME_SIZE,
            }));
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
            self.pull_latency
                .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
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

        let mut fields = 2u32;
        if has_owner {
            fields += 1;
        }
        if req_id.is_some() {
            fields += 1;
        }
        let _ = rmp::encode::write_map_len(out, fields);
        let _ = rmp::encode::write_str(out, "ok");
        let _ = rmp::encode::write_bool(out, true);
        let _ = rmp::encode::write_str(out, "jobs");
        let _ = rmp::encode::write_array_len(out, count as u32);

        let lock_ttl = opts
            .lock_ttl_ms
            .filter(|&t| t > 0)
            .unwrap_or(self.config.default_lock_ttl_ms.max(DEFAULT_LOCK_TTL_MS));
        let client_id_owned = if opts.detach {
            None
        } else {
            opts.client_id.clone()
        };

        let mut tokens: Vec<Option<String>> = if has_owner {
            Vec::with_capacity(count)
        } else {
            Vec::new()
        };
        let mut active_updates = if is_persistent {
            Vec::with_capacity(count)
        } else {
            Vec::new()
        };
        let mut events = Vec::with_capacity(count);

        for (rec, gsym_opt) in claimed_records {
            let _ = encode_job_record_into(out, &rec, queue, &self.interner);

            let id = rec.id.clone();
            let pidx = self.proc_shard_idx(&id);
            if is_persistent {
                let started_at = rec.started_at().unwrap_or(now);
                let pb = rec
                    .extras
                    .as_deref()
                    .and_then(|e| e.processed_by.as_deref().map(str::to_string));
                let att = rec.extras.as_deref().map(|e| e.attempts_started).unwrap_or(1);
                active_updates.push((id.clone(), started_at, pb, att));
            }
            let (lock, token) = if let Some(ref owner) = opts.owner {
                let tok = generate_uuid_v7_string();
                let lk = JobLock {
                    job_id: id.clone(),
                    token: tok.clone(),
                    owner: owner.clone(),
                    created_at: now,
                    expires_at: now.saturating_add(lock_ttl),
                    last_renewal_at: now,
                    renewal_count: 0,
                    ttl: lock_ttl,
                };
                (Some(lk), Some(tok))
            } else {
                (None, None)
            };
            if has_owner {
                tokens.push(token);
            }

            let deliv_gen = {
                let mut pshard = self.processing_shards[pidx].write();
                if let Some(prev) = pshard.active.remove(&id)
                    && let Some(prev_lk) = prev.lock
                {
                    pshard.stale_active_tokens.insert(id.clone(), prev_lk.token);
                }
                let g = pshard.alloc_gen();
                pshard.active.insert(
                    id.clone(),
                    ActiveJobEntry {
                        record: rec,
                        queue_name: queue.to_string(),
                        lock,
                        delivery_gen: g,
                        client_id: client_id_owned.clone(),
                        group_sym: gsym_opt,
                    },
                );
                g
            };

            self.job_index.insert(
                id.clone(),
                JobLocation::processing(sidx, qid, SlotKey::NONE, deliv_gen),
            );
            if let Some(ref cid) = client_id_owned {
                self.client_jobs
                    .write()
                    .entry(cid.clone())
                    .or_default()
                    .insert(id.clone());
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

        if has_owner {
            let _ = rmp::encode::write_str(out, "tokens");
            let _ = rmp::encode::write_array_len(out, tokens.len() as u32);
            for tok in &tokens {
                match tok {
                    Some(s) => {
                        let _ = rmp::encode::write_str(out, s);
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
