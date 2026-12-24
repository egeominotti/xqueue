//! Single-job ACK transition with lease-generation fencing (`already-finalized`),
//! `KeepJobsPolicy` retention, `RemovedResultsRing`, `keepLastIfActive` successor push,
//! and completion-chained `repeat`.

use crate::memory_engine::ShardedMemoryEngine;
use std::time::Instant;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    CompactJobId, EventType, JobInput, JobLocation, KeepJobsPolicy, TransitionOutcome, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) fn ack_sync(
        &self,
        id: &CompactJobId,
        result_msgpack: Option<Box<[u8]>>,
        token: Option<&str>,
        remove_on_complete_override: Option<KeepJobsPolicy>,
    ) -> XResult<TransitionOutcome> {
        let t0 = Instant::now();
        let now = now_ms();
        let pidx = self.proc_shard_idx(id);

        // Extract active entry & verify lease generation synchronously under processing lock!
        let extracted = {
            let mut pshard = self.processing_shards[pidx].write();
            if let Some(entry) = pshard.active.get(id) {
                if let Some(ref lock) = entry.lock {
                    if let Some(tok) = token {
                        if !lock.token.eq_str(tok) {
                            // Check if token belongs to a retired timeout/stall generation!
                            if pshard
                                .retired_timeout_tokens
                                .peek(id)
                                .is_some_and(|t| t.eq_str(tok))
                                || pshard
                                    .stall_retry_tokens
                                    .peek(id)
                                    .is_some_and(|t| t.eq_str(tok))
                            {
                                return Ok(TransitionOutcome::AlreadyFinalized);
                            }
                            return Err(XQueueError::lock_mismatch("Invalid lock token"));
                        }
                    } else {
                        return Err(XQueueError::lock_mismatch(
                            "Lock token required for leased active job",
                        ));
                    }
                } else if let Some(tok) = token {
                    // Unlocked delivery: reject stale tokens from prior deliveries!
                    if pshard
                        .retired_timeout_tokens
                        .peek(id)
                        .is_some_and(|t| t.eq_str(tok))
                    {
                        return Ok(TransitionOutcome::AlreadyFinalized);
                    }
                    if pshard
                        .stale_active_tokens
                        .peek(id)
                        .is_some_and(|t| t.eq_str(tok))
                    {
                        return Err(XQueueError::lock_mismatch("Stale lock token"));
                    }
                }
                pshard.stalled_candidates.remove(id);
                pshard.active.remove(id)
            } else {
                // Not active — check retired timeout / stall generations!
                let is_retired = match token {
                    Some(tok) => {
                        pshard
                            .retired_timeout_tokens
                            .peek(id)
                            .is_some_and(|t| t.eq_str(tok))
                            || pshard
                                .stall_retry_tokens
                                .peek(id)
                                .is_some_and(|t| t.eq_str(tok))
                    }
                    None => pshard.timed_out_jobs.contains(id),
                };
                if is_retired {
                    return Ok(TransitionOutcome::AlreadyFinalized);
                }
                None
            }
        };

        let Some(entry) = extracted else {
            return Err(XQueueError::domain(
                format!("Job {id} is not active"),
                Some(ErrorCode::JobNotInState),
            ));
        };

        let job_roc = entry.record.remove_on_complete_policy();
        let eff_policy = xqueue_core::resolve_effective_keep_jobs(
            &job_roc,
            remove_on_complete_override.as_ref(),
        );
        let remove_immediately = eff_policy.removes_immediately();

        let any_rev_deps =
            self.reverse_dep_edges.load(std::sync::atomic::Ordering::Acquire) > 0;
        let has_dependents = any_rev_deps && self.any_shard_has_dependents(id);

        // Persist completion BEFORE mutating RAM; restore active entry on storage failure!
        if let Err(err) = self.persistence.mark_completed(
            id,
            &entry.queue_name,
            now,
            result_msgpack.as_deref(),
            remove_immediately,
            has_dependents,
        ) {
            self.processing_shards[pidx]
                .write()
                .active
                .insert(id.clone(), entry);
            return Err(err);
        }

        let queue = entry.queue_name;
        let sidx = self.queue_shard_idx(&queue);
        let qid = self.interner.intern_queue(&queue);
        let mut rec = entry.record;
        let unique_key = rec
            .extras
            .as_deref()
            .and_then(|e| e.unique_key.as_deref().map(str::to_string));
        let repeat_cfg = rec.extras.as_deref().and_then(|e| e.repeat.as_deref().cloned());
        let need_rec = !remove_immediately || repeat_cfg.is_some();
        if need_rec {
            rec.mark_completed_inline(now, &self.interner);
        }
        let repeat_view = repeat_cfg.is_some().then(|| rec.to_job_view(&self.interner));
        let _ = self
            .persistence
            .record_metric_bucket(&queue, "completed", now / 60_000, now);

        // Detach client ownership
        if let Some(ref cid) = entry.client_id {
            self.client_jobs.remove_job(cid.as_str(), id);
        }

        // Release concurrency & group slots, release unique key, capture keepLastIfActive next job
        let dedup_next: Option<JobInput> = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(&queue, qid);
            q.concurrency.release(id);
            if let Some(gsym) = entry.group_sym {
                q.group_limiters.release_slot(gsym, id);
                q.active_group_holders.remove(id);
            }
            if let Some(ref uk) = unique_key {
                q.unique_keys.release_if_owner(uk, id);
            }
            if !remove_immediately {
                q.completed_count += 1;
            }
            q.pending_dedup_next.remove(id).or_else(|| {
                rec.extras
                    .as_deref()
                    .and_then(|e| e.deduplication_next_job.as_deref().cloned())
            })
        };

        // Store completion state & result
        self.dep_completions
            .write()
            .mark_completed(id.clone(), has_dependents);

        let has_parent = rec
            .extras
            .as_deref()
            .is_some_and(|e| e.parent_id.is_some());
        let gsym = rec.group_sym_opt();
        let need_eager_json = !self.streams.is_empty();
        let ev_data_msgpack = result_msgpack.clone();
        let result_json = if need_eager_json {
            result_msgpack
                .as_deref()
                .map(xqueue_core::codec::msgpack_bytes_to_json)
        } else {
            None
        };

        // Retain child completion result for `GetChildrenValues` / `GetResult` on removeOnComplete!
        if (remove_immediately || has_parent || any_rev_deps)
            && let Some(ref res) = result_msgpack
        {
            self.dependency_results
                .write()
                .insert(id.clone(), res.clone());
        }

        if remove_immediately {
            self.removed_results
                .lock()
                .record(id.clone(), result_msgpack, now);
            self.job_index.remove(id);
            self.completed_jobs.write().remove(id);
            self.completed_job_snapshots.write().remove(id);
            self.job_results.write().remove(id);
        } else {
            if let Some(res) = result_msgpack {
                self.job_results.write().insert(id.clone(), res);
            }
            let evicted = self.completed_jobs.write().insert(id.clone());
            self.completed_job_snapshots
                .write()
                .insert(id.clone(), rec);
            self.job_index
                .insert(id.clone(), JobLocation::completed(sidx, qid));
            if !evicted.is_empty() {
                self.evict_completed_metadata(&evicted);
            }
            // Enforce KeepJobsPolicy count/age retention if specified
            self.apply_keep_jobs_completed(&queue, &eff_policy, now);
        }

        // Notify WaitJob & close job stream (only if active streams exist) & emit events/metrics
        if !self.streams.is_empty() {
            self.streams.close_stream(
                &id.to_string_owned(),
                "completed",
                result_json,
                None,
            );
        }
        self.notify_wait_job(id);
        self.throughput.inc_complete(1);
        self.events.record_completed_metric(&queue, now);
        self.emit_compact_one(
            &queue,
            crate::events_compact::CompactEvent {
                event_type: EventType::Completed,
                timestamp: now,
                seq: 0,
                job_id: id.clone(),
                name_id: None,
                group_sym: gsym,
                data_msgpack: ev_data_msgpack,
            },
        );

        // Wake workers in case a concurrency or group slot just opened up!
        self.waiters.notify(&queue, 1);

        // Resolve any waiting dependents across all shards (skip 64 shard locks when 0 deps)!
        if any_rev_deps {
            self.resolve_dependents_of(id, now);
        }

        // Enqueue keepLastIfActive successor if pending
        if let Some(next_inp) = dedup_next {
            let _ = self.push_sync(&queue, next_inp);
        }

        // Schedule repeat successor if `repeat` configured
        if let (Some(rep), Some(rv)) = (repeat_cfg, repeat_view) {
            self.schedule_repeat_successor_sync(&rv, rep, now);
        }

        self.ack_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(TransitionOutcome::Applied)
    }
}
