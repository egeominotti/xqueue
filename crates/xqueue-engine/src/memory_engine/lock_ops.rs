//! Active job lease lock renewal, heartbeats, and disconnected-client job release.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, JobLocation, JobState, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn extend_lock_impl(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        duration_ms: i64,
    ) -> XResult<()> {
        if duration_ms <= 0 {
            return Err(XQueueError::validation("duration must be positive"));
        }
        let now = now_ms();
        let pidx = self.proc_shard_idx(id);
        let mut pshard = self.processing_shards[pidx].write();
        let Some(entry) = pshard.active.get_mut(id) else {
            return Err(XQueueError::lock_mismatch("Lock not found or invalid token"));
        };
        let Some(ref mut lock) = entry.lock else {
            return Err(XQueueError::lock_mismatch("Lock not found or invalid token"));
        };
        let Some(tok) = token else {
            return Err(XQueueError::lock_mismatch("Lock not found or invalid token"));
        };
        if !lock.token.eq_str(tok) {
            return Err(XQueueError::lock_mismatch("Lock not found or invalid token"));
        }
        if now >= lock.expires_at {
            return Err(XQueueError::lock_mismatch("Lock expired"));
        }
        lock.expires_at = now.saturating_add(duration_ms);
        lock.last_renewal_at = now;
        lock.renewal_count = lock.renewal_count.saturating_add(1);
        entry.record.set_last_heartbeat(now);
        pshard.stalled_candidates.remove(id);
        Ok(())
    }

    pub(crate) fn extend_locks_impl(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Vec<String>,
        durations: Vec<i64>,
    ) -> XResult<usize> {
        if ids.len() != tokens.len() || ids.len() != durations.len() {
            return Err(XQueueError::validation(
                "ExtendLocks arrays must have identical length",
            ));
        }
        let mut count = 0usize;
        for ((id, tok), dur) in ids.into_iter().zip(tokens).zip(durations) {
            if self.extend_lock_impl(&id, Some(&tok), dur).is_ok() {
                count += 1;
            }
        }
        Ok(count)
    }

    pub(crate) fn job_heartbeat_impl(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        duration_ms: Option<i64>,
    ) -> XResult<bool> {
        if let Some(d) = duration_ms
            && d < 0
        {
            return Err(XQueueError::validation("duration must be non-negative"));
        }
        let now = now_ms();
        let pidx = self.proc_shard_idx(id);
        let mut pshard = self.processing_shards[pidx].write();
        let Some(entry) = pshard.active.get_mut(id) else {
            return Ok(false);
        };

        // Explicit positive duration: requires valid matching token to renew lock TTL.
        if let Some(d) = duration_ms
            && d > 0
        {
            let Some(tok) = token.filter(|t| !t.is_empty()) else {
                return Ok(false);
            };
            let Some(ref mut lock) = entry.lock else {
                return Ok(false);
            };
            if !lock.token.eq_str(tok) || now >= lock.expires_at {
                return Ok(false);
            }
            lock.expires_at = now.saturating_add(d);
            lock.last_renewal_at = now;
            lock.renewal_count = lock.renewal_count.saturating_add(1);
            entry.record.set_last_heartbeat(now);
            pshard.stalled_candidates.remove(id);
            return Ok(true);
        }

        // `duration_ms == Some(0)`: heartbeat ONLY, NEVER renew lock TTL.
        if duration_ms == Some(0) {
            if let Some(tok) = token {
                if let Some(ref lock) = entry.lock
                    && (tok.is_empty() || !lock.token.eq_str(tok) || now >= lock.expires_at)
                {
                    return Ok(false);
                }
            }
            entry.record.set_last_heartbeat(now);
            pshard.stalled_candidates.remove(id);
            return Ok(true);
        }

        // `duration_ms == None`: with token -> verify & renew lock; without token -> heartbeat ONLY.
        if let Some(tok) = token {
            if tok.is_empty() {
                if entry.lock.is_some() {
                    return Ok(false);
                }
            } else {
                let Some(ref mut lock) = entry.lock else {
                    return Ok(false);
                };
                if !lock.token.eq_str(tok) || now >= lock.expires_at {
                    return Ok(false);
                }
                let rem = lock.expires_at.saturating_sub(now);
                let ext = lock.ttl.max(rem);
                lock.expires_at = now.saturating_add(ext);
                lock.last_renewal_at = now;
                lock.renewal_count = lock.renewal_count.saturating_add(1);
            }
        }
        entry.record.set_last_heartbeat(now);
        pshard.stalled_candidates.remove(id);
        Ok(true)
    }

    /// Batched `JobHeartbeatB` returning `(renewed_count, stale_ids_in_request_order)` (`C24`).
    pub(crate) fn job_heartbeat_batch_impl(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Option<Vec<Option<String>>>,
    ) -> XResult<(usize, Vec<String>)> {
        let mut renewed = 0usize;
        let mut stale = Vec::new();
        let mut tok_iter = tokens.map(|v| v.into_iter());
        for id in ids {
            let tok = tok_iter.as_mut().and_then(|it| it.next()).flatten();
            if self.job_heartbeat_impl(&id, tok.as_deref(), None)? {
                renewed += 1;
            } else {
                stale.push(id.to_string_owned());
            }
        }
        Ok((renewed, stale))
    }

    /// Release jobs owned by a disconnected TCP/WS/SSE client (skipping actively renewed deliveries,
    /// calling `markReleased` without charging an attempt or stall count!).
    pub(crate) fn release_client_jobs_impl(&self, client_id: &str) -> XResult<usize> {
        let Some(ids) = self.client_jobs.remove_client(client_id) else {
            return Ok(0);
        };
        let now = now_ms();
        let mut released = 0usize;
        for id in ids {
            let pidx = self.proc_shard_idx(&id);
            let extracted = {
                let mut pshard = self.processing_shards[pidx].write();
                let should_release = pshard.active.get(&id).is_some_and(|e| {
                    e.client_id.as_deref() == Some(client_id)
                        && e.lock.as_ref().is_none_or(|l| l.renewal_count == 0)
                });
                if should_release {
                    pshard.active.remove(&id)
                } else {
                    None
                }
            };
            let Some(entry) = extracted else { continue };
            let qname = entry.queue_name;
            let sidx = self.queue_shard_idx(&qname);
            let qid = self.interner.intern_queue(&qname);
            let mut rec = entry.record;
            rec.materialize_timeline(&self.interner);
            rec.set_started_at(None);
            rec.run_at = now;
            rec.state = JobState::Waiting;
            let _ = self.persistence.mark_released(&id);
            let slot = {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(&qname, qid);
                q.concurrency.release(&id);
                if let Some(gsym) = entry.group_sym {
                    q.group_limiters.release_slot(gsym, &id);
                    q.active_group_holders.remove(&id);
                }
                let slot = q.slab.insert(rec);
                q.enqueue_slot(slot, now, false, false);
                slot
            };
            self.job_index
                .insert(id, JobLocation::queue(sidx, qid, slot));
            self.waiters.notify(&qname, 1);
            released += 1;
        }
        Ok(released)
    }
}
