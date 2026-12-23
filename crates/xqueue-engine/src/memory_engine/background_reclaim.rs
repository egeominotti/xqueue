//! Stalled/expired job reclamation and periodic maintenance sweeps (DLQ, unique keys, workers, Relay).

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::{
    CompactJobId, EventType, FlowFailureMode, FlowFailureRecord, JobLocation, JobLocationKind,
    JobRecord, JobState, now_ms,
};

impl ShardedMemoryEngine {
    pub(crate) async fn reclaim_stalled_or_expired_job(
        &self,
        id: &CompactJobId,
        qname: &str,
        token: Option<&str>,
        now: i64,
    ) {
        let pshard_idx = self.proc_shard_idx(id);
        let entry = {
            let mut pshard = self.processing_shards[pshard_idx].write();
            let Some(e) = pshard.active.remove(id) else {
                return;
            };
            if let Some(tok) = token {
                pshard.stall_retry_tokens.insert(id.clone(), tok.to_string());
                pshard.stale_active_tokens.insert(id.clone(), tok.to_string());
            }
            e
        };

        let sidx = self.queue_shard_idx(qname);
        let qid = self.interner.intern_queue(qname);

        // Release concurrency & group slots
        {
            let mut shard = self.shards[sidx].write();
            if let Some(q) = shard.queues.get_mut(qname) {
                q.concurrency.release(id);
                if let Some(gsym) = entry.group_sym {
                    q.group_limiters.release_slot(gsym, id);
                    q.active_group_holders.remove(id);
                }
            }
        }
        if let Some(ref cid) = entry.client_id
            && let Some(set) = self.client_jobs.write().get_mut(cid.as_str())
        {
            set.remove(id);
        }

        // Prevent-overlap cron jobs are discarded rather than requeued!
        let is_cron_overlap = entry
            .record
            .extras
            .as_deref()
            .and_then(|e| e.cron_name.as_deref())
            .is_some()
            && entry
                .record
                .extras
                .as_deref()
                .and_then(|e| e.unique_key.as_deref())
                .is_some_and(|u| u.starts_with("cron:"));
        if is_cron_overlap {
            self.job_index.remove(id);
            let _ = self.persistence.delete_job(id, None);
            self.emit_event(EventType::Stalled, qname, id, None, None, None, None);
            return;
        }

        let mut rec = entry.record;
        rec.stall_count = rec.stall_count.saturating_add(1);
        rec.attempts = rec.attempts.saturating_add(1);
        if let Some(ex) = rec.extras.as_mut() {
            ex.started_at = None;
        }

        let max_stalls = self.shards[sidx]
            .read()
            .queues
            .get(qname)
            .map(|q| q.stall_config.max_stalls)
            .unwrap_or(3);
        let exceeded = (rec.attempts as u32) >= rec.max_attempts_u32()
            || (max_stalls > 0 && (rec.stall_count as u32) >= max_stalls);

        self.emit_event(EventType::Stalled, qname, id, None, None, None, None);

        if exceeded {
            let job_view = rec.to_job_view(&self.interner);
            let dlq_entry = xqueue_core::dlq::build_dlq_entry(
                job_view.clone(),
                xqueue_core::FailureReason::Stalled,
                Some("Job stalled and exceeded max stalls/attempts".to_string()),
                now,
                vec![],
            );
            let ff = job_view.parent_id.as_ref().and_then(|pid| {
                FlowFailureMode::from_flags(
                    job_view.fail_parent_on_failure,
                    job_view.continue_parent_on_failure,
                    job_view.ignore_dependency_on_failure,
                    job_view.remove_dependency_on_failure,
                )
                .map(|mode| FlowFailureRecord {
                    parent_id: pid.clone(),
                    child_id: job_view.id.clone(),
                    child_queue: qname.to_string(),
                    mode,
                    error: "Job stalled".to_string(),
                    created_at: now,
                })
            });
            let _ = self.persistence.commit_failed_job(
                id,
                qname,
                Some(&dlq_entry),
                ff.as_ref(),
            );
            let evicted_dlq = {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(qname, qid);
                if let Some(uk) = job_view.unique_key.as_deref() {
                    q.unique_keys.release_if_owner(uk, id);
                }
                q.dlq.push(dlq_entry)
            };
            if let Some(ev_id) = evicted_dlq {
                self.job_index.remove_if_kind(&ev_id, JobLocationKind::Dlq);
                let _ = self.persistence.delete_dlq_entry(qname, &ev_id);
            }
            self.job_index.insert(id.clone(), JobLocation::dlq(sidx, qid));
            self.streams.close_stream(
                &id.to_string_owned(),
                "failed",
                None,
                Some("Job stalled".to_string()),
            );
            self.notify_wait_job(id);
            if let Some(f) = ff {
                self.apply_flow_failure_sync(f, now);
            }
        } else {
            let delay = xqueue_core::calculate_backoff(
                rec.backoff_f64(),
                rec.extras.as_deref().and_then(|e| e.backoff_config.as_ref()),
                rec.attempts as u32,
            );
            rec.run_at = if delay > 0 {
                now.saturating_add(delay)
            } else {
                rec.run_at.min(now)
            };
            let job_view = rec.to_job_view(&self.interner);
            let _ = self.persistence.update_for_retry(&job_view);
            let slot = {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(qname, qid);
                let slot = q.slab.insert(rec);
                q.enqueue_slot(slot, now, false, false);
                slot
            };
            self.streams.reopen_stream(&id.to_string_owned());
            self.job_index
                .insert(id.clone(), JobLocation::queue(sidx, qid, slot));
            if delay == 0 {
                self.waiters.notify(qname, 1);
            }
        }
    }

    /// Periodic maintenance: DLQ auto-retry/purge, unique-key pruning, worker cleanup, removedResults expiry, closed streams TTL, Relay sweep.
    pub async fn tick_maintenance(&self) {
        let now = now_ms();
        self.workers.cleanup_stale();
        self.removed_results.lock().evict_expired(now);
        self.streams.prune_expired(now);

        // Sweep expired Relay nodes across all namespaces
        for ns in self.relay.get_namespaces() {
            let _ = self.relay.sweep_nodes(&ns);
        }

        // DLQ auto-retry & expiry purge + unique-key expiry pruning across shards
        let mut wake_queues: Vec<(String, usize)> = Vec::new();
        for (sidx, shard_lock) in self.shards.iter().enumerate() {
            let mut shard = shard_lock.write();
            for (qname, q) in &mut shard.queues {
                q.unique_keys.prune_expired(now);
                let purged = q.dlq.purge_expired(now);
                for pid in purged {
                    self.job_index.remove(&pid);
                    let _ = self.persistence.delete_dlq_entry(qname, &pid);
                }
                let due_retries = q.dlq.take_due_auto_retries(now);
                let retry_count = due_retries.len();
                for entry in due_retries {
                    let mut job = entry.job;
                    job.attempts = 0;
                    job.started_at = None;
                    job.run_at = now;
                    job.state = Some(JobState::Waiting);
                    let id = job.id.clone();
                    let _ = self.persistence.delete_dlq_entry(qname, &id);
                    let _ = self.persistence.insert_job(&job, true, None);
                    let rec = JobRecord::from_job(job, &self.interner);
                    let slot = q.slab.insert(rec);
                    q.enqueue_slot(slot, now, false, false);
                    self.job_index
                        .insert(id, JobLocation::queue(sidx, q.id, slot));
                }
                if retry_count > 0 {
                    wake_queues.push((qname.clone(), retry_count));
                }
            }
        }
        for (qname, n) in wake_queues {
            self.waiters.notify(&qname, n);
        }
    }
}
