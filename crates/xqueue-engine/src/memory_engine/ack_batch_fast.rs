//! Single-lock batched `ACKB` commit path for plain in-memory active jobs without
//! per-job result payloads, `removeOnComplete` overrides, or active reverse dependencies.
//! Collapses ~350 write locks per `ACKB 50` down to ~8 locks while preserving exact
//! lease-fencing, prefix-commit-on-error, and `AlreadyFinalized` semantics.

use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::ActiveJobEntry;
use ahash::AHashMap;
use std::time::Instant;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    BatchAckOutcome, CompactJobId, EventType, Job, JobEvent, JobLocation, JobState,
    JobTimelineEntry, KeepJobsPolicy, TransitionOutcome, now_ms,
};

#[allow(clippy::large_enum_variant)]
enum ExtractStep {
    Plain(ActiveJobEntry),
    Complex,
    AlreadyFinalized,
}

impl ShardedMemoryEngine {
    pub(crate) fn ack_batch_fast_memory(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Option<Vec<Option<String>>>,
    ) -> XResult<BatchAckOutcome> {
        let t0 = Instant::now();
        let now = now_ms();
        let mut outcome = BatchAckOutcome::default();
        let mut tok_iter = tokens.map(IntoIterator::into_iter);
        let mut pending: Vec<ActiveJobEntry> = Vec::with_capacity(ids.len());

        for (idx, id) in ids.into_iter().enumerate() {
            let tok = tok_iter.as_mut().and_then(|it| it.next()).flatten();
            match self.extract_plain_active_for_batch(&id, tok.as_deref()) {
                Ok(ExtractStep::Plain(entry)) => pending.push(entry),
                Ok(ExtractStep::AlreadyFinalized) => {
                    outcome.ignored_ids.push(id.to_string_owned());
                    outcome.ignored_indices.push(idx);
                }
                Ok(ExtractStep::Complex) => {
                    self.commit_plain_ack_batch(&mut pending, now);
                    if let TransitionOutcome::AlreadyFinalized =
                        self.ack_sync(&id, None, tok.as_deref(), None)?
                    {
                        outcome.ignored_ids.push(id.to_string_owned());
                        outcome.ignored_indices.push(idx);
                    }
                }
                Err(e) => {
                    self.commit_plain_ack_batch(&mut pending, now);
                    return Err(e);
                }
            }
        }

        self.commit_plain_ack_batch(&mut pending, now);
        self.ack_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(outcome)
    }

    fn extract_plain_active_for_batch(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
    ) -> XResult<ExtractStep> {
        let pidx = self.proc_shard_idx(id);
        let mut pshard = self.processing_shards[pidx].write();
        if let Some(entry) = pshard.active.get(id) {
            if let Some(ref lock) = entry.lock {
                match token {
                    Some(tok) if lock.token != tok => {
                        if pshard.retired_timeout_tokens.peek(id).is_some_and(|t| t == tok)
                            || pshard.stall_retry_tokens.peek(id).is_some_and(|t| t == tok)
                        {
                            return Ok(ExtractStep::AlreadyFinalized);
                        }
                        return Err(XQueueError::lock_mismatch("Invalid lock token"));
                    }
                    None => {
                        return Err(XQueueError::lock_mismatch(
                            "Lock token required for leased active job",
                        ));
                    }
                    Some(_) => {}
                }
            } else if let Some(tok) = token {
                if pshard.retired_timeout_tokens.peek(id).is_some_and(|t| t == tok) {
                    return Ok(ExtractStep::AlreadyFinalized);
                }
                if pshard.stale_active_tokens.peek(id).is_some_and(|t| t == tok) {
                    return Err(XQueueError::lock_mismatch("Stale lock token"));
                }
            }
            let roc = entry.record.remove_on_complete_policy();
            let is_complex = !matches!(roc, KeepJobsPolicy::Bool(_))
                || entry.record.extras.as_deref().is_some_and(|e| {
                    e.unique_key.is_some()
                        || e.repeat.is_some()
                        || e.deduplication_next_job.is_some()
                });
            if is_complex {
                return Ok(ExtractStep::Complex);
            }
            pshard.stalled_candidates.remove(id);
            return Ok(ExtractStep::Plain(pshard.active.remove(id).unwrap()));
        }
        let is_retired = match token {
            Some(tok) => {
                pshard.retired_timeout_tokens.peek(id).is_some_and(|t| t == tok)
                    || pshard.stall_retry_tokens.peek(id).is_some_and(|t| t == tok)
            }
            None => pshard.timed_out_jobs.contains(id),
        };
        if is_retired {
            return Ok(ExtractStep::AlreadyFinalized);
        }
        Err(XQueueError::domain(
            format!("Job {id} is not active"),
            Some(ErrorCode::JobNotInState),
        ))
    }

    fn commit_plain_ack_batch(&self, pending: &mut Vec<ActiveJobEntry>, now: i64) {
        if pending.is_empty() {
            return;
        }
        let entries = std::mem::take(pending);
        let total = entries.len() as u64;
        let has_streams = !self.streams.is_empty();
        let has_wait_jobs = !self.wait_job_notifiers.is_empty();

        let mut by_queue: AHashMap<String, Vec<ActiveJobEntry>> = AHashMap::new();
        for e in entries {
            by_queue.entry(e.queue_name.clone()).or_default().push(e);
        }

        let mut client_removals: Vec<(String, CompactJobId)> = Vec::new();
        let mut dep_ids: Vec<CompactJobId> = Vec::with_capacity(total as usize);
        let mut kept_ids: Vec<CompactJobId> = Vec::with_capacity(total as usize);
        let mut kept_views: Vec<(CompactJobId, Job)> = Vec::with_capacity(total as usize);
        let mut removed_ids: Vec<CompactJobId> = Vec::new();

        for (queue, q_entries) in by_queue {
            let sidx = self.queue_shard_idx(&queue);
            let qid = self.interner.intern_queue(&queue);
            let q_len = q_entries.len();
            let mut completed_events = Vec::with_capacity(q_len);

            {
                let mut shard = self.shards[sidx].write();
                let q = shard.get_or_create(&queue, qid);
                for mut entry in q_entries {
                    let id = entry.record.id.clone();
                    q.concurrency.release(&id);
                    if let Some(gsym) = entry.group_sym {
                        q.group_limiters.release_slot(gsym, &id);
                        q.active_group_holders.remove(&id);
                    }
                    let remove_imm = entry
                        .record
                        .flags
                        .has(xqueue_core::JobFlags::REMOVE_ON_COMPLETE);
                    let gid = entry
                        .group_sym
                        .and_then(|g| self.interner.resolve(g.0));
                    if let Some(cid) = entry.client_id {
                        client_removals.push((cid, id.clone()));
                    }
                    dep_ids.push(id.clone());
                    if remove_imm {
                        removed_ids.push(id.clone());
                    } else {
                        q.completed_count += 1;
                        entry.record.state = JobState::Completed;
                        entry.record.extras_mut().completed_at = Some(now);
                        entry.record.extras_mut().checkpoint_result_msgpack = None;
                        entry.record.push_timeline(JobTimelineEntry {
                            state: "completed".to_string(),
                            timestamp: now,
                            attempt: Some(entry.record.attempts as u32 + 1),
                            worker: entry
                                .record
                                .extras
                                .as_deref()
                                .and_then(|e| e.processed_by.as_deref().map(str::to_string)),
                            error: None,
                        });
                        let view = entry.record.to_job_view(&self.interner);
                        self.job_index
                            .insert(id.clone(), JobLocation::completed(sidx, qid));
                        kept_ids.push(id.clone());
                        kept_views.push((id.clone(), view));
                    }
                    completed_events.push(JobEvent {
                        event_type: EventType::Completed.as_str().to_string(),
                        queue: queue.clone(),
                        job_id: id.to_string_owned(),
                        timestamp: now,
                        group_id: gid,
                        ..Default::default()
                    });
                }
            }

            self.events
                .record_completed_metric_n(&queue, now, q_len as u64);
            self.emit_batch_rich_events(&queue, completed_events);
            self.waiters.notify(&queue, q_len);
        }

        if !client_removals.is_empty() {
            let mut cj = self.client_jobs.write();
            for (cid, id) in client_removals {
                if let Some(set) = cj.get_mut(&cid) {
                    set.remove(&id);
                }
            }
        }
        {
            let mut dc = self.dep_completions.write();
            for id in &dep_ids {
                dc.mark_completed(id.clone(), false);
            }
        }
        if !kept_ids.is_empty() {
            let mut cj = self.completed_jobs.write();
            for id in kept_ids {
                cj.insert(id);
            }
        }
        if !kept_views.is_empty() {
            let mut snaps = self.completed_job_snapshots.write();
            for (id, view) in kept_views {
                snaps.insert(id, view);
            }
        }
        if !removed_ids.is_empty() {
            let mut rr = self.removed_results.lock();
            for id in &removed_ids {
                rr.record(id.clone(), None, now);
            }
            drop(rr);
            let mut cj = self.completed_jobs.write();
            let mut snaps = self.completed_job_snapshots.write();
            let mut res = self.job_results.write();
            for id in removed_ids {
                self.job_index.remove(&id);
                cj.remove(&id);
                snaps.remove(&id);
                res.remove(&id);
            }
        }
        if has_streams {
            for id in &dep_ids {
                self.streams
                    .close_stream(&id.to_string_owned(), "completed", None, None);
            }
        }
        if has_wait_jobs {
            for id in &dep_ids {
                self.notify_wait_job(id);
            }
        }
        self.throughput.inc_complete(total);
    }
}
