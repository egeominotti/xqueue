//! Single-lock batched `ACKB` extract phase for in-memory & SQLite active jobs (with or
//! without per-job result payloads). Collapses ~350 write locks + 150 SQLite commits per
//! `ACKB 50` down to ~8 locks + 1 SQLite transaction while preserving exact lease-fencing,
//! prefix-commit-on-error, and `AlreadyFinalized` semantics.

use super::ack_batch_commit::PendingAckItem;
use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::{ActiveJobEntry, ProcessingShard};
use std::time::Instant;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{BatchAckOutcome, CompactJobId, KeepJobsPolicy, TransitionOutcome, now_ms};

#[allow(clippy::large_enum_variant)]
enum ExtractStep {
    Plain(ActiveJobEntry),
    Complex,
    AlreadyFinalized,
}

fn extract_from_pshard(
    pshard: &mut ProcessingShard,
    id: &CompactJobId,
    token: Option<&str>,
) -> XResult<ExtractStep> {
    if let std::collections::hash_map::Entry::Occupied(occ) = pshard.active.entry(id.clone()) {
        {
            let entry = occ.get();
            if let Some(ref lock) = entry.lock {
                match token {
                    Some(tok) if !lock.token.eq_str(tok) => {
                        if pshard
                            .retired_timeout_tokens
                            .peek(id)
                            .is_some_and(|t| t.eq_str(tok))
                            || pshard
                                .stall_retry_tokens
                                .peek(id)
                                .is_some_and(|t| t.eq_str(tok))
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
                if pshard
                    .retired_timeout_tokens
                    .peek(id)
                    .is_some_and(|t| t.eq_str(tok))
                {
                    return Ok(ExtractStep::AlreadyFinalized);
                }
                if pshard
                    .stale_active_tokens
                    .peek(id)
                    .is_some_and(|t| t.eq_str(tok))
                {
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
        }
        let entry = occ.remove();
        if !pshard.stalled_candidates.is_empty() {
            pshard.stalled_candidates.remove(id);
        }
        return Ok(ExtractStep::Plain(entry));
    }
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
        return Ok(ExtractStep::AlreadyFinalized);
    }
    Err(XQueueError::domain(
        format!("Job {id} is not active"),
        Some(ErrorCode::JobNotInState),
    ))
}

impl ShardedMemoryEngine {
    pub(crate) fn ack_batch_fast_inner(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Option<&[Option<&str>]>,
        results: Option<&[Option<&[u8]>]>,
    ) -> XResult<BatchAckOutcome> {
        let t0 = Instant::now();
        let now = now_ms();
        let mut outcome = BatchAckOutcome::default();
        let mut pending: Vec<PendingAckItem> = Vec::with_capacity(ids.len());

        // Hold one `processing_shards[pidx].write()` across contiguous runs sharing the same shard!
        let mut cur_pidx: Option<usize> = None;
        let mut cur_guard = None;

        for (idx, id) in ids.into_iter().enumerate() {
            let tok = tokens.and_then(|ts| ts.get(idx).copied().flatten());
            let res_slice = results.and_then(|rs| rs.get(idx).copied().flatten());
            let pidx = self.proc_shard_idx(&id);
            if cur_pidx != Some(pidx) {
                drop(cur_guard.take());
                cur_guard = Some(self.processing_shards[pidx].write());
                cur_pidx = Some(pidx);
            }
            let step = extract_from_pshard(cur_guard.as_mut().unwrap(), &id, tok);
            match step {
                Ok(ExtractStep::Plain(entry)) => pending.push(PendingAckItem {
                    entry,
                    result: res_slice.map(|s| s.to_vec().into_boxed_slice()),
                }),
                Ok(ExtractStep::AlreadyFinalized) => {
                    outcome.ignored_ids.push(id.to_string_owned());
                    outcome.ignored_indices.push(idx);
                }
                Ok(ExtractStep::Complex) => {
                    drop(cur_guard.take());
                    cur_pidx = None;
                    self.commit_plain_ack_batch(&mut pending, now)?;
                    let res_box = res_slice.map(|s| s.to_vec().into_boxed_slice());
                    if let TransitionOutcome::AlreadyFinalized =
                        self.ack_sync(&id, res_box, tok, None)?
                    {
                        outcome.ignored_ids.push(id.to_string_owned());
                        outcome.ignored_indices.push(idx);
                    }
                }
                Err(e) => {
                    drop(cur_guard.take());
                    self.commit_plain_ack_batch(&mut pending, now)?;
                    return Err(e);
                }
            }
        }
        drop(cur_guard);

        self.commit_plain_ack_batch(&mut pending, now)?;
        self.ack_latency
            .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
        Ok(outcome)
    }
}
