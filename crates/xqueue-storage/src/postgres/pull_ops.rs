//! PostgreSQL `FOR UPDATE SKIP LOCKED` job pull and batch pull with full group semantics,
//! TTL expiry, unmet-dependency exclusion, `deferredFailure` auto-fail, and `lock_ttl_ms == 0`.

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_pg_job};
use super::pull_expiry_ops::claim_lease_until;
use super::pull_group_ops::ClaimCandidateRow;
use std::sync::atomic::Ordering;
use std::time::Duration;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    Job, JobState, MAX_PULL_TIMEOUT_MS, MAX_PULLB_COUNT, POSTGRES_NEVER_EXPIRES_MS, PullOptions,
    generate_uuid_v7_string,
};

const MAX_DEFERRED_FAILURE_SKIPS: usize = 64;

impl PostgresEngine {
    pub(crate) async fn pull_impl(
        &self,
        queue: &str,
        opts: PullOptions,
    ) -> XResult<Option<(Job, Option<String>)>> {
        let mut batch = self.pull_batch_impl(queue, 1, opts).await?;
        Ok(batch.pop())
    }

    pub(crate) async fn pull_batch_impl(
        &self,
        queue: &str,
        count: usize,
        mut opts: PullOptions,
    ) -> XResult<Vec<(Job, Option<String>)>> {
        xqueue_core::validation::validate_queue_name(queue)?;
        if count == 0 || count > MAX_PULLB_COUNT {
            return Err(XQueueError::validation(format!(
                "PULLB count must be in 1..={MAX_PULLB_COUNT}"
            )));
        }
        opts.timeout_ms = opts.timeout_ms.min(MAX_PULL_TIMEOUT_MS);
        if !opts.tags.is_empty() {
            opts.tags = xqueue_core::validation::validate_and_dedup_tags(&opts.tags)?;
        }
        if let Some(ref wn) = opts.worker_name {
            opts.worker_name = Some(xqueue_core::validation::validate_worker_name(wn)?);
        }
        if self.draining.load(Ordering::Acquire) {
            if opts.timeout_ms > 0 {
                tokio::time::sleep(Duration::from_millis(opts.timeout_ms)).await;
            }
            return Ok(Vec::new());
        }

        let deadline = tokio::time::Instant::now() + Duration::from_millis(opts.timeout_ms);
        // Honor `lock_ttl_ms == Some(0)` cleanly (clamped to >=1 ms like `leaseDeadline.ts:34-39`).
        let lock_ttl = opts
            .lock_ttl_ms
            .map(|t| t.clamp(1, POSTGRES_NEVER_EXPIRES_MS))
            .unwrap_or_else(|| self.config.lease_duration_ms.clamp(1, POSTGRES_NEVER_EXPIRES_MS));

        let mut collected: Vec<(Job, Option<String>)> = Vec::new();
        let mut deferred_skips = 0usize;

        loop {
            let remaining = count.saturating_sub(collected.len());
            if remaining == 0 || deferred_skips >= MAX_DEFERRED_FAILURE_SKIPS {
                break;
            }
            let raw_claimed = match self
                .try_claim_ungrouped_fast_tx(queue, remaining, &opts, lock_ttl)
                .await?
            {
                Some(v) => v,
                None => self.claim_batch_once_tx(queue, remaining, &opts, lock_ttl).await?,
            };

            if !raw_claimed.is_empty() {
                let mut skipped = 0usize;
                for (job, tok) in raw_claimed {
                    if job.deferred_failure.as_deref().is_some_and(|s| !s.is_empty()) {
                        let _ = self
                            .fail_internal(
                                &job.id,
                                job.deferred_failure.clone(),
                                tok.as_deref(),
                                true,
                                None,
                                None,
                                None,
                                true,
                            )
                            .await;
                        skipped += 1;
                        deferred_skips += 1;
                    } else {
                        collected.push((job, tok));
                    }
                }
                if skipped > 0 && collected.len() < count {
                    continue;
                }
                if !collected.is_empty() {
                    break;
                }
            }

            if !collected.is_empty() {
                break;
            }
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return Ok(Vec::new());
            }
            let wait_dur = rem.min(Duration::from_millis(self.config.poll_interval_ms.max(25)));
            let waiter = self.waiters.register_guard(queue, !opts.tags.is_empty());
            let _ = tokio::time::timeout(wait_dur, waiter.notified()).await;
            drop(waiter);
        }

        if !collected.is_empty() {
            self.throughput.inc_pull(collected.len() as u64);
        }
        Ok(collected)
    }

    async fn claim_batch_once_tx(
        &self,
        queue: &str,
        count: usize,
        opts: &PullOptions,
        lock_ttl: i64,
    ) -> XResult<Vec<(Job, Option<String>)>> {
        let mut client = self.get_conn().await?;
        let _ = self.expire_pending_ttl_jobs_conn(&mut client, queue).await;
        let stmts = Self::prepare_pull_stmts(&client).await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let mut qs = self
            .load_queue_claim_state_tx(&tx, queue, &stmts.broker, &stmts.qstate)
            .await?;
        let now = qs.now;
        if qs.paused {
            tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
            return Ok(Vec::new());
        }

        let mut eff_cap = count as i64;
        if let Some(cl) = qs.conc_limit {
            let active_cnt: i64 = tx
                .query_one(
                    "SELECT COUNT(*) FROM xqueue_jobs WHERE namespace = $1 AND queue = $2 AND state = 'active'",
                    &[&self.config.namespace, &queue],
                )
                .await
                .map(|r| r.get(0))
                .unwrap_or(0);
            eff_cap = eff_cap.min((cl as i64 - active_cnt).max(0));
        }
        if eff_cap <= 0 {
            tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
            return Ok(Vec::new());
        }

        if opts.min_waiting > 0
            && !self
                .has_min_waiting_ready_tx(&tx, queue, now, opts.min_waiting, &opts.tags)
                .await?
        {
            tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
            return Ok(Vec::new());
        }

        let eligible_before = now.saturating_sub(opts.min_wait_ms.max(0));
        let group_opts = opts.group.as_ref();
        let affinity_specific = group_opts.and_then(|g| g.affinity.as_deref()).is_some();
        let affinity_ungrouped = group_opts.is_some_and(|g| g.affinity_ungrouped);

        let mut candidates: Vec<ClaimCandidateRow> = if affinity_specific {
            Vec::new()
        } else {
            self.select_ungrouped_candidates_tx(
                &tx,
                &stmts.ungrouped,
                queue,
                now,
                eligible_before,
                eff_cap,
                &opts.tags,
            )
            .await?
        };
        if (candidates.len() as i64) < eff_cap && !affinity_ungrouped {
            qs.group_seq = self.ensure_group_states_tx(&tx, queue, qs.group_seq).await?;
            self.refresh_group_rate_windows_tx(&tx, queue, group_opts, now)
                .await?;
            let rem_cap = eff_cap - candidates.len() as i64;
            let grouped = self
                .select_grouped_candidates_tx(&tx, queue, now, eligible_before, rem_cap, group_opts, &opts.tags)
                .await?;
            candidates.extend(grouped);
        }

        let resolved_worker = opts.worker_name.clone().or_else(|| {
            opts.owner
                .as_deref()
                .map(|o| self.workers.name_for_owner(o).unwrap_or_else(|| o.to_string()))
        });

        let mut claimed: Vec<(Job, Option<String>)> = Vec::with_capacity(candidates.len());
        let mut claimed_groups: Vec<(String, i64)> = Vec::new();
        let mut upd_ids: Vec<String> = Vec::with_capacity(candidates.len());
        let mut upd_payloads: Vec<Vec<u8>> = Vec::with_capacity(candidates.len());
        let mut upd_tokens: Vec<Option<String>> = Vec::with_capacity(candidates.len());
        let mut upd_lease_untils: Vec<i64> = Vec::with_capacity(candidates.len());
        for row in candidates {
            if let Some(rl) = qs.rate_limit {
                let needed = row.weight.max(1);
                let fits = if needed <= rl {
                    qs.rate_count + needed <= rl
                } else {
                    qs.rate_count == 0
                };
                if !fits {
                    break;
                }
                qs.rate_count += needed;
            }
            let mut job = decode_pg_job(&row.payload)?;
            job.state = Some(JobState::Active);
            job.started_at = Some(now);
            job.last_heartbeat = now;
            job.attempts_started = Some(job.attempts_started.unwrap_or(0) + 1);
            if let Some(ref wn) = resolved_worker {
                job.processed_by = Some(wn.clone());
            }
            let new_payload = encode_pg_job(&job);
            let tok = opts.owner.as_ref().map(|_| generate_uuid_v7_string());
            let lease_until = claim_lease_until(now, lock_ttl, job.stall_timeout, row.timeout);

            upd_ids.push(row.id);
            upd_payloads.push(new_payload);
            upd_tokens.push(tok.clone());
            upd_lease_untils.push(lease_until);
            if let Some(gid) = row.group_id {
                claimed_groups.push((gid, row.weight));
            }
            claimed.push((job, tok));
        }

        if !upd_ids.is_empty() {
            tx.execute(
                &stmts.claim_upd,
                &[
                    &self.config.namespace,
                    &now,
                    &opts.owner,
                    &self.config.broker_id,
                    &self.session_id,
                    &lock_ttl,
                    &upd_ids,
                    &upd_payloads,
                    &upd_tokens,
                    &upd_lease_untils,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }

        if !claimed_groups.is_empty() {
            self.commit_group_claims_tx(&tx, queue, &claimed_groups, group_opts, qs.group_seq)
                .await?;
        }
        if qs.rate_limit.is_some() && !claimed.is_empty() {
            let _ = tx
                .execute(
                    "UPDATE xqueue_queue_state SET rate_count = $1, rate_window_started_at = $2
                     WHERE namespace = $3 AND queue = $4",
                    &[&qs.rate_count, &qs.rate_win_start, &self.config.namespace, &queue],
                )
                .await;
        }
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        if !opts.detach
            && let Some(ref cid) = opts.client_id
            && !claimed.is_empty()
        {
            let mut map = self.client_jobs.write();
            let entry = map.entry(cid.clone()).or_default();
            for (job, tok) in &claimed {
                entry.insert((job.id.to_string_owned(), tok.clone()));
            }
        }
        Ok(claimed)
    }
}
