//! Parallel `FOR SHARE` 1-call PL/pgSQL ungrouped claim fast-path for PostgreSQL 17-19 HA.
//! Collapses 4 sequential SQL round-trips (TTL check, broker lock, queue state lock, candidate
//! select) into 1 cached PL/pgSQL call and replaces exclusive `FOR UPDATE` on `xqueue_queue_state`
//! with `FOR SHARE` when no rate/concurrency limits apply, allowing 4-32 concurrent workers to
//! claim disjoint `SKIP LOCKED` batches in parallel without serializing on `xqueue_queue_state`.

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_pg_job};
use super::pull_expiry_ops::{BATCH_CLAIM_UPDATE_SQL, claim_lease_until};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{Job, JobState, PullOptions, generate_uuid_v7_string};

const SELECT_UNGROUPED_FAST_SQL: &str =
    "SELECT status, now_ms, id, payload, weight, timeout \
     FROM xqueue_select_ungrouped_fast($1, $2, $3, $4, $5, $6)";

impl PostgresEngine {
    /// Attempt parallel `FOR SHARE` ungrouped batch claim.
    /// Returns `Ok(Some(claimed))` when completed on the fast path, or `Ok(None)` when
    /// rate/concurrency limits, expired TTL rows, or grouped candidates require the full path.
    pub(super) async fn try_claim_ungrouped_fast_tx(
        &self,
        queue: &str,
        count: usize,
        opts: &PullOptions,
        lock_ttl: i64,
    ) -> XResult<Option<Vec<(Job, Option<String>)>>> {
        if opts.min_waiting > 0 || opts.group.as_ref().is_some_and(|g| g.affinity.is_some()) {
            return Ok(None);
        }
        let affinity_ungrouped = opts.group.as_ref().is_some_and(|g| g.affinity_ungrouped);
        let mut client = self.get_conn().await?;
        let map_e = |e: tokio_postgres::Error| XQueueError::Storage(e.to_string());
        let sel_stmt = client.prepare_cached(SELECT_UNGROUPED_FAST_SQL).await.map_err(map_e)?;
        let upd_stmt = client.prepare_cached(BATCH_CLAIM_UPDATE_SQL).await.map_err(map_e)?;
        let tx = client.transaction().await.map_err(map_e)?;

        let min_wait = opts.min_wait_ms.max(0);
        let cap = count as i64;
        let rows = tx
            .query(
                &sel_stmt,
                &[
                    &self.config.namespace,
                    &queue,
                    &self.config.broker_id,
                    &min_wait,
                    &opts.tags,
                    &cap,
                ],
            )
            .await
            .map_err(map_e)?;

        if rows.is_empty() {
            tx.commit().await.map_err(map_e)?;
            return Ok(Some(Vec::new()));
        }

        let mut now = 0i64;
        let mut candidates: Vec<(String, Vec<u8>, Option<i64>)> = Vec::with_capacity(rows.len());
        for row in rows {
            let status: String = row.get(0);
            now = row.get(1);
            match status.as_str() {
                "paused" => {
                    tx.commit().await.map_err(map_e)?;
                    return Ok(Some(Vec::new()));
                }
                "fallback" => {
                    let _ = tx.rollback().await;
                    return Ok(None);
                }
                "need_groups" => {
                    if !affinity_ungrouped {
                        let _ = tx.rollback().await;
                        return Ok(None);
                    }
                }
                "row" => {
                    let id: String = row.get(2);
                    let payload: Vec<u8> = row.get(3);
                    let timeout: Option<i64> = row.get(5);
                    candidates.push((id, payload, timeout));
                }
                _ => {}
            }
        }

        if candidates.is_empty() {
            tx.commit().await.map_err(map_e)?;
            return Ok(Some(Vec::new()));
        }

        let resolved_worker = opts.worker_name.clone().or_else(|| {
            opts.owner
                .as_deref()
                .map(|o| self.workers.name_for_owner(o).unwrap_or_else(|| o.to_string()))
        });

        let mut claimed = Vec::with_capacity(candidates.len());
        let mut upd_ids = Vec::with_capacity(candidates.len());
        let mut upd_payloads = Vec::with_capacity(candidates.len());
        let mut upd_tokens = Vec::with_capacity(candidates.len());
        let mut upd_lease_untils = Vec::with_capacity(candidates.len());

        for (id, payload, timeout) in candidates {
            let mut job = decode_pg_job(&payload)?;
            job.state = Some(JobState::Active);
            job.started_at = Some(now);
            job.last_heartbeat = now;
            job.attempts_started = Some(job.attempts_started.unwrap_or(0) + 1);
            if let Some(ref wn) = resolved_worker {
                job.processed_by = Some(wn.clone());
            }
            let new_payload = encode_pg_job(&job);
            let tok = opts.owner.as_ref().map(|_| generate_uuid_v7_string());
            let lease_until = claim_lease_until(now, lock_ttl, job.stall_timeout, timeout);
            upd_ids.push(id);
            upd_payloads.push(new_payload);
            upd_tokens.push(tok.clone());
            upd_lease_untils.push(lease_until);
            claimed.push((job, tok));
        }

        tx.execute(
            &upd_stmt,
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
        .map_err(map_e)?;

        tx.commit().await.map_err(map_e)?;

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
        Ok(Some(claimed))
    }
}
