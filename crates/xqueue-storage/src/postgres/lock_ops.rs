//! PostgreSQL fenced lease lock renewal and batched job heartbeats
//! (`leaseDeadline.ts:74-84`, `leaseRenewal.ts:69-224`).

use super::PostgresEngine;
use ahash::AHashSet;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, POSTGRES_NEVER_EXPIRES_MS, now_ms};

/// Cap renewal deadline at `started_at + timeout` when job `timeout` is set (`leaseDeadline.ts:74-84`).
fn capped_renewal_until(
    now: i64,
    lease_ms: i64,
    started_at: Option<i64>,
    timeout: Option<i64>,
) -> i64 {
    let deadline = now
        .saturating_add(lease_ms.max(1))
        .min(POSTGRES_NEVER_EXPIRES_MS);
    if let (Some(st), Some(to)) = (started_at, timeout)
        && to > 0
    {
        let timeout_deadline = st.saturating_add(to);
        if timeout_deadline < deadline {
            return timeout_deadline.max(0);
        }
    }
    deadline
}

impl PostgresEngine {
    /// Renew a fenced lease: ALWAYS checks `lease_token = $token`, verifies live broker session
    /// in `xqueue_brokers`, rejects `token: None` on active leased jobs, and caps at `started_at + timeout`.
    pub(crate) async fn extend_lock_impl(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        duration_ms: i64,
    ) -> XResult<()> {
        let Some(tok) = token.filter(|t| !t.is_empty()) else {
            return Err(XQueueError::lock_mismatch("Lock not found or invalid token"));
        };
        let renewed = self
            .renew_fenced_batch(&[(
                id.to_string_owned(),
                tok.to_string(),
                Some(duration_ms.max(1)),
            )])
            .await?;
        if renewed.is_empty() {
            return Err(XQueueError::lock_mismatch("Lock not found or invalid token"));
        }
        Ok(())
    }

    pub(crate) async fn extend_locks_impl(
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
        let reqs: Vec<(String, String, Option<i64>)> = ids
            .into_iter()
            .zip(tokens)
            .zip(durations)
            .filter(|((_, tok), _)| !tok.is_empty())
            .map(|((id, tok), dur)| (id.to_string_owned(), tok, Some(dur.max(1))))
            .collect();
        let renewed = self.renew_fenced_batch(&reqs).await?;
        Ok(renewed.len())
    }

    /// Heartbeat a single job:
    /// - `token == None`: reject if `duration_ms.is_some()`, else update `last_heartbeat` ONLY.
    /// - `duration_ms == Some(0)`: update `last_heartbeat` ONLY (never renew `lease_until`).
    /// - Valid `token` with `duration_ms == None`: renew via `GREATEST(COALESCE(lease_duration_ms, default), remaining)` capped at `started_at + timeout`.
    pub(crate) async fn job_heartbeat_impl(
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
        let id_s = id.to_string_owned();
        if token.is_none() {
            if let Some(d) = duration_ms && d > 0 {
                let client = self.get_conn().await?;
                let tok: Option<String> = client
                    .query_opt(
                        "WITH clk AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
                         SELECT lease_token FROM xqueue_jobs
                         WHERE namespace = $1 AND id = $2 AND state = 'active'
                           AND lease_broker_id = $3 AND lease_broker_session_id = $4
                           AND lease_token IS NOT NULL AND lease_until > (SELECT now_ms FROM clk)",
                        &[&self.config.namespace, &id_s, &self.config.broker_id, &self.session_id],
                    ).await.ok().flatten().and_then(|r| r.get(0));
                let Some(broker_tok) = tok else { return Ok(false); };
                return Ok(!self.renew_fenced_batch(&[(id_s, broker_tok, Some(d.max(1)))]).await?.is_empty());
            }
            let client = self.get_conn().await?;
            let n = client
                .execute(
                    "WITH clk AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
                     UPDATE xqueue_jobs SET last_heartbeat = (SELECT now_ms FROM clk)
                     WHERE namespace = $1 AND id = $2 AND state = 'active'
                       AND (lease_until IS NULL OR lease_until > (SELECT now_ms FROM clk))",
                    &[&self.config.namespace, &id_s],
                ).await.unwrap_or(0);
            return Ok(n > 0);
        }

        let Some(tok) = token.filter(|t| !t.is_empty()) else { return Ok(false); };
        if duration_ms == Some(0) {
            let client = self.get_conn().await?;
            let n = client
                .execute(
                    "WITH clk AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
                     UPDATE xqueue_jobs SET last_heartbeat = (SELECT now_ms FROM clk)
                     WHERE namespace = $1 AND id = $2 AND state = 'active'
                       AND (lease_token IS NULL OR (lease_token = $3 AND lease_until > (SELECT now_ms FROM clk)))",
                    &[&self.config.namespace, &id_s, &tok],
                ).await.unwrap_or(0);
            return Ok(n > 0);
        }
        Ok(!self.renew_fenced_batch(&[(id_s, tok.to_string(), duration_ms.map(|d| d.max(1)))]).await?.is_empty())
    }

    /// Batched `JobHeartbeatB` executing in ONE transaction/batched SQL and accurately returning `stale` IDs.
    pub(crate) async fn job_heartbeat_batch_impl(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Option<Vec<Option<String>>>,
    ) -> XResult<(usize, Vec<String>)> {
        if ids.is_empty() {
            return Ok((0, Vec::new()));
        }
        let mut t_it = tokens.map(|v| v.into_iter());
        let mut fenced_reqs: Vec<(String, String, Option<i64>)> = Vec::new();
        let mut tokenless_ids: Vec<String> = Vec::new();
        let mut ordered: Vec<(String, bool)> = Vec::with_capacity(ids.len());

        for id in ids {
            let id_s = id.to_string_owned();
            let tok_opt = t_it.as_mut().and_then(|i| i.next()).flatten();
            match tok_opt {
                Some(tok) if !tok.is_empty() => {
                    ordered.push((id_s.clone(), true));
                    fenced_reqs.push((id_s, tok, None));
                }
                Some(_) => ordered.push((id_s, false)),
                None => {
                    ordered.push((id_s.clone(), true));
                    tokenless_ids.push(id_s);
                }
            }
        }

        let mut ok_set = self.renew_fenced_batch(&fenced_reqs).await?;
        if !tokenless_ids.is_empty() {
            let client = self.get_conn().await?;
            let rows = client
                .query(
                    "WITH clk AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
                     UPDATE xqueue_jobs
                     SET last_heartbeat = (SELECT now_ms FROM clk)
                     WHERE namespace = $1 AND id = ANY($2) AND state = 'active'
                       AND (lease_until IS NULL OR lease_until > (SELECT now_ms FROM clk))
                     RETURNING id",
                    &[&self.config.namespace, &tokenless_ids],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            for r in rows {
                ok_set.insert(r.get(0));
            }
        }

        let mut renewed = 0usize;
        let mut stale = Vec::new();
        for (id_s, eligible) in ordered {
            if eligible && ok_set.contains(&id_s) {
                renewed += 1;
            } else {
                stale.push(id_s);
            }
        }
        Ok((renewed, stale))
    }

    async fn renew_fenced_batch(
        &self,
        reqs: &[(String, String, Option<i64>)],
    ) -> XResult<AHashSet<String>> {
        if reqs.is_empty() {
            return Ok(AHashSet::new());
        }
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        // Verify live broker session in `xqueue_brokers` (`leaseRenewal.ts:153-189`)
        let broker_row = tx
            .query_opt(
                "SELECT 1 FROM xqueue_brokers
                 WHERE namespace = $1 AND broker_id = $2 AND session_id = $3
                 FOR KEY SHARE",
                &[&self.config.namespace, &self.config.broker_id, &self.session_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if broker_row.is_none() {
            let _ = tx.rollback().await;
            return Ok(AHashSet::new());
        }

        let req_ids: Vec<String> = reqs.iter().map(|(id, _, _)| id.clone()).collect();
        let req_toks: Vec<String> = reqs.iter().map(|(_, t, _)| t.clone()).collect();
        let req_durs: Vec<Option<i64>> = reqs.iter().map(|(_, _, d)| *d).collect();
        let rows = tx
            .query(
                "WITH clock AS MATERIALIZED (
                    SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms
                 )
                 SELECT j.id, j.lease_token, j.lease_until, j.lease_duration_ms, j.started_at, j.timeout,
                        req.dur_ms, clock.now_ms
                 FROM xqueue_jobs AS j
                 JOIN unnest($2::TEXT[], $3::TEXT[], $4::BIGINT[]) AS req(id, tok, dur_ms)
                   ON req.id = j.id AND req.tok = j.lease_token
                 CROSS JOIN clock
                 WHERE j.namespace = $1 AND j.state = 'active' AND j.lease_until > clock.now_ms
                 ORDER BY j.id FOR UPDATE OF j",
                &[&self.config.namespace, &req_ids, &req_toks, &req_durs],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let mut upd_ids = Vec::with_capacity(rows.len());
        let mut upd_toks = Vec::with_capacity(rows.len());
        let mut upd_untils = Vec::with_capacity(rows.len());
        let mut now_stamp = now_ms();
        let default_lease = self.config.lease_duration_ms.max(1);
        for r in rows {
            let db_now: i64 = r.get(7);
            now_stamp = db_now;
            let eff_dur = match r.get::<_, Option<i64>>(6) {
                Some(d) => d.max(1),
                None => {
                    let rem = r.get::<_, i64>(2).saturating_sub(db_now).max(0);
                    r.get::<_, Option<i64>>(3).filter(|&d| d > 0).unwrap_or(default_lease).max(rem)
                }
            };
            upd_ids.push(r.get::<_, String>(0));
            upd_toks.push(r.get::<_, String>(1));
            upd_untils.push(capped_renewal_until(db_now, eff_dur, r.get(4), r.get(5)));
        }

        let mut renewed = AHashSet::with_capacity(upd_ids.len());
        if !upd_ids.is_empty() {
            let updated = tx
                .query(
                    "UPDATE xqueue_jobs AS j
                     SET last_heartbeat = $2, lease_until = b.lease_until,
                         lease_broker_id = $3, lease_broker_session_id = $4,
                         lease_renewals = j.lease_renewals + 1, version = j.version + 1
                     FROM unnest($5::TEXT[], $6::TEXT[], $7::BIGINT[]) AS b(id, tok, lease_until)
                     WHERE j.namespace = $1 AND j.id = b.id AND j.state = 'active' AND j.lease_token = b.tok
                     RETURNING j.id",
                    &[&self.config.namespace, &now_stamp, &self.config.broker_id, &self.session_id, &upd_ids, &upd_toks, &upd_untils],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            for r in updated {
                renewed.insert(r.get(0));
            }
        }
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(renewed)
    }
}
