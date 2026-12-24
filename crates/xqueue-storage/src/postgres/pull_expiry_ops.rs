//! PostgreSQL pull helpers: TTL expiry sweep, `minWaiting` readiness check,
//! group state initialization, rate-window refresh, and group turn commits.

use super::PostgresEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{POSTGRES_NEVER_EXPIRES_MS, now_ms};

/// Compute initial claim lease deadline (`leaseDeadline.ts:92-97`):
/// shortened to `stall_timeout` and capped at `started_at + timeout`.
pub(crate) fn claim_lease_until(
    now: i64,
    lock_ttl: i64,
    stall_timeout: Option<i64>,
    timeout: Option<i64>,
) -> i64 {
    let eff = match stall_timeout {
        Some(st) if st < lock_ttl => st.max(1),
        _ => lock_ttl,
    };
    let mut deadline = now.saturating_add(eff).min(POSTGRES_NEVER_EXPIRES_MS);
    if let Some(to) = timeout
        && to > 0
    {
        deadline = deadline.min(now.saturating_add(to));
    }
    deadline.max(now.saturating_add(1))
}

pub(crate) struct QueueClaimState {
    pub(crate) paused: bool,
    pub(crate) rate_limit: Option<i64>,
    pub(crate) rate_count: i64,
    pub(crate) rate_win_start: i64,
    pub(crate) conc_limit: Option<i32>,
    pub(crate) group_seq: i64,
    pub(crate) now: i64,
}

pub(crate) const BROKER_KEY_SHARE_SQL: &str =
    "SELECT 1 FROM xqueue_brokers WHERE namespace = $1 AND broker_id = $2 FOR KEY SHARE";

pub(crate) const QUEUE_STATE_SELECT_SQL: &str = "\
SELECT paused, rate_limit, rate_count, rate_duration_ms, rate_window_started_at, \
       concurrency_limit, concurrency_expires_at, group_sequence, \
       floor(extract(epoch from clock_timestamp()) * 1000)::bigint, \
       rate_expires_at \
FROM xqueue_queue_state WHERE namespace = $1 AND queue = $2 FOR UPDATE";

pub(crate) const BATCH_CLAIM_UPDATE_SQL: &str = "\
UPDATE xqueue_jobs AS j \
SET state = 'active', payload = u.payload, started_at = $2, last_heartbeat = $2, \
    lease_owner = $3, lease_broker_id = $4, lease_broker_session_id = $5, \
    lease_token = u.token, lease_until = u.lease_until, \
    lease_duration_ms = $6, lease_renewals = 0, version = j.version + 1 \
FROM UNNEST($7::text[], $8::bytea[], $9::text[], $10::bigint[]) \
  AS u(id, payload, token, lease_until) \
WHERE j.namespace = $1 AND j.id = u.id";

pub(crate) struct PullPreparedStmts {
    pub(crate) broker: tokio_postgres::Statement,
    pub(crate) qstate: tokio_postgres::Statement,
    pub(crate) ungrouped: tokio_postgres::Statement,
    pub(crate) claim_upd: tokio_postgres::Statement,
}

impl PostgresEngine {
    pub(crate) async fn prepare_pull_stmts(
        client: &deadpool_postgres::Object,
    ) -> XResult<PullPreparedStmts> {
        let map_e = |e: tokio_postgres::Error| XQueueError::Storage(e.to_string());
        Ok(PullPreparedStmts {
            broker: client.prepare_cached(BROKER_KEY_SHARE_SQL).await.map_err(map_e)?,
            qstate: client.prepare_cached(QUEUE_STATE_SELECT_SQL).await.map_err(map_e)?,
            ungrouped: client
                .prepare_cached(super::pull_group_ops::UNGROUPED_CANDIDATES_SQL)
                .await
                .map_err(map_e)?,
            claim_upd: client
                .prepare_cached(BATCH_CLAIM_UPDATE_SQL)
                .await
                .map_err(map_e)?,
        })
    }
}

const TTL_EXISTS_SQL: &str = "\
SELECT EXISTS ( \
    SELECT 1 FROM xqueue_jobs \
    WHERE namespace = $1 AND queue = $2 \
      AND state IN ('waiting','prioritized','delayed') \
      AND ttl IS NOT NULL \
      AND created_at + ttl < floor(extract(epoch from clock_timestamp()) * 1000)::bigint \
)";

impl PostgresEngine {
    pub(crate) async fn load_queue_claim_state_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        broker_stmt: &tokio_postgres::Statement,
        qstate_stmt: &tokio_postgres::Statement,
    ) -> XResult<QueueClaimState> {
        let _ = tx
            .query_opt(broker_stmt, &[&self.config.namespace, &self.config.broker_id])
            .await;
        let qrow = match tx
            .query_opt(qstate_stmt, &[&self.config.namespace, &queue])
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?
        {
            Some(row) => row,
            None => {
                let _ = tx
                    .execute(
                        "INSERT INTO xqueue_queue_state(namespace, queue) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                        &[&self.config.namespace, &queue],
                    )
                    .await;
                tx.query_one(qstate_stmt, &[&self.config.namespace, &queue])
                    .await
                    .map_err(|e| XQueueError::Storage(e.to_string()))?
            }
        };
        let now: i64 = qrow.get::<_, Option<i64>>(8).unwrap_or_else(now_ms);
        let rate_dur = qrow.get::<_, Option<i64>>(3).unwrap_or(1000).max(1);
        let mut rate_count: i64 = qrow.get(2);
        let mut rate_win_start: i64 = qrow.get(4);
        if now.saturating_sub(rate_win_start) >= rate_dur {
            rate_count = 0;
            rate_win_start = now;
        }
        let conc_limit = match (qrow.get::<_, Option<i32>>(5), qrow.get::<_, Option<i64>>(6)) {
            (Some(_), Some(exp)) if exp <= now => None,
            (c, _) => c,
        };
        let rate_limit = match (qrow.get::<_, Option<i64>>(1), qrow.get::<_, Option<i64>>(9)) {
            (Some(_), Some(exp)) if exp <= now => None,
            (r, _) => r,
        };
        Ok(QueueClaimState {
            paused: qrow.get(0),
            rate_limit,
            rate_count,
            rate_win_start,
            conc_limit,
            group_seq: qrow.get(7),
            now,
        })
    }

    /// Expire pending jobs whose TTL elapsed (`created_at + ttl < now`), reusing an already
    /// checked-out pooled connection and cached statement to avoid a second pool round-trip.
    pub(crate) async fn expire_pending_ttl_jobs_conn(
        &self,
        client: &mut deadpool_postgres::Object,
        queue: &str,
    ) -> XResult<usize> {
        let exists_stmt = client
            .prepare_cached(TTL_EXISTS_SQL)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let has_expired: bool = client
            .query_one(&exists_stmt, &[&self.config.namespace, &queue])
            .await
            .map(|r| r.get(0))
            .unwrap_or(false);
        if !has_expired {
            return Ok(0);
        }
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let now: i64 = tx
            .query_one(
                "SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
                &[],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or_else(|_| now_ms());
        let rows = tx
            .query(
                "SELECT j.id FROM xqueue_jobs AS j
                 WHERE j.namespace = $1 AND j.queue = $2
                   AND j.state IN ('waiting','prioritized','delayed')
                   AND j.ttl IS NOT NULL AND j.created_at + j.ttl < $3
                   AND NOT EXISTS (
                       SELECT 1 FROM xqueue_dependencies AS d
                       JOIN xqueue_jobs AS c
                         ON c.namespace = d.namespace AND c.id = d.job_id
                       WHERE d.namespace = $1 AND d.dependency_id = j.id
                         AND c.state IN ('waiting','prioritized','delayed','waiting-children','active')
                   )
                 ORDER BY j.created_at, j.id
                 LIMIT 1000
                 FOR UPDATE OF j SKIP LOCKED",
                &[&self.config.namespace, &queue, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let ids: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
        if ids.is_empty() {
            let _ = tx.rollback().await;
            return Ok(0);
        }
        let ns = &self.config.namespace;
        let _ = tx
            .execute("DELETE FROM xqueue_job_logs WHERE namespace = $1 AND job_id = ANY($2)", &[ns, &ids])
            .await;
        let _ = tx
            .execute("DELETE FROM xqueue_flow_failures WHERE namespace = $1 AND parent_id = ANY($2)", &[ns, &ids])
            .await;
        let _ = tx
            .execute("DELETE FROM xqueue_dependencies WHERE namespace = $1 AND job_id = ANY($2)", &[ns, &ids])
            .await;
        let deleted = tx
            .execute("DELETE FROM xqueue_jobs WHERE namespace = $1 AND id = ANY($2)", &[ns, &ids])
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(deleted as usize)
    }

    /// Check `minWaiting` gate enforcing TTL expiry and unmet dependency exclusion (`claimReadiness.ts`).
    pub(crate) async fn has_min_waiting_ready_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        now: i64,
        min_waiting: usize,
        tags: &[String],
    ) -> XResult<bool> {
        let ready_cnt: i64 = tx
            .query_one(
                "SELECT COUNT(*) FROM (
                    SELECT 1 FROM xqueue_jobs AS j
                    WHERE j.namespace = $1 AND j.queue = $2
                      AND j.state IN ('waiting','prioritized','delayed')
                      AND j.run_at <= $3
                      AND (j.ttl IS NULL OR j.created_at + j.ttl >= $3)
                      AND ($4::TEXT[] = '{}' OR j.tags @> $4)
                      AND NOT EXISTS (
                          SELECT 1 FROM xqueue_dependencies AS d
                          WHERE d.namespace = j.namespace AND d.job_id = j.id
                            AND NOT EXISTS (
                                SELECT 1 FROM xqueue_completions AS c
                                WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id
                            )
                      )
                    LIMIT $5
                 ) AS sample",
                &[&self.config.namespace, &queue, &now, &tags, &(min_waiting as i64)],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        Ok(ready_cnt >= min_waiting as i64)
    }
}
