//! PostgreSQL group state sequencing, rate-window refresh, and post-claim turn commits
//! matching `bunqueue-ref/src/infrastructure/persistence/postgres/groupClaims.ts`.

use super::PostgresEngine;
use std::collections::BTreeMap;
use xqueue_core::GroupPullOptions;
use xqueue_core::error::{XQueueError, XResult};

impl PostgresEngine {
    /// Assign initial durable `last_served` positions in `bunqueue_group_state` for pending groups.
    pub(crate) async fn ensure_group_states_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        sequence: i64,
    ) -> XResult<i64> {
        let rows = tx
            .query(
                "WITH unsequenced AS (
                    SELECT j.group_id, MIN(j.group_order) AS first_order
                    FROM bunqueue_jobs AS j
                    LEFT JOIN bunqueue_group_state AS g
                      ON g.namespace = j.namespace AND g.queue = j.queue AND g.group_id = j.group_id
                    WHERE j.namespace = $1 AND j.queue = $2
                      AND j.group_id IS NOT NULL
                      AND j.state IN ('waiting','prioritized','delayed')
                      AND (g.group_id IS NULL OR g.last_served = 0)
                    GROUP BY j.group_id
                 ), ordered AS (
                    SELECT group_id, row_number() OVER (ORDER BY first_order, group_id) AS pos
                    FROM unsequenced
                 )
                 INSERT INTO bunqueue_group_state (namespace, queue, group_id, last_served)
                 SELECT $1, $2, group_id, $3 + pos FROM ordered
                 ON CONFLICT (namespace, queue, group_id) DO UPDATE
                   SET last_served = EXCLUDED.last_served
                   WHERE bunqueue_group_state.last_served = 0
                 RETURNING group_id",
                &[&self.config.namespace, &queue, &sequence],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if rows.is_empty() {
            return Ok(sequence);
        }
        let next = sequence + rows.len() as i64;
        let _ = tx
            .execute(
                "UPDATE bunqueue_queue_state SET group_sequence = $1 WHERE namespace = $2 AND queue = $3",
                &[&next, &self.config.namespace, &queue],
            )
            .await;
        Ok(next)
    }

    /// Reset expired group fixed rate-limit windows (`groupClaims.ts:72-101`).
    pub(crate) async fn refresh_group_rate_windows_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        group_opts: Option<&GroupPullOptions>,
        now: i64,
    ) -> XResult<()> {
        let worker_dur: Option<i64> = group_opts
            .and_then(|g| g.limit.as_ref())
            .map(|l| l.duration.max(1));
        let _ = tx
            .execute(
                "UPDATE bunqueue_group_state AS g
                 SET rate_window_started_at = $3, rate_count = 0
                 WHERE g.namespace = $1 AND g.queue = $2
                   AND COALESCE(g.rate_duration_ms, $4) IS NOT NULL
                   AND (g.rate_window_started_at = 0
                        OR g.rate_window_started_at + GREATEST(1, COALESCE(g.rate_duration_ms, $4)) <= $3)",
                &[&self.config.namespace, &queue, &now, &worker_dur],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Update `bunqueue_group_state.last_served`, `rate_count`, and `bunqueue_queue_state.group_sequence`.
    pub(crate) async fn commit_group_claims_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        claimed_groups: &[(String, i64)],
        group_opts: Option<&GroupPullOptions>,
        sequence: i64,
    ) -> XResult<()> {
        if claimed_groups.is_empty() {
            return Ok(());
        }
        let worker_conc: Option<i32> = group_opts.and_then(|g| g.concurrency).map(|c| c as i32);
        let worker_has_rate = group_opts.and_then(|g| g.limit.as_ref()).is_some();
        let mut turns: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
        for (idx, (gid, w)) in claimed_groups.iter().enumerate() {
            let entry = turns.entry(gid.as_str()).or_insert((0, 0));
            entry.0 = sequence + idx as i64 + 1;
            entry.1 += (*w).max(1);
        }
        let next_seq = sequence + claimed_groups.len() as i64;
        for (gid, (last_served, weight_sum)) in turns {
            let _ = tx
                .execute(
                    "UPDATE bunqueue_group_state
                     SET last_served = $1,
                         rate_count = rate_count + CASE WHEN ($2 OR rate_limit IS NOT NULL) THEN $3 ELSE 0 END,
                         last_worker_concurrency = COALESCE($4, last_worker_concurrency)
                     WHERE namespace = $5 AND queue = $6 AND group_id = $7",
                    &[
                        &last_served,
                        &worker_has_rate,
                        &weight_sum,
                        &worker_conc,
                        &self.config.namespace,
                        &queue,
                        &gid,
                    ],
                )
                .await;
        }
        let _ = tx
            .execute(
                "UPDATE bunqueue_queue_state SET group_sequence = $1 WHERE namespace = $2 AND queue = $3",
                &[&next_seq, &self.config.namespace, &queue],
            )
            .await;
        Ok(())
    }
}
