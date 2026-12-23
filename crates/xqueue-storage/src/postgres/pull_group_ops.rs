//! PostgreSQL ungrouped and grouped claim candidate selection matching `claimSelection.ts:11-288`.

use super::PostgresEngine;
use xqueue_core::GroupPullOptions;
use xqueue_core::error::{XQueueError, XResult};

pub(crate) struct ClaimCandidateRow {
    pub(crate) id: String,
    pub(crate) payload: Vec<u8>,
    pub(crate) weight: i64,
    pub(crate) timeout: Option<i64>,
    pub(crate) group_id: Option<String>,
}

/// Index-backed ungrouped candidate claim: splits LIFO (`xqueue_jobs_lifo_ready_idx`) and
/// FIFO (`xqueue_jobs_fifo_ready_idx`) into top-K branches before merging at most `2 * $6` rows
/// in RAM, avoiding full-queue external merge sorts on large backlogs while preserving exact
/// `(priority DESC, lifo DESC, lifo-id DESC / fifo-run_at ASC, id ASC)` semantics.
pub(crate) const UNGROUPED_CANDIDATES_SQL: &str = "\
WITH lifo_c AS ( \
    SELECT j.id, j.payload, j.weight, j.timeout, j.group_id, j.priority, j.lifo, j.run_at \
    FROM xqueue_jobs AS j \
    WHERE j.namespace = $1 AND j.queue = $2 \
      AND j.group_id IS NULL AND j.lifo \
      AND j.state IN ('waiting','prioritized','delayed') \
      AND j.run_at <= $3 \
      AND (j.ttl IS NULL OR j.created_at + j.ttl >= $4) \
      AND ($5::TEXT[] = '{}' OR j.tags @> $5) \
      AND NOT EXISTS ( \
          SELECT 1 FROM xqueue_dependencies AS d \
          WHERE d.namespace = j.namespace AND d.job_id = j.id \
            AND NOT EXISTS ( \
                SELECT 1 FROM xqueue_completions AS c \
                WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id \
            ) \
      ) \
    ORDER BY j.priority DESC, j.id DESC \
    LIMIT $6 \
    FOR UPDATE OF j SKIP LOCKED \
), fifo_c AS ( \
    SELECT j.id, j.payload, j.weight, j.timeout, j.group_id, j.priority, j.lifo, j.run_at \
    FROM xqueue_jobs AS j \
    WHERE j.namespace = $1 AND j.queue = $2 \
      AND j.group_id IS NULL AND NOT j.lifo \
      AND j.state IN ('waiting','prioritized','delayed') \
      AND j.run_at <= $3 \
      AND (j.ttl IS NULL OR j.created_at + j.ttl >= $4) \
      AND ($5::TEXT[] = '{}' OR j.tags @> $5) \
      AND NOT EXISTS ( \
          SELECT 1 FROM xqueue_dependencies AS d \
          WHERE d.namespace = j.namespace AND d.job_id = j.id \
            AND NOT EXISTS ( \
                SELECT 1 FROM xqueue_completions AS c \
                WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id \
            ) \
      ) \
    ORDER BY j.priority DESC, j.run_at ASC, j.id ASC \
    LIMIT $6 \
    FOR UPDATE OF j SKIP LOCKED \
) \
SELECT id, payload, weight, timeout, group_id \
FROM (SELECT * FROM lifo_c UNION ALL SELECT * FROM fifo_c) AS merged \
ORDER BY priority DESC, \
         CASE WHEN lifo THEN 0 ELSE 1 END, \
         CASE WHEN lifo THEN id END DESC, \
         CASE WHEN NOT lifo THEN run_at END ASC, \
         id ASC \
LIMIT $6";

impl PostgresEngine {
    /// Select ready ungrouped candidates (`group_id IS NULL`) enforcing TTL & unmet dependencies.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn select_ungrouped_candidates_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        stmt: &tokio_postgres::Statement,
        queue: &str,
        now: i64,
        eligible_before: i64,
        capacity: i64,
        tags: &[String],
    ) -> XResult<Vec<ClaimCandidateRow>> {
        if capacity <= 0 {
            return Ok(Vec::new());
        }
        let rows = tx
            .query(
                stmt,
                &[&self.config.namespace, &queue, &eligible_before, &now, &tags, &capacity],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|r| ClaimCandidateRow {
                id: r.get(0),
                payload: r.get(1),
                weight: r.get(2),
                timeout: r.get(3),
                group_id: r.get(4),
            })
            .collect())
    }

    /// Select ready grouped candidates respecting round-robin `last_served`, per-group pause,
    /// rate limit, concurrency, TTL, unmet dependencies, tags, and `priority ASC, run_at ASC, group_order ASC, id ASC`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn select_grouped_candidates_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        now: i64,
        eligible_before: i64,
        capacity: i64,
        group_opts: Option<&GroupPullOptions>,
        tags: &[String],
    ) -> XResult<Vec<ClaimCandidateRow>> {
        if capacity <= 0 {
            return Ok(Vec::new());
        }
        let affinity: Option<String> = group_opts.and_then(|g| g.affinity.clone());
        let worker_conc: Option<i64> = group_opts.and_then(|g| g.concurrency).map(|c| c as i64);
        let worker_rate_max: Option<i64> = group_opts
            .and_then(|g| g.limit.as_ref())
            .map(|l| l.max as i64);
        let rows = tx
            .query(
                "WITH active AS (
                    SELECT group_id, COUNT(*)::bigint AS cnt
                    FROM xqueue_jobs
                    WHERE namespace = $1 AND queue = $2 AND group_id IS NOT NULL AND state = 'active'
                    GROUP BY group_id
                 ), capacities AS MATERIALIZED (
                    SELECT * FROM (
                        SELECT g.group_id, g.last_served, g.rate_count AS grp_rate_count,
                          COALESCE(g.rate_limit, $7::bigint) AS rate_limit_eff,
                          CASE WHEN COALESCE(g.rate_limit, $7::bigint) IS NULL THEN NULL
                            ELSE GREATEST(0, COALESCE(g.rate_limit, $7::bigint) - g.rate_count)
                          END AS rate_available,
                          LEAST($5::bigint,
                            CASE WHEN COALESCE(
                              CASE WHEN g.concurrency_expires_at IS NOT NULL AND g.concurrency_expires_at <= $4
                                   THEN NULL ELSE g.concurrency_limit::bigint END,
                              $8::bigint
                            ) IS NULL THEN $5::bigint
                            ELSE GREATEST(0, COALESCE(
                              CASE WHEN g.concurrency_expires_at IS NOT NULL AND g.concurrency_expires_at <= $4
                                   THEN NULL ELSE g.concurrency_limit::bigint END,
                              $8::bigint
                            ) - COALESCE(a.cnt, 0))
                            END
                          ) AS slot_available
                        FROM xqueue_group_state AS g
                        LEFT JOIN active AS a ON a.group_id = g.group_id
                        WHERE g.namespace = $1 AND g.queue = $2
                          AND ($6::text IS NULL OR g.group_id = $6::text)
                          AND g.paused = FALSE
                          AND (g.manual_rate_limit_until IS NULL OR g.manual_rate_limit_until <= $4)
                    ) AS cap
                    WHERE cap.slot_available > 0
                 ), ready AS (
                    SELECT cap.group_id, cap.last_served, cap.grp_rate_count, cap.rate_limit_eff,
                           cap.rate_available, tj.id, tj.run_at, tj.weight, tj.tags_match,
                           row_number() OVER (
                             PARTITION BY cap.group_id
                             ORDER BY tj.priority ASC, tj.run_at ASC, tj.group_order ASC, tj.id ASC
                           ) AS gpos
                    FROM capacities AS cap
                    CROSS JOIN LATERAL (
                        SELECT j.id, j.priority, j.run_at, j.group_order,
                               GREATEST(1, COALESCE(j.weight, 1)) AS weight,
                               ($9::TEXT[] = '{}' OR j.tags @> $9) AS tags_match
                        FROM xqueue_jobs AS j
                        WHERE j.namespace = $1 AND j.queue = $2 AND j.group_id = cap.group_id
                          AND j.state IN ('waiting','prioritized','delayed')
                          AND j.run_at <= $4
                          AND (j.ttl IS NULL OR j.created_at + j.ttl >= $4)
                          AND NOT EXISTS (
                              SELECT 1 FROM xqueue_dependencies AS d
                              WHERE d.namespace = j.namespace AND d.job_id = j.id
                                AND NOT EXISTS (
                                    SELECT 1 FROM xqueue_completions AS c
                                    WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id
                                )
                          )
                        ORDER BY j.priority ASC, j.run_at ASC, j.group_order ASC, j.id ASC
                        LIMIT cap.slot_available
                    ) AS tj
                 ), ordered_ready AS (
                    SELECT r.*,
                           MAX(r.run_at) OVER (PARTITION BY r.group_id ORDER BY r.gpos ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prefix_run_at,
                           BOOL_AND(r.tags_match) OVER (PARTITION BY r.group_id ORDER BY r.gpos ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prefix_tags,
                           SUM(r.weight) OVER (PARTITION BY r.group_id ORDER BY r.gpos ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prefix_weight
                    FROM ready AS r
                 ), selected AS MATERIALIZED (
                    SELECT id, group_id, gpos, last_served FROM ordered_ready
                    WHERE prefix_run_at <= $3 AND prefix_tags
                      AND (rate_available IS NULL OR prefix_weight <= rate_available
                           OR (gpos = 1 AND grp_rate_count = 0 AND rate_limit_eff > 0 AND weight > rate_limit_eff))
                    ORDER BY gpos ASC, last_served ASC, group_id ASC
                 )
                 SELECT locked.id, locked.payload, locked.weight, locked.timeout, locked.group_id
                 FROM selected
                 CROSS JOIN LATERAL (
                    SELECT j.* FROM xqueue_jobs AS j
                    WHERE j.namespace = $1 AND j.id = selected.id
                      AND j.state IN ('waiting','prioritized','delayed') AND j.run_at <= $3
                    FOR UPDATE OF j SKIP LOCKED
                 ) AS locked
                 LIMIT $5",
                &[
                    &self.config.namespace,
                    &queue,
                    &eligible_before,
                    &now,
                    &capacity,
                    &affinity,
                    &worker_rate_max,
                    &worker_conc,
                    &tags,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|r| ClaimCandidateRow {
                id: r.get(0),
                payload: r.get(1),
                weight: r.get(2),
                timeout: r.get(3),
                group_id: r.get(4),
            })
            .collect())
    }
}
