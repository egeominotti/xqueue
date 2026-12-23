//! PostgreSQL `KeepJobs` retention (`age`, `count`, `limit`) for `completed` and `failed` jobs,
//! protecting live dependency consumers (`xqueue_dependencies`), matching `keepJobsRetention.ts:161-271`.

use super::PostgresEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{DEFAULT_KEEP_JOBS_LIMIT, KeepJobsPolicy, now_ms};

const MAX_SAFE_AGE_DELTA_MS: i64 = 4_000_000_000_000_000;

/// Parse a `KeepJobsPolicy` into `(max_count, max_age_ms, age_limit)` if pruning is required.
pub(crate) fn parse_pg_keep_jobs_prune(
    policy: &KeepJobsPolicy,
) -> Option<(Option<i64>, Option<i64>, i64)> {
    match policy {
        KeepJobsPolicy::Bool(_) => None,
        KeepJobsPolicy::Count(c) if *c <= 0 => None,
        KeepJobsPolicy::Count(c) => Some((Some(*c), None, DEFAULT_KEEP_JOBS_LIMIT as i64)),
        KeepJobsPolicy::Rule { age, count, limit } => {
            if *count == Some(0) {
                return None;
            }
            let max_count = count.filter(|&c| c > 0);
            let max_age_ms = age
                .filter(|a| a.is_finite() && *a >= 0.0)
                .map(|a| (a * 1000.0).round() as i64)
                .filter(|&d| d.abs() < MAX_SAFE_AGE_DELTA_MS);
            if max_count.is_none() && max_age_ms.is_none() {
                return None;
            }
            let age_limit = limit
                .map(|l| l.max(1))
                .unwrap_or(DEFAULT_KEEP_JOBS_LIMIT as i64);
            Some((max_count, max_age_ms, age_limit))
        }
    }
}

impl PostgresEngine {
    /// Returns true if `job_id` has any live consumer in `xqueue_dependencies`.
    pub(crate) async fn is_protected_dep_target_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        job_id: &str,
    ) -> XResult<bool> {
        let protected: bool = tx
            .query_one(
                "SELECT EXISTS (
                    SELECT 1 FROM xqueue_dependencies AS d
                    JOIN xqueue_jobs AS c
                      ON c.namespace = d.namespace AND c.id = d.job_id
                    WHERE d.namespace = $1 AND d.dependency_id = $2
                      AND c.state IN ('waiting','prioritized','delayed','waiting-children','active')
                 )",
                &[&self.config.namespace, &job_id],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(protected)
    }

    async fn has_keep_jobs_overflow(
        &self,
        queue: &str,
        state: &str,
        max_count: Option<i64>,
        max_age_ms: Option<i64>,
    ) -> XResult<bool> {
        let check_age = max_age_ms.is_some();
        let age_delta = max_age_ms.unwrap_or(0);
        let check_count = max_count.is_some();
        let count_off = max_count.unwrap_or(0);
        let client = self.get_conn().await?;
        let needs_prune: bool = client
            .query_one(
                "WITH clock AS MATERIALIZED (
                    SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms
                 )
                 SELECT (
                    ($4::boolean AND EXISTS (
                        SELECT 1 FROM xqueue_jobs, clock
                        WHERE namespace = $1 AND queue = $2 AND state = $3
                          AND COALESCE(completed_at, created_at) <= clock.now_ms - $5::bigint
                    ))
                    OR
                    ($6::boolean AND EXISTS (
                        SELECT 1 FROM xqueue_jobs
                        WHERE namespace = $1 AND queue = $2 AND state = $3
                        ORDER BY COALESCE(completed_at, created_at) DESC, id DESC
                        OFFSET $7::bigint
                        LIMIT 1
                    ))
                 )",
                &[
                    &self.config.namespace,
                    &queue,
                    &state,
                    &check_age,
                    &age_delta,
                    &check_count,
                    &count_off,
                ],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(needs_prune)
    }

    async fn delete_unprotected_rows_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        candidate_ids: &[String],
        delete_completions: bool,
    ) -> XResult<usize> {
        if candidate_ids.is_empty() {
            return Ok(0);
        }
        // Filter out any candidate with a live consumer in xqueue_dependencies not in candidate_ids
        let rows = tx
            .query(
                "SELECT c.id FROM unnest($2::TEXT[]) AS c(id)
                 WHERE NOT EXISTS (
                    SELECT 1 FROM xqueue_dependencies AS d
                    JOIN xqueue_jobs AS consumer
                      ON consumer.namespace = d.namespace AND consumer.id = d.job_id
                    WHERE d.namespace = $1 AND d.dependency_id = c.id
                      AND consumer.state IN ('waiting','prioritized','delayed','waiting-children','active')
                      AND consumer.id <> ALL($2::TEXT[])
                 )",
                &[&self.config.namespace, &candidate_ids],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let deletable: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
        if deletable.is_empty() {
            return Ok(0);
        }

        let ns = &self.config.namespace;
        let _ = tx
            .execute(
                "DELETE FROM xqueue_job_logs WHERE namespace = $1 AND job_id = ANY($2)",
                &[ns, &deletable],
            )
            .await;
        let _ = tx
            .execute(
                "DELETE FROM xqueue_job_streams WHERE namespace = $1 AND job_id = ANY($2)",
                &[ns, &deletable],
            )
            .await;
        let _ = tx
            .execute(
                "DELETE FROM xqueue_flow_failures WHERE namespace = $1 AND parent_id = ANY($2)",
                &[ns, &deletable],
            )
            .await;
        let _ = tx
            .execute(
                "DELETE FROM xqueue_dependencies WHERE namespace = $1 AND job_id = ANY($2)",
                &[ns, &deletable],
            )
            .await;
        if delete_completions {
            let _ = tx
                .execute(
                    "DELETE FROM xqueue_completions WHERE namespace = $1 AND job_id = ANY($2)",
                    &[ns, &deletable],
                )
                .await;
        }
        let deleted = tx
            .execute(
                "DELETE FROM xqueue_jobs WHERE namespace = $1 AND id = ANY($2)",
                &[ns, &deletable],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(deleted as usize)
    }

    /// Enforce `KeepJobsPolicy` (`age` capped by `limit`, `count` excess uncapped by `limit`,
    /// protecting live dependency consumers) for `state` (`"completed"` or `"failed"`).
    pub(crate) async fn enforce_keep_jobs_retention(
        &self,
        queue: &str,
        state: &str,
        policy: &KeepJobsPolicy,
    ) -> XResult<usize> {
        let Some((max_count, max_age_ms, age_limit)) = parse_pg_keep_jobs_prune(policy) else {
            return Ok(0);
        };
        if !self
            .has_keep_jobs_overflow(queue, state, max_count, max_age_ms)
            .await?
        {
            return Ok(0);
        }

        let delete_completions = state == "completed";
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let lock_key = format!("{}:{}:{}:keepjobs", self.config.namespace, queue, state);
        tx.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", &[&lock_key])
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

        let mut total_deleted = 0usize;
        // 1. Age pass — capped by `age_limit` (default 1000)
        if let Some(age_ms) = max_age_ms {
            let cutoff = now.saturating_sub(age_ms);
            let rows = tx
                .query(
                    "SELECT id FROM xqueue_jobs
                     WHERE namespace = $1 AND queue = $2 AND state = $3
                       AND COALESCE(completed_at, created_at) <= $4
                     ORDER BY COALESCE(completed_at, created_at) ASC, id ASC
                     LIMIT $5
                     FOR UPDATE",
                    &[&self.config.namespace, &queue, &state, &cutoff, &age_limit],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            let ids: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
            total_deleted += self
                .delete_unprotected_rows_tx(&tx, &ids, delete_completions)
                .await?;
        }

        // 2. Count pass — excess beyond `max_count`, UNCAPPED by `limit`!
        if let Some(keep) = max_count {
            let rows = tx
                .query(
                    "SELECT id FROM xqueue_jobs
                     WHERE namespace = $1 AND queue = $2 AND state = $3
                     ORDER BY COALESCE(completed_at, created_at) DESC, id DESC
                     OFFSET $4
                     FOR UPDATE",
                    &[&self.config.namespace, &queue, &state, &keep],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            let ids: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
            total_deleted += self
                .delete_unprotected_rows_tx(&tx, &ids, delete_completions)
                .await?;
        }

        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(total_deleted)
    }
}
