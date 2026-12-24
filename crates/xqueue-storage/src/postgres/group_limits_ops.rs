//! PostgreSQL job group counts, rate limits, concurrency limits, and pause controls.

use super::PostgresEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{GroupRateLimit, now_ms};

impl PostgresEngine {
    pub(crate) async fn get_group_jobs_count_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<usize> {
        let client = self.get_conn().await?;
        let c: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM xqueue_jobs WHERE namespace = $1 AND queue = $2 AND group_id = $3 AND state IN ('waiting','prioritized','delayed')",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(c.max(0) as usize)
    }

    pub(crate) async fn get_groups_jobs_count_impl(
        &self,
        queue: &str,
        max_count: Option<usize>,
    ) -> XResult<usize> {
        let client = self.get_conn().await?;
        let c: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM xqueue_jobs WHERE namespace = $1 AND queue = $2 AND group_id IS NOT NULL AND state IN ('waiting','prioritized','delayed')",
                &[&self.config.namespace, &queue],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let n = c.max(0) as usize;
        Ok(max_count.map_or(n, |m| n.min(m)))
    }

    pub(crate) async fn get_group_active_count_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<usize> {
        let client = self.get_conn().await?;
        let c: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM xqueue_jobs WHERE namespace = $1 AND queue = $2 AND group_id = $3 AND state = 'active'",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(c.max(0) as usize)
    }

    pub(crate) async fn set_group_rate_limit_impl(
        &self,
        queue: &str,
        group_id: &str,
        max: u64,
        duration: i64,
    ) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO xqueue_group_state(namespace, queue, group_id, rate_limit, rate_duration_ms)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT(namespace, queue, group_id) DO UPDATE SET rate_limit = excluded.rate_limit, rate_duration_ms = excluded.rate_duration_ms",
                &[
                    &self.config.namespace,
                    &queue,
                    &group_id,
                    &(max as i64),
                    &duration,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn get_group_rate_limit_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<GroupRateLimit>> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT rate_limit, rate_duration_ms FROM xqueue_group_state WHERE namespace = $1 AND queue = $2 AND group_id = $3",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row.and_then(|r| {
            let m: Option<i64> = r.get(0);
            let d: Option<i64> = r.get(1);
            Some(GroupRateLimit {
                max: m? as u64,
                duration: d?,
            })
        }))
    }

    pub(crate) async fn remove_group_rate_limit_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "UPDATE xqueue_group_state SET rate_limit = NULL, rate_duration_ms = NULL WHERE namespace = $1 AND queue = $2 AND group_id = $3 AND rate_limit IS NOT NULL",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }

    pub(crate) async fn get_group_rate_limit_ttl_impl(
        &self,
        queue: &str,
        group_id: &str,
        _max_jobs: Option<u64>,
    ) -> XResult<i64> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT manual_rate_limit_until FROM xqueue_group_state WHERE namespace = $1 AND queue = $2 AND group_id = $3",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row
            .and_then(|r| r.get::<_, Option<i64>>(0))
            .map(|u| (u - now_ms()).max(0))
            .unwrap_or(0))
    }

    pub(crate) async fn set_group_concurrency_impl(
        &self,
        queue: &str,
        group_id: &str,
        concurrency: usize,
        ttl_seconds: Option<f64>,
    ) -> XResult<()> {
        let exp = ttl_seconds
            .filter(|t| t.is_finite() && *t > 0.0)
            .map(|s| now_ms().saturating_add((s * 1000.0).floor() as i64));
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO xqueue_group_state(namespace, queue, group_id, concurrency_limit, concurrency_expires_at)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT(namespace, queue, group_id) DO UPDATE SET concurrency_limit = excluded.concurrency_limit, concurrency_expires_at = excluded.concurrency_expires_at",
                &[
                    &self.config.namespace,
                    &queue,
                    &group_id,
                    &(concurrency as i32),
                    &exp,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn get_group_concurrency_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<Option<usize>> {
        let now = now_ms();
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT concurrency_limit, concurrency_expires_at FROM xqueue_group_state WHERE namespace = $1 AND queue = $2 AND group_id = $3",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row
            .and_then(|r| {
                let exp: Option<i64> = r.get(1);
                if exp.is_some_and(|e| e <= now) {
                    return None;
                }
                r.get::<_, Option<i32>>(0)
            })
            .map(|v| v as usize))
    }

    pub(crate) async fn remove_group_concurrency_impl(
        &self,
        queue: &str,
        group_id: &str,
    ) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "UPDATE xqueue_group_state SET concurrency_limit = NULL, concurrency_expires_at = NULL WHERE namespace = $1 AND queue = $2 AND group_id = $3 AND concurrency_limit IS NOT NULL",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }

    pub(crate) async fn pause_group_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
        let client = self.get_conn().await?;
        let was_paused = self.is_group_paused_impl(queue, group_id).await?;
        client
            .execute(
                "INSERT INTO xqueue_group_state(namespace, queue, group_id, paused) VALUES ($1, $2, $3, TRUE)
                 ON CONFLICT(namespace, queue, group_id) DO UPDATE SET paused = TRUE",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(!was_paused)
    }

    pub(crate) async fn resume_group_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "UPDATE xqueue_group_state SET paused = FALSE WHERE namespace = $1 AND queue = $2 AND group_id = $3 AND paused = TRUE",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }

    pub(crate) async fn is_group_paused_impl(&self, queue: &str, group_id: &str) -> XResult<bool> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT paused FROM xqueue_group_state WHERE namespace = $1 AND queue = $2 AND group_id = $3",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row.map(|r| r.get(0)).unwrap_or(false))
    }

    pub(crate) async fn rate_limit_group_impl(
        &self,
        queue: &str,
        group_id: &str,
        duration_ms: i64,
    ) -> XResult<()> {
        let until = now_ms().saturating_add(duration_ms.max(0));
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO xqueue_group_state(namespace, queue, group_id, manual_rate_limit_until) VALUES ($1, $2, $3, $4)
                 ON CONFLICT(namespace, queue, group_id) DO UPDATE SET manual_rate_limit_until = excluded.manual_rate_limit_until",
                &[&self.config.namespace, &queue, &group_id, &until],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }
}
