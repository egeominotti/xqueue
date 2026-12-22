//! PostgreSQL queue control operations (pause, resume, drain, obliterate, list, clean).

use super::PostgresEngine;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{JobState, now_ms};

impl PostgresEngine {
    pub(crate) async fn pause_impl(&self, queue: &str) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO bunqueue_queue_state(namespace, queue, paused) VALUES ($1, $2, TRUE)
                 ON CONFLICT(namespace, queue) DO UPDATE SET paused = TRUE",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn resume_impl(&self, queue: &str) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO bunqueue_queue_state(namespace, queue, paused) VALUES ($1, $2, FALSE)
                 ON CONFLICT(namespace, queue) DO UPDATE SET paused = FALSE",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        self.waiters.notify(queue, 8);
        Ok(())
    }

    pub(crate) async fn is_paused_impl(&self, queue: &str) -> XResult<bool> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT paused FROM bunqueue_queue_state WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row.map(|r| r.get(0)).unwrap_or(false))
    }

    pub(crate) async fn drain_impl(&self, queue: &str) -> XResult<usize> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "DELETE FROM bunqueue_jobs WHERE namespace = $1 AND queue = $2
                 AND state IN ('waiting','prioritized','delayed','waiting-children')",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n as usize)
    }

    pub(crate) async fn obliterate_impl(
        &self,
        queue: &str,
        force: bool,
        _count: Option<usize>,
    ) -> XResult<()> {
        let client = self.get_conn().await?;
        if !force {
            let active: i64 = client
                .query_one(
                    "SELECT COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND queue = $2 AND state = 'active'",
                    &[&self.config.namespace, &queue],
                )
                .await
                .map(|r| r.get(0))
                .unwrap_or(0);
            if active > 0 {
                return Err(XQueueError::domain(
                    format!("Cannot obliterate queue '{queue}' with active jobs"),
                    Some(ErrorCode::JobNotInState),
                ));
            }
        }
        client
            .execute(
                "DELETE FROM bunqueue_jobs WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let _ = client
            .execute(
                "DELETE FROM bunqueue_queue_state WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await;
        Ok(())
    }

    pub(crate) async fn list_queues_impl(&self) -> XResult<Vec<String>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT DISTINCT queue FROM (
                    SELECT queue FROM bunqueue_jobs WHERE namespace = $1
                    UNION
                    SELECT queue FROM bunqueue_queue_state WHERE namespace = $1
                 ) q ORDER BY queue ASC",
                &[&self.config.namespace],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }

    pub(crate) async fn clean_impl(
        &self,
        queue: &str,
        grace_ms: i64,
        state: Option<JobState>,
        limit: Option<usize>,
    ) -> XResult<Vec<String>> {
        let cutoff = now_ms().saturating_sub(grace_ms.max(0));
        let st = state.unwrap_or(JobState::Waiting).as_str().to_string();
        let lim = limit.unwrap_or(1000) as i64;
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "WITH target AS (
                    SELECT id FROM bunqueue_jobs
                    WHERE namespace = $1 AND queue = $2 AND state = $3 AND created_at <= $4
                    ORDER BY created_at ASC LIMIT $5
                 )
                 DELETE FROM bunqueue_jobs j USING target t
                 WHERE j.namespace = $1 AND j.id = t.id RETURNING j.id",
                &[&self.config.namespace, &queue, &st, &cutoff, &lim],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }
}
