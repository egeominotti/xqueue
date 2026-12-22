//! PostgreSQL `wait_job`, dependency removal, deduplication key removal, change_delay, and discard ops.

use super::PostgresEngine;
use std::time::Duration;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, JobState, MAX_WAIT_JOB_TIMEOUT_MS};

impl PostgresEngine {
    pub(crate) async fn wait_job_impl(
        &self,
        id: &CompactJobId,
        timeout_ms: u64,
    ) -> XResult<(bool, Option<Box<[u8]>>)> {
        let clamped = timeout_ms.min(MAX_WAIT_JOB_TIMEOUT_MS);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(clamped);
        loop {
            if let Some(res) = self.get_result_impl(id).await? {
                return Ok((true, Some(res)));
            }
            match self.get_state_impl(id).await? {
                JobState::Completed => return Ok((true, self.get_result_impl(id).await?)),
                JobState::Failed => return Ok((false, None)),
                JobState::Unknown => {
                    let client = self.get_conn().await?;
                    let row = client
                        .query_opt(
                            "SELECT result FROM bunqueue_completions WHERE namespace = $1 AND job_id = $2",
                            &[&self.config.namespace, &id.to_string_owned()],
                        )
                        .await
                        .map_err(|e| XQueueError::Storage(e.to_string()))?;
                    if let Some(r) = row {
                        return Ok((
                            true,
                            r.get::<_, Option<Vec<u8>>>(0).map(Vec::into_boxed_slice),
                        ));
                    }
                    return Err(XQueueError::not_found("Job not found"));
                }
                _ => {}
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok((false, None));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub(crate) async fn remove_child_dependency_impl(&self, id: &CompactJobId) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "DELETE FROM bunqueue_dependencies WHERE namespace = $1 AND dependency_id = $2",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }

    pub(crate) async fn remove_unprocessed_children_impl(&self, id: &CompactJobId) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "DELETE FROM bunqueue_jobs WHERE namespace = $1 AND parent_id = $2
                 AND state IN ('waiting','prioritized','delayed','waiting-children')",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn remove_deduplication_key_impl(
        &self,
        queue: &str,
        dedup_id: &str,
    ) -> XResult<usize> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "UPDATE bunqueue_jobs SET unique_key = NULL, unique_expires_at = NULL
                 WHERE namespace = $1 AND queue = $2 AND unique_key = $3",
                &[&self.config.namespace, &queue, &dedup_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n as usize)
    }

    pub(crate) async fn remove_job_deduplication_key_impl(
        &self,
        id: &CompactJobId,
    ) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "UPDATE bunqueue_jobs SET unique_key = NULL, unique_expires_at = NULL
                 WHERE namespace = $1 AND id = $2 AND unique_key IS NOT NULL",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }

    pub(crate) async fn change_delay_impl(
        &self,
        id: &CompactJobId,
        delay_ms: i64,
        token: Option<&str>,
    ) -> XResult<()> {
        self.move_to_delayed_impl(id, delay_ms, token, None, true)
            .await
    }

    pub(crate) async fn discard_impl(&self, id: &CompactJobId, token: Option<&str>) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "UPDATE bunqueue_jobs SET state = 'failed', error = 'Discarded', failure_reason = 'explicit_fail',
                 lease_owner = NULL, lease_token = NULL, lease_until = NULL
                 WHERE namespace = $1 AND id = $2
                   AND (state != 'active' OR lease_token IS NULL OR lease_token = $3)",
                &[&self.config.namespace, &id.to_string_owned(), &token],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }
}
