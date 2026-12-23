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
                            "SELECT result FROM xqueue_completions WHERE namespace = $1 AND job_id = $2",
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
                "DELETE FROM xqueue_dependencies WHERE namespace = $1 AND dependency_id = $2",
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
                "DELETE FROM xqueue_jobs WHERE namespace = $1 AND parent_id = $2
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
                "UPDATE xqueue_jobs SET unique_key = NULL, unique_expires_at = NULL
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
                "UPDATE xqueue_jobs SET unique_key = NULL, unique_expires_at = NULL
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
                "UPDATE xqueue_jobs SET state = 'failed', error = 'Discarded', failure_reason = 'explicit_fail',
                 lease_owner = NULL, lease_token = NULL, lease_until = NULL
                 WHERE namespace = $1 AND id = $2
                   AND (state != 'active' OR lease_token IS NULL OR lease_token = $3)",
                &[&self.config.namespace, &id.to_string_owned(), &token],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Release unrenewed active jobs claimed by a disconnected client back to waiting.
    pub(crate) async fn release_client_jobs_impl(&self, client_id: &str) -> XResult<usize> {
        self.workers.unregister_by_client(client_id);
        let Some(entries) = self.client_jobs.write().remove(client_id) else {
            return Ok(0);
        };
        if entries.is_empty() {
            return Ok(0);
        }
        let Ok(client) = self.get_conn().await else {
            return Ok(0);
        };
        let mut released = 0usize;
        let mut wake_queues = Vec::new();
        for (jid, tok) in entries {
            let row = client
                .query_opt(
                    "UPDATE xqueue_jobs
                     SET state = CASE WHEN priority > 0 AND group_id IS NULL THEN 'prioritized' ELSE 'waiting' END,
                         started_at = NULL, last_heartbeat = NULL,
                         lease_owner = NULL, lease_token = NULL, lease_until = NULL,
                         lease_duration_ms = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                         version = version + 1
                     WHERE namespace = $1 AND id = $2 AND state = 'active' AND lease_renewals = 0
                       AND ($3::TEXT IS NULL OR lease_token = $3)
                     RETURNING queue",
                    &[&self.config.namespace, &jid, &tok],
                )
                .await
                .ok()
                .flatten();
            if let Some(r) = row {
                let q: String = r.get(0);
                let _ = client
                    .execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[&q])
                    .await;
                wake_queues.push(q);
                released += 1;
            }
        }
        for q in wake_queues {
            self.waiters.notify(&q, 1);
        }
        Ok(released)
    }
}
