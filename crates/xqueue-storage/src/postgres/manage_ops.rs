//! PostgreSQL job cancellation, mutation, promotion, and state movement operations.

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_pg_job};
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{CompactJobId, FieldsToUpdate, JobState, now_ms};

impl PostgresEngine {
    pub(crate) async fn cancel_impl(&self, id: &CompactJobId) -> XResult<()> {
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let id_s = id.to_string_owned();
        let row = tx
            .query_opt(
                "SELECT state FROM xqueue_jobs WHERE namespace = $1 AND id = $2 FOR UPDATE",
                &[&self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(r) = row else {
            return Err(XQueueError::not_found(
                "Job not found or cannot be cancelled",
            ));
        };
        let st: String = r.get(0);
        if matches!(st.as_str(), "active" | "failed") {
            return Err(XQueueError::domain(
                format!("Job cannot be cancelled: not in queue (current state: {st})"),
                Some(ErrorCode::JobNotInState),
            ));
        }
        tx.execute(
            "DELETE FROM xqueue_jobs WHERE namespace = $1 AND id = $2",
            &[&self.config.namespace, &id_s],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn update_progress_impl(
        &self,
        id: &CompactJobId,
        progress: u8,
        message: Option<String>,
    ) -> XResult<()> {
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let id_s = id.to_string_owned();
        let row = tx
            .query_opt(
                "SELECT state, payload FROM xqueue_jobs WHERE namespace = $1 AND id = $2 FOR UPDATE",
                &[&self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(r) = row else {
            return Err(XQueueError::not_found("Job not found"));
        };
        let st: String = r.get(0);
        if st != "active" {
            return Err(XQueueError::domain(
                "Job is not active",
                Some(ErrorCode::JobNotInState),
            ));
        }
        let mut job = decode_pg_job(&r.get::<_, Vec<u8>>(1))?;
        job.progress = progress;
        job.progress_message = message;
        let payload = encode_pg_job(&job);
        tx.execute(
            "UPDATE xqueue_jobs SET payload = $1, last_heartbeat = $2 WHERE namespace = $3 AND id = $4",
            &[&payload, &now_ms(), &self.config.namespace, &id_s],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn update_result_impl(
        &self,
        id: &CompactJobId,
        result_msgpack: Box<[u8]>,
        token: Option<&str>,
    ) -> XResult<bool> {
        let client = self.get_conn().await?;
        let updated = client
            .execute(
                "UPDATE xqueue_jobs SET result = $1 WHERE namespace = $2 AND id = $3 AND state = 'active' AND (lease_token IS NULL OR lease_token = $4)",
                &[&result_msgpack.as_ref(), &self.config.namespace, &id.to_string_owned(), &token],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(updated > 0)
    }

    pub(crate) async fn update_job_data_impl(&self, id: &CompactJobId, data_msgpack: Box<[u8]>) -> XResult<()> {
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let id_s = id.to_string_owned();
        let row = tx
            .query_opt(
                "SELECT payload FROM xqueue_jobs WHERE namespace = $1 AND id = $2 FOR UPDATE",
                &[&self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(r) = row else {
            return Err(XQueueError::not_found("Job not found"));
        };
        let mut job = decode_pg_job(&r.get::<_, Vec<u8>>(0))?;
        job.data_msgpack = data_msgpack;
        let payload = encode_pg_job(&job);
        tx.execute(
            "UPDATE xqueue_jobs SET payload = $1 WHERE namespace = $2 AND id = $3",
            &[&payload, &self.config.namespace, &id_s],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn update_parent_impl(&self, child_id: &CompactJobId, parent_id: &CompactJobId) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "UPDATE xqueue_jobs SET parent_id = $1 WHERE namespace = $2 AND id = $3",
                &[&parent_id.to_string_owned(), &self.config.namespace, &child_id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn change_priority_impl(&self, id: &CompactJobId, priority: f64, lifo: Option<bool>) -> XResult<()> {
        let client = self.get_conn().await?;
        client
            .execute(
                "UPDATE xqueue_jobs SET priority = $1, lifo = COALESCE($2, lifo),
                 state = CASE WHEN state IN ('waiting', 'prioritized') AND group_id IS NULL THEN
                     CASE WHEN $1::double precision > 0.0 THEN 'prioritized' ELSE 'waiting' END ELSE state END
                 WHERE namespace = $3 AND id = $4",
                &[&priority, &lifo, &self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn promote_impl(&self, id: &CompactJobId) -> XResult<()> {
        let now = now_ms();
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "UPDATE xqueue_jobs
                 SET state = CASE WHEN priority > 0 AND group_id IS NULL THEN 'prioritized' ELSE 'waiting' END,
                     run_at = $1
                 WHERE namespace = $2 AND id = $3 AND state = 'delayed'",
                &[&now, &self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if n == 0 {
            return Err(XQueueError::not_found("Delayed job not found"));
        }
        Ok(())
    }

    pub(crate) async fn promote_jobs_impl(
        &self,
        queue: &str,
        count: Option<usize>,
    ) -> XResult<usize> {
        let now = now_ms();
        let lim = count.unwrap_or(10_000) as i64;
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "WITH target AS (
                    SELECT id FROM xqueue_jobs WHERE namespace = $1 AND queue = $2 AND state = 'delayed'
                    ORDER BY run_at ASC LIMIT $3 FOR UPDATE SKIP LOCKED
                 )
                 UPDATE xqueue_jobs j
                 SET state = CASE WHEN j.priority > 0 AND j.group_id IS NULL THEN 'prioritized' ELSE 'waiting' END,
                     run_at = $4
                 FROM target t WHERE j.namespace = $1 AND j.id = t.id",
                &[&self.config.namespace, &queue, &lim, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n as usize)
    }

    pub(crate) async fn move_to_delayed_impl(
        &self,
        id: &CompactJobId,
        delay_ms: i64,
        token: Option<&str>,
        _fields: Option<FieldsToUpdate>,
        _skip_attempt: bool,
    ) -> XResult<()> {
        let now = now_ms();
        let run_at = now.saturating_add(delay_ms.max(0));
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "WITH clk AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
                 UPDATE xqueue_jobs SET state = 'delayed', run_at = $1,
                 started_at = NULL, lease_owner = NULL, lease_token = NULL, lease_until = NULL,
                 lease_duration_ms = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                 version = version + 1
                 WHERE namespace = $2 AND id = $3
                   AND state IN ('waiting','prioritized','delayed','active')
                   AND (
                     state != 'active'
                     OR (
                       COALESCE(lease_until, 0) > (SELECT now_ms FROM clk)
                       AND (lease_token IS NULL OR lease_token = $4)
                     )
                   )",
                &[&run_at, &self.config.namespace, &id.to_string_owned(), &token],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if n == 0 {
            return Err(XQueueError::domain(
                "Job is not active",
                Some(ErrorCode::JobNotInState),
            ));
        }
        Ok(())
    }

    pub(crate) async fn move_to_wait_impl(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        _required_state: Option<JobState>,
        _fields: Option<FieldsToUpdate>,
        reset_attempts_made: bool,
        _reset_attempts_started: bool,
    ) -> XResult<()> {
        let now = now_ms();
        let client = self.get_conn().await?;
        client
            .execute(
                "UPDATE xqueue_jobs
                 SET state = CASE WHEN priority > 0 AND group_id IS NULL THEN 'prioritized' ELSE 'waiting' END,
                     run_at = $1,
                 attempts = CASE WHEN $2 THEN 0 ELSE attempts END,
                 started_at = NULL, lease_owner = NULL, lease_token = NULL, lease_until = NULL
                 WHERE namespace = $3 AND id = $4
                   AND (state != 'active' OR lease_token IS NULL OR lease_token = $5)",
                &[
                    &now,
                    &reset_attempts_made,
                    &self.config.namespace,
                    &id.to_string_owned(),
                    &token,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn move_to_waiting_children_impl(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        _child: Option<(CompactJobId, String)>,
    ) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "UPDATE xqueue_jobs SET state = 'waiting-children', started_at = NULL,
                 lease_owner = NULL, lease_token = NULL, lease_until = NULL
                 WHERE namespace = $1 AND id = $2 AND state = 'active'
                   AND (lease_token IS NULL OR lease_token = $3)",
                &[&self.config.namespace, &id.to_string_owned(), &token],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }
}
