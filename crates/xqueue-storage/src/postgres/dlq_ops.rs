//! PostgreSQL DLQ inspection, stats, retry, purge, removal, and retry_completed operations.

use super::PostgresEngine;
use super::codec::{decode_dlq_entry, decode_pg_job, encode_pg_job};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, DlqEntry, DlqFilter, DlqStats, FailureReason, JobState, now_ms};

impl PostgresEngine {
    async fn load_dlq_entries(&self, queue: &str, lim: i64) -> XResult<Vec<DlqEntry>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT payload, dlq_entry, error, completed_at, failure_reason FROM xqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND state = 'failed'
                 ORDER BY completed_at DESC NULLS LAST, id DESC LIMIT $3",
                &[&self.config.namespace, &queue, &lim],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let payload: Vec<u8> = r.get(0);
            let dlq_raw: Option<Vec<u8>> = r.get(1);
            if let Some(b) = dlq_raw
                && let Some(mut entry) = decode_dlq_entry(&b)
            {
                if entry.job.data_msgpack.is_empty()
                    && let Ok(decoded_job) = decode_pg_job(&payload)
                {
                    entry.job.data_msgpack = decoded_job.data_msgpack;
                }
                out.push(entry);
                continue;
            }
            let job = decode_pg_job(&payload)?;
            let err: Option<String> = r.get(2);
            let ts: i64 = r.get::<_, Option<i64>>(3).unwrap_or_else(now_ms);
            let reason_s: Option<String> = r.get(4);
            let reason = match reason_s.as_deref() {
                Some("max_attempts_exceeded") => FailureReason::MaxAttemptsExceeded,
                Some("timeout") => FailureReason::Timeout,
                Some("stalled") => FailureReason::Stalled,
                Some("ttl_expired") => FailureReason::TtlExpired,
                Some("worker_lost") => FailureReason::WorkerLost,
                Some("unknown") => FailureReason::Unknown,
                _ => FailureReason::ExplicitFail,
            };
            out.push(xqueue_core::dlq::build_dlq_entry(
                job,
                reason,
                err,
                ts,
                vec![],
            ));
        }
        Ok(out)
    }

    pub(crate) async fn get_dlq_impl(
        &self,
        queue: &str,
        count: Option<usize>,
        mut filter: Option<DlqFilter>,
    ) -> XResult<Vec<DlqEntry>> {
        let entries = self.load_dlq_entries(queue, 10_000).await?;
        let cfg = self.get_dlq_config_impl(queue).await.unwrap_or_default();
        let mut dlq = xqueue_core::dlq::QueueDlq::new(cfg);
        for e in entries {
            dlq.push(e);
        }
        if let Some(c) = count {
            let f = filter.get_or_insert_with(DlqFilter::default);
            if f.limit.is_none() {
                f.limit = Some(c);
            }
        }
        Ok(dlq.list(filter.as_ref(), now_ms()))
    }

    pub(crate) async fn get_dlq_stats_impl(&self, queue: &str) -> XResult<DlqStats> {
        let entries = self.load_dlq_entries(queue, 10_000).await?;
        let cfg = self.get_dlq_config_impl(queue).await.unwrap_or_default();
        let mut dlq = xqueue_core::dlq::QueueDlq::new(cfg);
        for e in entries {
            dlq.push(e);
        }
        Ok(dlq.stats_for_queue(queue, now_ms()))
    }

    pub(crate) async fn retry_dlq_impl(
        &self,
        queue: &str,
        job_id: Option<&CompactJobId>,
        count: Option<usize>,
        _filter: Option<DlqFilter>,
    ) -> XResult<usize> {
        let now = now_ms();
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = if let Some(jid) = job_id {
            tx.query(
                "SELECT id, payload FROM xqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND id = $3 AND state = 'failed' FOR UPDATE",
                &[&self.config.namespace, &queue, &jid.to_string_owned()],
            )
            .await
        } else {
            let lim = count.unwrap_or(1000) as i64;
            tx.query(
                "SELECT id, payload FROM xqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND state = 'failed'
                 ORDER BY created_at ASC LIMIT $3 FOR UPDATE SKIP LOCKED",
                &[&self.config.namespace, &queue, &lim],
            )
            .await
        }
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut n = 0usize;
        for r in rows {
            let id_s: String = r.get(0);
            let payload: Vec<u8> = r.get(1);
            let mut job = decode_pg_job(&payload)?;
            job.attempts = 0;
            job.run_at = now;
            job.started_at = None;
            job.completed_at = None;
            job.failed_reason = None;
            let next_st = if job.priority > 0.0 && job.group_id.is_none() {
                "prioritized"
            } else {
                "waiting"
            };
            job.state = JobState::from_str_opt(next_st);
            let new_payload = encode_pg_job(&job);
            tx.execute(
                "UPDATE xqueue_jobs
                 SET state = $1, payload = $2, attempts = 0, run_at = $3,
                     started_at = NULL, completed_at = NULL, error = NULL, failure_reason = NULL, dlq_entry = NULL
                 WHERE namespace = $4 AND id = $5",
                &[&next_st, &new_payload, &now, &self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
            n += 1;
        }
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        if n > 0 {
            self.waiters.notify(queue, n);
        }
        Ok(n)
    }

    pub(crate) async fn purge_dlq_impl(&self, queue: &str) -> XResult<usize> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "DELETE FROM xqueue_jobs WHERE namespace = $1 AND queue = $2 AND state = 'failed'",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n as usize)
    }

    pub(crate) async fn remove_dlq_job_impl(
        &self,
        queue: &str,
        job_id: &CompactJobId,
    ) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "DELETE FROM xqueue_jobs WHERE namespace = $1 AND queue = $2 AND id = $3 AND state = 'failed'",
                &[&self.config.namespace, &queue, &job_id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }

    pub(crate) async fn retry_completed_impl(
        &self,
        queue: &str,
        id: Option<&CompactJobId>,
        count: Option<usize>,
        _timestamp: Option<i64>,
    ) -> XResult<usize> {
        let now = now_ms();
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = if let Some(jid) = id {
            tx.query(
                "SELECT id, payload FROM xqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND id = $3 AND state = 'completed' FOR UPDATE",
                &[&self.config.namespace, &queue, &jid.to_string_owned()],
            )
            .await
        } else {
            let lim = count.unwrap_or(100) as i64;
            tx.query(
                "SELECT id, payload FROM xqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND state = 'completed'
                 LIMIT $3 FOR UPDATE SKIP LOCKED",
                &[&self.config.namespace, &queue, &lim],
            )
            .await
        }
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut n = 0usize;
        for r in rows {
            let id_s: String = r.get(0);
            let payload: Vec<u8> = r.get(1);
            let mut job = decode_pg_job(&payload)?;
            job.attempts = 0;
            job.run_at = now;
            job.started_at = None;
            job.completed_at = None;
            let next_st = if job.priority > 0.0 && job.group_id.is_none() {
                "prioritized"
            } else {
                "waiting"
            };
            job.state = JobState::from_str_opt(next_st);
            let new_payload = encode_pg_job(&job);
            tx.execute(
                "UPDATE xqueue_jobs
                 SET state = $1, payload = $2, attempts = 0, run_at = $3, started_at = NULL, completed_at = NULL
                 WHERE namespace = $4 AND id = $5",
                &[&next_st, &new_payload, &now, &self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
            n += 1;
        }
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        if n > 0 {
            self.waiters.notify(queue, n);
        }
        Ok(n)
    }
}
