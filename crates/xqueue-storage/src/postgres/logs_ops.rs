//! PostgreSQL job log operations (1-RTT PL/pgSQL `bunqueue_add_job_log` & `bunqueue_clear_job_logs`).

use super::PostgresEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, JobLogEntry, now_ms};

impl PostgresEngine {
    pub(crate) async fn add_log_impl(
        &self,
        id: &CompactJobId,
        message: String,
        level: String,
        keep_logs: Option<usize>,
    ) -> XResult<bool> {
        let client = self.get_conn().await?;
        let kl = keep_logs.map(|v| v as i32);
        let ok: bool = client
            .query_one(
                "SELECT bunqueue_add_job_log($1, $2, $3, $4, $5, $6)",
                &[
                    &self.config.namespace,
                    &id.to_string_owned(),
                    &level,
                    &message,
                    &now_ms(),
                    &kl,
                ],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if !ok {
            return Err(XQueueError::not_found(format!("Job {id} not found")));
        }
        Ok(true)
    }

    pub(crate) async fn get_logs_impl(
        &self,
        id: &CompactJobId,
        start: Option<usize>,
        end: Option<i64>,
        asc: bool,
    ) -> XResult<(Vec<JobLogEntry>, usize)> {
        let client = self.get_conn().await?;
        let dir = if asc { "ASC" } else { "DESC" };
        let sql = format!(
            "SELECT created_at, level, message FROM bunqueue_job_logs
             WHERE namespace = $1 AND job_id = $2 ORDER BY id {dir}"
        );
        let rows = client
            .query(&sql, &[&self.config.namespace, &id.to_string_owned()])
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let all: Vec<JobLogEntry> = rows
            .into_iter()
            .map(|r| JobLogEntry {
                timestamp: r.get(0),
                level: r.get(1),
                message: r.get(2),
            })
            .collect();
        let total = all.len();
        let sliced = xqueue_core::relay::slice_inclusive(
            &all,
            start.unwrap_or(0) as i64,
            end.unwrap_or(-1),
        );
        Ok((sliced, total))
    }

    pub(crate) async fn clear_logs_impl(
        &self,
        id: &CompactJobId,
        keep_logs: Option<usize>,
    ) -> XResult<()> {
        let client = self.get_conn().await?;
        let kl = keep_logs.map(|v| v as i32);
        client
            .execute(
                "SELECT bunqueue_clear_job_logs($1, $2, $3)",
                &[&self.config.namespace, &id.to_string_owned(), &kl],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }
}
