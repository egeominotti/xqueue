//! SQLite cron job persistence and point-lookup read operations.

use super::SqliteStore;
use super::codec::{CronOptionsBlob, CronWindowMeta, SELECT_JOB_COLS, encode_json_blob, row_to_job};
use rusqlite::{OptionalExtension, params};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, CronJob, Job};

impl SqliteStore {
    pub(crate) fn save_cron_impl(&self, cron: &CronJob) -> XResult<()> {
        let conn = self.conn.lock();
        let dedup_blob = cron.dedup.as_ref().map(encode_json_blob);
        let opts_blob = encode_json_blob(&CronOptionsBlob {
            job_options: cron.job_options.clone(),
            meta: CronWindowMeta {
                start_date: cron.start_date,
                end_date: cron.end_date,
                scheduler_key: cron.scheduler_key.clone(),
            },
        });
        conn.execute(
            "INSERT OR REPLACE INTO cron_jobs(
                name, queue, job_name, data, schedule, repeat_every, priority, next_run,
                executions, max_limit, timezone, unique_key, dedup,
                skip_missed_on_restart, skip_if_no_worker, prevent_overlap, job_options
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
            params![
                cron.name,
                cron.queue,
                cron.job_name,
                cron.data_msgpack.as_ref(),
                cron.schedule,
                cron.repeat_every,
                cron.priority as i64,
                cron.next_run,
                cron.executions as i64,
                cron.max_limit.map(|v| v as i64),
                cron.timezone,
                cron.unique_key,
                dedup_blob,
                i64::from(cron.skip_missed_on_restart),
                i64::from(cron.skip_if_no_worker),
                i64::from(cron.prevent_overlap),
                opts_blob,
            ],
        )
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) fn delete_cron_impl(&self, name: &str) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute("DELETE FROM cron_jobs WHERE name = ?1", [name]);
        Ok(())
    }

    pub(crate) fn load_job_impl(&self, job_id: &CompactJobId) -> XResult<Option<Job>> {
        let _ = self.flush_buffer_now();
        let conn = self.conn.lock();
        let sql = format!("SELECT {SELECT_JOB_COLS} FROM jobs WHERE id = ?1");
        conn.query_row(&sql, [job_id.to_string_owned()], row_to_job)
            .optional()
            .map_err(|e| XQueueError::Storage(e.to_string()))
    }

    pub(crate) fn load_job_result_impl(&self, job_id: &CompactJobId) -> XResult<Option<Box<[u8]>>> {
        let conn = self.conn.lock();
        let raw: Option<Vec<u8>> = conn
            .query_row(
                "SELECT result FROM job_results WHERE job_id = ?1",
                [job_id.to_string_owned()],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| XQueueError::Storage(e.to_string()))?
            .flatten();
        Ok(raw.map(Vec::into_boxed_slice))
    }

    pub(crate) fn load_completed_count_impl(&self, queue: &str) -> XResult<Option<u64>> {
        let conn = self.conn.lock();
        let cnt: Option<i64> = conn
            .query_row(
                "SELECT count FROM completed_job_counts WHERE queue = ?1",
                [queue],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(cnt.map(|c| c.max(0) as u64))
    }
}
