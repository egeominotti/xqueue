//! SQLite job state transition, completion, failure/DLQ commit, retry, and deletion operations.

use super::SqliteStore;
use super::codec::{encode_json_blob, patch_extended_options};
use super::job_upsert::{UPSERT_JOB_SQL, execute_upsert_job};
use rusqlite::params;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, DlqEntry, FlowFailureRecord, Job, JobState, now_ms};

impl SqliteStore {
    pub(crate) fn mark_active_impl(
        &self,
        job_id: &CompactJobId,
        started_at: i64,
        processed_by: Option<&str>,
        attempts_started: u32,
    ) -> XResult<()> {
        let _ = self.flush_buffer_now();
        let id_str = job_id.to_string_owned();
        let conn = self.conn.lock();
        if let Ok(Some(ext_blob)) = patch_extended_options(&conn, &id_str, |ext| {
            ext.processed_by = processed_by.map(ToString::to_string);
            ext.attempts_started = Some(attempts_started);
        }) {
            let _ = conn.execute(
                "UPDATE jobs SET state = 'active', started_at = ?1, last_heartbeat = ?1, extended_options = ?2 WHERE id = ?3",
                params![started_at, ext_blob, id_str],
            );
        }
        Ok(())
    }

    pub(crate) fn mark_active_batch_impl(
        &self,
        updates: &[(CompactJobId, i64, Option<String>, u32)],
    ) -> XResult<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let _ = self.flush_buffer_now();
        let mut conn = self.conn.lock();
        let _ = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            {
                let mut stmt = tx.prepare_cached(
                    "UPDATE jobs SET state = 'active', started_at = ?1, last_heartbeat = ?1, extended_options = ?2 WHERE id = ?3",
                )?;
                for (id, st, proc_by, att_started) in updates {
                    let id_str = id.to_string_owned();
                    if let Some(ext_blob) = patch_extended_options(&tx, &id_str, |ext| {
                        ext.processed_by = proc_by.clone();
                        ext.attempts_started = Some(*att_started);
                    })? {
                        stmt.execute(params![*st, ext_blob, id_str])?;
                    }
                }
            }
            tx.commit()
        })();
        Ok(())
    }

    pub(crate) fn mark_released_impl(&self, job_id: &CompactJobId) -> XResult<()> {
        let _ = self.flush_buffer_now();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE jobs SET state = 'waiting', started_at = NULL WHERE id = ?1",
            [job_id.to_string_owned()],
        );
        Ok(())
    }

    pub(crate) fn mark_waiting_children_impl(
        &self,
        job_id: &CompactJobId,
        manually_parked: bool,
    ) -> XResult<()> {
        let _ = self.flush_buffer_now();
        let id_str = job_id.to_string_owned();
        let conn = self.conn.lock();
        if let Ok(Some(ext_blob)) = patch_extended_options(&conn, &id_str, |ext| {
            ext.manually_parked = if manually_parked { Some(true) } else { None };
        }) {
            let _ = conn.execute(
                "UPDATE jobs SET state = 'waiting-children', started_at = NULL, extended_options = ?1 WHERE id = ?2",
                params![ext_blob, id_str],
            );
        }
        Ok(())
    }

    pub(crate) fn mark_completed_impl(
        &self,
        job_id: &CompactJobId,
        queue: &str,
        completed_at: i64,
        result_msgpack: Option<&[u8]>,
        remove_on_complete: bool,
        pin_dep_completion: bool,
    ) -> XResult<()> {
        let _ = self.flush_buffer_now();
        let id_str = job_id.to_string_owned();
        let mut conn = self.conn.lock();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            if remove_on_complete {
                tx.execute("DELETE FROM jobs WHERE id = ?1", [&id_str])?;
                tx.execute("DELETE FROM job_results WHERE job_id = ?1", [&id_str])?;
                tx.execute(
                    "INSERT INTO dependency_completions(job_id, queue, completed_at, pinned) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(job_id) DO UPDATE SET pinned = MAX(pinned, excluded.pinned)",
                    params![&id_str, queue, completed_at, i64::from(pin_dep_completion)],
                )?;
            } else {
                tx.execute(
                    "UPDATE jobs SET state = 'completed', completed_at = ?1, checkpoint_result = NULL WHERE id = ?2",
                    params![completed_at, &id_str],
                )?;
                if let Some(res_bytes) = result_msgpack {
                    tx.execute(
                        "INSERT INTO job_results(job_id, result, completed_at) VALUES (?1, ?2, ?3)
                         ON CONFLICT(job_id) DO UPDATE SET result = excluded.result, completed_at = excluded.completed_at",
                        params![&id_str, res_bytes, completed_at],
                    )?;
                }
                if pin_dep_completion {
                    tx.execute(
                        "INSERT INTO dependency_completions(job_id, queue, completed_at, pinned) VALUES (?1, ?2, ?3, 1)
                         ON CONFLICT(job_id) DO UPDATE SET pinned = 1",
                        params![&id_str, queue, completed_at],
                    )?;
                }
            }
            tx.commit()
        })();
        match res {
            Ok(()) => Ok(()),
            Err(e) => {
                self.record_error(&e);
                Err(XQueueError::Storage(e.to_string()))
            }
        }
    }

    pub(crate) fn commit_failed_job_impl(
        &self,
        job_id: &CompactJobId,
        queue: &str,
        dlq_entry: Option<&DlqEntry>,
        flow_failure: Option<&FlowFailureRecord>,
    ) -> XResult<()> {
        let _ = self.flush_buffer_now();
        let id_str = job_id.to_string_owned();
        let mut conn = self.conn.lock();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            tx.execute("DELETE FROM jobs WHERE id = ?1", [&id_str])?;
            if let Some(entry) = dlq_entry {
                let entry_blob = encode_json_blob(entry);
                tx.execute(
                    "INSERT INTO dlq(job_id, queue, entry, entered_at) VALUES (?1, ?2, ?3, ?4)",
                    params![&id_str, queue, entry_blob, entry.entered_at],
                )?;
            }
            if let Some(ff) = flow_failure {
                tx.execute(
                    "INSERT OR REPLACE INTO flow_failures(parent_id, child_id, child_queue, mode, error, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        ff.parent_id.to_string_owned(),
                        ff.child_id.to_string_owned(),
                        &ff.child_queue,
                        ff.mode.as_str(),
                        &ff.error,
                        ff.created_at
                    ],
                )?;
            }
            tx.commit()
        })();
        match res {
            Ok(()) => Ok(()),
            Err(e) => {
                self.record_error(&e);
                Err(XQueueError::Storage(e.to_string()))
            }
        }
    }

    pub(crate) fn update_for_retry_impl(&self, job: &Job) -> XResult<()> {
        let _ = self.flush_buffer_now();
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare_cached(UPSERT_JOB_SQL)
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        execute_upsert_job(&mut stmt, job).map_err(|e| XQueueError::Storage(e.to_string()))
    }

    pub(crate) fn update_job_full_impl(&self, job: &Job, state: JobState) -> XResult<()> {
        let mut copy = job.clone();
        copy.state = Some(state);
        self.update_for_retry_impl(&copy)
    }

    pub(crate) fn update_job_checkpoint_impl(
        &self,
        job_id: &CompactJobId,
        checkpoint_msgpack: Option<&[u8]>,
    ) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE jobs SET checkpoint_result = ?1 WHERE id = ?2",
            params![checkpoint_msgpack, job_id.to_string_owned()],
        );
        Ok(())
    }

    pub(crate) fn delete_job_impl(
        &self,
        job_id: &CompactJobId,
        keep_dep_completion_queue: Option<&str>,
    ) -> XResult<()> {
        self.remove_from_buffer(job_id);
        let id_str = job_id.to_string_owned();
        let mut conn = self.conn.lock();
        let _ = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            tx.execute("DELETE FROM jobs WHERE id = ?1", [&id_str])?;
            tx.execute("DELETE FROM job_results WHERE job_id = ?1", [&id_str])?;
            if let Some(q) = keep_dep_completion_queue {
                tx.execute(
                    "INSERT OR IGNORE INTO dependency_completions(job_id, queue, completed_at, pinned) VALUES (?1, ?2, ?3, 0)",
                    params![&id_str, q, now_ms()],
                )?;
            }
            tx.commit()
        })();
        Ok(())
    }

    pub(crate) fn delete_jobs_by_queue_impl(&self, queue: &str) -> XResult<()> {
        {
            self.buffer.0.lock().pending.retain(|j| j.queue != queue);
        }
        let conn = self.conn.lock();
        let _ = conn.execute("DELETE FROM jobs WHERE queue = ?1", [queue]);
        let _ = conn.execute("DELETE FROM completed_job_counts WHERE queue = ?1", [queue]);
        Ok(())
    }

    pub(crate) fn delete_dlq_entry_impl(&self, queue: &str, job_id: &CompactJobId) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "DELETE FROM dlq WHERE queue = ?1 AND job_id = ?2",
            params![queue, job_id.to_string_owned()],
        );
        Ok(())
    }

    pub(crate) fn clear_dlq_impl(&self, queue: &str) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute("DELETE FROM dlq WHERE queue = ?1", [queue]);
        Ok(())
    }

    pub(crate) fn delete_flow_failure_impl(
        &self,
        parent_id: &CompactJobId,
        child_id: &CompactJobId,
    ) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "DELETE FROM flow_failures WHERE parent_id = ?1 AND child_id = ?2",
            params![parent_id.to_string_owned(), child_id.to_string_owned()],
        );
        Ok(())
    }
}
