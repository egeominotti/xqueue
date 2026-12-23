//! SQLite job insertion, batch write, atomic PUSHF flow, and replacement operations.

use super::SqliteStore;
use super::job_upsert::{UPSERT_JOB_SQL, execute_upsert_job};
use super::write_buffer::flush_batch_with_isolation;
use std::sync::atomic::Ordering;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, Job};
use xqueue_engine::persistence::AdmissionPersistence;

impl SqliteStore {
    pub(crate) fn insert_job_impl(
        &self,
        job: &Job,
        durable: bool,
        admission: Option<&AdmissionPersistence>,
    ) -> XResult<()> {
        let retire_id = admission.and_then(|a| a.retire_generation_id.as_ref());
        let pins = admission
            .map(|a| a.completion_pins.as_slice())
            .unwrap_or(&[]);

        if durable || retire_id.is_some() {
            // Immediate ACID write bypassing WriteBuffer!
            let mut conn = self.conn.lock();
            let res = if retire_id.is_none() && pins.is_empty() {
                // Single auto-commit WAL statement skips BEGIN IMMEDIATE / COMMIT VDBE overhead.
                (|| -> rusqlite::Result<()> {
                    let mut stmt = conn.prepare_cached(UPSERT_JOB_SQL)?;
                    execute_upsert_job(&mut stmt, job)
                })()
            } else {
                (|| -> rusqlite::Result<()> {
                    let tx =
                        conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                    if let Some(old_id) = retire_id {
                        let old_s = old_id.to_string_owned();
                        tx.execute("DELETE FROM jobs WHERE id = ?1", [&old_s])?;
                        tx.execute("DELETE FROM job_results WHERE job_id = ?1", [&old_s])?;
                        tx.execute("DELETE FROM dlq WHERE job_id = ?1", [&old_s])?;
                        tx.execute(
                            "DELETE FROM dependency_completions WHERE job_id = ?1",
                            [&old_s],
                        )?;
                        tx.execute(
                            "DELETE FROM flow_failures WHERE parent_id = ?1 OR child_id = ?1",
                            [&old_s],
                        )?;
                    }
                    for pin in pins {
                        let ps = pin.to_string_owned();
                        tx.execute(
                            "UPDATE dependency_completions SET pinned = 1 WHERE job_id = ?1",
                            [&ps],
                        )?;
                    }
                    {
                        let mut stmt = tx.prepare_cached(UPSERT_JOB_SQL)?;
                        execute_upsert_job(&mut stmt, job)?;
                    }
                    tx.commit()
                })()
            };
            drop(conn);
            if let Some(old_id) = retire_id {
                self.remove_from_buffer(old_id);
            }
            self.remove_from_buffer(&job.id);
            match res {
                Ok(()) => {
                    self.clear_health();
                    Ok(())
                }
                Err(e) => {
                    self.record_error(&e);
                    Err(XQueueError::Storage(e.to_string()))
                }
            }
        } else {
            if !pins.is_empty() {
                let conn = self.conn.lock();
                for pin in pins {
                    let ps = pin.to_string_owned();
                    let _ = conn.execute(
                        "UPDATE dependency_completions SET pinned = 1 WHERE job_id = ?1",
                        [&ps],
                    );
                }
            }
            let (lock, cv) = &*self.buffer;
            let mut st = lock.lock();
            st.pending.push_back(job.clone());
            self.buffer_non_empty.store(true, Ordering::Release);
            if st.pending.len() >= self.write_buffer_size {
                cv.notify_one();
            }
            Ok(())
        }
    }

    pub(crate) fn insert_jobs_batch_impl(&self, jobs: &[Job], durable: bool) -> XResult<()> {
        if jobs.is_empty() {
            return Ok(());
        }
        if durable {
            return flush_batch_with_isolation(&self.conn, jobs, &self.health);
        }
        let (lock, cv) = &*self.buffer;
        let mut st = lock.lock();
        for j in jobs {
            st.pending.push_back(j.clone());
        }
        self.buffer_non_empty.store(true, Ordering::Release);
        if st.pending.len() >= self.write_buffer_size {
            cv.notify_one();
        }
        Ok(())
    }

    pub(crate) fn insert_flow_atomic_impl(
        &self,
        jobs: &[Job],
        completion_pins: &[CompactJobId],
    ) -> XResult<()> {
        let mut conn = self.conn.lock();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            for pin in completion_pins {
                let ps = pin.to_string_owned();
                tx.execute(
                    "UPDATE dependency_completions SET pinned = 1 WHERE job_id = ?1",
                    [&ps],
                )?;
            }
            {
                let mut stmt = tx.prepare_cached(UPSERT_JOB_SQL)?;
                for j in jobs {
                    execute_upsert_job(&mut stmt, j)?;
                }
            }
            tx.commit()
        })();
        match res {
            Ok(()) => {
                self.clear_health();
                Ok(())
            }
            Err(e) => {
                self.record_error(&e);
                Err(XQueueError::Storage(e.to_string()))
            }
        }
    }

    pub(crate) fn replace_job_impl(&self, old_id: &CompactJobId, new_job: &Job) -> XResult<()> {
        self.remove_from_buffer(old_id);
        let mut conn = self.conn.lock();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            tx.execute("DELETE FROM jobs WHERE id = ?1", [old_id.to_string_owned()])?;
            {
                let mut stmt = tx.prepare_cached(UPSERT_JOB_SQL)?;
                execute_upsert_job(&mut stmt, new_job)?;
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
}
