//! Double-buffered SQLite write-behind `WriteBuffer` thread and row-by-row isolation flush.

use super::SqliteStore;
use super::job_upsert::{UPSERT_JOB_SQL, execute_upsert_job};
use parking_lot::{Condvar, Mutex};
use rusqlite::Connection;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, Job, StorageHealthStatus, now_ms};

pub(crate) struct WriteBufferState {
    pub(crate) pending: VecDeque<Job>,
    pub(crate) closed: bool,
    pub(crate) retry_attempts: u32,
}

pub(crate) fn spawn_flusher_thread(
    buffer: Arc<(Mutex<WriteBufferState>, Condvar)>,
    buffer_non_empty: Arc<AtomicBool>,
    flush_mu: Arc<Mutex<()>>,
    conn: Arc<Mutex<Connection>>,
    health: Arc<Mutex<StorageHealthStatus>>,
    flush_ms: u64,
) -> XResult<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("xqueue-sqlite-writer".to_string())
        .spawn(move || {
            let (lock, cv) = &*buffer;
            loop {
                {
                    let mut st = lock.lock();
                    if st.pending.is_empty() && !st.closed {
                        cv.wait_for(&mut st, Duration::from_millis(flush_ms));
                    }
                    if st.pending.is_empty() && st.closed {
                        break;
                    }
                    if st.pending.is_empty() {
                        continue;
                    }
                }

                // Hold `flush_mu` across drain + SQLite commit + transient re-prepend so
                // concurrent `delete_job` / `S3BackupManager` never see an empty buffer mid-retry!
                let sleep_backoff = {
                    let _fg = flush_mu.lock();
                    let batch: Vec<Job> = {
                        let mut st = lock.lock();
                        let drained: Vec<Job> = st.pending.drain(..).collect();
                        buffer_non_empty.store(false, Ordering::Release);
                        drained
                    };
                    if batch.is_empty() {
                        None
                    } else if let Err(err) = flush_batch_with_isolation(&conn, &batch, &health) {
                        let mut st = lock.lock();
                        st.retry_attempts += 1;
                        if st.retry_attempts <= 10 {
                            for j in batch.into_iter().rev() {
                                st.pending.push_front(j);
                            }
                            buffer_non_empty.store(!st.pending.is_empty(), Ordering::Release);
                            Some(
                                (100u64.saturating_mul(1u64 << (st.retry_attempts - 1).min(9)))
                                    .min(30_000),
                            )
                        } else {
                            tracing::error!(
                                "SQLite write buffer critical loss after 10 retries: {err}"
                            );
                            st.retry_attempts = 0;
                            None
                        }
                    } else {
                        lock.lock().retry_attempts = 0;
                        None
                    }
                };

                if let Some(backoff_ms) = sleep_backoff {
                    let mut st = lock.lock();
                    if !st.closed {
                        cv.wait_for(&mut st, Duration::from_millis(backoff_ms));
                    }
                }
            }
        })
        .map_err(|e| XQueueError::Storage(format!("Failed to spawn SQLite writer: {e}")))
}

impl SqliteStore {
    pub(crate) fn flush_buffer_now(&self) -> XResult<()> {
        let _fg = self.flush_mu.lock();
        let batch: Vec<Job> = {
            let mut st = self.buffer.0.lock();
            let drained: Vec<Job> = st.pending.drain(..).collect();
            self.buffer_non_empty.store(false, Ordering::Release);
            drained
        };
        if batch.is_empty() {
            return Ok(());
        }
        if let Err(err) = flush_batch_with_isolation(&self.conn, &batch, &self.health) {
            let mut st = self.buffer.0.lock();
            for j in batch.into_iter().rev() {
                st.pending.push_front(j);
            }
            self.buffer_non_empty.store(!st.pending.is_empty(), Ordering::Release);
            return Err(err);
        }
        Ok(())
    }

    pub(crate) fn remove_from_buffer(&self, id: &CompactJobId) {
        if !self.buffer_non_empty.load(Ordering::Acquire) {
            return;
        }
        let mut st = self.buffer.0.lock();
        st.pending.retain(|j| &j.id != id);
        if st.pending.is_empty() {
            self.buffer_non_empty.store(false, Ordering::Release);
        }
    }
}

pub(crate) fn flush_batch_with_isolation(
    conn_arc: &Mutex<Connection>,
    batch: &[Job],
    health: &Mutex<StorageHealthStatus>,
) -> XResult<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let mut conn = conn_arc.lock();
    let tx_res = (|| -> rusqlite::Result<()> {
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached(UPSERT_JOB_SQL)?;
            for job in batch {
                execute_upsert_job(&mut stmt, job)?;
            }
        }
        tx.commit()
    })();

    match tx_res {
        Ok(()) => {
            let mut h = health.lock();
            if h.error.is_some() || h.disk_full {
                *h = StorageHealthStatus::default();
            }
            Ok(())
        }
        Err(_) => {
            // Row-by-row isolation: skip constraint errors, propagate transient failures
            let mut transient: Option<rusqlite::Error> = None;
            for job in batch {
                let mut stmt = match conn.prepare_cached(UPSERT_JOB_SQL) {
                    Ok(s) => s,
                    Err(e) => {
                        transient = Some(e);
                        break;
                    }
                };
                if let Err(e) = execute_upsert_job(&mut stmt, job) {
                    let is_constraint = matches!(
                        e,
                        rusqlite::Error::SqliteFailure(f, _)
                            if f.code == rusqlite::ErrorCode::ConstraintViolation
                    );
                    if !is_constraint {
                        transient = Some(e);
                        break;
                    }
                }
            }
            if let Some(e) = transient {
                let msg = e.to_string();
                let disk_full = msg.contains("database or disk is full");
                let mut h = health.lock();
                h.disk_full = disk_full;
                h.error = Some(if disk_full {
                    msg.clone()
                } else {
                    "Internal server error".to_string()
                });
                if h.since.is_none() {
                    h.since = Some(now_ms());
                }
                Err(XQueueError::Storage(msg))
            } else {
                Ok(())
            }
        }
    }
}
