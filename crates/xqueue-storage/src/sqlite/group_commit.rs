//! Strict ACID Leader-Follower Group Commit for concurrent SQLite WAL `durable: true` writes.
//!
//! - Uncontended serial callers execute a single auto-commit `UPSERT_JOB_SQL` statement
//!   directly with zero `Job::clone`, zero `Arc`, and zero `BEGIN`/`COMMIT` VDBE overhead.
//! - Concurrent durable callers arriving while a leader holds the SQLite connection enqueue
//!   into the next batch and wait on their `Condvar`; the active leader commits all queued
//!   followers in ONE `BEGIN IMMEDIATE ... COMMIT` WAL transaction and wakes them ONLY AFTER
//!   the WAL commit succeeds (falling back to row-by-row isolation on any constraint/IO error).

use super::SqliteStore;
use super::job_upsert::{INSERT_JOB_SQL, UPSERT_JOB_SQL, execute_upsert_job};
use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
use xqueue_core::Job;
use xqueue_core::error::{XQueueError, XResult};

struct CommitWaiter {
    job: Job,
    result: Option<Result<(), String>>,
    done: bool,
}

type WaiterHandle = Arc<(Mutex<CommitWaiter>, Condvar)>;

#[derive(Default)]
struct GroupCommitInner {
    leader_active: bool,
    queue: Vec<WaiterHandle>,
}

#[derive(Default)]
pub(crate) struct DurableGroupCommit {
    inner: Mutex<GroupCommitInner>,
}

impl SqliteStore {
    pub(crate) fn insert_durable_plain_group_commit(&self, job: &Job) -> XResult<()> {
        let maybe_waiter: Option<WaiterHandle> = {
            let mut st = self.group_commit.inner.lock();
            if !st.leader_active && st.queue.is_empty() {
                st.leader_active = true;
                None
            } else {
                let handle = Arc::new((
                    Mutex::new(CommitWaiter {
                        job: job.clone(),
                        result: None,
                        done: false,
                    }),
                    Condvar::new(),
                ));
                st.queue.push(Arc::clone(&handle));
                Some(handle)
            }
        };

        if let Some(handle) = maybe_waiter {
            let (lock, cv) = &*handle;
            let mut w = lock.lock();
            while !w.done {
                cv.wait(&mut w);
            }
            let res = w.result.take().unwrap_or(Ok(()));
            drop(w);
            self.remove_from_buffer(&job.id);
            return res.map_err(XQueueError::Storage);
        }

        // Leader path: commit our own job (coalescing any concurrent followers that arrived),
        // then drain any trailing followers queued during our commit before releasing leadership.
        let my_res = self.leader_commit_first(job);
        loop {
            let next_batch = {
                let mut st = self.group_commit.inner.lock();
                if st.queue.is_empty() {
                    st.leader_active = false;
                    break;
                }
                std::mem::take(&mut st.queue)
            };
            self.leader_commit_followers(next_batch);
        }
        self.remove_from_buffer(&job.id);
        my_res
    }

    fn leader_commit_first(&self, leader_job: &Job) -> XResult<()> {
        let mut conn = self.conn.lock();
        let followers = {
            let mut st = self.group_commit.inner.lock();
            if st.queue.is_empty() {
                Vec::new()
            } else {
                std::mem::take(&mut st.queue)
            }
        };

        if followers.is_empty() {
            let res = (|| -> rusqlite::Result<()> {
                let mut stmt = conn.prepare_cached(INSERT_JOB_SQL)?;
                match execute_upsert_job(&mut stmt, leader_job) {
                    Ok(()) => Ok(()),
                    Err(_) => {
                        let mut up = conn.prepare_cached(UPSERT_JOB_SQL)?;
                        execute_upsert_job(&mut up, leader_job)
                    }
                }
            })();
            drop(conn);
            return match res {
                Ok(()) => {
                    self.clear_health();
                    Ok(())
                }
                Err(e) => {
                    self.record_error(&e);
                    Err(XQueueError::Storage(e.to_string()))
                }
            };
        }

        // Coalesced single WAL transaction for leader + all waiting followers!
        let batch_res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            {
                let mut stmt = tx.prepare_cached(INSERT_JOB_SQL)?;
                execute_upsert_job(&mut stmt, leader_job)?;
                for h in &followers {
                    let g = h.0.lock();
                    execute_upsert_job(&mut stmt, &g.job)?;
                }
            }
            tx.commit()
        })();

        match batch_res {
            Ok(()) => {
                drop(conn);
                self.clear_health();
                for h in followers {
                    let mut g = h.0.lock();
                    g.result = Some(Ok(()));
                    g.done = true;
                    h.1.notify_one();
                }
                Ok(())
            }
            Err(_) => {
                // Row-by-row isolation so each caller gets its exact individual ACID result.
                let leader_r = (|| -> rusqlite::Result<()> {
                    let mut stmt = conn.prepare_cached(UPSERT_JOB_SQL)?;
                    execute_upsert_job(&mut stmt, leader_job)
                })();
                for h in followers {
                    let mut g = h.0.lock();
                    let r = (|| -> rusqlite::Result<()> {
                        let mut stmt = conn.prepare_cached(UPSERT_JOB_SQL)?;
                        execute_upsert_job(&mut stmt, &g.job)
                    })();
                    match r {
                        Ok(()) => g.result = Some(Ok(())),
                        Err(e) => {
                            self.record_error(&e);
                            g.result = Some(Err(e.to_string()));
                        }
                    }
                    g.done = true;
                    h.1.notify_one();
                }
                drop(conn);
                match leader_r {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        self.record_error(&e);
                        Err(XQueueError::Storage(e.to_string()))
                    }
                }
            }
        }
    }

    fn leader_commit_followers(&self, followers: Vec<WaiterHandle>) {
        let mut conn = self.conn.lock();
        let batch_res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            {
                let mut stmt = tx.prepare_cached(INSERT_JOB_SQL)?;
                for h in &followers {
                    let g = h.0.lock();
                    execute_upsert_job(&mut stmt, &g.job)?;
                }
            }
            tx.commit()
        })();
        match batch_res {
            Ok(()) => {
                drop(conn);
                self.clear_health();
                for h in followers {
                    let mut g = h.0.lock();
                    g.result = Some(Ok(()));
                    g.done = true;
                    h.1.notify_one();
                }
            }
            Err(_) => {
                for h in followers {
                    let mut g = h.0.lock();
                    let r = (|| -> rusqlite::Result<()> {
                        let mut stmt = conn.prepare_cached(UPSERT_JOB_SQL)?;
                        execute_upsert_job(&mut stmt, &g.job)
                    })();
                    match r {
                        Ok(()) => g.result = Some(Ok(())),
                        Err(e) => {
                            self.record_error(&e);
                            g.result = Some(Err(e.to_string()));
                        }
                    }
                    g.done = true;
                    h.1.notify_one();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{SqliteConfig, SqliteStore};
    use std::sync::Arc;
    use xqueue_core::{CompactJobId, Job, JobState};
    use xqueue_engine::persistence::PersistenceSink;

    fn mk_job(id: &str) -> Job {
        let interner = xqueue_core::SymbolInterner::new();
        let qid = interner.intern_queue("gc-q");
        let rec = xqueue_core::JobRecord::from_plain(
            CompactJobId::from_str_smart(id),
            qid,
            xqueue_core::PlainJobInput {
                name: "w".into(),
                data_msgpack: xqueue_core::CompactBytes::nil(),
                priority: 0.0,
                delay: 0,
                max_attempts: 3,
                timeout: None,
                lifo: false,
                durable: true,
                weight: 1,
            },
            1_700_000_000_000,
            &interner,
        );
        let mut j = rec.to_job_view(&interner);
        j.state = Some(JobState::Waiting);
        j
    }

    #[test]
    fn concurrent_durable_group_commit_persists_all_acid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gc.db");
        let store = SqliteStore::open(SqliteConfig::new(&path)).unwrap();
        let threads: Vec<_> = (0..12)
            .map(|t| {
                let s = Arc::clone(&store);
                std::thread::spawn(move || {
                    for i in 0..80 {
                        let j = mk_job(&format!("gc-{t}-{i}"));
                        s.insert_job(&j, true, None).unwrap();
                    }
                })
            })
            .collect();
        for th in threads {
            th.join().unwrap();
        }
        let snap = store.load_recovery_snapshot(10_000).unwrap();
        assert_eq!(snap.pending_jobs.len(), 12 * 80);
    }
}
