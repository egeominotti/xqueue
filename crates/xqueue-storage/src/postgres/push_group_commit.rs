//! Strict ACID async Leader-Follower Group Commit for concurrent plain PostgreSQL `PUSH`es.
//!
//! - Uncontended serial `PUSH`: executes immediately via 1-RTT `PLAIN_PUSH_CTE_SQL` (0 µs wait).
//! - Concurrent same-queue `PUSH`es arriving while a leader is executing enqueue with a `oneshot`
//!   channel; the leader flushes all queued followers in ONE `UNNEST_INSERT_SQL` + 1 WAL commit
//!   + 1 `pg_notify` and resolves each `oneshot` ONLY AFTER PostgreSQL commits.
//! - Cancellation-safe RAII `LeaderGuard` ensures no follower ever hangs if a leader disconnects.

use super::PostgresEngine;
use super::codec::encode_pg_job;
use super::push_batch_fast::UNNEST_INSERT_SQL;
use ahash::AHashMap;
use parking_lot::Mutex;
use tokio::sync::oneshot;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{Job, JobState};

const MAX_GROUP_COMMIT_BATCH: usize = 256;

struct QueuePushBatch {
    leader_active: bool,
    pending: Vec<(Job, oneshot::Sender<XResult<()>>)>,
}

#[derive(Default)]
pub(crate) struct PgPushGroupCommit {
    queues: Mutex<AHashMap<String, QueuePushBatch>>,
}

struct LeaderGuard<'a> {
    gc: &'a PgPushGroupCommit,
    queue: String,
    disarmed: bool,
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let orphaned = {
            let mut map = self.gc.queues.lock();
            map.remove(&self.queue)
        };
        if let Some(st) = orphaned {
            for (_, tx) in st.pending {
                let _ = tx.send(Err(XQueueError::Storage(
                    "Leader push cancelled before commit".into(),
                )));
            }
        }
    }
}

impl PostgresEngine {
    pub(super) async fn push_plain_group_commit(
        &self,
        queue: &str,
        job: Job,
        now: i64,
        plain_push_sql: &str,
    ) -> XResult<Job> {
        let maybe_rx: Option<oneshot::Receiver<XResult<()>>> = {
            let mut map = self.push_group_commit.queues.lock();
            if let Some(st) = map.get_mut(queue)
                && st.leader_active
            {
                let (tx, rx) = oneshot::channel();
                st.pending.push((job.clone(), tx));
                Some(rx)
            } else {
                map.insert(
                    queue.to_string(),
                    QueuePushBatch {
                        leader_active: true,
                        pending: Vec::new(),
                    },
                );
                None
            }
        };

        if let Some(rx) = maybe_rx {
            match rx.await {
                Ok(Ok(())) => {
                    self.throughput.inc_push(1);
                    self.waiters.notify(queue, 1);
                    return Ok(job);
                }
                Ok(Err(e)) => return Err(e),
                Err(_) => {
                    // Leader dropped before commit; fall through to direct single insert.
                }
            }
        }

        let mut guard = LeaderGuard {
            gc: &self.push_group_commit,
            queue: queue.to_string(),
            disarmed: false,
        };

        // Leader executes its own job immediately (0 µs wait on serial callers!).
        let my_res = self.exec_plain_single_pg(&job, now, plain_push_sql).await;

        // Drain any concurrent followers that arrived while our commit was in flight!
        loop {
            let batch = {
                let mut map = self.push_group_commit.queues.lock();
                let Some(st) = map.get_mut(queue) else {
                    guard.disarmed = true;
                    break;
                };
                if st.pending.is_empty() {
                    map.remove(queue);
                    guard.disarmed = true;
                    break;
                }
                if st.pending.len() <= MAX_GROUP_COMMIT_BATCH {
                    std::mem::take(&mut st.pending)
                } else {
                    st.pending.drain(..MAX_GROUP_COMMIT_BATCH).collect()
                }
            };

            let flush_res = self.exec_plain_batch_pg(queue, &batch).await;
            match flush_res {
                Ok(()) => {
                    for (_, tx) in batch {
                        let _ = tx.send(Ok(()));
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for (_, tx) in batch {
                        let _ = tx.send(Err(XQueueError::Storage(msg.clone())));
                    }
                }
            }
        }

        my_res?;
        self.throughput.inc_push(1);
        self.waiters.notify(queue, 1);
        Ok(job)
    }

    pub(super) async fn exec_plain_single_pg(
        &self,
        job: &Job,
        now: i64,
        plain_push_sql: &str,
    ) -> XResult<()> {
        let client = self.get_conn().await?;
        let stmt = client
            .prepare_cached(plain_push_sql)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let id_str = job.id.to_string_owned();
        let payload = encode_pg_job(job);
        let state_str = job.state.unwrap_or(JobState::Waiting).as_str();
        let weight = job.weight.unwrap_or(1) as i64;
        let unique_exp = job
            .deduplication_ttl
            .filter(|&t| t > 0)
            .map(|t| now.saturating_add(t));
        let parent_str = job.parent_id.as_ref().map(|p| p.to_string_owned());
        client
            .execute(
                &stmt,
                &[
                    &self.config.namespace,
                    &id_str,
                    &job.queue,
                    &payload,
                    &state_str,
                    &job.run_at,
                    &job.created_at,
                    &(job.attempts as i32),
                    &(job.max_attempts as i32),
                    &job.ttl,
                    &job.timeout,
                    &job.priority,
                    &job.lifo,
                    &job.group_id,
                    &weight,
                    &job.tags,
                    &job.unique_key,
                    &unique_exp,
                    &job.custom_id,
                    &parent_str,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    async fn exec_plain_batch_pg(
        &self,
        queue: &str,
        batch: &[(Job, oneshot::Sender<XResult<()>>)],
    ) -> XResult<()> {
        let n = batch.len();
        let mut id_strs = Vec::with_capacity(n);
        let mut payloads = Vec::with_capacity(n);
        let mut states = Vec::with_capacity(n);
        let mut run_ats = Vec::with_capacity(n);
        let mut created_ats = Vec::with_capacity(n);
        let mut max_attempts = Vec::with_capacity(n);
        let mut ttls = Vec::with_capacity(n);
        let mut timeouts = Vec::with_capacity(n);
        let mut priorities = Vec::with_capacity(n);
        let mut lifos = Vec::with_capacity(n);
        let mut group_ids = Vec::with_capacity(n);
        let mut weights = Vec::with_capacity(n);

        for (job, _) in batch {
            id_strs.push(job.id.to_string_owned());
            payloads.push(encode_pg_job(job));
            states.push(job.state.unwrap_or(JobState::Waiting).as_str());
            run_ats.push(job.run_at);
            created_ats.push(job.created_at);
            max_attempts.push(job.max_attempts as i32);
            ttls.push(job.ttl);
            timeouts.push(job.timeout);
            priorities.push(job.priority);
            lifos.push(job.lifo);
            group_ids.push(job.group_id.as_deref());
            weights.push(job.weight.unwrap_or(1) as i64);
        }

        let client = self.get_conn().await?;
        let stmt = client
            .prepare_cached(UNNEST_INSERT_SQL)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        client
            .execute(
                &stmt,
                &[
                    &self.config.namespace,
                    &queue,
                    &id_strs,
                    &payloads,
                    &states,
                    &run_ats,
                    &created_ats,
                    &max_attempts,
                    &ttls,
                    &timeouts,
                    &priorities,
                    &lifos,
                    &group_ids,
                    &weights,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }
}
