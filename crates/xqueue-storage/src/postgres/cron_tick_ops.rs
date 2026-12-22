//! PostgreSQL advisory-locked 1s background cron tick loop.

use super::PostgresEngine;
use super::codec::build_job_from_input;
use super::cron_ops::{build_pg_cron_job_input, decode_pg_cron, encode_pg_cron};
use ahash::AHashSet;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{generate_job_id, now_ms};
use xqueue_engine::cron::compute_next_cron_run_after;

impl PostgresEngine {
    /// Background 1s cron tick loop: advisory-locked per namespace, executes due crons cleanly.
    pub(crate) async fn tick_due_crons(&self) -> XResult<usize> {
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let lock_key = format!("bunqueue:cron-tick:{}", self.config.namespace);
        let got_lock: bool = tx
            .query_one(
                "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))",
                &[&lock_key],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or(false);
        if !got_lock {
            let _ = tx.rollback().await;
            return Ok(0);
        }

        let now: i64 = tx
            .query_one(
                "SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
                &[],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or_else(|_| now_ms());
        let rows = tx
            .query(
                "SELECT name, payload, next_run, executions FROM bunqueue_crons
                 WHERE namespace = $1 AND next_run > 0 AND next_run <= $2
                   AND (max_limit IS NULL OR executions < max_limit)
                 ORDER BY next_run ASC, name ASC LIMIT 100 FOR UPDATE SKIP LOCKED",
                &[&self.config.namespace, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if rows.is_empty() {
            let _ = tx.rollback().await;
            return Ok(0);
        }

        let mut fired = 0usize;
        let mut wake_queues: AHashSet<String> = AHashSet::new();
        for r in rows {
            let Some(mut cron) = decode_pg_cron(&r.get::<_, Vec<u8>>(1)) else {
                continue;
            };
            let scheduled: i64 = r.get(2);
            cron.next_run = scheduled;
            cron.executions = r.get::<_, i64>(3).max(0) as u64;

            let expired = cron.end_date.is_some_and(|ed| now > ed || scheduled > ed);
            let skip_worker = !expired
                && cron.skip_if_no_worker
                && !self.has_active_worker_tx(&tx, &cron.queue, now).await;

            if expired {
                cron.next_run = 0;
            } else if skip_worker {
                cron.next_run = compute_next_cron_run_after(&cron, now, scheduled).unwrap_or(0);
            } else {
                let inp = build_pg_cron_job_input(&cron);
                let overlap = cron.prevent_overlap
                    && match inp.unique_key.as_deref() {
                        Some(uk) => self.has_live_overlap_tx(&tx, &cron.queue, uk, now).await,
                        None => false,
                    };
                if !overlap {
                    let job = build_job_from_input(&cron.queue, generate_job_id(), inp, now);
                    if self.insert_job_tx(&tx, &job, now, None, None).await.is_ok() {
                        cron.executions += 1;
                        fired += 1;
                        wake_queues.insert(cron.queue.clone());
                    }
                }
                cron.next_run = if cron.max_limit.is_some_and(|m| cron.executions >= m) {
                    0
                } else {
                    compute_next_cron_run_after(&cron, now, scheduled).unwrap_or(0)
                };
            }

            if let Ok(bytes) = encode_pg_cron(&cron) {
                let _ = tx
                    .execute(
                        "UPDATE bunqueue_crons SET payload = $1, next_run = $2, executions = $3
                         WHERE namespace = $4 AND name = $5",
                        &[
                            &bytes,
                            &cron.next_run,
                            &(cron.executions as i64),
                            &self.config.namespace,
                            &cron.name,
                        ],
                    )
                    .await;
            }
        }

        for q in &wake_queues {
            let _ = tx
                .execute("SELECT pg_notify('bunqueue_jobs_changed', $1)", &[q])
                .await;
        }
        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if fired > 0 {
            self.throughput.inc_push(fired as u64);
            for q in wake_queues {
                self.waiters.notify(&q, 1);
            }
        }
        Ok(fired)
    }
}
