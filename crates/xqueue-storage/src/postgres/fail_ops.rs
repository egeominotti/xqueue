//! PostgreSQL job FAIL, retry backoff, DLQ entry creation, KeepJobs pruning,
//! and all 4 child-failure policies (`Fail`/`Continue`/`Ignore`/`Remove`).

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_dlq_entry, encode_pg_job};
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    CompactJobId, FailureReason, JobState, JobTimelineEntry, KeepJobsPolicy, MAX_TIMELINE_ENTRIES,
    TransitionOutcome, calculate_backoff, now_ms, resolve_effective_keep_jobs,
};

impl PostgresEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fail_impl(
        &self,
        id: &CompactJobId,
        error: Option<String>,
        token: Option<&str>,
        unrecoverable: bool,
        stack: Option<Vec<String>>,
        remove_on_fail: Option<KeepJobsPolicy>,
        retry_delay_ms: Option<i64>,
    ) -> XResult<TransitionOutcome> {
        self.fail_internal(
            id,
            error,
            token,
            unrecoverable,
            stack,
            remove_on_fail,
            retry_delay_ms,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fail_internal(
        &self,
        id: &CompactJobId,
        error: Option<String>,
        token: Option<&str>,
        unrecoverable: bool,
        stack: Option<Vec<String>>,
        remove_on_fail: Option<KeepJobsPolicy>,
        retry_delay_ms: Option<i64>,
        clear_deferred_failure: bool,
    ) -> XResult<TransitionOutcome> {
        let id_s = id.to_string_owned();
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let row = tx
            .query_opt(
                "SELECT queue, payload, state, lease_token,
                        floor(extract(epoch from clock_timestamp()) * 1000)::bigint,
                        attempts
                 FROM xqueue_jobs
                 WHERE namespace = $1 AND id = $2 FOR UPDATE",
                &[&self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(row) = row else {
            return Err(XQueueError::domain(
                format!("Job {id} is not active"),
                Some(ErrorCode::JobNotInState),
            ));
        };
        let queue: String = row.get(0);
        let payload: Vec<u8> = row.get(1);
        let state: String = row.get(2);
        let db_tok: Option<String> = row.get(3);
        let now: i64 = row.get::<_, Option<i64>>(4).unwrap_or_else(now_ms);
        let db_attempts: i32 = row.get(5);
        if state != "active" {
            return Ok(TransitionOutcome::AlreadyFinalized);
        }
        if let Some(ref expected) = db_tok
            && token != Some(expected.as_str())
        {
            return Err(XQueueError::lock_mismatch("Invalid lock token"));
        }

        let mut job = decode_pg_job(&payload)?;
        job.attempts = db_attempts.max(0) as u32;
        if clear_deferred_failure {
            job.deferred_failure = None;
        }
        if let Some(mut st) = stack {
            st.truncate(job.stack_trace_limit);
            job.stacktrace = Some(st);
        }
        job.attempts += 1;
        let err_msg = error.unwrap_or_else(|| "Job failed".to_string());
        let should_retry = !unrecoverable && job.attempts < job.max_attempts;

        if job.timeline.len() < MAX_TIMELINE_ENTRIES {
            job.timeline.push(JobTimelineEntry {
                state: std::borrow::Cow::Borrowed("failed"),
                timestamp: now,
                attempt: Some(job.attempts),
                worker: None,
                error: Some(err_msg.clone()),
            });
        }

        if should_retry {
            let delay = match retry_delay_ms {
                Some(d) if d >= 0 => d,
                _ => calculate_backoff(job.backoff, job.backoff_config.as_ref(), job.attempts),
            };
            // Preserve earlier run_at (`LEAST(run_at, now)`) when delay == 0 (`outcomes.ts:109`).
            job.run_at = if delay == 0 {
                job.run_at.min(now)
            } else {
                now.saturating_add(delay)
            };
            job.started_at = None;
            let next_state = if job.run_at > now {
                "delayed"
            } else if job.priority > 0.0 {
                "prioritized"
            } else {
                "waiting"
            };
            job.state = JobState::from_str_opt(next_state);
            let new_payload = encode_pg_job(&job);
            tx.execute(
                "UPDATE xqueue_jobs
                 SET state = $1, payload = $2, run_at = $3, attempts = $4,
                     started_at = NULL, last_heartbeat = NULL, state_meta = NULL,
                     lease_owner = NULL, lease_token = NULL, lease_until = NULL,
                     lease_duration_ms = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                     error = NULL, failure_reason = NULL, dlq_entry = NULL, version = version + 1
                 WHERE namespace = $5 AND id = $6",
                &[
                    &next_state,
                    &new_payload,
                    &job.run_at,
                    &(job.attempts as i32),
                    &self.config.namespace,
                    &id_s,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
            let _ = tx
                .execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[&queue])
                .await;
            tx.commit()
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            self.waiters.notify(&queue, 1);
            return Ok(TransitionOutcome::Applied);
        }

        // Terminal failure: resolve job-vs-worker KeepJobs policy
        let effective = resolve_effective_keep_jobs(&job.remove_on_fail, remove_on_fail.as_ref());
        let want_remove = effective.removes_immediately();
        let protected = if want_remove {
            self.is_protected_dep_target_tx(&tx, &id_s).await?
        } else {
            false
        };
        let removed = want_remove && !protected;
        let reason = if unrecoverable {
            FailureReason::ExplicitFail
        } else {
            FailureReason::MaxAttemptsExceeded
        };
        job.deduplication_next_job = None;
        job.completed_at = Some(now);
        job.state = Some(JobState::Failed);
        job.failed_reason = Some(err_msg.clone());

        tx.execute(
            "DELETE FROM xqueue_flow_failures WHERE namespace = $1 AND parent_id = $2",
            &[&self.config.namespace, &id_s],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;

        if removed {
            let _ = tx
                .execute(
                    "DELETE FROM xqueue_job_logs WHERE namespace = $1 AND job_id = $2",
                    &[&self.config.namespace, &id_s],
                )
                .await;
            let _ = tx
                .execute(
                    "DELETE FROM xqueue_dependencies WHERE namespace = $1 AND job_id = $2",
                    &[&self.config.namespace, &id_s],
                )
                .await;
            tx.execute(
                "DELETE FROM xqueue_jobs WHERE namespace = $1 AND id = $2",
                &[&self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        } else {
            let new_payload = encode_pg_job(&job);
            let dlq = xqueue_core::dlq::build_dlq_entry(
                job.clone(),
                reason,
                Some(err_msg.clone()),
                now,
                vec![],
            );
            let dlq_bytes = encode_dlq_entry(&dlq);
            tx.execute(
                "UPDATE xqueue_jobs
                 SET state = 'failed', payload = $1, completed_at = $2, attempts = $3,
                     last_heartbeat = NULL, state_meta = NULL,
                     error = $4, failure_reason = $5, dlq_entry = $6, dlq_retry_state = NULL,
                     lease_owner = NULL, lease_token = NULL, lease_until = NULL,
                     lease_duration_ms = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                     version = version + 1
                 WHERE namespace = $7 AND id = $8",
                &[
                    &new_payload,
                    &now,
                    &(job.attempts as i32),
                    &err_msg,
                    &reason.as_str(),
                    &dlq_bytes,
                    &self.config.namespace,
                    &id_s,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }

        // Apply child->parent flow failure policy (Fail / Continue / Ignore / Remove)
        let flow_outcome = self
            .apply_flow_failure_tx(&tx, &job, &err_msg, now)
            .await?;

        let close_payload = serde_json::json!({
            "namespace": self.config.namespace,
            "jobId": id_s,
            "closed": true,
            "state": "failed",
            "error": err_msg,
        })
        .to_string();
        let _ = tx
            .execute(
                "SELECT pg_notify('xqueue_job_streams', $1)",
                &[&close_payload],
            )
            .await;
        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        // Post-commit: KeepJobs pruning, stream close, waiter wake, multi-level cascade
        if !removed {
            let _ = self
                .enforce_keep_jobs_retention(&queue, "failed", &effective)
                .await;
        }
        self.broadcast_pg_stream_end(&id_s, "failed", None, Some(err_msg));
        if let Some(pid) = flow_outcome.failed_parent_id {
            self.broadcast_pg_stream_end(&pid, "failed", None, flow_outcome.failed_parent_error);
        }
        if let Some(pq) = flow_outcome.promoted_queue {
            self.waiters.notify(&pq, 1);
        }
        self.propagate_flow_failures(flow_outcome.propagation).await;
        self.throughput.inc_fail(1);
        Ok(TransitionOutcome::Applied)
    }
}
