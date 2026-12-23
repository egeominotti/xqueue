//! PostgreSQL job ACK and batch ACK operations with KeepJobs retention and dependency promotion.

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_pg_job};
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{
    BatchAckOutcome, CompactJobId, JobState, KeepJobsPolicy, TransitionOutcome, now_ms,
    resolve_effective_keep_jobs,
};

impl PostgresEngine {
    pub(crate) async fn ack_impl(
        &self,
        id: &CompactJobId,
        result_msgpack: Option<Box<[u8]>>,
        token: Option<&str>,
        remove_on_complete: Option<KeepJobsPolicy>,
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
                        floor(extract(epoch from clock_timestamp()) * 1000)::bigint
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
        if state != "active" {
            return Ok(TransitionOutcome::AlreadyFinalized);
        }
        if let Some(ref expected) = db_tok
            && token != Some(expected.as_str())
        {
            return Err(XQueueError::lock_mismatch("Invalid lock token"));
        }

        let mut job = decode_pg_job(&payload)?;
        job.state = Some(JobState::Completed);
        job.completed_at = Some(now);
        job.last_heartbeat = now;
        job.progress = 100;
        job.checkpoint_result_msgpack = None;
        job.deduplication_next_job = None;

        // Job-level active policy beats worker override (`resolve_effective_keep_jobs`).
        let effective = resolve_effective_keep_jobs(&job.remove_on_complete, remove_on_complete.as_ref());
        let remove_imm = effective.removes_immediately();
        // Preserve explicit `result: null` (`Some([0xc0])`) vs omitted (`None` -> SQL NULL).
        let res_bytes: Option<&[u8]> = result_msgpack.as_deref();

        tx.execute(
            "DELETE FROM xqueue_flow_failures WHERE namespace = $1 AND parent_id = $2",
            &[&self.config.namespace, &id_s],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;

        tx.execute(
            "INSERT INTO xqueue_completions(namespace, job_id, queue, result, completed_at)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT(namespace, job_id) DO UPDATE SET
               queue = excluded.queue, result = excluded.result, completed_at = excluded.completed_at",
            &[&self.config.namespace, &id_s, &queue, &res_bytes, &now],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;

        if remove_imm {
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
            tx.execute(
                "UPDATE xqueue_jobs
                 SET state = 'completed', payload = $1, completed_at = $2, last_heartbeat = $2,
                     result = $3, lease_owner = NULL, lease_token = NULL, lease_until = NULL,
                     lease_duration_ms = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                     dlq_retry_state = NULL, version = version + 1
                 WHERE namespace = $4 AND id = $5",
                &[&new_payload, &now, &res_bytes, &self.config.namespace, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }

        // Resolve dependents whose dependencies are all in xqueue_completions (skipping manually_parked)
        let candidate_parents = tx
            .query(
                "SELECT j.id, j.queue, j.payload, j.run_at, j.priority
                 FROM xqueue_jobs AS j
                 WHERE j.namespace = $1 AND j.state = 'waiting-children'
                   AND EXISTS (
                       SELECT 1 FROM xqueue_dependencies d0
                       WHERE d0.namespace = $1 AND d0.job_id = j.id AND d0.dependency_id = $2
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM xqueue_dependencies d
                       LEFT JOIN xqueue_completions c
                         ON c.namespace = d.namespace AND c.job_id = d.dependency_id
                       WHERE d.namespace = $1 AND d.job_id = j.id AND c.job_id IS NULL
                   )
                 ORDER BY j.id
                 FOR UPDATE OF j",
                &[&self.config.namespace, &id_s],
            )
            .await
            .unwrap_or_default();

        let mut promoted_queues: Vec<String> = Vec::new();
        for prow in candidate_parents {
            let pid: String = prow.get(0);
            let pqueue: String = prow.get(1);
            let ppayload: Vec<u8> = prow.get(2);
            let prun_at: i64 = prow.get(3);
            let pprio: f64 = prow.get(4);
            if let Ok(mut pjob) = decode_pg_job(&ppayload) {
                if pjob.manually_parked.unwrap_or(false) {
                    continue;
                }
                let next_st = if prun_at > now {
                    "delayed"
                } else if pprio > 0.0 {
                    "prioritized"
                } else {
                    "waiting"
                };
                pjob.state = JobState::from_str_opt(next_st);
                let enc_p = encode_pg_job(&pjob);
                let _ = tx
                    .execute(
                        "UPDATE xqueue_jobs SET state = $1, payload = $2, version = version + 1
                         WHERE namespace = $3 AND id = $4",
                        &[&next_st, &enc_p, &self.config.namespace, &pid],
                    )
                    .await;
                promoted_queues.push(pqueue);
            }
        }

        for pq in &promoted_queues {
            let _ = tx
                .execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[pq])
                .await;
        }
        let close_payload = serde_json::json!({
            "namespace": self.config.namespace,
            "jobId": id_s,
            "closed": true,
            "state": "completed",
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

        // Enforce KeepJobs retention post-commit (`keepJobsRetention.ts:247-271`)
        if !remove_imm {
            let _ = self
                .enforce_keep_jobs_retention(&queue, "completed", &effective)
                .await;
        }

        let res_json = result_msgpack.as_deref().map(msgpack_bytes_to_json);
        self.broadcast_pg_stream_end(&id_s, "completed", res_json, None);
        self.throughput.inc_complete(1);
        for pq in promoted_queues {
            self.waiters.notify(&pq, 1);
        }
        Ok(TransitionOutcome::Applied)
    }

    pub(crate) async fn ack_batch_impl(
        &self,
        ids: Vec<CompactJobId>,
        results: Option<Vec<Option<Box<[u8]>>>>,
        tokens: Option<Vec<Option<String>>>,
        remove_on_completes: Option<Vec<Option<KeepJobsPolicy>>>,
    ) -> XResult<BatchAckOutcome> {
        if ids.len() > 1
            && let Some(outcome) = self
                .ack_batch_fast_impl(
                    &ids,
                    results.as_deref(),
                    tokens.as_deref(),
                    remove_on_completes.as_deref(),
                )
                .await?
        {
            return Ok(outcome);
        }
        let mut outcome = BatchAckOutcome::default();
        let mut r_it = results.map(|v| v.into_iter());
        let mut t_it = tokens.map(|v| v.into_iter());
        let mut roc_it = remove_on_completes.map(|v| v.into_iter());
        for (idx, id) in ids.into_iter().enumerate() {
            let r = r_it.as_mut().and_then(|i| i.next()).flatten();
            let t = t_it.as_mut().and_then(|i| i.next()).flatten();
            let roc = roc_it.as_mut().and_then(|i| i.next()).flatten();
            if self.ack_impl(&id, r, t.as_deref(), roc).await?
                == TransitionOutcome::AlreadyFinalized
            {
                outcome.ignored_ids.push(id.to_string_owned());
                outcome.ignored_indices.push(idx);
            }
        }
        Ok(outcome)
    }
}
