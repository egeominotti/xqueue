//! Single-transaction cached `UNNEST` batch ACK for PostgreSQL 17-19 HA.
//! Collapses N per-job transactions (~7N SQL round-trips + N WAL commits) into
//! 1 transaction with <= 6 cached statements while preserving exact `ack_impl` semantics.

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_pg_job};
use super::retention_ops::parse_pg_keep_jobs_prune;
use ahash::{AHashMap, AHashSet};
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    BatchAckOutcome, CompactJobId, JobState, KeepJobsPolicy, now_ms, resolve_effective_keep_jobs,
};

const LOCK_BATCH_SQL: &str = "\
SELECT id, queue, payload, state, lease_token, \
       floor(extract(epoch from clock_timestamp()) * 1000)::bigint \
FROM xqueue_jobs \
WHERE namespace = $1 AND id = ANY($2) \
ORDER BY id \
FOR UPDATE";

const ACK_KEEP_CTE_SQL: &str = "\
WITH del_ff AS ( \
    DELETE FROM xqueue_flow_failures WHERE namespace = $1 AND parent_id = ANY($2) \
), ins_comp AS ( \
    INSERT INTO xqueue_completions(namespace, job_id, queue, result, completed_at) \
    SELECT $1, u.id, u.queue, u.result, u.now \
    FROM UNNEST($2::text[], $3::text[], $4::bytea[], $5::bigint[]) \
      AS u(id, queue, result, now) \
    ON CONFLICT(namespace, job_id) DO UPDATE SET \
      queue = excluded.queue, result = excluded.result, completed_at = excluded.completed_at \
), upd_jobs AS ( \
    UPDATE xqueue_jobs AS j \
    SET state = 'completed', payload = u.payload, completed_at = u.now, last_heartbeat = u.now, \
        result = u.result, lease_owner = NULL, lease_token = NULL, lease_until = NULL, \
        lease_duration_ms = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL, \
        dlq_retry_state = NULL, version = j.version + 1 \
    FROM UNNEST($2::text[], $6::bytea[], $4::bytea[], $5::bigint[]) \
      AS u(id, payload, result, now) \
    WHERE j.namespace = $1 AND j.id = u.id \
) \
SELECT pg_notify('xqueue_job_streams', p) FROM UNNEST($7::text[]) AS p";

const CANDIDATE_PARENTS_SQL: &str = "\
SELECT j.id, j.queue, j.payload, j.run_at, j.priority \
FROM xqueue_jobs AS j \
WHERE j.namespace = $1 AND j.state = 'waiting-children' \
  AND EXISTS ( \
      SELECT 1 FROM xqueue_dependencies d0 \
      WHERE d0.namespace = $1 AND d0.job_id = j.id AND d0.dependency_id = ANY($2) \
  ) \
  AND NOT EXISTS ( \
      SELECT 1 FROM xqueue_dependencies d \
      LEFT JOIN xqueue_completions c \
        ON c.namespace = d.namespace AND c.job_id = d.dependency_id \
      WHERE d.namespace = $1 AND d.job_id = j.id AND c.job_id IS NULL \
  ) \
ORDER BY j.id \
FOR UPDATE OF j";

const NOTIFY_STREAMS_SQL: &str =
    "SELECT pg_notify('xqueue_job_streams', p) FROM UNNEST($1::text[]) AS p";

impl PostgresEngine {
    /// Execute a multi-job `ACKB` in one PostgreSQL transaction with cached `UNNEST` queries.
    /// Returns `Ok(None)` to fall back seamlessly to sequential `ack_impl` if duplicate IDs,
    /// missing rows, or lock-token mismatches require exact per-item prefix semantics.
    pub(super) async fn ack_batch_fast_impl(
        &self,
        ids: &[CompactJobId],
        results: Option<&[Option<Box<[u8]>>]>,
        tokens: Option<&[Option<String>]>,
        remove_on_completes: Option<&[Option<KeepJobsPolicy>]>,
    ) -> XResult<Option<BatchAckOutcome>> {
        let n = ids.len();
        if n <= 1 {
            return Ok(None);
        }
        let mut id_strs = Vec::with_capacity(n);
        let mut seen = AHashSet::with_capacity(n);
        for id in ids {
            let s = id.to_string_owned();
            if !seen.insert(s.clone()) {
                return Ok(None);
            }
            id_strs.push(s);
        }

        let mut client = self.get_conn().await?;
        let lock_stmt = client
            .prepare_cached(LOCK_BATCH_SQL)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let ack_keep_cte_stmt = client
            .prepare_cached(ACK_KEEP_CTE_SQL)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let parents_stmt = client
            .prepare_cached(CANDIDATE_PARENTS_SQL)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let notify_streams_stmt = client
            .prepare_cached(NOTIFY_STREAMS_SQL)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let rows = tx
            .query(&lock_stmt, &[&self.config.namespace, &id_strs])
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if rows.len() != n {
            let _ = tx.rollback().await;
            return Ok(None);
        }

        let mut row_map = AHashMap::with_capacity(n);
        for row in rows {
            let id_s: String = row.get(0);
            let queue: String = row.get(1);
            let payload: Vec<u8> = row.get(2);
            let state: String = row.get(3);
            let db_tok: Option<String> = row.get(4);
            let now: i64 = row.get::<_, Option<i64>>(5).unwrap_or_else(now_ms);
            row_map.insert(id_s, (queue, payload, state, db_tok, now));
        }

        let mut outcome = BatchAckOutcome::default();
        let mut active_ids = Vec::with_capacity(n);
        let mut active_queues = Vec::with_capacity(n);
        let mut active_res: Vec<Option<&[u8]>> = Vec::with_capacity(n);
        let mut active_nows = Vec::with_capacity(n);
        let mut del_ids: Vec<String> = Vec::new();
        let mut upd_ids = Vec::with_capacity(n);
        let mut upd_payloads = Vec::with_capacity(n);
        let mut upd_res: Vec<Option<&[u8]>> = Vec::with_capacity(n);
        let mut upd_nows = Vec::with_capacity(n);
        let mut stream_notifies = Vec::with_capacity(n);
        let mut retention_checks: Vec<(String, KeepJobsPolicy)> = Vec::new();
        let mut batch_now = now_ms();
        let ns_json =
            serde_json::to_string(&self.config.namespace).unwrap_or_else(|_| "\"\"".into());

        for (idx, id_s) in id_strs.iter().enumerate() {
            let Some((queue, payload, state, db_tok, now)) = row_map.remove(id_s) else {
                let _ = tx.rollback().await;
                return Ok(None);
            };
            batch_now = now;
            if state != "active" {
                outcome.ignored_ids.push(id_s.clone());
                outcome.ignored_indices.push(idx);
                continue;
            }
            let tok = tokens
                .and_then(|v| v.get(idx))
                .and_then(Option::as_deref);
            if let Some(ref expected) = db_tok
                && tok != Some(expected.as_str())
            {
                let _ = tx.rollback().await;
                return Ok(None);
            }

            let mut job = decode_pg_job(&payload)?;
            job.state = Some(JobState::Completed);
            job.completed_at = Some(now);
            job.last_heartbeat = now;
            job.progress = 100;
            job.checkpoint_result_msgpack = None;
            job.deduplication_next_job = None;

            let roc = remove_on_completes.and_then(|v| v.get(idx)).and_then(Option::as_ref);
            let effective = resolve_effective_keep_jobs(&job.remove_on_complete, roc);
            let remove_imm = effective.removes_immediately();
            let res_bytes: Option<&[u8]> = results
                .and_then(|v| v.get(idx))
                .and_then(Option::as_deref);

            active_ids.push(id_s.clone());
            active_queues.push(queue.clone());
            active_res.push(res_bytes);
            active_nows.push(now);
            if remove_imm {
                del_ids.push(id_s.clone());
            } else {
                upd_ids.push(id_s.clone());
                upd_payloads.push(encode_pg_job(&job));
                upd_res.push(res_bytes);
                upd_nows.push(now);
                if parse_pg_keep_jobs_prune(&effective).is_some() {
                    retention_checks.push((queue, effective));
                }
            }
            stream_notifies.push(format!(
                "{{\"namespace\":{ns_json},\"jobId\":{},\"closed\":true,\"state\":\"completed\"}}",
                serde_json::to_string(id_s).unwrap_or_else(|_| "\"\"".into()),
            ));
        }

        if active_ids.is_empty() {
            tx.commit()
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            return Ok(Some(outcome));
        }

        let ns = &self.config.namespace;
        let map_e = |e: tokio_postgres::Error| XQueueError::Storage(e.to_string());
        let sent_stream_notifies = del_ids.is_empty();
        if sent_stream_notifies {
            tx.execute(
                &ack_keep_cte_stmt,
                &[ns, &active_ids, &active_queues, &active_res, &active_nows, &upd_payloads, &stream_notifies],
            )
            .await
            .map_err(map_e)?;
        } else {
            tx.execute("DELETE FROM xqueue_flow_failures WHERE namespace = $1 AND parent_id = ANY($2)", &[ns, &active_ids]).await.map_err(map_e)?;
            tx.execute(
                "INSERT INTO xqueue_completions(namespace, job_id, queue, result, completed_at) \
                 SELECT $1, u.id, u.queue, u.result, u.now \
                 FROM UNNEST($2::text[], $3::text[], $4::bytea[], $5::bigint[]) AS u(id, queue, result, now) \
                 ON CONFLICT(namespace, job_id) DO UPDATE SET queue = excluded.queue, result = excluded.result, completed_at = excluded.completed_at",
                &[ns, &active_ids, &active_queues, &active_res, &active_nows],
            ).await.map_err(map_e)?;
            let _ = tx.execute("DELETE FROM xqueue_job_logs WHERE namespace = $1 AND job_id = ANY($2)", &[ns, &del_ids]).await;
            let _ = tx.execute("DELETE FROM xqueue_dependencies WHERE namespace = $1 AND job_id = ANY($2)", &[ns, &del_ids]).await;
            tx.execute("DELETE FROM xqueue_jobs WHERE namespace = $1 AND id = ANY($2)", &[ns, &del_ids]).await.map_err(map_e)?;
            if !upd_ids.is_empty() {
                tx.execute(
                    "UPDATE xqueue_jobs AS j SET state = 'completed', payload = u.payload, completed_at = u.now, last_heartbeat = u.now, \
                         result = u.result, lease_owner = NULL, lease_token = NULL, lease_until = NULL, lease_duration_ms = NULL, \
                         lease_broker_id = NULL, lease_broker_session_id = NULL, dlq_retry_state = NULL, version = j.version + 1 \
                     FROM UNNEST($2::text[], $3::bytea[], $4::bytea[], $5::bigint[]) AS u(id, payload, result, now) \
                     WHERE j.namespace = $1 AND j.id = u.id",
                    &[ns, &upd_ids, &upd_payloads, &upd_res, &upd_nows],
                ).await.map_err(map_e)?;
            }
        }

        let candidate_parents = tx.query(&parents_stmt, &[ns, &active_ids]).await.unwrap_or_default();
        let mut promoted_queues: Vec<String> = Vec::new();
        for prow in candidate_parents {
            let pid: String = prow.get(0);
            let pqueue: String = prow.get(1);
            let ppayload: Vec<u8> = prow.get(2);
            let prun_at: i64 = prow.get(3);
            let pprio: f64 = prow.get(4);
            if let Ok(mut pjob) = decode_pg_job(&ppayload)
                && !pjob.manually_parked.unwrap_or(false)
            {
                let next_st = if prun_at > batch_now { "delayed" } else if pprio > 0.0 { "prioritized" } else { "waiting" };
                pjob.state = JobState::from_str_opt(next_st);
                let enc_p = encode_pg_job(&pjob);
                let _ = tx
                    .execute(
                        "UPDATE xqueue_jobs SET state = $1, payload = $2, version = version + 1 WHERE namespace = $3 AND id = $4",
                        &[&next_st, &enc_p, ns, &pid],
                    )
                    .await;
                promoted_queues.push(pqueue);
            }
        }
        for pq in &promoted_queues {
            let _ = tx.execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[pq]).await;
        }
        if !sent_stream_notifies {
            let _ = tx.execute(&notify_streams_stmt, &[&stream_notifies]).await;
        }
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;

        for (q, policy) in retention_checks {
            let _ = self.enforce_keep_jobs_retention(&q, "completed", &policy).await;
        }
        for (id_s, res_opt) in active_ids.iter().zip(active_res.iter()) {
            let res_json = res_opt.map(msgpack_bytes_to_json);
            self.broadcast_pg_stream_end(id_s, "completed", res_json, None);
        }
        self.throughput.inc_complete(active_ids.len() as u64);
        for pq in promoted_queues {
            self.waiters.notify(&pq, 1);
        }
        Ok(Some(outcome))
    }
}
