//! PostgreSQL job logs (1-RTT PL/pgSQL) and atomic multi-broker job streams
//! (`jobStreams.ts`, `jobStreamQueries.ts`, `jobLogSchema.ts`).

use super::PostgresEngine;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::broadcast;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{CompactJobId, JobStreamChunk, JobStreamSnapshot, now_ms};
use xqueue_engine::streams::{
    JobStreamMessage, MAX_CHUNKS_PER_JOB, MAX_STREAM_BYTES_PER_JOB, normalize_stream_event,
    validate_stream_chunk_bytes,
};

impl PostgresEngine {
    pub(crate) fn broadcast_pg_stream_chunk(&self, job_id: &str, chunk: JobStreamChunk) {
        let hub = self.pg_stream_hub.read();
        if let Some((last_seq, tx)) = hub.get(job_id) {
            let prev = last_seq.fetch_max(chunk.seq, Ordering::AcqRel);
            if chunk.seq > prev {
                let _ = tx.send(JobStreamMessage::Chunk {
                    job_id: job_id.to_string(),
                    chunk,
                });
            }
        }
    }

    pub(crate) fn broadcast_pg_stream_end(
        &self,
        job_id: &str,
        state: &str,
        result: Option<serde_json::Value>,
        error: Option<String>,
    ) {
        self.streams
            .close_stream(job_id, state, result.clone(), error.clone());
        if let Some((_, tx)) = self.pg_stream_hub.write().remove(job_id) {
            let _ = tx.send(JobStreamMessage::End {
                job_id: job_id.to_string(),
                state: state.to_string(),
                result,
                error,
                truncated: false,
            });
        }
    }

    /// Append a stream chunk with DB-atomic `seq` allocation (serialized by job row lock),
    /// 64 KiB chunk cap, 1024-chunk / 2 MiB per-job trimming, and cross-broker `LISTEN/NOTIFY`.
    pub(crate) async fn stream_chunk_impl(
        &self,
        id: &CompactJobId,
        data: serde_json::Value,
        event: String,
        token: Option<&str>,
    ) -> XResult<JobStreamChunk> {
        let norm_event = normalize_stream_event(&event)?;
        let _ = validate_stream_chunk_bytes(&data)?;
        let encoded_bytes = encode_js_safe_value(&json_to_rmpv(&data))?;
        let payload_len = encoded_bytes.len() as i64;
        let id_s = id.to_string_owned();
        let ns = &self.config.namespace;

        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let locked = tx
            .query_opt(
                "SELECT state, lease_token, lease_until,
                        floor(extract(epoch from clock_timestamp()) * 1000)::bigint
                 FROM bunqueue_jobs WHERE namespace = $1 AND id = $2 FOR UPDATE",
                &[ns, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(r) = locked else {
            return Err(XQueueError::domain(
                "Job is not active",
                Some(ErrorCode::JobNotInState),
            ));
        };
        let st: String = r.get(0);
        let db_tok: Option<String> = r.get(1);
        let until: Option<i64> = r.get(2);
        let now: i64 = r.get::<_, Option<i64>>(3).unwrap_or_else(now_ms);
        if st != "active" {
            return Err(XQueueError::domain(
                "Job is not active",
                Some(ErrorCode::JobNotInState),
            ));
        }
        if let Some(tok) = token {
            if db_tok.as_deref() != Some(tok) || until.is_some_and(|u| now >= u) {
                return Err(XQueueError::lock_mismatch("Invalid or expired lock token"));
            }
        } else if db_tok.is_some() && until.is_some_and(|u| now >= u) {
            return Err(XQueueError::lock_mismatch("Invalid or expired lock token"));
        }

        let max_chunks = MAX_CHUNKS_PER_JOB as i64;
        let max_bytes = MAX_STREAM_BYTES_PER_JOB as i64;
        let row = tx
            .query_one(
                "WITH next_seq AS (
                    SELECT COALESCE(MAX(seq), 0) + 1 AS seq
                    FROM bunqueue_job_streams WHERE namespace = $1 AND job_id = $2
                 ), inserted AS (
                    INSERT INTO bunqueue_job_streams (namespace, job_id, seq, event, payload, created_at)
                    SELECT $1, $2, next_seq.seq, $3, $4, $5 FROM next_seq
                    RETURNING seq, created_at
                 ), trimmed_count AS (
                    DELETE FROM bunqueue_job_streams
                    WHERE namespace = $1 AND job_id = $2
                      AND (SELECT seq FROM inserted) > $7
                      AND seq <= (SELECT seq - $7 FROM inserted)
                 ), ranked_existing AS (
                    SELECT s.seq,
                           SUM(octet_length(s.payload)) OVER (ORDER BY s.seq DESC) + $6::bigint AS cum_bytes
                    FROM bunqueue_job_streams AS s
                    WHERE s.namespace = $1 AND s.job_id = $2
                 ), trimmed_bytes AS (
                    DELETE FROM bunqueue_job_streams
                    WHERE namespace = $1 AND job_id = $2
                      AND seq IN (SELECT seq FROM ranked_existing WHERE cum_bytes > $8)
                 ), notified AS (
                    SELECT pg_notify(
                        'bunqueue_job_streams',
                        json_build_object('namespace', $1::text, 'jobId', $2::text, 'seq', inserted.seq)::text
                    ) FROM inserted
                 )
                 SELECT (SELECT seq FROM inserted), (SELECT created_at FROM inserted),
                        (SELECT COUNT(*) FROM notified)",
                &[ns, &id_s, &norm_event, &encoded_bytes, &now, &payload_len, &max_chunks, &max_bytes],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let seq = row.get::<_, i64>(0) as u64;
        let ts: i64 = row.get(1);
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;

        let chunk = JobStreamChunk {
            seq,
            event: norm_event,
            data,
            timestamp: ts,
        };
        self.broadcast_pg_stream_chunk(&id_s, chunk.clone());
        Ok(chunk)
    }

    pub(crate) async fn get_job_stream_impl(
        &self,
        id: &CompactJobId,
        after_seq: u64,
        limit: usize,
    ) -> XResult<JobStreamSnapshot> {
        let id_s = id.to_string_owned();
        let ns = &self.config.namespace;
        let cap = limit.clamp(1, MAX_CHUNKS_PER_JOB) as i64;
        let mut client = self.get_conn().await?;
        let tx = client
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let rows = tx
            .query(
                "SELECT seq, event, payload, created_at FROM bunqueue_job_streams
                 WHERE namespace = $1 AND job_id = $2 AND seq > $3
                 ORDER BY seq ASC LIMIT $4",
                &[ns, &id_s, &(after_seq as i64), &cap],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let job_row = tx
            .query_opt(
                "SELECT state, result, error FROM bunqueue_jobs WHERE namespace = $1 AND id = $2",
                &[ns, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let comp_row = if job_row.is_none() {
            tx.query_opt(
                "SELECT result FROM bunqueue_completions WHERE namespace = $1 AND job_id = $2",
                &[ns, &id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?
        } else {
            None
        };
        let _ = tx.commit().await;

        let chunks: Vec<JobStreamChunk> = rows
            .into_iter()
            .map(|r| {
                let b: Vec<u8> = r.get(2);
                JobStreamChunk {
                    seq: r.get::<_, i64>(0) as u64,
                    event: r.get(1),
                    data: msgpack_bytes_to_json(&b),
                    timestamp: r.get(3),
                }
            })
            .collect();
        let truncated = chunks.first().is_some_and(|c| c.seq > after_seq + 1);

        if let Some(jr) = job_row {
            let st: String = jr.get(0);
            let closed = matches!(st.as_str(), "completed" | "failed");
            let result = if st == "completed" {
                jr.get::<_, Option<Vec<u8>>>(1).map(|b| msgpack_bytes_to_json(&b))
            } else {
                None
            };
            let error = if st == "failed" { jr.get(2) } else { None };
            return Ok(JobStreamSnapshot {
                chunks,
                closed,
                state: Some(st),
                result,
                error,
                truncated,
            });
        }
        if let Some(cr) = comp_row {
            let result = cr.get::<_, Option<Vec<u8>>>(0).map(|b| msgpack_bytes_to_json(&b));
            return Ok(JobStreamSnapshot {
                chunks,
                closed: true,
                state: Some("completed".to_string()),
                result,
                error: None,
                truncated,
            });
        }
        Ok(JobStreamSnapshot {
            chunks,
            closed: true,
            state: Some("unknown".to_string()),
            result: None,
            error: None,
            truncated,
        })
    }

    pub(crate) async fn subscribe_job_stream_impl(
        &self,
        id: &CompactJobId,
        after_seq: u64,
    ) -> XResult<(JobStreamSnapshot, Option<broadcast::Receiver<JobStreamMessage>>)> {
        let id_s = id.to_string_owned();
        let rx = {
            let mut hub = self.pg_stream_hub.write();
            let entry = hub.entry(id_s.clone()).or_insert_with(|| {
                let (tx, _) = broadcast::channel(512);
                (AtomicU64::new(0), tx)
            });
            entry.1.subscribe()
        };
        let snap = self
            .get_job_stream_impl(id, after_seq, MAX_CHUNKS_PER_JOB)
            .await?;
        if snap.closed {
            drop(rx);
            let mut hub = self.pg_stream_hub.write();
            if hub.get(&id_s).is_some_and(|(_, tx)| tx.receiver_count() == 0) {
                hub.remove(&id_s);
            }
            return Ok((snap, None));
        }
        Ok((snap, Some(rx)))
    }
}
