//! Authoritative PostgreSQL HA expired-lease reclamation with synchronized `payload`,
//! DLQ entry materialization, job-stream close notification, and flow-failure cascade.

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_dlq_entry, encode_pg_job};
use ahash::AHashSet;
use xqueue_core::{FailureReason, JobState, JobTimelineEntry, MAX_TIMELINE_ENTRIES, now_ms};

impl PostgresEngine {
    pub(crate) async fn reclaim_expired_leases_tx(&self, client: &mut deadpool_postgres::Object) {
        let Ok(tx) = client.transaction().await else {
            return;
        };
        let Ok(rows) = tx
            .query(
                "SELECT id, queue, payload, attempts, max_attempts,
                        floor(extract(epoch from clock_timestamp()) * 1000)::bigint
                 FROM xqueue_jobs
                 WHERE namespace = $1 AND state = 'active'
                   AND lease_until <= floor(extract(epoch from clock_timestamp()) * 1000)::bigint
                 FOR UPDATE SKIP LOCKED LIMIT 100",
                &[&self.config.namespace],
            )
            .await
        else {
            let _ = tx.rollback().await;
            return;
        };
        if rows.is_empty() {
            let _ = tx.rollback().await;
            return;
        }

        let mut wake_queues: AHashSet<String> = AHashSet::new();
        let mut closed_streams: Vec<(String, String)> = Vec::new();
        let mut propagations = Vec::new();

        for row in rows {
            let id_s: String = row.get(0);
            let queue: String = row.get(1);
            let payload: Vec<u8> = row.get(2);
            let db_attempts: i32 = row.get(3);
            let db_max: i32 = row.get(4);
            let now: i64 = row.get::<_, Option<i64>>(5).unwrap_or_else(now_ms);

            let Ok(mut job) = decode_pg_job(&payload) else {
                continue;
            };
            let next_attempts = (db_attempts.max(0) as u32).saturating_add(1);
            let max_attempts = (db_max.max(1)) as u32;
            job.attempts = next_attempts;
            job.stall_count = job.stall_count.saturating_add(1);
            job.started_at = None;

            if next_attempts >= max_attempts {
                let err_msg = "Lease expired".to_string();
                job.state = Some(JobState::Failed);
                job.completed_at = Some(now);
                job.failed_reason = Some(err_msg.clone());
                if job.timeline.len() < MAX_TIMELINE_ENTRIES {
                    job.timeline.push(JobTimelineEntry {
                        state: std::borrow::Cow::Borrowed("failed"),
                        timestamp: now,
                        attempt: Some(next_attempts),
                        worker: None,
                        error: Some(err_msg.clone()),
                    });
                }
                let new_payload = encode_pg_job(&job);
                let dlq = xqueue_core::dlq::build_dlq_entry(
                    job.clone(),
                    FailureReason::Stalled,
                    Some(err_msg.clone()),
                    now,
                    vec![],
                );
                let dlq_bytes = encode_dlq_entry(&dlq);
                let _ = tx
                    .execute(
                        "UPDATE xqueue_jobs
                         SET state = 'failed', payload = $1, attempts = $2, started_at = NULL,
                             completed_at = $3, last_heartbeat = NULL, state_meta = NULL,
                             error = $4, failure_reason = 'stalled', dlq_entry = $5,
                             lease_owner = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                             lease_token = NULL, lease_until = NULL, lease_duration_ms = NULL,
                             version = version + 1
                         WHERE namespace = $6 AND id = $7",
                        &[
                            &new_payload,
                            &(next_attempts as i32),
                            &now,
                            &err_msg,
                            &dlq_bytes,
                            &self.config.namespace,
                            &id_s,
                        ],
                    )
                    .await;
                if let Ok(outcome) = self.apply_flow_failure_tx(&tx, &job, &err_msg, now).await {
                    if let Some(pid) = outcome.failed_parent_id {
                        closed_streams.push((
                            pid,
                            outcome
                                .failed_parent_error
                                .unwrap_or_else(|| err_msg.clone()),
                        ));
                    }
                    if let Some(pq) = outcome.promoted_queue {
                        wake_queues.insert(pq);
                    }
                    if let Some(p) = outcome.propagation {
                        propagations.push(p);
                    }
                }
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
                closed_streams.push((id_s, err_msg));
            } else {
                let next_state = if job.priority > 0.0 && job.group_id.is_none() {
                    "prioritized"
                } else {
                    "waiting"
                };
                job.state = JobState::from_str_opt(next_state);
                let new_payload = encode_pg_job(&job);
                let _ = tx
                    .execute(
                        "UPDATE xqueue_jobs
                         SET state = $1, payload = $2, attempts = $3, started_at = NULL,
                             last_heartbeat = NULL, state_meta = NULL,
                             lease_owner = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                             lease_token = NULL, lease_until = NULL, lease_duration_ms = NULL,
                             version = version + 1
                         WHERE namespace = $4 AND id = $5",
                        &[
                            &next_state,
                            &new_payload,
                            &(next_attempts as i32),
                            &self.config.namespace,
                            &id_s,
                        ],
                    )
                    .await;
                wake_queues.insert(queue);
            }
        }

        for q in &wake_queues {
            let _ = tx
                .execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[q])
                .await;
        }
        if tx.commit().await.is_ok() {
            for q in wake_queues {
                self.waiters.notify(&q, 8);
            }
            for (jid, err) in closed_streams {
                self.broadcast_pg_stream_end(&jid, "failed", None, Some(err));
            }
            for p in propagations {
                self.propagate_flow_failures(Some(p)).await;
            }
        }
    }
}
