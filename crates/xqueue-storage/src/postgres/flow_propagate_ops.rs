//! Multi-level iterative flow-failure outbox propagation for PostgreSQL
//! matching `bunqueue-ref/src/infrastructure/persistence/postgres/flowFailurePropagation.ts`.

use super::PostgresEngine;
use super::codec::decode_pg_job;
use super::flow_failure_ops::FlowFailurePropagation;
use ahash::AHashSet;
use std::collections::VecDeque;
use xqueue_core::now_ms;

impl PostgresEngine {
    /// Iteratively cascade multi-level parent failures post-commit.
    pub(crate) async fn propagate_flow_failures(&self, seed: Option<FlowFailurePropagation>) {
        let Some(first) = seed else {
            return;
        };
        let mut queue = VecDeque::from([first]);
        let mut visited: AHashSet<(String, String)> = AHashSet::new();
        while let Some(item) = queue.pop_front() {
            let key = (item.parent_id.to_string_owned(), item.child_id.to_string_owned());
            if !visited.insert(key.clone()) {
                continue;
            }
            let Ok(mut client) = self.get_conn().await else {
                break;
            };
            let Ok(tx) = client.transaction().await else {
                break;
            };
            let ns = &self.config.namespace;
            let rec = tx
                .query_opt(
                    "SELECT mode, error FROM bunqueue_flow_failures
                     WHERE namespace = $1 AND parent_id = $2 AND child_id = $3",
                    &[ns, &key.0, &key.1],
                )
                .await
                .ok()
                .flatten();
            let Some(rec) = rec else {
                let _ = tx.rollback().await;
                continue;
            };
            let error_msg: String = rec.get(1);
            let edge_exists: bool = tx
                .query_one(
                    "SELECT EXISTS (
                       SELECT 1 FROM bunqueue_dependencies
                       WHERE namespace = $1 AND job_id = $2 AND dependency_id = $3
                     )",
                    &[ns, &key.0, &key.1],
                )
                .await
                .map(|r| r.get(0))
                .unwrap_or(false);
            if !edge_exists {
                let _ = tx.rollback().await;
                continue;
            }
            let _ = tx
                .execute(
                    "DELETE FROM bunqueue_flow_failures
                     WHERE namespace = $1 AND parent_id = $2 AND child_id = $3",
                    &[ns, &key.0, &key.1],
                )
                .await;
            let child_row = tx
                .query_opt(
                    "SELECT payload, state FROM bunqueue_jobs
                     WHERE namespace = $1 AND id = $2 FOR UPDATE",
                    &[ns, &key.1],
                )
                .await
                .ok()
                .flatten();
            let Some(crow) = child_row else {
                let _ = tx.commit().await;
                continue;
            };
            let cstate: String = crow.get(1);
            if cstate != "failed" {
                let _ = tx.commit().await;
                continue;
            }
            let Ok(child_job) = decode_pg_job(&crow.get::<_, Vec<u8>>(0)) else {
                let _ = tx.commit().await;
                continue;
            };
            let now: i64 = tx
                .query_one(
                    "SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
                    &[],
                )
                .await
                .map(|r| r.get(0))
                .unwrap_or_else(|_| now_ms());
            if let Ok(outcome) = self
                .apply_flow_failure_tx(&tx, &child_job, &error_msg, now)
                .await
                && tx.commit().await.is_ok()
            {
                if let Some(pid) = outcome.failed_parent_id {
                    self.streams
                        .close_stream(&pid, "failed", None, outcome.failed_parent_error);
                }
                if let Some(pq) = outcome.promoted_queue {
                    self.waiters.notify(&pq, 1);
                }
                if let Some(next) = outcome.propagation {
                    queue.push_back(next);
                }
            }
        }
    }
}
