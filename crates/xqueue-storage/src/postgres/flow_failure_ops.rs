//! PostgreSQL flow child-failure policies (`Fail`, `Continue`, `Ignore`, `Remove`)
//! matching `bunqueue-ref/src/infrastructure/persistence/postgres/flowFailures.ts:103-273`.

use super::PostgresEngine;
use super::codec::{decode_pg_job, encode_dlq_entry, encode_pg_job};
use ahash::AHashSet;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    CompactJobId, FailureReason, FlowFailureMode, Job, JobState, JobTimelineEntry,
    MAX_TIMELINE_ENTRIES,
};

#[derive(Debug, Clone)]
pub(crate) struct FlowFailurePropagation {
    pub(crate) parent_id: CompactJobId,
    pub(crate) child_id: CompactJobId,
}

#[derive(Debug, Default)]
pub(crate) struct FlowFailureOutcome {
    pub(crate) propagation: Option<FlowFailurePropagation>,
    pub(crate) promoted_queue: Option<String>,
    pub(crate) failed_parent_id: Option<String>,
    pub(crate) failed_parent_error: Option<String>,
}

fn ready_state_for_parent(parent: &Job, now: i64) -> &'static str {
    if parent.run_at > now {
        "delayed"
    } else if parent.priority > 0.0 {
        "prioritized"
    } else {
        "waiting"
    }
}

impl PostgresEngine {
    /// Apply a terminal child's configured parent failure policy inside `tx`.
    pub(crate) async fn apply_flow_failure_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        child: &Job,
        err_msg: &str,
        now: i64,
    ) -> XResult<FlowFailureOutcome> {
        let Some(ref parent_id) = child.parent_id else {
            return Ok(FlowFailureOutcome::default());
        };
        let Some(mode) = FlowFailureMode::from_flags(
            child.fail_parent_on_failure,
            child.continue_parent_on_failure,
            child.ignore_dependency_on_failure,
            child.remove_dependency_on_failure,
        ) else {
            return Ok(FlowFailureOutcome::default());
        };

        let parent_id_s = parent_id.to_string_owned();
        let row = tx
            .query_opt(
                "SELECT payload, state FROM bunqueue_jobs
                 WHERE namespace = $1 AND id = $2 FOR UPDATE",
                &[&self.config.namespace, &parent_id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(row) = row else {
            return Ok(FlowFailureOutcome::default());
        };
        let parent_state: String = row.get(1);
        let is_linkable = matches!(
            parent_state.as_str(),
            "waiting" | "prioritized" | "delayed" | "waiting-children"
        );
        if !is_linkable && (parent_state != "active" || mode == FlowFailureMode::Fail) {
            return Ok(FlowFailureOutcome::default());
        }

        let parent = decode_pg_job(&row.get::<_, Vec<u8>>(0))?;
        match mode {
            FlowFailureMode::Fail => self.fail_flow_parent_tx(tx, parent, child, err_msg, now).await,
            FlowFailureMode::Continue | FlowFailureMode::Ignore | FlowFailureMode::Remove => {
                self.release_flow_parent_deps_tx(tx, parent, child, mode, err_msg, &parent_state, now).await
            }
        }
    }

    async fn fail_flow_parent_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        mut parent: Job,
        child: &Job,
        err_msg: &str,
        now: i64,
    ) -> XResult<FlowFailureOutcome> {
        let ns = &self.config.namespace;
        let parent_id_s = parent.id.to_string_owned();
        let msg = format!("Child job {} failed: {err_msg}", child.id);
        parent.deduplication_next_job = None;
        parent.completed_at = Some(now);
        parent.state = Some(JobState::Failed);
        parent.failed_reason = Some(msg.clone());
        if parent.timeline.len() < MAX_TIMELINE_ENTRIES {
            parent.timeline.push(JobTimelineEntry {
                state: "failed".to_string(),
                timestamp: now,
                attempt: None,
                worker: None,
                error: Some(msg.clone()),
            });
        }
        let dlq = xqueue_core::dlq::build_dlq_entry(parent.clone(), FailureReason::Unknown, Some(msg.clone()), now, vec![]);
        let dlq_bytes = encode_dlq_entry(&dlq);
        let parent_payload = encode_pg_job(&parent);
        tx.execute("DELETE FROM bunqueue_dependencies WHERE namespace = $1 AND job_id = $2", &[ns, &parent_id_s])
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.execute("DELETE FROM bunqueue_flow_failures WHERE namespace = $1 AND parent_id = $2", &[ns, &parent_id_s])
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.execute(
            "UPDATE bunqueue_jobs
             SET payload = $1, last_heartbeat = NULL, state_meta = NULL,
                 state = 'failed', completed_at = $2, error = $3,
                 failure_reason = 'unknown', dlq_entry = $4, dlq_retry_state = NULL,
                 lease_owner = NULL, lease_token = NULL, lease_until = NULL, lease_duration_ms = NULL,
                 version = version + 1
             WHERE namespace = $5 AND id = $6",
            &[&parent_payload, &now, &msg, &dlq_bytes, ns, &parent_id_s],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let propagation = if let (Some(gp_id), Some(gp_mode)) = (
            parent.parent_id.as_ref(),
            FlowFailureMode::from_flags(
                parent.fail_parent_on_failure,
                parent.continue_parent_on_failure,
                parent.ignore_dependency_on_failure,
                parent.remove_dependency_on_failure,
            ),
        ) {
            let gp_s = gp_id.to_string_owned();
            let inserted = tx
                .query_opt(
                    "INSERT INTO bunqueue_flow_failures
                       (namespace, parent_id, child_id, child_queue, mode, error, created_at)
                     SELECT $1, $2, $3, $4, $5, $6, $7
                     WHERE EXISTS (
                       SELECT 1 FROM bunqueue_dependencies
                       WHERE namespace = $1 AND job_id = $2 AND dependency_id = $3
                     )
                     ON CONFLICT (namespace, parent_id, child_id) DO UPDATE SET
                       child_queue = excluded.child_queue, mode = excluded.mode,
                       error = excluded.error, created_at = excluded.created_at
                     RETURNING child_id",
                    &[ns, &gp_s, &parent_id_s, &parent.queue, &gp_mode.as_str(), &msg, &now],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            inserted.map(|_| FlowFailurePropagation {
                parent_id: gp_id.clone(),
                child_id: parent.id.clone(),
            })
        } else {
            None
        };

        Ok(FlowFailureOutcome {
            propagation,
            promoted_queue: None,
            failed_parent_id: Some(parent_id_s),
            failed_parent_error: Some(msg),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn release_flow_parent_deps_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        mut parent: Job,
        child: &Job,
        mode: FlowFailureMode,
        err_msg: &str,
        parent_state: &str,
        now: i64,
    ) -> XResult<FlowFailureOutcome> {
        let ns = &self.config.namespace;
        let parent_id_s = parent.id.to_string_owned();
        let child_id_s = child.id.to_string_owned();

        if matches!(mode, FlowFailureMode::Ignore | FlowFailureMode::Continue) {
            tx.execute(
                "INSERT INTO bunqueue_flow_failures
                   (namespace, parent_id, child_id, child_queue, mode, error, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (namespace, parent_id, child_id) DO UPDATE SET
                   child_queue = excluded.child_queue, mode = excluded.mode,
                   error = excluded.error, created_at = excluded.created_at",
                &[ns, &parent_id_s, &child_id_s, &child.queue, &mode.as_str(), &err_msg, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }

        let released: Vec<String> = if mode == FlowFailureMode::Continue {
            let mut all: Vec<String> = parent.depends_on.iter().map(|d| d.to_string_owned()).collect();
            if !all.iter().any(|x| x == &child_id_s) {
                all.push(child_id_s.clone());
            }
            all
        } else {
            vec![child_id_s]
        };

        tx.execute(
            "DELETE FROM bunqueue_dependencies
             WHERE namespace = $1 AND job_id = $2 AND dependency_id = ANY($3)",
            &[ns, &parent_id_s, &released],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let rel_set: AHashSet<&str> = released.iter().map(String::as_str).collect();
        parent
            .depends_on
            .retain(|d| d.with_str(|s| !rel_set.contains(s)));

        if parent_state == "active" {
            let new_payload = encode_pg_job(&parent);
            tx.execute(
                "UPDATE bunqueue_jobs SET payload = $1, version = version + 1
                 WHERE namespace = $2 AND id = $3",
                &[&new_payload, ns, &parent_id_s],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
            return Ok(FlowFailureOutcome::default());
        }

        let unresolved: i64 = tx
            .query_one(
                "SELECT COUNT(*) FROM bunqueue_dependencies AS d
                 WHERE d.namespace = $1 AND d.job_id = $2
                   AND NOT EXISTS (
                     SELECT 1 FROM bunqueue_completions AS c
                     WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id
                   )",
                &[ns, &parent_id_s],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let promoted = unresolved == 0 && !parent.manually_parked.unwrap_or(false);
        let next_state = if promoted {
            ready_state_for_parent(&parent, now)
        } else {
            "waiting-children"
        };
        parent.state = JobState::from_str_opt(next_state);
        let new_payload = encode_pg_job(&parent);
        tx.execute(
            "UPDATE bunqueue_jobs SET payload = $1, state = $2, version = version + 1
             WHERE namespace = $3 AND id = $4",
            &[&new_payload, &next_state, ns, &parent_id_s],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if promoted {
            let _ = tx
                .execute("SELECT pg_notify('bunqueue_jobs_changed', $1)", &[&parent.queue])
                .await;
        }
        Ok(FlowFailureOutcome {
            propagation: None,
            promoted_queue: promoted.then_some(parent.queue),
            failed_parent_id: None,
            failed_parent_error: None,
        })
    }
}
