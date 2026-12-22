//! Crash recovery, inspection queries, health reporting, and retention cleanup/archival.

use super::{WorkflowEngine, WorkflowHealth};
use crate::store::{ExecutionState, WorkflowExecution, WorkflowStats};
use std::sync::Arc;
use xqueue_core::error::XResult;
use xqueue_core::now_ms;

impl WorkflowEngine {
    /// Recover interrupted `Running`, due/signalled `Waiting`, `Compensating`, and
    /// `Failed`/`Cancelled` executions whose rollback has not yet settled (`recovery.ts`).
    pub async fn recover(self: &Arc<Self>) -> XResult<usize> {
        let now = now_ms();
        let mut recovered = 0usize;

        for state in [
            ExecutionState::Running,
            ExecutionState::Compensating,
            ExecutionState::Failed,
            ExecutionState::Cancelled,
        ] {
            let rows = self.store.list_executions(None, Some(state), 1_000).await?;
            for exec in rows {
                if matches!(state, ExecutionState::Failed | ExecutionState::Cancelled)
                    && !exec.needs_rollback()
                {
                    continue;
                }
                if self.drive_execution(&exec.id).await.is_ok() {
                    recovered += 1;
                }
            }
        }

        let waiting = self
            .store
            .list_executions(None, Some(ExecutionState::Waiting), 1_000)
            .await?;
        for exec in waiting {
            let due_timer = exec.wake_at.is_some_and(|w| w <= now);
            let signal_arrived = if let Some(ref ev) = exec.waiting_for_signal {
                self.store
                    .get_signals(&exec.id)
                    .await
                    .map(|s| s.contains_key(ev))
                    .unwrap_or(false)
            } else {
                false
            };
            if (due_timer || signal_arrived) && self.drive_execution(&exec.id).await.is_ok() {
                recovered += 1;
            }
        }

        Ok(recovered)
    }

    pub async fn get_execution(&self, id: &str) -> XResult<Option<WorkflowExecution>> {
        self.store.get_execution(id).await
    }

    pub async fn list_executions(
        &self,
        workflow_name: Option<&str>,
        state: Option<ExecutionState>,
        limit: usize,
    ) -> XResult<Vec<WorkflowExecution>> {
        self.store.list_executions(workflow_name, state, limit).await
    }

    pub async fn get_stats(&self) -> XResult<WorkflowStats> {
        self.store.stats().await
    }

    pub async fn get_health(&self) -> XResult<WorkflowHealth> {
        let stats = self.store.stats().await?;
        Ok(WorkflowHealth {
            healthy: stats.compensation_stuck == 0,
            registered_workflows: self.workflows.read().len(),
            stats,
        })
    }

    pub async fn cleanup(&self, max_age_ms: i64) -> XResult<usize> {
        let cutoff = now_ms().saturating_sub(max_age_ms.max(0));
        self.store.cleanup_older_than(cutoff, false).await
    }

    pub async fn archive(&self, max_age_ms: i64) -> XResult<usize> {
        let cutoff = now_ms().saturating_sub(max_age_ms.max(0));
        self.store.cleanup_older_than(cutoff, true).await
    }
}
