//! `WorkflowStore` implementation backed by `SqliteWorkflowStore`.

use super::sqlite_init::{
    SQLITE_EXEC_COLS, SQLITE_STEP_COLS, SqliteWorkflowStore, row_to_exec, row_to_step,
};
use super::types::{
    ExecutionState, StepRecord, WorkflowExecution, WorkflowStats, WorkflowStore,
};
use async_trait::async_trait;
use rusqlite::{OptionalExtension, params};
use std::collections::BTreeMap;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::now_ms;

fn stor(e: impl std::fmt::Display) -> XQueueError {
    XQueueError::Storage(e.to_string())
}

#[async_trait]
impl WorkflowStore for SqliteWorkflowStore {
    async fn save_execution(&self, exec: &WorkflowExecution) -> XResult<()> {
        let conn = self.conn.lock();
        let rb = exec.rollback_status.map(|r| r.as_str());
        let committed = exec.committed_at.map(|v| v as i64);
        conn.execute(
            "INSERT INTO executions
             (id, workflow_name, definition_hash, state, rollback_status, cancelled, committed_at,
              input_json, steps_json, signals_json, decisions_json, waiting_for_signal,
              waiting_since, wake_at, error, parent_execution_id, created_at, updated_at, archived)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)
             ON CONFLICT(id) DO UPDATE SET
               state=excluded.state, rollback_status=excluded.rollback_status,
               cancelled=excluded.cancelled, committed_at=excluded.committed_at,
               steps_json=excluded.steps_json, signals_json=excluded.signals_json,
               decisions_json=excluded.decisions_json,
               waiting_for_signal=excluded.waiting_for_signal,
               waiting_since=excluded.waiting_since, wake_at=excluded.wake_at,
               error=excluded.error, parent_execution_id=excluded.parent_execution_id,
               updated_at=excluded.updated_at, archived=excluded.archived",
            params![
                exec.id,
                exec.workflow_name,
                exec.definition_hash,
                exec.state.as_str(),
                rb,
                if exec.cancelled { 1i32 } else { 0i32 },
                committed,
                serde_json::to_string(&exec.input).unwrap_or_else(|_| "null".into()),
                serde_json::to_string(&exec.steps).unwrap_or_else(|_| "{}".into()),
                serde_json::to_string(&exec.signals).unwrap_or_else(|_| "{}".into()),
                serde_json::to_string(&exec.decisions).unwrap_or_else(|_| "{}".into()),
                exec.waiting_for_signal,
                exec.waiting_since,
                exec.wake_at,
                exec.error,
                exec.parent_execution_id,
                exec.created_at,
                exec.updated_at,
                if exec.archived { 1i32 } else { 0i32 },
            ],
        )
        .map_err(stor)?;
        Ok(())
    }

    async fn get_execution(&self, id: &str) -> XResult<Option<WorkflowExecution>> {
        let conn = self.conn.lock();
        let sql = format!("SELECT {SQLITE_EXEC_COLS} FROM executions WHERE id = ?1");
        conn.query_row(&sql, params![id], row_to_exec)
            .optional()
            .map_err(stor)
    }

    async fn list_executions(
        &self,
        workflow_name: Option<&str>,
        state: Option<ExecutionState>,
        limit: usize,
    ) -> XResult<Vec<WorkflowExecution>> {
        let conn = self.conn.lock();
        let sql = format!(
            "SELECT {SQLITE_EXEC_COLS} FROM executions
             WHERE (?1 IS NULL OR workflow_name = ?1) AND (?2 IS NULL OR state = ?2)
             ORDER BY created_at DESC LIMIT ?3"
        );
        let mut stmt = conn.prepare(&sql).map_err(stor)?;
        let st_str = state.map(|s| s.as_str());
        let rows = stmt
            .query_map(params![workflow_name, st_str, limit.max(1) as i64], row_to_exec)
            .map_err(stor)?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    async fn record_step(&self, execution_id: &str, step: &StepRecord) -> XResult<()> {
        let conn = self.conn.lock();
        let meta_s = serde_json::to_string(&step.meta()).unwrap_or_else(|_| "{}".into());
        conn.execute(
            "INSERT INTO step_records
             (execution_id, idempotency_key, step_name, occurrence, direction, status,
              result_json, error, completed_at, meta_json)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
             ON CONFLICT(execution_id, idempotency_key) DO UPDATE SET
               status=excluded.status, result_json=excluded.result_json, error=excluded.error,
               completed_at=excluded.completed_at, meta_json=excluded.meta_json",
            params![
                execution_id,
                step.idempotency_key,
                step.step_name,
                step.occurrence as i64,
                step.direction,
                step.status,
                step.result.as_ref().and_then(|v| serde_json::to_string(v).ok()),
                step.error,
                step.completed_at,
                meta_s,
            ],
        )
        .map_err(stor)?;
        Ok(())
    }

    async fn get_steps(&self, execution_id: &str) -> XResult<Vec<StepRecord>> {
        let conn = self.conn.lock();
        let sql = format!(
            "SELECT {SQLITE_STEP_COLS} FROM step_records WHERE execution_id = ?1 ORDER BY rowid ASC"
        );
        let mut stmt = conn.prepare(&sql).map_err(stor)?;
        let rows = stmt.query_map(params![execution_id], row_to_step).map_err(stor)?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    async fn get_step_by_key(
        &self,
        execution_id: &str,
        idempotency_key: &str,
    ) -> XResult<Option<StepRecord>> {
        let conn = self.conn.lock();
        let sql = format!(
            "SELECT {SQLITE_STEP_COLS} FROM step_records
             WHERE execution_id = ?1 AND idempotency_key = ?2"
        );
        conn.query_row(&sql, params![execution_id, idempotency_key], row_to_step)
            .optional()
            .map_err(stor)
    }

    async fn save_signal(
        &self,
        execution_id: &str,
        event_name: &str,
        payload: &serde_json::Value,
    ) -> XResult<()> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO signals (execution_id, event_name, payload_json, received_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(execution_id, event_name) DO UPDATE SET
               payload_json=excluded.payload_json, received_at=excluded.received_at",
            params![
                execution_id,
                event_name,
                serde_json::to_string(payload).unwrap_or_else(|_| "null".into()),
                now_ms(),
            ],
        )
        .map_err(stor)?;
        Ok(())
    }

    async fn get_signals(&self, execution_id: &str) -> XResult<BTreeMap<String, serde_json::Value>> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare("SELECT event_name, payload_json FROM signals WHERE execution_id = ?1")
            .map_err(stor)?;
        let mut map = BTreeMap::new();
        let rows = stmt
            .query_map(params![execution_id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(stor)?;
        for (k, raw) in rows.flatten() {
            map.insert(k, serde_json::from_str(&raw).unwrap_or(serde_json::Value::Null));
        }
        Ok(map)
    }

    async fn try_acquire_lease(&self, execution_id: &str, owner: &str, ttl_ms: i64) -> XResult<bool> {
        let now = now_ms();
        let exp = now.saturating_add(ttl_ms.max(1_000));
        let conn = self.conn.lock();
        let changed = conn
            .execute(
                "INSERT INTO leases (execution_id, owner, expires_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(execution_id) DO UPDATE SET owner=excluded.owner, expires_at=excluded.expires_at
                 WHERE leases.expires_at <= ?4 OR leases.owner = ?2",
                params![execution_id, owner, exp, now],
            )
            .map_err(stor)?;
        Ok(changed > 0)
    }

    async fn release_lease(&self, execution_id: &str, owner: &str) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "DELETE FROM leases WHERE execution_id = ?1 AND owner = ?2",
            params![execution_id, owner],
        );
        Ok(())
    }

    async fn stats(&self) -> XResult<WorkflowStats> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare(
                "SELECT state, rollback_status, archived, COUNT(*) FROM executions
                 GROUP BY state, rollback_status, archived",
            )
            .map_err(stor)?;
        let mut st = WorkflowStats::default();
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, i32>(2)? != 0,
                    r.get::<_, i64>(3)?,
                ))
            })
            .map_err(stor)?;
        for (state, rb, archived, cnt) in rows.flatten() {
            accumulate_stat(&mut st, &state, rb.is_none(), archived, cnt.max(0) as usize);
        }
        Ok(st)
    }

    async fn cleanup_older_than(&self, cutoff_ms: i64, archive_only: bool) -> XResult<usize> {
        let mut conn = self.conn.lock();
        if archive_only {
            return conn
                .execute(
                    "UPDATE executions SET archived = 1 WHERE archived = 0 AND updated_at < ?1
                       AND (state = 'completed' OR (state IN ('failed','cancelled') AND rollback_status IS NOT NULL))",
                    params![cutoff_ms],
                )
                .map_err(stor);
        }
        let tx = conn.transaction().map_err(stor)?;
        let cond = "SELECT id FROM executions WHERE updated_at < ?1 \
            AND (state = 'completed' OR (state IN ('failed','cancelled') AND rollback_status IS NOT NULL))";
        tx.execute(&format!("DELETE FROM step_records WHERE execution_id IN ({cond})"), params![cutoff_ms]).map_err(stor)?;
        tx.execute(&format!("DELETE FROM signals WHERE execution_id IN ({cond})"), params![cutoff_ms]).map_err(stor)?;
        tx.execute(&format!("DELETE FROM leases WHERE execution_id IN ({cond})"), params![cutoff_ms]).map_err(stor)?;
        let n = tx.execute(&format!("DELETE FROM executions WHERE id IN ({cond})"), params![cutoff_ms]).map_err(stor)?;
        tx.commit().map_err(stor)?;
        Ok(n)
    }
}

pub(super) fn accumulate_stat(
    st: &mut WorkflowStats,
    state: &str,
    needs_rb: bool,
    archived: bool,
    n: usize,
) {
    if archived {
        st.archived += n;
        return;
    }
    st.total += n;
    match state {
        "running" => st.running += n,
        "waiting" => st.waiting += n,
        "completed" => st.completed += n,
        "failed" => {
            st.failed += n;
            if needs_rb {
                st.needs_rollback += n;
            }
        }
        "cancelled" => {
            st.cancelled += n;
            if needs_rb {
                st.needs_rollback += n;
            }
        }
        "compensating" => st.compensating += n,
        "compensation-stuck" => st.compensation_stuck += n,
        _ => {}
    }
}
