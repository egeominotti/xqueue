//! `WorkflowStore` implementation backed by `PostgresWorkflowStore`.

use super::pg_init::{
    PG_EXEC_COLS, PG_STEP_COLS, PostgresWorkflowStore, pg_row_to_exec, pg_row_to_step,
};
use super::sqlite_ops::accumulate_stat;
use super::types::{
    ExecutionState, StepRecord, WorkflowExecution, WorkflowStats, WorkflowStore,
};
use async_trait::async_trait;
use std::collections::BTreeMap;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::now_ms;

fn stor(e: impl std::fmt::Display) -> XQueueError {
    XQueueError::Storage(e.to_string())
}

#[async_trait]
impl WorkflowStore for PostgresWorkflowStore {
    async fn save_execution(&self, exec: &WorkflowExecution) -> XResult<()> {
        let c = self.pool.get().await.map_err(stor)?;
        let inp = serde_json::to_string(&exec.input).unwrap_or_else(|_| "null".into());
        let stp = serde_json::to_string(&exec.steps).unwrap_or_else(|_| "{}".into());
        let sig = serde_json::to_string(&exec.signals).unwrap_or_else(|_| "{}".into());
        let dec = serde_json::to_string(&exec.decisions).unwrap_or_else(|_| "{}".into());
        let rb = exec.rollback_status.map(|r| r.as_str().to_string());
        let committed = exec.committed_at.map(|v| v as i64);
        c.execute(
            "INSERT INTO xqueue_wf_executions
             (namespace, id, workflow_name, definition_hash, state, rollback_status, cancelled,
              committed_at, input_json, steps_json, signals_json, decisions_json,
              waiting_for_signal, waiting_since, wake_at, error, parent_execution_id,
              created_at, updated_at, archived)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)
             ON CONFLICT (namespace, id) DO UPDATE SET
               state=EXCLUDED.state, rollback_status=EXCLUDED.rollback_status,
               cancelled=EXCLUDED.cancelled, committed_at=EXCLUDED.committed_at,
               steps_json=EXCLUDED.steps_json, signals_json=EXCLUDED.signals_json,
               decisions_json=EXCLUDED.decisions_json,
               waiting_for_signal=EXCLUDED.waiting_for_signal,
               waiting_since=EXCLUDED.waiting_since, wake_at=EXCLUDED.wake_at,
               error=EXCLUDED.error, parent_execution_id=EXCLUDED.parent_execution_id,
               updated_at=EXCLUDED.updated_at, archived=EXCLUDED.archived",
            &[
                &self.namespace,
                &exec.id,
                &exec.workflow_name,
                &exec.definition_hash,
                &exec.state.as_str(),
                &rb,
                &exec.cancelled,
                &committed,
                &inp,
                &stp,
                &sig,
                &dec,
                &exec.waiting_for_signal,
                &exec.waiting_since,
                &exec.wake_at,
                &exec.error,
                &exec.parent_execution_id,
                &exec.created_at,
                &exec.updated_at,
                &exec.archived,
            ],
        )
        .await
        .map_err(stor)?;
        Ok(())
    }

    async fn get_execution(&self, id: &str) -> XResult<Option<WorkflowExecution>> {
        let c = self.pool.get().await.map_err(stor)?;
        let sql = format!(
            "SELECT {PG_EXEC_COLS} FROM xqueue_wf_executions WHERE namespace = $1 AND id = $2"
        );
        let row = c.query_opt(&sql, &[&self.namespace, &id]).await.map_err(stor)?;
        Ok(row.map(pg_row_to_exec))
    }

    async fn list_executions(
        &self,
        workflow_name: Option<&str>,
        state: Option<ExecutionState>,
        limit: usize,
    ) -> XResult<Vec<WorkflowExecution>> {
        let c = self.pool.get().await.map_err(stor)?;
        let st_s = state.map(|s| s.as_str().to_string());
        let wn = workflow_name.map(ToString::to_string);
        let sql = format!(
            "SELECT {PG_EXEC_COLS} FROM xqueue_wf_executions
             WHERE namespace = $1 AND ($2::TEXT IS NULL OR workflow_name = $2)
               AND ($3::TEXT IS NULL OR state = $3)
             ORDER BY created_at DESC LIMIT $4"
        );
        let rows = c
            .query(&sql, &[&self.namespace, &wn, &st_s, &(limit.max(1) as i64)])
            .await
            .map_err(stor)?;
        Ok(rows.into_iter().map(pg_row_to_exec).collect())
    }

    async fn record_step(&self, execution_id: &str, step: &StepRecord) -> XResult<()> {
        let c = self.pool.get().await.map_err(stor)?;
        let res = step.result.as_ref().and_then(|v| serde_json::to_string(v).ok());
        let meta = serde_json::to_string(&step.meta()).unwrap_or_else(|_| "{}".into());
        let occ = step.occurrence as i64;
        c.execute(
            "INSERT INTO xqueue_wf_steps
             (namespace, execution_id, idempotency_key, step_name, occurrence, direction,
              status, result_json, error, completed_at, meta_json)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
             ON CONFLICT (namespace, execution_id, idempotency_key) DO UPDATE SET
               status=EXCLUDED.status, result_json=EXCLUDED.result_json, error=EXCLUDED.error,
               completed_at=EXCLUDED.completed_at, meta_json=EXCLUDED.meta_json",
            &[
                &self.namespace,
                &execution_id,
                &step.idempotency_key,
                &step.step_name,
                &occ,
                &step.direction,
                &step.status,
                &res,
                &step.error,
                &step.completed_at,
                &meta,
            ],
        )
        .await
        .map_err(stor)?;
        Ok(())
    }

    async fn get_steps(&self, execution_id: &str) -> XResult<Vec<StepRecord>> {
        let c = self.pool.get().await.map_err(stor)?;
        let sql = format!(
            "SELECT {PG_STEP_COLS} FROM xqueue_wf_steps
             WHERE namespace = $1 AND execution_id = $2 ORDER BY seq ASC"
        );
        let rows = c
            .query(&sql, &[&self.namespace, &execution_id])
            .await
            .map_err(stor)?;
        Ok(rows.into_iter().map(pg_row_to_step).collect())
    }

    async fn get_step_by_key(
        &self,
        execution_id: &str,
        idempotency_key: &str,
    ) -> XResult<Option<StepRecord>> {
        let c = self.pool.get().await.map_err(stor)?;
        let sql = format!(
            "SELECT {PG_STEP_COLS} FROM xqueue_wf_steps
             WHERE namespace = $1 AND execution_id = $2 AND idempotency_key = $3"
        );
        let row = c
            .query_opt(&sql, &[&self.namespace, &execution_id, &idempotency_key])
            .await
            .map_err(stor)?;
        Ok(row.map(pg_row_to_step))
    }

    async fn save_signal(
        &self,
        execution_id: &str,
        event_name: &str,
        payload: &serde_json::Value,
    ) -> XResult<()> {
        let c = self.pool.get().await.map_err(stor)?;
        let p = serde_json::to_string(payload).unwrap_or_else(|_| "null".into());
        c.execute(
            "INSERT INTO xqueue_wf_signals (namespace, execution_id, event_name, payload_json, received_at)
             VALUES ($1,$2,$3,$4,$5)
             ON CONFLICT (namespace, execution_id, event_name) DO UPDATE SET
               payload_json=EXCLUDED.payload_json, received_at=EXCLUDED.received_at",
            &[&self.namespace, &execution_id, &event_name, &p, &now_ms()],
        )
        .await
        .map_err(stor)?;
        Ok(())
    }

    async fn get_signals(&self, execution_id: &str) -> XResult<BTreeMap<String, serde_json::Value>> {
        let c = self.pool.get().await.map_err(stor)?;
        let rows = c
            .query(
                "SELECT event_name, payload_json FROM xqueue_wf_signals WHERE namespace = $1 AND execution_id = $2",
                &[&self.namespace, &execution_id],
            )
            .await
            .map_err(stor)?;
        let mut map = BTreeMap::new();
        for r in rows {
            let k: String = r.get(0);
            let ps: String = r.get(1);
            map.insert(k, serde_json::from_str(&ps).unwrap_or(serde_json::Value::Null));
        }
        Ok(map)
    }

    async fn try_acquire_lease(&self, execution_id: &str, owner: &str, ttl_ms: i64) -> XResult<bool> {
        let c = self.pool.get().await.map_err(stor)?;
        let now = now_ms();
        let exp = now.saturating_add(ttl_ms.max(1_000));
        let changed = c
            .execute(
                "INSERT INTO xqueue_wf_leases (namespace, execution_id, owner, expires_at)
                 VALUES ($1,$2,$3,$4)
                 ON CONFLICT (namespace, execution_id) DO UPDATE SET owner=EXCLUDED.owner, expires_at=EXCLUDED.expires_at
                 WHERE xqueue_wf_leases.expires_at <= $5 OR xqueue_wf_leases.owner = $3",
                &[&self.namespace, &execution_id, &owner, &exp, &now],
            )
            .await
            .map_err(stor)?;
        Ok(changed > 0)
    }

    async fn release_lease(&self, execution_id: &str, owner: &str) -> XResult<()> {
        let c = self.pool.get().await.map_err(stor)?;
        let _ = c
            .execute(
                "DELETE FROM xqueue_wf_leases WHERE namespace = $1 AND execution_id = $2 AND owner = $3",
                &[&self.namespace, &execution_id, &owner],
            )
            .await;
        Ok(())
    }

    async fn stats(&self) -> XResult<WorkflowStats> {
        let c = self.pool.get().await.map_err(stor)?;
        let rows = c
            .query(
                "SELECT state, rollback_status, archived, COUNT(*) FROM xqueue_wf_executions
                 WHERE namespace = $1 GROUP BY state, rollback_status, archived",
                &[&self.namespace],
            )
            .await
            .map_err(stor)?;
        let mut st = WorkflowStats::default();
        for r in rows {
            let s: String = r.get(0);
            let rb: Option<String> = r.get(1);
            let archived: bool = r.get(2);
            let n = r.get::<_, i64>(3).max(0) as usize;
            accumulate_stat(&mut st, &s, rb.is_none(), archived, n);
        }
        Ok(st)
    }

    async fn cleanup_older_than(&self, cutoff_ms: i64, archive_only: bool) -> XResult<usize> {
        let mut c = self.pool.get().await.map_err(stor)?;
        if archive_only {
            let n = c
                .execute(
                    "UPDATE xqueue_wf_executions SET archived = TRUE
                     WHERE namespace = $1 AND archived = FALSE AND updated_at < $2
                       AND (state = 'completed' OR (state IN ('failed','cancelled') AND rollback_status IS NOT NULL))",
                    &[&self.namespace, &cutoff_ms],
                )
                .await
                .map_err(stor)?;
            return Ok(n as usize);
        }
        let tx = c.transaction().await.map_err(stor)?;
        let rows = tx
            .query(
                "DELETE FROM xqueue_wf_executions
                 WHERE namespace = $1 AND updated_at < $2
                   AND (state = 'completed' OR (state IN ('failed','cancelled') AND rollback_status IS NOT NULL))
                 RETURNING id",
                &[&self.namespace, &cutoff_ms],
            )
            .await
            .map_err(stor)?;
        let ids: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
        if !ids.is_empty() {
            tx.execute("DELETE FROM xqueue_wf_steps WHERE namespace = $1 AND execution_id = ANY($2)", &[&self.namespace, &ids]).await.map_err(stor)?;
            tx.execute("DELETE FROM xqueue_wf_signals WHERE namespace = $1 AND execution_id = ANY($2)", &[&self.namespace, &ids]).await.map_err(stor)?;
            tx.execute("DELETE FROM xqueue_wf_leases WHERE namespace = $1 AND execution_id = ANY($2)", &[&self.namespace, &ids]).await.map_err(stor)?;
        }
        tx.commit().await.map_err(stor)?;
        Ok(ids.len())
    }
}
