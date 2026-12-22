//! PostgreSQL Multi-Pod HA Workflow Store connection/schema init (v2) and row mappers.

use super::types::{
    ExecutionState, POSTGRES_WORKFLOW_SCHEMA_VERSION, RollbackStatus, StepMeta, StepRecord,
    WorkflowExecution,
};
use deadpool_postgres::{Config as PoolConfig, ManagerConfig, Pool, RecyclingMethod, Runtime};
use tokio_postgres::NoTls;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::now_ms;

/// PostgreSQL Multi-Pod HA Workflow Store (schema v2).
pub struct PostgresWorkflowStore {
    pub(super) pool: Pool,
    pub(super) namespace: String,
}

impl PostgresWorkflowStore {
    pub async fn connect(url: &str, namespace: impl Into<String>) -> XResult<Self> {
        let mut cfg = PoolConfig::new();
        cfg.url = Some(url.to_string());
        cfg.manager = Some(ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        });
        let pool = cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .map_err(|e| XQueueError::Storage(format!("PG workflow pool failed: {e}")))?;
        let client = pool
            .get()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        client
            .batch_execute(
                "CREATE TABLE IF NOT EXISTS bunqueue_wf_schema (
                    version INTEGER PRIMARY KEY,
                    applied_at BIGINT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS bunqueue_wf_executions (
                    namespace TEXT NOT NULL,
                    id TEXT NOT NULL,
                    workflow_name TEXT NOT NULL,
                    definition_hash TEXT NOT NULL,
                    state TEXT NOT NULL,
                    rollback_status TEXT,
                    cancelled BOOLEAN NOT NULL DEFAULT FALSE,
                    committed_at BIGINT,
                    input_json TEXT NOT NULL,
                    steps_json TEXT NOT NULL,
                    signals_json TEXT NOT NULL,
                    decisions_json TEXT NOT NULL DEFAULT '{}',
                    waiting_for_signal TEXT,
                    waiting_since BIGINT,
                    wake_at BIGINT,
                    error TEXT,
                    parent_execution_id TEXT,
                    created_at BIGINT NOT NULL,
                    updated_at BIGINT NOT NULL,
                    archived BOOLEAN NOT NULL DEFAULT FALSE,
                    PRIMARY KEY (namespace, id)
                 );
                 ALTER TABLE bunqueue_wf_executions ADD COLUMN IF NOT EXISTS rollback_status TEXT;
                 ALTER TABLE bunqueue_wf_executions ADD COLUMN IF NOT EXISTS cancelled BOOLEAN NOT NULL DEFAULT FALSE;
                 ALTER TABLE bunqueue_wf_executions ADD COLUMN IF NOT EXISTS committed_at BIGINT;
                 ALTER TABLE bunqueue_wf_executions ADD COLUMN IF NOT EXISTS decisions_json TEXT NOT NULL DEFAULT '{}';
                 ALTER TABLE bunqueue_wf_executions ADD COLUMN IF NOT EXISTS waiting_since BIGINT;
                 ALTER TABLE bunqueue_wf_executions ADD COLUMN IF NOT EXISTS parent_execution_id TEXT;
                 CREATE TABLE IF NOT EXISTS bunqueue_wf_steps (
                    seq BIGSERIAL,
                    namespace TEXT NOT NULL,
                    execution_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    step_name TEXT NOT NULL,
                    occurrence BIGINT NOT NULL,
                    direction TEXT NOT NULL,
                    status TEXT NOT NULL,
                    result_json TEXT,
                    error TEXT,
                    completed_at BIGINT NOT NULL,
                    meta_json TEXT NOT NULL DEFAULT '{}',
                    PRIMARY KEY (namespace, execution_id, idempotency_key)
                 );
                 ALTER TABLE bunqueue_wf_steps ADD COLUMN IF NOT EXISTS seq BIGSERIAL;
                 ALTER TABLE bunqueue_wf_steps ADD COLUMN IF NOT EXISTS meta_json TEXT NOT NULL DEFAULT '{}';
                 CREATE TABLE IF NOT EXISTS bunqueue_wf_signals (
                    namespace TEXT NOT NULL,
                    execution_id TEXT NOT NULL,
                    event_name TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    received_at BIGINT NOT NULL,
                    PRIMARY KEY (namespace, execution_id, event_name)
                 );
                 CREATE TABLE IF NOT EXISTS bunqueue_wf_leases (
                    namespace TEXT NOT NULL,
                    execution_id TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    expires_at BIGINT NOT NULL,
                    PRIMARY KEY (namespace, execution_id)
                 );",
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let _ = client
            .execute(
                "INSERT INTO bunqueue_wf_schema (version, applied_at) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                &[&POSTGRES_WORKFLOW_SCHEMA_VERSION, &now_ms()],
            )
            .await;
        Ok(Self {
            pool,
            namespace: namespace.into(),
        })
    }
}

pub(super) const PG_EXEC_COLS: &str =
    "id, workflow_name, definition_hash, state, rollback_status, cancelled, committed_at,
     input_json, steps_json, signals_json, decisions_json, waiting_for_signal, waiting_since,
     wake_at, error, parent_execution_id, created_at, updated_at, archived";

pub(super) const PG_STEP_COLS: &str =
    "idempotency_key, step_name, occurrence, direction, status, result_json, error,
     completed_at, meta_json";

pub(super) fn pg_row_to_exec(r: tokio_postgres::Row) -> WorkflowExecution {
    let st_s: String = r.get(3);
    let rb_s: Option<String> = r.get(4);
    let committed: Option<i64> = r.get(6);
    let inp_s: String = r.get(7);
    let stp_s: String = r.get(8);
    let sig_s: String = r.get(9);
    let dec_s: String = r.get(10);
    WorkflowExecution {
        id: r.get(0),
        workflow_name: r.get(1),
        definition_hash: r.get(2),
        state: ExecutionState::from_str_opt(&st_s).unwrap_or(ExecutionState::Running),
        rollback_status: rb_s.as_deref().and_then(RollbackStatus::from_str_opt),
        cancelled: r.get(5),
        committed_at: committed.and_then(|v| usize::try_from(v).ok()),
        input: serde_json::from_str(&inp_s).unwrap_or(serde_json::Value::Null),
        steps: serde_json::from_str(&stp_s).unwrap_or_default(),
        signals: serde_json::from_str(&sig_s).unwrap_or_default(),
        decisions: serde_json::from_str(&dec_s).unwrap_or_default(),
        waiting_for_signal: r.get(11),
        waiting_since: r.get(12),
        wake_at: r.get(13),
        error: r.get(14),
        parent_execution_id: r.get(15),
        created_at: r.get(16),
        updated_at: r.get(17),
        archived: r.get(18),
    }
}

pub(super) fn pg_row_to_step(r: tokio_postgres::Row) -> StepRecord {
    let res_s: Option<String> = r.get(5);
    let meta_s: String = r.get(8);
    let meta: StepMeta = serde_json::from_str(&meta_s).unwrap_or_default();
    StepRecord {
        idempotency_key: r.get(0),
        step_name: r.get(1),
        occurrence: r.get::<_, i64>(2).max(0) as usize,
        direction: r.get(3),
        status: r.get(4),
        result: res_s.and_then(|s| serde_json::from_str(&s).ok()),
        error: r.get(6),
        completed_at: r.get(7),
        compensatable: meta.compensatable,
        child_execution_id: meta.child_execution_id,
        loop_item: meta.loop_item,
        loop_index: meta.loop_index,
        started_at: meta.started_at,
        wake_at: meta.wake_at,
    }
}
