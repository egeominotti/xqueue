//! SQLite WAL Workflow Store initialization (schema v3) and row mappers.

use super::types::{
    ExecutionState, RollbackStatus, SQLITE_WORKFLOW_SCHEMA_VERSION, StepMeta, StepRecord,
    WorkflowExecution,
};
use parking_lot::Mutex;
use rusqlite::Connection;
use std::path::Path;
use xqueue_core::error::{XQueueError, XResult};

/// SQLite WAL Workflow Store (schema v3).
pub struct SqliteWorkflowStore {
    pub(super) conn: Mutex<Connection>,
}

impl SqliteWorkflowStore {
    pub fn open(path: &Path) -> XResult<Self> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let conn = Connection::open(path)
            .map_err(|e| XQueueError::Storage(format!("Workflow SQLite open failed: {e}")))?;
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA user_version = {SQLITE_WORKFLOW_SCHEMA_VERSION};
             CREATE TABLE IF NOT EXISTS executions (
                id TEXT PRIMARY KEY,
                workflow_name TEXT NOT NULL,
                definition_hash TEXT NOT NULL,
                state TEXT NOT NULL,
                rollback_status TEXT,
                cancelled INTEGER NOT NULL DEFAULT 0,
                committed_at INTEGER,
                input_json TEXT NOT NULL,
                steps_json TEXT NOT NULL,
                signals_json TEXT NOT NULL,
                decisions_json TEXT NOT NULL DEFAULT '{{}}',
                waiting_for_signal TEXT,
                waiting_since INTEGER,
                wake_at INTEGER,
                error TEXT,
                parent_execution_id TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                archived INTEGER NOT NULL DEFAULT 0
             );
             CREATE INDEX IF NOT EXISTS idx_wf_exec_state ON executions(state, updated_at);
             CREATE INDEX IF NOT EXISTS idx_wf_exec_name ON executions(workflow_name, created_at);
             CREATE TABLE IF NOT EXISTS step_records (
                execution_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                step_name TEXT NOT NULL,
                occurrence INTEGER NOT NULL,
                direction TEXT NOT NULL,
                status TEXT NOT NULL,
                result_json TEXT,
                error TEXT,
                completed_at INTEGER NOT NULL,
                meta_json TEXT NOT NULL DEFAULT '{{}}',
                PRIMARY KEY (execution_id, idempotency_key)
             );
             CREATE TABLE IF NOT EXISTS signals (
                execution_id TEXT NOT NULL,
                event_name TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                received_at INTEGER NOT NULL,
                PRIMARY KEY (execution_id, event_name)
             );
             CREATE TABLE IF NOT EXISTS leases (
                execution_id TEXT PRIMARY KEY,
                owner TEXT NOT NULL,
                expires_at INTEGER NOT NULL
             );"
        ))
        .map_err(|e| XQueueError::Storage(e.to_string()))?;

        // Idempotent column upgrades for databases created before parity columns existed.
        for ddl in [
            "ALTER TABLE executions ADD COLUMN rollback_status TEXT",
            "ALTER TABLE executions ADD COLUMN cancelled INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE executions ADD COLUMN committed_at INTEGER",
            "ALTER TABLE executions ADD COLUMN decisions_json TEXT NOT NULL DEFAULT '{}'",
            "ALTER TABLE executions ADD COLUMN waiting_since INTEGER",
            "ALTER TABLE executions ADD COLUMN parent_execution_id TEXT",
            "ALTER TABLE step_records ADD COLUMN meta_json TEXT NOT NULL DEFAULT '{}'",
        ] {
            let _ = conn.execute(ddl, []);
        }

        Ok(Self {
            conn: Mutex::new(conn),
        })
    }
}

pub(super) const SQLITE_EXEC_COLS: &str =
    "id, workflow_name, definition_hash, state, rollback_status, cancelled, committed_at,
     input_json, steps_json, signals_json, decisions_json, waiting_for_signal, waiting_since,
     wake_at, error, parent_execution_id, created_at, updated_at, archived";

pub(super) const SQLITE_STEP_COLS: &str =
    "idempotency_key, step_name, occurrence, direction, status, result_json, error,
     completed_at, meta_json";

pub(super) fn row_to_exec(r: &rusqlite::Row<'_>) -> rusqlite::Result<WorkflowExecution> {
    let st_s: String = r.get(3)?;
    let rb_s: Option<String> = r.get(4)?;
    let committed: Option<i64> = r.get(6)?;
    let input_s: String = r.get(7)?;
    let steps_s: String = r.get(8)?;
    let signals_s: String = r.get(9)?;
    let decisions_s: String = r.get(10)?;
    Ok(WorkflowExecution {
        id: r.get(0)?,
        workflow_name: r.get(1)?,
        definition_hash: r.get(2)?,
        state: ExecutionState::from_str_opt(&st_s).unwrap_or(ExecutionState::Running),
        rollback_status: rb_s.as_deref().and_then(RollbackStatus::from_str_opt),
        cancelled: r.get::<_, i32>(5)? != 0,
        committed_at: committed.and_then(|v| usize::try_from(v).ok()),
        input: serde_json::from_str(&input_s).unwrap_or(serde_json::Value::Null),
        steps: serde_json::from_str(&steps_s).unwrap_or_default(),
        signals: serde_json::from_str(&signals_s).unwrap_or_default(),
        decisions: serde_json::from_str(&decisions_s).unwrap_or_default(),
        waiting_for_signal: r.get(11)?,
        waiting_since: r.get(12)?,
        wake_at: r.get(13)?,
        error: r.get(14)?,
        parent_execution_id: r.get(15)?,
        created_at: r.get(16)?,
        updated_at: r.get(17)?,
        archived: r.get::<_, i32>(18)? != 0,
    })
}

pub(super) fn row_to_step(r: &rusqlite::Row<'_>) -> rusqlite::Result<StepRecord> {
    let res_s: Option<String> = r.get(5)?;
    let meta_s: String = r.get(8)?;
    let meta: StepMeta = serde_json::from_str(&meta_s).unwrap_or_default();
    Ok(StepRecord {
        idempotency_key: r.get(0)?,
        step_name: r.get(1)?,
        occurrence: r.get::<_, i64>(2)?.max(0) as usize,
        direction: r.get(3)?,
        status: r.get(4)?,
        result: res_s.and_then(|s| serde_json::from_str(&s).ok()),
        error: r.get(6)?,
        completed_at: r.get(7)?,
        compensatable: meta.compensatable,
        child_execution_id: meta.child_execution_id,
        loop_item: meta.loop_item,
        loop_index: meta.loop_index,
        started_at: meta.started_at,
        wake_at: meta.wake_at,
    })
}
