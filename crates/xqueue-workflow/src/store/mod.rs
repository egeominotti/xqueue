//! Durable Workflow Execution Store supporting SQLite WAL (schema v3) AND
//! PostgreSQL HA multi-pod leased storage (schema v2).

mod pg_init;
mod pg_ops;
mod sqlite_init;
mod sqlite_ops;
mod types;

pub use pg_init::PostgresWorkflowStore;
pub use sqlite_init::SqliteWorkflowStore;
pub use types::{
    ExecutionState, POSTGRES_WORKFLOW_SCHEMA_VERSION, RollbackStatus,
    SQLITE_WORKFLOW_SCHEMA_VERSION, StepMeta, StepRecord, WorkflowExecution, WorkflowStats,
    WorkflowStore,
};
