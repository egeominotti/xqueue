//! `xqueue-workflow`: Durable Workflow / Saga Engine (all 12 DSL nodes, SQLite v3 +
//! PostgreSQL v2 stores, SHA-256 revision guard, pivot-aware reverse compensation,
//! recursive sub-workflow unwind) and completely independent `AgentJournal` (`0x4251414a`).

pub mod agents;
pub mod dsl;
pub mod engine;
pub mod store;

pub use agents::{
    AGENT_JOURNAL_APPLICATION_ID, AGENT_JOURNAL_VERSION, AgentJournal, AgentJournalError,
    AgentJournalOptions, AgentReplay, AgentRunIdentity, AgentTurnOutcome, EffectRecord,
    ReconcileOutcome, agent_effect_key, consume_agent_turn, progress_payload, run_agent_effect,
    try_agent_effect_key,
};
pub use dsl::{
    BoxStepFuture, CancelOptions, CancelResult, CompensateContext, CompensateFn, RetryBackoff,
    RetryIfFn, SleepUntilFn, StepContext, StepHandlerFn, StepOptions, Workflow, WorkflowNode,
};
pub use engine::{DEFAULT_COMPENSATE_TIMEOUT_MS, WorkflowEngine, WorkflowHealth};
pub use store::{
    ExecutionState, PostgresWorkflowStore, RollbackStatus, SqliteWorkflowStore, StepMeta,
    StepRecord, WorkflowExecution, WorkflowStats, WorkflowStore,
};
