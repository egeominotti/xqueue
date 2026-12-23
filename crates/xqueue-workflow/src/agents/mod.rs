//! Independent Durable Agent Journal (`xqueue-workflow/src/agents`).
//!
//! Uses a completely dedicated SQLite file (NEVER shared with queue or workflow DBs):
//! - `PRAGMA application_id = 0x5851414a` ("XQAJ"), `PRAGMA user_version = 1`
//! - OS-level `O_NOFOLLOW` main header AND WAL committed page-1 frame validation BEFORE SQLite open
//!   so foreign/corrupt files are refused fail-closed without touching WAL/SHM
//! - Tables: `sessions`, `events`, `retention`, `effects`
//! - Effect CAS (`claim_effect`, `replace_pending`, `complete_effect`), `run_agent_effect` with
//!   `reconcile`, `agent_effect_key` (`xq-agent-<sha256>`), `{"value": ...}` result envelope,
//!   strict `AgentEvent` allowlist, and `consume_agent_turn`.

mod effects;
mod header_wal;
mod journal_ops;
mod progress;
mod types;

pub use effects::{ReconcileOutcome, run_agent_effect};
pub use journal_ops::{AgentJournal, consume_agent_turn};
pub use progress::progress_payload;
pub use types::{
    AGENT_JOURNAL_APPLICATION_ID, AGENT_JOURNAL_VERSION, AgentJournalError, AgentJournalOptions,
    AgentReplay, AgentResult, AgentRunIdentity, AgentTurnOutcome, EffectRecord, ReplayGap,
    StoredAgentEvent, agent_effect_key, try_agent_effect_key,
};
