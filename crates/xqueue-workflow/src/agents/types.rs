//! Core domain types, errors, bounded numeric validation, and identifier helpers for `AgentJournal`.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const AGENT_JOURNAL_APPLICATION_ID: u32 = 0x4251_414a;
pub const AGENT_JOURNAL_VERSION: u32 = 1;
pub const MAX_SAFE_JS_INT: i64 = 9_007_199_254_740_991;

#[derive(Debug, Error)]
pub enum AgentJournalError {
    #[error("{0}")]
    InvalidFile(String),
    #[error("{0}")]
    Validation(String),
    #[error("Storage error: {0}")]
    Storage(String),
    #[error("Agent turn {code}: {message}")]
    TurnFailed {
        code: String,
        message: String,
        session_id: Option<String>,
        recording_error: Option<String>,
    },
    #[error("Agent effect outcome is uncertain ({idempotency_key}): {reason}")]
    EffectUncertain {
        idempotency_key: String,
        call_id: String,
        token: String,
        reason: String,
    },
}

pub type AgentResult<T> = Result<T, AgentJournalError>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentRunIdentity {
    pub execution_id: String,
    pub step_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentJournalOptions {
    pub max_events_per_run: usize,
    pub max_event_bytes: usize,
}

impl Default for AgentJournalOptions {
    fn default() -> Self {
        Self {
            max_events_per_run: 1_000,
            max_event_bytes: 16_384,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredAgentEvent {
    pub execution_id: String,
    pub step_id: String,
    pub cursor: i64,
    pub event: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayGap {
    pub dropped_through: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentReplay {
    pub events: Vec<StoredAgentEvent>,
    pub next_cursor: i64,
    pub gap: Option<ReplayGap>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectRecord {
    pub token: String,
    pub status: String, // "pending" | "completed"
    pub result: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentTurnOutcome {
    pub session_id: Option<String>,
    pub output: serde_json::Value,
}

/// Deterministic idempotency key matching bunqueue `agentEffectKey` (`effects.ts:18-21`):
/// `'bq-agent-' + hex(sha256(JSON.stringify([executionId, stepId, callId])))`.
pub fn agent_effect_key(run: &AgentRunIdentity, call_id: &str) -> String {
    let parts = [&run.execution_id, &run.step_id, call_id];
    let encoded = serde_json::to_string(&parts).unwrap_or_else(|_| "[]".into());
    let mut h = Sha256::new();
    h.update(encoded.as_bytes());
    format!("bq-agent-{}", hex::encode(h.finalize()))
}

/// Checked variant of `agent_effect_key` that validates all three raw identities (`<= 4096` bytes).
pub fn try_agent_effect_key(run: &AgentRunIdentity, call_id: &str) -> AgentResult<String> {
    let eid = validate_id(&run.execution_id, "executionId")?;
    let sid = validate_id(&run.step_id, "stepId")?;
    let cid = validate_id(call_id, "callId")?;
    let parts = [eid, sid, cid];
    let encoded = serde_json::to_string(&parts)
        .map_err(|e| AgentJournalError::Validation(e.to_string()))?;
    let mut h = Sha256::new();
    h.update(encoded.as_bytes());
    Ok(format!("bq-agent-{}", hex::encode(h.finalize())))
}

/// Validate raw agent journal identity without trimming (`progress.ts:10-15`, max 4096 bytes).
pub(super) fn validate_id<'a>(val: &'a str, label: &str) -> AgentResult<&'a str> {
    if val.is_empty() || val.len() > 4096 {
        return Err(AgentJournalError::Validation(format!(
            "{label} must be a nonempty string of at most 4096 bytes"
        )));
    }
    Ok(val)
}

/// Reject out-of-range integer options instead of silently clamping (`progress.ts:3-8`).
pub(super) fn bounded_usize(value: usize, name: &str, min: usize, max: usize) -> AgentResult<usize> {
    if value < min || value > max {
        return Err(AgentJournalError::Validation(format!(
            "{name} must be an integer between {min} and {max}"
        )));
    }
    Ok(value)
}

pub(super) fn bounded_i64(value: i64, name: &str, min: i64, max: i64) -> AgentResult<i64> {
    if value < min || value > max {
        return Err(AgentJournalError::Validation(format!(
            "{name} must be an integer between {min} and {max}"
        )));
    }
    Ok(value)
}
