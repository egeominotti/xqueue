//! Idempotent agent side-effect CAS state machine, `{"value": ...}` envelope codec,
//! and reconciliation runner matching bunqueue `src/agents/effects.ts` & `effect-result.ts`.

use super::journal_ops::AgentJournal;
use super::types::{
    AgentJournalError, AgentResult, AgentRunIdentity, EffectRecord, try_agent_effect_key,
    validate_id,
};
use rusqlite::{OptionalExtension, params};
use xqueue_core::generate_uuid_v7_string;

/// Encode effect result in bunqueue's `{"value": <result>}` JSON envelope (`effect-result.ts:50`).
fn encode_effect_envelope(result: &serde_json::Value, max_bytes: usize) -> AgentResult<String> {
    let encoded = serde_json::to_string(&serde_json::json!({ "value": result }))
        .map_err(|e| AgentJournalError::Validation(e.to_string()))?;
    if encoded.len() > max_bytes {
        return Err(AgentJournalError::Validation(
            "Agent effect result exceeds maximum bytes".into(),
        ));
    }
    Ok(encoded)
}

/// Unwrap bunqueue's `{"value": <result>}` JSON envelope on read (`effects.ts:23-26`).
fn decode_effect_envelope(raw: &str) -> AgentResult<serde_json::Value> {
    let parsed: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| AgentJournalError::Storage(format!("Invalid effect result JSON: {e}")))?;
    let obj = parsed.as_object().ok_or_else(|| {
        AgentJournalError::Storage("Invalid agent effect result envelope (expected object)".into())
    })?;
    if let Some(val) = obj.get("value") {
        Ok(val.clone())
    } else if obj.is_empty() {
        // Matches JS `JSON.stringify({ value: undefined }) === "{}"`
        Ok(serde_json::Value::Null)
    } else {
        Err(AgentJournalError::Storage(
            "Invalid agent effect result envelope (missing 'value' key)".into(),
        ))
    }
}

impl AgentJournal {
    pub fn claim_effect(
        &self,
        run: &AgentRunIdentity,
        call_id: &str,
        token: &str,
    ) -> AgentResult<bool> {
        let eid = validate_id(&run.execution_id, "executionId")?;
        let sid = validate_id(&run.step_id, "stepId")?;
        let cid = validate_id(call_id, "callId")?;
        let changed = self
            .conn
            .lock()
            .execute(
                "INSERT INTO effects VALUES (?1, ?2, ?3, ?4, 'pending', NULL)
                 ON CONFLICT(execution_id, step_id, call_id) DO NOTHING",
                params![eid, sid, cid, token],
            )
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        Ok(changed == 1)
    }

    pub fn get_effect(
        &self,
        run: &AgentRunIdentity,
        call_id: &str,
    ) -> AgentResult<Option<EffectRecord>> {
        let eid = validate_id(&run.execution_id, "executionId")?;
        let sid = validate_id(&run.step_id, "stepId")?;
        let cid = validate_id(call_id, "callId")?;
        let row: Option<(String, String, Option<String>)> = self
            .conn
            .lock()
            .query_row(
                "SELECT token, status, result FROM effects
                 WHERE execution_id = ?1 AND step_id = ?2 AND call_id = ?3",
                params![eid, sid, cid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        let Some((token, status, raw_result)) = row else {
            return Ok(None);
        };
        let result = match raw_result {
            Some(ref s) => Some(decode_effect_envelope(s)?),
            None => None,
        };
        Ok(Some(EffectRecord {
            token,
            status,
            result,
        }))
    }

    pub fn replace_pending(
        &self,
        run: &AgentRunIdentity,
        call_id: &str,
        prior_token: &str,
        next_token: &str,
    ) -> AgentResult<bool> {
        let eid = validate_id(&run.execution_id, "executionId")?;
        let sid = validate_id(&run.step_id, "stepId")?;
        let cid = validate_id(call_id, "callId")?;
        let changed = self
            .conn
            .lock()
            .execute(
                "UPDATE effects SET token = ?1
                 WHERE execution_id = ?2 AND step_id = ?3 AND call_id = ?4
                   AND status = 'pending' AND token = ?5",
                params![next_token, eid, sid, cid, prior_token],
            )
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        Ok(changed == 1)
    }

    pub fn complete_effect(
        &self,
        run: &AgentRunIdentity,
        call_id: &str,
        token: &str,
        result: &serde_json::Value,
    ) -> AgentResult<bool> {
        let eid = validate_id(&run.execution_id, "executionId")?;
        let sid = validate_id(&run.step_id, "stepId")?;
        let cid = validate_id(call_id, "callId")?;
        let encoded = encode_effect_envelope(result, self.max_bytes)?;
        let changed = self
            .conn
            .lock()
            .execute(
                "UPDATE effects SET status = 'completed', result = ?1
                 WHERE execution_id = ?2 AND step_id = ?3 AND call_id = ?4
                   AND token = ?5 AND status = 'pending'",
                params![encoded, eid, sid, cid, token],
            )
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        Ok(changed == 1)
    }
}

/// Result of reconciling a previously crashed/uncertain pending effect.
pub enum ReconcileOutcome {
    /// External system confirmed effect already completed with this result.
    Completed(serde_json::Value),
    /// External system confirmed effect never ran — safe to retry with a fresh CAS token.
    Retry,
    /// Still uncertain — fail closed with `AgentJournalError::EffectUncertain`.
    Uncertain(String),
}

fn completed_result(rec: EffectRecord) -> AgentResult<serde_json::Value> {
    rec.result
        .ok_or_else(|| AgentJournalError::Storage("Completed agent effect is missing its result".into()))
}

/// Execute an idempotent side effect guarded by the `AgentJournal` CAS state machine.
/// Never invokes `execute` or `reconcile` while holding any SQLite transaction (`effects.ts:52-94`).
pub async fn run_agent_effect<Exec, ExecFut, Rec, RecFut>(
    journal: &AgentJournal,
    run: &AgentRunIdentity,
    call_id: &str,
    execute: Exec,
    reconcile: Option<Rec>,
) -> AgentResult<serde_json::Value>
where
    Exec: FnOnce(String) -> ExecFut,
    ExecFut: std::future::Future<Output = Result<serde_json::Value, String>>,
    Rec: FnOnce(String) -> RecFut,
    RecFut: std::future::Future<Output = ReconcileOutcome>,
{
    let key = try_agent_effect_key(run, call_id)?;
    let token = generate_uuid_v7_string();

    if !journal.claim_effect(run, call_id, &token)? {
        let existing = journal.get_effect(run, call_id)?.ok_or_else(|| {
            AgentJournalError::EffectUncertain {
                idempotency_key: key.clone(),
                call_id: call_id.to_string(),
                token: token.clone(),
                reason: "Effect disappeared after claim conflict".into(),
            }
        })?;
        if existing.status == "completed" {
            return completed_result(existing);
        }
        let Some(rec_fn) = reconcile else {
            return Err(AgentJournalError::EffectUncertain {
                idempotency_key: key,
                call_id: call_id.to_string(),
                token: existing.token,
                reason: "Effect is pending from a prior attempt and no reconcile handler was provided".into(),
            });
        };
        let outcome = rec_fn(key.clone()).await;
        if let ReconcileOutcome::Uncertain(reason) = outcome {
            return Err(AgentJournalError::EffectUncertain {
                idempotency_key: key,
                call_id: call_id.to_string(),
                token: existing.token,
                reason,
            });
        }
        if !journal.replace_pending(run, call_id, &existing.token, &token)? {
            if let Some(current) = journal.get_effect(run, call_id)? {
                if current.status == "completed" {
                    return completed_result(current);
                }
            }
            return Err(AgentJournalError::EffectUncertain {
                idempotency_key: key,
                call_id: call_id.to_string(),
                token: existing.token,
                reason: "Concurrent CAS conflict while replacing pending effect token".into(),
            });
        }
        if let ReconcileOutcome::Completed(val) = outcome {
            let ok = journal.complete_effect(run, call_id, &token, &val).map_err(|e| {
                AgentJournalError::EffectUncertain {
                    idempotency_key: key.clone(),
                    call_id: call_id.to_string(),
                    token: token.clone(),
                    reason: e.to_string(),
                }
            })?;
            if !ok {
                return Err(AgentJournalError::EffectUncertain {
                    idempotency_key: key,
                    call_id: call_id.to_string(),
                    token,
                    reason: "Concurrent CAS conflict while completing reconciled effect".into(),
                });
            }
            return Ok(val);
        }
    }

    match execute(key.clone()).await {
        Ok(val) => {
            let ok = journal.complete_effect(run, call_id, &token, &val).map_err(|e| {
                AgentJournalError::EffectUncertain {
                    idempotency_key: key.clone(),
                    call_id: call_id.to_string(),
                    token: token.clone(),
                    reason: e.to_string(),
                }
            })?;
            if !ok {
                return Err(AgentJournalError::EffectUncertain {
                    idempotency_key: key,
                    call_id: call_id.to_string(),
                    token,
                    reason: "Failed to persist completed effect state (CAS conflict)".into(),
                });
            }
            Ok(val)
        }
        Err(err) => Err(AgentJournalError::EffectUncertain {
            idempotency_key: key,
            call_id: call_id.to_string(),
            token,
            reason: err,
        }),
    }
}
