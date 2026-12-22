//! Strict `AgentEvent` allowlist & payload sanitization matching bunqueue `progress.ts:18-51`.

use super::types::{AgentJournalError, AgentResult, validate_id};
use serde_json::{Map, Value};

/// Validate, allowlist, strip non-progress fields (including `success.output`), and enforce
/// `max_bytes` UTF-8 byte budget (`bunqueue-ref/src/agents/progress.ts:18-51`).
pub fn progress_payload(event: &Value, max_bytes: usize) -> AgentResult<String> {
    let obj = event
        .as_object()
        .ok_or_else(|| AgentJournalError::Validation("Unsupported agent event".into()))?;
    let ev_type = obj
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| AgentJournalError::Validation("Unsupported agent event".into()))?;

    let mut out = Map::new();
    match ev_type {
        "session" => {
            let sid = obj
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AgentJournalError::Validation(
                        "sessionId must be a nonempty string of at most 4096 bytes".into(),
                    )
                })?;
            let valid_sid = validate_id(sid, "sessionId")?;
            out.insert("type".into(), Value::String("session".into()));
            out.insert("sessionId".into(), Value::String(valid_sid.to_string()));
        }
        "progress" => {
            out.insert("type".into(), Value::String("progress".into()));
            if let Some(msg) = obj.get("message") {
                if !msg.is_null() {
                    let s = msg.as_str().ok_or_else(|| {
                        AgentJournalError::Validation("progress.message must be a string".into())
                    })?;
                    out.insert("message".into(), Value::String(s.to_string()));
                }
            }
        }
        "tool" => {
            let name = obj.get("name").and_then(Value::as_str).ok_or_else(|| {
                AgentJournalError::Validation("tool.name must be a string".into())
            })?;
            let status = obj.get("status").and_then(Value::as_str).ok_or_else(|| {
                AgentJournalError::Validation(
                    "tool.status must be 'started', 'completed', or 'failed'".into(),
                )
            })?;
            if !matches!(status, "started" | "completed" | "failed") {
                return Err(AgentJournalError::Validation(
                    "tool.status must be 'started', 'completed', or 'failed'".into(),
                ));
            }
            out.insert("type".into(), Value::String("tool".into()));
            out.insert("name".into(), Value::String(name.to_string()));
            if let Some(cid) = obj.get("callId") {
                if !cid.is_null() {
                    let s = cid.as_str().ok_or_else(|| {
                        AgentJournalError::Validation("tool.callId must be a string".into())
                    })?;
                    out.insert("callId".into(), Value::String(s.to_string()));
                }
            }
            out.insert("status".into(), Value::String(status.to_string()));
        }
        "usage" => {
            out.insert("type".into(), Value::String("usage".into()));
            for field in ["inputTokens", "outputTokens"] {
                if let Some(v) = obj.get(field) {
                    if !v.is_null() {
                        if !v.is_number() {
                            return Err(AgentJournalError::Validation(format!(
                                "usage.{field} must be a number"
                            )));
                        }
                        out.insert(field.into(), v.clone());
                    }
                }
            }
        }
        "success" => {
            // Deliberately strip `output` and every other field (`progress.ts:36-38`).
            out.insert("type".into(), Value::String("success".into()));
        }
        "failure" | "cancelled" | "needs_input" => {
            out.insert("type".into(), Value::String(ev_type.into()));
            if let Some(code) = obj.get("code") {
                if !code.is_null() {
                    let s = code.as_str().ok_or_else(|| {
                        AgentJournalError::Validation(format!("{ev_type}.code must be a string"))
                    })?;
                    out.insert("code".into(), Value::String(s.to_string()));
                }
            }
        }
        _ => {
            return Err(AgentJournalError::Validation(
                "Unsupported agent event".into(),
            ));
        }
    }

    let payload = serde_json::to_string(&Value::Object(out))
        .map_err(|e| AgentJournalError::Validation(e.to_string()))?;
    if payload.len() > max_bytes {
        return Err(AgentJournalError::Validation(
            "Agent event exceeds maximum bytes".into(),
        ));
    }
    Ok(payload)
}
