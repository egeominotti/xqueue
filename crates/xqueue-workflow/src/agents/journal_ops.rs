//! Core `AgentJournal` session, event append/retention, replay, and turn-consumption operations.

use super::header_wal::open_journal_connection;
use super::progress::progress_payload;
use super::types::{
    AgentJournalError, AgentJournalOptions, AgentReplay, AgentResult, AgentRunIdentity,
    AgentTurnOutcome, MAX_SAFE_JS_INT, ReplayGap, StoredAgentEvent, bounded_i64, bounded_usize,
    validate_id,
};
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;

/// Independent durable Agent Journal (zero coupling to queue/workflow stores).
pub struct AgentJournal {
    pub(super) conn: Mutex<Connection>,
    pub(super) max_events: usize,
    pub(super) max_bytes: usize,
}

impl AgentJournal {
    pub fn open(path: &Path, options: AgentJournalOptions) -> AgentResult<Self> {
        let max_events = bounded_usize(options.max_events_per_run, "maxEventsPerRun", 1, 100_000)?;
        let max_bytes = bounded_usize(options.max_event_bytes, "maxEventBytes", 1, 1_048_576)?;
        let path_str = path.to_string_lossy();
        if path_str.is_empty() || path_str == ":memory:" {
            return Err(AgentJournalError::InvalidFile(
                "Agent journal requires a dedicated file path".into(),
            ));
        }
        let conn = open_journal_connection(path)?;

        Ok(Self {
            conn: Mutex::new(conn),
            max_events,
            max_bytes,
        })
    }

    pub fn checkpoint_session(
        &self,
        execution_id: &str,
        step_id: &str,
        session_id: &str,
    ) -> AgentResult<()> {
        let session_event = serde_json::json!({ "type": "session", "sessionId": session_id });
        progress_payload(&session_event, self.max_bytes)?;
        let eid = validate_id(execution_id, "executionId")?;
        let sid = validate_id(step_id, "stepId")?;
        let sess = validate_id(session_id, "sessionId")?;
        self.conn
            .lock()
            .execute(
                "INSERT INTO sessions VALUES (?1, ?2, ?3)
                 ON CONFLICT(execution_id, step_id) DO UPDATE SET session_id = excluded.session_id",
                params![eid, sid, sess],
            )
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        Ok(())
    }

    pub fn get_session(&self, execution_id: &str, step_id: &str) -> AgentResult<Option<String>> {
        let eid = validate_id(execution_id, "executionId")?;
        let sid = validate_id(step_id, "stepId")?;
        self.conn
            .lock()
            .query_row(
                "SELECT session_id FROM sessions WHERE execution_id = ?1 AND step_id = ?2",
                params![eid, sid],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| AgentJournalError::Storage(e.to_string()))
    }

    pub fn append(
        &self,
        execution_id: &str,
        step_id: &str,
        event: &serde_json::Value,
    ) -> AgentResult<i64> {
        let eid = validate_id(execution_id, "executionId")?;
        let sid = validate_id(step_id, "stepId")?;
        let payload = progress_payload(event, self.max_bytes)?;

        let mut conn = self.conn.lock();
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;

        if event.get("type").and_then(|v| v.as_str()) == Some("session") {
            if let Some(sess) = event.get("sessionId").and_then(|v| v.as_str()) {
                let valid_sess = validate_id(sess, "sessionId")?;
                tx.execute(
                    "INSERT INTO sessions VALUES (?1, ?2, ?3)
                     ON CONFLICT(execution_id, step_id) DO UPDATE SET session_id = excluded.session_id",
                    params![eid, sid, valid_sess],
                )
                .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
            }
        }

        tx.execute(
            "INSERT INTO events(execution_id, step_id, payload) VALUES (?1, ?2, ?3)",
            params![eid, sid, payload],
        )
        .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        let cursor = tx.last_insert_rowid();

        let overflow: Option<i64> = tx
            .query_row(
                "SELECT cursor FROM events WHERE execution_id = ?1 ORDER BY cursor DESC LIMIT 1 OFFSET ?2",
                params![eid, self.max_events as i64],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        if let Some(drop_cursor) = overflow {
            tx.execute(
                "INSERT INTO retention VALUES (?1, ?2)
                 ON CONFLICT(execution_id) DO UPDATE SET dropped_through = MAX(dropped_through, excluded.dropped_through)",
                params![eid, drop_cursor],
            )
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
            tx.execute(
                "DELETE FROM events WHERE execution_id = ?1 AND cursor <= ?2",
                params![eid, drop_cursor],
            )
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        }

        tx.commit()
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        Ok(cursor)
    }

    pub fn replay(&self, execution_id: &str, after: i64, limit: usize) -> AgentResult<AgentReplay> {
        let eid = validate_id(execution_id, "executionId")?;
        let valid_after = bounded_i64(after, "after", 0, MAX_SAFE_JS_INT)?;
        let valid_limit = bounded_usize(limit, "limit", 1, 1_000)? as i64;
        let mut conn = self.conn.lock();
        let tx = conn
            .transaction()
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
        let marker: Option<i64> = tx
            .query_row(
                "SELECT dropped_through FROM retention WHERE execution_id = ?1",
                params![eid],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;

        let mut events = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT cursor, step_id, payload FROM events
                     WHERE execution_id = ?1 AND cursor > ?2 ORDER BY cursor ASC LIMIT ?3",
                )
                .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
            let rows = stmt
                .query_map(params![eid, valid_after, valid_limit], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
            for r in rows.flatten() {
                events.push(StoredAgentEvent {
                    execution_id: eid.to_string(),
                    step_id: r.1,
                    cursor: r.0,
                    event: serde_json::from_str(&r.2).unwrap_or(serde_json::Value::Null),
                });
            }
        }
        let next_cursor = events.last().map(|e| e.cursor).unwrap_or(valid_after);
        let gap = marker.and_then(|dt| {
            if valid_after < dt {
                Some(ReplayGap { dropped_through: dt })
            } else {
                None
            }
        });
        Ok(AgentReplay {
            events,
            next_cursor,
            gap,
        })
    }
}

/// Consume a stream of normalized `AgentEvent`s (`bunqueue-ref/src/agents/turn.ts:14-87`).
///
/// - Checkpoints `session` events durably and strips `success.output` from journal storage.
/// - Treats `failure | cancelled | needs_input` as terminal turn failures (never `"error"`).
/// - Treats a stream ending without `success` as `"interrupted"`.
/// - Secondary journal recording failures never mask a terminal turn failure code.
pub fn consume_agent_turn(
    journal: &AgentJournal,
    run: &AgentRunIdentity,
    events: Vec<serde_json::Value>,
) -> AgentResult<AgentTurnOutcome> {
    let mut last_session = journal.get_session(&run.execution_id, &run.step_id)?;
    for ev in events {
        let ev_type = ev.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if ev_type == "success" {
            let output = ev.get("output").cloned().unwrap_or(serde_json::Value::Null);
            journal.append(&run.execution_id, &run.step_id, &ev)?;
            return Ok(AgentTurnOutcome {
                session_id: last_session,
                output,
            });
        }
        if matches!(ev_type, "failure" | "cancelled" | "needs_input") {
            let detail = ev
                .get("code")
                .and_then(|v| v.as_str())
                .map(|c| format!("Agent turn {ev_type} ({c})"))
                .unwrap_or_else(|| format!("Agent turn {ev_type}"));
            let recording_error = journal
                .append(&run.execution_id, &run.step_id, &ev)
                .err()
                .map(|e| e.to_string());
            return Err(AgentJournalError::TurnFailed {
                code: ev_type.to_string(),
                message: detail,
                session_id: last_session,
                recording_error,
            });
        }
        journal.append(&run.execution_id, &run.step_id, &ev)?;
        if ev_type == "session" {
            if let Some(s) = ev.get("sessionId").and_then(|v| v.as_str()) {
                last_session = Some(s.to_string());
            }
        }
    }

    let interrupted_ev = serde_json::json!({ "type": "failure", "code": "interrupted" });
    let recording_error = journal
        .append(&run.execution_id, &run.step_id, &interrupted_ev)
        .err()
        .map(|e| e.to_string());
    Err(AgentJournalError::TurnFailed {
        code: "interrupted".into(),
        message: "Agent turn interrupted".into(),
        session_id: last_session,
        recording_error,
    })
}
