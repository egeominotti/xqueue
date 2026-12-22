//! Independent `AgentJournal` 1:1 bunqueue wire/DB compatibility tests:
//! `bq-agent-<sha256>` key, `{"value": ...}` SQLite result envelope, reconcile CAS conflicts,
//! strict event allowlist + `success.output` stripping, raw 4096B IDs, `checkpoint_session` max_bytes,
//! and strict numeric option rejection.

use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;
use xqueue_workflow::{
    AgentJournal, AgentJournalError, AgentJournalOptions, AgentRunIdentity, ReconcileOutcome,
    agent_effect_key, consume_agent_turn, run_agent_effect,
};

#[tokio::test]
async fn agent_journal_effect_key_and_sqlite_envelope_wire_compat() {
    let dir = TempDir::new().unwrap();
    let jpath = dir.path().join("agent-wire.db");
    let journal = AgentJournal::open(&jpath, AgentJournalOptions::default()).unwrap();
    let run = AgentRunIdentity {
        execution_id: "run-1".into(),
        step_id: "agent-turn".into(),
    };

    // 1. Exact bunqueue SHA-256 effect idempotency key: 'bq-agent-' + hex(sha256(JSON.stringify([e,s,c])))
    let expected_json = r#"["run-1","agent-turn","refund:ORD-9:49"]"#;
    let mut h = Sha256::new();
    h.update(expected_json.as_bytes());
    let expected_key = format!("bq-agent-{}", hex::encode(h.finalize()));
    assert_eq!(agent_effect_key(&run, "refund:ORD-9:49"), expected_key);

    // 2. Verify raw SQLite `effects.result` stores `{"value": ...}` JSON envelope
    let out = run_agent_effect(
        &journal,
        &run,
        "refund:ORD-9:49",
        move |key| async move {
            assert_eq!(key, expected_key);
            Ok(serde_json::json!({"tx": "ok", "amount": 49}))
        },
        None::<fn(String) -> std::future::Ready<ReconcileOutcome>>,
    )
    .await
    .unwrap();
    assert_eq!(out["tx"], "ok");

    let raw_conn = Connection::open(&jpath).unwrap();
    let raw_result: String = raw_conn
        .query_row(
            "SELECT result FROM effects WHERE execution_id = 'run-1' AND call_id = 'refund:ORD-9:49'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&raw_result).unwrap();
    assert_eq!(parsed, serde_json::json!({"value": {"tx": "ok", "amount": 49}}));

    // Also test explicit JSON `null` roundtrip (`{"value": null}` != SQL NULL)
    let null_out = run_agent_effect(
        &journal,
        &run,
        "void-op",
        |_| async { Ok(serde_json::Value::Null) },
        None::<fn(String) -> std::future::Ready<ReconcileOutcome>>,
    )
    .await
    .unwrap();
    assert_eq!(null_out, serde_json::Value::Null);
    let rec = journal.get_effect(&run, "void-op").unwrap().unwrap();
    assert_eq!(rec.status, "completed");
    assert_eq!(rec.result, Some(serde_json::Value::Null));
}

#[tokio::test]
async fn agent_journal_reconcile_cas_conflict_detection() {
    let dir = TempDir::new().unwrap();
    let jpath = dir.path().join("agent-cas.db");
    let journal = Arc::new(AgentJournal::open(&jpath, AgentJournalOptions::default()).unwrap());
    let run = AgentRunIdentity {
        execution_id: "exec-cas".into(),
        step_id: "step-1".into(),
    };

    // Case 1: ReconcileOutcome::Completed with concurrent pending-token hijack -> MUST error (CAS conflict)!
    assert!(journal.claim_effect(&run, "op-comp", "tok-1").unwrap());
    let j1 = Arc::clone(&journal);
    let r1 = run.clone();
    let err = run_agent_effect(
        &journal,
        &run,
        "op-comp",
        |_| async { Ok(serde_json::json!("should-not-exec")) },
        Some(move |_key| async move {
            assert!(j1.replace_pending(&r1, "op-comp", "tok-1", "tok-hijacked").unwrap());
            ReconcileOutcome::Completed(serde_json::json!({"stale": true}))
        }),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, AgentJournalError::EffectUncertain { .. }));
    assert_eq!(journal.get_effect(&run, "op-comp").unwrap().unwrap().status, "pending");

    // Case 2: ReconcileOutcome::Retry with concurrent pending-token hijack -> MUST error & NOT execute!
    assert!(journal.claim_effect(&run, "op-retry", "tok-a").unwrap());
    let exec_calls = Arc::new(AtomicUsize::new(0));
    let ec = Arc::clone(&exec_calls);
    let j2 = Arc::clone(&journal);
    let r2 = run.clone();
    let err2 = run_agent_effect(
        &journal,
        &run,
        "op-retry",
        move |_| async move {
            ec.fetch_add(1, Ordering::SeqCst);
            Ok(serde_json::json!("dup"))
        },
        Some(move |_key| async move {
            assert!(j2.replace_pending(&r2, "op-retry", "tok-a", "tok-b").unwrap());
            ReconcileOutcome::Retry
        }),
    )
    .await
    .unwrap_err();
    assert!(matches!(err2, AgentJournalError::EffectUncertain { .. }));
    assert_eq!(exec_calls.load(Ordering::SeqCst), 0);

    // Case 3: Clean ReconcileOutcome::Completed persists & replays without invoking execute
    assert!(journal.claim_effect(&run, "op-ok", "tok-ok").unwrap());
    let val = run_agent_effect(
        &journal,
        &run,
        "op-ok",
        |_| async { Err("should not run".into()) },
        Some(|_| async { ReconcileOutcome::Completed(serde_json::json!({"settled": 7})) }),
    )
    .await
    .unwrap();
    assert_eq!(val["settled"], 7);
    let replay = run_agent_effect(
        &journal,
        &run,
        "op-ok",
        |_| async { Err("should not run".into()) },
        None::<fn(String) -> std::future::Ready<ReconcileOutcome>>,
    )
    .await
    .unwrap();
    assert_eq!(replay["settled"], 7);
}

#[tokio::test]
async fn agent_journal_strict_events_raw_ids_checkpoint_and_options() {
    let dir = TempDir::new().unwrap();

    // 1. Fail-closed on foreign file + reject invalid numeric options (no silent clamping!)
    let foreign = dir.path().join("foreign.txt");
    std::fs::write(&foreign, b"not sqlite").unwrap();
    assert!(AgentJournal::open(&foreign, AgentJournalOptions::default()).is_err());

    let jpath = dir.path().join("strict.db");
    assert!(
        AgentJournal::open(
            &jpath,
            AgentJournalOptions { max_events_per_run: 0, max_event_bytes: 1024 }
        )
        .is_err()
    );
    assert!(
        AgentJournal::open(
            &jpath,
            AgentJournalOptions { max_events_per_run: 10, max_event_bytes: 0 }
        )
        .is_err()
    );

    let journal = AgentJournal::open(
        &jpath,
        AgentJournalOptions { max_events_per_run: 3, max_event_bytes: 128 },
    )
    .unwrap();
    assert!(journal.replay("e", -1, 10).is_err());
    assert!(journal.replay("e", 0, 0).is_err());
    assert!(journal.replay("e", 0, 1001).is_err());

    // 2. Raw IDs preserve whitespace & allow up to 4096 bytes (reject 4097 bytes)
    let raw_id = "  spaced-id  ";
    journal.checkpoint_session(raw_id, "step", "s1").unwrap();
    assert_eq!(journal.get_session(raw_id, "step").unwrap().as_deref(), Some("s1"));
    assert_eq!(journal.get_session("spaced-id", "step").unwrap(), None);

    let big_journal = AgentJournal::open(&dir.path().join("big.db"), AgentJournalOptions::default()).unwrap();
    let id_4096 = "a".repeat(4096);
    let id_4097 = "a".repeat(4097);
    big_journal.checkpoint_session(&id_4096, "step", "ok").unwrap();
    assert!(big_journal.checkpoint_session(&id_4097, "step", "ok").is_err());

    // 3. checkpoint_session enforces max_bytes (128 bytes on `journal`)
    assert!(journal.checkpoint_session("e1", "s1", &"x".repeat(200)).is_err());

    // 4. Strict event allowlist: reject "delta"/"error", strip success.output & extra fields
    assert!(journal.append("e1", "s1", &serde_json::json!({"type": "delta", "text": "hi"})).is_err());
    assert!(journal.append("e1", "s1", &serde_json::json!({"type": "error", "message": "x"})).is_err());

    let run = AgentRunIdentity { execution_id: "turn-1".into(), step_id: "llm".into() };
    let outcome = consume_agent_turn(
        &journal,
        &run,
        vec![
            serde_json::json!({"type": "session", "sessionId": "sess-1", "extra": "drop"}),
            serde_json::json!({"type": "progress", "message": "m1", "secret": "drop"}),
            serde_json::json!({"type": "progress", "message": "m2"}),
            serde_json::json!({"type": "progress", "message": "m3"}),
            serde_json::json!({"type": "success", "output": {"answer": 42}}),
        ],
    )
    .unwrap();
    assert_eq!(outcome.session_id.as_deref(), Some("sess-1"));
    assert_eq!(outcome.output, serde_json::json!({"answer": 42}));

    // Replay has retention gap (5 events, max 3) AND success.output was stripped!
    let replay = journal.replay("turn-1", 0, 10).unwrap();
    assert_eq!(replay.events.len(), 3);
    assert!(replay.gap.is_some());
    assert_eq!(replay.events.last().unwrap().event, serde_json::json!({"type": "success"}));

    // 5. consume_agent_turn checks failure | cancelled | needs_input & interrupted
    for kind in ["failure", "cancelled", "needs_input"] {
        let r = AgentRunIdentity { execution_id: format!("t-{kind}"), step_id: "s".into() };
        let err = consume_agent_turn(&journal, &r, vec![serde_json::json!({"type": kind, "code": "c"})])
            .unwrap_err();
        match err {
            AgentJournalError::TurnFailed { code, .. } => assert_eq!(code, kind),
            other => panic!("expected TurnFailed({kind}), got {other:?}"),
        }
    }
    let tiny = AgentJournal::open(
        &dir.path().join("tiny.db"),
        AgentJournalOptions { max_events_per_run: 10, max_event_bytes: 1 },
    )
    .unwrap();
    let err = consume_agent_turn(
        &tiny,
        &AgentRunIdentity { execution_id: "tiny".into(), step_id: "s".into() },
        vec![serde_json::json!({"type": "cancelled"})],
    )
    .unwrap_err();
    match err {
        AgentJournalError::TurnFailed { code, recording_error, .. } => {
            assert_eq!(code, "cancelled");
            assert!(recording_error.is_some());
        }
        other => panic!("expected TurnFailed(cancelled), got {other:?}"),
    }
}
