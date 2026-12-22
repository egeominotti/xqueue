//! Core workflow saga tests: pivot disables ALL backward compensation, failed steps are
//! included in unwind, and compensation-stuck resume honors "never twice".

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;
use xqueue_workflow::{
    ExecutionState, RollbackStatus, SqliteWorkflowStore, StepOptions, Workflow, WorkflowEngine,
};

#[tokio::test]
async fn workflow_pivot_disables_all_backward_compensation() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("pivot.db")).unwrap());
    let engine = WorkflowEngine::new(store);
    let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let (l1, l1c, l2, l2c, l3) = (
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
    );
    let wf = Workflow::new("pivot-saga")
        .step(
            "reserve",
            move |_| {
                let l = Arc::clone(&l1);
                Box::pin(async move {
                    l.lock().push("fwd:reserve".into());
                    Ok(serde_json::json!({"ok": true}))
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let l = Arc::clone(&l1c);
                    Box::pin(async move {
                        l.lock().push("comp:reserve".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .pivot("committed")
        .step(
            "ship",
            move |_| {
                let l = Arc::clone(&l2);
                Box::pin(async move {
                    l.lock().push("fwd:ship".into());
                    Ok(serde_json::json!({"ok": true}))
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let l = Arc::clone(&l2c);
                    Box::pin(async move {
                        l.lock().push("comp:ship".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .step(
            "notify",
            move |_| {
                let l = Arc::clone(&l3);
                Box::pin(async move {
                    l.lock().push("fwd:notify".into());
                    Err("downstream 503".into())
                })
            },
            StepOptions::default(),
        )
        .seal();

    engine.register(wf);
    let exec = engine
        .start("pivot-saga", serde_json::json!({"orderId": 1}))
        .await
        .unwrap();

    // Once pivot() commits, ALL backward compensation is disabled (neither pre- nor post-pivot!).
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(exec.rollback_status, Some(RollbackStatus::NotApplicable));
    assert!(exec.committed_at.is_some());
    assert_eq!(*log.lock(), vec!["fwd:reserve", "fwd:ship", "fwd:notify"]);
}

#[tokio::test]
async fn workflow_pre_pivot_failed_step_unwind_stuck_and_resume() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("pre-pivot.db")).unwrap());
    let engine = WorkflowEngine::new(store);

    let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_fwd_key: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let captured_comp_fwd_key: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let fail_comp2_once = Arc::new(AtomicBool::new(true));

    let (l1, l1c, l2, l2c, l3, l3c) = (
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
    );
    let fc2 = Arc::clone(&fail_comp2_once);
    let fk_store = Arc::clone(&captured_fwd_key);
    let cfk_store = Arc::clone(&captured_comp_fwd_key);

    let wf = Workflow::new("pre-pivot-saga")
        .step(
            "reserve",
            move |_| {
                let l = Arc::clone(&l1);
                Box::pin(async move {
                    l.lock().push("fwd:reserve".into());
                    Ok(serde_json::json!({"r": 1}))
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let l = Arc::clone(&l1c);
                    Box::pin(async move {
                        l.lock().push("comp:reserve".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .step(
            "charge",
            move |_| {
                let l = Arc::clone(&l2);
                Box::pin(async move {
                    l.lock().push("fwd:charge".into());
                    Ok(serde_json::json!({"tx": "tx-1"}))
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let l = Arc::clone(&l2c);
                    let f = Arc::clone(&fc2);
                    Box::pin(async move {
                        if f.swap(false, Ordering::SeqCst) {
                            return Err("gateway 503".into());
                        }
                        l.lock().push("comp:charge".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .step(
            "create-label",
            move |ctx| {
                let l = Arc::clone(&l3);
                let fk = Arc::clone(&fk_store);
                Box::pin(async move {
                    *fk.lock() = ctx.idempotency_key.clone();
                    l.lock().push("fwd:label-fail".into());
                    Err("response timeout after label created".into())
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |cctx| {
                    let l = Arc::clone(&l3c);
                    let cfk = Arc::clone(&cfk_store);
                    Box::pin(async move {
                        *cfk.lock() = cctx.forward_idempotency_key.clone();
                        l.lock().push("comp:label".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .pivot("unreachable-pivot")
        .seal();

    engine.register(wf);
    let exec = engine
        .start("pre-pivot-saga", serde_json::json!({}))
        .await
        .unwrap();

    // Failed step "create-label" compensated first, then "charge" comp failed -> CompensationStuck!
    assert_eq!(exec.state, ExecutionState::CompensationStuck);
    assert_eq!(exec.rollback_status, Some(RollbackStatus::Stuck));
    assert!(!captured_fwd_key.lock().is_empty());
    assert_eq!(*captured_comp_fwd_key.lock(), *captured_fwd_key.lock());

    // Resume retries "charge" and finishes "reserve"; "create-label" is NOT compensated twice!
    let resumed = engine.resume_compensation(&exec.id).await.unwrap();
    assert_eq!(resumed.state, ExecutionState::Failed);
    assert_eq!(resumed.rollback_status, Some(RollbackStatus::Completed));
    assert_eq!(
        *log.lock(),
        vec![
            "fwd:reserve",
            "fwd:charge",
            "fwd:label-fail",
            "comp:label",
            "comp:charge",
            "comp:reserve",
        ]
    );
}
