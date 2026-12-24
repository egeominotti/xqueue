//! Regression tests for WorkflowEngine per-call lease mutual exclusion and cascading cleanup.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use xqueue_workflow::{SqliteWorkflowStore, StepOptions, Workflow, WorkflowEngine, WorkflowStore};

#[tokio::test]
async fn test_same_instance_concurrent_drive_execution_respects_lease() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("wf_lease.db")).unwrap());
    let eng = WorkflowEngine::new(store.clone());

    let running = Arc::new(AtomicUsize::new(0));
    let max_concurrent = Arc::new(AtomicUsize::new(0));
    let runs = Arc::new(AtomicUsize::new(0));
    let r2 = Arc::clone(&running);
    let m2 = Arc::clone(&max_concurrent);
    let c2 = Arc::clone(&runs);
    let wf2 = Workflow::new("sig-wf")
        .wait_for("w-go", "go", Some(10_000))
        .step(
            "work",
            move |_ctx| {
                let r = Arc::clone(&r2);
                let m = Arc::clone(&m2);
                let c = Arc::clone(&c2);
                Box::pin(async move {
                    let cur = r.fetch_add(1, Ordering::SeqCst) + 1;
                    m.fetch_max(cur, Ordering::SeqCst);
                    c.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    r.fetch_sub(1, Ordering::SeqCst);
                    Ok(serde_json::json!({"done": 1}))
                })
            },
            StepOptions::default(),
        )
        .seal();
    eng.register(wf2);

    let exec = eng.start("sig-wf", serde_json::json!({})).await.unwrap();
    let e_a = Arc::clone(&eng);
    let e_b = Arc::clone(&eng);
    let id_a = exec.id.clone();
    let id_b = exec.id.clone();
    let (res_a, res_b) = tokio::join!(
        e_a.signal(&id_a, "go", serde_json::json!({"v": 1})),
        e_b.signal(&id_b, "go", serde_json::json!({"v": 1})),
    );
    assert!(res_a.is_ok() && res_b.is_ok());
    assert_eq!(
        max_concurrent.load(Ordering::SeqCst),
        1,
        "same-instance concurrent drive_execution bypassed lease and ran step simultaneously"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_sqlite_workflow_cleanup_removes_orphaned_steps_signals_and_leases() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("wf_cleanup.db");
    let store = Arc::new(SqliteWorkflowStore::open(&db_path).unwrap());
    let eng = WorkflowEngine::new(store.clone());

    let wf = Workflow::new("clean-wf")
        .wait_for("w-ev", "ev", Some(5_000))
        .step(
            "s1",
            |_| Box::pin(async { Ok(serde_json::json!({"a": 1})) }),
            StepOptions::default(),
        )
        .seal();
    eng.register(wf);

    let exec = eng.start("clean-wf", serde_json::json!({})).await.unwrap();
    eng.signal(&exec.id, "ev", serde_json::json!({"ok": true}))
        .await
        .unwrap();

    assert!(!store.get_steps(&exec.id).await.unwrap().is_empty());
    assert!(!store.get_signals(&exec.id).await.unwrap().is_empty());

    let removed = store
        .cleanup_older_than(xqueue_core::now_ms() + 10_000, false)
        .await
        .unwrap();
    assert_eq!(removed, 1);
    assert!(
        store.get_steps(&exec.id).await.unwrap().is_empty(),
        "cleanup_older_than left orphaned step_records rows"
    );
    assert!(
        store.get_signals(&exec.id).await.unwrap().is_empty(),
        "cleanup_older_than left orphaned signals rows"
    );
}
