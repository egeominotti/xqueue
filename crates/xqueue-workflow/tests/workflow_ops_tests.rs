//! Operator lifecycle tests: abandon_compensation, cancel(), register_legacy(),
//! and compensator timeout enforcement.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;
use xqueue_workflow::{
    CancelOptions, DEFAULT_COMPENSATE_TIMEOUT_MS, ExecutionState, RollbackStatus,
    SqliteWorkflowStore, StepOptions, Workflow, WorkflowEngine,
};

#[tokio::test]
async fn workflow_abandon_cancel_timeout_and_register_legacy() {
    assert_eq!(DEFAULT_COMPENSATE_TIMEOUT_MS, 30_000);
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("ops.db")).unwrap());
    let engine = WorkflowEngine::new(store.clone());

    // 1. Abandon sets state=Failed + rollback_status=Stuck (no invented states)
    let stuck_wf = Workflow::new("stuck-wf")
        .step(
            "s1",
            |_| Box::pin(async { Ok(serde_json::json!(1)) }),
            StepOptions {
                compensate: Some(Arc::new(|_| Box::pin(async { Err("perm fail".into()) }))),
                ..Default::default()
            },
        )
        .step("s2", |_| Box::pin(async { Err("boom".into()) }), StepOptions::default())
        .seal();
    engine.register(stuck_wf);
    let stuck = engine.start("stuck-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(stuck.state, ExecutionState::CompensationStuck);
    let abandoned = engine
        .abandon_compensation(&stuck.id, Some("accepted partial".into()))
        .await
        .unwrap();
    assert_eq!(abandoned.state, ExecutionState::Failed);
    assert_eq!(abandoned.rollback_status, Some(RollbackStatus::Stuck));

    // 2. Compensator timeout parks run in CompensationStuck
    let comp_timeout_wf = Workflow::new("comp-to-wf")
        .step(
            "slow-undo",
            |_| Box::pin(async { Ok(serde_json::json!(1)) }),
            StepOptions {
                timeout_ms: Some(40),
                compensate: Some(Arc::new(|_| {
                    Box::pin(async {
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .step("boom", |_| Box::pin(async { Err("fail".into()) }), StepOptions::default())
        .seal();
    engine.register(comp_timeout_wf);
    let ct = engine.start("comp-to-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(ct.state, ExecutionState::CompensationStuck);
    assert!(ct.error.as_deref().unwrap_or("").contains("timed out"));

    // 3. Cancel live waiting workflow triggers compensation -> state=Cancelled, rollback_status=Completed
    let comp_ran = Arc::new(AtomicBool::new(false));
    let cr = Arc::clone(&comp_ran);
    let cancel_wf = Workflow::new("cancel-wf")
        .step(
            "hold",
            |_| Box::pin(async { Ok(serde_json::json!({"held": true})) }),
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let c = Arc::clone(&cr);
                    Box::pin(async move {
                        c.store(true, Ordering::SeqCst);
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .wait_for("gate", "go", Some(60_000))
        .seal();
    engine.register(cancel_wf);
    let parked = engine.start("cancel-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(parked.state, ExecutionState::Waiting);
    let res = engine
        .cancel(
            &parked.id,
            CancelOptions {
                reason: Some("user aborted".into()),
                compensate: true,
            },
        )
        .await
        .unwrap();
    assert!(res.cancelled);
    assert_eq!(res.state, ExecutionState::Cancelled);
    assert!(comp_ran.load(Ordering::SeqCst));
    let saved = engine.get_execution(&parked.id).await.unwrap().unwrap();
    assert_eq!(saved.rollback_status, Some(RollbackStatus::Completed));

    // 4. register_legacy lets v1 waiting run finish after v2 is registered as primary
    let v1 = Workflow::new("deploy-wf")
        .with_revision("1")
        .wait_for("gate", "ok", Some(60_000))
        .step("fin", |_| Box::pin(async { Ok(serde_json::json!("v1")) }), StepOptions::default())
        .seal();
    let v2 = Workflow::new("deploy-wf")
        .with_revision("2")
        .step("fin", |_| Box::pin(async { Ok(serde_json::json!("v2")) }), StepOptions::default())
        .seal();
    engine.register(v1.clone());
    let run_v1 = engine.start("deploy-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(run_v1.state, ExecutionState::Waiting);

    let engine2 = WorkflowEngine::new(store);
    engine2.register_legacy(v1);
    engine2.register(v2);
    let done_v1 = engine2
        .signal(&run_v1.id, "ok", serde_json::json!(true))
        .await
        .unwrap();
    assert_eq!(done_v1.state, ExecutionState::Completed);
    assert_eq!(done_v1.steps["fin"], serde_json::json!("v1"));
    let run_v2 = engine2.start("deploy-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(run_v2.steps["fin"], serde_json::json!("v2"));
}
