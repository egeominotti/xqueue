//! Recursive sub-workflow compensation tests matching bunqueue `compensationChild.ts`:
//! normal recursive unwind, committed child pivot error, stuck child resume, and abandoned child.

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;
use xqueue_workflow::{
    ExecutionState, RollbackStatus, SqliteWorkflowStore, StepOptions, Workflow, WorkflowEngine,
};

#[tokio::test]
async fn recursive_subworkflow_compensation_unwinds_completed_child_in_reverse() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("sub.db")).unwrap());
    let engine = WorkflowEngine::new(store);
    let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let (lc1, lc1c, lc2, lc2c, lpa, lpac) = (
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
        Arc::clone(&log),
    );
    let child_wf = Workflow::new("child-wf")
        .step(
            "c1",
            move |_| {
                let l = Arc::clone(&lc1);
                Box::pin(async move {
                    l.lock().push("child:c1".into());
                    Ok(serde_json::json!(1))
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let l = Arc::clone(&lc1c);
                    Box::pin(async move {
                        l.lock().push("comp:child:c1".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .step(
            "c2",
            move |_| {
                let l = Arc::clone(&lc2);
                Box::pin(async move {
                    l.lock().push("child:c2".into());
                    Ok(serde_json::json!(2))
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let l = Arc::clone(&lc2c);
                    Box::pin(async move {
                        l.lock().push("comp:child:c2".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .seal();

    let parent_wf = Workflow::new("parent-wf")
        .step(
            "pa",
            move |_| {
                let l = Arc::clone(&lpa);
                Box::pin(async move {
                    l.lock().push("parent:a".into());
                    Ok(serde_json::json!("a"))
                })
            },
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let l = Arc::clone(&lpac);
                    Box::pin(async move {
                        l.lock().push("comp:parent:a".into());
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .sub_workflow("run-child", "child-wf", None)
        .step(
            "pb",
            |_| Box::pin(async { Err("parent late fail".into()) }),
            StepOptions::default(),
        )
        .seal();

    engine.register(child_wf);
    engine.register(parent_wf);
    let exec = engine.start("parent-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(exec.rollback_status, Some(RollbackStatus::Completed));
    assert_eq!(
        *log.lock(),
        vec![
            "parent:a",
            "child:c1",
            "child:c2",
            "comp:child:c2",
            "comp:child:c1",
            "comp:parent:a",
        ]
    );
}

#[tokio::test]
async fn committed_child_subworkflow_blocks_parent_unwind_in_compensation_stuck() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("sub-pivot.db")).unwrap());
    let engine = WorkflowEngine::new(store);
    let child_comp_ran = Arc::new(AtomicBool::new(false));
    let ccr = Arc::clone(&child_comp_ran);

    let child_wf = Workflow::new("committed-child")
        .step(
            "c1",
            |_| Box::pin(async { Ok(serde_json::json!(1)) }),
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let c = Arc::clone(&ccr);
                    Box::pin(async move {
                        c.store(true, Ordering::SeqCst);
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .pivot("child-committed")
        .seal();

    let parent_wf = Workflow::new("parent-committed")
        .sub_workflow("c", "committed-child", None)
        .step("fail", |_| Box::pin(async { Err("boom".into()) }), StepOptions::default())
        .seal();

    engine.register(child_wf);
    engine.register(parent_wf);
    let exec = engine
        .start("parent-committed", serde_json::json!({}))
        .await
        .unwrap();
    assert_eq!(exec.state, ExecutionState::CompensationStuck);
    assert_eq!(exec.rollback_status, Some(RollbackStatus::Stuck));
    assert!(!child_comp_ran.load(Ordering::SeqCst));
    assert!(exec.error.as_deref().unwrap_or("").contains("committed past its pivot"));
}

#[tokio::test]
async fn stuck_child_resumes_through_parent_and_abandoned_child_stays_terminal() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("sub-stuck.db")).unwrap());
    let engine = WorkflowEngine::new(store);

    // Part A: Stuck child compensator fails once, then succeeds when parent resumes compensation
    let fail_once = Arc::new(AtomicBool::new(true));
    let fo = Arc::clone(&fail_once);
    let child_wf = Workflow::new("flaky-child")
        .step(
            "c1",
            |_| Box::pin(async { Ok(serde_json::json!(1)) }),
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let f = Arc::clone(&fo);
                    Box::pin(async move {
                        if f.swap(false, Ordering::SeqCst) {
                            return Err("child comp 503".into());
                        }
                        Ok(serde_json::json!({"undone": true}))
                    })
                })),
                ..Default::default()
            },
        )
        .seal();
    let parent_wf = Workflow::new("parent-flaky")
        .sub_workflow("sub", "flaky-child", None)
        .step("fail", |_| Box::pin(async { Err("fail".into()) }), StepOptions::default())
        .seal();
    engine.register(child_wf);
    engine.register(parent_wf);

    let stuck = engine.start("parent-flaky", serde_json::json!({})).await.unwrap();
    assert_eq!(stuck.state, ExecutionState::CompensationStuck);
    let resumed = engine.resume_compensation(&stuck.id).await.unwrap();
    assert_eq!(resumed.state, ExecutionState::Failed);
    assert_eq!(resumed.rollback_status, Some(RollbackStatus::Completed));

    // Part B: Explicitly abandoned child cannot be resumed through parent!
    let bad_child = Workflow::new("abandoned-child")
        .step(
            "c1",
            |_| Box::pin(async { Ok(serde_json::json!(1)) }),
            StepOptions {
                compensate: Some(Arc::new(|_| Box::pin(async { Err("broken".into()) }))),
                ..Default::default()
            },
        )
        .seal();
    let bad_parent = Workflow::new("parent-abandoned")
        .sub_workflow("sub", "abandoned-child", None)
        .step("fail", |_| Box::pin(async { Err("fail".into()) }), StepOptions::default())
        .seal();
    engine.register(bad_child);
    engine.register(bad_parent);

    let p_stuck = engine.start("parent-abandoned", serde_json::json!({})).await.unwrap();
    assert_eq!(p_stuck.state, ExecutionState::CompensationStuck);
    let child_id = p_stuck.steps["sub:sub"]["executionId"].as_str().unwrap().to_string();
    let abandoned_child = engine.abandon_compensation(&child_id, None).await.unwrap();
    assert_eq!(abandoned_child.state, ExecutionState::Failed);
    assert_eq!(abandoned_child.rollback_status, Some(RollbackStatus::Stuck));

    let p_resumed = engine.resume_compensation(&p_stuck.id).await.unwrap();
    assert_eq!(p_resumed.state, ExecutionState::CompensationStuck);
    assert!(p_resumed.error.as_deref().unwrap_or("").contains("abandoned rollback"));
}
