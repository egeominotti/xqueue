//! Loop (`DoUntil`/`DoWhile`/`ForEach`) maxIterations failure + compensation + durable decisions,
//! and `Branch` unknown path failure + compensation tests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tempfile::TempDir;
use xqueue_workflow::{
    ExecutionState, RollbackStatus, SqliteWorkflowStore, StepOptions, Workflow, WorkflowEngine,
    WorkflowNode,
};

#[tokio::test]
async fn loops_max_iterations_fail_compensate_and_persist_decisions() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("loops.db")).unwrap());
    let engine = WorkflowEngine::new(store);

    // 1. DoUntil exceeding maxIterations fails and compensates every executed iteration!
    let du_comps = Arc::new(AtomicUsize::new(0));
    let duc = Arc::clone(&du_comps);
    let du_wf = Workflow::new("du-wf")
        .do_until(
            "poll",
            |_| false,
            2,
            vec![WorkflowNode::Step {
                name: "tick".into(),
                handler: Arc::new(|ctx| {
                    Box::pin(async move { Ok(serde_json::json!({"i": ctx.iteration})) })
                }),
                options: StepOptions {
                    compensate: Some(Arc::new(move |_| {
                        let c = Arc::clone(&duc);
                        Box::pin(async move {
                            c.fetch_add(1, Ordering::SeqCst);
                            Ok(serde_json::json!({}))
                        })
                    })),
                    ..Default::default()
                },
            }],
        )
        .seal();
    engine.register(du_wf);
    let du_exec = engine.start("du-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(du_exec.state, ExecutionState::Failed);
    assert_eq!(du_exec.rollback_status, Some(RollbackStatus::Completed));
    assert!(du_exec.error.as_deref().unwrap_or("").contains("maxIterations"));
    assert_eq!(du_comps.load(Ordering::SeqCst), 2);
    assert!(!du_exec.decisions.is_empty());

    // 2. DoWhile exceeding maxIterations fails and compensates!
    let dw_comps = Arc::new(AtomicUsize::new(0));
    let dwc = Arc::clone(&dw_comps);
    let dw_wf = Workflow::new("dw-wf")
        .do_while(
            "spin",
            |_| true,
            2,
            vec![WorkflowNode::Step {
                name: "work".into(),
                handler: Arc::new(|_| Box::pin(async { Ok(serde_json::json!(true)) })),
                options: StepOptions {
                    compensate: Some(Arc::new(move |_| {
                        let c = Arc::clone(&dwc);
                        Box::pin(async move {
                            c.fetch_add(1, Ordering::SeqCst);
                            Ok(serde_json::json!({}))
                        })
                    })),
                    ..Default::default()
                },
            }],
        )
        .seal();
    engine.register(dw_wf);
    let dw_exec = engine.start("dw-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(dw_exec.state, ExecutionState::Failed);
    assert_eq!(dw_exec.rollback_status, Some(RollbackStatus::Completed));
    assert_eq!(dw_comps.load(Ordering::SeqCst), 2);

    // 3. ForEach exceeding maxIterations fails & compensates prior step + persists items decision
    let fe_comp = Arc::new(AtomicBool::new(false));
    let fec = Arc::clone(&fe_comp);
    let fe_wf = Workflow::new("fe-wf")
        .step(
            "prep",
            |_| Box::pin(async { Ok(serde_json::json!("ok")) }),
            StepOptions {
                compensate: Some(Arc::new(move |_| {
                    let c = Arc::clone(&fec);
                    Box::pin(async move {
                        c.store(true, Ordering::SeqCst);
                        Ok(serde_json::json!({}))
                    })
                })),
                ..Default::default()
            },
        )
        .for_each_with_max(
            "batch",
            |_| vec![serde_json::json!(1), serde_json::json!(2), serde_json::json!(3)],
            2,
            vec![WorkflowNode::Step {
                name: "item-step".into(),
                handler: Arc::new(|_| Box::pin(async { Ok(serde_json::json!(1)) })),
                options: StepOptions::default(),
            }],
        )
        .seal();
    engine.register(fe_wf);
    let fe_exec = engine.start("fe-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(fe_exec.state, ExecutionState::Failed);
    assert_eq!(fe_exec.rollback_status, Some(RollbackStatus::Completed));
    assert!(fe_comp.load(Ordering::SeqCst));
    assert!(fe_exec.decisions.keys().any(|k| k.contains("forEach:batch")));
}

#[tokio::test]
async fn branch_unknown_path_fails_and_compensates() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("branch.db")).unwrap());
    let engine = WorkflowEngine::new(store);
    let comp_ran = Arc::new(AtomicBool::new(false));
    let cr = Arc::clone(&comp_ran);

    let mut paths = BTreeMap::new();
    paths.insert("known".into(), vec![]);
    let wf = Workflow::new("branch-wf")
        .step(
            "init",
            |_| Box::pin(async { Ok(serde_json::json!({"ok": true})) }),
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
        .branch("route", |_| "missing-path".into(), paths, None)
        .seal();

    engine.register(wf);
    let exec = engine.start("branch-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(exec.rollback_status, Some(RollbackStatus::Completed));
    assert!(comp_ran.load(Ordering::SeqCst));
    assert!(exec.error.as_deref().unwrap_or("").contains("unknown path"));
}

#[tokio::test]
async fn foreach_restores_loop_item_on_compensation_and_signal_replays_idempotently() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("fe-comp.db")).unwrap());
    let engine = WorkflowEngine::new(store);

    // 1. ForEach failure compensates prior items in reverse order with restored item & index!
    let compensated_items = Arc::new(parking_lot::Mutex::new(Vec::<(usize, String)>::new()));
    let ci = Arc::clone(&compensated_items);
    let wf = Workflow::new("fe-comp-wf")
        .for_each(
            "items",
            |_| vec![serde_json::json!("a"), serde_json::json!("b"), serde_json::json!("c")],
            vec![WorkflowNode::Step {
                name: "proc".into(),
                handler: Arc::new(|ctx| {
                    Box::pin(async move {
                        let s = ctx.item.as_ref().and_then(|v| v.as_str()).unwrap_or("");
                        if s == "c" {
                            return Err("failed on c".into());
                        }
                        Ok(serde_json::json!({"done": s}))
                    })
                }),
                options: StepOptions {
                    compensate: Some(Arc::new(move |cctx| {
                        let list = Arc::clone(&ci);
                        Box::pin(async move {
                            let idx = cctx.iteration.unwrap_or(999);
                            let val = cctx
                                .item
                                .as_ref()
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            assert_eq!(cctx.steps["__index"], serde_json::json!(idx));
                            assert_eq!(cctx.steps["__item"], serde_json::json!(val));
                            list.lock().push((idx, val));
                            Ok(serde_json::json!({}))
                        })
                    })),
                    ..Default::default()
                },
            }],
        )
        .seal();
    engine.register(wf);
    let exec = engine.start("fe-comp-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(exec.state, ExecutionState::Failed);
    assert_eq!(exec.rollback_status, Some(RollbackStatus::Completed));
    // Reverse order INCLUDING failed item "c" (idx 2), then "b" (idx 1), then "a" (idx 0)!
    assert_eq!(
        *compensated_items.lock(),
        vec![(2, "c".into()), (1, "b".into()), (0, "a".into())]
    );

    // 2. Signal resumes WaitFor without re-running prior step + map_items convenience works
    let init_calls = Arc::new(AtomicUsize::new(0));
    let ic = Arc::clone(&init_calls);
    let sig_wf = Workflow::new("sig-replay-wf")
        .step(
            "init",
            move |_| {
                let c = Arc::clone(&ic);
                Box::pin(async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(serde_json::json!({"ok": true}))
                })
            },
            StepOptions::default(),
        )
        .wait_for("approval", "approved", Some(60_000))
        .map_items(
            "doubled",
            |_| vec![serde_json::json!(3), serde_json::json!(4)],
            |ctx| {
                Box::pin(async move {
                    Ok(serde_json::json!(ctx.item.and_then(|v| v.as_i64()).unwrap_or(0) * 2))
                })
            },
        )
        .seal();
    engine.register(sig_wf);
    let parked = engine.start("sig-replay-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(parked.state, ExecutionState::Waiting);
    let done = engine
        .signal(&parked.id, "approved", serde_json::json!({"by": "ops"}))
        .await
        .unwrap();
    assert_eq!(done.state, ExecutionState::Completed);
    assert_eq!(init_calls.load(Ordering::SeqCst), 1);
    assert_eq!(done.steps["doubled"], serde_json::json!([6, 8]));
}
