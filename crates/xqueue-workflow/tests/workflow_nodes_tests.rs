//! Workflow DSL node parity tests: WaitFor persistent deadline & expiry compensation,
//! Map context transform, Sleep/SleepUntil resolver, Parallel retry/backoff/timeout & retry_if.

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tempfile::TempDir;
use xqueue_core::now_ms;
use xqueue_workflow::{
    ExecutionState, RetryBackoff, RollbackStatus, SqliteWorkflowStore, StepOptions, Workflow,
    WorkflowEngine,
};

#[tokio::test]
async fn wait_for_persistent_deadline_expires_across_recovery_and_compensates() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("wait.db")).unwrap());
    let engine = WorkflowEngine::new(store);
    let comp_ran = Arc::new(AtomicBool::new(false));
    let cr = Arc::clone(&comp_ran);

    let wf = Workflow::new("wait-timeout-wf")
        .step(
            "reserve",
            |_| Box::pin(async { Ok(serde_json::json!({"reserved": 1})) }),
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
        .wait_for("approval", "approved", Some(60))
        .seal();

    engine.register(wf);
    let parked = engine.start("wait-timeout-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(parked.state, ExecutionState::Waiting);
    let orig_since = parked.waiting_since.expect("waiting_since persisted");
    let orig_wake = parked.wake_at.expect("wake_at persisted");
    assert_eq!(orig_wake, orig_since + 60);

    // Immediate re-drive MUST NOT extend deadline!
    let still_parked = engine.drive_execution(&parked.id).await.unwrap();
    assert_eq!(still_parked.state, ExecutionState::Waiting);
    assert_eq!(still_parked.waiting_since, Some(orig_since));
    assert_eq!(still_parked.wake_at, Some(orig_wake));

    // Wait past deadline -> recover() expires gate & runs compensation!
    tokio::time::sleep(std::time::Duration::from_millis(85)).await;
    let recovered = engine.recover().await.unwrap();
    assert!(recovered >= 1);

    let expired = engine.get_execution(&parked.id).await.unwrap().unwrap();
    assert_eq!(expired.state, ExecutionState::Failed);
    assert_eq!(expired.rollback_status, Some(RollbackStatus::Completed));
    assert!(comp_ran.load(Ordering::SeqCst));
    assert!(expired.error.as_deref().unwrap_or("").contains("timed out"));
}

#[tokio::test]
async fn map_sleep_until_resolver_parallel_retry_backoff_and_retry_if() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteWorkflowStore::open(&dir.path().join("nodes.db")).unwrap());
    let engine = WorkflowEngine::new(store);

    let parallel_attempts = Arc::new(AtomicUsize::new(0));
    let pa = Arc::clone(&parallel_attempts);
    let retry_if_attempts = Arc::new(AtomicUsize::new(0));
    let ria = Arc::clone(&retry_if_attempts);
    let observed_keys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ok_keys = Arc::clone(&observed_keys);

    let wf = Workflow::new("nodes-wf")
        .step(
            "seed",
            |_| Box::pin(async { Ok(serde_json::json!({"n": 7})) }),
            StepOptions::default(),
        )
        .map("double", |ctx| {
            Box::pin(async move {
                let n = ctx.steps["seed"]["n"].as_i64().unwrap_or(0);
                Ok(serde_json::json!({"doubled": n * 2}))
            })
        })
        .sleep("brief-nap", 0)
        .sleep_until_fn("dyn-wake", |_| now_ms() - 5)
        .parallel(
            "fanout",
            vec![
                (
                    "flaky-branch".into(),
                    Arc::new(move |ctx| {
                        let c = Arc::clone(&pa);
                        let ks = Arc::clone(&ok_keys);
                        Box::pin(async move {
                            ks.lock().push(ctx.idempotency_key);
                            if c.fetch_add(1, Ordering::SeqCst) == 0 {
                                return Err("transient".into());
                            }
                            Ok(serde_json::json!("recovered"))
                        })
                    }),
                    StepOptions {
                        retry: 2,
                        timeout_ms: Some(1_000),
                        backoff: Some(RetryBackoff {
                            base_ms: 15,
                            max_ms: 50,
                            jitter: false,
                        }),
                        ..Default::default()
                    },
                ),
                (
                    "fast-branch".into(),
                    Arc::new(|_| Box::pin(async { Ok(serde_json::json!(42)) })),
                    StepOptions::default(),
                ),
            ],
        )
        .seal();

    engine.register(wf);
    let t0 = std::time::Instant::now();
    let exec = engine.start("nodes-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(exec.state, ExecutionState::Completed);
    assert!(t0.elapsed().as_millis() >= 15, "backoff delay must sleep");
    assert_eq!(exec.steps["double"]["doubled"], 14);
    assert!(exec.steps["brief-nap"]["sleptMs"].is_number());
    assert!(exec.steps["brief-nap"]["wakeAt"].is_number());
    assert!(exec.steps["dyn-wake"]["sleptMs"].is_number());
    assert!(exec.steps["dyn-wake"]["wakeAt"].is_number());
    assert_eq!(exec.steps["flaky-branch"], serde_json::json!("recovered"));
    let keys = observed_keys.lock().clone();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1], "retry MUST reuse exact forward idempotencyKey");

    // Verify parallel branch timeout_ms fails & triggers compensation
    let p_comp = Arc::new(AtomicBool::new(false));
    let pc = Arc::clone(&p_comp);
    let pto_wf = Workflow::new("pto-wf")
        .parallel(
            "fan",
            vec![
                (
                    "ok-br".into(),
                    Arc::new(|_| Box::pin(async { Ok(serde_json::json!(1)) })),
                    StepOptions {
                        compensate: Some(Arc::new(move |_| {
                            let c = Arc::clone(&pc);
                            Box::pin(async move {
                                c.store(true, Ordering::SeqCst);
                                Ok(serde_json::json!({}))
                            })
                        })),
                        ..Default::default()
                    },
                ),
                (
                    "slow-br".into(),
                    Arc::new(|_| {
                        Box::pin(async {
                            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                            Ok(serde_json::json!(2))
                        })
                    }),
                    StepOptions {
                        timeout_ms: Some(30),
                        ..Default::default()
                    },
                ),
            ],
        )
        .seal();
    engine.register(pto_wf);
    let pto_exec = engine.start("pto-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(pto_exec.state, ExecutionState::Failed);
    assert_eq!(pto_exec.rollback_status, Some(RollbackStatus::Completed));
    assert!(p_comp.load(Ordering::SeqCst));

    // Verify retry_if stops immediately on non-retryable error
    let ri_wf = Workflow::new("retry-if-wf")
        .step(
            "strict",
            move |_| {
                let c = Arc::clone(&ria);
                Box::pin(async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Err("FATAL: invalid card".into())
                })
            },
            StepOptions {
                retry: 5,
                backoff: Some(RetryBackoff {
                    base_ms: 5,
                    max_ms: 10,
                    jitter: false,
                }),
                retry_if: Some(Arc::new(|err, _| !err.starts_with("FATAL:"))),
                ..Default::default()
            },
        )
        .seal();
    engine.register(ri_wf);
    let ri_exec = engine.start("retry-if-wf", serde_json::json!({})).await.unwrap();
    assert_eq!(ri_exec.state, ExecutionState::Failed);
    assert_eq!(retry_if_attempts.load(Ordering::SeqCst), 1);
}
