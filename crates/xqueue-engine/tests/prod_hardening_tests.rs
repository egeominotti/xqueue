//! Regression tests for production-grade engine & codec invariants:
//! - PUSHF sets `has_deferred_failure`
//! - `try_pull_batch_encoded_sync` rolls back jobs & slots on `FrameTooLarge`
//! - `FastFrame` rejects negative `timeout` in `PUSH` and `PUSHB`
//! - Concurrent `PUSHF` + `clean(Completed)` + `PUSH` retirement + `ACKB` never deadlocks

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use xqueue_core::codec::{FastFrame, json_to_msgpack_bytes, try_scan_fast_frame};
use xqueue_core::error::XQueueError;
use xqueue_core::{
    AtomicFlowJobInput, CompactJobId, JobInput, JobState, KeepJobsPolicy, PullOptions,
};
use xqueue_engine::backend::{CoreBackend, OpsBackend};
use xqueue_engine::{EngineConfig, ShardedMemoryEngine};

fn make_input(name: &str, data: serde_json::Value) -> JobInput {
    JobInput {
        name: name.into(),
        data_msgpack: json_to_msgpack_bytes(&data).unwrap(),
        ..Default::default()
    }
}

fn deferred_info() -> String {
    "boom".into()
}

#[tokio::test]
async fn test_pushf_deferred_failure_sets_flag_and_skips_encoded_fast_pull() {
    let eng = ShardedMemoryEngine::new_in_memory(EngineConfig::default());
    let mut inp = make_input("parent", serde_json::json!({"k": 1}));
    inp.deferred_failure = Some(deferred_info());
    let flow = vec![AtomicFlowJobInput {
        id: CompactJobId::from_str_smart("flow-df-1"),
        queue: "df-q".into(),
        input: inp,
    }];
    eng.push_flow(flow).await.unwrap();

    let mut out = Vec::new();
    let fast = eng.try_pull_batch_encoded_sync(
        "df-q",
        1,
        PullOptions {
            timeout_ms: 0,
            ..PullOptions::default()
        },
        false,
        None,
        &mut out,
    );
    assert!(
        fast.is_none(),
        "PULLB encoded fast path must yield when a PUSHF job has deferred_failure"
    );
}

#[tokio::test]
async fn test_pull_batch_encoded_frame_too_large_rolls_back_jobs_and_slots() {
    let eng = ShardedMemoryEngine::new_in_memory(EngineConfig::default());
    let n_jobs = 18usize;
    eng.set_concurrency("big-q", n_jobs, None).await.unwrap();
    eng.set_group_concurrency("big-q", "g1", n_jobs, None)
        .await
        .unwrap();

    // 18 * 3.8 MiB = 68.4 MiB > MAX_FRAME_SIZE (64 MiB)
    let big_str = "x".repeat(3_800_000);
    for i in 0..n_jobs {
        let mut inp = make_input("big", serde_json::json!({ "blob": &big_str, "i": i }));
        inp.group_id = Some("g1".into());
        eng.push("big-q", inp).await.unwrap();
    }

    let mut out = Vec::new();
    let res = eng
        .try_pull_batch_encoded_sync(
            "big-q",
            n_jobs,
            PullOptions {
                timeout_ms: 0,
                ..PullOptions::default()
            },
            false,
            None,
            &mut out,
        )
        .expect("should execute sync");
    assert!(
        matches!(res, Err(XQueueError::FrameTooLarge { .. })),
        "expected FrameTooLarge, got {res:?}"
    );
    assert!(
        out.is_empty(),
        "output buffer must be truncated on FrameTooLarge"
    );

    let counts = eng.get_job_counts("big-q").await.unwrap();
    assert_eq!(
        counts.active, 0,
        "no jobs may remain active after FrameTooLarge rollback"
    );
    assert_eq!(
        counts.waiting, n_jobs as u64,
        "all {n_jobs} jobs must be restored to waiting"
    );

    // Verify every job can now be pulled 1-by-1 and acked cleanly (concurrency & group slots intact).
    for _ in 0..n_jobs {
        let pulled = eng
            .pull_batch(
                "big-q",
                1,
                PullOptions {
                    timeout_ms: 0,
                    ..PullOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(pulled.len(), 1);
        eng.ack(&pulled[0].0.id, None, None, None).await.unwrap();
    }
    let after = eng.get_job_counts("big-q").await.unwrap();
    assert_eq!(after.waiting, 0);
    assert_eq!(after.active, 0);
}

#[test]
fn test_fast_frame_rejects_negative_timeout() {
    let push_bytes = json_to_msgpack_bytes(&serde_json::json!({
        "cmd": "PUSH",
        "queue": "q1",
        "name": "job",
        "data": {"a": 1},
        "timeout": -500
    }))
    .unwrap();
    assert!(
        matches!(try_scan_fast_frame(&push_bytes), FastFrame::Fallback),
        "PUSH with negative timeout must fall back to full validation"
    );

    let pushb_bytes = json_to_msgpack_bytes(&serde_json::json!({
        "cmd": "PUSHB",
        "queue": "q1",
        "jobs": [{"name": "job", "data": {"a": 1}, "timeout": -10}]
    }))
    .unwrap();
    assert!(
        matches!(try_scan_fast_frame(&pushb_bytes), FastFrame::Fallback),
        "PUSHB with negative timeout must fall back to full validation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_pushf_clean_completed_and_retire_no_deadlock() {
    let eng = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let stop = Arc::new(AtomicBool::new(false));

    let e1 = Arc::clone(&eng);
    let s1 = Arc::clone(&stop);
    let t_clean = tokio::spawn(async move {
        while !s1.load(Ordering::Relaxed) {
            let _ = e1
                .clean("deadlock-q", 0, Some(JobState::Completed), Some(50))
                .await;
            tokio::task::yield_now().await;
        }
    });

    let e2 = Arc::clone(&eng);
    let s2 = Arc::clone(&stop);
    let t_push_ack = tokio::spawn(async move {
        let mut n = 0u64;
        while !s2.load(Ordering::Relaxed) {
            n += 1;
            let mut inp = make_input("w", serde_json::json!({ "n": n }));
            inp.custom_id = Some(format!("cid-{}", n % 16));
            if e2.push("deadlock-q", inp).await.is_ok()
                && let Ok(p) = e2
                    .pull_batch(
                        "deadlock-q",
                        4,
                        PullOptions {
                            timeout_ms: 0,
                            ..PullOptions::default()
                        },
                    )
                    .await
            {
                let ids: Vec<_> = p.into_iter().map(|(j, _)| j.id).collect();
                if !ids.is_empty() {
                    let rocs = vec![Some(KeepJobsPolicy::Bool(false)); ids.len()];
                    let _ = e2.ack_batch(ids, None, None, Some(rocs)).await;
                }
            }
            tokio::task::yield_now().await;
        }
    });

    let e3 = Arc::clone(&eng);
    let s3 = Arc::clone(&stop);
    let t_pushf = tokio::spawn(async move {
        let mut n = 0u64;
        while !s3.load(Ordering::Relaxed) {
            n += 1;
            let child_id = CompactJobId::from_str_smart(&format!("f-c-{n}"));
            let parent_id = CompactJobId::from_str_smart(&format!("f-p-{n}"));
            let mut c_inp = make_input("c", serde_json::json!({}));
            c_inp.parent_id = Some(parent_id.clone());
            let mut p_inp = make_input("p", serde_json::json!({}));
            p_inp.children_ids = vec![child_id.clone()];
            p_inp.depends_on = vec![child_id.clone()];
            let _ = e3
                .push_flow(vec![
                    AtomicFlowJobInput {
                        id: child_id,
                        queue: "deadlock-q".into(),
                        input: c_inp,
                    },
                    AtomicFlowJobInput {
                        id: parent_id,
                        queue: "deadlock-q-2".into(),
                        input: p_inp,
                    },
                ])
                .await;
            tokio::task::yield_now().await;
        }
    });

    let e4 = Arc::clone(&eng);
    let s4 = Arc::clone(&stop);
    let t_custom_oblit = tokio::spawn(async move {
        let mut n = 0u64;
        while !s4.load(Ordering::Relaxed) {
            n += 1;
            let _ = e4.get_job_by_custom_id(&format!("cid-{}", n % 16)).await;
            let _ = e4.obliterate("oblit-q", true, None).await;
            tokio::task::yield_now().await;
        }
    });

    let deadline = Instant::now() + Duration::from_millis(600);
    while Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    stop.store(true, Ordering::Release);

    tokio::time::timeout(Duration::from_secs(3), async {
        t_clean.await.unwrap();
        t_push_ack.await.unwrap();
        t_pushf.await.unwrap();
        t_custom_oblit.await.unwrap();
    })
    .await
    .expect("concurrent clean/PUSH/PUSHF/ACKB/obliterate/customId deadlocked!");
}
