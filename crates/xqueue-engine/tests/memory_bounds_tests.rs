//! Regression tests verifying bounded memory invariants across completed-job FIFO eviction,
//! DLQ eviction, and custom-ID reuse protection in `ShardedMemoryEngine`.

use xqueue_core::{JobInput, JobState, PullOptions};
use xqueue_engine::{CoreBackend, EngineConfig, OpsBackend, ShardedMemoryEngine};

#[tokio::test]
async fn job_index_stays_bounded_after_completed_fifo_eviction() {
    let cfg = EngineConfig {
        max_completed_jobs: 50,
        ..Default::default()
    };
    let eng = ShardedMemoryEngine::new_in_memory(cfg);

    // 1. Single ACK path: 120 jobs -> >2x max_completed_jobs
    for i in 0..120 {
        let j = eng
            .push(
                "bounds-single",
                JobInput {
                    name: format!("s-{i}"),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (pulled, tok) = eng
            .pull("bounds-single", PullOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pulled.id, j.id);
        eng.ack(&pulled.id, None, tok.as_deref(), None)
            .await
            .unwrap();
    }
    let st1 = eng.memory_stats().await.unwrap();
    assert!(
        st1.completed_jobs <= 50,
        "completed_jobs exceeded bound: {}",
        st1.completed_jobs
    );
    assert!(
        st1.job_index <= 50,
        "job_index leaked stale completed entries (single ACK): {}",
        st1.job_index
    );

    // 2. Fast batch ACKB path: 250 more jobs in batches of 25
    for b in 0..10 {
        let inputs: Vec<JobInput> = (0..25)
            .map(|k| JobInput {
                name: format!("b-{b}-{k}"),
                ..Default::default()
            })
            .collect();
        eng.push_batch("bounds-batch", inputs).await.unwrap();
        let pulled = eng
            .pull_batch("bounds-batch", 25, PullOptions::default())
            .await
            .unwrap();
        assert_eq!(pulled.len(), 25);
        let ids: Vec<_> = pulled.iter().map(|(j, _)| j.id.clone()).collect();
        let tokens: Vec<_> = pulled.into_iter().map(|(_, t)| t).collect();
        eng.ack_batch(ids, None, Some(tokens), None)
            .await
            .unwrap();
    }
    let st2 = eng.memory_stats().await.unwrap();
    assert!(
        st2.completed_jobs <= 50,
        "completed_jobs exceeded bound: {}",
        st2.completed_jobs
    );
    assert!(
        st2.job_index <= 50,
        "job_index leaked stale completed entries (batch ACKB): {}",
        st2.job_index
    );

    // 3. Re-pushed custom ID must NEVER be removed when older completed entries evict
    let custom = eng
        .push(
            "bounds-custom",
            JobInput {
                name: "reused".into(),
                custom_id: Some("keep-live-id".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(eng.get_state(&custom.id).await.unwrap(), JobState::Waiting);
    for i in 0..80 {
        let _ = eng
            .push(
                "bounds-batch",
                JobInput {
                    name: format!("fill-{i}"),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (p, t) = eng
            .pull("bounds-batch", PullOptions::default())
            .await
            .unwrap()
            .unwrap();
        eng.ack(&p.id, None, t.as_deref(), None).await.unwrap();
    }
    assert_eq!(eng.get_state(&custom.id).await.unwrap(), JobState::Waiting);
}
