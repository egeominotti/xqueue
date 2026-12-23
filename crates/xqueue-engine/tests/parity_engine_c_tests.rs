use std::sync::Arc;
use xqueue_core::codec::json_to_msgpack_bytes;
use xqueue_core::{
    AtomicFlowJobInput, CronJob, GroupPullOptions, JobInput, KeepJobsPolicy, PullOptions,
    generate_job_id, now_ms,
};
use xqueue_engine::cron::{compute_initial_cron_run, compute_next_cron_run_after};
use xqueue_engine::{CoreBackend, EngineConfig, OpsBackend, ShardedMemoryEngine};

#[tokio::test]
async fn pull_affinity_locks_ack_null_vs_undefined_and_children_values() {
    let eng = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    eng.push("pq", JobInput { name: "g1".into(), group_id: Some("ga".into()), ..Default::default() }).await.unwrap();
    eng.push("pq", JobInput { name: "g2".into(), group_id: Some("gb".into()), ..Default::default() }).await.unwrap();
    eng.push("pq", JobInput { name: "plain".into(), ..Default::default() }).await.unwrap();

    // `affinity_ungrouped` pulls ONLY ungrouped
    let only_plain = eng
        .pull_batch(
            "pq",
            5,
            PullOptions {
                group: Some(GroupPullOptions { affinity_ungrouped: true, ..Default::default() }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(only_plain.len(), 1);
    assert_eq!(only_plain[0].0.name, "plain");

    // `PULLB` without `group.batch` pulls across BOTH groups (no false affinity lock!)
    let both = eng.pull_batch("pq", 5, PullOptions::default()).await.unwrap();
    assert_eq!(both.len(), 2);

    // Locks: extend_lock rejects token: None; heartbeat with token: None or duration: 0 does not renew TTL
    let j = eng.push("lq", JobInput::default()).await.unwrap();
    let (_, tok) = eng
        .pull("lq", PullOptions { owner: Some("w".into()), lock_ttl_ms: Some(5000), ..Default::default() })
        .await
        .unwrap()
        .unwrap();
    assert!(eng.extend_lock(&j.id, None, 10_000).await.is_err());
    assert!(eng.extend_lock(&j.id, tok.as_deref(), 10_000).await.is_ok());
    assert!(!eng.job_heartbeat(&j.id, None, Some(10_000)).await.unwrap());
    assert!(eng.job_heartbeat(&j.id, None, None).await.unwrap());
    assert!(eng.job_heartbeat(&j.id, tok.as_deref(), Some(0)).await.unwrap());

    // ACK undefined (None) vs explicit null (Some([0xc0])) on removeOnComplete: true
    let ju = eng.push("aq", JobInput { remove_on_complete: KeepJobsPolicy::Bool(true), ..Default::default() }).await.unwrap();
    let (_, tu) = eng.pull("aq", PullOptions { owner: Some("w".into()), ..Default::default() }).await.unwrap().unwrap();
    eng.ack(&ju.id, None, tu.as_deref(), None).await.unwrap();
    assert_eq!(eng.wait_job(&ju.id, 100).await.unwrap(), (true, None));

    let jn = eng.push("aq", JobInput { remove_on_complete: KeepJobsPolicy::Bool(true), ..Default::default() }).await.unwrap();
    let (_, tn) = eng.pull("aq", PullOptions { owner: Some("w".into()), ..Default::default() }).await.unwrap().unwrap();
    eng.ack(&jn.id, Some(vec![0xc0].into_boxed_slice()), tn.as_deref(), None).await.unwrap();
    assert_eq!(eng.wait_job(&jn.id, 100).await.unwrap(), (true, Some(vec![0xc0].into_boxed_slice())));

    // GetChildrenValues retains child result even when child had removeOnComplete: true
    let pid = generate_job_id();
    let cid = generate_job_id();
    eng.push_flow(vec![
        AtomicFlowJobInput {
            id: pid.clone(),
            queue: "cvq".into(),
            input: JobInput {
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__childrenIds": [cid.to_string()] })).unwrap(),
                depends_on: vec![cid.clone()],
                children_ids: vec![cid.clone()],
                ..Default::default()
            },
        },
        AtomicFlowJobInput {
            id: cid.clone(),
            queue: "cvq".into(),
            input: JobInput {
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__parentId": pid.to_string(), "__parentQueue": "cvq" })).unwrap(),
                parent_id: Some(pid.clone()),
                remove_on_complete: KeepJobsPolicy::Bool(true),
                ..Default::default()
            },
        },
    ])
    .await
    .unwrap();
    let (_, ct) = eng.pull("cvq", PullOptions { owner: Some("w".into()), ..Default::default() }).await.unwrap().unwrap();
    let cv = json_to_msgpack_bytes(&serde_json::json!({"val": 99})).unwrap();
    eng.ack(&cid, Some(cv), ct.as_deref(), None).await.unwrap();
    let vals = eng.get_children_values(&pid).await.unwrap();
    assert_eq!(vals.get(&format!("cvq:{cid}")), Some(&serde_json::json!({"val": 99})));
}

#[tokio::test]
async fn stream_2mib_cap_dynamic_truncated_uptime_ms_and_cron_window() {
    let eng = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    let st = eng.stats().await.unwrap();
    assert!(st.uptime >= 20, "stats.uptime must be in milliseconds, got {}", st.uptime);

    // JobStream 2 MiB byte cap + dynamic `truncated` flag
    let j = eng.push("bigst", JobInput::default()).await.unwrap();
    let (_, tok) = eng.pull("bigst", PullOptions { owner: Some("w".into()), ..Default::default() }).await.unwrap().unwrap();
    let chunk_50k = serde_json::json!("a".repeat(50_000));
    for _ in 0..50 {
        // 50 * 50KB = 2.5MB > 2MiB cap -> oldest chunks evicted!
        eng.stream_chunk(&j.id, chunk_50k.clone(), "chunk".into(), tok.as_deref()).await.unwrap();
    }
    let from_zero = eng.get_job_stream(&j.id, 0, 1024).await.unwrap();
    assert!(from_zero.truncated, "reading from seq 0 after eviction must report truncated=true");
    let first_seq = from_zero.chunks[0].seq;
    assert!(first_seq > 1);
    let from_surviving = eng.get_job_stream(&j.id, first_seq - 1, 1024).await.unwrap();
    assert!(!from_surviving.truncated, "reading from first_seq - 1 must report truncated=false");

    // Cron startDate + repeatEvery fires AT startDate, and subsequent ticks advance from prior next_run (no drift)
    let now = now_ms();
    let start = now + 10_000;
    let cron = CronJob {
        name: "windowed".into(),
        job_name: "j".into(),
        queue: "cq".into(),
        data_msgpack: vec![0xc0].into_boxed_slice(),
        schedule: None,
        repeat_every: Some(5_000),
        priority: 0.0,
        timezone: None,
        next_run: 0,
        executions: 0,
        max_limit: None,
        unique_key: None,
        dedup: None,
        skip_missed_on_restart: true,
        skip_if_no_worker: false,
        prevent_overlap: true,
        job_options: None,
        start_date: Some(start),
        end_date: None,
        scheduler_key: None,
    };
    let first = compute_initial_cron_run(&cron, now, false, true).unwrap();
    assert_eq!(first, start, "startDate + repeatEvery first fire must be AT startDate");
    // Even if tick fires 250ms late, next run advances from `first` (not `first + 250`)!
    let second = compute_next_cron_run_after(&cron, first + 250, first).unwrap();
    assert_eq!(second, first + 5_000, "repeatEvery must advance from scheduled_run without drift");
}
