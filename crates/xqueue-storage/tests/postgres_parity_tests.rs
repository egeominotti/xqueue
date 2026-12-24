//! PostgreSQL 17-19 oracle parity integration tests covering KeepJobs retention,
//! group pull semantics, deferredFailure, lock fencing, PUSHF validation & flow policies,
//! JobStream atomic seq & unknown-job closure, DLQ stats, and Relay parity.
//! Executed automatically when `XQUEUE_TEST_POSTGRES_URL` is configured.

use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::relay::RelayNodeInfo;
use xqueue_core::{
    AtomicFlowJobInput, GroupPullOptions, JobInput, JobState, KeepJobsPolicy, PullOptions,
    generate_job_id,
};
use xqueue_engine::backend::{CoreBackend, OpsBackend, RelayBackend};
use xqueue_storage::postgres::{PostgresConfig, PostgresEngine};

fn enc(v: serde_json::Value) -> Vec<u8> {
    encode_js_safe_value(&json_to_rmpv(&v)).expect("msgpack encode")
}

fn make_input(name: &str, payload: serde_json::Value) -> JobInput {
    JobInput {
        data_msgpack: enc(payload).into_boxed_slice(),
        name: name.to_string(),
        ..Default::default()
    }
}

#[tokio::test]
async fn postgres_oracle_parity_flows_groups_locks_streams_dlq_and_relay() {
    let Ok(pg_url) = std::env::var("XQUEUE_TEST_POSTGRES_URL") else {
        return;
    };

    let ns = format!("parity_ns_{}", xqueue_core::generate_uuid_v7_string());
    let mut cfg = PostgresConfig::new(&pg_url);
    cfg.namespace = ns;
    cfg.broker_id = "broker-parity".into();
    let eng = PostgresEngine::connect(cfg).await.unwrap();

    // 1. Missing dependsOn must reject with "Dependency job not found: <id>"
    let missing_dep = generate_job_id();
    let mut bad_dep = make_input("orphan", serde_json::json!({}));
    bad_dep.depends_on = vec![missing_dep.clone()];
    let err = eng.push("q-deps", bad_dep).await.unwrap_err().to_string();
    assert!(err.contains("Dependency job not found"), "unexpected: {err}");

    // 2. PUSHF validation rejects colon in ID and cycles
    let colon_job = AtomicFlowJobInput {
        id: "bad:id".into(),
        queue: "q-flow".into(),
        input: make_input("bad", serde_json::json!({})),
    };
    assert!(eng.push_flow(vec![colon_job]).await.is_err());

    // 3. Flow child with removeOnComplete: true still returns via GetChildrenValues
    let cid = generate_job_id();
    let pid = generate_job_id();
    let mut c_inp = make_input("child", serde_json::json!({ "__parentId": pid.to_string(), "__parentQueue": "q-flow" }));
    c_inp.parent_id = Some(pid.clone());
    c_inp.remove_on_complete = KeepJobsPolicy::Bool(true);
    let mut p_inp = make_input("parent", serde_json::json!({ "__childrenIds": [cid.to_string()] }));
    p_inp.depends_on = vec![cid.clone()];
    p_inp.children_ids = vec![cid.clone()];
    eng.push_flow(vec![
        AtomicFlowJobInput { id: cid.clone(), queue: "q-flow".into(), input: c_inp },
        AtomicFlowJobInput { id: pid.clone(), queue: "q-flow".into(), input: p_inp },
    ])
    .await
    .unwrap();
    let (pulled_c, tok_c) = eng
        .pull("q-flow", PullOptions { owner: Some("w1".into()), ..Default::default() })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pulled_c.id, cid);
    eng.ack(&cid, Some(enc(serde_json::json!({"val": 42})).into()), tok_c.as_deref(), None)
        .await
        .unwrap();
    let cv = eng.get_children_values(&pid).await.unwrap();
    assert_eq!(cv.get(&format!("q-flow:{cid}")), Some(&serde_json::json!({"val": 42})));

    // 4. Group pull affinity + deferredFailure auto-fail + lock_ttl_ms == Some(0)
    let mut df_in = make_input("deferred", serde_json::json!({}));
    df_in.deferred_failure = Some("pre-failed".into());
    df_in.group_id = Some("g-a".into());
    eng.push("q-grp", df_in).await.unwrap();
    let mut ok_in = make_input("real", serde_json::json!({}));
    ok_in.group_id = Some("g-a".into());
    let ok_job = eng.push("q-grp", ok_in).await.unwrap();
    let (got, tok) = eng
        .pull(
            "q-grp",
            PullOptions {
                owner: Some("wg".into()),
                lock_ttl_ms: Some(0),
                group: Some(GroupPullOptions {
                    affinity: Some("g-a".into()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.id, ok_job.id);
    assert!(tok.is_some());

    // 5. Fenced extend_lock rejects token=None; JobHeartbeat with token=None & duration=Some rejects
    assert!(eng.extend_lock(&ok_job.id, None, 5000).await.is_err());
    assert!(!eng.job_heartbeat(&ok_job.id, None, Some(5000)).await.unwrap());

    // 6. SubscribeJobStream on nonexistent job closes immediately with state="unknown"
    let ghost = generate_job_id();
    let (snap, rx) = eng.subscribe_job_stream(&ghost, 0).await.unwrap();
    assert!(snap.closed);
    assert_eq!(snap.state.as_deref(), Some("unknown"));
    assert!(rx.is_none());
    assert!(eng.add_log(&ghost, "hi".into(), "info".into(), None).await.is_err());

    // 7. DLQ stats initializes all 7 reasons and by_queue; Query paused returns []
    let dstats = eng.get_dlq_stats("q-grp").await.unwrap();
    assert_eq!(dstats.by_reason.len(), 7);
    assert!(dstats.by_queue.contains_key("q-grp"));
    eng.pause("q-grp").await.unwrap();
    assert!(
        eng.get_jobs("q-grp", Some(vec![JobState::Waiting]), 0, 10, true)
            .await
            .unwrap()
            .is_empty()
    );

    // 8. Relay missing node read_inbox/ack return []/0; register replaces cleanly
    assert!(eng.relay_read_inbox("rns", "missing", 0, 10).await.unwrap().is_empty());
    assert_eq!(eng.relay_ack("rns", "missing", 10).await.unwrap(), 0);
    eng.relay_register_node("rns", "n1", RelayNodeInfo::default(), 60_000, 10)
        .await
        .unwrap();
    eng.relay_add_subscription("rns", "n1", "e1", "a.b").await.unwrap();
    let replaced = eng
        .relay_register_node("rns", "n1", RelayNodeInfo::default(), 60_000, 10)
        .await
        .unwrap();
    assert_eq!(replaced.subscriptions, 0);
    assert_eq!(replaced.backlog, 0);

    // 9. Delayed job with priority > 0 promotes to 'prioritized' (not 'waiting')
    let mut del_in = make_input("delayed-prio", serde_json::json!({}));
    del_in.delay = 60_000;
    let del_job = eng.push("q-prio", del_in).await.unwrap();
    eng.change_priority(&del_job.id, 9.0, None).await.unwrap();
    eng.promote(&del_job.id).await.unwrap();
    assert_eq!(eng.get_state(&del_job.id).await.unwrap(), JobState::Prioritized);
    eng.change_priority(&del_job.id, 0.0, None).await.unwrap();
    assert_eq!(eng.get_state(&del_job.id).await.unwrap(), JobState::Waiting);

    // 10. Expired unique_key TTL clears old key cleanly instead of 23505 unique violation
    let mut u1 = make_input("u1", serde_json::json!({"v": 1}));
    u1.unique_key = Some("ttl-key".into());
    u1.dedup = Some(xqueue_core::DeduplicationPolicy {
        ttl: Some(40),
        ..Default::default()
    });
    let j_u1 = eng.push("q-dedup", u1).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert_eq!(
        eng.get_deduplication_job_id("q-dedup", "ttl-key").await.unwrap(),
        None,
        "expired unique_key must not be returned by get_deduplication_job_id"
    );
    let mut u2 = make_input("u2", serde_json::json!({"v": 2}));
    u2.unique_key = Some("ttl-key".into());
    let j_u2 = eng.push("q-dedup", u2).await.unwrap();
    assert_ne!(j_u1.id, j_u2.id, "expired unique_key must allow new job without 23505");

    // 11. retry_dlq resets payload.attempts so retried job gets full retry budget (not instant fail!)
    let mut r_in = make_input("retryable", serde_json::json!({}));
    r_in.max_attempts = 2;
    r_in.backoff = 0.0;
    let r_job = eng.push("q-retry-dlq", r_in).await.unwrap();
    for _ in 0..2 {
        let (_, tok) = eng
            .pull("q-retry-dlq", PullOptions { owner: Some("w".into()), ..Default::default() })
            .await
            .unwrap()
            .unwrap();
        eng.fail(&r_job.id, Some("boom".into()), tok.as_deref(), false, None, None, Some(0))
            .await
            .unwrap();
    }
    assert_eq!(eng.get_state(&r_job.id).await.unwrap(), JobState::Failed);
    assert_eq!(eng.retry_dlq("q-retry-dlq", Some(&r_job.id), None, None).await.unwrap(), 1);
    let (pulled_r, tok_r) = eng
        .pull("q-retry-dlq", PullOptions { owner: Some("w".into()), ..Default::default() })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pulled_r.attempts, 0, "retry_dlq must reset payload attempts to 0");
    eng.fail(&r_job.id, Some("first-retry-fail".into()), tok_r.as_deref(), false, None, None, Some(0))
        .await
        .unwrap();
    assert_ne!(
        eng.get_state(&r_job.id).await.unwrap(),
        JobState::Failed,
        "job retried from DLQ with max_attempts=2 must NOT fail terminally on first failure"
    );

    // 12. Expired queue rate_limit and group concurrency TTL expire cleanly
    eng.set_rate_limit("q-lim", 1, Some(60_000), Some(50)).await.unwrap();
    eng.set_group_concurrency("q-lim", "g1", 1, Some(0.05)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(90)).await;
    let qlims = eng.get_queue_limits("q-lim", None).await.unwrap();
    assert_eq!(qlims.rate_limit, None, "expired rate_limit must read as None");
    assert_eq!(
        eng.get_group_concurrency("q-lim", "g1").await.unwrap(),
        None,
        "expired group concurrency must read as None"
    );

    eng.shutdown().await.unwrap();
}
