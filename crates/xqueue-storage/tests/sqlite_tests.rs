//! Integration tests for SQLite WAL schema v41 persistence, buffered + durable writes,
//! atomic PUSHF DAGs, 5-phase crash recovery, DLQ persistence, and Relay persistence.

use tempfile::TempDir;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::relay::RelayNodeInfo;
use xqueue_core::{
    AtomicFlowJobInput, BackoffConfig, CronBackoff, CronJob, CronJobOptions, JobInput, JobState,
    KeepJobsPolicy, PullOptions, generate_job_id,
};
use xqueue_engine::EngineConfig;
use xqueue_engine::backend::{CoreBackend, OpsBackend, RelayBackend, StorageDriverKind};
use xqueue_engine::memory_engine::ShardedMemoryEngine;
use xqueue_engine::persistence::PersistenceSink;
use xqueue_storage::sqlite::{SqliteConfig, SqliteStore};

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
async fn sqlite_wal_buffered_durable_pushf_and_crash_recovery() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("xqueue-test.db");

    // 1. Boot engine with real SQLite WAL store
    let store = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store.clone(),
    );

    // Push buffered job + durable job + active job (to test crash stall-recovery)
    let j_wait = eng
        .push("orders", make_input("buffered", serde_json::json!({"n": 1})))
        .await
        .unwrap();

    let mut durable_in = make_input("durable", serde_json::json!({"n": 2}));
    durable_in.durable = true;
    durable_in.priority = 10.0;
    let j_dur = eng.push("orders", durable_in).await.unwrap();

    let mut active_in = make_input("in-flight", serde_json::json!({"n": 3}));
    active_in.durable = true;
    active_in.max_attempts = 3;
    let j_act = eng.push("workers", active_in).await.unwrap();
    let Some((pulled, tok)) = eng
        .pull(
            "workers",
            PullOptions {
                owner: Some("w1".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected active job");
    };
    assert_eq!(pulled.id, j_act.id);
    assert!(tok.is_some());

    // Atomic PUSHF DAG (child -> parent)
    let child_id = generate_job_id();
    let parent_id = generate_job_id();
    let child_in = AtomicFlowJobInput {
        id: child_id.clone(),
        queue: "flow-q".into(),
        input: make_input("child", serde_json::json!({"role": "child"})),
    };
    let mut p_inp = make_input("parent", serde_json::json!({"role": "parent"}));
    p_inp.depends_on = vec![child_id.clone()];
    let parent_in = AtomicFlowJobInput {
        id: parent_id.clone(),
        queue: "flow-q".into(),
        input: p_inp,
    };
    let flow_jobs = eng.push_flow(vec![child_in, parent_in]).await.unwrap();
    assert_eq!(flow_jobs.len(), 2);

    // Register a Relay node, subscription, and retained publish
    eng.relay_register_node("default", "node-a", RelayNodeInfo::default(), 60_000, 100)
        .await
        .unwrap();
    eng.relay_add_subscription("default", "node-a", "ep1", "events.>")
        .await
        .unwrap();
    eng.relay_publish(
        "default",
        "events.order.paid",
        r#"{"ok":true}"#.into(),
        60_000,
        None,
    )
    .await
    .unwrap();

    // Flush WriteBuffer & drop first engine simulating broker shutdown / crash while j_act is active
    eng.flush_persistence().await.unwrap();
    drop(eng);
    drop(store);

    // 2. Reopen SQLite & run 5-phase crash recovery into a fresh ShardedMemoryEngine!
    let store2 = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng2 = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store2.clone(),
    );
    eng2.recover_from_persistence().unwrap();

    // Buffered + durable jobs recovered
    assert!(eng2.get_job(&j_wait.id).await.unwrap().is_some());
    assert!(eng2.get_job(&j_dur.id).await.unwrap().is_some());

    // Active job recovered with exponential backoff (Delayed) & attempts incremented (matches bunqueue active.ts)!
    let rec_act = eng2.get_job(&j_act.id).await.unwrap().unwrap();
    assert_eq!(rec_act.state, Some(JobState::Delayed));
    assert!(rec_act.attempts >= 1);

    // Atomic flow parent still waiting on child; acking child promotes parent
    assert_eq!(
        eng2.get_state(&parent_id).await.unwrap(),
        JobState::WaitingChildren
    );
    let Some((pulled_child, _)) = eng2.pull("flow-q", PullOptions::default()).await.unwrap() else {
        panic!("expected child job");
    };
    assert_eq!(pulled_child.id, child_id);
    eng2.ack(&child_id, None, None, None).await.unwrap();
    assert_eq!(eng2.get_state(&parent_id).await.unwrap(), JobState::Waiting);

    // Relay retained message & inbox survived crash recovery
    let inbox = eng2
        .relay_read_inbox("default", "node-a", 0, 10)
        .await
        .unwrap();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].topic, "events.order.paid");
    let retained = eng2.relay_get_retained("default", 0, -1).await.unwrap();
    assert_eq!(retained.len(), 1);

    // Also test DLQ persistence across restart
    let mut fail_in = make_input("will-dlq", serde_json::json!({}));
    fail_in.max_attempts = 1;
    let j_fail = eng2.push("dlq-q", fail_in).await.unwrap();
    let Some((pf, _)) = eng2.pull("dlq-q", PullOptions::default()).await.unwrap() else {
        panic!("expected dlq job");
    };
    assert_eq!(pf.id, j_fail.id);
    eng2.fail(&j_fail.id, Some("boom".into()), None, false, None, None, None)
        .await
        .unwrap();
    eng2.flush_persistence().await.unwrap();
    drop(eng2);
    drop(store2);

    let store3 = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng3 = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store3,
    );
    eng3.recover_from_persistence().unwrap();
    let dlq = eng3.get_dlq("dlq-q", None, None).await.unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].job.id, j_fail.id);
}

#[tokio::test]
async fn sqlite_persists_keep_jobs_policy_active_fields_dedup_next_and_cron_backoff() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("parity-test.db");

    let store = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store.clone(),
    );

    // 1. Job with rich KeepJobsPolicy::Rule & Count
    let mut keep_in = make_input("keep-rule", serde_json::json!({"ok": 1}));
    keep_in.durable = true;
    keep_in.remove_on_complete = KeepJobsPolicy::Rule {
        age: Some(3600.0),
        count: Some(25),
        limit: Some(500),
    };
    keep_in.remove_on_fail = KeepJobsPolicy::Count(10);
    let j_keep = eng.push("policy-q", keep_in).await.unwrap();

    // 2. Pull job with worker_name so processed_by & attempts_started persist in extended_options
    let Some((pulled, _)) = eng
        .pull(
            "policy-q",
            PullOptions {
                owner: Some("owner-1".into()),
                worker_name: Some("worker-alpha".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected pulled job");
    };
    assert_eq!(pulled.id, j_keep.id);

    // 3. Direct upsert with deduplication_next_job to verify ExtendedOptionsBlob round-trip
    let next_id = generate_job_id();
    let mut j_dedup = eng
        .push("dedup-q", make_input("dedup-job", serde_json::json!({})))
        .await
        .unwrap();
    j_dedup.deduplication_next_job = Some(next_id.clone());
    store.update_job_full(&j_dedup, JobState::Waiting).unwrap();

    // 4. Cron with CronBackoff::Config & CronBackoff::FixedMs
    let cron_cfg = CronJob {
        name: "cron-exp".into(),
        job_name: "tick".into(),
        queue: "cron-q".into(),
        data_msgpack: enc(serde_json::json!({"k": "v"})).into_boxed_slice(),
        schedule: None,
        repeat_every: Some(60_000),
        priority: 1.0,
        timezone: None,
        next_run: 0,
        executions: 0,
        max_limit: Some(5),
        unique_key: None,
        dedup: None,
        skip_missed_on_restart: false,
        skip_if_no_worker: false,
        prevent_overlap: false,
        job_options: Some(CronJobOptions {
            backoff: Some(CronBackoff::Config(BackoffConfig::exponential(2500.0))),
            ..Default::default()
        }),
        start_date: None,
        end_date: None,
        scheduler_key: None,
    };
    eng.add_cron(cron_cfg, false).await.unwrap();
    eng.flush_persistence().await.unwrap();
    drop(eng);
    drop(store);

    // Reopen raw store & verify exact persisted row fidelity before recovery mutates active state
    let store2 = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let loaded_keep = store2.load_job(&j_keep.id).unwrap().unwrap();
    assert_eq!(
        loaded_keep.remove_on_complete,
        KeepJobsPolicy::Rule {
            age: Some(3600.0),
            count: Some(25),
            limit: Some(500),
        }
    );
    assert_eq!(loaded_keep.remove_on_fail, KeepJobsPolicy::Count(10));
    assert_eq!(loaded_keep.processed_by.as_deref(), Some("worker-alpha"));
    assert_eq!(loaded_keep.attempts_started, Some(1));

    let loaded_dedup = store2.load_job(&j_dedup.id).unwrap().unwrap();
    assert_eq!(loaded_dedup.deduplication_next_job, Some(next_id));

    let snap = store2.load_recovery_snapshot(100).unwrap();
    assert_eq!(snap.crons.len(), 1);
    assert_eq!(
        snap.crons[0].job_options.as_ref().and_then(|o| o.backoff.clone()),
        Some(CronBackoff::Config(BackoffConfig::exponential(2500.0)))
    );
}
