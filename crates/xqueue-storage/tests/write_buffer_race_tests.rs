//! Regression tests for SQLite `WriteBuffer` linearizability, error propagation,
//! `ack` / `ack_batch` persistence-error rollback, and recovery `has_deferred_failure`.

use std::sync::Arc;
use xqueue_core::codec::json_to_msgpack_bytes;
use xqueue_core::{CompactJobId, Job, JobInput, JobState, PullOptions, now_ms};
use xqueue_engine::backend::{CoreBackend, StorageDriverKind};
use xqueue_engine::persistence::PersistenceSink;
use xqueue_engine::{EngineConfig, ShardedMemoryEngine};
use xqueue_storage::sqlite::{SqliteConfig, SqliteStore};

fn make_input(name: &str, data: serde_json::Value) -> JobInput {
    JobInput {
        name: name.into(),
        data_msgpack: json_to_msgpack_bytes(&data).unwrap(),
        ..Default::default()
    }
}

fn make_job(id: &str, queue: &str) -> Job {
    let now = now_ms();
    let interner = xqueue_core::SymbolInterner::new();
    let qid = interner.intern_queue(queue);
    let rec = xqueue_core::JobRecord::from_input(
        CompactJobId::from_str_smart(id),
        qid,
        make_input("work", serde_json::json!({ "id": id })),
        now,
        &interner,
    );
    let mut job = rec.to_job_view(&interner);
    job.state = Some(JobState::Waiting);
    job
}

#[test]
fn test_sqlite_write_buffer_ack_and_delete_never_resurrect_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("wb_race.db");

    let mut cfg = SqliteConfig::new(&db_path);
    cfg.write_buffer_size = 4;
    cfg.write_buffer_flush_ms = 1;
    let store = SqliteStore::open(cfg).unwrap();

    let total = 200usize;
    let store_writer = Arc::clone(&store);
    let writer = std::thread::spawn(move || {
        for i in 0..total {
            let id = format!("wb-job-{i}");
            let job = make_job(&id, "wb-q");
            store_writer.insert_job(&job, false, None).unwrap();
            if i % 2 == 0 {
                store_writer
                    .mark_completed(&job.id, "wb-q", now_ms(), None, false, false)
                    .unwrap();
            } else {
                store_writer.delete_job(&job.id, None).unwrap();
            }
        }
    });
    writer.join().unwrap();
    store.close().unwrap();

    let reopened = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let snap = reopened.load_recovery_snapshot(10_000).unwrap();
    assert!(
        snap.pending_jobs.is_empty(),
        "completed/deleted jobs resurrected as pending after restart: {:?}",
        snap.pending_jobs
            .iter()
            .map(|j| j.id.to_string_owned())
            .collect::<Vec<_>>()
    );
    assert!(snap.active_jobs.is_empty());
    assert_eq!(snap.completed_ids.len(), total / 2);
}

#[test]
fn test_sqlite_flush_buffer_now_propagates_error_and_preserves_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("wb_err.db");

    let mut cfg = SqliteConfig::new(&db_path);
    cfg.write_buffer_size = 1000;
    cfg.write_buffer_flush_ms = 60_000;
    let store = SqliteStore::open(cfg).unwrap();

    let buffered = make_job("buf-job-1", "q-err");
    store.insert_job(&buffered, false, None).unwrap();

    let raw = rusqlite::Connection::open(&db_path).unwrap();
    raw.execute_batch("ALTER TABLE jobs RENAME TO jobs_tmp;")
        .unwrap();

    let err = store.mark_completed(&buffered.id, "q-err", now_ms(), None, false, false);
    assert!(
        err.is_err(),
        "mark_completed must propagate flush_buffer_now error instead of silently ignoring it"
    );

    raw.execute_batch("ALTER TABLE jobs_tmp RENAME TO jobs;")
        .unwrap();
    store.flush().unwrap();
    let loaded = store.load_job(&buffered.id).unwrap();
    assert!(
        loaded.is_some(),
        "buffered job was silently dropped when flush_buffer_now failed"
    );
}

#[tokio::test]
async fn test_ack_and_ack_batch_restore_active_job_on_sqlite_error() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("ack_err.db");
    let store = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store,
    );

    let mut i1 = make_input("j1", serde_json::json!({}));
    i1.durable = true;
    let mut i2 = make_input("j2", serde_json::json!({}));
    i2.durable = true;
    let j1 = eng.push("ack-err-q", i1).await.unwrap();
    let j2 = eng.push("ack-err-q", i2).await.unwrap();

    let pulled = eng
        .pull_batch(
            "ack-err-q",
            2,
            PullOptions {
                timeout_ms: 0,
                ..PullOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(pulled.len(), 2);

    let raw = rusqlite::Connection::open(&db_path).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER fail_ack_upd BEFORE UPDATE ON jobs
         BEGIN SELECT RAISE(ABORT, 'simulated_disk_error'); END;",
    )
    .unwrap();

    assert!(eng.ack(&j1.id, None, None, None).await.is_err());
    assert_eq!(
        eng.get_state(&j1.id).await.unwrap(),
        JobState::Active,
        "single ack error must restore job to active"
    );

    assert!(
        eng.ack_batch(vec![j2.id.clone()], None, None, None)
            .await
            .is_err()
    );
    assert_eq!(
        eng.get_state(&j2.id).await.unwrap(),
        JobState::Active,
        "batch ack error must restore job to active"
    );

    raw.execute_batch("DROP TRIGGER fail_ack_upd;").unwrap();
    eng.ack(&j1.id, None, None, None).await.unwrap();
    eng.ack_batch(vec![j2.id.clone()], None, None, None)
        .await
        .unwrap();
    assert_eq!(eng.get_state(&j1.id).await.unwrap(), JobState::Completed);
    assert_eq!(eng.get_state(&j2.id).await.unwrap(), JobState::Completed);
}

#[tokio::test]
async fn test_recovery_deferred_failure_sets_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("df_recover.db");

    {
        let store = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
        let eng = ShardedMemoryEngine::with_persistence(
            EngineConfig::default(),
            StorageDriverKind::Sqlite,
            store.clone(),
        );
        let mut inp = make_input("parent", serde_json::json!({"v": 1}));
        inp.durable = true;
        inp.deferred_failure = Some("boom".into());
        eng.push("df-rec-q", inp).await.unwrap();
        store.close().unwrap();
    }

    let store2 = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng2 = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store2,
    );
    eng2.recover_from_persistence().unwrap();

    let mut out = Vec::new();
    let fast = eng2.try_pull_batch_encoded_sync(
        "df-rec-q",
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
        "PULLB encoded fast path must yield after recovering a job with deferred_failure"
    );
}

#[tokio::test]
async fn test_sqlite_relay_inbox_trims_overflow_rows_on_disk() {
    use xqueue_core::relay::RelayNodeInfo;
    use xqueue_engine::backend::RelayBackend;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("relay_trim.db");
    let store = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store.clone(),
    );
    eng.relay_register_node("ns1", "n1", RelayNodeInfo::default(), 60_000, 5)
        .await
        .unwrap();
    eng.relay_add_subscription("ns1", "n1", "ep1", "ev.*")
        .await
        .unwrap();
    for i in 0..25 {
        eng.relay_publish("ns1", "ev.tick", format!("m-{i}"), 0, None)
            .await
            .unwrap();
    }
    store.close().unwrap();

    let raw = rusqlite::Connection::open(&db_path).unwrap();
    let cnt: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM relay_inbox WHERE namespace = 'ns1' AND node_id = 'n1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cnt, 5, "SQLite relay_inbox must trim overflow rows to inbox_max_length=5");
}
