//! Wave 5 regression tests for batched SQLite WAL completion (`mark_completed_batch`,
//! `record_metric_bucket_n`, `prepare_cached`), `ACKB` with `results` + `removeOnComplete`,
//! flow `GetChildrenValues`, and post-restart SQLite recovery fidelity.

use rusqlite::Connection;
use tempfile::TempDir;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::{
    AtomicFlowJobInput, JobInput, JobState, KeepJobsPolicy, PullOptions, generate_job_id,
};
use xqueue_engine::EngineConfig;
use xqueue_engine::backend::{CoreBackend, StorageDriverKind};
use xqueue_engine::memory_engine::ShardedMemoryEngine;
use xqueue_engine::persistence::PersistenceSink;
use xqueue_storage::sqlite::{SqliteConfig, SqliteStore};

fn enc(v: serde_json::Value) -> Box<[u8]> {
    encode_js_safe_value(&json_to_rmpv(&v))
        .expect("msgpack encode")
        .into_boxed_slice()
}

fn make_input(name: &str, payload: serde_json::Value, remove_on_complete: bool) -> JobInput {
    JobInput {
        data_msgpack: enc(payload),
        name: name.to_string(),
        remove_on_complete: if remove_on_complete {
            KeepJobsPolicy::Bool(true)
        } else {
            KeepJobsPolicy::default()
        },
        ..Default::default()
    }
}

#[tokio::test]
async fn sqlite_ack_batch_fast_persists_results_deletes_ephemeral_and_batches_metrics() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("wave5-ackb.db");

    let store = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store.clone(),
    );

    // 1. Push 10 kept jobs + 4 removeOnComplete jobs into "batch-q"
    let mut inputs = Vec::new();
    for i in 0..10 {
        inputs.push(make_input("kept", serde_json::json!({"i": i}), false));
    }
    for i in 10..14 {
        inputs.push(make_input("ephemeral", serde_json::json!({"i": i}), true));
    }
    let pushed_ids = eng.push_batch("batch-q", inputs).await.unwrap();
    assert_eq!(pushed_ids.len(), 14);

    // Pull all 14 with tokens and ACK via the synchronous fast ACKB path (including results + 1 unknown id)
    let pulled_pairs = eng
        .pull_batch(
            "batch-q",
            14,
            PullOptions {
                owner: Some("w-sql".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(pulled_pairs.len(), 14);
    let pulled: Vec<_> = pulled_pairs.iter().map(|(j, _)| j.clone()).collect();
    let tokens: Vec<_> = pulled_pairs.iter().map(|(_, t)| t.clone()).collect();

    let r_obj = enc(serde_json::json!({"ok": true, "v": 77}));
    let r_null = [0xc0u8];
    let ack_ids: Vec<_> = pulled.iter().map(|j| j.id.clone()).collect();
    let tok_refs: Vec<Option<&str>> = tokens.iter().map(|t| t.as_deref()).collect();
    let mut res_refs: Vec<Option<&[u8]>> = Vec::with_capacity(14);
    for idx in 0..14 {
        match idx % 3 {
            0 => res_refs.push(Some(&r_obj)),
            1 => res_refs.push(Some(&r_null)),
            _ => res_refs.push(None),
        }
    }

    let outcome = eng
        .try_ack_batch_plain_sync(ack_ids, Some(&tok_refs), Some(&res_refs))
        .expect("sqlite engine supports sync ack_batch_plain")
        .unwrap();
    assert!(outcome.ignored_ids.is_empty());

    // Prefix-commit-on-error: unknown job ID returns Err(JobNotInState)
    let bogus = generate_job_id();
    let err = eng
        .try_ack_batch_plain_sync(vec![bogus], Some(&[None]), None)
        .unwrap()
        .unwrap_err();
    assert!(err.to_string().contains("not active"));

    // Check pre-restart results & states (including removeOnComplete jobs!)
    for (idx, j) in pulled.iter().enumerate() {
        let got = eng
            .get_result(&j.id)
            .await
            .unwrap()
            .map(|b| msgpack_bytes_to_json(&b));
        match idx % 3 {
            0 => assert_eq!(got, Some(serde_json::json!({"ok": true, "v": 77}))),
            1 => assert_eq!(got, Some(serde_json::Value::Null)),
            _ => assert_eq!(got, None),
        }
        let st = eng.get_state(&j.id).await.unwrap();
        if j.name == "ephemeral" {
            assert_eq!(st, JobState::Unknown);
        } else {
            assert_eq!(st, JobState::Completed);
        }
    }

    // 2. Flow child ACKB with result -> parent promoted & GetChildrenValues returns child result
    let child_id = generate_job_id();
    let parent_id = generate_job_id();
    let mut p_in = make_input(
        "parent",
        serde_json::json!({ "__childrenIds": [child_id.to_string_owned()] }),
        false,
    );
    p_in.depends_on = vec![child_id.clone()];
    p_in.children_ids = vec![child_id.clone()];
    let mut c_in = make_input(
        "child",
        serde_json::json!({ "__parentId": parent_id.to_string_owned(), "__parentQueue": "flow-sql" }),
        true,
    );
    c_in.parent_id = Some(parent_id.clone());
    eng.push_flow(vec![
        AtomicFlowJobInput { id: child_id.clone(), queue: "flow-sql".into(), input: c_in },
        AtomicFlowJobInput { id: parent_id.clone(), queue: "flow-sql".into(), input: p_in },
    ])
    .await
    .unwrap();
    let fpairs = eng
        .pull_batch("flow-sql", 1, PullOptions { owner: Some("wf".into()), ..Default::default() })
        .await
        .unwrap();
    assert_eq!(fpairs[0].0.id, child_id);
    let child_res = enc(serde_json::json!({"sum": 42}));
    eng.try_ack_batch_plain_sync(
        vec![child_id.clone()],
        Some(&[fpairs[0].1.as_deref()]),
        Some(&[Some(&child_res[..])]),
    )
    .unwrap()
    .unwrap();
    assert_eq!(eng.get_state(&parent_id).await.unwrap(), JobState::Waiting);
    let children_vals = eng.get_children_values(&parent_id).await.unwrap();
    assert_eq!(
        children_vals.get(&format!("flow-sql:{}", child_id.to_string_owned())),
        Some(&serde_json::json!({"sum": 42}))
    );

    // 3. Flush, reopen SQLite, verify batched metric buckets + persisted completed results + deletions
    eng.flush_persistence().await.unwrap();
    drop(eng);
    drop(store);

    let raw = Connection::open(&db_path).unwrap();
    let total_completed: i64 = raw
        .query_row(
            "SELECT total_count FROM queue_metrics_meta WHERE queue = 'batch-q' AND type = 'completed'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(total_completed, 14);
    let bucket_sum: i64 = raw
        .query_row(
            "SELECT SUM(count) FROM queue_metric_buckets WHERE queue = 'batch-q' AND type = 'completed'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(bucket_sum, 14);
    drop(raw);

    let store2 = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    for j in &pulled {
        let loaded = store2.load_job(&j.id).unwrap();
        if j.name == "ephemeral" {
            assert!(loaded.is_none(), "removeOnComplete job should be deleted in SQLite");
        } else {
            let row = loaded.expect("kept completed job must exist in SQLite");
            assert_eq!(row.state, Some(JobState::Completed));
        }
    }
    let eng2 = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store2,
    );
    eng2.recover_from_persistence().unwrap();
    for (idx, j) in pulled.iter().enumerate() {
        if j.name == "kept" {
            assert_eq!(eng2.get_state(&j.id).await.unwrap(), JobState::Completed);
            if idx % 3 == 0 {
                let got = eng2
                    .get_result(&j.id)
                    .await
                    .unwrap()
                    .map(|b| msgpack_bytes_to_json(&b));
                assert_eq!(got, Some(serde_json::json!({"ok": true, "v": 77})));
            }
        }
    }
}
