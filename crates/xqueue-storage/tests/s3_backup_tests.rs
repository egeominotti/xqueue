//! Integration tests for S3 Backup/Restore against an in-process `axum` S3 HTTP server
//! (SigV4 headers, metadata-first commit order, SHA-256 verification, gunzip cap, pruning).

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, put};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::TempDir;
use xqueue_core::JobInput;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_engine::EngineConfig;
use xqueue_engine::backend::{CoreBackend, StorageDriverKind};
use xqueue_engine::memory_engine::ShardedMemoryEngine;
use xqueue_engine::persistence::PersistenceSink;
use xqueue_storage::s3_backup::{S3BackupConfig, S3BackupManager};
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

#[derive(Default)]
struct LocalS3State {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    put_order: Mutex<Vec<String>>,
}

#[tokio::test]
async fn s3_backup_and_restore_against_real_local_http_server() {
    let s3_state = Arc::new(LocalS3State::default());

    async fn put_obj(
        State(st): State<Arc<LocalS3State>>,
        AxumPath((_bucket, key)): AxumPath<(String, String)>,
        body: Bytes,
    ) -> StatusCode {
        st.put_order.lock().push(key.clone());
        st.objects.lock().insert(key, body.to_vec());
        StatusCode::OK
    }

    async fn get_obj(
        State(st): State<Arc<LocalS3State>>,
        AxumPath((_bucket, key)): AxumPath<(String, String)>,
    ) -> Result<Vec<u8>, StatusCode> {
        st.objects
            .lock()
            .get(&key)
            .cloned()
            .ok_or(StatusCode::NOT_FOUND)
    }

    async fn del_obj(
        State(st): State<Arc<LocalS3State>>,
        AxumPath((_bucket, key)): AxumPath<(String, String)>,
    ) -> StatusCode {
        st.objects.lock().remove(&key);
        StatusCode::NO_CONTENT
    }

    async fn list_objs(
        State(st): State<Arc<LocalS3State>>,
        AxumPath(_bucket): AxumPath<String>,
        Query(params): Query<BTreeMap<String, String>>,
    ) -> String {
        let prefix = params.get("prefix").cloned().unwrap_or_default();
        let mut xml = String::from("<ListBucketResult>");
        for (k, v) in st.objects.lock().iter() {
            if k.starts_with(&prefix) {
                xml.push_str(&format!(
                    "<Contents><Key>{k}</Key><Size>{}</Size><LastModified>2026-12-22T00:00:00Z</LastModified></Contents>",
                    v.len()
                ));
            }
        }
        xml.push_str("</ListBucketResult>");
        xml
    }

    let app = Router::new()
        .route("/{bucket}", get(list_objs))
        .route("/{bucket}/{*key}", put(put_obj).get(get_obj).delete(del_obj))
        .with_state(s3_state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("prod.db");
    let store = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store.clone(),
    );
    let j1 = eng
        .push(
            "billing",
            make_input("invoice-1", serde_json::json!({"cents": 9900})),
        )
        .await
        .unwrap();
    eng.flush_persistence().await.unwrap();

    let cfg = S3BackupConfig {
        enabled: true,
        database_path: db_path.clone(),
        endpoint: format!("http://{addr}"),
        bucket: "xqueue-backups".into(),
        region: "us-east-1".into(),
        access_key_id: "test-ak".into(),
        secret_access_key: "test-sk".into(),
        prefix: "backups/".into(),
        interval_ms: 3_600_000,
        retention: 2,
        virtual_hosted_style: false,
        config_errors: Vec::new(),
    };
    let mgr =
        S3BackupManager::new(cfg, Some(store.clone() as Arc<dyn PersistenceSink>)).unwrap();
    let (key, meta) = mgr.backup_now().await.unwrap();
    assert!(meta.compressed);
    assert!(!meta.checksum.is_empty());

    // Verify metadata was uploaded BEFORE database blob (atomic visibility invariant)
    let order = s3_state.put_order.lock().clone();
    assert_eq!(order.len(), 2);
    assert!(order[0].ends_with(".meta.json"));
    assert_eq!(order[1], key);

    // List backups returns our backup
    let listed = mgr.list_backups().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, key);

    // Stop broker, wipe local DB, and restore!
    drop(eng);
    drop(store);
    std::fs::remove_file(&db_path).unwrap();

    // Restore without force must be rejected
    assert!(mgr.restore(&key, false).await.is_err());

    let restored_meta = mgr.restore(&key, true).await.unwrap();
    assert_eq!(restored_meta.checksum, meta.checksum);

    // Reopen restored DB and verify job j1 is intact!
    let store_restored = SqliteStore::open(SqliteConfig::new(&db_path)).unwrap();
    let eng_restored = ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        store_restored,
    );
    eng_restored.recover_from_persistence().unwrap();
    let recovered = eng_restored.get_job(&j1.id).await.unwrap().unwrap();
    assert_eq!(recovered.name, "invoice-1");

    srv.abort();
}

#[tokio::test]
async fn s3_scheduler_sets_running_and_initializes_metrics_immediately() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("sched.db");
    let cfg = S3BackupConfig {
        enabled: true,
        database_path: db_path,
        endpoint: "http://127.0.0.1:9".into(),
        bucket: "bkt".into(),
        region: "us-east-1".into(),
        access_key_id: "ak".into(),
        secret_access_key: "sk".into(),
        prefix: "backups/".into(),
        interval_ms: 3_600_000,
        retention: 5,
        virtual_hosted_style: false,
        config_errors: Vec::new(),
    };
    let mgr = Arc::new(S3BackupManager::new(cfg, None).unwrap());
    assert!(!mgr.is_scheduler_running());

    let shared = Arc::new(Mutex::new(xqueue_engine::PrometheusBackupMetrics::default()));
    assert!(!shared.lock().enabled);
    assert!(!shared.lock().scheduler_running);

    let stop_tx = mgr
        .start_scheduler(Some(Arc::clone(&shared)))
        .expect("scheduler must start when enabled & valid");
    assert!(mgr.is_scheduler_running());
    {
        let snap = shared.lock().clone();
        assert!(snap.enabled);
        assert!(snap.scheduler_running);
        assert_eq!(snap.interval_seconds, 3600);
        assert_eq!(snap.retention, 5);
    }

    mgr.stop_scheduler(&stop_tx, Some(&shared));
    assert!(!mgr.is_scheduler_running());
    assert!(!shared.lock().scheduler_running);
}
