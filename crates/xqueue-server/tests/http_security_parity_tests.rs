//! Regression tests for HTTP/1.1 fast-path security, framing, bulk-push, pull-batch,
//! and internal error redaction parity.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use xqueue_server::boot_server;
use xqueue_server::config::{ServerConfig, StorageDriverChoice};

async fn raw_http_exchange(addr: std::net::SocketAddr, req: &[u8]) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req).await.unwrap();
    s.flush().await.unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf).into_owned()
}

#[tokio::test]
async fn test_http_fast_429_exact_content_length_and_keepalive() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        rate_limit_max_requests: 1,
        rate_limit_window_ms: 60_000,
        ..ServerConfig::default()
    };
    let srv = boot_server(cfg, false).await.unwrap();
    let addr = srv.http_addr.unwrap();

    let body = b"{\"name\":\"t\",\"data\":{\"x\":1}}";
    let req1 = format!(
        "POST /queues/rlq/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        std::str::from_utf8(body).unwrap()
    );
    let req2 = format!(
        "POST /queues/rlq/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        std::str::from_utf8(body).unwrap()
    );
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req1.as_bytes()).await.unwrap();
    s.write_all(req2.as_bytes()).await.unwrap();
    s.flush().await.unwrap();

    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw);
    let idx = text.find("HTTP/1.1 429").expect("expected 429 response");
    let resp429 = &text[idx..];
    let (hdrs, resp_body) = resp429.split_once("\r\n\r\n").unwrap();
    let cl: usize = hdrs
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .expect("missing content-length");
    assert_eq!(
        cl,
        resp_body.len(),
        "429 Content-Length ({cl}) must match exact body length ({})",
        resp_body.len()
    );
    srv.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_http_bulk_push_preserves_rich_fields_and_pull_batch_requires_count() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        rate_limit_window_ms: 0,
        ..ServerConfig::default()
    };
    let srv = boot_server(cfg, false).await.unwrap();
    let base = format!("http://{}", srv.http_addr.unwrap());
    let client = reqwest::Client::new();

    // 1. Bulk push with customId (without groupId) must NOT discard customId!
    let r = client
        .post(format!("{base}/queues/bulk-rich/jobs/bulk"))
        .json(&serde_json::json!({
            "jobs": [
                { "name": "a", "data": {"v": 1}, "customId": "my-custom-id-1" },
                { "name": "b", "data": {"v": 2}, "customId": "my-custom-id-2", "groupId": "grp-1" }
            ]
        }))
        .send()
        .await
        .unwrap();
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["ok"], true, "bulk push failed: {v}");
    assert_eq!(
        v["ids"][0], "my-custom-id-1",
        "bulk fast path discarded customId: {v}"
    );
    assert_eq!(
        v["ids"][1], "my-custom-id-2",
        "bulk fast path discarded second customId: {v}"
    );

    // 2. pull-batch with empty object `{}` or `{"count": null}` must NOT default to count=1!
    for payload in [serde_json::json!({}), serde_json::json!({ "count": null })] {
        let pr = client
            .post(format!("{base}/queues/bulk-rich/jobs/pull-batch"))
            .json(&payload)
            .send()
            .await
            .unwrap();
        let pv: serde_json::Value = pr.json().await.unwrap();
        assert_eq!(
            pv["ok"], false,
            "pull-batch with {payload} must return validation error, got: {pv}"
        );
    }

    srv.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_http_fast_header_parser_security_and_rfc9112_framing() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        rate_limit_window_ms: 0,
        ..ServerConfig::default()
    };
    let srv = boot_server(cfg, false).await.unwrap();
    let addr = srv.http_addr.unwrap();

    // 1. Missing Host header in HTTP/1.1 -> must hand off to hyper (hyper adds `date:` header).
    let no_host = raw_http_exchange(
        addr,
        b"POST /queues/secq/jobs HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"name\":\"a\"}",
    )
    .await;
    assert!(
        no_host.to_ascii_lowercase().contains("\r\ndate:"),
        "missing Host header must hand off to hyper instead of fast-path, got: {no_host}"
    );

    // 2. Whitespace before colon (`Content-Type : ...`) -> RFC 9112 §5.1 -> must return 400.
    let ws_name = raw_http_exchange(
        addr,
        b"POST /queues/secq/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Type : application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"name\":\"a\"}",
    )
    .await;
    assert!(
        ws_name.starts_with("HTTP/1.1 400"),
        "whitespace before colon must return 400, got: {ws_name}"
    );

    // 3. Duplicate Sec-Fetch-Site (cross-site first, same-origin second) must NOT bypass CORS/CSRF!
    let dup_sfs = raw_http_exchange(
        addr,
        b"POST /queues/secq/jobs HTTP/1.1\r\nHost: 127.0.0.1\r\nSec-Fetch-Site: cross-site\r\nSec-Fetch-Site: same-origin\r\nOrigin: https://evil.example\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"name\":\"a\"}",
    )
    .await;
    assert!(
        dup_sfs.starts_with("HTTP/1.1 403") || dup_sfs.starts_with("HTTP/1.1 400"),
        "duplicate Sec-Fetch-Site must hand off & reject cross-site, got: {dup_sfs}"
    );

    srv.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_http_fast_push_redacts_internal_storage_error() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use xqueue_core::error::{XQueueError, XResult};
    use xqueue_engine::backend::StorageDriverKind;
    use xqueue_engine::persistence::{AdmissionPersistence, PersistenceSink, RecoverySnapshot};
    use xqueue_engine::{EngineConfig, ShardedMemoryEngine};
    use xqueue_server::http::{HttpServerConfig, start_http_server};
    use xqueue_server::security::{AuthValidator, CorsPolicy, ProtocolRateLimiter};
    use xqueue_server::tcp_dispatch::ConnectionCounters;

    struct FailingStore;
    impl PersistenceSink for FailingStore {
        fn is_persistent(&self) -> bool { true }
        fn insert_job(&self, _: &xqueue_core::Job, _: bool, _: Option<&AdmissionPersistence>) -> XResult<()> {
            Err(XQueueError::Storage("SECRET_INTERNAL_SQLITE_DETAIL".into()))
        }
        fn insert_jobs_batch(&self, _: &[xqueue_core::Job], _: bool) -> XResult<()> {
            Err(XQueueError::Storage("SECRET_INTERNAL_SQLITE_DETAIL".into()))
        }
        fn load_recovery_snapshot(&self, _: usize) -> XResult<RecoverySnapshot> {
            Ok(RecoverySnapshot::default())
        }
    }

    let eng = Arc::new(ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Sqlite,
        Arc::new(FailingStore),
    ));

    // Test BOTH fast_conn (trust_proxy=false) AND fast_push via axum (trust_proxy=true)!
    for trust_proxy in [false, true] {
        let http = start_http_server(
            HttpServerConfig {
                host: "127.0.0.1".into(),
                port: 0,
                socket_path: None,
                tls: None,
                auth: Arc::new(AuthValidator::new(&[])),
                cors: Arc::new(CorsPolicy::new(None)),
                rate_limiter: Arc::new(ProtocolRateLimiter::new(1000, 0)),
                trust_proxy,
                trust_proxy_hops: 1,
                require_auth_for_metrics: false,
            },
            eng.clone(),
            Arc::new(ConnectionCounters::default()),
            Arc::new(AtomicBool::new(false)),
            Arc::new(parking_lot::Mutex::new(Default::default())),
        )
        .await
        .unwrap();
        let addr = http.local_addr.unwrap();
        let body = r#"{"name":"x","data":{}}"#;
        let resp = raw_http_exchange(
            addr,
            format!(
                "POST /queues/errq/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .as_bytes(),
        )
        .await;
        assert!(
            !resp.contains("SECRET_INTERNAL_SQLITE_DETAIL"),
            "trust_proxy={trust_proxy}: HTTP fast push leaked internal storage error: {resp}"
        );
        assert!(
            resp.contains("Internal server error"),
            "trust_proxy={trust_proxy}: expected redacted Internal server error, got: {resp}"
        );
        http.stop();
    }
}
