//! Regression tests for Rust SDK transport frame-size bounds and Relay inbox lag resilience.

use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use xqueue_client::{ClientTransport, ConnectionOptions, RelayClient};
use xqueue_core::relay::RelayNodeInfo;
use xqueue_engine::{EngineConfig, ShardedMemoryEngine};

#[tokio::test]
async fn test_tcp_client_rejects_oversized_and_zero_length_frames_without_oom() {
    for bad_len in [0u32, (xqueue_core::MAX_FRAME_SIZE as u32) + 1] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut hdr = [0u8; 4];
                if sock.read_exact(&mut hdr).await.is_ok() {
                    let n = u32::from_be_bytes(hdr) as usize;
                    let mut body = vec![0u8; n.min(65_536)];
                    let _ = sock.read_exact(&mut body).await;
                    let _ = sock.write_all(&bad_len.to_be_bytes()).await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        });

        let opts = ConnectionOptions {
            host: "127.0.0.1".into(),
            port: addr.port(),
            token: Some("tok".into()),
            auto_reconnect: false,
            command_timeout_ms: 2_000,
            ..Default::default()
        };

        let res = tokio::time::timeout(
            Duration::from_millis(800),
            ClientTransport::connect_tcp(opts),
        )
        .await;
        let conn_res = res
            .expect("connect must reject bogus frame length immediately without reading full payload");
        assert!(
            conn_res.is_err(),
            "TcpClient must reject bad frame length {bad_len} cleanly"
        );
        server.abort();
    }
}

#[tokio::test]
async fn test_relay_stream_inbox_survives_broadcast_lag() {
    let eng = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let client = RelayClient::connect(
        "ns-lag",
        "node-lag",
        RelayNodeInfo::default(),
        30_000,
        100,
        ClientTransport::Embedded(eng),
    )
    .await
    .unwrap();
    client.subscribe("ep-1", "alerts.*").await.unwrap();

    let mut rx = client.stream_inbox(0).await.unwrap();

    // Flood more messages than broadcast capacity without polling `rx` to trigger `RecvError::Lagged`.
    for i in 0..5_000 {
        client
            .publish("alerts.ping", format!("msg-{i}"), 60_000)
            .await
            .unwrap();
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    while rx.try_recv().is_ok() {}

    client
        .publish("alerts.ping", "after-lag-sentinel", 60_000)
        .await
        .unwrap();

    let got = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match rx.recv().await {
                Some(entry) if entry.data == "after-lag-sentinel" => return Some(entry),
                Some(_) => continue,
                None => return None,
            }
        }
    })
    .await
    .expect("timed out waiting for post-lag message");

    assert!(
        got.is_some(),
        "stream_inbox silently closed on RecvError::Lagged instead of continuing"
    );
    client.close().await;
}

#[tokio::test]
async fn test_worker_processor_panic_releases_lease_and_fails_job() {
    use xqueue_client::{AddJobOptions, Queue, Worker, WorkerOptions};
    use xqueue_core::JobState;

    let eng = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let tr = ClientTransport::Embedded(eng);
    let q = Queue::new("panic-q", tr.clone());

    let worker = Worker::start(
        "panic-q",
        tr.clone(),
        WorkerOptions {
            concurrency: 1,
            lock_duration_ms: 5_000,
            heartbeat_interval_ms: 100,
            pull_timeout_ms: 100,
            ..Default::default()
        },
        |_job| Box::pin(async move { panic!("intentional processor crash") }),
    )
    .await
    .unwrap();

    let jid = q
        .add(
            "boom",
            serde_json::json!({}),
            AddJobOptions {
                attempts: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if q.get_job_state(&jid).await.unwrap() == JobState::Failed {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "panicking worker wedged job instead of releasing lease and failing it"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    worker.close().await.unwrap();
}

#[tokio::test]
async fn test_queue_get_job_propagates_disconnect_error_over_tcp() {
    use xqueue_client::Queue;
    use xqueue_server::{ServerConfig, StorageDriverChoice, boot_server};

    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        ..ServerConfig::default()
    };
    let srv = boot_server(cfg, false).await.unwrap();
    let tr = ClientTransport::connect_tcp(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: srv.tcp_addr.unwrap().port(),
        auto_reconnect: false,
        command_timeout_ms: 1_000,
        ..Default::default()
    })
    .await
    .unwrap();
    let q = Queue::new("gj-q", tr.clone());
    assert!(q.get_job("nonexistent-job-id").await.unwrap().is_none());

    srv.shutdown().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        q.get_job("nonexistent-job-id").await.is_err(),
        "Queue::get_job must propagate transport disconnect error instead of Ok(None)"
    );
    tr.close();
}
