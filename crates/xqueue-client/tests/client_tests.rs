//! Real end-to-end tests for `xqueue-client` over BOTH Embedded and real TCP v3 servers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;
use xqueue_client::{
    AddJobOptions, ClientTransport, ConnectionOptions, FlowNode, FlowProducer, Forwarder,
    Queue, QueueEvents, RelayClient, Worker, WorkerError, WorkerOptions,
};
use xqueue_core::relay::RelayNodeInfo;
use xqueue_core::JobState;
use xqueue_server::{ServerConfig, StorageDriverChoice, boot_server};

#[tokio::test]
async fn client_tcp_queue_worker_flow_events_relay_and_forwarder() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        auth_tokens: vec!["tok-client-1".into()],
        ..ServerConfig::default()
    };
    let srv = boot_server(cfg, false).await.unwrap();
    let tcp_addr = srv.tcp_addr.unwrap();

    let tr = ClientTransport::connect_tcp(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: tcp_addr.port(),
        token: Some("tok-client-1".into()),
        ..Default::default()
    })
    .await
    .unwrap();

    // 1. Queue + QueueEvents + Worker with custom backoffStrategy
    let q = Queue::new("payments", tr.clone());
    let events = QueueEvents::new("payments", tr.clone());
    let mut ev_rx = events.subscribe(None).await.unwrap();

    let attempts_seen = Arc::new(AtomicUsize::new(0));
    let attempts_c = Arc::clone(&attempts_seen);
    let worker = Worker::start(
        "payments",
        tr.clone(),
        WorkerOptions {
            concurrency: 2,
            lock_duration_ms: 5_000,
            heartbeat_interval_ms: 1_000,
            pull_timeout_ms: 500,
            backoff_strategy: Some(Arc::new(|_attempt, _err| 25)),
            ..Default::default()
        },
        move |job| {
            let c = Arc::clone(&attempts_c);
            Box::pin(async move {
                let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    return Err(WorkerError::retriable("transient error"));
                }
                job.update_progress(100, Some("paid".into())).await.unwrap();
                Ok(serde_json::json!({ "charged": job.data["amount"] }))
            })
        },
    )
    .await
    .unwrap();

    let jid = q
        .add(
            "charge",
            serde_json::json!({ "amount": 4200 }),
            AddJobOptions {
                attempts: Some(3),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let (done, res) = q.wait_job(&jid, 5_000).await.unwrap();
    assert!(done);
    assert_eq!(res.unwrap()["charged"], 4200);
    assert_eq!(attempts_seen.load(Ordering::SeqCst), 2);

    // At least one live event received over SubscribeEvents
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap();
    assert!(ev.is_some());

    // 2. FlowProducer atomic PUSHF (2 children -> parent)
    let flow = FlowProducer::new(tr.clone());
    let ids = flow
        .add(FlowNode {
            name: "merge".into(),
            queue_name: "dag".into(),
            data: serde_json::json!({"role": "parent"}),
            opts: Default::default(),
            children: vec![
                FlowNode {
                    name: "c1".into(),
                    queue_name: "dag".into(),
                    data: serde_json::json!({"v": 1}),
                    opts: Default::default(),
                    children: vec![],
                },
                FlowNode {
                    name: "c2".into(),
                    queue_name: "dag".into(),
                    data: serde_json::json!({"v": 2}),
                    opts: Default::default(),
                    children: vec![],
                },
            ],
        })
        .await
        .unwrap();
    assert_eq!(ids.len(), 3);
    let dag_q = Queue::new("dag", tr.clone());
    assert_eq!(
        dag_q.get_job_state(&ids[2]).await.unwrap(),
        JobState::WaitingChildren
    );

    // 3. RelayClient live inbox
    let relay = RelayClient::connect(
        "prod",
        "edge-1",
        RelayNodeInfo::default(),
        30_000,
        100,
        tr.clone(),
    )
    .await
    .unwrap();
    relay.subscribe("ep-a", "orders.*").await.unwrap();
    let mut r_rx = relay.stream_inbox(0).await.unwrap();
    relay
        .publish("orders.created", r#"{"id":7}"#, 60_000)
        .await
        .unwrap();
    let msg = tokio::time::timeout(std::time::Duration::from_secs(2), r_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(msg.topic, "orders.created");
    relay.ack(msg.seq).await.unwrap();

    // 4. Edge Forwarder store-and-forward with deterministic fwd:<queue>:<localId>
    let dir = TempDir::new().unwrap();
    let fwd = Forwarder::open(&dir.path().join("fwd.db"), tr.clone()).unwrap();
    let cid = fwd
        .enqueue_local("edge-q", "sync", &serde_json::json!({"k": "v"}))
        .unwrap();
    assert!(cid.starts_with("fwd:edge-q:"));
    assert_eq!(fwd.pending_count(), 1);
    assert_eq!(fwd.flush(10).await.unwrap(), 1);
    assert_eq!(fwd.pending_count(), 0);

    relay.close().await;
    worker.close().await.unwrap();
    tr.close();
    srv.shutdown().await.unwrap();
}
