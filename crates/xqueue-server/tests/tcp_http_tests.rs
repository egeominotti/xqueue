//! Integration tests for Protocol v3 TCP framing, auth, pipelining, subscriptions,
//! and HTTP/REST/Prometheus/Dashboard parity.

use axum::http::StatusCode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use xqueue_core::codec::{
    decode_wire_value, encode_frame, encode_js_safe_value, json_to_rmpv, rmpv_to_json,
};
use xqueue_server::boot_server;
use xqueue_server::config::{ServerConfig, StorageDriverChoice};

async fn tcp_send_recv(
    stream: &mut (impl AsyncReadExt + AsyncWriteExt + Unpin),
    cmd: serde_json::Value,
) -> serde_json::Value {
    let mp = encode_js_safe_value(&json_to_rmpv(&cmd)).unwrap();
    let frame = encode_frame(&mp).unwrap();
    stream.write_all(&frame).await.unwrap();
    stream.flush().await.unwrap();
    tcp_read_one(stream).await
}

async fn tcp_read_one(stream: &mut (impl AsyncReadExt + Unpin)) -> serde_json::Value {
    let mut lb = [0u8; 4];
    stream.read_exact(&mut lb).await.unwrap();
    let len = u32::from_be_bytes(lb) as usize;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await.unwrap();
    let val = decode_wire_value(&buf).unwrap();
    rmpv_to_json(&val)
}

#[tokio::test]
async fn tcp_v3_auth_pipelining_subscriptions_and_http_parity() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        auth_tokens: vec!["secret-token-123".into()],
        ..ServerConfig::default()
    };
    let handle = boot_server(cfg, false).await.unwrap();
    let tcp_addr = handle.tcp_addr.unwrap();
    let http_addr = handle.http_addr.unwrap();

    // 1. TCP Auth required -> unauth rejected -> valid auth succeeds -> Hello returns protocol v3
    let mut sock = TcpStream::connect(tcp_addr).await.unwrap();
    let denied = tcp_send_recv(&mut sock, serde_json::json!({ "cmd": "Ping", "reqId": "r0" })).await;
    assert_eq!(denied["ok"], false);

    let auth_ok = tcp_send_recv(
        &mut sock,
        serde_json::json!({ "cmd": "Auth", "token": "secret-token-123", "reqId": "r1" }),
    )
    .await;
    assert_eq!(auth_ok["ok"], true);
    assert_eq!(auth_ok["reqId"], "r1");

    let hello =
        tcp_send_recv(&mut sock, serde_json::json!({ "cmd": "Hello", "reqId": "r2" })).await;
    assert_eq!(hello["ok"], true);
    assert_eq!(hello["protocolVersion"], 3);
    assert_eq!(hello["server"], "bunqueue");

    // 2. PUSH -> PULL (with owner returns token, without owner omits token) -> StreamChunk -> ACK
    let push_r = tcp_send_recv(
        &mut sock,
        serde_json::json!({
            "cmd": "PUSH",
            "queue": "emails",
            "name": "welcome",
            "data": { "to": "alice@example.com" },
            "reqId": "p1"
        }),
    )
    .await;
    assert_eq!(push_r["ok"], true);
    let job_id = push_r["id"].as_str().unwrap().to_string();

    // SubscribeJobStream on a second connection -> ACK arrives strictly BEFORE live chunk & streamEnd
    let mut sub_sock = TcpStream::connect(tcp_addr).await.unwrap();
    let _ = tcp_send_recv(
        &mut sub_sock,
        serde_json::json!({ "cmd": "Auth", "token": "secret-token-123" }),
    )
    .await;
    let sub_ack = tcp_send_recv(
        &mut sub_sock,
        serde_json::json!({ "cmd": "SubscribeJobStream", "id": job_id, "reqId": "s1" }),
    )
    .await;
    assert_eq!(sub_ack["ok"], true);
    assert_eq!(sub_ack["data"]["subscribed"], true);

    let pull_r = tcp_send_recv(
        &mut sock,
        serde_json::json!({ "cmd": "PULL", "queue": "emails", "owner": "w1", "reqId": "pl1" }),
    )
    .await;
    assert_eq!(pull_r["ok"], true);
    assert_eq!(pull_r["job"]["id"], job_id);
    let token = pull_r["token"].as_str().unwrap().to_string();

    let sc_r = tcp_send_recv(
        &mut sock,
        serde_json::json!({
            "cmd": "StreamChunk",
            "id": job_id,
            "data": "hello chunk",
            "event": "token",
            "token": token
        }),
    )
    .await;
    assert_eq!(sc_r["ok"], true);

    let ack_r = tcp_send_recv(
        &mut sock,
        serde_json::json!({ "cmd": "ACK", "id": job_id, "result": { "sent": true }, "token": token }),
    )
    .await;
    assert_eq!(ack_r["ok"], true);

    let live_chunk = tcp_read_one(&mut sub_sock).await;
    assert_eq!(live_chunk["type"], "stream");
    assert_eq!(live_chunk["chunk"]["data"], "hello chunk");

    let stream_end = tcp_read_one(&mut sub_sock).await;
    assert_eq!(stream_end["type"], "streamEnd");
    assert_eq!(stream_end["state"], "completed");

    // 3. Relay register + subscribe + live RelaySubscribe
    let _ = tcp_send_recv(
        &mut sock,
        serde_json::json!({
            "cmd": "RelayRegisterNode",
            "namespace": "ns1",
            "nodeId": "n1",
            "leaseDurationMs": 60000,
            "inboxMaxLength": 100
        }),
    )
    .await;
    let _ = tcp_send_recv(
        &mut sock,
        serde_json::json!({
            "cmd": "RelayAddSubscription",
            "namespace": "ns1",
            "nodeId": "n1",
            "endpointId": "ep1",
            "pattern": "alerts.*"
        }),
    )
    .await;
    let rsub = tcp_send_recv(
        &mut sub_sock,
        serde_json::json!({ "cmd": "RelaySubscribe", "namespace": "ns1", "nodeId": "n1", "reqId": "rs1" }),
    )
    .await;
    assert_eq!(rsub["ok"], true);
    assert_eq!(rsub["data"]["subscribed"], true);

    let _ = tcp_send_recv(
        &mut sock,
        serde_json::json!({
            "cmd": "RelayPublish",
            "namespace": "ns1",
            "topic": "alerts.cpu",
            "data": "{\"high\":true}"
        }),
    )
    .await;
    let rmsg = tcp_read_one(&mut sub_sock).await;
    assert_eq!(rmsg["type"], "relayMessage");
    assert_eq!(rmsg["message"]["topic"], "alerts.cpu");

    // 4. HTTP endpoints parity: GET|HEAD /health & /ready, /prometheus, /queues/summary, flat /dashboard, /stats, /metrics
    let hc = reqwest::Client::new();
    let base = format!("http://{http_addr}");
    let auth = "Bearer secret-token-123";
    let health: serde_json::Value = hc.get(format!("{base}/health")).send().await.unwrap().json().await.unwrap();
    assert_eq!(health["ok"], true);
    assert_eq!(health["status"], "healthy");

    for ep in ["/health", "/healthz", "/live", "/ready"] {
        let head_res = hc.head(format!("{base}{ep}")).send().await.unwrap();
        assert_eq!(head_res.status(), StatusCode::OK, "HEAD {ep} failed");
        assert!(head_res.bytes().await.unwrap().is_empty());
    }
    let ready: serde_json::Value = hc.get(format!("{base}/ready")).send().await.unwrap().json().await.unwrap();
    assert_eq!(ready["ready"], true);
    assert!(ready.get("draining").is_none(), "/ready omits draining when false");

    // Unauthorized request returns 401; ?token= query param MUST NOT authenticate
    assert_eq!(hc.get(format!("{base}/queues")).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(hc.get(format!("{base}/queues?token=secret-token-123")).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);

    // /queues/summary returns a BARE JSON array with { name, paused, counts: { waiting, prioritized, active, completed, failed, delayed } }
    let summary: serde_json::Value = hc.get(format!("{base}/queues/summary")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    let arr = summary.as_array().expect("GET /queues/summary must be a bare JSON array");
    let emails_sum = arr.iter().find(|q| q["name"] == "emails").expect("emails in summary");
    assert_eq!(emails_sum["paused"], false);
    assert!(emails_sum["counts"]["completed"].is_number() && emails_sum["counts"]["prioritized"].is_number());

    // /dashboard, /dashboard/queues, /dashboard/queues/:q are FLAT (no "data" wrapper!)
    let dash: serde_json::Value = hc.get(format!("{base}/dashboard")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    assert_eq!(dash["ok"], true);
    assert!(dash.get("data").is_none() && dash["crons"]["list"].is_array() && dash["workers"]["list"].is_array());

    let dash_qs: serde_json::Value = hc.get(format!("{base}/dashboard/queues")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    assert!(dash_qs["ok"] == true && dash_qs.get("data").is_none() && dash_qs["queues"].is_array());

    let dash_q: serde_json::Value = hc.get(format!("{base}/dashboard/queues/emails?includeJobs=true")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    assert!(dash_q["ok"] == true && dash_q["name"] == "emails" && dash_q.get("data").is_none() && dash_q["jobs"]["waiting"].is_array());

    // /stats, /metrics, /gc, /heapstats, /prometheus schemas
    let stats_r: serde_json::Value = hc.get(format!("{base}/stats")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    assert!(stats_r["ok"] == true && stats_r["stats"]["waiting-children"].is_number() && stats_r["memory"]["arrayBuffers"].is_number());

    let metrics_r: serde_json::Value = hc.get(format!("{base}/metrics")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    assert_eq!(metrics_r["ok"], true);
    assert_eq!(metrics_r["metrics"].as_object().unwrap().len(), 4);

    let gc_r: serde_json::Value = hc.post(format!("{base}/gc")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    assert!(gc_r["ok"] == true && gc_r["before"]["heapTotal"].is_number() && gc_r["after"]["heapTotal"].is_number());

    let heap_r: serde_json::Value = hc.get(format!("{base}/heapstats")).header("Authorization", auth).send().await.unwrap().json().await.unwrap();
    assert!(heap_r["ok"] == true && heap_r["heap"]["objectCount"].is_number() && heap_r["topObjectTypes"].is_array());

    let prom = hc.get(format!("{base}/prometheus")).send().await.unwrap().text().await.unwrap();
    assert!(prom.contains("bunqueue_jobs_waiting"));

    handle.shutdown().await.unwrap();
}
