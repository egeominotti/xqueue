//! Wave 5 integration parity tests:
//! - HTTP REST batch fast paths (`/jobs/bulk`, `/jobs/pull-batch`, `/jobs/ack-batch`) & streaming MsgPack->JSON
//! - TCP `ACKB` with `results` (null vs ext0 vs object), lazy `CompactEvent` SSE delivery, `PUSHF` flow, & Relay fast pub/sub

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
async fn http_rest_batch_fast_paths_and_validation_parity() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        ..ServerConfig::default()
    };
    let handle = boot_server(cfg, false).await.unwrap();
    let base = format!("http://{}", handle.http_addr.unwrap());
    let client = reqwest::Client::new();

    // 1. Bulk push via fast path with unicode, nested JSON, floats, tags & groupId
    let bulk: serde_json::Value = client
        .post(format!("{base}/queues/http-fast/jobs/bulk"))
        .json(&serde_json::json!({
            "jobs": [
                {
                    "name": "plain-1",
                    "data": { "msg": "ciao 🚀 \"quoted\" \\ slash", "n": 42, "f": 3.5, "nil": null, "arr": [true, false, {"k": "v"}] }
                },
                {
                    "name": "rich-2",
                    "data": { "idx": 2 },
                    "tags": ["gpu", "eu"],
                    "groupId": "tenant-a"
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bulk["ok"], true);
    let ids = bulk["ids"].as_array().unwrap();
    assert_eq!(ids.len(), 2);

    // 2. Pull-batch fast path (zero-AST msgpack_slice_to_json_bytes)
    let pulled: serde_json::Value = client
        .post(format!("{base}/queues/http-fast/jobs/pull-batch"))
        .json(&serde_json::json!({ "count": 5, "owner": "hw1", "timeout": 0 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pulled["ok"], true);
    let jobs = pulled["jobs"].as_array().unwrap();
    let tokens = pulled["tokens"].as_array().unwrap();
    assert_eq!(jobs.len(), 2);
    assert_eq!(tokens.len(), 2);
    assert_eq!(jobs[0]["data"]["msg"], "ciao 🚀 \"quoted\" \\ slash");
    assert_eq!(jobs[0]["data"]["arr"][2]["k"], "v");
    assert_eq!(jobs[1]["groupId"], "tenant-a");
    assert_eq!(jobs[1]["tags"], serde_json::json!(["gpu", "eu"]));

    // 3. Ack-batch fast path with results -> ok: true + GetResult parity; unknown id -> 400 error
    let j0 = jobs[0]["id"].as_str().unwrap().to_string();
    let j1 = jobs[1]["id"].as_str().unwrap().to_string();
    let ack: serde_json::Value = client
        .post(format!("{base}/jobs/ack-batch"))
        .json(&serde_json::json!({
            "ids": [j0, j1],
            "tokens": [tokens[0], tokens[1]],
            "results": [{ "sum": 99 }, null]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ack["ok"], true);

    let bad_ack = client
        .post(format!("{base}/jobs/ack-batch"))
        .json(&serde_json::json!({ "ids": ["nonexistent-job"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ack.status(), StatusCode::BAD_REQUEST);

    let r0: serde_json::Value = client.get(format!("{base}/jobs/{j0}/result")).send().await.unwrap().json().await.unwrap();
    assert_eq!(r0["result"], serde_json::json!({ "sum": 99 }));
    let r1: serde_json::Value = client.get(format!("{base}/jobs/{j1}/result")).send().await.unwrap().json().await.unwrap();
    assert_eq!(r1["result"], serde_json::Value::Null);

    // 4. Malformed JSON on all 3 batch routes returns 400 Bad Request
    for path in ["/queues/http-fast/jobs/bulk", "/queues/http-fast/jobs/pull-batch", "/jobs/ack-batch"] {
        let resp = client.post(format!("{base}{path}")).header("Content-Type", "application/json").body("{broken").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "path {path} must reject invalid JSON");
    }

    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn tcp_ackb_results_lazy_sse_pushf_and_relay_compact_parity() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        ..ServerConfig::default()
    };
    let handle = boot_server(cfg, false).await.unwrap();
    let tcp_addr = handle.tcp_addr.unwrap();

    // 1. Subscribe via TCP `Subscribe` (QueueEvents path) so lazy CompactEvent::materialize delivers full `data`
    let mut ev_sock = TcpStream::connect(tcp_addr).await.unwrap();
    let sub_ok = tcp_send_recv(&mut ev_sock, serde_json::json!({
        "cmd": "SubscribeEvents", "queue": "sse-ackb", "eventTypes": ["completed"], "reqId": "s0"
    })).await;
    assert_eq!(sub_ok["ok"], true);

    let mut sock = TcpStream::connect(tcp_addr).await.unwrap();
    let push = tcp_send_recv(&mut sock, serde_json::json!({
        "cmd": "PUSHB", "queue": "sse-ackb", "reqId": "p1",
        "jobs": [{ "name": "j1", "data": { "x": 1 } }, { "name": "j2", "data": { "x": 2 } }]
    })).await;
    assert_eq!(push["ok"], true);
    let pull = tcp_send_recv(&mut sock, serde_json::json!({
        "cmd": "PULLB", "queue": "sse-ackb", "count": 2, "owner": "w1", "reqId": "p2"
    })).await;
    let j0 = pull["jobs"][0]["id"].as_str().unwrap().to_string();
    let j1 = pull["jobs"][1]["id"].as_str().unwrap().to_string();
    let t0 = pull["tokens"][0].as_str().unwrap().to_string();
    let t1 = pull["tokens"][1].as_str().unwrap().to_string();

    let ack = tcp_send_recv(&mut sock, serde_json::json!({
        "cmd": "ACKB", "reqId": "p3", "ids": [j0, j1], "tokens": [t0, t1],
        "results": [{ "answer": 42 }, null]
    })).await;
    assert_eq!(ack["ok"], true);

    let ev0 = tokio::time::timeout(std::time::Duration::from_secs(2), tcp_read_one(&mut ev_sock))
        .await.expect("TCP Subscribe event timeout");
    assert_eq!(ev0["type"], "event");
    assert_eq!(ev0["event"]["eventType"], "completed");
    assert_eq!(ev0["event"]["data"], serde_json::json!({ "answer": 42 }));
    let ev1 = tokio::time::timeout(std::time::Duration::from_secs(2), tcp_read_one(&mut ev_sock))
        .await.expect("TCP Subscribe event 2 timeout");
    assert_eq!(ev1["event"]["eventType"], "completed");
    assert_eq!(ev1["event"]["data"], serde_json::Value::Null);
    drop(ev_sock);

    // 2. PUSHF fast encoded path + child ACKB with results + GetChildrenValues
    let pf = tcp_send_recv(&mut sock, serde_json::json!({
        "cmd": "PUSHF", "reqId": "f1",
        "jobs": [
            { "id": "fc1", "queue": "fq-c", "input": { "name": "c1", "data": { "__parentId": "fp1", "__parentQueue": "fq-p" }, "parentId": "fp1" } },
            { "id": "fc2", "queue": "fq-c", "input": { "name": "c2", "data": { "__parentId": "fp1", "__parentQueue": "fq-p" }, "parentId": "fp1" } },
            { "id": "fp1", "queue": "fq-p", "input": { "name": "p", "data": { "__childrenIds": ["fc1", "fc2"] }, "dependsOn": ["fc1", "fc2"], "childrenIds": ["fc1", "fc2"] } }
        ]
    })).await;
    assert_eq!(pf["ok"], true, "PUSHF failed: {pf}");
    assert_eq!(pf["data"]["jobs"].as_array().unwrap().len(), 3);
    let pc = tcp_send_recv(&mut sock, serde_json::json!({
        "cmd": "PULLB", "queue": "fq-c", "count": 2, "owner": "wc", "reqId": "f2"
    })).await;
    let cids: Vec<String> = pc["jobs"].as_array().unwrap().iter().map(|j| j["id"].as_str().unwrap().into()).collect();
    let ctoks: Vec<String> = pc["tokens"].as_array().unwrap().iter().map(|t| t.as_str().unwrap().into()).collect();
    let ac = tcp_send_recv(&mut sock, serde_json::json!({
        "cmd": "ACKB", "ids": cids, "tokens": ctoks, "results": [{"k": "a"}, {"k": "b"}], "reqId": "f3"
    })).await;
    assert_eq!(ac["ok"], true);
    let cv = tcp_send_recv(&mut sock, serde_json::json!({ "cmd": "GetChildrenValues", "id": "fp1", "reqId": "f4" })).await;
    assert_eq!(cv["ok"], true);
    assert_eq!(cv["data"]["values"].as_object().unwrap().len(), 2);

    // 3. Relay CompactRelayEntry fast publish + subscriber delivery
    let mut sub_sock = TcpStream::connect(tcp_addr).await.unwrap();
    assert_eq!(tcp_send_recv(&mut sub_sock, serde_json::json!({ "cmd": "RelayRegisterNode", "namespace": "ns1", "nodeId": "n1", "leaseDurationMs": 60000, "inboxMaxLength": 100, "reqId": "r1" })).await["ok"], true);
    assert_eq!(tcp_send_recv(&mut sub_sock, serde_json::json!({ "cmd": "RelayAddSubscription", "namespace": "ns1", "nodeId": "n1", "endpointId": "ep1", "pattern": "events.*", "reqId": "r2" })).await["ok"], true);
    assert_eq!(tcp_send_recv(&mut sub_sock, serde_json::json!({ "cmd": "RelaySubscribe", "namespace": "ns1", "nodeId": "n1", "reqId": "r3" })).await["ok"], true);

    let pub_r = tcp_send_recv(&mut sock, serde_json::json!({
        "cmd": "RelayPublish", "namespace": "ns1", "topic": "events.tick",
        "data": "{\"v\":7}", "retainMs": 60000, "reqId": "r4"
    })).await;
    assert_eq!(pub_r["ok"], true);
    assert_eq!(pub_r["data"]["nodes"], 1);
    assert_eq!(pub_r["data"]["endpoints"], 1);

    let pushed_msg = tokio::time::timeout(std::time::Duration::from_secs(2), tcp_read_one(&mut sub_sock))
        .await.expect("Relay subscriber timeout");
    assert_eq!(pushed_msg["type"], "relayMessage");
    assert_eq!(pushed_msg["namespace"], "ns1");
    assert_eq!(pushed_msg["message"]["topic"], "events.tick");
    assert_eq!(pushed_msg["message"]["data"], "{\"v\":7}");
    assert_eq!(pushed_msg["endpointIds"], serde_json::json!(["ep1"]));
    assert_eq!(pushed_msg["message"]["mid"], pub_r["data"]["mid"]);

    handle.shutdown().await.unwrap();
}
