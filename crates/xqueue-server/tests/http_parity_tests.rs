//! Integration tests for strict HTTP validation, DLQ decoding, CSRF/CORS guards,
//! SSE `/events` + `/jobs/:id/stream`, and WebSocket `Subscribe`/`Unsubscribe`.

use axum::http::StatusCode;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message as WsMsg;
use xqueue_server::boot_server;
use xqueue_server::config::{ServerConfig, StorageDriverChoice};

#[tokio::test]
async fn http_validation_dlq_csrf_sse_and_ws_parity() {
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        auth_tokens: vec!["  my-secret  ".into()],
        cors_origins: Some(vec!["https://App.Example.com:443".into()]),
        ..ServerConfig::default()
    };
    let handle = boot_server(cfg, false).await.unwrap();
    let http_addr = handle.http_addr.unwrap();
    let base = format!("http://{http_addr}");
    let client = reqwest::Client::new();
    let auth = "bearer \tmy-secret ";

    // 1. CORS preflight has Max-Age: 86400, normalized origin reflection, Vary: Origin;
    //    non-OPTIONS omits Allow-Methods/Allow-Headers
    let pre = client
        .request(reqwest::Method::OPTIONS, format!("{base}/queues"))
        .header("Origin", "https://app.example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(pre.status(), StatusCode::NO_CONTENT);
    assert_eq!(pre.headers().get("access-control-max-age").unwrap(), "86400");
    assert_eq!(pre.headers().get("access-control-allow-origin").unwrap(), "https://app.example.com");
    assert_eq!(pre.headers().get("vary").unwrap(), "Origin");

    let get_q = client
        .get(format!("{base}/queues"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap();
    assert_eq!(get_q.status(), StatusCode::OK);
    assert!(get_q.headers().get("access-control-allow-methods").is_none());
    assert_eq!(get_q.headers().get("vary").unwrap(), "Origin");

    // 2. Sec-Fetch-Site: cross-site without Origin denied with 403 "Forbidden: origin not allowed"
    let csrf = client
        .post(format!("{base}/queues/q1/pause"))
        .header("Authorization", auth)
        .header("Sec-Fetch-Site", "cross-site")
        .send()
        .await
        .unwrap();
    assert_eq!(csrf.status(), StatusCode::FORBIDDEN);
    let csrf_json: serde_json::Value = csrf.json().await.unwrap();
    assert_eq!(csrf_json["error"], "Forbidden: origin not allowed");

    // 3. 415 Unsupported Media Type on form-urlencoded and browser non-JSON Content-Type
    let form_r = client
        .post(format!("{base}/queues/q1/jobs"))
        .header("Authorization", auth)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body("name=test")
        .send()
        .await
        .unwrap();
    assert_eq!(form_r.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    let txt_browser = client
        .post(format!("{base}/queues/q1/clean"))
        .header("Authorization", auth)
        .header("Origin", "https://app.example.com")
        .header("Content-Type", "text/plain")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(txt_browser.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // 4. Malformed JSON NEVER swallowed (400) & malformed URL encoding NEVER swallowed (400)
    let bad_json = client
        .post(format!("{base}/queues/q1/clean"))
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .body("{not-json")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_json.status(), StatusCode::BAD_REQUEST);
    let non_obj = client
        .put(format!("{base}/queues/q1/rate-limit"))
        .header("Authorization", auth)
        .header("Content-Type", "application/json")
        .body("[1,2,3]")
        .send()
        .await
        .unwrap();
    assert_eq!(non_obj.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        non_obj.json::<serde_json::Value>().await.unwrap()["error"],
        "Invalid JSON body (expected object)"
    );
    for bad_path in ["/queues/%ZZ/counts", "/jobs/custom/%ZZ", "/crons/%ZZ", "/events/queues/%ZZ"] {
        let r = client
            .get(format!("{base}{bad_path}"))
            .header("Authorization", auth)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "Expected 400 for {bad_path}");
    }

    // 5. Queue query validation & bulk default name & DLQ decoded job.data + negative limit
    let bad_to = client
        .get(format!("{base}/queues/q1/jobs?timeout=abc"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_to.status(), StatusCode::BAD_REQUEST);
    let dup_asc = client
        .get(format!("{base}/queues/q1/jobs/list?asc=true&asc=false"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap();
    assert_eq!(dup_asc.status(), StatusCode::BAD_REQUEST);

    let bulk: serde_json::Value = client
        .post(format!("{base}/queues/dlq-test/jobs/bulk"))
        .header("Authorization", auth)
        .json(&serde_json::json!({ "jobs": [{ "name": 123, "data": { "k": "v" }, "maxAttempts": 1 }] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bulk["ok"], true);
    let jid = bulk["ids"][0].as_str().unwrap().to_string();
    let _ = client
        .get(format!("{base}/queues/dlq-test/jobs"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap();
    let _ = client
        .post(format!("{base}/jobs/{jid}/fail"))
        .header("Authorization", auth)
        .json(&serde_json::json!({ "error": "boom" }))
        .send()
        .await
        .unwrap();
    let dlq: serde_json::Value = client
        .get(format!("{base}/queues/dlq-test/dlq"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dlq["entries"][0]["job"]["data"]["k"], "v");
    let dlq_neg: serde_json::Value = client
        .get(format!("{base}/queues/dlq-test/dlq?limit=-5"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dlq_neg["entries"].as_array().unwrap().len(), 0);

    // 6. /jobs/:id/stream query precedence & unknown job immediate done event
    let bad_after = client
        .get(format!("{base}/jobs/{jid}/stream?afterSeq=bad"))
        .header("Authorization", auth)
        .header("Last-Event-ID", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_after.status(), StatusCode::BAD_REQUEST);
    let bad_lim = client
        .get(format!("{base}/jobs/{jid}/stream?mode=json&limit=0"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_lim.status(), StatusCode::BAD_REQUEST);
    let unk_sse = client
        .get(format!("{base}/jobs/nonexistent-id/stream"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(unk_sse.contains("event: done"));
    assert!(unk_sse.contains("\"jobId\":\"nonexistent-id\""));
    assert!(!unk_sse.contains("\"truncated\":false"));

    // 7. SSE /events initial frame: retry: 3000 + {"connected":true,"clientId":...}
    let mut sse_res = client
        .get(format!("{base}/events"))
        .header("Authorization", auth)
        .send()
        .await
        .unwrap();
    assert_eq!(sse_res.status(), StatusCode::OK);
    let first_chunk = sse_res.chunk().await.unwrap().unwrap();
    let first_text = String::from_utf8_lossy(&first_chunk);
    assert!(first_text.contains("retry: 3000"));
    assert!(first_text.contains("\"connected\":true"));
    drop(sse_res);

    // 8. WebSocket /ws: Subscribe/Unsubscribe + malformed frame errors
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut ws_req = format!("ws://{http_addr}/ws").into_client_request().unwrap();
    ws_req.headers_mut().insert("Authorization", "Bearer my-secret".parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_req).await.unwrap();

    ws.send(WsMsg::Text("not-json".into())).await.unwrap();
    let m1 = ws.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(serde_json::from_str::<serde_json::Value>(&m1).unwrap()["error"], "Invalid JSON");

    ws.send(WsMsg::Text("[1,2]".into())).await.unwrap();
    let m2 = ws.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(serde_json::from_str::<serde_json::Value>(&m2).unwrap()["error"], "Invalid command");

    ws.send(WsMsg::Text(r#"{"cmd":"Subscribe","events":["job:*"],"reqId":"s1"}"#.into())).await.unwrap();
    let m3: serde_json::Value =
        serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(m3["ok"], true);
    assert_eq!(m3["reqId"], "s1");

    ws.send(WsMsg::Text(r#"{"cmd":"Unsubscribe","events":["job:*"],"reqId":"s2"}"#.into())).await.unwrap();
    let m4: serde_json::Value =
        serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
    assert_eq!(m4["ok"], true);
    assert_eq!(m4["subscribed"].as_array().unwrap().len(), 0);

    let _ = ws.close(None).await;
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn ws_queue_subscribes_before_101_for_immediate_events() {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        ..ServerConfig::default()
    };
    let handle = boot_server(cfg, false).await.unwrap();
    let http_addr = handle.http_addr.unwrap();

    for i in 0..10 {
        let q = format!("ws-race-{i}");
        let req = format!("ws://{http_addr}/ws/queues/{q}").into_client_request().unwrap();
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        // Push immediately on HTTP 101 without any sleep (mirrors fast io_uring push on onopen)
        handle.backend.push(&q, xqueue_core::JobInput::default()).await.unwrap();
        let frame = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
            .await
            .expect("WS missed immediate post-101 event")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let ev: serde_json::Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(ev["queue"], q);
        let _ = ws.close(None).await;
    }
    handle.shutdown().await.unwrap();
}
