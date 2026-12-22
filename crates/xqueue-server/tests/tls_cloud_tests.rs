//! Integration tests for TLS zero-downtime hot-reload, CloudAgent `application/x-msgpack`
//! single-snapshot ingest (signed + unsigned + final shutdown), and WS `/api/v1/commands`.

use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{Message as WsMsg, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use futures_util::StreamExt;
use parking_lot::Mutex;
use std::sync::Arc;
use tempfile::TempDir;
use xqueue_core::codec::{decode_wire_value, encode_js_safe_value, json_to_rmpv, rmpv_to_json};
use xqueue_server::boot_server;
use xqueue_server::cloud::{CloudAgent, compute_hmac_hex};
use xqueue_server::config::{CloudConfig, ServerConfig, StorageDriverChoice, TlsConfig};

#[derive(Default)]
struct CloudMockState {
    ingests: Mutex<Vec<(String, bool, serde_json::Value)>>,
    ws_headers: Mutex<Vec<(String, String, String)>>,
    ws_replies: Mutex<Vec<serde_json::Value>>,
}

async fn ingest_handler(
    State(st): State<Arc<CloudMockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let has_sig = headers.contains_key("x-signature") && headers.contains_key("x-signature-v2");
    if has_sig {
        let sig1 = headers.get("x-signature").unwrap().to_str().unwrap();
        let sig2 = headers.get("x-signature-v2").unwrap().to_str().unwrap();
        let ts = headers.get("x-timestamp").unwrap().to_str().unwrap();
        let expected1 = compute_hmac_hex(b"cloud-secret", &body);
        let mut v2 = format!("{ts}.").into_bytes();
        v2.extend_from_slice(&body);
        let expected2 = compute_hmac_hex(b"cloud-secret", &v2);
        assert_eq!(sig1, expected1);
        assert_eq!(sig2, expected2);
    }
    let raw = zstd::bulk::decompress(&body, 4 * 1024 * 1024).unwrap();
    let val = rmpv_to_json(&decode_wire_value(&raw).unwrap());
    st.ingests.lock().push((ct, has_sig, val));
    StatusCode::OK
}

async fn ws_cmd_handler(
    State(st): State<Arc<CloudMockState>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let rc = headers
        .get("x-remote-commands")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let proto = headers
        .get("x-protocol")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let enc = headers
        .get("x-encoding")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    st.ws_headers.lock().push((rc, proto, enc));

    ws.on_upgrade(move |mut socket| async move {
        // 1. Send zstd+msgpack ping -> expect pong
        let ping_mp = encode_js_safe_value(&json_to_rmpv(&serde_json::json!({ "type": "ping" }))).unwrap();
        let ping_z = zstd::bulk::compress(&ping_mp, 3).unwrap();
        let _ = socket.send(WsMsg::Binary(ping_z.into())).await;
        if let Some(Ok(WsMsg::Binary(b))) = socket.next().await {
            let dec = zstd::bulk::decompress(&b, 1024 * 1024).unwrap();
            let v = rmpv_to_json(&decode_wire_value(&dec).unwrap());
            st.ws_replies.lock().push(v);
        }

        // 2. Send colon-delimited remote command -> expect command_result
        let cmd_json = serde_json::json!({
            "type": "command",
            "id": "cmd-1",
            "action": "queue:pause",
            "queue": "cloud-q"
        });
        let cmd_mp = encode_js_safe_value(&json_to_rmpv(&cmd_json)).unwrap();
        let cmd_z = zstd::bulk::compress(&cmd_mp, 3).unwrap();
        let _ = socket.send(WsMsg::Binary(cmd_z.into())).await;
        if let Some(Ok(WsMsg::Binary(b))) = socket.next().await {
            let dec = zstd::bulk::decompress(&b, 1024 * 1024).unwrap();
            let v = rmpv_to_json(&decode_wire_value(&dec).unwrap());
            st.ws_replies.lock().push(v);
        }
    })
}

#[tokio::test]
async fn tls_hot_reload_and_cloud_agent_oracle_parity() {
    let dir = TempDir::new().unwrap();
    let cert_path = dir.path().join("server.crt");
    let key_path = dir.path().join("server.key");

    let cert1 = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(&cert_path, cert1.cert.pem()).unwrap();
    std::fs::write(&key_path, cert1.key_pair.serialize_pem()).unwrap();

    let mock_state = Arc::new(CloudMockState::default());
    let app = Router::new()
        .route("/api/v1/ingest", post(ingest_handler))
        .route("/api/v1/commands", get(ws_cmd_handler))
        .with_state(Arc::clone(&mock_state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cloud_addr = listener.local_addr().unwrap();
    let cloud_srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg = ServerConfig {
        host: "127.0.0.1".into(),
        tcp_port: 0,
        http_port: 0,
        storage_driver: StorageDriverChoice::Memory,
        tls: Some(TlsConfig {
            cert_file: cert_path.clone(),
            key_file: key_path.clone(),
            ca_file: None,
            passphrase: None,
        }),
        ..ServerConfig::default()
    };
    let handle = boot_server(cfg, false).await.unwrap();

    // Rotate cert #2 on disk and hot-reload TLS without dropping listener!
    let cert2 = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(&cert_path, cert2.cert.pem()).unwrap();
    std::fs::write(&key_path, cert2.key_pair.serialize_pem()).unwrap();
    handle.reload_tls().unwrap();

    // Push a job with sensitive key to verify snapshot redaction
    let data_mp = encode_js_safe_value(&json_to_rmpv(&serde_json::json!({
        "secret": "top-secret",
        "ok": 1
    })))
    .unwrap();
    handle
        .backend
        .push(
            "cloud-q",
            xqueue_core::JobInput {
                data_msgpack: data_mp.into_boxed_slice(),
                ..xqueue_core::JobInput::default()
            },
        )
        .await
        .unwrap();

    // Start CloudAgent with signing_secret + WS remote commands
    let agent = CloudAgent::start(
        CloudConfig {
            url: format!("http://{cloud_addr}"),
            api_key: "key-1".into(),
            signing_secret: Some("cloud-secret".into()),
            instance_id: "inst-1".into(),
            instance_name: "test-broker".into(),
            include_job_data: true,
            redact_fields: vec!["secret".into()],
            enable_commands: true,
            use_websocket: true,
            use_http: true,
            ..CloudConfig::default()
        },
        Arc::clone(&handle.backend),
    );

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    agent.stop().await;

    // Verify signed ingest + application/x-msgpack + single CloudSnapshot + shutdown: true
    let ingests = mock_state.ingests.lock().clone();
    assert!(ingests.len() >= 2, "Expected initial + shutdown snapshot, got {}", ingests.len());
    assert_eq!(ingests[0].0, "application/x-msgpack");
    assert!(ingests[0].1, "Signature headers expected when signing_secret is Some");
    assert_eq!(ingests[0].2["instanceId"], "inst-1");
    assert!(ingests[0].2["stats"]["totalPushed"].is_string());
    assert_eq!(ingests[0].2["recentJobs"][0]["data"]["secret"], "[REDACTED]");
    assert_eq!(ingests.last().unwrap().2["shutdown"], true);

    // Verify WS headers, ping->pong, and action dispatch -> command_result
    let ws_hdrs = mock_state.ws_headers.lock().clone();
    assert_eq!(ws_hdrs[0], ("1".into(), "msgpack".into(), "zstd".into()));
    let ws_rep = mock_state.ws_replies.lock().clone();
    assert_eq!(ws_rep.len(), 2);
    assert_eq!(ws_rep[0]["type"], "pong");
    assert_eq!(ws_rep[1]["type"], "command_result");
    assert_eq!(ws_rep[1]["id"], "cmd-1");
    assert_eq!(ws_rep[1]["success"], true);
    assert_eq!(ws_rep[1]["data"]["paused"], true);
    assert!(handle.backend.is_paused("cloud-q").await.unwrap());

    // Verify unsigned CloudAgent omits X-Signature / X-Signature-V2
    mock_state.ingests.lock().clear();
    let unsigned_agent = CloudAgent::start(
        CloudConfig {
            url: format!("http://{cloud_addr}"),
            api_key: "key-1".into(),
            signing_secret: None,
            instance_id: "inst-2".into(),
            instance_name: "unsigned".into(),
            use_websocket: false,
            use_http: true,
            ..CloudConfig::default()
        },
        Arc::clone(&handle.backend),
    );
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    unsigned_agent.stop().await;
    let unsigned_ingests = mock_state.ingests.lock().clone();
    assert!(!unsigned_ingests.is_empty());
    assert!(!unsigned_ingests[0].1, "X-Signature headers must be omitted when signing_secret is None");

    handle.shutdown().await.unwrap();
    cloud_srv.abort();
}
