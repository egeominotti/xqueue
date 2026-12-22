//! Streamable HTTP security/session/SSE tests & exact `BUNQUEUE_MCP_*` env config tests.

use axum::http::StatusCode;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use xqueue_client::ClientTransport;
use xqueue_engine::{EngineConfig, ShardedMemoryEngine};
use xqueue_mcp::{ConfirmMode, McpConfig, McpContext, McpTransport, start_http_mcp_server};

#[test]
fn env_config_agent_profile_and_http_vars_match_oracle() {
    // 1. BUNQUEUE_MCP_PROFILE=agent -> dynamic_toolsets=true, 0 preloaded, confirm=Destructive
    let mut vars = HashMap::new();
    vars.insert("BUNQUEUE_MCP_PROFILE".into(), "agent".into());
    let cfg = McpConfig::from_env_map(&vars).unwrap();
    assert_eq!(cfg.profile.as_deref(), Some("agent"));
    assert!(cfg.dynamic_toolsets);
    assert!(cfg.enabled_toolsets.is_empty());
    assert_eq!(cfg.confirm_mode, ConfirmMode::Destructive);

    // 2. Fail-closed non-loopback HTTP refusal without BUNQUEUE_MCP_HTTP_TOKEN
    let mut bad = HashMap::new();
    bad.insert("BUNQUEUE_MCP_TRANSPORT".into(), "http".into());
    bad.insert("BUNQUEUE_MCP_HTTP_HOST".into(), "0.0.0.0".into());
    assert!(McpConfig::from_env_map(&bad).is_err());

    // 3. Exact BUNQUEUE_MCP_HTTP_* env vars
    let mut hvars = HashMap::new();
    hvars.insert("BUNQUEUE_MCP_TRANSPORT".into(), "http".into());
    hvars.insert("BUNQUEUE_MCP_HTTP_HOST".into(), "0.0.0.0".into());
    hvars.insert("BUNQUEUE_MCP_HTTP_PORT".into(), "7788".into());
    hvars.insert("BUNQUEUE_MCP_HTTP_PATH".into(), "/custom/mcp/".into());
    hvars.insert("BUNQUEUE_MCP_HTTP_TOKEN".into(), "tok-a, tok-b".into());
    hvars.insert("BUNQUEUE_MCP_HTTP_MAX_SESSIONS".into(), "42".into());
    hvars.insert("BUNQUEUE_MCP_HTTP_SESSION_TTL_MS".into(), "90000".into());
    hvars.insert(
        "BUNQUEUE_MCP_HTTP_ALLOWED_HOSTS".into(),
        "api.example.com:7788,mcp.local".into(),
    );
    hvars.insert(
        "BUNQUEUE_MCP_HTTP_ALLOWED_ORIGINS".into(),
        "https://app.example.com".into(),
    );
    hvars.insert("BUNQUEUE_MCP_TOOLSETS".into(), "dynamic".into());
    hvars.insert("BUNQUEUE_MCP_CONFIRM".into(), "destructive".into());
    let hcfg = McpConfig::from_env_map(&hvars).unwrap();
    assert_eq!(hcfg.transport, McpTransport::Http);
    assert_eq!(hcfg.host, "0.0.0.0");
    assert_eq!(hcfg.port, 7788);
    assert_eq!(hcfg.path, "/custom/mcp");
    assert_eq!(hcfg.effective_auth_tokens(), vec!["tok-a", "tok-b"]);
    assert_eq!(hcfg.max_sessions, 42);
    assert_eq!(hcfg.session_ttl_ms, 90_000);
    assert_eq!(hcfg.allowed_hosts, vec!["api.example.com:7788", "mcp.local"]);
    assert_eq!(hcfg.allowed_origins, vec!["https://app.example.com"]);
    assert!(hcfg.dynamic_toolsets && hcfg.enabled_toolsets.is_empty());
    assert_eq!(hcfg.confirm_mode, ConfirmMode::Destructive);
}

#[tokio::test]
async fn streamable_http_host_origin_auth_session_sse_and_capacity_contract() {
    let engine = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let mcp_cfg = McpConfig {
        transport: McpTransport::Http,
        host: "127.0.0.1".into(),
        port: 0,
        path: "/mcp".into(),
        auth_tokens: vec!["tok-1".into(), "tok-2".into()],
        allowed_hosts: vec!["trusted.local".into()],
        allowed_origins: vec!["https://app.example.com".into()],
        max_sessions: 1,
        ..McpConfig::default()
    };
    let ctx = Arc::new(McpContext::new(mcp_cfg, ClientTransport::Embedded(engine)).unwrap());
    let http = start_http_mcp_server(Arc::clone(&ctx)).await.unwrap();
    let base = format!("http://{}", http.local_addr);
    let client = reqwest::Client::new();

    // 1. Bad Host on wrong path MUST return 403 JSON-RPC BEFORE path 404!
    let r403_host = client
        .post(format!("{base}/wrong"))
        .header("Host", "evil.example.com:6791")
        .send()
        .await
        .unwrap();
    assert_eq!(r403_host.status(), StatusCode::FORBIDDEN);
    assert_eq!(r403_host.json::<Value>().await.unwrap()["jsonrpc"], "2.0");

    // 2. Wrong port in Host header -> 403
    let r403_port = client
        .post(format!("{base}/mcp"))
        .header("Host", "127.0.0.1:9999")
        .send()
        .await
        .unwrap();
    assert_eq!(r403_port.status(), StatusCode::FORBIDDEN);

    // 3. Disallowed Origin -> 403; allowed Origin passes through to 401 auth
    let r403_orig = client
        .post(format!("{base}/mcp"))
        .header("Origin", "https://evil.example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(r403_orig.status(), StatusCode::FORBIDDEN);

    let r401_allowed_orig = client
        .post(format!("{base}/mcp"))
        .header("Origin", "https://app.example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(r401_allowed_orig.status(), StatusCode::UNAUTHORIZED);
    assert!(
        r401_allowed_orig
            .headers()
            .get("www-authenticate")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("Bearer")
    );

    // 4. Valid Host, wrong path -> 404 JSON-RPC
    let r404 = client.post(format!("{base}/wrong")).send().await.unwrap();
    assert_eq!(r404.status(), StatusCode::NOT_FOUND);
    assert_eq!(r404.json::<Value>().await.unwrap()["jsonrpc"], "2.0");

    // 5. PUT -> 405 + Allow: GET, POST, DELETE
    let r405 = client
        .put(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-2")
        .send()
        .await
        .unwrap();
    assert_eq!(r405.status(), StatusCode::METHOD_NOT_ALLOWED);
    let allow = r405.headers().get("allow").unwrap().to_str().unwrap();
    assert!(allow.contains("GET") && allow.contains("POST") && allow.contains("DELETE"));

    // 6. POST non-initialize without Mcp-Session-Id -> 400; GET without Mcp-Session-Id -> 400
    let r400_post = client
        .post(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r400_post.status(), StatusCode::BAD_REQUEST);

    let r400_get = client
        .get(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .send()
        .await
        .unwrap();
    assert_eq!(r400_get.status(), StatusCode::BAD_REQUEST);

    // 7. Unknown Mcp-Session-Id -> 404 EVEN ON initialize!
    let r404_sid = client
        .post(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .header("Mcp-Session-Id", "unknown-sid")
        .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "initialize" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r404_sid.status(), StatusCode::NOT_FOUND);

    // 8. Valid initialize -> 200 + Mcp-Session-Id
    let r200 = client
        .post(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .json(&json!({ "jsonrpc": "2.0", "id": 3, "method": "initialize" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r200.status(), StatusCode::OK);
    let sid = r200
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // 9. Capacity limit (max_sessions = 1) -> 503 + Retry-After: 1
    let r503 = client
        .post(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .json(&json!({ "jsonrpc": "2.0", "id": 4, "method": "initialize" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r503.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r503.headers().get("retry-after").unwrap(), "1");

    // 10. GET with valid Mcp-Session-Id -> 200 text/event-stream
    let r_sse = client
        .get(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .header("Mcp-Session-Id", &sid)
        .send()
        .await
        .unwrap();
    assert_eq!(r_sse.status(), StatusCode::OK);
    assert!(
        r_sse
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/event-stream")
    );
    drop(r_sse);

    // 11. DELETE closes session -> 204; subsequent call gets 404
    let r_del = client
        .delete(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .header("Mcp-Session-Id", &sid)
        .send()
        .await
        .unwrap();
    assert_eq!(r_del.status(), StatusCode::NO_CONTENT);
    let r_gone = client
        .post(format!("{base}/mcp"))
        .header("Authorization", "Bearer tok-1")
        .header("Mcp-Session-Id", &sid)
        .json(&json!({ "jsonrpc": "2.0", "id": 5, "method": "ping" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_gone.status(), StatusCode::NOT_FOUND);

    http.stop();

    // 12. Non-loopback host (0.0.0.0) MUST still enforce Host & Origin allowlists!
    let nl_engine = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let nl_cfg = McpConfig {
        transport: McpTransport::Http,
        host: "0.0.0.0".into(),
        port: 0,
        path: "/mcp".into(),
        auth_tokens: vec!["nl-tok".into()],
        allowed_hosts: vec!["api.example.com".into()],
        allowed_origins: vec!["https://console.example.com".into()],
        ..McpConfig::default()
    };
    let nl_ctx = Arc::new(McpContext::new(nl_cfg, ClientTransport::Embedded(nl_engine)).unwrap());
    let nl_http = start_http_mcp_server(nl_ctx).await.unwrap();
    let nl_base = format!("http://127.0.0.1:{}", nl_http.local_addr.port());
    let nl_bad_host = client
        .post(format!("{nl_base}/mcp"))
        .header("Host", "attacker.example.com:80")
        .header("Authorization", "Bearer nl-tok")
        .send()
        .await
        .unwrap();
    assert_eq!(nl_bad_host.status(), StatusCode::FORBIDDEN);
    let nl_ok_host = client
        .post(format!("{nl_base}/mcp"))
        .header("Host", "api.example.com:80")
        .header("Origin", "https://console.example.com")
        .header("Authorization", "Bearer nl-tok")
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }))
        .send()
        .await
        .unwrap();
    assert_eq!(nl_ok_host.status(), StatusCode::OK);
    nl_http.stop();
}
