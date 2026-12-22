//! Integration tests for `xqueue-mcp`: real JSON Schemas for all 85 tools, exact-target
//! destructive confirm guards, live resources, and live-backed prompts.

use serde_json::{Value, json};
use std::sync::Arc;
use tempfile::TempDir;
use xqueue_client::{ClientTransport, ConnectionOptions};
use xqueue_mcp::{ALL_TOOLS, ConfirmMode, McpConfig, McpContext, handle_jsonrpc_message};
use xqueue_server::{ServerConfig, StorageDriverChoice, boot_server};

async fn rpc(
    ctx: &McpContext,
    toolsets: &mut std::collections::HashSet<String>,
    id: u64,
    method: &str,
    params: Value,
) -> Value {
    handle_jsonrpc_message(
        ctx,
        json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }),
        toolsets,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn mcp_schemas_confirm_guard_resources_and_live_prompts() {
    assert_eq!(ALL_TOOLS.len(), 82);
    assert_eq!(ALL_TOOLS.iter().filter(|t| !t.optional).count(), 79);
    assert_eq!(ALL_TOOLS.iter().filter(|t| t.optional).count(), 3);

    let dir = TempDir::new().unwrap();
    let wf_db = dir.path().join("wf-mcp.db");
    let srv = boot_server(
        ServerConfig {
            host: "127.0.0.1".into(),
            tcp_port: 0,
            http_port: 0,
            storage_driver: StorageDriverChoice::Memory,
            ..ServerConfig::default()
        },
        false,
    )
    .await
    .unwrap();
    let tcp_port = srv.tcp_addr.unwrap().port();
    let tr = ClientTransport::connect_tcp(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: tcp_port,
        ..Default::default()
    })
    .await
    .unwrap();

    let mcp_cfg = McpConfig {
        dynamic_toolsets: true,
        confirm_mode: ConfirmMode::Destructive,
        workflow_db: Some(wf_db),
        broker_port: tcp_port,
        ..McpConfig::default()
    };
    let ctx = Arc::new(McpContext::new(mcp_cfg.clone(), tr.clone()).unwrap());
    let mut toolsets = mcp_cfg.enabled_toolsets.clone();

    // 1. Real JSON Schemas for ALL 85 tools (no placeholder additionalProperties: true!)
    let tlist = rpc(&ctx, &mut toolsets, 1, "tools/list", json!({})).await;
    let tools = tlist["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 85);
    for t in tools {
        let schema = &t["inputSchema"];
        assert_eq!(schema["type"], "object", "tool {}", t["name"]);
        assert!(schema["properties"].is_object(), "tool {}", t["name"]);
        assert_ne!(
            schema["additionalProperties"],
            json!(true),
            "placeholder schema on {}",
            t["name"]
        );
    }
    let find_tool = |n: &str| tools.iter().find(|t| t["name"] == n).unwrap();
    assert!(find_tool("bunqueue_ack_job_batch")["inputSchema"]["properties"]["jobIds"].is_object());
    assert!(
        find_tool("bunqueue_job_heartbeat_batch")["inputSchema"]["properties"]["jobIds"].is_object()
    );
    assert!(
        find_tool("bunqueue_get_children_values")["inputSchema"]["properties"]["parentJobId"]
            .is_object()
    );
    assert!(find_tool("bunqueue_pull_job")["inputSchema"]["properties"]["timeoutMs"].is_object());
    assert!(
        find_tool("bunqueue_pull_job_batch")["inputSchema"]["properties"]["lockTtl"].is_object()
    );
    assert!(find_tool("bunqueue_add_flow")["inputSchema"]["properties"]["queueName"].is_object());
    assert!(find_tool("bunqueue_find_tools")["inputSchema"]["properties"]["request"].is_object());
    assert!(
        find_tool("bunqueue_unregister_handler")["inputSchema"]["properties"]["queue"].is_object()
    );
    assert_eq!(
        find_tool("bunqueue_drain_queue")["inputSchema"]["properties"]["confirm"]["type"],
        "string"
    );

    // 2. Exact-target destructive confirm guard contract (missing / bool true / wrong -> isError: true)
    let add = rpc(
        &ctx,
        &mut toolsets,
        2,
        "tools/call",
        json!({ "name": "bunqueue_add_job", "arguments": { "queue": "ops", "name": "deploy", "data": { "v": 1 } } }),
    )
    .await;
    assert_eq!(add["result"]["isError"], false);

    let missing_confirm = rpc(
        &ctx,
        &mut toolsets,
        3,
        "tools/call",
        json!({ "name": "bunqueue_drain_queue", "arguments": { "queue": "ops" } }),
    )
    .await;
    assert_eq!(missing_confirm["result"]["isError"], true);
    assert_eq!(missing_confirm["result"]["structuredContent"]["target"], "ops");

    let bool_confirm = rpc(
        &ctx,
        &mut toolsets,
        4,
        "tools/call",
        json!({ "name": "bunqueue_drain_queue", "arguments": { "queue": "ops", "confirm": true } }),
    )
    .await;
    assert_eq!(bool_confirm["result"]["isError"], true);

    let wrong_confirm = rpc(
        &ctx,
        &mut toolsets,
        5,
        "tools/call",
        json!({ "name": "bunqueue_drain_queue", "arguments": { "queue": "ops", "confirm": "wrong" } }),
    )
    .await;
    assert_eq!(wrong_confirm["result"]["isError"], true);

    let exact_confirm = rpc(
        &ctx,
        &mut toolsets,
        6,
        "tools/call",
        json!({ "name": "bunqueue_drain_queue", "arguments": { "queue": "ops", "confirm": "ops" } }),
    )
    .await;
    assert_eq!(exact_confirm["result"]["isError"], false);
    assert_eq!(exact_confirm["result"]["structuredContent"]["removed"], 1);

    // 3. Resources: descriptions, bunqueue://queues per-state counts, URL decode, limit & state checks
    let rlist = rpc(&ctx, &mut toolsets, 7, "resources/list", json!({})).await;
    for res in rlist["result"]["resources"].as_array().unwrap() {
        assert!(res["description"].as_str().is_some_and(|s| !s.is_empty()));
    }
    let _ = rpc(
        &ctx,
        &mut toolsets,
        8,
        "tools/call",
        json!({ "name": "bunqueue_add_job", "arguments": { "queue": "team:billing", "name": "j", "data": {} } }),
    )
    .await;
    let qres = rpc(&ctx, &mut toolsets, 9, "resources/read", json!({ "uri": "bunqueue://queues" }))
        .await;
    let qparsed: Value =
        serde_json::from_str(qres["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
    let mq = qparsed
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["name"] == "team:billing")
        .unwrap();
    assert_eq!(mq["waiting"], 1);
    assert!(mq.get("active").is_some() && mq.get("paused").is_some());

    let encoded_page = rpc(
        &ctx,
        &mut toolsets,
        10,
        "resources/read",
        json!({ "uri": "bunqueue://queue/team%3Abilling/jobs/waiting/0/10" }),
    )
    .await;
    assert!(encoded_page["result"]["contents"][0]["text"]
        .as_str()
        .unwrap()
        .contains("team:billing"));

    let bad_state = rpc(
        &ctx,
        &mut toolsets,
        11,
        "resources/read",
        json!({ "uri": "bunqueue://queue/ops/jobs/bogus/0/10" }),
    )
    .await;
    assert!(bad_state["error"].is_object());

    let bad_limit = rpc(
        &ctx,
        &mut toolsets,
        12,
        "resources/read",
        json!({ "uri": "bunqueue://queue/ops/jobs/all/0/101" }),
    )
    .await;
    assert!(bad_limit["error"].is_object());

    // 4. Live-backed Prompts (health, debug, incident with optional queue)
    let p_health = rpc(
        &ctx,
        &mut toolsets,
        13,
        "prompts/get",
        json!({ "name": "bunqueue_health_check" }),
    )
    .await;
    let health_txt = p_health["result"]["messages"][0]["content"]["text"]
        .as_str()
        .unwrap();
    assert!(health_txt.contains("team:billing") && health_txt.contains("System Stats"));

    let p_debug = rpc(
        &ctx,
        &mut toolsets,
        14,
        "prompts/get",
        json!({ "name": "bunqueue_debug_failures", "arguments": { "queue": "my queue" } }),
    )
    .await;
    let debug_txt = p_debug["result"]["messages"][0]["content"]["text"]
        .as_str()
        .unwrap();
    assert!(debug_txt.contains("my queue") && debug_txt.contains("Dead Letter Queue"));

    let p_inc = rpc(
        &ctx,
        &mut toolsets,
        15,
        "prompts/get",
        json!({ "name": "bunqueue_incident_response", "arguments": { "queue": "my queue" } }),
    )
    .await;
    let inc_txt = p_inc["result"]["messages"][0]["content"]["text"]
        .as_str()
        .unwrap();
    assert!(inc_txt.contains("my queue") && inc_txt.contains("Flagged Queues"));

    tr.close();
    srv.shutdown().await.unwrap();
}
