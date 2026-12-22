//! Dynamic toolset allowlist enforcement, full tool parameter/option forwarding, and
//! real SSRF-validated background HTTP handler worker tests.

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use xqueue_client::ClientTransport;
use xqueue_engine::{EngineConfig, ShardedMemoryEngine};
use xqueue_mcp::{McpConfig, McpContext, handle_jsonrpc_message};

async fn call_tool(
    ctx: &McpContext,
    ts: &mut HashSet<String>,
    id: u64,
    name: &str,
    arguments: Value,
) -> Value {
    handle_jsonrpc_message(
        ctx,
        json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": { "name": name, "arguments": arguments } }),
        ts,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn dynamic_toolset_enforcement_and_parameter_option_parity() {
    let engine = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let mut vars = HashMap::new();
    vars.insert("BUNQUEUE_MCP_PROFILE".into(), "agent".into());
    let cfg = McpConfig::from_env_map(&vars).unwrap();
    let ctx = McpContext::new(cfg.clone(), ClientTransport::Embedded(engine)).unwrap();
    let mut ts = cfg.enabled_toolsets.clone();

    // 1. Agent starts with ONLY 3 dynamic meta-tools visible
    let list0 = handle_jsonrpc_message(
        &ctx,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
        &mut ts,
    )
    .await
    .unwrap();
    assert_eq!(list0["result"]["tools"].as_array().unwrap().len(), 3);

    // 2. bunqueue_find_tools reads `request`
    let found = call_tool(&ctx, &mut ts, 2, "bunqueue_find_tools", json!({ "request": "dead letter queue" })).await;
    assert_eq!(found["result"]["isError"], false);
    assert!(found["result"]["structuredContent"]["toolsets"].as_array().unwrap().iter().any(|v| v == "dlq"));

    // 3. bunqueue_call_tool rejects tools from non-enabled toolsets
    let blocked = call_tool(
        &ctx,
        &mut ts,
        3,
        "bunqueue_call_tool",
        json!({ "name": "bunqueue_add_job", "arguments": { "queue": "q", "name": "j", "data": {} } }),
    )
    .await;
    assert_eq!(blocked["result"]["isError"], true);
    assert!(blocked["result"]["content"][0]["text"].as_str().unwrap().contains("not loaded"));

    // 4. Enable toolsets and test ALL fixed params & options
    let en = call_tool(
        &ctx,
        &mut ts,
        4,
        "bunqueue_enable_toolsets",
        json!({ "toolsets": ["jobs", "processing", "flows", "dlq", "cron", "workers"] }),
    )
    .await;
    assert_eq!(en["result"]["isError"], false);

    let add1 = call_tool(
        &ctx,
        &mut ts,
        5,
        "bunqueue_add_job",
        json!({
            "queue": "work", "name": "email", "data": { "to": "a@b.com" },
            "timeout": 15000, "tags": ["vip"], "removeOnComplete": { "count": 50 },
            "backoff": { "type": "fixed", "delay": 500 },
            "deduplication": { "id": "dedup-1", "ttl": 60000 }
        }),
    )
    .await;
    assert_eq!(add1["result"]["isError"], false);
    let jid1 = add1["result"]["structuredContent"]["jobId"].as_str().unwrap().to_string();
    let got1 = call_tool(&ctx, &mut ts, 6, "bunqueue_get_job", json!({ "jobId": jid1 })).await;
    assert_eq!(got1["result"]["structuredContent"]["job"]["timeout"], 15000);
    assert_eq!(got1["result"]["structuredContent"]["job"]["tags"], json!(["vip"]));

    // Pull batch with timeoutMs + owner + lockTtl -> heartbeat_batch & ack_job_batch with jobIds + tokens
    let _ = call_tool(&ctx, &mut ts, 7, "bunqueue_add_job", json!({ "queue": "work", "name": "e2", "data": {} })).await;
    let pulled = call_tool(
        &ctx,
        &mut ts,
        8,
        "bunqueue_pull_job_batch",
        json!({ "queue": "work", "count": 2, "timeoutMs": 50, "owner": "w1", "lockTtl": 30000 }),
    )
    .await;
    let jobs = pulled["result"]["structuredContent"]["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 2);
    let ids: Vec<String> = jobs.iter().map(|j| j["id"].as_str().unwrap().to_string()).collect();
    let toks: Vec<String> = jobs.iter().map(|j| j["token"].as_str().unwrap().to_string()).collect();

    let hb = call_tool(&ctx, &mut ts, 9, "bunqueue_job_heartbeat_batch", json!({ "jobIds": ids, "tokens": toks })).await;
    assert_eq!(hb["result"]["structuredContent"]["acknowledged"], 2);
    let ackb = call_tool(&ctx, &mut ts, 10, "bunqueue_ack_job_batch", json!({ "jobIds": ids, "tokens": toks })).await;
    assert_eq!(ackb["result"]["structuredContent"]["success"], true);
    assert_eq!(ackb["result"]["structuredContent"]["count"], 2);

    // Fail unrecoverable -> DLQ filter (limit, offset, reason)
    let _ = call_tool(&ctx, &mut ts, 11, "bunqueue_add_job", json!({ "queue": "dlq-q", "name": "bad", "data": {}, "attempts": 5 })).await;
    let p_dlq = call_tool(&ctx, &mut ts, 12, "bunqueue_pull_job", json!({ "queue": "dlq-q", "timeoutMs": 10, "owner": "w2", "lockTtl": 20000 })).await;
    let fid = p_dlq["result"]["structuredContent"]["job"]["id"].as_str().unwrap();
    let ftok = p_dlq["result"]["structuredContent"]["token"].as_str().unwrap();
    let _ = call_tool(&ctx, &mut ts, 13, "bunqueue_fail_job", json!({ "jobId": fid, "token": ftok, "error": "fatal", "unrecoverable": true })).await;
    let dlq = call_tool(&ctx, &mut ts, 14, "bunqueue_get_dlq", json!({ "queue": "dlq-q", "limit": 5, "offset": 0, "reason": "explicit_fail" })).await;
    assert_eq!(dlq["result"]["structuredContent"]["count"], 1);

    // Cron options (timezone, maxLimit, preventOverlap, skipMissedOnRestart, skipIfNoWorker, jobOptions)
    let cron = call_tool(
        &ctx,
        &mut ts,
        15,
        "bunqueue_add_cron",
        json!({
            "name": "daily", "queue": "reports", "data": { "k": 1 },
            "schedule": "0 9 * * *", "timezone": "Europe/Rome",
            "maxLimit": 10, "preventOverlap": true, "skipMissedOnRestart": true,
            "skipIfNoWorker": true, "attempts": 4, "timeout": 5000
        }),
    )
    .await;
    assert_eq!(cron["result"]["isError"], false);
    assert_eq!(cron["result"]["structuredContent"]["cron"]["timezone"], "Europe/Rome");
    assert_eq!(cron["result"]["structuredContent"]["cron"]["maxLimit"], 10);

    // Flows: queueName + opts + bunqueue_get_children_values(parentJobId)
    let flow = call_tool(
        &ctx,
        &mut ts,
        16,
        "bunqueue_add_flow_chain",
        json!({
            "steps": [
                { "name": "s1", "queueName": "fq", "data": { "n": 1 }, "opts": { "priority": 5 } },
                { "name": "s2", "queueName": "fq", "data": { "n": 2 }, "opts": { "priority": 3 } }
            ]
        }),
    )
    .await;
    assert_eq!(flow["result"]["isError"], false);
    let fids = flow["result"]["structuredContent"]["ids"].as_array().unwrap();
    let children = call_tool(&ctx, &mut ts, 17, "bunqueue_get_children_values", json!({ "parentJobId": fids[1] })).await;
    assert_eq!(children["result"]["isError"], false);
    assert_eq!(children["result"]["structuredContent"]["parentJobId"], fids[1]);

    // SSRF rejection by default
    let ssrf = call_tool(&ctx, &mut ts, 18, "bunqueue_register_handler", json!({ "queue": "h1", "url": "http://127.0.0.1:9999/hook", "method": "POST" })).await;
    assert_eq!(ssrf["result"]["isError"], true);
}

#[tokio::test]
async fn real_http_handler_worker_executes_and_unregisters_by_queue() {
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/hook",
            post(|State(s): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                s.lock().await.push(body.clone());
                Json(json!({ "handled": true, "echo": body }))
            }),
        )
        .with_state(Arc::clone(&seen));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let engine = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let cfg = McpConfig { allow_private_handlers: true, ..McpConfig::default() };
    let ctx = McpContext::new(cfg.clone(), ClientTransport::Embedded(engine)).unwrap();
    let mut ts = cfg.enabled_toolsets.clone();

    let reg = call_tool(
        &ctx,
        &mut ts,
        1,
        "bunqueue_register_handler",
        json!({
            "queue": "auto-http",
            "url": format!("http://{addr}/hook"),
            "method": "POST",
            "headers": { "X-Api-Key": "secret-123" },
            "body": { "wrapped": "{{data.msg}}", "id": "{{job.id}}" },
            "timeoutMs": 5000
        }),
    )
    .await;
    assert_eq!(reg["result"]["isError"], false);

    let listed = call_tool(&ctx, &mut ts, 2, "bunqueue_list_handlers", json!({})).await;
    assert_eq!(listed["result"]["structuredContent"]["handlers"][0]["handler"]["headers"]["X-Api-Key"], "[REDACTED]");

    let added = call_tool(&ctx, &mut ts, 3, "bunqueue_add_job", json!({ "queue": "auto-http", "name": "ping", "data": { "msg": "hello" } })).await;
    let jid = added["result"]["structuredContent"]["jobId"].as_str().unwrap().to_string();
    let waited = call_tool(&ctx, &mut ts, 4, "bunqueue_wait_for_job", json!({ "jobId": jid, "timeoutMs": 5000 })).await;
    assert_eq!(waited["result"]["structuredContent"]["completed"], true);
    assert_eq!(waited["result"]["structuredContent"]["result"]["status"], 200);
    assert_eq!(seen.lock().await[0]["wrapped"], "hello");

    let unreg = call_tool(&ctx, &mut ts, 5, "bunqueue_unregister_handler", json!({ "queue": "auto-http" })).await;
    assert_eq!(unreg["result"]["structuredContent"]["removed"], true);
    srv_task.abort();
}
