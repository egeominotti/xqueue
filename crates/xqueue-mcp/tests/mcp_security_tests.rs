//! Regression tests for MCP policy & security invariants:
//! - `xqueue_retry_completed` with `"jobId": null`, `""`, or non-string MUST require confirmation
//! - Static `XQUEUE_MCP_TOOLSETS` (`dynamic_toolsets: false`) MUST block dynamic meta-tools

use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::sync::Arc;
use xqueue_client::ClientTransport;
use xqueue_engine::{EngineConfig, ShardedMemoryEngine};
use xqueue_mcp::handlers::McpContext;
use xqueue_mcp::policy::{ConfirmMode, McpConfig, find_tool_spec, requires_confirmation};

#[test]
fn test_retry_completed_null_empty_or_non_string_job_id_requires_confirmation() {
    let spec = find_tool_spec("xqueue_retry_completed").expect("spec exists");

    for bad_args in [
        json!({ "queue": "orders" }),
        json!({ "queue": "orders", "jobId": null }),
        json!({ "queue": "orders", "jobId": "" }),
        json!({ "queue": "orders", "jobId": 123 }),
        json!({ "queue": "orders", "id": null }),
        json!({ "queue": "orders", "id": "" }),
    ] {
        let map = bad_args.as_object().unwrap();
        assert!(
            requires_confirmation(spec, ConfirmMode::Destructive, map),
            "expected confirmation required for args: {bad_args}"
        );
    }

    // Valid single-job retry with non-empty string jobId is exempt from bulk confirmation.
    let single = json!({ "queue": "orders", "jobId": "job-123" });
    assert!(
        !requires_confirmation(spec, ConfirmMode::Destructive, single.as_object().unwrap()),
        "single-job retry_completed should not require bulk confirmation"
    );
}

#[tokio::test]
async fn test_static_toolsets_blocks_dynamic_meta_tools() {
    let eng = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));
    let cfg = McpConfig {
        dynamic_toolsets: false,
        enabled_toolsets: HashSet::from(["jobs".to_string()]),
        ..McpConfig::default()
    };
    let mut session_toolsets = cfg.enabled_toolsets.clone();

    let ctx = McpContext::new(cfg, ClientTransport::Embedded(eng)).unwrap();

    // Attempt to bypass static toolset restriction via `xqueue_enable_toolsets`
    let enable_args: Map<String, Value> =
        serde_json::from_value(json!({ "toolsets": ["queues", "dlq"] })).unwrap();
    let res = ctx
        .call_tool("xqueue_enable_toolsets", &enable_args, &mut session_toolsets)
        .await;
    assert_eq!(
        res["isError"], true,
        "xqueue_enable_toolsets must be blocked when dynamic_toolsets is false: {res}"
    );
    assert!(
        !session_toolsets.contains("queues") && !session_toolsets.contains("dlq"),
        "session_toolsets must not be mutated when dynamic_toolsets is false"
    );

    // `xqueue_call_tool` and `xqueue_find_tools` must also be blocked when dynamic_toolsets is false.
    let call_args: Map<String, Value> =
        serde_json::from_value(json!({ "name": "xqueue_obliterate", "arguments": { "queue": "q" } })).unwrap();
    let res2 = ctx
        .call_tool("xqueue_call_tool", &call_args, &mut session_toolsets)
        .await;
    assert_eq!(
        res2["isError"], true,
        "xqueue_call_tool must be blocked when dynamic_toolsets is false: {res2}"
    );

    let find_args: Map<String, Value> =
        serde_json::from_value(json!({ "query": "queue" })).unwrap();
    let res3 = ctx
        .call_tool("xqueue_find_tools", &find_args, &mut session_toolsets)
        .await;
    assert_eq!(
        res3["isError"], true,
        "xqueue_find_tools must be blocked when dynamic_toolsets is false: {res3}"
    );
}
