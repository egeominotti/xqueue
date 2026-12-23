//! Core JSON-RPC 2.0 MCP message dispatcher shared by stdio and Streamable HTTP transports.

use crate::handlers::McpContext;
use serde_json::{Value, json};
use std::collections::HashSet;

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

/// Core JSON-RPC 2.0 dispatcher shared identically by `stdio` and Streamable HTTP transports.
pub async fn handle_jsonrpc_message(
    ctx: &McpContext,
    msg: Value,
    session_toolsets: &mut HashSet<String>,
) -> Option<Value> {
    let id = msg.get("id").cloned();
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let params = msg
        .get("params")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    // JSON-RPC notifications have no `id` and expect no reply
    if method.starts_with("notifications/") && id.is_none() {
        return None;
    }

    let result: Result<Value, (i32, String)> = match method {
        "initialize" => Ok(json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {
                "tools": { "listChanged": true },
                "resources": { "subscribe": false, "listChanged": false },
                "prompts": { "listChanged": false },
            },
            "serverInfo": {
                "name": "xqueue-mcp",
                "version": env!("CARGO_PKG_VERSION"),
            }
        })),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({
            "tools": ctx.list_visible_tools(session_toolsets),
        })),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_error(id, -32602, "Missing tool name"));
            };
            let args = params
                .get("arguments")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            Ok(ctx.call_tool(name, &args, session_toolsets).await)
        }
        "resources/list" => Ok(json!({
            "resources": ctx.list_resources(),
        })),
        "resources/templates/list" => Ok(json!({
            "resourceTemplates": ctx.list_resource_templates(),
        })),
        "resources/read" => {
            let Some(uri) = params.get("uri").and_then(Value::as_str) else {
                return Some(rpc_error(id, -32602, "Missing resource uri"));
            };
            ctx.read_resource(uri)
                .await
                .map_err(|e| (-32002, e.to_string()))
        }
        "prompts/list" => Ok(json!({
            "prompts": ctx.list_prompts(),
        })),
        "prompts/get" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_error(id, -32602, "Missing prompt name"));
            };
            let args = params
                .get("arguments")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            ctx.get_prompt(name, &args)
                .await
                .map_err(|e| (-32602, e.to_string()))
        }
        other => Err((-32601, format!("Method not found: '{other}'"))),
    };

    let req_id = id?;
    Some(match result {
        Ok(res) => json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": res,
        }),
        Err((code, message)) => json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "error": { "code": code, "message": message },
        }),
    })
}

pub(super) fn rpc_error(id: Option<Value>, code: i32, msg: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.unwrap_or(Value::Null),
        "error": { "code": code, "message": msg },
    })
}
