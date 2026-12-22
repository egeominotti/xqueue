//! `--doctor [--json]` diagnostics probing broker reachability, config, and workflow DB.

use crate::policy::{ALL_TOOLS, ConfirmMode, McpConfig, McpTransport};
use xqueue_client::{ClientTransport, ConnectionOptions};

/// Run `--doctor [--json]` diagnostics probing broker reachability, auth, config, and workflow DB.
pub async fn run_mcp_doctor(cfg: &McpConfig) -> serde_json::Value {
    let config_valid = cfg.validate().is_ok();
    let broker_ok = ClientTransport::connect_tcp(ConnectionOptions {
        host: cfg.broker_host.clone(),
        port: cfg.broker_port,
        socket_path: cfg.broker_socket.clone(),
        token: cfg.broker_token.clone(),
        connect_timeout_ms: 2_000,
        command_timeout_ms: 2_000,
        auto_reconnect: false,
        ..Default::default()
    })
    .await
    .is_ok();
    let workflow_db_ok = match &cfg.workflow_db {
        None => true,
        Some(p) => xqueue_workflow::SqliteWorkflowStore::open(p).is_ok(),
    };
    serde_json::json!({
        "ok": config_valid && broker_ok && workflow_db_ok,
        "transport": match cfg.transport {
            McpTransport::Stdio => "stdio",
            McpTransport::Http => "http",
        },
        "configValid": config_valid,
        "brokerReachable": broker_ok,
        "broker": format!("{}:{}", cfg.broker_host, cfg.broker_port),
        "workflowDbOk": workflow_db_ok,
        "confirmMode": if cfg.confirm_mode == ConfirmMode::Destructive { "destructive" } else { "off" },
        "toolCount": ALL_TOOLS.len(),
    })
}
