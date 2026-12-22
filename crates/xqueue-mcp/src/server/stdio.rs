//! Stdio JSON-RPC 2.0 transport for `xqueue-mcp`.

use super::rpc::{handle_jsonrpc_message, rpc_error};
use crate::handlers::McpContext;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use xqueue_core::error::{XQueueError, XResult};

/// Run the MCP server in `stdio` mode (strictly JSON-RPC on stdout; diagnostics on stderr).
pub async fn run_stdio_server(ctx: Arc<McpContext>) -> XResult<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut lines = BufReader::new(stdin).lines();
    let mut toolsets = ctx.config.enabled_toolsets.clone();

    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err = rpc_error(None, -32700, &format!("Parse error: {e}"));
                let _ = stdout.write_all(format!("{err}\n").as_bytes()).await;
                let _ = stdout.flush().await;
                continue;
            }
        };
        if let Some(reply) = handle_jsonrpc_message(&ctx, msg, &mut toolsets).await {
            let line_out = format!("{reply}\n");
            stdout
                .write_all(line_out.as_bytes())
                .await
                .map_err(|e| XQueueError::Internal(e.to_string()))?;
            stdout
                .flush()
                .await
                .map_err(|e| XQueueError::Internal(e.to_string()))?;
        }
    }
    Ok(())
}
