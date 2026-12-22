//! `xqueue-mcp`: Native Rust MCP server (`stdio` + Streamable HTTP) with all 79 primary +
//! 3 opt-in workflow + 3 dynamic discovery meta-tools, 5 resources, 2 URI templates, 3 prompts,
//! `agent` profile, destructive confirm guards, and `--doctor`.

pub mod handlers;
pub mod policy;
pub mod server;

pub use handlers::McpContext;
pub use policy::{
    ALL_TOOLS, ALL_TOOLSETS, ConfirmMode, DYNAMIC_META_TOOLS, McpConfig, McpTransport, ToolSpec,
};
pub use server::{
    McpHttpHandle, handle_jsonrpc_message, run_mcp_doctor, run_stdio_server, start_http_mcp_server,
};
