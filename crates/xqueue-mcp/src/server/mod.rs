//! JSON-RPC 2.0 MCP Server supporting `stdio` AND Streamable HTTP (`127.0.0.1:6791/mcp`)
//! with fail-closed non-loopback auth enforcement, Host/Origin 403 before path 404,
//! constant-time Bearer 401 + WWW-Authenticate, GET SSE stream, method 405 + Allow,
//! per-session state (`maxSessions=100`, `sessionTtlMs=30m`, 4 MiB cap), and `--doctor`.

mod doctor;
mod http;
mod http_security;
mod rpc;
mod stdio;

pub use doctor::run_mcp_doctor;
pub use http::{McpHttpHandle, SessionState, start_http_mcp_server};
pub use rpc::handle_jsonrpc_message;
pub use stdio::run_stdio_server;
