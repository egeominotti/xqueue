//! Connection configuration and unsolicited broker push frame types.

use std::path::PathBuf;

const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_COMMAND_TIMEOUT_MS: u64 = 60_000;

/// Connection configuration for TCP / TLS / Unix socket client mode.
#[derive(Debug, Clone)]
pub struct ConnectionOptions {
    pub host: String,
    pub port: u16,
    pub socket_path: Option<PathBuf>,
    pub token: Option<String>,
    pub tls: bool,
    pub tls_server_name: Option<String>,
    pub tls_ca_file: Option<PathBuf>,
    pub connect_timeout_ms: u64,
    pub command_timeout_ms: u64,
    pub auto_reconnect: bool,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 6789,
            socket_path: None,
            token: None,
            tls: false,
            tls_server_name: None,
            tls_ca_file: None,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            command_timeout_ms: DEFAULT_COMMAND_TIMEOUT_MS,
            auto_reconnect: true,
        }
    }
}

/// Unsolicited frames pushed by the broker (`event`, `stream`, `streamEnd`, `relayMessage`, `relayLag`).
#[derive(Debug, Clone)]
pub struct UnsolicitedFrame {
    pub frame_type: String,
    pub payload: serde_json::Value,
}
