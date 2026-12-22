//! `xqueue-server`: Protocol v3 TCP/TLS/Unix server, HTTP/REST/SSE/WebSocket API,
//! security/TLS hot-reload, CloudAgent, and single composition root (`boot_server`).

pub mod bootstrap;
pub mod cloud;
pub mod config;
pub mod http;
pub mod security;
pub mod tcp;
pub mod tcp_dispatch;

pub use bootstrap::{ServerHandle, boot_server};
pub use config::{CliConfigOverrides, ServerConfig, StorageDriverChoice};
