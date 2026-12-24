//! High-performance Tokio Protocol v3 TCP / TLS / Unix Domain Socket Server.
//!
//! Features:
//! - 4-byte BE length-prefixed MessagePack framing (16 KiB pre-auth cap -> 64 MiB post-auth cap)
//! - Pipelined command dispatch with per-connection `Semaphore(50)` and `64 MiB` outbound write queue cap
//! - Auth timeout (`TCP_AUTH_TIMEOUT_MS`), 5 failed auth disconnect, constant-time SHA-256 verification
//! - Settlement command rate-limit bypass
//! - All 6 live transport subscription commands (`SubscribeEvents` w/ `lastEventId` replay,
//!   `UnsubscribeEvents`, `SubscribeJobStream`, `UnsubscribeJobStream`, `RelaySubscribe`,
//!   `RelayUnsubscribe`) with strict ACK-before-unsolicited-frame ordering
//! - Graceful drain & disconnect client job release

mod connection;
mod server;
mod sub_events;
mod sub_relay;
mod sub_relay_encode;
mod sub_stream;
#[cfg(target_os = "linux")]
mod uring;
mod writer;

pub use server::{TcpServerConfig, TcpServerHandle, start_tcp_server};
