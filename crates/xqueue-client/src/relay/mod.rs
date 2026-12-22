//! Native `RelayClient` (auto-recovery on `NodeNotRegistered`, retained dedup, coalesced `RelayAck`)
//! and edge store-and-forward `Forwarder` (`fwd:<queue>:<localId>` deterministic idempotency).

mod client;
mod forwarder;
mod inbox;

pub use client::RelayClient;
pub use forwarder::Forwarder;
