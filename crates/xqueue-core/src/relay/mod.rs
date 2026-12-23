//! Lock-independent Native Relay domain store & NATS-style topic matcher (`*` / `>`).
//!
//! Matches xqueue's `RelayStore` & `topicMatcher.ts` invariants:
//! - Deterministic ASCII ordering (`cmp` on bytes)
//! - Exact validation & numeric `RelayErrorCode` (-1..-6)
//! - Unexpired retained message delivery & oldest-first inbox trimming with lag reporting.

mod matcher;
mod store_delivery;
mod store_nodes;
mod store_pubsub;
mod store_query;
mod types;

pub use matcher::{
    slice_inclusive, topic_matches_pattern, validate_relay_id, validate_relay_id_ref,
    validate_relay_pattern, validate_relay_topic,
};
pub use store_nodes::RelayStore;
pub use types::*;
