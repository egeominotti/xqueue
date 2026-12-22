//! Lock-independent Native Relay manager coordinating `RelayStore`, persistence hooks,
//! live TCP subscriber fan-out, and active node connection introspection.

pub mod connections;
pub mod ops;

pub use connections::RelayConnectionInfo;

use crate::persistence::PersistenceSink;
use ahash::AHashMap;
use connections::TrackedConn;
use parking_lot::RwLock;
use std::sync::Arc;
use tokio::sync::broadcast;
use xqueue_core::relay::{RelayDeliveryEvent, RelayStore};

/// Completely decoupled from queue shard locks — never acquires `shards[N]` or `processingShards[N]`.
pub struct RelayManager {
    pub(crate) store: RwLock<RelayStore>,
    pub(crate) persistence: Arc<dyn PersistenceSink>,
    /// `(namespace, node_id) -> broadcast sender` for live inbox push frames
    pub(crate) subscribers: RwLock<AHashMap<(String, String), broadcast::Sender<RelayDeliveryEvent>>>,
    /// `(namespace, node_id) -> active TCP subscription connections`
    pub(crate) connections: RwLock<AHashMap<(String, String), Vec<TrackedConn>>>,
}

impl RelayManager {
    pub fn new(persistence: Arc<dyn PersistenceSink>) -> Self {
        Self {
            store: RwLock::new(RelayStore::new()),
            persistence,
            subscribers: RwLock::new(AHashMap::new()),
            connections: RwLock::new(AHashMap::new()),
        }
    }
}
