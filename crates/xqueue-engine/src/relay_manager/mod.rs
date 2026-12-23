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

pub(crate) type RelaySubMap = AHashMap<String, AHashMap<String, broadcast::Sender<RelayDeliveryEvent>>>;

/// Completely decoupled from queue shard locks — never acquires `shards[N]` or `processingShards[N]`.
pub struct RelayManager {
    pub(crate) store: RwLock<RelayStore>,
    pub(crate) persistence: Arc<dyn PersistenceSink>,
    /// `namespace -> node_id -> broadcast sender` (zero-alloc 2-level lookup on publish!)
    pub(crate) subscribers: RwLock<RelaySubMap>,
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
