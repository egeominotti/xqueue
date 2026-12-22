//! Pluggable persistence sink trait decoupling `ShardedMemoryEngine` from SQLite WAL.
//!
//! Pure in-memory mode uses `NoopPersistence` (zero overhead); durable SQLite mode
//! plugs in `SqliteStore` from `xqueue-storage`.

pub mod sink;
pub mod snapshot;

pub use sink::{NoopPersistence, PersistenceSink};
pub use snapshot::{
    AdmissionPersistence, PersistedGroupState, PersistedQueueState, RecoverySnapshot,
};
