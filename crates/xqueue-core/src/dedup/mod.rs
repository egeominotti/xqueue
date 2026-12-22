//! Deduplication registry (`UniqueKeyManager`), compact LRU map, bounded FIFO ring,
//! `RemovedResultsRing` (60s TTL / 1,000 cap), and `DependencyCompletionTracker`.

mod deps;
mod fifo_ring;
mod lru;
mod unique;

pub use deps::DependencyCompletionTracker;
pub use fifo_ring::{BoundedFifoSet, RemovedResultEntry, RemovedResultsRing};
pub use lru::LruMap;
pub use unique::{UniqueKeyEntry, UniqueKeyManager};
