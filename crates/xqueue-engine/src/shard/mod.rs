//! Per-shard queue storage and processing shard state.
//!
//! Each `QueueShard` is guarded by a `parking_lot::RwLock` (sync, nanosecond acquisition,
//! zero `await` inside critical sections!).

pub mod client_jobs;
pub mod job_index;
pub mod processing_shard;
pub mod queue_data;
pub mod queue_shard;

pub use client_jobs::ShardedClientJobs;
pub use job_index::ShardedJobIndex;
pub use processing_shard::{ActiveJobEntry, ProcessingShard};
pub use queue_data::QueueData;
pub use queue_shard::QueueShard;
