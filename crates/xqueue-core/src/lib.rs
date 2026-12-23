//! Pure domain types, ultra-compact arena structures, indexed 4-ary heaps,
//! group scheduler, limiters, DLQ, dedup, Relay store, and Protocol v3 MessagePack codec.

pub mod codec;
pub mod dedup;
pub mod dlq;
pub mod error;
pub mod group;
pub mod heap;
pub mod id;
pub mod limiter;
pub mod metrics;
pub mod relay;
pub mod slab;
pub mod types;
pub mod validation;

pub use error::{ConfigError, ErrorCode, RelayError, RelayErrorCode, XQueueError};
pub use id::{
    CompactJobId, GroupSym, NameId, QueueId, SlotKey, SymbolInterner, TagId, fnv1a_32,
    generate_job_id, generate_job_id_for_shard, generate_uuid_v7_string, now_ms, shard_count,
    shard_index,
};
pub use slab::{JobExtras, JobFlags, JobLocation, JobLocationKind, JobRecord, JobSlab};
pub use types::*;
