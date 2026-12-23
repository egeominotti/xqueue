//! Compact identifiers, FNV-1a sharding, generational arena keys, and symbol interning.

mod interner;
mod job_id;

pub use interner::{GroupSym, NameId, QueueId, SlotKey, SymbolInterner, TagId};
pub use job_id::{
    CompactJobId, fnv1a_32, generate_job_id, generate_job_id_for_shard, generate_uuid_v7_string,
    generate_uuid_v7_u128, now_ms, shard_count, shard_index,
};
