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
    generate_job_id, generate_job_id_at, generate_job_id_for_shard, generate_job_id_from_ts_seq,
    generate_uuid_v7_batch_u128, generate_uuid_v7_string, generate_uuid_v7_string_at, now_ms,
    shard_count, shard_index,
};
pub use slab::{
    CompactBytes, CompactStr, JobExtras, JobFlags, JobLocation, JobLocationKind, JobRecord,
    JobSlab,
};
pub use types::*;

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

static ALLOC_GC_HOOK: OnceLock<fn(bool)> = OnceLock::new();
static ALLOC_GC_EPOCH: AtomicU64 = AtomicU64::new(0);

/// Register a binary-provided allocator purge callback (e.g. `mimalloc::mi_collect`).
pub fn set_allocator_gc_hook(hook: fn(bool)) {
    let _ = ALLOC_GC_HOOK.set(hook);
}

/// Invoke the registered allocator purge callback on the calling thread, if any.
#[inline]
pub fn trigger_allocator_gc(force: bool) {
    if let Some(hook) = ALLOC_GC_HOOK.get() {
        hook(force);
    }
}

/// Increment global GC epoch so worker threads run forced heap collection on next idle/tick.
#[inline]
pub fn bump_gc_epoch() -> u64 {
    ALLOC_GC_EPOCH.fetch_add(1, Ordering::AcqRel) + 1
}

/// Read current global GC epoch.
#[inline]
pub fn gc_epoch() -> u64 {
    ALLOC_GC_EPOCH.load(Ordering::Acquire)
}
