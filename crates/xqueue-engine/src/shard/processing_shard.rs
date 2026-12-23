//! Processing shard holding currently active jobs, lease tokens, and retired generations.

use ahash::AHashMap;
use xqueue_core::dedup::{BoundedFifoSet, LruMap};
use xqueue_core::{CompactJobId, CompactStr, GroupSym, JobLock, JobRecord};

/// An active in-flight job stored in a `ProcessingShard`.
pub struct ActiveJobEntry {
    pub record: JobRecord,
    pub queue_name: CompactStr,
    pub lock: Option<JobLock>,
    pub delivery_gen: u32,
    pub client_id: Option<CompactStr>,
    pub group_sym: Option<GroupSym>,
}

/// Processing shard holding currently active jobs, lease tokens, and retired timeout/stall generations.
pub struct ProcessingShard {
    pub active: AHashMap<CompactJobId, ActiveJobEntry>,
    /// Two-phase stall detection: active jobs seen stalled once, awaiting 2nd pass confirm.
    pub stalled_candidates: AHashMap<CompactJobId, i64>,
    /// Lease tokens belonging to timed-out or retired cron generations (for idempotent `already-finalized`).
    pub retired_timeout_tokens: LruMap<CompactJobId, CompactJobId>,
    /// Guard tokens for stall-retried jobs (allows classifying late ACK as `already-finalized`).
    pub stall_retry_tokens: LruMap<CompactJobId, CompactJobId>,
    /// Retired tokens from previous deliveries so an old worker cannot hijack a new unlocked delivery.
    pub stale_active_tokens: LruMap<CompactJobId, CompactJobId>,
    /// Set of timed-out job IDs (for lockless late ACK/FAIL classification).
    pub timed_out_jobs: BoundedFifoSet<CompactJobId>,
    pub next_delivery_gen: u32,
}

impl Default for ProcessingShard {
    fn default() -> Self {
        Self::new()
    }
}

impl ProcessingShard {
    pub fn new() -> Self {
        Self {
            active: AHashMap::new(),
            stalled_candidates: AHashMap::new(),
            retired_timeout_tokens: LruMap::new(50_000),
            stall_retry_tokens: LruMap::new(50_000),
            stale_active_tokens: LruMap::new(50_000),
            timed_out_jobs: BoundedFifoSet::new(50_000),
            next_delivery_gen: 1,
        }
    }

    #[inline]
    pub fn alloc_gen(&mut self) -> u32 {
        let g = self.next_delivery_gen;
        self.next_delivery_gen = self.next_delivery_gen.wrapping_add(1).max(1);
        g
    }
}
