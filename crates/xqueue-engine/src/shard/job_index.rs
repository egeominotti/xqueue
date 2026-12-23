//! Shard-aligned `CompactJobId -> JobLocation` index (`ShardedJobIndex`).
//!
//! Aligns sharding with `id.shard_for(shard_count)` so all shard-pinned UUIDv7 jobs
//! belonging to one queue live in the SAME `job_index` shard. Batch hot paths
//! (`PUSHB x100`, `PULLB 50`, `ACKB 50`) acquire ONE shard write lock + `reserve(n)`
//! instead of 50-100 random `DashMap` locks across 128 shards.

use ahash::AHashMap;
use parking_lot::{RwLock, RwLockWriteGuard};
use std::ops::Deref;
use xqueue_core::{CompactJobId, JobLocation, JobLocationKind};

/// Copy handle implementing `Deref<Target = JobLocation>` for drop-in read compatibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobLocRef(pub JobLocation);

impl Deref for JobLocRef {
    type Target = JobLocation;
    #[inline]
    fn deref(&self) -> &JobLocation {
        &self.0
    }
}

/// Shard-aligned concurrent job location index.
pub struct ShardedJobIndex {
    shards: Box<[RwLock<AHashMap<CompactJobId, JobLocation>>]>,
}

impl ShardedJobIndex {
    pub fn new(shard_count: usize) -> Self {
        let count = shard_count.next_power_of_two().clamp(4, 64);
        let shards: Vec<_> = (0..count)
            .map(|_| RwLock::new(AHashMap::new()))
            .collect();
        Self {
            shards: shards.into_boxed_slice(),
        }
    }

    #[inline]
    pub fn shard_idx(&self, id: &CompactJobId) -> usize {
        id.shard_for(self.shards.len())
    }

    #[inline]
    pub fn shard_write(
        &self,
        shard_idx: usize,
    ) -> RwLockWriteGuard<'_, AHashMap<CompactJobId, JobLocation>> {
        self.shards[shard_idx].write()
    }

    #[inline]
    pub fn get(&self, id: &CompactJobId) -> Option<JobLocRef> {
        let s = self.shard_idx(id);
        self.shards[s].read().get(id).copied().map(JobLocRef)
    }

    #[inline]
    pub fn contains_key(&self, id: &CompactJobId) -> bool {
        let s = self.shard_idx(id);
        self.shards[s].read().contains_key(id)
    }

    #[inline]
    pub fn insert(&self, id: CompactJobId, loc: JobLocation) -> Option<JobLocation> {
        let s = self.shard_idx(&id);
        self.shards[s].write().insert(id, loc)
    }

    #[inline]
    pub fn insert_if_absent(&self, id: CompactJobId, loc: JobLocation) {
        let s = self.shard_idx(&id);
        self.shards[s].write().entry(id).or_insert(loc);
    }

    #[inline]
    pub fn remove(&self, id: &CompactJobId) -> Option<(CompactJobId, JobLocation)> {
        let s = self.shard_idx(id);
        self.shards[s].write().remove_entry(id)
    }

    /// Remove `id` only if its current `JobLocation` matches `kind` (never clobbers re-pushed IDs).
    #[inline]
    pub fn remove_if_kind(&self, id: &CompactJobId, kind: JobLocationKind) -> bool {
        let s = self.shard_idx(id);
        let mut map = self.shards[s].write();
        if map.get(id).is_some_and(|loc| loc.kind == kind) {
            map.remove(id);
            return true;
        }
        false
    }

    /// Coalesced per-shard removal of stale entries matching `kind` (at most 1 lock per shard).
    pub fn remove_batch_if_kind(&self, ids: &[CompactJobId], kind: JobLocationKind) {
        if ids.is_empty() {
            return;
        }
        if ids.len() < 16 {
            for id in ids {
                self.remove_if_kind(id, kind);
            }
            return;
        }
        let mut by_shard: Vec<Vec<&CompactJobId>> =
            (0..self.shards.len()).map(|_| Vec::new()).collect();
        for id in ids {
            by_shard[self.shard_idx(id)].push(id);
        }
        for (s, batch) in by_shard.into_iter().enumerate() {
            if batch.is_empty() {
                continue;
            }
            let mut map = self.shards[s].write();
            for id in batch {
                if map.get(id).is_some_and(|loc| loc.kind == kind) {
                    map.remove(id);
                }
            }
        }
    }

    /// Reclaim oversized hash-table buckets after large burst drains.
    pub fn shrink_if_oversized(&self) {
        for s in self.shards.iter() {
            let mut map = s.write();
            let cap = map.capacity();
            let len = map.len();
            if cap > 4096 && len.saturating_mul(4) < cap {
                map.shrink_to(len.saturating_mul(2).max(1024));
            }
        }
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.read().len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| s.read().is_empty())
    }
}
