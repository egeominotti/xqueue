//! Per-queue storage (`QueueData`): slab, ready/delayed heaps, intrusive temporal list,
//! waiting dependencies, group scheduler, limiters, unique keys, and DLQ.

use ahash::AHashMap;
use xqueue_core::dedup::UniqueKeyManager;
use xqueue_core::dlq::QueueDlq;
use xqueue_core::group::GroupScheduler;
use xqueue_core::heap::{
    HeapSlotField, IndexedQuadHeap, IntrusiveTemporalList, ReadyQueue, cmp_delayed,
    cmp_ready_ungrouped,
};
use xqueue_core::limiter::{GroupLimiterManager, QueueConcurrencyLimiter, QueueRateLimiter};
use xqueue_core::{
    CompactJobId, GroupSym, JobInput, JobRecord, JobSlab, JobState, QueueId, SlotKey, StallConfig,
    TagId,
};

/// All state owned by a single named queue inside its `QueueShard`.
pub struct QueueData {
    pub id: QueueId,
    pub name: String,
    pub slab: JobSlab,
    /// Adaptive O(1) FIFO deque / 4-ary priority/LIFO heap (zero tombstones).
    pub ready_heap: ReadyQueue,
    /// Delayed ungrouped 4-ary heap ordered by wake time.
    pub delayed_heap: IndexedQuadHeap,
    /// Intrusive O(1) temporal doubly-linked list across all queued/delayed/waiting-deps jobs.
    pub temporal: IntrusiveTemporalList,
    /// Jobs waiting on unmet `dependsOn` flow dependencies (stored in `slab`).
    pub waiting_deps: AHashMap<CompactJobId, SlotKey>,
    /// Jobs manually parked in `waiting-children` (stored in `slab`).
    pub waiting_children: AHashMap<CompactJobId, SlotKey>,
    /// Zero-clone GroupScheduler (populated lazily only when grouped jobs arrive).
    pub groups: GroupScheduler,
    pub group_limiters: GroupLimiterManager,
    pub rate_limiter: Option<QueueRateLimiter>,
    pub concurrency: QueueConcurrencyLimiter,
    pub unique_keys: UniqueKeyManager,
    pub dlq: QueueDlq,
    pub stall_config: StallConfig,
    pub paused: bool,
    /// O(1) per-tag count of ready ungrouped jobs (accelerates `minWaiting` + `tags`!).
    pub tag_ready_counts: AHashMap<TagId, usize>,
    /// Exact count of completed jobs for this queue (survives hot-cache eviction).
    pub completed_count: u64,
    /// Pending `keepLastIfActive` next-job inputs keyed by active job ID.
    pub pending_dedup_next: AHashMap<CompactJobId, JobInput>,
    /// Active group job -> GroupSym ownership map (for accurate release on ACK/FAIL/cancel).
    pub active_group_holders: AHashMap<CompactJobId, GroupSym>,
}

impl QueueData {
    pub fn new(id: QueueId, name: String) -> Self {
        Self {
            id,
            name,
            slab: JobSlab::new(),
            ready_heap: ReadyQueue::new(),
            delayed_heap: IndexedQuadHeap::new(),
            temporal: IntrusiveTemporalList::new(),
            waiting_deps: AHashMap::new(),
            waiting_children: AHashMap::new(),
            groups: GroupScheduler::new(),
            group_limiters: GroupLimiterManager::new(),
            rate_limiter: None,
            concurrency: QueueConcurrencyLimiter::new(),
            unique_keys: UniqueKeyManager::new(),
            dlq: QueueDlq::default(),
            stall_config: StallConfig::default(),
            paused: false,
            tag_ready_counts: AHashMap::new(),
            completed_count: 0,
            pending_dedup_next: AHashMap::new(),
            active_group_holders: AHashMap::new(),
        }
    }

    /// Increment per-tag ready counters when an ungrouped job enters `ready_heap`.
    #[inline]
    pub fn inc_tag_counts(&mut self, rec: &JobRecord) {
        for &tag in rec.tags_slice() {
            *self.tag_ready_counts.entry(tag).or_insert(0) += 1;
        }
    }

    /// Decrement per-tag ready counters when an ungrouped job leaves `ready_heap`.
    #[inline]
    pub fn dec_tag_counts(&mut self, rec: &JobRecord) {
        for &tag in rec.tags_slice() {
            if let Some(c) = self.tag_ready_counts.get_mut(&tag) {
                *c = c.saturating_sub(1);
                if *c == 0 {
                    self.tag_ready_counts.remove(&tag);
                }
            }
        }
    }

    /// Ultra-fast enqueue for pre-built plain ungrouped jobs (no tags, no deps, no group).
    /// Skips `id.clone()`, `tags_slice().to_vec()`, and redundant slab generation lookups.
    #[inline]
    pub fn enqueue_plain_slot(&mut self, key: SlotKey, is_delayed: bool) {
        self.temporal.push_back(key.index, &mut self.slab);
        if is_delayed {
            self.delayed_heap
                .push(key, &mut self.slab, HeapSlotField::Delayed, cmp_delayed);
        } else {
            self.ready_heap
                .push(key, &mut self.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
        }
    }

    /// Insert an already-allocated `SlotKey` into the appropriate structure (waitingDeps,
    /// waitingChildren, group lane, delayed heap, or ready heap) + temporal list.
    pub fn enqueue_slot(
        &mut self,
        key: SlotKey,
        now: i64,
        has_unmet_deps: bool,
        manually_parked: bool,
    ) {
        self.temporal.push_back(key.index, &mut self.slab);
        let (id, group_opt, run_at, priority, tags) = match self.slab.get(key) {
            Some(r) => {
                let raw = r.tags_slice();
                let mut tags: smallvec::SmallVec<[xqueue_core::TagId; 4]> =
                    smallvec::SmallVec::new();
                if !raw.is_empty() {
                    tags.extend_from_slice(raw);
                }
                (r.id.clone(), r.group_sym_opt(), r.run_at, r.priority, tags)
            }
            None => return,
        };

        if manually_parked {
            if let Some(rec) = self.slab.get_mut(key) {
                rec.state = JobState::WaitingChildren;
            }
            self.waiting_children.insert(id, key);
            return;
        }
        if has_unmet_deps {
            if let Some(rec) = self.slab.get_mut(key) {
                rec.state = JobState::WaitingChildren;
            }
            self.waiting_deps.insert(id, key);
            return;
        }
        if let Some(gsym) = group_opt {
            if let Some(rec) = self.slab.get_mut(key) {
                rec.state = if run_at > now {
                    JobState::Delayed
                } else {
                    JobState::Waiting
                };
            }
            self.groups.push(key, gsym, now, &mut self.slab);
            return;
        }
        if run_at > now {
            if let Some(rec) = self.slab.get_mut(key) {
                rec.state = JobState::Delayed;
            }
            self.delayed_heap
                .push(key, &mut self.slab, HeapSlotField::Delayed, cmp_delayed);
        } else {
            if let Some(rec) = self.slab.get_mut(key) {
                rec.state = if priority > 0.0 {
                    JobState::Prioritized
                } else {
                    JobState::Waiting
                };
            }
            for t in tags {
                *self.tag_ready_counts.entry(t).or_insert(0) += 1;
            }
            self.ready_heap
                .push(key, &mut self.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
        }
    }

    /// Unlink a `SlotKey` from whichever queue structure owns it and remove it from `slab`.
    pub fn remove_slot(&mut self, key: SlotKey) -> Option<JobRecord> {
        let (id, group_opt, tags, was_in_ready) = {
            let rec = self.slab.get(key)?;
            (
                rec.id.clone(),
                rec.group_sym_opt(),
                rec.tags_slice().to_vec(),
                rec.group_sym_opt().is_none() && rec.heap_pos != xqueue_core::slab::UNLINKED,
            )
        };
        self.temporal.remove(key.index, &mut self.slab);
        self.waiting_deps.remove(&id);
        self.waiting_children.remove(&id);
        if let Some(gsym) = group_opt {
            self.groups.remove(key, gsym, &mut self.slab);
        } else {
            if self
                .ready_heap
                .remove_key(key, &mut self.slab, HeapSlotField::Primary, cmp_ready_ungrouped)
                && was_in_ready
            {
                for t in tags {
                    if let Some(c) = self.tag_ready_counts.get_mut(&t) {
                        *c = c.saturating_sub(1);
                        if *c == 0 {
                            self.tag_ready_counts.remove(&t);
                        }
                    }
                }
            }
            self.delayed_heap
                .remove_key(key, &mut self.slab, HeapSlotField::Delayed, cmp_delayed);
        }
        let rec = self.slab.remove(key);
        self.slab.compact_if_empty();
        rec
    }
}
