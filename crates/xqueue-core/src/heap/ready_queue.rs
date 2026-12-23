//! Adaptive O(1) FIFO deque with automatic lazy promotion to `IndexedQuadHeap`.
//!
//! Pure FIFO queues (`priority == 0.0`, `!lifo`, monotonic `(run_at, id)`) run directly
//! on a contiguous `VecDeque<SlotKey>` with zero `sift_down` slab pointer chasing and
//! sequential L1/L2 cache access. Any prioritized, LIFO, out-of-order, or mid-queue-mutated
//! entry promotes transparently into `IndexedQuadHeap`, and reverts back to O(1) FIFO mode
//! once the heap drains empty.

use super::{HeapSlotField, IndexedQuadHeap, cmp_ready_ungrouped};
use crate::id::SlotKey;
use crate::slab::{JobFlags, JobRecord, JobSlab, UNLINKED};
use std::cmp::Ordering;
use std::collections::VecDeque;

#[derive(Default)]
pub struct ReadyQueue {
    fifo: VecDeque<SlotKey>,
    heap: IndexedQuadHeap,
    heap_mode: bool,
}

impl ReadyQueue {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn len(&self) -> usize {
        if self.heap_mode {
            self.heap.len()
        } else {
            self.fifo.len()
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        if self.heap_mode {
            self.heap.is_empty()
        } else {
            self.fifo.is_empty()
        }
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        if self.heap_mode {
            self.heap.reserve(additional);
        } else {
            self.fifo.reserve(additional);
        }
    }

    /// Iterate all ready `SlotKey`s without mutating queue mode.
    pub fn iter(&self) -> ReadyQueueIter<'_> {
        if self.heap_mode {
            ReadyQueueIter::Heap(self.heap.as_slice().iter())
        } else {
            ReadyQueueIter::Fifo(self.fifo.iter())
        }
    }

    #[inline]
    fn can_append_fifo(&self, key: SlotKey, slab: &JobSlab) -> bool {
        let Some(rec) = slab.get(key) else {
            return false;
        };
        if rec.priority != 0.0 || rec.flags.has(JobFlags::LIFO) {
            return false;
        }
        let Some(&back_key) = self.fifo.back() else {
            return true;
        };
        let Some(back) = slab.get(back_key) else {
            return false;
        };
        back.run_at < rec.run_at || (back.run_at == rec.run_at && back.id <= rec.id)
    }

    #[cold]
    fn switch_to_heap(&mut self, slab: &mut JobSlab) {
        if self.heap_mode {
            return;
        }
        self.heap.reserve(self.fifo.len());
        while let Some(k) = self.fifo.pop_front() {
            if slab.get(k).is_some() {
                self.heap
                    .push(k, slab, HeapSlotField::Primary, cmp_ready_ungrouped);
            }
        }
        if self.fifo.capacity() > 1024 {
            self.fifo.shrink_to_fit();
        }
        self.heap_mode = true;
    }

    /// Drop-in push preserving exact `cmp_ready_ungrouped` ordering.
    #[inline]
    pub fn push<F>(&mut self, key: SlotKey, slab: &mut JobSlab, field: HeapSlotField, cmp: F)
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        if !self.heap_mode && self.can_append_fifo(key, slab) {
            if let Some(rec) = slab.get_mut(key) {
                rec.heap_pos = 0;
            }
            self.fifo.push_back(key);
            return;
        }
        if !self.heap_mode {
            self.switch_to_heap(slab);
        }
        self.heap.push(key, slab, field, cmp);
    }

    /// Drop-in O(1) FIFO pop or O(log_4 n) heap pop.
    #[inline]
    pub fn pop<F>(&mut self, slab: &mut JobSlab, field: HeapSlotField, cmp: F) -> Option<SlotKey>
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        if !self.heap_mode {
            let key = self.fifo.pop_front()?;
            if let Some(rec) = slab.get_mut(key) {
                rec.heap_pos = UNLINKED;
            }
            if self.fifo.is_empty() && self.fifo.capacity() > 4096 {
                self.fifo.shrink_to_fit();
            }
            return Some(key);
        }
        let popped = self.heap.pop(slab, field, cmp);
        if self.heap.is_empty() {
            self.heap_mode = false;
        }
        popped
    }

    /// Drop-in arbitrary key removal (O(1) on front or absent; promotes on mid-queue remove).
    pub fn remove_key<F>(
        &mut self,
        key: SlotKey,
        slab: &mut JobSlab,
        field: HeapSlotField,
        cmp: F,
    ) -> bool
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        if !self.heap_mode {
            let linked = slab.get(key).is_some_and(|r| r.heap_pos != UNLINKED);
            if !linked {
                return false;
            }
            if self.fifo.front() == Some(&key) {
                self.fifo.pop_front();
                if let Some(rec) = slab.get_mut(key) {
                    rec.heap_pos = UNLINKED;
                }
                return true;
            }
            self.switch_to_heap(slab);
        }
        let removed = self.heap.remove_key(key, slab, field, cmp);
        if self.heap.is_empty() {
            self.heap_mode = false;
        }
        removed
    }

    /// Drop-in re-prioritization / mutation repair.
    pub fn fix_key<F>(&mut self, key: SlotKey, slab: &mut JobSlab, field: HeapSlotField, cmp: F)
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        if !self.heap_mode {
            self.switch_to_heap(slab);
        }
        self.heap.fix_key(key, slab, field, cmp);
    }
}

pub enum ReadyQueueIter<'a> {
    Fifo(std::collections::vec_deque::Iter<'a, SlotKey>),
    Heap(std::slice::Iter<'a, SlotKey>),
}

impl Iterator for ReadyQueueIter<'_> {
    type Item = SlotKey;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Fifo(it) => it.next().copied(),
            Self::Heap(it) => it.next().copied(),
        }
    }
}
