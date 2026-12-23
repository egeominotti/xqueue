//! Adaptive O(1) FIFO deque with automatic lazy promotion to `IndexedQuadHeap` for `GroupLane`.
//!
//! Pure FIFO group lanes (`priority == 0.0`, monotonic `(group_fifo_order, id)`) operate directly
//! on a contiguous `VecDeque<SlotKey>` with O(1) push/peek/pop and zero `cmp_group_fifo` sifting.
//! Any non-zero group priority, out-of-order delayed promotion, or mid-lane mutation promotes
//! transparently to `IndexedQuadHeap` and reverts to O(1) FIFO once drained empty.

use super::{HeapSlotField, IndexedQuadHeap, cmp_group_fifo};
use crate::id::SlotKey;
use crate::slab::{JobRecord, JobSlab, UNLINKED};
use std::cmp::Ordering;
use std::collections::VecDeque;

#[derive(Default)]
pub struct GroupReadyQueue {
    fifo: VecDeque<SlotKey>,
    heap: IndexedQuadHeap,
    heap_mode: bool,
}

impl GroupReadyQueue {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn len(&self) -> usize {
        if self.heap_mode { self.heap.len() } else { self.fifo.len() }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        if self.heap_mode { self.heap.is_empty() } else { self.fifo.is_empty() }
    }

    #[inline]
    pub fn peek(&self) -> Option<SlotKey> {
        if self.heap_mode {
            self.heap.peek()
        } else {
            self.fifo.front().copied()
        }
    }

    #[inline]
    pub fn iter(&self) -> GroupReadyIter<'_> {
        if self.heap_mode {
            GroupReadyIter::Heap(self.heap.as_slice().iter())
        } else {
            GroupReadyIter::Fifo(self.fifo.iter())
        }
    }

    pub fn clear(&mut self, slab: &mut JobSlab, field: HeapSlotField) {
        if self.heap_mode {
            self.heap.clear(slab, field);
            self.heap_mode = false;
        } else {
            for key in self.fifo.drain(..) {
                if let Some(rec) = slab.get_mut(key) {
                    rec.heap_pos = UNLINKED;
                }
            }
            if self.fifo.capacity() > 1024 {
                self.fifo.shrink_to_fit();
            }
        }
    }

    #[inline]
    fn can_append_fifo(&self, key: SlotKey, slab: &JobSlab) -> bool {
        let Some(rec) = slab.get(key) else {
            return false;
        };
        if rec.priority != 0.0 {
            return false;
        }
        let Some(&back_key) = self.fifo.back() else {
            return true;
        };
        let Some(back) = slab.get(back_key) else {
            return false;
        };
        let b_ord = back.extras.as_deref().map(|e| e.group_fifo_order).unwrap_or(0);
        let r_ord = rec.extras.as_deref().map(|e| e.group_fifo_order).unwrap_or(0);
        b_ord < r_ord || (b_ord == r_ord && back.id <= rec.id)
    }

    #[cold]
    fn switch_to_heap(&mut self, slab: &mut JobSlab) {
        if self.heap_mode {
            return;
        }
        self.heap.reserve(self.fifo.len());
        while let Some(k) = self.fifo.pop_front() {
            if slab.get(k).is_some() {
                self.heap.push(k, slab, HeapSlotField::Primary, cmp_group_fifo);
            }
        }
        if self.fifo.capacity() > 1024 {
            self.fifo.shrink_to_fit();
        }
        self.heap_mode = true;
    }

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

pub enum GroupReadyIter<'a> {
    Fifo(std::collections::vec_deque::Iter<'a, SlotKey>),
    Heap(std::slice::Iter<'a, SlotKey>),
}

impl Iterator for GroupReadyIter<'_> {
    type Item = SlotKey;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Fifo(it) => it.next().copied(),
            Self::Heap(it) => it.next().copied(),
        }
    }
}
