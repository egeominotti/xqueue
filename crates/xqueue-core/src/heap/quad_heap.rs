use crate::id::SlotKey;
use crate::slab::{JobRecord, JobSlab, UNLINKED};
use std::cmp::Ordering;

/// Position tracker kind telling the heap which `u32` position field on `JobRecord` to maintain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeapSlotField {
    Primary,
    Delayed,
}

/// 4-ary indexed min-heap storing only 8-byte `SlotKey`s!
/// Every swap updates `JobRecord::{heap_pos | delayed_pos}` so removal/reprioritization
/// is true O(log_4 n) with ZERO stale tombstones.
#[derive(Default)]
pub struct IndexedQuadHeap {
    nodes: Vec<SlotKey>,
}

impl IndexedQuadHeap {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    #[inline]
    pub fn peek(&self) -> Option<SlotKey> {
        self.nodes.first().copied()
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        self.nodes.reserve(additional);
    }

    #[inline]
    pub fn as_slice(&self) -> &[SlotKey] {
        &self.nodes
    }

    pub fn clear(&mut self, slab: &mut JobSlab, field: HeapSlotField) {
        for key in self.nodes.drain(..) {
            if let Some(rec) = slab.get_mut(key) {
                set_pos(rec, field, UNLINKED);
            }
        }
        if self.nodes.capacity() > 1024 {
            self.nodes.shrink_to_fit();
        }
    }

    /// Push `key` into the heap and maintain its exact index on `JobRecord`.
    pub fn push<F>(&mut self, key: SlotKey, slab: &mut JobSlab, field: HeapSlotField, cmp: F)
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        let pos = self.nodes.len();
        self.nodes.push(key);
        if let Some(rec) = slab.get_mut(key) {
            set_pos(rec, field, pos as u32);
        }
        self.sift_up(pos, slab, field, &cmp);
    }

    /// Pop the minimum element in O(log_4 n).
    pub fn pop<F>(&mut self, slab: &mut JobSlab, field: HeapSlotField, cmp: F) -> Option<SlotKey>
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        if self.nodes.is_empty() {
            return None;
        }
        self.remove_at(0, slab, field, cmp)
    }

    /// True O(log_4 n) removal of an arbitrary element by its tracked position (zero tombstones).
    pub fn remove_at<F>(
        &mut self,
        pos: usize,
        slab: &mut JobSlab,
        field: HeapSlotField,
        cmp: F,
    ) -> Option<SlotKey>
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        if pos >= self.nodes.len() {
            return None;
        }
        let removed = self.nodes.swap_remove(pos);
        if let Some(rec) = slab.get_mut(removed) {
            set_pos(rec, field, UNLINKED);
        }
        if pos < self.nodes.len() {
            let moved = self.nodes[pos];
            if let Some(rec) = slab.get_mut(moved) {
                set_pos(rec, field, pos as u32);
            }
            let new_pos = self.sift_up(pos, slab, field, &cmp);
            self.sift_down(new_pos, slab, field, &cmp);
        }
        if self.nodes.is_empty() && self.nodes.capacity() > 4096 {
            self.nodes.shrink_to_fit();
        }
        Some(removed)
    }

    /// Remove a `SlotKey` by reading its tracked position from `JobRecord`.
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
        let pos = match slab.get(key) {
            Some(rec) => get_pos(rec, field),
            None => return false,
        };
        if pos == UNLINKED || (pos as usize) >= self.nodes.len() || self.nodes[pos as usize] != key
        {
            return false;
        }
        self.remove_at(pos as usize, slab, field, cmp).is_some()
    }

    /// Re-establish heap invariant after mutating priority/runAt/lifo on a live `JobRecord`.
    pub fn fix_key<F>(&mut self, key: SlotKey, slab: &mut JobSlab, field: HeapSlotField, cmp: F)
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        let pos = match slab.get(key) {
            Some(rec) => get_pos(rec, field),
            None => return,
        };
        if pos == UNLINKED || (pos as usize) >= self.nodes.len() || self.nodes[pos as usize] != key
        {
            return;
        }
        let new_pos = self.sift_up(pos as usize, slab, field, &cmp);
        self.sift_down(new_pos, slab, field, &cmp);
    }

    fn sift_up<F>(
        &mut self,
        mut idx: usize,
        slab: &mut JobSlab,
        field: HeapSlotField,
        cmp: &F,
    ) -> usize
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        while idx > 0 {
            let parent = (idx - 1) >> 2;
            let less = match (slab.get(self.nodes[idx]), slab.get(self.nodes[parent])) {
                (Some(a), Some(b)) => cmp(a, b) == Ordering::Less,
                _ => false,
            };
            if less {
                self.nodes.swap(idx, parent);
                let a = self.nodes[idx];
                let b = self.nodes[parent];
                if let Some(rec) = slab.get_mut(a) {
                    set_pos(rec, field, idx as u32);
                }
                if let Some(rec) = slab.get_mut(b) {
                    set_pos(rec, field, parent as u32);
                }
                idx = parent;
            } else {
                break;
            }
        }
        idx
    }

    fn sift_down<F>(&mut self, mut idx: usize, slab: &mut JobSlab, field: HeapSlotField, cmp: &F)
    where
        F: Fn(&JobRecord, &JobRecord) -> Ordering,
    {
        let len = self.nodes.len();
        loop {
            let first = (idx << 2) + 1;
            if first >= len {
                break;
            }
            let end = (first + 4).min(len);
            let mut best = idx;
            for c in first..end {
                let less = match (slab.get(self.nodes[c]), slab.get(self.nodes[best])) {
                    (Some(a), Some(b)) => cmp(a, b) == Ordering::Less,
                    _ => false,
                };
                if less {
                    best = c;
                }
            }
            if best != idx {
                self.nodes.swap(idx, best);
                let a = self.nodes[idx];
                let b = self.nodes[best];
                if let Some(rec) = slab.get_mut(a) {
                    set_pos(rec, field, idx as u32);
                }
                if let Some(rec) = slab.get_mut(b) {
                    set_pos(rec, field, best as u32);
                }
                idx = best;
            } else {
                break;
            }
        }
    }
}

#[inline]
fn get_pos(rec: &JobRecord, field: HeapSlotField) -> u32 {
    match field {
        HeapSlotField::Primary => rec.heap_pos,
        HeapSlotField::Delayed => rec.delayed_pos,
    }
}

#[inline]
fn set_pos(rec: &mut JobRecord, field: HeapSlotField, pos: u32) {
    match field {
        HeapSlotField::Primary => rec.heap_pos = pos,
        HeapSlotField::Delayed => rec.delayed_pos = pos,
    }
}
