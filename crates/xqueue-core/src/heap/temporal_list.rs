use crate::id::SlotKey;
use crate::slab::{JobSlab, UNLINKED};

/// Intrusive O(1) doubly-linked temporal list using `prev_temporal` / `next_temporal` on `JobRecord`.
/// Maintains insertion/creation order for `Clean`, `GetJobs` pagination, and age queries with ZERO extra allocations!
#[derive(Debug, Clone, Copy, Default)]
pub struct IntrusiveTemporalList {
    head: u32,
    tail: u32,
    len: usize,
}

impl IntrusiveTemporalList {
    pub const fn new() -> Self {
        Self {
            head: UNLINKED,
            tail: UNLINKED,
            len: 0,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn head(&self) -> u32 {
        self.head
    }

    #[inline]
    pub fn tail(&self) -> u32 {
        self.tail
    }

    /// Append a slab slot to the tail in O(1).
    pub fn push_back(&mut self, slot_idx: u32, slab: &mut JobSlab) {
        let old_tail = self.tail;
        if let Some(rec) = slab.get_by_index_mut(slot_idx) {
            rec.prev_temporal = old_tail;
            rec.next_temporal = UNLINKED;
        }
        if old_tail != UNLINKED {
            if let Some(prev_rec) = slab.get_by_index_mut(old_tail) {
                prev_rec.next_temporal = slot_idx;
            }
        } else {
            self.head = slot_idx;
        }
        self.tail = slot_idx;
        self.len += 1;
    }

    /// Unlink an arbitrary slab slot in O(1)!
    pub fn remove(&mut self, slot_idx: u32, slab: &mut JobSlab) {
        let (prev, next) = match slab.get_by_index_mut(slot_idx) {
            Some(rec) => {
                let p = rec.prev_temporal;
                let n = rec.next_temporal;
                if p == UNLINKED && n == UNLINKED && self.head != slot_idx {
                    return;
                }
                rec.prev_temporal = UNLINKED;
                rec.next_temporal = UNLINKED;
                (p, n)
            }
            None => return,
        };
        if prev != UNLINKED {
            if let Some(prev_rec) = slab.get_by_index_mut(prev) {
                prev_rec.next_temporal = next;
            }
        } else if self.head == slot_idx {
            self.head = next;
        }
        if next != UNLINKED {
            if let Some(next_rec) = slab.get_by_index_mut(next) {
                next_rec.prev_temporal = prev;
            }
        } else if self.tail == slot_idx {
            self.tail = prev;
        }
        self.len = self.len.saturating_sub(1);
    }

    pub fn clear(&mut self, slab: &mut JobSlab) {
        let mut cur = self.head;
        while cur != UNLINKED {
            let next = match slab.get_by_index_mut(cur) {
                Some(rec) => {
                    let n = rec.next_temporal;
                    rec.prev_temporal = UNLINKED;
                    rec.next_temporal = UNLINKED;
                    n
                }
                None => UNLINKED,
            };
            cur = next;
        }
        self.head = UNLINKED;
        self.tail = UNLINKED;
        self.len = 0;
    }

    /// Iterate slot indices oldest-first (head -> tail) or newest-first (tail -> head).
    pub fn collect_slots(&self, slab: &JobSlab, asc: bool) -> Vec<SlotKey> {
        let mut out = Vec::with_capacity(self.len);
        let mut cur = if asc { self.head } else { self.tail };
        while cur != UNLINKED {
            if let Some(key) = slab.key_at(cur) {
                out.push(key);
            }
            cur = match slab.get_by_index(cur) {
                Some(rec) => {
                    if asc {
                        rec.next_temporal
                    } else {
                        rec.prev_temporal
                    }
                }
                None => UNLINKED,
            };
        }
        out
    }
}
