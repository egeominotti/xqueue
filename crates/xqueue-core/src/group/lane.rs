use crate::heap::{GroupReadyQueue, IndexedQuadHeap};
use crate::id::{GroupSym, SlotKey};
use crate::slab::{JobRecord, UNLINKED};
use ahash::AHashMap;

/// A single group lane stored in a flat Vec slab (no Rc/RefCell pointer overhead).
pub struct GroupLane {
    pub group: GroupSym,
    pub ready: GroupReadyQueue,
    pub delayed: IndexedQuadHeap,
    /// Circular doubly-linked round-robin ready ring links (u32::MAX if detached).
    pub ring_prev: u32,
    pub ring_next: u32,
    pub in_ring: bool,
}

impl GroupLane {
    pub(super) fn new(group: GroupSym) -> Self {
        Self {
            group,
            ready: GroupReadyQueue::new(),
            delayed: IndexedQuadHeap::new(),
            ring_prev: UNLINKED,
            ring_next: UNLINKED,
            in_ring: false,
        }
    }

    #[inline]
    pub fn pending_count(&self) -> usize {
        self.ready.len() + self.delayed.len()
    }
}

/// Candidate result from scanning group lanes.
pub enum GroupDequeueOutcome {
    Claimed(SlotKey, GroupSym),
    Empty { next_wake_at: Option<i64> },
}

/// Zero-clone group scheduler indexing directly into the shard's `JobSlab`.
#[derive(Default)]
pub struct GroupScheduler {
    pub(super) lanes: Vec<Option<GroupLane>>,
    pub(super) free_lanes: Vec<u32>,
    pub(super) by_group: AHashMap<GroupSym, u32>,
    pub(super) ring_cursor: u32,
    pub(super) ring_len: usize,
    pub(super) next_fifo_order: u64,
    pub(super) total_ready: usize,
    pub(super) total_delayed: usize,
}

impl GroupScheduler {
    pub fn new() -> Self {
        Self {
            lanes: Vec::new(),
            free_lanes: Vec::new(),
            by_group: AHashMap::new(),
            ring_cursor: UNLINKED,
            ring_len: 0,
            next_fifo_order: 1,
            total_ready: 0,
            total_delayed: 0,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.total_ready == 0 && self.total_delayed == 0
    }

    #[inline]
    pub fn ready_count(&self) -> usize {
        self.total_ready
    }

    #[inline]
    pub fn delayed_count(&self) -> usize {
        self.total_delayed
    }

    #[inline]
    pub fn total_pending(&self) -> usize {
        self.total_ready + self.total_delayed
    }

    #[inline]
    pub fn group_count(&self) -> usize {
        self.by_group.len()
    }

    /// Assign monotonic native `u64` FIFO ordinal (no BigInt heap alloc!).
    #[inline]
    pub fn next_order(&mut self) -> u64 {
        let v = self.next_fifo_order;
        self.next_fifo_order = self.next_fifo_order.wrapping_add(1);
        v
    }

    pub fn ensure_fifo_order(&mut self, rec: &mut JobRecord) {
        let ex = rec.extras_mut();
        if ex.group_fifo_order == 0 {
            ex.group_fifo_order = self.next_order();
        } else if ex.group_fifo_order >= self.next_fifo_order {
            self.next_fifo_order = ex.group_fifo_order.saturating_add(1);
        }
    }

    pub(super) fn get_or_create_lane(&mut self, group: GroupSym) -> u32 {
        if let Some(&idx) = self.by_group.get(&group) {
            return idx;
        }
        let idx = if let Some(free) = self.free_lanes.pop() {
            self.lanes[free as usize] = Some(GroupLane::new(group));
            free
        } else {
            let idx = self.lanes.len() as u32;
            self.lanes.push(Some(GroupLane::new(group)));
            idx
        };
        self.by_group.insert(group, idx);
        idx
    }

    pub(super) fn attach_ring(&mut self, lane_idx: u32) {
        let already = self.lanes[lane_idx as usize]
            .as_ref()
            .map(|l| l.in_ring)
            .unwrap_or(true);
        if already {
            return;
        }
        if self.ring_cursor == UNLINKED {
            if let Some(lane) = self.lanes[lane_idx as usize].as_mut() {
                lane.ring_prev = lane_idx;
                lane.ring_next = lane_idx;
                lane.in_ring = true;
            }
            self.ring_cursor = lane_idx;
        } else {
            // Insert directly before ring_cursor so new groups join the back of the round-robin turn.
            let cursor = self.ring_cursor;
            let prev = self.lanes[cursor as usize]
                .as_ref()
                .map(|l| l.ring_prev)
                .unwrap_or(cursor);
            if let Some(lane) = self.lanes[lane_idx as usize].as_mut() {
                lane.ring_prev = prev;
                lane.ring_next = cursor;
                lane.in_ring = true;
            }
            if let Some(prev_lane) = self.lanes[prev as usize].as_mut() {
                prev_lane.ring_next = lane_idx;
            }
            if let Some(cur_lane) = self.lanes[cursor as usize].as_mut() {
                cur_lane.ring_prev = lane_idx;
            }
        }
        self.ring_len += 1;
    }

    pub(super) fn detach_ring(&mut self, lane_idx: u32) {
        let (in_ring, prev, next) = match self.lanes[lane_idx as usize].as_mut() {
            Some(lane) if lane.in_ring => {
                let p = lane.ring_prev;
                let n = lane.ring_next;
                lane.ring_prev = UNLINKED;
                lane.ring_next = UNLINKED;
                lane.in_ring = false;
                (true, p, n)
            }
            _ => (false, UNLINKED, UNLINKED),
        };
        if !in_ring {
            return;
        }
        self.ring_len = self.ring_len.saturating_sub(1);
        if self.ring_len == 0 || prev == lane_idx {
            self.ring_cursor = UNLINKED;
        } else {
            if let Some(prev_lane) = self.lanes[prev as usize].as_mut() {
                prev_lane.ring_next = next;
            }
            if let Some(next_lane) = self.lanes[next as usize].as_mut() {
                next_lane.ring_prev = prev;
            }
            if self.ring_cursor == lane_idx {
                self.ring_cursor = next;
            }
        }
    }

    pub(super) fn maybe_gc_lane(&mut self, lane_idx: u32) {
        let empty = self.lanes[lane_idx as usize]
            .as_ref()
            .map(|l| l.pending_count() == 0)
            .unwrap_or(false);
        if empty {
            self.detach_ring(lane_idx);
            if let Some(lane) = self.lanes[lane_idx as usize].take() {
                self.by_group.remove(&lane.group);
                self.free_lanes.push(lane_idx);
            }
        }
    }
}
