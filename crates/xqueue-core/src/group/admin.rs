use super::lane::GroupScheduler;
use crate::heap::{HeapSlotField, cmp_delayed, cmp_group_fifo};
use crate::id::{GroupSym, SlotKey, TagId};
use crate::limiter::GroupLimiterManager;
use crate::slab::{JobSlab, UNLINKED};
use crate::types::GroupStatus;

impl GroupScheduler {
    /// Promote all due delayed jobs across all lanes into their ready heaps.
    pub fn promote_due(&mut self, now: i64, slab: &mut JobSlab) -> usize {
        if self.total_delayed == 0 {
            return 0;
        }
        let mut promoted = 0usize;
        let lane_indices: Vec<u32> = self.by_group.values().copied().collect();
        for lane_idx in lane_indices {
            let mut became_ready = false;
            if let Some(lane) = self.lanes[lane_idx as usize].as_mut() {
                while let Some(top) = lane.delayed.peek() {
                    let due = slab
                        .get(top)
                        .map(|r| r.run_at <= now || r.is_ttl_expired(now))
                        .unwrap_or(true);
                    if !due {
                        break;
                    }
                    if let Some(key) = lane.delayed.pop(slab, HeapSlotField::Delayed, cmp_delayed) {
                        self.total_delayed = self.total_delayed.saturating_sub(1);
                        if let Some(rec) = slab.get_mut(key) {
                            rec.state = crate::types::JobState::Waiting;
                        }
                        lane.ready.push(key, slab, HeapSlotField::Primary, cmp_group_fifo);
                        self.total_ready += 1;
                        became_ready = true;
                        promoted += 1;
                    }
                }
            }
            if became_ready {
                self.attach_ring(lane_idx);
            }
        }
        promoted
    }

    /// Depth of a specific group (ready + delayed, excluding active).
    pub fn group_pending_count(&self, group: GroupSym) -> usize {
        self.by_group
            .get(&group)
            .and_then(|&idx| self.lanes[idx as usize].as_ref())
            .map(|l| l.pending_count())
            .unwrap_or(0)
    }

    /// Group job slot keys sorted by canonical listing order `(priority ASC, runAt ASC, groupFifoOrder ASC, id ASC)`.
    pub fn group_job_keys(&self, group: GroupSym, slab: &JobSlab) -> Vec<SlotKey> {
        let Some(&idx) = self.by_group.get(&group) else {
            return Vec::new();
        };
        let Some(lane) = self.lanes[idx as usize].as_ref() else {
            return Vec::new();
        };
        let mut keys = Vec::with_capacity(lane.pending_count());
        keys.extend_from_slice(lane.ready.as_slice());
        keys.extend_from_slice(lane.delayed.as_slice());
        keys.sort_by(|&a, &b| match (slab.get(a), slab.get(b)) {
            (Some(ra), Some(rb)) => ra
                .priority
                .total_cmp(&rb.priority)
                .then_with(|| ra.run_at.cmp(&rb.run_at))
                .then_with(|| {
                    let ao = ra.extras.as_deref().map(|e| e.group_fifo_order).unwrap_or(0);
                    let bo = rb.extras.as_deref().map(|e| e.group_fifo_order).unwrap_or(0);
                    ao.cmp(&bo)
                })
                .then_with(|| ra.id.cmp(&rb.id)),
            _ => std::cmp::Ordering::Equal,
        });
        keys
    }

    /// All group symbols currently having pending jobs.
    pub fn groups(&self) -> Vec<GroupSym> {
        self.by_group.keys().copied().collect()
    }

    /// Peek earliest delayed wake timestamp across all groups.
    pub fn earliest_delayed_at(&self, slab: &JobSlab) -> Option<i64> {
        if self.total_delayed == 0 {
            return None;
        }
        let mut earliest: Option<i64> = None;
        for &idx in self.by_group.values() {
            if let Some(lane) = self.lanes[idx as usize].as_ref()
                && let Some(top) = lane.delayed.peek()
                && let Some(rec) = slab.get(top)
            {
                let t = crate::heap::delayed_wake_at(rec);
                earliest = Some(earliest.map_or(t, |e| e.min(t)));
            }
        }
        earliest
    }

    /// Count ready non-expired jobs matching `required_tags` across all groups (for `minWaiting`).
    pub fn count_ready_matching(&self, now: i64, required_tags: &[TagId], slab: &JobSlab) -> usize {
        if required_tags.is_empty() {
            let mut count = 0;
            for &idx in self.by_group.values() {
                if let Some(lane) = self.lanes[idx as usize].as_ref() {
                    for &k in lane.ready.as_slice() {
                        if let Some(r) = slab.get(k)
                            && !r.is_ttl_expired(now)
                        {
                            count += 1;
                        }
                    }
                }
            }
            return count;
        }
        let mut count = 0;
        for &idx in self.by_group.values() {
            if let Some(lane) = self.lanes[idx as usize].as_ref() {
                for &k in lane.ready.as_slice() {
                    if let Some(r) = slab.get(k)
                        && !r.is_ttl_expired(now)
                        && r.matches_tags(required_tags)
                    {
                        count += 1;
                    }
                }
            }
        }
        count
    }

    /// Compute GroupStatus (`paused | limited | maxed | waiting`) matching xqueue's `groupLimiterStatus.ts`.
    pub fn group_status(
        &self,
        group: GroupSym,
        limiters: &mut GroupLimiterManager,
        now: i64,
    ) -> Option<GroupStatus> {
        let has_pending = self.group_pending_count(group) > 0;
        let active = limiters.active_count(group);
        let has_meta = limiters.has_state(group);
        if !has_pending && active == 0 && !has_meta {
            return None;
        }
        if limiters.is_paused(group) {
            return Some(GroupStatus::Paused);
        }
        if limiters.is_rate_limited(group, now) {
            return Some(GroupStatus::Limited);
        }
        if limiters.is_maxed(group, now) {
            return Some(GroupStatus::Maxed);
        }
        Some(GroupStatus::Waiting)
    }

    pub fn clear(&mut self, slab: &mut JobSlab) {
        for slot in &mut self.lanes {
            if let Some(lane) = slot.as_mut() {
                lane.ready.clear(slab, HeapSlotField::Primary);
                lane.delayed.clear(slab, HeapSlotField::Delayed);
            }
        }
        self.lanes.clear();
        self.free_lanes.clear();
        self.by_group.clear();
        self.ring_cursor = UNLINKED;
        self.ring_len = 0;
        self.total_ready = 0;
        self.total_delayed = 0;
    }
}
