//! Zero-tombstone Indexed 4-ary Heap and O(1) Intrusive Temporal Doubly-Linked List.
//!
//! Eliminates both xqueue's 20% lazy-tombstone heap bloat and its O(128) chunk scan/shift
//! on every pull.

mod group_ready;
mod quad_heap;
mod ready_queue;
mod temporal_list;

pub use group_ready::GroupReadyQueue;
pub use quad_heap::{HeapSlotField, IndexedQuadHeap};
pub use ready_queue::ReadyQueue;
pub use temporal_list::IntrusiveTemporalList;

use crate::slab::{JobFlags, JobRecord};
use std::cmp::Ordering;

/// Exact xqueue ungrouped ready comparator (`priorityQueueOrder.ts:4-18`):
/// 1. Higher `priority` first (`b.priority.total_cmp(&a.priority)`)
/// 2. `lifo: true` beats `lifo: false` at equal priority
/// 3. Both `lifo: true`: `id` DESC (ignores `runAt`!)
/// 4. Both `lifo: false`: `runAt` ASC, then `id` ASC
#[inline]
pub fn cmp_ready_ungrouped(a: &JobRecord, b: &JobRecord) -> Ordering {
    match b.priority.total_cmp(&a.priority) {
        Ordering::Equal => {}
        ord => return ord,
    }
    let a_lifo = a.flags.has(JobFlags::LIFO);
    let b_lifo = b.flags.has(JobFlags::LIFO);
    if a_lifo != b_lifo {
        return if a_lifo {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    if a_lifo {
        b.id.cmp(&a.id)
    } else {
        a.run_at.cmp(&b.run_at).then_with(|| a.id.cmp(&b.id))
    }
}

/// Delayed job comparator: earliest wakeup time (`min(runAt, createdAt + ttl + 1)` if ttl set),
/// then `id` ASC.
#[inline]
pub fn delayed_wake_at(rec: &JobRecord) -> i64 {
    match rec.extras.as_deref().and_then(|e| e.ttl) {
        Some(ttl) if ttl > 0 => rec
            .run_at
            .min(rec.created_at.saturating_add(ttl).saturating_add(1)),
        _ => rec.run_at,
    }
}

#[inline]
pub fn cmp_delayed(a: &JobRecord, b: &JobRecord) -> Ordering {
    delayed_wake_at(a)
        .cmp(&delayed_wake_at(b))
        .then_with(|| a.id.cmp(&b.id))
}

/// Exact xqueue intra-group FIFO comparator (`groupSchedulerOrder.ts:124-130`):
/// 1. LOWER `priority` runs first (BullMQ Pro ascending semantics `0..=2_097_151`)
/// 2. `group_fifo_order` ASC (monotonic u64)
/// 3. `id` ASC
#[inline]
pub fn cmp_group_fifo(a: &JobRecord, b: &JobRecord) -> Ordering {
    match a.priority.total_cmp(&b.priority) {
        Ordering::Equal => {}
        ord => return ord,
    }
    let a_ord = a.extras.as_deref().map(|e| e.group_fifo_order).unwrap_or(0);
    let b_ord = b.extras.as_deref().map(|e| e.group_fifo_order).unwrap_or(0);
    a_ord.cmp(&b_ord).then_with(|| a.id.cmp(&b.id))
}
