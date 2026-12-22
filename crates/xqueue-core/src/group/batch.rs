//! Group batch readiness evaluation matching `bunqueue-ref/src/domain/queue/groupSchedulerBatch.ts`.

use super::lane::GroupLane;
use crate::heap::{HeapSlotField, cmp_group_fifo};
use crate::id::{SlotKey, TagId};
use crate::slab::JobSlab;
use crate::types::GroupBatchPullOptions;

pub(super) struct GroupBatchEval {
    pub ready: bool,
    pub next_wake_at: Option<i64>,
}

fn min_wake(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

/// Drain TTL-expired jobs from the head of a lane's ready heap and return the number popped.
pub(super) fn drain_lane_expired_heads(
    lane: &mut GroupLane,
    now: i64,
    slab: &mut JobSlab,
    expired_out: &mut Vec<SlotKey>,
) -> usize {
    let mut popped = 0usize;
    while let Some(top) = lane.ready.peek() {
        if slab.get(top).map(|r| r.is_ttl_expired(now)).unwrap_or(true) {
            if let Some(k) = lane.ready.pop(slab, HeapSlotField::Primary, cmp_group_fifo) {
                expired_out.push(k);
                popped += 1;
            }
        } else {
            break;
        }
    }
    popped
}

/// Evaluate whether a ready group lane satisfies `group.batch` (`minSize` or `timeoutMs`),
/// counting contiguous head jobs matching `required_tags` and `min_wait_ms` when filtered.
pub(super) fn evaluate_group_lane_batch(
    lane: &mut GroupLane,
    head_run_at: i64,
    now: i64,
    batch: &GroupBatchPullOptions,
    min_wait_ms: i64,
    required_tags: &[TagId],
    slab: &mut JobSlab,
) -> GroupBatchEval {
    if batch.min_size <= 1 {
        return GroupBatchEval {
            ready: true,
            next_wake_at: None,
        };
    }
    if batch.timeout_ms > 0 && now.saturating_sub(head_run_at) >= batch.timeout_ms {
        return GroupBatchEval {
            ready: true,
            next_wake_at: None,
        };
    }

    if required_tags.is_empty() && min_wait_ms <= 0 {
        return evaluate_unfiltered(lane, head_run_at, now, batch, slab);
    }
    evaluate_filtered(lane, head_run_at, now, batch, min_wait_ms, required_tags, slab)
}

fn evaluate_unfiltered(
    lane: &GroupLane,
    head_run_at: i64,
    now: i64,
    batch: &GroupBatchPullOptions,
    slab: &JobSlab,
) -> GroupBatchEval {
    if batch.timeout_ms == 0 && lane.ready.len() < batch.min_size {
        return GroupBatchEval {
            ready: false,
            next_wake_at: None,
        };
    }
    let mut eligible = 0usize;
    let mut oldest_run_at = head_run_at;
    for &k in lane.ready.as_slice() {
        let Some(rec) = slab.get(k) else { continue };
        if rec.run_at > now || rec.is_ttl_expired(now) {
            continue;
        }
        eligible += 1;
        oldest_run_at = oldest_run_at.min(rec.run_at);
        if eligible >= batch.min_size
            || (batch.timeout_ms > 0 && now.saturating_sub(oldest_run_at) >= batch.timeout_ms)
        {
            return GroupBatchEval {
                ready: true,
                next_wake_at: None,
            };
        }
    }
    GroupBatchEval {
        ready: false,
        next_wake_at: if batch.timeout_ms > 0 {
            Some(oldest_run_at.saturating_add(batch.timeout_ms))
        } else {
            None
        },
    }
}

fn evaluate_filtered(
    lane: &mut GroupLane,
    head_run_at: i64,
    now: i64,
    batch: &GroupBatchPullOptions,
    min_wait_ms: i64,
    required_tags: &[TagId],
    slab: &mut JobSlab,
) -> GroupBatchEval {
    let cutoff = if min_wait_ms > 0 {
        now.saturating_sub(min_wait_ms)
    } else {
        now
    };
    let mut parked: Vec<SlotKey> = Vec::new();
    let mut eligible = 0usize;
    let mut oldest_run_at = head_run_at;
    let mut prefix_wake: Option<i64> = None;
    let mut ready = false;

    while eligible < batch.min_size {
        let Some(popped) = lane.ready.pop(slab, HeapSlotField::Primary, cmp_group_fifo) else {
            break;
        };
        parked.push(popped);
        let Some(rec) = slab.get(popped) else {
            continue;
        };
        if rec.is_ttl_expired(now) {
            continue;
        }
        if rec.run_at > now {
            prefix_wake = min_wake(prefix_wake, Some(rec.run_at.saturating_add(min_wait_ms)));
            break;
        }
        if !required_tags.is_empty() && !rec.matches_tags(required_tags) {
            break;
        }
        if min_wait_ms > 0 && rec.run_at > cutoff {
            prefix_wake = min_wake(prefix_wake, Some(rec.run_at.saturating_add(min_wait_ms)));
            break;
        }
        eligible += 1;
        oldest_run_at = oldest_run_at.min(rec.run_at);
        if eligible >= batch.min_size
            || (batch.timeout_ms > 0 && now.saturating_sub(oldest_run_at) >= batch.timeout_ms)
        {
            ready = true;
            break;
        }
    }

    for k in parked {
        lane.ready.push(k, slab, HeapSlotField::Primary, cmp_group_fifo);
    }

    if ready {
        GroupBatchEval {
            ready: true,
            next_wake_at: None,
        }
    } else {
        let timeout_wake = if batch.timeout_ms > 0 {
            Some(oldest_run_at.saturating_add(batch.timeout_ms))
        } else {
            None
        };
        GroupBatchEval {
            ready: false,
            next_wake_at: min_wake(timeout_wake, prefix_wake),
        }
    }
}
