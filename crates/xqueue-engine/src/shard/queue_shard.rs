//! `QueueShard` container and `QueueData` promotion / query methods.

use crate::shard::queue_data::QueueData;
use ahash::{AHashMap, AHashSet};
use xqueue_core::heap::{HeapSlotField, cmp_delayed, cmp_ready_ungrouped};
use xqueue_core::{CompactJobId, JobState, QueueId, TagId};

impl QueueData {
    /// Promote all due ungrouped delayed jobs into `ready_heap` (and grouped delayed jobs into lanes).
    pub fn promote_due(&mut self, now: i64) -> usize {
        let mut promoted = 0usize;
        while let Some(top) = self.delayed_heap.peek() {
            let due = self
                .slab
                .get(top)
                .map(|r| r.run_at <= now || r.is_ttl_expired(now))
                .unwrap_or(true);
            if !due {
                break;
            }
            if let Some(key) = self
                .delayed_heap
                .pop(&mut self.slab, HeapSlotField::Delayed, cmp_delayed)
            {
                if let Some(rec) = self.slab.get_mut(key) {
                    rec.state = if rec.priority > 0.0 {
                        JobState::Prioritized
                    } else {
                        JobState::Waiting
                    };
                }
                if let Some(rec) = self.slab.get(key) {
                    let tags: smallvec::SmallVec<[TagId; 4]> =
                        rec.tags_slice().iter().copied().collect();
                    for t in tags {
                        *self.tag_ready_counts.entry(t).or_insert(0) += 1;
                    }
                }
                self.ready_heap
                    .push(key, &mut self.slab, HeapSlotField::Primary, cmp_ready_ungrouped);
                promoted += 1;
            }
        }
        promoted += self.groups.promote_due(now, &mut self.slab);
        promoted
    }

    /// Fast count of ready non-expired jobs matching `required_tags` (for `minWaiting`).
    pub fn count_ready_matching(&self, now: i64, required_tags: &[TagId]) -> usize {
        // Fast O(1) bound when tags are specified and any required tag has 0 ready ungrouped jobs!
        let ungrouped = if required_tags.is_empty() {
            let mut n = 0;
            for k in self.ready_heap.iter() {
                if let Some(r) = self.slab.get(k)
                    && !r.is_ttl_expired(now)
                {
                    n += 1;
                }
            }
            n
        } else if required_tags
            .iter()
            .any(|t| self.tag_ready_counts.get(t).copied().unwrap_or(0) == 0)
        {
            0
        } else {
            let mut n = 0;
            for k in self.ready_heap.iter() {
                if let Some(r) = self.slab.get(k)
                    && !r.is_ttl_expired(now)
                    && r.matches_tags(required_tags)
                {
                    n += 1;
                }
            }
            n
        };
        ungrouped + self.groups.count_ready_matching(now, required_tags, &self.slab)
    }

    /// Count ready + delayed jobs (for `minWaiting` wake scheduling).
    pub fn pending_total(&self) -> usize {
        self.ready_heap.len() + self.delayed_heap.len() + self.groups.total_pending()
    }

    pub fn expire_rate_limit_if_needed(&mut self, now: i64) {
        if let Some(ref rl) = self.rate_limiter
            && rl.is_expired(now)
        {
            self.rate_limiter = None;
        }
    }

    pub fn earliest_delayed_at(&self) -> Option<i64> {
        let a = self
            .delayed_heap
            .peek()
            .and_then(|k| self.slab.get(k))
            .map(xqueue_core::heap::delayed_wake_at);
        let b = self.groups.earliest_delayed_at(&self.slab);
        match (a, b) {
            (Some(x), Some(y)) => Some(x.min(y)),
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        }
    }

    /// Compute waiting / prioritized / delayed / waiting-children counts accurately.
    pub fn queue_bucket_counts(&self, now: i64) -> (u64, u64, u64, u64) {
        let mut waiting = 0u64;
        let mut prioritized = 0u64;
        let mut delayed = 0u64;
        for k in self.ready_heap.iter() {
            if let Some(r) = self.slab.get(k) {
                if r.run_at > now {
                    delayed += 1;
                } else if r.priority > 0.0 {
                    prioritized += 1;
                } else {
                    waiting += 1;
                }
            }
        }
        delayed += self.delayed_heap.len() as u64;
        waiting += self.groups.ready_count() as u64;
        delayed += self.groups.delayed_count() as u64;
        let wc = (self.waiting_deps.len() + self.waiting_children.len()) as u64;
        (waiting, prioritized, delayed, wc)
    }
}

/// Queue shard holding `queue_name -> QueueData` for queues hashing to this shard.
#[derive(Default)]
pub struct QueueShard {
    pub queues: AHashMap<String, QueueData>,
    /// Reverse dependency index: `dependency_id -> set<(queue_name, waiting_job_id)>`
    pub reverse_deps: AHashMap<CompactJobId, AHashSet<(String, CompactJobId)>>,
}

impl QueueShard {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn get_or_create(&mut self, queue: &str, queue_id: QueueId) -> &mut QueueData {
        if !self.queues.contains_key(queue) {
            self.queues
                .insert(queue.to_string(), QueueData::new(queue_id, queue.to_string()));
        }
        self.queues.get_mut(queue).unwrap()
    }
}
