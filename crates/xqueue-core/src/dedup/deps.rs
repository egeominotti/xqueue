use crate::id::CompactJobId;
use ahash::AHashSet;
use std::collections::VecDeque;

/// Payload-free completion proof tracker for flow dependencies (`removeOnComplete` + `Cancel`).
/// Pinned proofs stay exempt from FIFO eviction while live waiting dependents exist.
pub struct DependencyCompletionTracker {
    recent: AHashSet<CompactJobId>,
    recent_order: VecDeque<CompactJobId>,
    pinned: AHashSet<CompactJobId>,
    max_recent: usize,
}

impl DependencyCompletionTracker {
    pub fn new(max_recent: usize) -> Self {
        Self {
            recent: AHashSet::new(),
            recent_order: VecDeque::new(),
            pinned: AHashSet::new(),
            max_recent: max_recent.max(1),
        }
    }

    #[inline]
    pub fn contains(&self, id: &CompactJobId) -> bool {
        self.recent.contains(id) || self.pinned.contains(id)
    }

    #[inline]
    pub fn is_pinned(&self, id: &CompactJobId) -> bool {
        self.pinned.contains(id)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.recent.len() + self.pinned.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.recent.is_empty() && self.pinned.is_empty()
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        let room = self.max_recent.saturating_sub(self.recent.len());
        let want = additional.min(room);
        if want > 0 {
            self.recent.reserve(want);
            self.recent_order.reserve(want);
        }
    }

    pub fn mark_completed(&mut self, id: CompactJobId, pin: bool) {
        if pin {
            self.pinned.insert(id.clone());
        }
        if self.recent.insert(id.clone()) {
            self.recent_order.push_back(id);
            while self.recent.len() > self.max_recent {
                if let Some(old) = self.recent_order.pop_front() {
                    self.recent.remove(&old);
                } else {
                    break;
                }
            }
        }
    }

    pub fn pin(&mut self, id: CompactJobId) {
        self.pinned.insert(id);
    }

    pub fn unpin(&mut self, id: &CompactJobId) {
        self.pinned.remove(id);
    }

    pub fn remove(&mut self, id: &CompactJobId) {
        self.recent.remove(id);
        self.pinned.remove(id);
    }

    pub fn clear(&mut self) {
        self.recent.clear();
        self.recent_order.clear();
        self.pinned.clear();
    }
}
