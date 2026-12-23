use crate::id::CompactJobId;
use ahash::{AHashMap, AHashSet};
use std::collections::VecDeque;
use std::hash::Hash;

/// Bounded FIFO set (evicts oldest 10% batch when full, matching xqueue's `BoundedSet`).
pub struct BoundedFifoSet<K> {
    set: AHashSet<K>,
    order: VecDeque<K>,
    max_size: usize,
}

impl<K: Eq + Hash + Clone> BoundedFifoSet<K> {
    pub fn new(max_size: usize) -> Self {
        Self {
            set: AHashSet::new(),
            order: VecDeque::new(),
            max_size: max_size.max(1),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.set.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    #[inline]
    pub fn contains(&self, k: &K) -> bool {
        self.set.contains(k)
    }

    pub fn insert(&mut self, k: K) -> Vec<K> {
        let mut evicted = Vec::new();
        self.insert_into(k, &mut evicted);
        evicted
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        let room = self.max_size.saturating_sub(self.set.len());
        let want = additional.min(room);
        if want > 0 {
            self.set.reserve(want);
            self.order.reserve(want);
        }
    }

    pub fn insert_into(&mut self, k: K, evicted: &mut Vec<K>) {
        if self.set.len() < self.max_size {
            if self.set.insert(k.clone()) {
                self.order.push_back(k);
            }
            return;
        }
        if self.set.contains(&k) {
            return;
        }
        let drop_n = (self.max_size / 10).max(1);
        let mut dropped = 0;
        while dropped < drop_n {
            if let Some(old) = self.order.pop_front() {
                if self.set.remove(&old) {
                    evicted.push(old);
                    dropped += 1;
                }
            } else {
                break;
            }
        }
        self.set.insert(k.clone());
        self.order.push_back(k);
    }

    pub fn remove(&mut self, k: &K) -> bool {
        self.set.remove(k)
    }

    pub fn clear(&mut self) {
        self.set.clear();
        self.order.clear();
    }
}

/// Memory-only TTL ring retaining results for `removeOnComplete` jobs so post-ACK `WaitJob` succeeds.
/// Preserves explicit `null` (`Some([0xc0])`) vs omitted/`undefined` (`None`).
#[derive(Debug, Clone)]
pub struct RemovedResultEntry {
    pub result_msgpack: Option<Box<[u8]>>,
    pub expires_at: i64,
}

pub struct RemovedResultsRing {
    map: AHashMap<CompactJobId, RemovedResultEntry>,
    order: VecDeque<(CompactJobId, i64)>,
    pub retention_ms: i64,
    pub max_entries: usize,
}

impl RemovedResultsRing {
    pub fn new(retention_ms: i64, max_entries: usize) -> Self {
        Self {
            map: AHashMap::new(),
            order: VecDeque::new(),
            retention_ms,
            max_entries,
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn record(&mut self, id: CompactJobId, result_msgpack: Option<Box<[u8]>>, now: i64) {
        if self.retention_ms <= 0 || self.max_entries == 0 {
            return;
        }
        self.evict_expired(now);
        if self.map.len() >= self.max_entries {
            let drop_n = (self.max_entries / 10).max(1);
            let mut dropped = 0;
            while dropped < drop_n {
                if let Some((old_id, _)) = self.order.pop_front() {
                    if self.map.remove(&old_id).is_some() {
                        dropped += 1;
                    }
                } else {
                    break;
                }
            }
        }
        let expires_at = now.saturating_add(self.retention_ms);
        self.map.insert(
            id.clone(),
            RemovedResultEntry {
                result_msgpack,
                expires_at,
            },
        );
        self.order.push_back((id, expires_at));
    }

    pub fn get(&mut self, id: &CompactJobId, now: i64) -> Option<Option<Box<[u8]>>> {
        let entry = self.map.get(id)?;
        if now >= entry.expires_at {
            self.map.remove(id);
            return None;
        }
        Some(entry.result_msgpack.clone())
    }

    pub fn remove(&mut self, id: &CompactJobId) {
        self.map.remove(id);
    }

    pub fn evict_expired(&mut self, now: i64) {
        while let Some((_, exp)) = self.order.front() {
            if *exp <= now {
                if let Some((id, exp_ts)) = self.order.pop_front()
                    && self
                        .map
                        .get(&id)
                        .is_some_and(|e| e.expires_at == exp_ts)
                {
                    self.map.remove(&id);
                }
            } else {
                break;
            }
        }
    }

    pub fn clear(&mut self) {
        self.map.clear();
        self.order.clear();
    }
}
