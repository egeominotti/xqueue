use crate::id::CompactJobId;
use ahash::AHashMap;

/// Entry stored per unique key in a queue.
#[derive(Debug, Clone)]
pub struct UniqueKeyEntry {
    pub job_id: CompactJobId,
    pub expires_at: Option<i64>,
    pub registered_at: i64,
}

/// Per-queue unique-key deduplication manager.
#[derive(Debug, Clone, Default)]
pub struct UniqueKeyManager {
    keys: AHashMap<Box<str>, UniqueKeyEntry>,
}

impl UniqueKeyManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Look up a live (non-expired) entry; lazily deletes expired key.
    pub fn get_live(&mut self, key: &str, now: i64) -> Option<&UniqueKeyEntry> {
        let expired = self
            .keys
            .get(key)
            .and_then(|e| e.expires_at)
            .is_some_and(|exp| now >= exp);
        if expired {
            self.keys.remove(key);
            return None;
        }
        self.keys.get(key)
    }

    pub fn register(
        &mut self,
        key: impl Into<Box<str>>,
        job_id: CompactJobId,
        ttl_ms: Option<i64>,
        now: i64,
    ) {
        let expires_at = ttl_ms.filter(|&t| t > 0).map(|t| now.saturating_add(t));
        self.keys.insert(
            key.into(),
            UniqueKeyEntry {
                job_id,
                expires_at,
                registered_at: now,
            },
        );
    }

    pub fn extend_ttl(&mut self, key: &str, ttl_ms: i64, now: i64) -> bool {
        if let Some(entry) = self.keys.get_mut(key) {
            entry.expires_at = if ttl_ms > 0 {
                Some(now.saturating_add(ttl_ms))
            } else {
                None
            };
            true
        } else {
            false
        }
    }

    pub fn release(&mut self, key: &str) -> bool {
        self.keys.remove(key).is_some()
    }

    /// Release only if the unique key is still owned by `job_id`.
    pub fn release_if_owner(&mut self, key: &str, job_id: &CompactJobId) -> bool {
        let matches = self.keys.get(key).is_some_and(|e| &e.job_id == job_id);
        if matches {
            self.keys.remove(key);
            true
        } else {
            false
        }
    }

    pub fn prune_expired(&mut self, now: i64) -> usize {
        let before = self.keys.len();
        self.keys
            .retain(|_, e| e.expires_at.is_none_or(|exp| now < exp));
        before - self.keys.len()
    }

    pub fn clear(&mut self) {
        self.keys.clear();
    }
}
