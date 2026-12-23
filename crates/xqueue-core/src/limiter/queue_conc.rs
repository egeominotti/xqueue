use crate::id::CompactJobId;
use ahash::AHashSet;

/// Holder-set queue concurrency limiter (prevents phantom slot leaks on double release).
#[derive(Debug, Clone, Default)]
pub struct QueueConcurrencyLimiter {
    pub limit: Option<usize>,
    pub expires_at: Option<i64>,
    holders: AHashSet<CompactJobId>,
}

impl QueueConcurrencyLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_limit(
        &mut self,
        limit: usize,
        ttl_seconds: Option<f64>,
        active_ids: impl IntoIterator<Item = CompactJobId>,
        now: i64,
    ) {
        self.limit = Some(limit);
        self.expires_at = ttl_seconds
            .filter(|t| t.is_finite() && *t > 0.0)
            .map(|s| now.saturating_add((s * 1000.0).floor() as i64));
        for id in active_ids {
            self.holders.insert(id);
        }
    }

    pub fn clear_limit(&mut self) {
        self.limit = None;
        self.expires_at = None;
        self.holders.clear();
    }

    pub fn expire_if_needed(&mut self, now: i64) -> bool {
        if let Some(exp) = self.expires_at
            && now >= exp
        {
            self.clear_limit();
            return true;
        }
        false
    }

    #[inline]
    pub fn active_count(&self) -> usize {
        self.holders.len()
    }

    #[inline]
    pub fn can_acquire(&mut self, now: i64) -> bool {
        if self.limit.is_none() {
            return true;
        }
        self.expire_if_needed(now);
        match self.limit {
            Some(cap) => self.holders.len() < cap,
            None => true,
        }
    }

    #[inline]
    pub fn acquire(&mut self, job_id: CompactJobId, now: i64) -> bool {
        if self.limit.is_none() {
            return true;
        }
        if !self.can_acquire(now) {
            return false;
        }
        self.holders.insert(job_id);
        true
    }

    #[inline]
    pub fn release(&mut self, job_id: &CompactJobId) {
        if !self.holders.is_empty() {
            self.holders.remove(job_id);
        }
    }

    pub fn is_maxed(&mut self, now: i64) -> bool {
        self.expire_if_needed(now);
        match self.limit {
            Some(cap) => self.holders.len() >= cap,
            None => false,
        }
    }
}
