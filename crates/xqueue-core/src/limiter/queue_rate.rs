/// Token-bucket weighted rate limiter for a queue (`src/domain/types/queue.ts:38-97`).
#[derive(Debug, Clone)]
pub struct QueueRateLimiter {
    pub limit: u64,
    pub duration_ms: i64,
    pub expires_at: Option<i64>,
    tokens: f64,
    last_refill_ms: i64,
}

impl QueueRateLimiter {
    pub fn new(limit: u64, duration_ms: i64, ttl_ms: Option<i64>, now: i64) -> Self {
        let dur = if duration_ms > 0 { duration_ms } else { 1000 };
        let expires_at = ttl_ms.filter(|&t| t > 0).map(|t| now.saturating_add(t));
        Self {
            limit,
            duration_ms: dur,
            expires_at,
            tokens: limit as f64,
            last_refill_ms: now,
        }
    }

    #[inline]
    pub fn is_expired(&self, now: i64) -> bool {
        matches!(self.expires_at, Some(exp) if now >= exp)
    }

    fn refill(&mut self, now: i64) {
        let elapsed = (now - self.last_refill_ms).max(0) as f64;
        if elapsed > 0.0 {
            let rate_per_ms = (self.limit as f64) / (self.duration_ms as f64);
            self.tokens = (self.tokens + elapsed * rate_per_ms).min(self.limit as f64);
            self.last_refill_ms = now;
        }
    }

    /// Check if `cost` units can be acquired right now without consuming tokens.
    pub fn check_acquire(&mut self, cost: u64, now: i64) -> Result<(), i64> {
        self.refill(now);
        let needed = cost.max(1) as f64;
        let cap = self.limit as f64;
        if needed > cap {
            if self.tokens + 1e-9 >= cap {
                Ok(())
            } else {
                let deficit = (cap - self.tokens).max(0.0);
                let rate_per_ms = cap / (self.duration_ms as f64);
                let wait = (deficit / rate_per_ms).ceil().max(1.0) as i64;
                Err(now.saturating_add(wait))
            }
        } else if self.tokens + 1e-9 >= needed {
            Ok(())
        } else {
            let deficit = (needed - self.tokens).max(0.0);
            let rate_per_ms = cap / (self.duration_ms as f64);
            let wait = (deficit / rate_per_ms).ceil().max(1.0) as i64;
            Err(now.saturating_add(wait))
        }
    }

    /// Try to acquire `cost` units (`>= 1`).
    /// Oversize rule: if `cost > limit`, admits solo iff bucket is completely full (`tokens >= limit`),
    /// then drains `tokens = 0.0`.
    pub fn try_acquire(&mut self, cost: u64, now: i64) -> Result<(), i64> {
        self.refill(now);
        let needed = cost.max(1) as f64;
        let cap = self.limit as f64;
        if needed > cap {
            if self.tokens + 1e-9 >= cap {
                self.tokens = 0.0;
                Ok(())
            } else {
                let deficit = (cap - self.tokens).max(0.0);
                let rate_per_ms = cap / (self.duration_ms as f64);
                let wait = (deficit / rate_per_ms).ceil().max(1.0) as i64;
                Err(now.saturating_add(wait))
            }
        } else if self.tokens + 1e-9 >= needed {
            self.tokens = (self.tokens - needed).max(0.0);
            Ok(())
        } else {
            let deficit = (needed - self.tokens).max(0.0);
            let rate_per_ms = cap / (self.duration_ms as f64);
            let wait = (deficit / rate_per_ms).ceil().max(1.0) as i64;
            Err(now.saturating_add(wait))
        }
    }

    /// Remaining milliseconds until at least `cost` (default 1) token is available (0 if available now).
    pub fn ttl_ms(&mut self, cost: u64, now: i64) -> i64 {
        self.refill(now);
        let needed = (cost.max(1) as f64).min(self.limit as f64);
        if self.tokens + 1e-9 >= needed {
            0
        } else {
            let deficit = (needed - self.tokens).max(0.0);
            let rate_per_ms = (self.limit as f64) / (self.duration_ms as f64);
            (deficit / rate_per_ms).ceil().max(1.0) as i64
        }
    }
}
