//! Zero-allocation atomic latency histograms (exact bunqueue 15 buckets + +Inf)
//! and EMA throughput rate tracking.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// Exact finite histogram buckets in milliseconds matching bunqueue (`latencyTracker.ts`).
pub const LATENCY_BUCKETS_MS: [f64; 15] = [
    0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0,
    10000.0,
];

/// Zero-alloc lock-free atomic histogram for Prometheus & dashboard latency percentiles.
pub struct LatencyHistogram {
    buckets: [AtomicU64; 16], // 15 finite + 1 overflow (+Inf)
    count: AtomicU64,
    sum_us: AtomicU64, // stored in microseconds for atomic accumulation
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    pub fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn observe_ms(&self, ms: f64) {
        let clamped = if ms.is_finite() && ms >= 0.0 { ms } else { 0.0 };
        let idx = LATENCY_BUCKETS_MS
            .iter()
            .position(|&b| clamped <= b)
            .unwrap_or(15);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_us
            .fetch_add((clamped * 1000.0) as u64, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    pub fn sum_seconds(&self) -> f64 {
        self.sum_us.load(Ordering::Relaxed) as f64 / 1_000_000.0
    }

    pub fn avg_ms(&self) -> f64 {
        let c = self.count();
        if c == 0 {
            0.0
        } else {
            (self.sum_us.load(Ordering::Relaxed) as f64 / 1000.0) / (c as f64)
        }
    }

    /// Cumulative bucket counts for Prometheus exposition (15 finite + +Inf).
    pub fn cumulative_buckets(&self) -> ([u64; 15], u64) {
        let mut out = [0u64; 15];
        let mut acc = 0u64;
        for (i, slot) in out.iter_mut().enumerate() {
            acc += self.buckets[i].load(Ordering::Relaxed);
            *slot = acc;
        }
        acc += self.buckets[15].load(Ordering::Relaxed);
        (out, acc)
    }

    /// Estimate percentile in milliseconds from histogram buckets.
    pub fn percentile_ms(&self, p: f64) -> f64 {
        let (cum, total) = self.cumulative_buckets();
        if total == 0 {
            return 0.0;
        }
        let target = ((total as f64) * p).ceil().max(1.0) as u64;
        for (i, &c) in cum.iter().enumerate() {
            if c >= target {
                return LATENCY_BUCKETS_MS[i];
            }
        }
        LATENCY_BUCKETS_MS[14]
    }
}

/// Sliding-window / EMA throughput tracker for push/pull/complete/fail rates.
pub struct ThroughputTracker {
    push_total: AtomicU64,
    pull_total: AtomicU64,
    complete_total: AtomicU64,
    fail_total: AtomicU64,
    ema: Mutex<EmaState>,
}

struct EmaState {
    last_ts_ms: i64,
    last_push: u64,
    last_pull: u64,
    last_complete: u64,
    last_fail: u64,
    push_rate: f64,
    pull_rate: f64,
    complete_rate: f64,
    fail_rate: f64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ThroughputRates {
    pub push_per_sec: f64,
    pub pull_per_sec: f64,
    pub complete_per_sec: f64,
    pub fail_per_sec: f64,
}

impl Default for ThroughputTracker {
    fn default() -> Self {
        Self::new(crate::id::now_ms())
    }
}

impl ThroughputTracker {
    pub fn new(now_ms: i64) -> Self {
        Self {
            push_total: AtomicU64::new(0),
            pull_total: AtomicU64::new(0),
            complete_total: AtomicU64::new(0),
            fail_total: AtomicU64::new(0),
            ema: Mutex::new(EmaState {
                last_ts_ms: now_ms,
                last_push: 0,
                last_pull: 0,
                last_complete: 0,
                last_fail: 0,
                push_rate: 0.0,
                pull_rate: 0.0,
                complete_rate: 0.0,
                fail_rate: 0.0,
            }),
        }
    }

    #[inline]
    pub fn inc_push(&self, n: u64) {
        self.push_total.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_pull(&self, n: u64) {
        self.pull_total.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_complete(&self, n: u64) {
        self.complete_total.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_fail(&self, n: u64) {
        self.fail_total.fetch_add(n, Ordering::Relaxed);
    }

    pub fn totals(&self) -> (u64, u64, u64, u64) {
        (
            self.push_total.load(Ordering::Relaxed),
            self.pull_total.load(Ordering::Relaxed),
            self.complete_total.load(Ordering::Relaxed),
            self.fail_total.load(Ordering::Relaxed),
        )
    }

    pub fn sample_rates(&self, now_ms: i64) -> ThroughputRates {
        let mut st = self.ema.lock();
        let dt_ms = now_ms.saturating_sub(st.last_ts_ms);
        if dt_ms >= 250 {
            let dt_s = (dt_ms as f64) / 1000.0;
            let (p, u, c, f) = self.totals();
            let alpha = 0.4;
            let inst_p = p.saturating_sub(st.last_push) as f64 / dt_s;
            let inst_u = u.saturating_sub(st.last_pull) as f64 / dt_s;
            let inst_c = c.saturating_sub(st.last_complete) as f64 / dt_s;
            let inst_f = f.saturating_sub(st.last_fail) as f64 / dt_s;
            st.push_rate = alpha * inst_p + (1.0 - alpha) * st.push_rate;
            st.pull_rate = alpha * inst_u + (1.0 - alpha) * st.pull_rate;
            st.complete_rate = alpha * inst_c + (1.0 - alpha) * st.complete_rate;
            st.fail_rate = alpha * inst_f + (1.0 - alpha) * st.fail_rate;
            st.last_ts_ms = now_ms;
            st.last_push = p;
            st.last_pull = u;
            st.last_complete = c;
            st.last_fail = f;
        }
        ThroughputRates {
            push_per_sec: st.push_rate,
            pull_per_sec: st.pull_rate,
            complete_per_sec: st.complete_rate,
            fail_per_sec: st.fail_rate,
        }
    }
}
