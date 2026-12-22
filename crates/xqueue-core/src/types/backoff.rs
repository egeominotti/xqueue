use super::{BackoffConfig, DEFAULT_MAX_BACKOFF_MS, MAX_BACKOFF_DELAY_MS};

/// Largest finite power of two exponent matching `bunqueue-ref/src/domain/job/state.ts`.
const MAX_BACKOFF_EXPONENT: u32 = 1023;

/// Calculate retry backoff delay matching bunqueue's `calculateBackoff` & BullMQ jitter formula
/// (`bunqueue-ref/src/domain/job/state.ts:65-93`).
pub fn calculate_backoff(
    base_backoff_ms: f64,
    config: Option<&BackoffConfig>,
    attempts: u32,
) -> i64 {
    let (kind, raw_base, max_delay, jitter) = match config {
        Some(cfg) => (
            cfg.kind.as_str(),
            cfg.delay,
            cfg.max_delay
                .filter(|m| m.is_finite() && *m >= 0.0)
                .unwrap_or(DEFAULT_MAX_BACKOFF_MS as f64)
                .clamp(0.0, MAX_BACKOFF_DELAY_MS as f64),
            cfg.jitter.filter(|j| j.is_finite()).map(|j| j.clamp(0.0, 1.0)),
        ),
        None => (
            "exponential",
            base_backoff_ms,
            DEFAULT_MAX_BACKOFF_MS as f64,
            None,
        ),
    };

    let base = if raw_base.is_nan() || raw_base < 0.0 {
        1000.0
    } else if raw_base == 0.0 {
        0.0
    } else {
        raw_base
    };

    if max_delay == 0.0 || base == 0.0 {
        return 0;
    }

    let apply_bullmq_jitter = |capped: f64, j: f64| -> f64 {
        if j == 0.0 || capped <= 0.0 {
            capped
        } else {
            let r: f64 = rand::random();
            (r * capped * j + capped * (1.0 - j)).floor()
        }
    };

    let result = if kind == "fixed" {
        if let Some(j) = jitter {
            apply_bullmq_jitter(base.min(max_delay), j)
        } else {
            let r: f64 = rand::random();
            let jittered = base * (0.8 + r * 0.4);
            if jittered.is_finite() {
                jittered.min(max_delay).floor()
            } else {
                max_delay.floor()
            }
        }
    } else {
        let exp = attempts.min(MAX_BACKOFF_EXPONENT) as i32;
        let scaled = base * 2.0_f64.powi(exp);
        if let Some(j) = jitter {
            let capped = if scaled.is_finite() {
                scaled.round().min(max_delay)
            } else {
                max_delay
            };
            apply_bullmq_jitter(capped, j)
        } else {
            let r: f64 = rand::random();
            let jittered = scaled * (0.5 + r);
            if jittered.is_finite() {
                jittered.min(max_delay).floor()
            } else {
                max_delay.floor()
            }
        }
    };

    if result.is_finite() {
        result.clamp(0.0, max_delay) as i64
    } else {
        max_delay as i64
    }
}

/// `DelayedError` backoff: positive base (fallback 1000), no growth/jitter, capped at positive finite maxDelay.
pub fn calculate_delayed_error_delay(base_ms: f64, config: Option<&BackoffConfig>) -> i64 {
    let raw = config.map(|c| c.delay).unwrap_or(base_ms);
    let base = if raw.is_finite() && raw > 0.0 {
        raw
    } else {
        1000.0
    };
    let cap = match config.and_then(|c| c.max_delay) {
        Some(m) if m.is_finite() && m > 0.0 => m,
        _ => DEFAULT_MAX_BACKOFF_MS as f64,
    };
    base.min(cap).floor().max(1.0) as i64
}
