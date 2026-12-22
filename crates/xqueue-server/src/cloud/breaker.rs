//! Circuit breaker for CloudAgent telemetry delivery (`circuitBreaker.ts`).
//! States: Closed -> Open -> HalfOpen -> Closed.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

pub(super) struct CircuitBreaker {
    state: BreakerState,
    failures: u32,
    opened_at_ms: i64,
    threshold: u32,
    reset_ms: i64,
}

impl CircuitBreaker {
    pub(super) fn new(threshold: u32, reset_ms: u64) -> Self {
        Self {
            state: BreakerState::Closed,
            failures: 0,
            opened_at_ms: 0,
            threshold: threshold.max(1),
            reset_ms: reset_ms.max(1) as i64,
        }
    }

    pub(super) fn allow(&mut self, now: i64) -> bool {
        match self.state {
            BreakerState::Closed => true,
            BreakerState::Open => {
                if now.saturating_sub(self.opened_at_ms) >= self.reset_ms {
                    self.state = BreakerState::HalfOpen;
                    true
                } else {
                    false
                }
            }
            BreakerState::HalfOpen => true,
        }
    }

    pub(super) fn record_success(&mut self) {
        self.failures = 0;
        self.state = BreakerState::Closed;
        self.opened_at_ms = 0;
    }

    pub(super) fn record_failure(&mut self, now: i64) {
        self.failures += 1;
        if self.state == BreakerState::HalfOpen || self.failures >= self.threshold {
            self.state = BreakerState::Open;
            self.opened_at_ms = now;
        }
    }
}
