//! Weighted TPM rate limiters, holder-set concurrency limiters, and per-group limiters.
//!
//! Implements bunqueue's exact oversize solo-admission semantics so prompts/jobs with
//! `weight > limit` never deadlock the queue head.

mod group_admission;
mod group_limiter;
mod queue_conc;
mod queue_rate;

pub use group_limiter::{GroupLimitState, GroupLimiterManager};
pub use queue_conc::QueueConcurrencyLimiter;
pub use queue_rate::QueueRateLimiter;
