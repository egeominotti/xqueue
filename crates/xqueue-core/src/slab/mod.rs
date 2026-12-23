//! Ultra-compact generational arena storage (`JobSlab`) for low-RAM, cache-friendly job tracking.
//!
//! Hot `JobRecord` stays <= 128 bytes inline (2 CPU cache lines), boxing cold/rare fields
//! into `Option<Box<JobExtras>>` so 1,000,000 queued jobs consume less than half the RAM
//! of xqueue and ~35% less RAM than Redis.

mod arena;
mod build;
mod extras;
mod inline_buf;
mod lifecycle;
mod materialize;
mod record;

pub use arena::{JobLocation, JobLocationKind, JobSlab};
pub use extras::JobExtras;
pub use inline_buf::{CompactBytes, CompactStr};
pub use record::{JobFlags, JobRecord, UNLINKED};
