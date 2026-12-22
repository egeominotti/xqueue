//! Zero-clone GroupScheduler with circular doubly-linked round-robin lanes,
//! BullMQ Pro ascending intra-group priority (`0..=2_097_151`), native `u64` FIFO ordinals,
//! and non-blocking per-group batching (`minSize`/`timeoutMs`).

mod admin;
mod batch;
mod lane;
mod scheduler;

pub use lane::{GroupDequeueOutcome, GroupLane, GroupScheduler};
