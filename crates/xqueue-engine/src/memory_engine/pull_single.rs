//! Pull & PullBatch entry points with long-poll `WaiterManager` coordination.

use crate::memory_engine::ShardedMemoryEngine;
use std::time::{Duration, Instant};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    Job, MAX_PULL_TIMEOUT_MS, MAX_PULLB_COUNT, PullOptions, TagId, now_ms,
};

pub(crate) struct ClaimedCandidate {
    pub(crate) job: Job,
    pub(crate) token: Option<String>,
    pub(crate) deferred_failure: Option<String>,
    pub(crate) started_at: i64,
    pub(crate) attempts_started: u32,
}

impl ShardedMemoryEngine {
    pub(crate) async fn pull_impl(
        &self,
        queue: &str,
        opts: PullOptions,
    ) -> XResult<Option<(Job, Option<String>)>> {
        let mut batch = self.pull_batch_impl(queue, 1, opts).await?;
        Ok(batch.pop())
    }

    pub(crate) async fn pull_batch_impl(
        &self,
        queue: &str,
        count: usize,
        mut opts: PullOptions,
    ) -> XResult<Vec<(Job, Option<String>)>> {
        let t0 = Instant::now();
        xqueue_core::validation::validate_queue_name(queue)?;
        if count == 0 || count > MAX_PULLB_COUNT {
            return Err(XQueueError::validation(format!(
                "PULLB count must be in 1..={MAX_PULLB_COUNT}"
            )));
        }
        opts.timeout_ms = opts.timeout_ms.min(MAX_PULL_TIMEOUT_MS);
        if !opts.tags.is_empty() {
            opts.tags = xqueue_core::validation::validate_and_dedup_tags(&opts.tags)?;
        }
        if let Some(ref wn) = opts.worker_name {
            opts.worker_name = Some(xqueue_core::validation::validate_worker_name(wn)?);
        }

        // During drain, hold empty pulls until timeout/cancel instead of claiming jobs.
        if self.is_draining() {
            if opts.timeout_ms > 0 {
                tokio::time::sleep(Duration::from_millis(opts.timeout_ms)).await;
            }
            return Ok(Vec::new());
        }

        // Resolve required TagIds. If any requested tag has never been interned, NO job can possibly match!
        let mut required_tags: Vec<TagId> = Vec::with_capacity(opts.tags.len());
        let mut impossible_tag = false;
        for t in &opts.tags {
            match self.interner.lookup(t) {
                Some(id) => required_tags.push(TagId(id)),
                None => {
                    impossible_tag = true;
                    break;
                }
            }
        }

        let is_filtered = !opts.tags.is_empty()
            || opts.min_wait_ms > 0
            || opts.min_waiting > 0
            || opts.group.as_ref().and_then(|g| g.batch.as_ref()).is_some();

        let deadline = Instant::now() + Duration::from_millis(opts.timeout_ms);

        loop {
            if self.is_draining() {
                return Ok(Vec::new());
            }

            // Re-resolve tags if an impossible tag appeared while waiting!
            if impossible_tag {
                required_tags.clear();
                impossible_tag = false;
                for t in &opts.tags {
                    match self.interner.lookup(t) {
                        Some(id) => required_tags.push(TagId(id)),
                        None => {
                            impossible_tag = true;
                            break;
                        }
                    }
                }
            }

            let now = now_ms();
            let (claimed, next_wake_at) = if impossible_tag {
                (Vec::new(), None)
            } else {
                self.try_claim_batch_sync(queue, count, &opts, &required_tags, now)
            };

            if !claimed.is_empty() {
                let delivered = self.deliver_claimed_batch(queue, claimed).await;
                if !delivered.is_empty() {
                    self.throughput.inc_pull(delivered.len() as u64);
                    self.pull_latency
                        .observe_ms(t0.elapsed().as_secs_f64() * 1000.0);
                    return Ok(delivered);
                }
                // All claimed jobs had deferredFailure -> loop to check for more ready jobs!
                continue;
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(Vec::new());
            }

            // Park in WaiterManager and wake on push, next_wake_at (delayed/minWaitMs/rateLimit), or timeout.
            let wait_dur = match next_wake_at {
                Some(wake_ms) => {
                    let delta = (wake_ms - now).max(1) as u64;
                    remaining.min(Duration::from_millis(delta))
                }
                None => remaining,
            };

            let notify = self.waiters.register(queue, is_filtered);
            let _ = tokio::time::timeout(wait_dur, notify.notified()).await;
            self.waiters.unregister(queue, &notify, is_filtered);
        }
    }
}
