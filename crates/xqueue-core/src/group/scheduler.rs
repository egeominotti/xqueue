use super::batch::{drain_lane_expired_heads, evaluate_group_lane_batch};
use super::lane::{GroupDequeueOutcome, GroupScheduler};
use crate::heap::{HeapSlotField, cmp_delayed, cmp_group_fifo};
use crate::id::{GroupSym, SlotKey, TagId};
use crate::limiter::{GroupLimiterManager, QueueRateLimiter};
use crate::slab::{JobSlab, UNLINKED};
use crate::types::GroupPullOptions;

impl GroupScheduler {
    /// Insert a grouped job into its group lane (ready or delayed based on `run_at <= now`).
    pub fn push(&mut self, key: SlotKey, group: GroupSym, now: i64, slab: &mut JobSlab) {
        let is_ready = match slab.get_mut(key) {
            Some(rec) => {
                self.ensure_fifo_order(rec);
                rec.run_at <= now
            }
            None => return,
        };
        let lane_idx = self.get_or_create_lane(group);
        if is_ready {
            if let Some(lane) = self.lanes[lane_idx as usize].as_mut() {
                lane.ready.push(key, slab, HeapSlotField::Primary, cmp_group_fifo);
            }
            self.total_ready += 1;
            self.attach_ring(lane_idx);
        } else {
            if let Some(lane) = self.lanes[lane_idx as usize].as_mut() {
                lane.delayed.push(key, slab, HeapSlotField::Delayed, cmp_delayed);
            }
            self.total_delayed += 1;
        }
    }

    /// Remove a grouped job from ready or delayed heap in O(log_4 n).
    pub fn remove(&mut self, key: SlotKey, group: GroupSym, slab: &mut JobSlab) -> bool {
        let Some(&lane_idx) = self.by_group.get(&group) else {
            return false;
        };
        let (removed_ready, removed_delayed, ready_now_empty) = {
            let Some(lane) = self.lanes[lane_idx as usize].as_mut() else {
                return false;
            };
            let rr = lane
                .ready
                .remove_key(key, slab, HeapSlotField::Primary, cmp_group_fifo);
            let rd = if !rr {
                lane.delayed
                    .remove_key(key, slab, HeapSlotField::Delayed, cmp_delayed)
            } else {
                false
            };
            (rr, rd, lane.ready.is_empty())
        };
        if removed_ready {
            self.total_ready = self.total_ready.saturating_sub(1);
            if ready_now_empty {
                self.detach_ring(lane_idx);
            }
        }
        if removed_delayed {
            self.total_delayed = self.total_delayed.saturating_sub(1);
        }
        if removed_ready || removed_delayed {
            self.maybe_gc_lane(lane_idx);
            true
        } else {
            false
        }
    }

    /// Round-robin dequeue from eligible group lanes respecting:
    /// - strict FIFO head-of-line within each group (non-matching head skips the group, never bypasses head)
    /// - per-group pause, concurrency, manual rate-limit deadline, and weighted TPM rate limit
    /// - `minWaitMs` maturation & `tags` ALL-containment
    /// - `affinity` pinning (for `PULLB` same-group continuation)
    /// - non-blocking per-group batching (`group.batch`: `minSize` or `timeoutMs` since oldest ready job)
    #[allow(clippy::too_many_arguments)]
    pub fn dequeue_next(
        &mut self,
        now: i64,
        min_wait_ms: i64,
        required_tags: &[TagId],
        group_opts: Option<&GroupPullOptions>,
        affinity: Option<GroupSym>,
        limiters: &mut GroupLimiterManager,
        slab: &mut JobSlab,
        expired_out: &mut Vec<SlotKey>,
    ) -> GroupDequeueOutcome {
        self.dequeue_next_with_queue_rate(
            now,
            min_wait_ms,
            required_tags,
            group_opts,
            affinity,
            limiters,
            None,
            slab,
            expired_out,
        )
    }

    /// Round-robin dequeue with optional queue-level weighted rate-limit pre-check
    /// so queue rate-limit rejection never consumes group rate budget or advances `ring_cursor`.
    #[allow(clippy::too_many_arguments)]
    pub fn dequeue_next_with_queue_rate(
        &mut self,
        now: i64,
        min_wait_ms: i64,
        required_tags: &[TagId],
        group_opts: Option<&GroupPullOptions>,
        affinity: Option<GroupSym>,
        limiters: &mut GroupLimiterManager,
        mut queue_rate_limiter: Option<&mut QueueRateLimiter>,
        slab: &mut JobSlab,
        expired_out: &mut Vec<SlotKey>,
    ) -> GroupDequeueOutcome {
        self.promote_due(now, slab);
        let mut next_wake = self.earliest_delayed_at(slab);

        if self.ring_len == 0 || self.ring_cursor == UNLINKED {
            return GroupDequeueOutcome::Empty {
                next_wake_at: next_wake,
            };
        }

        // Zero-alloc candidate traversal: affinity inspects 1 lane; otherwise walk circular ring in-place.
        let (affinity_lane, ring_steps) = if let Some(aff) = affinity {
            match self.by_group.get(&aff) {
                Some(&idx)
                    if self.lanes[idx as usize]
                        .as_ref()
                        .map(|l| l.in_ring)
                        .unwrap_or(false) =>
                {
                    (Some(idx), 1usize)
                }
                _ => {
                    return GroupDequeueOutcome::Empty {
                        next_wake_at: next_wake,
                    };
                }
            }
        } else {
            (None, self.ring_len)
        };

        let worker_conc = group_opts.and_then(|g| g.concurrency);
        let worker_limit = group_opts.and_then(|g| g.limit.as_ref());
        let batch_opts = if affinity.is_none() {
            group_opts.and_then(|g| g.batch.as_ref())
        } else {
            None
        };

        let mut cur_lane = affinity_lane.unwrap_or(self.ring_cursor);
        for _ in 0..ring_steps {
            if cur_lane == UNLINKED {
                break;
            }
            let lane_idx = cur_lane;
            cur_lane = if affinity_lane.is_some() {
                UNLINKED
            } else {
                self.lanes[lane_idx as usize]
                    .as_ref()
                    .map(|l| l.ring_next)
                    .unwrap_or(UNLINKED)
            };
            let group_sym = match self.lanes[lane_idx as usize].as_mut() {
                Some(lane) => {
                    let drained = drain_lane_expired_heads(lane, now, slab, expired_out);
                    self.total_ready = self.total_ready.saturating_sub(drained);
                    lane.group
                }
                None => continue,
            };

            let head_key = match self.lanes[lane_idx as usize]
                .as_ref()
                .and_then(|l| l.ready.peek())
            {
                Some(k) => k,
                None => {
                    self.detach_ring(lane_idx);
                    self.maybe_gc_lane(lane_idx);
                    continue;
                }
            };

            // Check per-group pause, concurrency, manual rate limit.
            if limiters.is_paused(group_sym) {
                continue;
            }
            if !limiters.has_concurrency_slot(group_sym, worker_conc, now) {
                continue;
            }
            if let Some(manual_until) = limiters.manual_rate_limit_until(group_sym, now) {
                next_wake = Some(next_wake.map_or(manual_until, |e| e.min(manual_until)));
                continue;
            }

            // Strict FIFO head-of-line check for tags & minWaitMs.
            let (head_run_at, head_weight, head_tags_ok) = match slab.get(head_key) {
                Some(r) => (r.run_at, r.weight(), r.matches_tags(required_tags)),
                None => continue,
            };
            if !head_tags_ok {
                continue;
            }
            if min_wait_ms > 0 {
                let mature_at = head_run_at.saturating_add(min_wait_ms);
                if mature_at > now {
                    next_wake = Some(next_wake.map_or(mature_at, |e| e.min(mature_at)));
                    continue;
                }
            }

            // Non-blocking group batch check (contiguous head jobs matching tags/minWaitMs).
            if let Some(batch) = batch_opts
                && let Some(lane) = self.lanes[lane_idx as usize].as_mut()
            {
                let eval = evaluate_group_lane_batch(
                    lane,
                    head_run_at,
                    now,
                    batch,
                    min_wait_ms,
                    required_tags,
                    slab,
                );
                if !eval.ready {
                    if let Some(w) = eval.next_wake_at {
                        next_wake = Some(next_wake.map_or(w, |e| e.min(w)));
                    }
                    continue;
                }
            }

            // Pre-check queue-level rate limit BEFORE charging group rate budget or advancing cursor!
            if let Some(rl) = queue_rate_limiter.as_deref_mut()
                && let Err(retry_at) = rl.check_acquire(head_weight, now)
            {
                next_wake = Some(next_wake.map_or(retry_at, |e| e.min(retry_at)));
                continue;
            }

            // Weighted fixed-window per-group rate limit admission.
            match limiters.try_acquire_rate(group_sym, head_weight, worker_limit, now) {
                Ok(()) => {}
                Err(retry_at) => {
                    next_wake = Some(next_wake.map_or(retry_at, |e| e.min(retry_at)));
                    continue;
                }
            }

            // Commit queue-level rate limit now that group rate limit admitted.
            if let Some(rl) = queue_rate_limiter.as_deref_mut() {
                let _ = rl.try_acquire(head_weight, now);
            }

            // Pop from lane & advance round-robin cursor!
            let next_ring = self.lanes[lane_idx as usize]
                .as_ref()
                .map(|l| l.ring_next)
                .unwrap_or(UNLINKED);
            let popped = self.lanes[lane_idx as usize]
                .as_mut()
                .and_then(|l| l.ready.pop(slab, HeapSlotField::Primary, cmp_group_fifo));
            if let Some(claimed) = popped {
                self.total_ready = self.total_ready.saturating_sub(1);
                let lane_ready_empty = self.lanes[lane_idx as usize]
                    .as_ref()
                    .map(|l| l.ready.is_empty())
                    .unwrap_or(true);
                if lane_ready_empty {
                    self.detach_ring(lane_idx);
                    self.maybe_gc_lane(lane_idx);
                } else if affinity.is_none() && next_ring != UNLINKED {
                    self.ring_cursor = next_ring;
                }
                return GroupDequeueOutcome::Claimed(claimed, group_sym);
            }
        }

        GroupDequeueOutcome::Empty {
            next_wake_at: next_wake,
        }
    }
}
