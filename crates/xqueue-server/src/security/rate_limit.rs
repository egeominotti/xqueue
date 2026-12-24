//! Sliding-window per-IP/client rate limiter and settlement bypass rules.

use ahash::AHashMap;
use parking_lot::Mutex;
use std::collections::VecDeque;
use xqueue_core::now_ms;

const DEFAULT_MAX_CLIENTS: usize = 50_000;
const MAX_CLIENT_KEY_LENGTH: usize = 128;
const NUM_SHARDS: usize = 32;

struct WindowCounter {
    buckets: VecDeque<(i64, u32)>,
    total: u32,
}

impl WindowCounter {
    #[inline]
    fn new() -> Self {
        Self {
            buckets: VecDeque::new(),
            total: 0,
        }
    }

    #[inline]
    fn evict_expired(&mut self, now: i64, window: i64) {
        while let Some(&(ts, cnt)) = self.buckets.front() {
            if now.saturating_sub(ts) >= window {
                self.buckets.pop_front();
                self.total = self.total.saturating_sub(cnt);
            } else {
                break;
            }
        }
    }

    #[inline]
    fn record_n(&mut self, now: i64, n: u32) {
        if let Some((last_ts, cnt)) = self.buckets.back_mut()
            && *last_ts == now
        {
            *cnt = cnt.saturating_add(n);
        } else {
            self.buckets.push_back((now, n));
        }
        self.total = self.total.saturating_add(n);
    }
}

struct RateLimiterShard {
    entries: AHashMap<String, WindowCounter>,
    insertion_order: VecDeque<String>,
    last_sweep_ms: i64,
}

/// Sharded sliding-window per-client rate limiter matching xqueue's `ProtocolRateLimiter`.
/// A `window_ms` of `0` disables rate limiting completely.
pub struct ProtocolRateLimiter {
    max_requests: u32,
    window_ms: u64,
    max_clients_per_shard: usize,
    shards: Box<[Mutex<RateLimiterShard>]>,
}

impl ProtocolRateLimiter {
    pub fn new(max_requests: u32, window_ms: u64) -> Self {
        let shards: Vec<Mutex<RateLimiterShard>> = (0..NUM_SHARDS)
            .map(|_| {
                Mutex::new(RateLimiterShard {
                    entries: AHashMap::new(),
                    insertion_order: VecDeque::new(),
                    last_sweep_ms: 0,
                })
            })
            .collect();
        Self {
            max_requests: max_requests.max(1),
            window_ms,
            max_clients_per_shard: DEFAULT_MAX_CLIENTS.div_ceil(NUM_SHARDS),
            shards: shards.into_boxed_slice(),
        }
    }

    fn normalize_key(key: &str) -> &str {
        if key.len() <= MAX_CLIENT_KEY_LENGTH {
            return key;
        }
        let mut end = MAX_CLIENT_KEY_LENGTH;
        while end > 0 && !key.is_char_boundary(end) {
            end -= 1;
        }
        &key[..end]
    }

    #[inline]
    pub fn shard_for_key(&self, key: &str) -> usize {
        xqueue_core::shard_index(Self::normalize_key(key), NUM_SHARDS)
    }

    pub fn is_allowed(&self, key: &str) -> bool {
        if self.window_ms == 0 {
            return true;
        }
        let norm_key = Self::normalize_key(key);
        let shard = xqueue_core::shard_index(norm_key, NUM_SHARDS);
        self.consume_up_to_at(shard, norm_key, 1, now_ms()) == 1
    }

    #[inline]
    pub fn is_allowed_at(&self, shard_idx: usize, key: &str, now: i64) -> bool {
        if self.window_ms == 0 {
            return true;
        }
        self.consume_up_to_at(shard_idx, key, 1, now) == 1
    }

    /// Consume up to `count` tokens atomically under one shard lock for millisecond `now`.
    /// Returns the number of requests allowed (`0..=count`) with exact sliding-window semantics.
    pub fn consume_up_to_at(&self, shard_idx: usize, key: &str, count: u32, now: i64) -> u32 {
        if self.window_ms == 0 || count == 0 {
            return count;
        }
        let window = self.window_ms as i64;
        let norm_key = Self::normalize_key(key);
        let mut st = self.shards[shard_idx].lock();

        if let Some(counter) = st.entries.get_mut(norm_key) {
            counter.evict_expired(now, window);
            let avail = self.max_requests.saturating_sub(counter.total);
            let take = avail.min(count);
            if take > 0 {
                counter.record_n(now, take);
            }
            return take;
        }

        if st.entries.len() >= self.max_clients_per_shard {
            if now.saturating_sub(st.last_sweep_ms) >= 1_000 {
                Self::sweep_expired(&mut st, now, window);
            }
            while st.entries.len() >= self.max_clients_per_shard {
                let Some(oldest) = st.insertion_order.pop_front() else {
                    break;
                };
                st.entries.remove(&oldest);
            }
        }
        let take = self.max_requests.min(count);
        let owned = norm_key.to_string();
        st.insertion_order.push_back(owned.clone());
        let mut counter = WindowCounter::new();
        if take > 0 {
            counter.record_n(now, take);
        }
        st.entries.insert(owned, counter);
        take
    }

    pub fn remove_client(&self, key: &str) {
        let norm_key = Self::normalize_key(key);
        let shard = xqueue_core::shard_index(norm_key, NUM_SHARDS);
        let st = &mut *self.shards[shard].lock();
        st.entries.remove(norm_key);
        if st.insertion_order.len() > st.entries.len().saturating_add(self.max_clients_per_shard) {
            let entries = &st.entries;
            st.insertion_order.retain(|k| entries.contains_key(k));
        }
    }

    fn sweep_expired(st: &mut RateLimiterShard, now: i64, window: i64) {
        st.last_sweep_ms = now;
        st.entries.retain(|_, counter| {
            counter.evict_expired(now, window);
            counter.total > 0
        });
        let entries = &st.entries;
        st.insertion_order.retain(|k| entries.contains_key(k));
    }
}

/// Settlement & lease-renewal HTTP routes exempt from rate limiting when authenticated
/// (matches `RE_HTTP_SETTLEMENT` in `httpEndpoints.ts`).
pub fn is_http_settlement_route(method: &str, path: &str) -> bool {
    if method != "POST" {
        return false;
    }
    if matches!(
        path,
        "/jobs/ack-batch" | "/jobs/extend-locks" | "/jobs/heartbeat-batch"
    ) {
        return true;
    }
    if let Some(rest) = path.strip_prefix("/jobs/")
        && let Some((id, suffix)) = rest.split_once('/') {
            return !id.is_empty()
                && matches!(suffix, "ack" | "fail" | "heartbeat" | "extend-lock");
        }
    if let Some(rest) = path.strip_prefix("/workers/")
        && let Some((id, suffix)) = rest.split_once('/') {
            return !id.is_empty() && suffix == "heartbeat";
        }
    false
}

/// TCP commands exempt from rate limiting when authenticated (`tcp/constants.ts:24-39`).
pub fn is_settlement_command(cmd: &str) -> bool {
    matches!(
        cmd,
        "ACK"
            | "ACKB"
            | "FAIL"
            | "JobHeartbeat"
            | "JobHeartbeatB"
            | "Heartbeat"
            | "ExtendLock"
            | "ExtendLocks"
            | "MoveToWait"
            | "UpdateResult"
            | "UnregisterWorker"
            | "RelayHeartbeat"
            | "RelayAck"
            | "RelayUnregisterNode"
    )
}

/// WebSocket commands exempt from rate limiting when authenticated (`ws/constants.ts:5-17`).
pub fn is_ws_settlement_command(cmd: &str) -> bool {
    matches!(
        cmd,
        "ACK"
            | "ACKB"
            | "FAIL"
            | "JobHeartbeat"
            | "JobHeartbeatB"
            | "Heartbeat"
            | "ExtendLock"
            | "ExtendLocks"
            | "MoveToWait"
            | "UpdateResult"
            | "UnregisterWorker"
    )
}
