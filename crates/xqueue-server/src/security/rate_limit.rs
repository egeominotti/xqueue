//! Sliding-window per-IP/client rate limiter and settlement bypass rules.

use ahash::AHashMap;
use parking_lot::Mutex;
use std::collections::VecDeque;
use xqueue_core::now_ms;

const DEFAULT_MAX_CLIENTS: usize = 50_000;
const MAX_CLIENT_KEY_LENGTH: usize = 128;

struct RateLimiterState {
    entries: AHashMap<String, VecDeque<i64>>,
    insertion_order: VecDeque<String>,
    last_sweep_ms: i64,
}

/// Sliding-window per-client rate limiter matching bunqueue's `ProtocolRateLimiter`.
/// A `window_ms` of `0` disables rate limiting completely.
pub struct ProtocolRateLimiter {
    max_requests: u32,
    window_ms: u64,
    max_clients: usize,
    state: Mutex<RateLimiterState>,
}

impl ProtocolRateLimiter {
    pub fn new(max_requests: u32, window_ms: u64) -> Self {
        Self {
            max_requests: max_requests.max(1),
            window_ms,
            max_clients: DEFAULT_MAX_CLIENTS,
            state: Mutex::new(RateLimiterState {
                entries: AHashMap::new(),
                insertion_order: VecDeque::new(),
                last_sweep_ms: 0,
            }),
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

    pub fn is_allowed(&self, key: &str) -> bool {
        if self.window_ms == 0 {
            return true;
        }
        let now = now_ms();
        let window = self.window_ms as i64;
        let norm_key = Self::normalize_key(key);
        let mut st = self.state.lock();

        if !st.entries.contains_key(norm_key) {
            if st.entries.len() >= self.max_clients {
                if now.saturating_sub(st.last_sweep_ms) >= 1_000 {
                    Self::sweep_expired(&mut st, now, window);
                }
                while st.entries.len() >= self.max_clients {
                    let Some(oldest) = st.insertion_order.pop_front() else {
                        break;
                    };
                    st.entries.remove(&oldest);
                }
            }
            let owned = norm_key.to_string();
            st.insertion_order.push_back(owned.clone());
            st.entries.insert(owned, VecDeque::new());
        }

        let deque = st.entries.get_mut(norm_key).expect("inserted above");
        while let Some(&front) = deque.front() {
            if now.saturating_sub(front) >= window {
                deque.pop_front();
            } else {
                break;
            }
        }
        if deque.len() >= self.max_requests as usize {
            return false;
        }
        deque.push_back(now);
        true
    }

    pub fn remove_client(&self, key: &str) {
        let norm_key = Self::normalize_key(key);
        let mut st = self.state.lock();
        st.entries.remove(norm_key);
    }

    fn sweep_expired(st: &mut RateLimiterState, now: i64, window: i64) {
        st.last_sweep_ms = now;
        st.entries.retain(|_, deque| {
            while let Some(&front) = deque.front() {
                if now.saturating_sub(front) >= window {
                    deque.pop_front();
                } else {
                    break;
                }
            }
            !deque.is_empty()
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
    if let Some(rest) = path.strip_prefix("/jobs/") {
        if let Some((id, suffix)) = rest.split_once('/') {
            return !id.is_empty()
                && matches!(suffix, "ack" | "fail" | "heartbeat" | "extend-lock");
        }
    }
    if let Some(rest) = path.strip_prefix("/workers/") {
        if let Some((id, suffix)) = rest.split_once('/') {
            return !id.is_empty() && suffix == "heartbeat";
        }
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
