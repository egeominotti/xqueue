//! Bounded outbound frame writer and per-connection subscription task registry.

use ahash::AHashMap;
use bytes::BytesMut;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::mpsc;
use xqueue_core::codec::{encode_frame, encode_js_safe_value, json_to_rmpv};

pub(super) const MAX_WRITE_QUEUE_BYTES: usize = 64 * 1024 * 1024;
pub(super) const MAX_SUBS_PER_CONN: usize = 64;

/// Outbound bounded byte-budget frame sender so slow readers cannot exhaust server RAM.
#[derive(Clone)]
pub(super) struct BoundedFrameWriter {
    pub(super) tx: mpsc::UnboundedSender<BytesMut>,
    pub(super) queued_bytes: Arc<AtomicUsize>,
    pub(super) overflowed: Arc<AtomicBool>,
}

impl BoundedFrameWriter {
    pub(super) fn send_payload(&self, payload: &[u8]) -> bool {
        let Ok(frame) = encode_frame(payload) else {
            return false;
        };
        let len = frame.len();
        let prev = self.queued_bytes.fetch_add(len, Ordering::AcqRel);
        if prev + len > MAX_WRITE_QUEUE_BYTES {
            self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            self.overflowed.store(true, Ordering::Release);
            return false;
        }
        if self.tx.send(frame).is_err() {
            self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            return false;
        }
        true
    }

    pub(super) fn send_json(&self, val: &serde_json::Value) -> bool {
        match encode_js_safe_value(&json_to_rmpv(val)) {
            Ok(bytes) => self.send_payload(&bytes),
            Err(_) => false,
        }
    }
}

/// Active transport subscriptions owned by a single TCP connection.
#[derive(Default)]
pub(super) struct ConnSubscriptions {
    pub(super) event_task: Option<tokio::task::JoinHandle<()>>,
    pub(super) stream_tasks: AHashMap<String, tokio::task::JoinHandle<()>>,
    pub(super) relay_tasks: AHashMap<(String, String), tokio::task::JoinHandle<()>>,
}

impl ConnSubscriptions {
    pub(super) fn abort_all(&mut self) {
        if let Some(t) = self.event_task.take() {
            t.abort();
        }
        for (_, t) in self.stream_tasks.drain() {
            t.abort();
        }
        for (_, t) in self.relay_tasks.drain() {
            t.abort();
        }
    }
}
