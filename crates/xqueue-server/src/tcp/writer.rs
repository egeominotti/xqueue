//! Bounded outbound frame writer and per-connection subscription task registry.

use super::sub_events::{handle_subscribe_events, handle_unsubscribe_events};
use super::sub_relay::{handle_relay_subscribe, handle_relay_unsubscribe};
use super::sub_stream::{handle_subscribe_job_stream, handle_unsubscribe_job_stream};
use ahash::AHashMap;
use bytes::BytesMut;
use parking_lot::Mutex;
use rmpv::Value;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::mpsc;
use xqueue_core::codec::{encode_frame, encode_js_safe_value, json_to_rmpv};
use xqueue_engine::backend::BrokerBackend;

pub(in crate::tcp) const MAX_WRITE_QUEUE_BYTES: usize = 64 * 1024 * 1024;
pub(in crate::tcp) const MAX_SUBS_PER_CONN: usize = 64;

#[derive(Clone)]
pub(in crate::tcp) enum FrameSink {
    Mpsc(mpsc::UnboundedSender<BytesMut>),
    #[cfg(target_os = "linux")]
    Direct(Arc<dyn Fn(BytesMut) + Send + Sync>),
}

/// Outbound bounded byte-budget frame sender so slow readers cannot exhaust server RAM.
#[derive(Clone)]
pub(in crate::tcp) struct BoundedFrameWriter {
    pub(in crate::tcp) sink: FrameSink,
    pub(in crate::tcp) queued_bytes: Arc<AtomicUsize>,
    pub(in crate::tcp) overflowed: Arc<AtomicBool>,
}

impl BoundedFrameWriter {
    pub(in crate::tcp) fn mpsc(
        tx: mpsc::UnboundedSender<BytesMut>,
        queued_bytes: Arc<AtomicUsize>,
        overflowed: Arc<AtomicBool>,
    ) -> Self {
        Self { sink: FrameSink::Mpsc(tx), queued_bytes, overflowed }
    }

    #[cfg(target_os = "linux")]
    pub(in crate::tcp) fn direct(
        f: Arc<dyn Fn(BytesMut) + Send + Sync>,
        queued_bytes: Arc<AtomicUsize>,
        overflowed: Arc<AtomicBool>,
    ) -> Self {
        Self { sink: FrameSink::Direct(f), queued_bytes, overflowed }
    }

    pub(in crate::tcp) fn send_frame(&self, frame: BytesMut) -> bool {
        let len = frame.len();
        let prev = self.queued_bytes.fetch_add(len, Ordering::AcqRel);
        if prev + len > MAX_WRITE_QUEUE_BYTES {
            self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            self.overflowed.store(true, Ordering::Release);
            return false;
        }
        match &self.sink {
            FrameSink::Mpsc(tx) => {
                if tx.send(frame).is_err() {
                    self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
                    return false;
                }
            }
            #[cfg(target_os = "linux")]
            FrameSink::Direct(f) => f(frame),
        }
        true
    }

    pub(in crate::tcp) fn send_payload(&self, payload: &[u8]) -> bool {
        let Ok(frame) = encode_frame(payload) else {
            return false;
        };
        self.send_frame(frame)
    }

    pub(in crate::tcp) fn send_json(&self, val: &serde_json::Value) -> bool {
        match encode_js_safe_value(&json_to_rmpv(val)) {
            Ok(bytes) => self.send_payload(&bytes),
            Err(_) => false,
        }
    }
}

/// Active transport subscriptions owned by a single TCP connection.
#[derive(Default)]
pub(in crate::tcp) struct ConnSubscriptions {
    pub(in crate::tcp) event_task: Option<tokio::task::JoinHandle<()>>,
    pub(in crate::tcp) stream_tasks: AHashMap<String, tokio::task::JoinHandle<()>>,
    pub(in crate::tcp) relay_tasks: AHashMap<(String, String), tokio::task::JoinHandle<()>>,
}

impl ConnSubscriptions {
    pub(in crate::tcp) fn abort_all(&mut self) {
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

pub(in crate::tcp) fn is_subscription_command(cmd: &str) -> bool {
    matches!(
        cmd,
        "SubscribeEvents"
            | "UnsubscribeEvents"
            | "SubscribeJobStream"
            | "UnsubscribeJobStream"
            | "RelaySubscribe"
            | "RelayUnsubscribe"
    )
}

#[allow(clippy::too_many_arguments)]
pub(in crate::tcp) async fn handle_subscription_command(
    cmd_name: &str,
    entries: &[(Value, Value)],
    req_id: Option<&str>,
    conn_id: u64,
    peer_ip: &str,
    backend: &Arc<dyn BrokerBackend>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    match cmd_name {
        "UnsubscribeEvents" => handle_unsubscribe_events(req_id, subs, fw),
        "SubscribeEvents" => handle_subscribe_events(entries, req_id, backend, subs, fw),
        "UnsubscribeJobStream" => handle_unsubscribe_job_stream(entries, req_id, subs, fw),
        "SubscribeJobStream" => {
            handle_subscribe_job_stream(entries, req_id, backend, subs, fw).await;
        }
        "RelayUnsubscribe" => {
            handle_relay_unsubscribe(entries, req_id, conn_id, backend, subs, fw);
        }
        "RelaySubscribe" => {
            handle_relay_subscribe(entries, req_id, conn_id, peer_ip, backend, subs, fw).await;
        }
        _ => {}
    }
}
