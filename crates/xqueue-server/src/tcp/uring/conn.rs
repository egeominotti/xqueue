//! Per-connection state struct and dual-`Vec<u8>` zero-split send/buffer lifecycle
//! for Linux `io_uring` workers.

use super::UringShared;
use super::bridge::{SubBridge, spawn_disconnect_teardown};
use super::conn_flush::PendingPlainPush;
use crate::tcp::writer::MAX_WRITE_QUEUE_BYTES;
use crate::tcp_dispatch::DispatchContext;
use bytes::BytesMut;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, watch};
use xqueue_core::MAX_FRAME_SIZE;

pub(super) const MAX_IN_FLIGHT_PER_CONN: usize = 50;
pub(super) const MAX_FAILED_AUTH_ATTEMPTS: u32 = 5;
pub(super) const MAX_REQ_ID_LENGTH: usize = 256;
const RECV_CHUNK_BYTES: usize = 16 * 1024;
const IDLE_BUF_CAP: usize = 8 * 1024;
const SHRINK_THRESHOLD: usize = 256 * 1024;

pub(super) struct UringConn {
    pub(super) fd: i32,
    pub(super) generation: u32,
    pub(super) conn_id: u64,
    pub(super) client_id: String,
    pub(super) rl_shard: usize,
    pub(super) peer_ip: String,
    pub(super) authenticated: bool,
    pub(super) failed_auth: u32,
    pub(super) auth_deadline: Instant,
    pub(super) recv_raw: Option<Box<[u8; RECV_CHUNK_BYTES]>>,
    pub(super) recv_inflight: bool,
    pub(super) read_buf: BytesMut,
    pub(super) write_pending: Vec<u8>,
    pub(super) send_buf: Vec<u8>,
    pub(super) send_inflight: Option<(usize, usize)>,
    pub(super) send_dirty: bool,
    pub(super) pull_scratch: Vec<u8>,
    pub(super) pending_plain: Vec<PendingPlainPush>,
    pub(super) queued_bytes: usize,
    pub(super) in_flight: usize,
    pub(super) awaiting_sub: bool,
    pub(super) closing: bool,
    pub(super) teardown_done: bool,
    pub(super) dead: Arc<AtomicBool>,
    pub(super) close_tx: Option<watch::Sender<bool>>,
    pub(super) ctx: DispatchContext,
    pub(super) in_flight_sem: Arc<Semaphore>,
    pub(super) sub: Option<SubBridge>,
}

impl UringConn {
    pub(super) fn new(
        fd: i32,
        generation: u32,
        conn_id: u64,
        peer_ip: String,
        has_buf_ring: bool,
        shared: &Arc<UringShared>,
    ) -> Self {
        let client_id = format!("tcp-{conn_id}");
        let rl_shard = shared.rate_limiter.shard_for_key(&client_id);
        let (close_tx, close_rx) = watch::channel(false);
        let ctx = DispatchContext {
            backend: Arc::clone(&shared.backend),
            client_id: Some(client_id.clone()),
            counters: Arc::clone(&shared.counters),
            draining: Arc::clone(&shared.draining),
            backup_metrics: Arc::clone(&shared.backup_metrics),
            conn_closed: Some(close_rx),
        };
        Self {
            fd,
            generation,
            conn_id,
            client_id,
            rl_shard,
            peer_ip,
            authenticated: !shared.auth.is_enabled(),
            failed_auth: 0,
            auth_deadline: Instant::now() + Duration::from_millis(shared.auth_timeout_ms),
            recv_raw: (!has_buf_ring).then(|| Box::new([0u8; RECV_CHUNK_BYTES])),
            recv_inflight: false,
            read_buf: BytesMut::new(),
            write_pending: Vec::with_capacity(IDLE_BUF_CAP),
            send_buf: Vec::with_capacity(IDLE_BUF_CAP),
            send_inflight: None,
            send_dirty: false,
            pull_scratch: Vec::new(),
            pending_plain: Vec::with_capacity(16),
            queued_bytes: 0,
            in_flight: 0,
            awaiting_sub: false,
            closing: false,
            teardown_done: false,
            dead: Arc::new(AtomicBool::new(false)),
            close_tx: Some(close_tx),
            ctx,
            in_flight_sem: Arc::new(Semaphore::new(MAX_IN_FLIGHT_PER_CONN)),
            sub: None,
        }
    }

    pub(super) fn can_parse_more(&self) -> bool {
        !self.closing && !self.awaiting_sub && self.in_flight < MAX_IN_FLIGHT_PER_CONN
    }

    pub(super) fn queue_frame(&mut self, frame: &[u8]) -> bool {
        if self.closing {
            return false;
        }
        if self.queued_bytes.saturating_add(frame.len()) > MAX_WRITE_QUEUE_BYTES {
            self.closing = true;
            return false;
        }
        self.queued_bytes += frame.len();
        self.write_pending.extend_from_slice(frame);
        true
    }

    pub(super) fn queue_payload(&mut self, payload: &[u8]) -> bool {
        if self.closing || payload.len() > MAX_FRAME_SIZE {
            return false;
        }
        let total = 4 + payload.len();
        if self.queued_bytes.saturating_add(total) > MAX_WRITE_QUEUE_BYTES {
            self.closing = true;
            return false;
        }
        self.queued_bytes += total;
        self.write_pending.reserve(total);
        self.write_pending.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        self.write_pending.extend_from_slice(payload);
        true
    }

    #[inline]
    pub(super) fn write_framed_inline(&mut self, reserve: usize, f: impl FnOnce(&mut Vec<u8>)) -> bool {
        if self.closing {
            return false;
        }
        self.write_pending.reserve(4 + reserve);
        let start = self.write_pending.len();
        self.write_pending.extend_from_slice(&[0u8; 4]);
        f(&mut self.write_pending);
        let payload_len = self.write_pending.len() - start - 4;
        let total = 4 + payload_len;
        if payload_len > MAX_FRAME_SIZE || self.queued_bytes.saturating_add(total) > MAX_WRITE_QUEUE_BYTES {
            self.write_pending.truncate(start);
            self.closing = true;
            return false;
        }
        self.write_pending[start..start + 4].copy_from_slice(&(payload_len as u32).to_be_bytes());
        self.queued_bytes += total;
        true
    }

    pub(super) fn shrink_idle_buffers(&mut self) {
        if self.in_flight > 0 { return; }
        if self.read_buf.is_empty() && self.read_buf.capacity() > SHRINK_THRESHOLD {
            self.read_buf = BytesMut::new();
        }
        if self.write_pending.is_empty() && self.write_pending.capacity() > SHRINK_THRESHOLD {
            self.write_pending = Vec::with_capacity(IDLE_BUF_CAP);
        }
        if self.send_inflight.is_none() && self.send_buf.capacity() > SHRINK_THRESHOLD {
            self.send_buf = Vec::with_capacity(IDLE_BUF_CAP);
        }
        if self.pull_scratch.capacity() > SHRINK_THRESHOLD {
            self.pull_scratch = Vec::new();
        }
    }

    pub(super) fn run_teardown(&mut self, shared: &Arc<UringShared>, for_shutdown: bool) {
        if self.teardown_done { return; }
        self.teardown_done = true;
        self.dead.store(true, Ordering::Release);
        if let Some(tx) = self.close_tx.take() {
            spawn_disconnect_teardown(
                shared, tx, self.sub.take(), Arc::clone(&self.in_flight_sem),
                MAX_IN_FLIGHT_PER_CONN as u32, self.conn_id, self.client_id.clone(), for_shutdown,
            );
        }
    }
}
