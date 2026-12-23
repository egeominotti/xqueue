//! Per-connection state struct and buffer/teardown lifecycle for Linux `io_uring` workers.

use super::UringShared;
use super::bridge::{SubBridge, spawn_disconnect_teardown};
use super::conn_flush::PendingPlainPush;
use crate::tcp::writer::MAX_WRITE_QUEUE_BYTES;
use crate::tcp_dispatch::DispatchContext;
use bytes::{BufMut, BytesMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, watch};
use xqueue_core::{CompactJobId, MAX_FRAME_SIZE, now_ms};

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
    pub(super) recv_raw: Box<[u8; RECV_CHUNK_BYTES]>,
    pub(super) recv_inflight: bool,
    pub(super) read_buf: BytesMut,
    pub(super) write_pending: BytesMut,
    pub(super) send_inflight: Option<(BytesMut, usize)>,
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
            recv_raw: Box::new([0u8; RECV_CHUNK_BYTES]),
            recv_inflight: false,
            read_buf: BytesMut::with_capacity(IDLE_BUF_CAP),
            write_pending: BytesMut::with_capacity(IDLE_BUF_CAP),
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
        self.write_pending.put_u32(payload.len() as u32);
        self.write_pending.extend_from_slice(payload);
        true
    }

    #[inline]
    fn write_framed_inline(&mut self, reserve: usize, f: impl FnOnce(&mut bytes::buf::Writer<&mut BytesMut>)) -> bool {
        if self.closing {
            return false;
        }
        self.write_pending.reserve(4 + reserve);
        let start = self.write_pending.len();
        self.write_pending.put_u32(0);
        {
            let mut w = (&mut self.write_pending).writer();
            f(&mut w);
        }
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

    pub(super) fn queue_ok_direct(&mut self, req_id: Option<&str>) -> bool {
        self.write_framed_inline(32 + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 2 } else { 1 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_ok_id_direct(&mut self, id: &CompactJobId, req_id: Option<&str>) -> bool {
        // Static MsgPack headers: `{ "ok": true, "id": ... (, "reqId": ...) }`
        const PFX_2: &[u8] = &[0x82, 0xa2, b'o', b'k', 0xc3, 0xa2, b'i', b'd'];
        const PFX_3: &[u8] = &[0x83, 0xa2, b'o', b'k', 0xc3, 0xa2, b'i', b'd'];
        const REQ_ID_KEY: &[u8] = &[0xa5, b'r', b'e', b'q', b'I', b'd'];
        id.with_str(|s| {
            let rid_len = req_id.map_or(0, str::len);
            self.write_framed_inline(24 + s.len() + rid_len, |w| {
                let buf = w.get_mut();
                buf.put_slice(if req_id.is_some() { PFX_3 } else { PFX_2 });
                if s.len() <= 31 {
                    buf.put_u8(0xa0 | s.len() as u8);
                    buf.put_slice(s.as_bytes());
                } else if s.len() <= 255 {
                    buf.put_u8(0xd9);
                    buf.put_u8(s.len() as u8);
                    buf.put_slice(s.as_bytes());
                } else {
                    let _ = rmp::encode::write_str(w, s);
                }
                if let Some(rid) = req_id {
                    let buf = w.get_mut();
                    buf.put_slice(REQ_ID_KEY);
                    if rid.len() <= 31 {
                        buf.put_u8(0xa0 | rid.len() as u8);
                        buf.put_slice(rid.as_bytes());
                    } else {
                        let _ = rmp::encode::write_str(w, rid);
                    }
                }
            })
        })
    }

    pub(super) fn queue_ok_ids_direct(&mut self, ids: &[CompactJobId], req_id: Option<&str>) -> bool {
        self.write_framed_inline(32 + ids.len() * 38, |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "ids");
            let _ = rmp::encode::write_array_len(w, ids.len() as u32);
            for id in ids {
                id.with_str(|s| {
                    let _ = rmp::encode::write_str(w, s);
                });
            }
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_ping_direct(&mut self, req_id: Option<&str>) -> bool {
        self.write_framed_inline(48 + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "data");
            let _ = rmp::encode::write_map_len(w, 2);
            let _ = rmp::encode::write_str(w, "pong");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "time");
            let _ = rmp::encode::write_u64(w, now_ms().max(0) as u64);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_state_direct(&mut self, id: &str, state: &str, req_id: Option<&str>) -> bool {
        self.write_framed_inline(48 + id.len() + state.len() + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 4 } else { 3 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "id");
            let _ = rmp::encode::write_str(w, id);
            let _ = rmp::encode::write_str(w, "state");
            let _ = rmp::encode::write_str(w, state);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn shrink_idle_buffers(&mut self) {
        if self.in_flight > 0 {
            return;
        }
        if self.read_buf.is_empty() && self.read_buf.capacity() > SHRINK_THRESHOLD {
            self.read_buf = BytesMut::with_capacity(IDLE_BUF_CAP);
        }
        if self.write_pending.is_empty() && self.write_pending.capacity() > SHRINK_THRESHOLD {
            self.write_pending = BytesMut::with_capacity(IDLE_BUF_CAP);
        }
        if self.pull_scratch.capacity() > SHRINK_THRESHOLD {
            self.pull_scratch = Vec::new();
        }
    }

    pub(super) fn run_teardown(&mut self, shared: &Arc<UringShared>, for_shutdown: bool) {
        if self.teardown_done {
            return;
        }
        self.teardown_done = true;
        self.dead.store(true, Ordering::Release);
        if let Some(tx) = self.close_tx.take() {
            spawn_disconnect_teardown(
                shared,
                tx,
                self.sub.take(),
                Arc::clone(&self.in_flight_sem),
                MAX_IN_FLIGHT_PER_CONN as u32,
                self.conn_id,
                self.client_id.clone(),
                for_shutdown,
            );
        }
    }
}
