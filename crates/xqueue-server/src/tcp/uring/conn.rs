//! Per-connection state struct and buffer/teardown lifecycle for Linux `io_uring` workers.

use super::UringShared;
use super::bridge::{SubBridge, spawn_disconnect_teardown};
use crate::tcp::writer::MAX_WRITE_QUEUE_BYTES;
use crate::tcp_dispatch::DispatchContext;
use bytes::{BufMut, BytesMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, watch};
use xqueue_core::codec::encode_job_into;
use xqueue_core::{CompactJobId, Job, MAX_FRAME_SIZE, now_ms};

pub(super) const MAX_IN_FLIGHT_PER_CONN: usize = 50;
pub(super) const MAX_FAILED_AUTH_ATTEMPTS: u32 = 5;
pub(super) const MAX_REQ_ID_LENGTH: usize = 256;
const RECV_CHUNK_BYTES: usize = 16 * 1024;
const IDLE_BUF_CAP: usize = 8 * 1024;

pub(super) struct UringConn {
    pub(super) fd: i32,
    pub(super) generation: u32,
    pub(super) conn_id: u64,
    pub(super) client_id: String,
    pub(super) peer_ip: String,
    pub(super) authenticated: bool,
    pub(super) failed_auth: u32,
    pub(super) auth_deadline: Instant,
    pub(super) recv_raw: Box<[u8; RECV_CHUNK_BYTES]>,
    pub(super) recv_inflight: bool,
    pub(super) read_buf: BytesMut,
    pub(super) write_pending: BytesMut,
    pub(super) send_inflight: Option<(Vec<u8>, usize)>,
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
            peer_ip,
            authenticated: !shared.auth.is_enabled(),
            failed_auth: 0,
            auth_deadline: Instant::now() + Duration::from_millis(shared.auth_timeout_ms),
            recv_raw: Box::new([0u8; RECV_CHUNK_BYTES]),
            recv_inflight: false,
            read_buf: BytesMut::with_capacity(IDLE_BUF_CAP),
            write_pending: BytesMut::with_capacity(IDLE_BUF_CAP),
            send_inflight: None,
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
        id.with_str(|s| {
            self.write_framed_inline(48 + s.len() + req_id.map_or(0, str::len), |w| {
                let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
                let _ = rmp::encode::write_str(w, "ok");
                let _ = rmp::encode::write_bool(w, true);
                let _ = rmp::encode::write_str(w, "id");
                let _ = rmp::encode::write_str(w, s);
                if let Some(rid) = req_id {
                    let _ = rmp::encode::write_str(w, "reqId");
                    let _ = rmp::encode::write_str(w, rid);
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

    pub(super) fn queue_jobs_direct(
        &mut self,
        items: &[(Job, Option<String>)],
        has_owner: bool,
        req_id: Option<&str>,
    ) -> bool {
        self.write_framed_inline(64 + items.len() * 192, |w| {
            let mut fields = 2u32;
            if has_owner { fields += 1; }
            if req_id.is_some() { fields += 1; }
            let _ = rmp::encode::write_map_len(w, fields);
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "jobs");
            let _ = rmp::encode::write_array_len(w, items.len() as u32);
            for (job, _) in items {
                let _ = encode_job_into(w, job, false);
            }
            if has_owner {
                let _ = rmp::encode::write_str(w, "tokens");
                let _ = rmp::encode::write_array_len(w, items.len() as u32);
                for (_, tok) in items {
                    match tok {
                        Some(s) => { let _ = rmp::encode::write_str(w, s); }
                        None => { let _ = rmp::encode::write_nil(w); }
                    }
                }
            }
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn shrink_idle_buffers(&mut self) {
        if self.read_buf.is_empty() && self.read_buf.capacity() > IDLE_BUF_CAP * 4 {
            self.read_buf = BytesMut::with_capacity(IDLE_BUF_CAP);
        }
        if self.write_pending.is_empty() && self.write_pending.capacity() > IDLE_BUF_CAP * 4 {
            self.write_pending = BytesMut::with_capacity(IDLE_BUF_CAP);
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
