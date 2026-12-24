//! CQE completion handlers (`on_accept`, `on_recv`, `on_send`, `drain_spsc_inbox`,
//! `drain_bridge_inbox`, `check_auth_timeouts`) for Linux `io_uring` workers.

use super::bridge::BridgeEvent;
use super::conn::UringConn;
use super::mesh_squash::execute_spsc_batch;
use super::worker::{OP_SEND, WorkerState, pack_ud};
use super::{URING_NEXT_CONN_ID, extract_peer_ip};
use io_uring::{IoUring, cqueue, opcode, types};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use xqueue_core::{MAX_FRAME_SIZE, PRE_AUTH_MAX_FRAME_SIZE};

impl WorkerState {
    pub(super) fn on_accept(&mut self, res: i32, ring: &mut IoUring) {
        self.accept_inflight = false;
        if res >= 0 && !self.shared.stop_flag.load(Ordering::Acquire) {
            let fd = res;
            let prev = self.shared.active_conns.fetch_add(1, Ordering::AcqRel);
            if prev >= self.shared.max_connections {
                self.shared.active_conns.fetch_sub(1, Ordering::AcqRel);
                unsafe { libc::close(fd); }
            } else {
                let nodelay: libc::c_int = 1;
                unsafe {
                    libc::setsockopt(
                        fd,
                        libc::IPPROTO_TCP,
                        libc::TCP_NODELAY,
                        (&nodelay as *const libc::c_int).cast::<libc::c_void>(),
                        std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                    );
                }
                let peer = extract_peer_ip(&self.accept_addr);
                let conn_id = URING_NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
                self.next_gen = self.next_gen.wrapping_add(1).max(1);
                let generation = self.next_gen;
                let conn = UringConn::new(
                    fd,
                    generation,
                    conn_id,
                    peer,
                    self.buf_ring.is_some(),
                    &self.shared,
                );
                let slot = if let Some(s) = self.free_slots.pop() {
                    self.conns[s] = Some(conn);
                    s
                } else {
                    let s = self.conns.len();
                    self.conns.push(Some(conn));
                    s
                };
                self.shared.counters.tcp.fetch_add(1, Ordering::Relaxed);
                self.arm_recv(slot, ring);
                self.arm_auth_timeout(ring);
            }
        }
        self.arm_accept(ring);
    }

    pub(super) fn on_recv(
        &mut self,
        slot: usize,
        generation: u32,
        res: i32,
        flags: u32,
        ring: &mut IoUring,
    ) {
        let bid = cqueue::buffer_select(flags);
        let more = cqueue::more(flags);
        if !self.conns.get(slot).and_then(Option::as_ref).is_some_and(|c| c.generation == generation) {
            if let (Some(b), Some(br)) = (bid, self.buf_ring.as_mut()) { br.recycle(b); }
            return;
        }
        self.conns[slot].as_mut().unwrap().recv_inflight = more;
        if res <= 0 {
            if let (Some(b), Some(br)) = (bid, self.buf_ring.as_mut()) { br.recycle(b); }
            if res == -libc::EAGAIN || res == -libc::EINTR || res == -libc::ENOBUFS {
                if !self.conns[slot].as_ref().unwrap().closing { self.arm_recv(slot, ring); }
                else { self.try_reap(slot); }
                return;
            }
            self.conns[slot].as_mut().unwrap().write_pending.clear();
            self.initiate_close(slot, false);
            return;
        }
        let n = res as usize;
        if self.conns[slot].as_ref().unwrap().closing {
            if let (Some(b), Some(br)) = (bid, self.buf_ring.as_mut()) { br.recycle(b); }
            self.try_reap(slot);
            return;
        }
        let (worker_id, mesh, bridge, shared) =
            (self.worker_id, Arc::clone(&self.mesh), self.bridge.clone(), Arc::clone(&self.shared));
        let mut overflow = false;
        if let (Some(b), Some(br)) = (bid, self.buf_ring.as_mut()) {
            if let Some(data) = br.slice(b, n) {
                let conn = self.conns[slot].as_mut().unwrap();
                let cap = if conn.authenticated { MAX_FRAME_SIZE } else { PRE_AUTH_MAX_FRAME_SIZE } + 65_536;
                if conn.read_buf.len().saturating_add(data.len()) > cap {
                    overflow = true;
                } else if conn.read_buf.is_empty() && conn.can_parse_more() {
                    let consumed = conn.drain_slice(data, slot, worker_id, &mesh, &shared, &bridge);
                    if consumed < data.len() { conn.read_buf.extend_from_slice(&data[consumed..]); }
                } else {
                    conn.read_buf.extend_from_slice(data);
                    if conn.can_parse_more() { conn.drain_frames(slot, worker_id, &mesh, &shared, &bridge); }
                }
            }
            br.recycle(b);
        } else {
            let conn = self.conns[slot].as_mut().unwrap();
            let cap = if conn.authenticated { MAX_FRAME_SIZE } else { PRE_AUTH_MAX_FRAME_SIZE } + 65_536;
            if conn.read_buf.len().saturating_add(n) > cap {
                overflow = true;
            } else {
                if let Some(raw) = conn.recv_raw.as_deref() { conn.read_buf.extend_from_slice(&raw[..n]); }
                if conn.can_parse_more() { conn.drain_frames(slot, worker_id, &mesh, &shared, &bridge); }
            }
        }
        if overflow {
            let conn = self.conns[slot].as_mut().unwrap();
            conn.write_pending.clear();
            let fd = conn.fd;
            unsafe { libc::shutdown(fd, libc::SHUT_RDWR); }
            self.initiate_close(slot, false);
            return;
        }
        let is_closing = self.conns[slot].as_ref().unwrap().closing;
        if is_closing {
            self.arm_send(slot, ring);
            self.initiate_close(slot, false);
        } else {
            self.mark_send_dirty(slot);
            self.arm_recv(slot, ring);
        }
    }

    pub(super) fn on_send(&mut self, slot: usize, generation: u32, res: i32, ring: &mut IoUring) {
        let Some(conn) = self.conns.get(slot).and_then(Option::as_ref) else { return; };
        if conn.generation != generation { return; }
        let conn = self.conns[slot].as_mut().unwrap();
        let Some((offset, len)) = conn.send_inflight.take() else {
            return;
        };
        if res <= 0 {
            if res == -libc::EAGAIN || res == -libc::EINTR {
                let ptr = unsafe { conn.send_buf.as_ptr().add(offset) };
                let rem = (len - offset) as u32;
                conn.send_inflight = Some((offset, len));
                let sqe = opcode::Send::new(types::Fd(conn.fd), ptr, rem)
                    .flags(libc::MSG_NOSIGNAL)
                    .build()
                    .user_data(pack_ud(OP_SEND, generation, slot));
                Self::submit_sqe(ring, sqe);
                return;
            }
            conn.queued_bytes = conn.queued_bytes.saturating_sub(len);
            conn.send_buf.clear();
            conn.write_pending.clear();
            self.initiate_close(slot, false);
            return;
        }
        let next_off = offset + res as usize;
        if next_off < len {
            let ptr = unsafe { conn.send_buf.as_ptr().add(next_off) };
            let rem = (len - next_off) as u32;
            conn.send_inflight = Some((next_off, len));
            let sqe = opcode::Send::new(types::Fd(conn.fd), ptr, rem)
                .flags(libc::MSG_NOSIGNAL)
                .build()
                .user_data(pack_ud(OP_SEND, generation, slot));
            Self::submit_sqe(ring, sqe);
            return;
        }
        conn.queued_bytes = conn.queued_bytes.saturating_sub(len);
        conn.send_buf.clear();
        conn.shrink_idle_buffers();
        self.mark_send_dirty(slot);
        let should_shut = self.conns[slot].as_ref().is_some_and(|c| {
            c.closing && c.send_inflight.is_none() && c.write_pending.is_empty()
        });
        if should_shut {
            unsafe { libc::shutdown(self.conns[slot].as_ref().unwrap().fd, libc::SHUT_RDWR); }
            self.try_reap(slot);
        }
    }

    pub(super) fn drain_spsc_inbox(&mut self, ring: &mut IoUring) -> bool {
        let my_id = self.worker_id;
        let mut mask = self.mesh.take_pending_mask(my_id);
        let has_ovf = self.mesh.has_pending(my_id);
        if mask == 0 && !has_ovf {
            return false;
        }
        let mut scratch = std::mem::take(&mut self.spsc_scratch);
        scratch.clear();
        while mask != 0 {
            let src = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if src < self.mesh.worker_count {
                while let Some(msg) = self.mesh.try_pop_from(src, my_id) {
                    scratch.push(msg);
                }
            }
        }
        for msg in self.mesh.drain_overflow(my_id) {
            scratch.push(msg);
        }
        if scratch.is_empty() {
            self.spsc_scratch = scratch;
            return false;
        }
        let mesh = Arc::clone(&self.mesh);
        let shared = Arc::clone(&self.shared);
        execute_spsc_batch(my_id, &mut scratch, &mesh, &shared, |slot, generation, frame| {
            let valid = self
                .conns
                .get(slot)
                .and_then(Option::as_ref)
                .is_some_and(|c| c.generation == generation);
            if !valid {
                return;
            }
            let bridge = self.bridge.clone();
            let conn = self.conns[slot].as_mut().unwrap();
            conn.in_flight = conn.in_flight.saturating_sub(1);
            conn.queue_frame(&frame);
            if conn.can_parse_more() && !conn.read_buf.is_empty() {
                conn.drain_frames(slot, my_id, &mesh, &shared, &bridge);
            }
            let is_closing = conn.closing;
            if is_closing {
                self.arm_send(slot, ring);
                self.initiate_close(slot, false);
            } else {
                self.mark_send_dirty(slot);
                self.arm_recv(slot, ring);
            }
        });
        self.spsc_scratch = scratch;
        true
    }

    pub(super) fn drain_bridge_inbox(&mut self, ring: &mut IoUring) -> bool {
        let events = self.bridge.take_all();
        if events.is_empty() {
            return false;
        }
        for ev in events {
            let (slot, generation) = match &ev {
                BridgeEvent::AsyncReply { slot, generation, .. }
                | BridgeEvent::SubDone { slot, generation }
                | BridgeEvent::Unsolicited { slot, generation, .. } => (*slot, *generation),
            };
            let valid = self
                .conns
                .get(slot)
                .and_then(Option::as_ref)
                .is_some_and(|c| c.generation == generation);
            if !valid {
                if let BridgeEvent::Unsolicited { frame, queued_bytes, .. } = ev {
                    queued_bytes.fetch_sub(frame.len(), Ordering::AcqRel);
                }
                continue;
            }
            let conn = self.conns[slot].as_mut().unwrap();
            match ev {
                BridgeEvent::AsyncReply { frame, .. } => {
                    conn.in_flight = conn.in_flight.saturating_sub(1);
                    conn.queue_frame(&frame);
                }
                BridgeEvent::SubDone { .. } => { conn.awaiting_sub = false; }
                BridgeEvent::Unsolicited { frame, queued_bytes, .. } => {
                    let len = frame.len();
                    conn.queue_frame(&frame);
                    queued_bytes.fetch_sub(len, Ordering::AcqRel);
                }
            }
            let worker_id = self.worker_id;
            let mesh = Arc::clone(&self.mesh);
            let bridge = self.bridge.clone();
            let shared = Arc::clone(&self.shared);
            if conn.can_parse_more() && !conn.read_buf.is_empty() {
                conn.drain_frames(slot, worker_id, &mesh, &shared, &bridge);
            }
            let is_closing = conn.closing;
            if is_closing {
                self.arm_send(slot, ring);
                self.initiate_close(slot, false);
            } else {
                self.mark_send_dirty(slot);
                self.arm_recv(slot, ring);
            }
        }
        true
    }
}
