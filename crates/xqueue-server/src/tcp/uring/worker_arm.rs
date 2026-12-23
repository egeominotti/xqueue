//! SQE arming, send coalescing, and connection teardown helpers for `WorkerState`.

use super::buf_ring::PBUF_BGID;
use super::worker::{OP_ACCEPT, OP_EVENTFD, OP_RECV, OP_SEND, OP_TIMEOUT, WorkerState, pack_ud};
use crate::tcp_dispatch::json_error;
use io_uring::{IoUring, opcode, squeue, types};
use std::sync::atomic::Ordering;
use std::time::Instant;

impl WorkerState {
    pub(super) fn submit_sqe(ring: &mut IoUring, entry: squeue::Entry) {
        while unsafe { ring.submission().push(&entry).is_err() } {
            let _ = ring.submit();
        }
    }

    pub(super) fn arm_accept(&mut self, ring: &mut IoUring) {
        if self.accept_inflight || self.shared.stop_flag.load(Ordering::Acquire) {
            return;
        }
        *self.accept_addr_len = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        let sqe = opcode::Accept::new(
            types::Fd(self.listener_fd),
            (&mut *self.accept_addr as *mut libc::sockaddr_storage).cast::<libc::sockaddr>(),
            &mut *self.accept_addr_len as *mut libc::socklen_t,
        )
        .flags(libc::SOCK_CLOEXEC)
        .build()
        .user_data(pack_ud(OP_ACCEPT, 0, 0));
        Self::submit_sqe(ring, sqe);
        self.accept_inflight = true;
    }

    pub(super) fn arm_eventfd(&mut self, ring: &mut IoUring) {
        if self.efd_inflight {
            return;
        }
        let sqe = opcode::Read::new(types::Fd(self.efd_fd), self.efd_buf.as_mut_ptr(), 8)
            .build()
            .user_data(pack_ud(OP_EVENTFD, 0, 0));
        Self::submit_sqe(ring, sqe);
        self.efd_inflight = true;
    }

    pub(super) fn arm_auth_timeout(&mut self, ring: &mut IoUring) {
        if self.timeout_inflight || !self.shared.auth.is_enabled() {
            return;
        }
        let has_unauth = self
            .conns
            .iter()
            .any(|c| c.as_ref().is_some_and(|x| !x.authenticated && !x.closing));
        if !has_unauth {
            return;
        }
        let sqe = opcode::Timeout::new(&*self.timeout_spec as *const types::Timespec)
            .build()
            .user_data(pack_ud(OP_TIMEOUT, 0, 0));
        Self::submit_sqe(ring, sqe);
        self.timeout_inflight = true;
    }

    pub(super) fn arm_recv(&mut self, slot: usize, ring: &mut IoUring) {
        let Some(conn) = self.conns.get_mut(slot).and_then(Option::as_mut) else {
            return;
        };
        if conn.recv_inflight || !conn.can_parse_more() {
            return;
        }
        let sqe = if self.buf_ring.is_some() {
            opcode::RecvMulti::new(types::Fd(conn.fd), PBUF_BGID)
                .build()
                .user_data(pack_ud(OP_RECV, conn.generation, slot))
        } else {
            let raw = conn
                .recv_raw
                .get_or_insert_with(|| Box::new([0u8; 16 * 1024]));
            opcode::Recv::new(types::Fd(conn.fd), raw.as_mut_ptr(), raw.len() as u32)
                .build()
                .user_data(pack_ud(OP_RECV, conn.generation, slot))
        };
        Self::submit_sqe(ring, sqe);
        conn.recv_inflight = true;
    }

    #[inline]
    pub(super) fn mark_send_dirty(&mut self, slot: usize) {
        if let Some(conn) = self.conns.get_mut(slot).and_then(Option::as_mut)
            && !conn.send_dirty
            && !conn.write_pending.is_empty()
        {
            conn.send_dirty = true;
            self.dirty_sends.push(slot);
        }
    }

    pub(super) fn flush_dirty_sends(&mut self, ring: &mut IoUring) {
        if self.dirty_sends.is_empty() {
            return;
        }
        let mut dirty = std::mem::take(&mut self.dirty_sends);
        for &slot in &dirty {
            self.arm_send(slot, ring);
        }
        dirty.clear();
        self.dirty_sends = dirty;
    }

    pub(super) fn arm_send(&mut self, slot: usize, ring: &mut IoUring) {
        let Some(conn) = self.conns.get_mut(slot).and_then(Option::as_mut) else {
            return;
        };
        conn.send_dirty = false;
        if conn.send_inflight.is_some() || conn.write_pending.is_empty() {
            return;
        }
        std::mem::swap(&mut conn.write_pending, &mut conn.send_buf);
        conn.write_pending.clear();
        let len = conn.send_buf.len();
        let ptr = conn.send_buf.as_ptr();
        conn.send_inflight = Some((0, len));
        let sqe = opcode::Send::new(types::Fd(conn.fd), ptr, len as u32)
            .flags(libc::MSG_NOSIGNAL)
            .build()
            .user_data(pack_ud(OP_SEND, conn.generation, slot));
        Self::submit_sqe(ring, sqe);
    }

    pub(super) fn initiate_close(&mut self, slot: usize, for_shutdown: bool) {
        let Some(conn) = self.conns.get_mut(slot).and_then(Option::as_mut) else {
            return;
        };
        conn.closing = true;
        conn.run_teardown(&self.shared, for_shutdown);
        if conn.send_inflight.is_none() && conn.write_pending.is_empty() {
            unsafe { libc::shutdown(conn.fd, libc::SHUT_RDWR); }
        }
        self.try_reap(slot);
    }

    pub(super) fn try_reap(&mut self, slot: usize) {
        let ready = self
            .conns
            .get(slot)
            .and_then(Option::as_ref)
            .is_some_and(|c| {
                c.closing
                    && !c.recv_inflight
                    && c.send_inflight.is_none()
                    && c.write_pending.is_empty()
            });
        if ready && let Some(conn) = self.conns[slot].take() {
            unsafe { libc::close(conn.fd); }
            self.free_slots.push(slot);
            self.shared.active_conns.fetch_sub(1, Ordering::AcqRel);
            self.shared.counters.tcp.fetch_sub(1, Ordering::Relaxed);
        }
    }

    pub(super) fn check_auth_timeouts(&mut self, ring: &mut IoUring) {
        self.timeout_inflight = false;
        let now = Instant::now();
        for slot in 0..self.conns.len() {
            if let Some(conn) = self.conns[slot].as_mut()
                && !conn.authenticated && !conn.closing && now >= conn.auth_deadline
            {
                conn.queue_payload(&json_error("Authentication timeout", None).into_msgpack());
                conn.closing = true;
                self.arm_send(slot, ring);
                self.initiate_close(slot, false);
            }
        }
        self.arm_auth_timeout(ring);
    }
}
