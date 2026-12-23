//! Per-core Linux `io_uring` event loop: SQE arming helpers, `submit_and_wait`,
//! CQE dispatch, and buffer-safe ring teardown.

use super::UringShared;
use super::bridge::{BridgeEvent, EventFdNotifier, WorkerBridge};
use super::buf_ring::{PBUF_BGID, ProvidedBufRing};
use super::conn::UringConn;
use super::mesh::CoreMesh;
use io_uring::{IoUring, opcode, squeue, types};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::net::TcpListener as StdTcpListener;
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub(super) const OP_ACCEPT: u64 = 1;
pub(super) const OP_EVENTFD: u64 = 2;
pub(super) const OP_RECV: u64 = 3;
pub(super) const OP_SEND: u64 = 4;
pub(super) const OP_TIMEOUT: u64 = 5;

#[inline]
pub(super) fn pack_ud(op: u64, generation: u32, slot: usize) -> u64 {
    (op << 60) | (((generation as u64) & 0x0FFF_FFFF) << 32) | (slot as u32 as u64)
}

#[inline]
pub(super) fn unpack_ud(ud: u64) -> (u64, u32, usize) {
    let op = ud >> 60;
    let generation = ((ud >> 32) & 0x0FFF_FFFF) as u32;
    let slot = (ud & 0xFFFF_FFFF) as usize;
    (op, generation, slot)
}

pub(super) struct WorkerState {
    pub(super) worker_id: usize,
    pub(super) mesh: Arc<CoreMesh>,
    pub(super) buf_ring: Option<ProvidedBufRing>,
    pub(super) conns: Vec<Option<UringConn>>,
    pub(super) free_slots: Vec<usize>,
    pub(super) next_gen: u32,
    pub(super) accept_addr: Box<libc::sockaddr_storage>,
    pub(super) accept_addr_len: Box<libc::socklen_t>,
    pub(super) accept_inflight: bool,
    pub(super) efd_buf: Box<[u8; 8]>,
    pub(super) efd_inflight: bool,
    pub(super) timeout_spec: Box<types::Timespec>,
    pub(super) timeout_inflight: bool,
    pub(super) listener_fd: i32,
    pub(super) efd_fd: i32,
    pub(super) shared: Arc<UringShared>,
    pub(super) bridge: WorkerBridge,
}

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
            opcode::Recv::new(
                types::Fd(conn.fd),
                conn.recv_raw.as_mut_ptr(),
                conn.recv_raw.len() as u32,
            )
            .build()
            .user_data(pack_ud(OP_RECV, conn.generation, slot))
        };
        Self::submit_sqe(ring, sqe);
        conn.recv_inflight = true;
    }

    pub(super) fn arm_send(&mut self, slot: usize, ring: &mut IoUring) {
        let Some(conn) = self.conns.get_mut(slot).and_then(Option::as_mut) else {
            return;
        };
        if conn.send_inflight.is_some() || conn.write_pending.is_empty() {
            return;
        }
        let buf = conn.write_pending.split().to_vec();
        let ptr = buf.as_ptr();
        let len = buf.len() as u32;
        conn.send_inflight = Some((buf, 0));
        let sqe = opcode::Send::new(types::Fd(conn.fd), ptr, len)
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
            unsafe {
                libc::shutdown(conn.fd, libc::SHUT_RDWR);
            }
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
            unsafe {
                libc::close(conn.fd);
            }
            self.free_slots.push(slot);
            self.shared.active_conns.fetch_sub(1, Ordering::AcqRel);
            self.shared.counters.tcp.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_worker(
    worker_id: usize,
    listener: StdTcpListener,
    efd: OwnedFd,
    inbox: Arc<Mutex<VecDeque<BridgeEvent>>>,
    notifier: Arc<EventFdNotifier>,
    mesh: Arc<CoreMesh>,
    shared: Arc<UringShared>,
    ready_tx: std::sync::mpsc::SyncSender<Result<bool, String>>,
) {
    let mut ring = match super::create_worker_ring() {
        Ok(r) => r,
        Err(e) => {
            let _ = ready_tx.send(Err(format!("io_uring worker ring init failed: {e}")));
            return;
        }
    };
    let buf_ring = ProvidedBufRing::try_new(&ring);
    let _ = ready_tx.send(Ok(buf_ring.is_some()));
    drop(ready_tx);

    let mut st = WorkerState {
        worker_id,
        mesh,
        buf_ring,
        conns: Vec::with_capacity(64),
        free_slots: Vec::new(),
        next_gen: 1,
        accept_addr: Box::new(unsafe { std::mem::zeroed() }),
        accept_addr_len: Box::new(std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t),
        accept_inflight: false,
        efd_buf: Box::new([0u8; 8]),
        efd_inflight: false,
        timeout_spec: Box::new(types::Timespec::new().nsec(200_000_000)),
        timeout_inflight: false,
        listener_fd: listener.as_raw_fd(),
        efd_fd: efd.as_raw_fd(),
        shared,
        bridge: WorkerBridge { inbox, notifier },
    };

    st.arm_accept(&mut ring);
    st.arm_eventfd(&mut ring);

    let mut cqes: Vec<(u64, i32, u32)> = Vec::with_capacity(256);
    while !st.shared.stop_flag.load(Ordering::Acquire) {
        if let Err(e) = ring.submit_and_wait(1)
            && e.raw_os_error() != Some(libc::EINTR)
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        cqes.clear();
        for cqe in ring.completion() {
            cqes.push((cqe.user_data(), cqe.result(), cqe.flags()));
        }
        for &(ud, res, flags) in &cqes {
            let (op, generation, slot) = unpack_ud(ud);
            match op {
                OP_ACCEPT => st.on_accept(res, &mut ring),
                OP_EVENTFD => {
                    st.efd_inflight = false;
                    st.bridge.notifier.clear_pending();
                    st.drain_spsc_inbox(&mut ring);
                    st.drain_bridge_inbox(&mut ring);
                    st.arm_eventfd(&mut ring);
                }
                OP_RECV => st.on_recv(slot, generation, res, flags, &mut ring),
                OP_SEND => st.on_send(slot, generation, res, &mut ring),
                OP_TIMEOUT => st.check_auth_timeouts(&mut ring),
                _ => {}
            }
        }
        st.drain_spsc_inbox(&mut ring);
    }

    // Graceful teardown: close all active sockets, unregister pbuf ring BEFORE dropping `ring`,
    // and drop `ring` BEFORE `st` so kernel cancels all SQEs while buffers remain valid.
    for slot in 0..st.conns.len() {
        if st.conns[slot].is_some() {
            st.initiate_close(slot, true);
        }
    }
    if let Some(br) = st.buf_ring.as_mut() {
        br.unregister(&ring);
    }
    drop(ring);
    for slot in 0..st.conns.len() {
        if let Some(conn) = st.conns[slot].take() {
            unsafe { libc::close(conn.fd); }
            st.shared.active_conns.fetch_sub(1, Ordering::AcqRel);
            st.shared.counters.tcp.fetch_sub(1, Ordering::Relaxed);
        }
    }
    drop(listener);
    drop(efd);
}
