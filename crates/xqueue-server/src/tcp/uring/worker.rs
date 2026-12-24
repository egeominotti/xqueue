//! Per-core Linux `io_uring` reactor loop: `register_ring_fd`, Seastar zero-syscall
//! sleep-flag + adaptive busy-poll, CQE dispatch, and buffer-safe ring teardown.

use super::UringShared;
use super::bridge::{BridgeEvent, EventFdNotifier, WorkerBridge};
use super::buf_ring::ProvidedBufRing;
use super::conn::UringConn;
use super::mesh::{CoreMesh, CoreMsg};
use io_uring::types;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::net::TcpListener as StdTcpListener;
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(super) const OP_ACCEPT: u64 = 1;
pub(super) const OP_EVENTFD: u64 = 2;
pub(super) const OP_RECV: u64 = 3;
pub(super) const OP_SEND: u64 = 4;
pub(super) const OP_TIMEOUT: u64 = 5;

const BUSY_POLL_ITERS: u32 = 192;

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
    pub(super) dirty_sends: Vec<usize>,
    pub(super) spsc_scratch: Vec<CoreMsg>,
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
    let _ = ring.submitter().register_ring_fd();
    let buf_ring = ProvidedBufRing::try_new(&ring);
    let _ = ready_tx.send(Ok(buf_ring.is_some()));
    drop(ready_tx);

    let mut st = WorkerState {
        worker_id,
        mesh,
        buf_ring,
        conns: Vec::with_capacity(64),
        free_slots: Vec::new(),
        dirty_sends: Vec::with_capacity(64),
        spsc_scratch: Vec::with_capacity(64),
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
        bridge: WorkerBridge {
            inbox,
            has_items: Arc::new(AtomicBool::new(false)),
            notifier,
        },
    };

    st.arm_accept(&mut ring);
    st.arm_eventfd(&mut ring);

    let mut cqes: Vec<(u64, i32, u32)> = Vec::with_capacity(256);
    let mut did_work = false;
    let mut last_gc_epoch = xqueue_core::gc_epoch();
    while !st.shared.stop_flag.load(Ordering::Acquire) {
        let mut ready_now =
            !ring.completion().is_empty() || st.mesh.has_pending(worker_id) || st.bridge.has_pending();
        if !ready_now && did_work && st.shared.active_conns.load(Ordering::Relaxed) > 2 {
            // Submit queued SQEs and flush DEFER_TASKRUN kernel task_work; poll mid-spin and
            // end-spin so incoming loopback TCP completions wake without a scheduler sleep.
            let _ = ring.submit_and_wait(0);
            if !ring.completion().is_empty()
                || st.mesh.has_pending(worker_id)
                || st.bridge.has_pending()
            {
                ready_now = true;
            } else {
                for iter in 0..BUSY_POLL_ITERS {
                    if iter == 96 {
                        let _ = ring.submit_and_wait(0);
                    }
                    if !ring.completion().is_empty()
                        || st.mesh.has_pending(worker_id)
                        || st.bridge.has_pending()
                    {
                        ready_now = true;
                        break;
                    }
                    std::hint::spin_loop();
                }
                if !ready_now {
                    let _ = ring.submit_and_wait(0);
                    ready_now = !ring.completion().is_empty()
                        || st.mesh.has_pending(worker_id)
                        || st.bridge.has_pending();
                }
            }
        }
        if !ready_now {
            let cur_gc = xqueue_core::gc_epoch();
            if cur_gc != last_gc_epoch {
                last_gc_epoch = cur_gc;
                xqueue_core::trigger_allocator_gc(true);
            } else if did_work {
                xqueue_core::trigger_allocator_gc(false);
            }
            st.mesh.set_sleeping(worker_id, true);
            if st.mesh.has_pending(worker_id)
                || st.bridge.has_pending()
                || !ring.completion().is_empty()
                || st.shared.stop_flag.load(Ordering::Acquire)
            {
                st.mesh.set_sleeping(worker_id, false);
            } else {
                if let Err(e) = ring.submit_and_wait(1)
                    && e.raw_os_error() != Some(libc::EINTR)
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                st.mesh.set_sleeping(worker_id, false);
            }
        } else if !ring.submission().is_empty() {
            let _ = ring.submit();
        }

        cqes.clear();
        for cqe in ring.completion() {
            cqes.push((cqe.user_data(), cqe.result(), cqe.flags()));
        }
        did_work = !cqes.is_empty();
        for &(ud, res, flags) in &cqes {
            let (op, generation, slot) = unpack_ud(ud);
            match op {
                OP_ACCEPT => st.on_accept(res, &mut ring),
                OP_EVENTFD => {
                    st.efd_inflight = false;
                    st.bridge.notifier.clear_pending();
                    st.arm_eventfd(&mut ring);
                }
                OP_RECV => st.on_recv(slot, generation, res, flags, &mut ring),
                OP_SEND => st.on_send(slot, generation, res, &mut ring),
                OP_TIMEOUT => st.check_auth_timeouts(&mut ring),
                _ => {}
            }
        }
        if st.drain_spsc_inbox(&mut ring) {
            did_work = true;
        }
        if st.drain_bridge_inbox(&mut ring) {
            did_work = true;
        }
        st.flush_dirty_sends(&mut ring);
    }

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
