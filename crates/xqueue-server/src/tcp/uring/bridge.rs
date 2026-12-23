//! Tokio async handoff, subscription adapter, and coalesced `eventfd` wakeup bridge
//! for Linux thread-per-core `io_uring` workers.

use super::UringShared;
use crate::tcp::writer::{BoundedFrameWriter, ConnSubscriptions, handle_subscription_command};
use crate::tcp_dispatch::{DispatchContext, dispatch_command};
use bytes::BytesMut;
use parking_lot::Mutex;
use rmpv::Value;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::{mpsc, watch};
use xqueue_core::codec::encode_frame;

/// Coalesced `eventfd` signaler so bursts of async completions issue at most one kernel write.
pub(super) struct EventFdNotifier {
    fd: i32,
    pending: AtomicBool,
}

impl EventFdNotifier {
    pub(super) fn new(fd: i32) -> Self {
        Self {
            fd,
            pending: AtomicBool::new(false),
        }
    }

    pub(super) fn wake(&self) {
        if !self.pending.swap(true, Ordering::SeqCst) {
            self.force_wake();
        }
    }

    pub(super) fn force_wake(&self) {
        let val: u64 = 1;
        unsafe {
            let _ = libc::write(
                self.fd,
                (&val as *const u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            );
        }
    }

    pub(super) fn clear_pending(&self) {
        self.pending.swap(false, Ordering::SeqCst);
    }
}

/// Typed completion events delivered from Tokio tasks back to the owning `io_uring` worker thread.
pub(super) enum BridgeEvent {
    AsyncReply {
        slot: usize,
        generation: u32,
        frame: BytesMut,
    },
    SubDone {
        slot: usize,
        generation: u32,
    },
    Unsolicited {
        slot: usize,
        generation: u32,
        frame: BytesMut,
    },
}

#[derive(Clone)]
pub(super) struct WorkerBridge {
    pub(super) inbox: Arc<Mutex<VecDeque<BridgeEvent>>>,
    pub(super) has_items: Arc<AtomicBool>,
    pub(super) notifier: Arc<EventFdNotifier>,
}

impl WorkerBridge {
    pub(super) fn send(&self, ev: BridgeEvent) {
        {
            let mut g = self.inbox.lock();
            g.push_back(ev);
            self.has_items.store(true, Ordering::Release);
        }
        self.notifier.wake();
    }

    #[inline]
    pub(super) fn has_pending(&self) -> bool {
        self.has_items.load(Ordering::Acquire)
    }

    pub(super) fn take_all(&self) -> VecDeque<BridgeEvent> {
        if !self.has_items.load(Ordering::Acquire) {
            return VecDeque::new();
        }
        let mut g = self.inbox.lock();
        let events = std::mem::take(&mut *g);
        self.has_items.store(false, Ordering::Release);
        events
    }
}

/// Lazy per-connection subscription bridge reusing `tcp::writer::handle_subscription_command`.
pub(super) struct SubBridge {
    pub(super) subs: Arc<Mutex<ConnSubscriptions>>,
    pub(super) fw: BoundedFrameWriter,
    forward_task: tokio::task::JoinHandle<()>,
}

impl SubBridge {
    pub(super) fn new(
        slot: usize,
        generation: u32,
        bridge: WorkerBridge,
        tokio_handle: &tokio::runtime::Handle,
    ) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<BytesMut>();
        let queued_bytes = Arc::new(AtomicUsize::new(0));
        let overflowed = Arc::new(AtomicBool::new(false));
        let qb_c = Arc::clone(&queued_bytes);
        let forward_task = tokio_handle.spawn(async move {
            while let Some(frame) = rx.recv().await {
                qb_c.fetch_sub(frame.len(), Ordering::AcqRel);
                bridge.send(BridgeEvent::Unsolicited { slot, generation, frame });
            }
        });
        Self {
            subs: Arc::new(Mutex::new(ConnSubscriptions::default())),
            fw: BoundedFrameWriter {
                tx,
                queued_bytes,
                overflowed,
            },
            forward_task,
        }
    }

    pub(super) fn abort(self) {
        self.subs.lock().abort_all();
        self.forward_task.abort();
    }
}

/// Spawn a non-fast-path command (`PULL`, `PULLB`, `WaitJob`, `PUSHF`, PG ops) on Tokio.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_async_command(
    slot: usize,
    generation: u32,
    decoded: Vec<(Value, Value)>,
    payload: Vec<u8>,
    ctx: DispatchContext,
    bridge: WorkerBridge,
    in_flight_sem: Arc<tokio::sync::Semaphore>,
    tokio_handle: &tokio::runtime::Handle,
) {
    tokio_handle.spawn(async move {
        let _permit = in_flight_sem.acquire_owned().await.ok();
        let reply = dispatch_command(&decoded, Some(&payload), &ctx).await;
        let raw = reply.into_msgpack();
        let frame = encode_frame(&raw).unwrap_or_default();
        bridge.send(BridgeEvent::AsyncReply { slot, generation, frame });
    });
}

/// Spawn any of the 6 transport subscription commands preserving strict ACK-before-unsolicited
/// ordering and waking the owning connection (`SubDone`) when ready to resume parsing `read_buf`.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_subscription_command(
    slot: usize,
    generation: u32,
    cmd_name: String,
    decoded: Vec<(Value, Value)>,
    req_id: Option<String>,
    conn_id: u64,
    peer_ip: String,
    shared: &Arc<UringShared>,
    sub: &SubBridge,
    bridge: WorkerBridge,
) {
    let backend = Arc::clone(&shared.backend);
    let subs = Arc::clone(&sub.subs);
    let fw = sub.fw.clone();
    shared.tokio_handle.spawn(async move {
        handle_subscription_command(
            &cmd_name,
            &decoded,
            req_id.as_deref(),
            conn_id,
            &peer_ip,
            &backend,
            &subs,
            &fw,
        )
        .await;
        bridge.send(BridgeEvent::SubDone { slot, generation });
    });
}

/// Non-blocking disconnect teardown scheduled onto Tokio (never `block_on` from `io_uring` thread!).
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_disconnect_teardown(
    shared: &Arc<UringShared>,
    close_tx: watch::Sender<bool>,
    sub: Option<SubBridge>,
    in_flight_sem: Arc<tokio::sync::Semaphore>,
    max_in_flight: u32,
    conn_id: u64,
    client_id: String,
    record_for_shutdown: bool,
) {
    let _ = close_tx.send(true);
    if let Some(sb) = sub {
        sb.abort();
    }
    let backend = Arc::clone(&shared.backend);
    let task = shared.tokio_handle.spawn(async move {
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            in_flight_sem.acquire_many(max_in_flight),
        )
        .await;
        backend.relay().unregister_connection(None, None, conn_id);
        let _ = backend.release_client_jobs(&client_id).await;
    });
    if record_for_shutdown {
        shared.teardown_tasks.lock().push(task);
    }
}
