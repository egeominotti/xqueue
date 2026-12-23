//! Shared-nothing queue-affinity cross-core SPSC mesh (`N x N` lock-free queues)
//! with Seastar/Dragonfly zero-syscall sleep-flag wakeup routing hot commands to each
//! queue's exclusive owner core.

use super::bridge::EventFdNotifier;
use super::spsc::SpscQueue;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use xqueue_core::{CompactJobId, CompactStr, PlainJobInput, shard_index};

#[repr(align(64))]
struct CachePaddedBool(AtomicBool);

#[repr(align(64))]
struct CachePaddedU64(AtomicU64);

pub(super) struct PullBatchMsg {
    pub(super) from: usize,
    pub(super) slot: usize,
    pub(super) generation: u32,
    pub(super) conn_dead: Arc<AtomicBool>,
    pub(super) queue: CompactStr,
    pub(super) count: usize,
    pub(super) owner: Option<CompactStr>,
    pub(super) lock_ttl_ms: Option<i64>,
    pub(super) client_id: CompactStr,
    pub(super) req_id: Option<CompactStr>,
}

pub(super) enum CoreMsg {
    PushMicroBatch {
        from: usize,
        slot: usize,
        generation: u32,
        queue: CompactStr,
        inputs: Vec<PlainJobInput>,
        req_ids: Vec<Option<CompactStr>>,
    },
    PushPlainBatch {
        from: usize,
        slot: usize,
        generation: u32,
        queue: CompactStr,
        inputs: Vec<PlainJobInput>,
        req_id: Option<CompactStr>,
    },
    PullBatch(Box<PullBatchMsg>),
    AckBatch {
        from: usize,
        slot: usize,
        generation: u32,
        ids: Vec<CompactJobId>,
        tokens: Option<Vec<Option<CompactStr>>>,
        req_id: Option<CompactStr>,
    },
    ReplyFrame {
        slot: usize,
        generation: u32,
        frame: Vec<u8>,
    },
}

pub(super) struct CoreMesh {
    pub(super) worker_count: usize,
    queues: Vec<Vec<SpscQueue<CoreMsg>>>,
    overflow: Vec<Mutex<VecDeque<CoreMsg>>>,
    has_overflow: Vec<AtomicBool>,
    pending_mask: Box<[CachePaddedU64]>,
    sleeping: Box<[CachePaddedBool]>,
    notifiers: Vec<Arc<EventFdNotifier>>,
}

impl CoreMesh {
    pub(super) fn new(notifiers: Vec<Arc<EventFdNotifier>>) -> Self {
        let n = notifiers.len();
        let mut queues = Vec::with_capacity(n);
        let mut overflow = Vec::with_capacity(n);
        let mut has_overflow = Vec::with_capacity(n);
        let mut pending_mask = Vec::with_capacity(n);
        let mut sleeping = Vec::with_capacity(n);
        for _ in 0..n {
            let mut row = Vec::with_capacity(n);
            for _ in 0..n {
                row.push(SpscQueue::new());
            }
            queues.push(row);
            overflow.push(Mutex::new(VecDeque::new()));
            has_overflow.push(AtomicBool::new(false));
            pending_mask.push(CachePaddedU64(AtomicU64::new(0)));
            sleeping.push(CachePaddedBool(AtomicBool::new(false)));
        }
        Self {
            worker_count: n,
            queues,
            overflow,
            has_overflow,
            pending_mask: pending_mask.into_boxed_slice(),
            sleeping: sleeping.into_boxed_slice(),
            notifiers,
        }
    }

    #[inline]
    pub(super) fn owner_for_queue(&self, queue: &str) -> usize {
        shard_index(queue, 64) % self.worker_count
    }

    #[inline]
    pub(super) fn owner_for_id(&self, id: &CompactJobId) -> usize {
        id.shard_for(64) % self.worker_count
    }

    /// Dragonfly/Seastar exclusive queue-affinity policy:
    /// - Single connection (`active_conns <= 2`): stay local (0 hops, 0 contention).
    /// - Multi-connection (`active_conns > 2`): route to the queue's exclusive owner core
    ///   over zero-syscall SPSC + cross-core command squashing so shards stay L1/L2-hot.
    #[inline]
    pub(super) fn should_route_remote(
        &self,
        worker_id: usize,
        target: usize,
        active_conns: usize,
        _contended: bool,
    ) -> bool {
        target != worker_id && active_conns > 2
    }

    #[inline]
    pub(super) fn set_sleeping(&self, worker_id: usize, val: bool) {
        let ord = if val { Ordering::SeqCst } else { Ordering::Release };
        self.sleeping[worker_id].0.store(val, ord);
    }

    #[inline]
    pub(super) fn has_pending(&self, dst: usize) -> bool {
        self.pending_mask[dst].0.load(Ordering::Acquire) != 0
            || self.has_overflow[dst].load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn take_pending_mask(&self, dst: usize) -> u64 {
        if self.pending_mask[dst].0.load(Ordering::Relaxed) == 0 {
            return 0;
        }
        self.pending_mask[dst].0.swap(0, Ordering::AcqRel)
    }

    /// Wait-free SPSC send with Seastar zero-syscall wakeup: sets `pending_mask` bit and
    /// issues `eventfd` write ONLY when the target core is actually sleeping in `io_uring_enter`.
    #[inline]
    pub(super) fn try_send(&self, from: usize, to: usize, msg: CoreMsg) -> Result<(), CoreMsg> {
        self.queues[from][to].try_push(msg)?;
        self.pending_mask[to]
            .0
            .fetch_or(1u64 << (from & 63), Ordering::Release);
        fence(Ordering::SeqCst);
        if self.sleeping[to].0.load(Ordering::Acquire) {
            self.notifiers[to].wake();
        }
        Ok(())
    }

    #[inline]
    pub(super) fn try_pop_from(&self, src: usize, dst: usize) -> Option<CoreMsg> {
        self.queues[src][dst].try_pop()
    }

    #[inline]
    pub(super) fn drain_overflow(&self, dst: usize) -> VecDeque<CoreMsg> {
        if !self.has_overflow[dst].swap(false, Ordering::AcqRel) {
            return VecDeque::new();
        }
        std::mem::take(&mut *self.overflow[dst].lock())
    }

    pub(super) fn send_reply(
        &self,
        from: usize,
        to: usize,
        slot: usize,
        generation: u32,
        frame: Vec<u8>,
    ) {
        let msg = CoreMsg::ReplyFrame {
            slot,
            generation,
            frame,
        };
        if let Err(returned) = self.try_send(from, to, msg) {
            self.overflow[to].lock().push_back(returned);
            self.has_overflow[to].store(true, Ordering::Release);
            fence(Ordering::SeqCst);
            if self.sleeping[to].0.load(Ordering::Acquire) {
                self.notifiers[to].wake();
            }
        }
    }
}
