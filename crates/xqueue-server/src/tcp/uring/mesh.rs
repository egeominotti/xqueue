//! Shared-nothing queue-affinity cross-core SPSC mesh (`N x N` lock-free queues)
//! with Seastar/Dragonfly zero-syscall sleep-flag wakeup routing hot commands to each
//! queue's exclusive owner core.

use super::bridge::EventFdNotifier;
use super::spsc::SpscQueue;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering, fence};
use xqueue_core::{CompactBytes, CompactJobId, CompactStr, PlainJobInput, shard_count, shard_index};

#[repr(align(64))]
struct CachePaddedBool(AtomicBool);

#[repr(align(64))]
struct CachePaddedU64(AtomicU64);

#[repr(align(64))]
struct ShardHotState {
    hot: AtomicU32,
    hits: AtomicU8,
}

impl ShardHotState {
    fn new() -> Self {
        Self { hot: AtomicU32::new(0), hits: AtomicU8::new(0) }
    }
}

pub(super) struct PullBatchMsg {
    pub(super) from: usize,
    pub(super) slot: usize,
    pub(super) generation: u32,
    pub(super) conn_dead: Arc<AtomicBool>,
    pub(super) queue: CompactStr,
    pub(super) count: usize,
    pub(super) owner: Option<CompactStr>,
    pub(super) lock_ttl_ms: Option<i64>,
    pub(super) tags: Vec<CompactStr>,
    pub(super) client_id: CompactStr,
    pub(super) req_id: Option<CompactStr>,
    pub(super) _permit: Option<tokio::sync::OwnedSemaphorePermit>,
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
        results: Option<Vec<Option<CompactBytes>>>,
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
    shard_count: usize,
    queues: Vec<Vec<SpscQueue<CoreMsg>>>,
    overflow: Vec<Mutex<VecDeque<CoreMsg>>>,
    has_overflow: Vec<AtomicBool>,
    pending_mask: Box<[CachePaddedU64]>,
    sleeping: Box<[CachePaddedBool]>,
    shard_state: Box<[ShardHotState; 64]>,
    proc_state: Box<[ShardHotState; 64]>,
    notifiers: Vec<Arc<EventFdNotifier>>,
}

impl CoreMesh {
    pub(super) fn new(notifiers: Vec<Arc<EventFdNotifier>>) -> Self {
        let n = notifiers.len();
        assert!(n <= 64, "CoreMesh supports at most 64 workers (got {n})");
        let sc = shard_count().clamp(1, 64);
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
            shard_count: sc,
            queues,
            overflow,
            has_overflow,
            pending_mask: pending_mask.into_boxed_slice(),
            sleeping: sleeping.into_boxed_slice(),
            shard_state: Box::new(std::array::from_fn(|_| ShardHotState::new())),
            proc_state: Box::new(std::array::from_fn(|_| ShardHotState::new())),
            notifiers,
        }
    }

    #[inline]
    pub(super) fn owner_for_queue(&self, queue: &str) -> usize {
        shard_index(queue, self.shard_count) % self.worker_count
    }

    #[inline]
    pub(super) fn owner_for_id(&self, id: &CompactJobId) -> usize {
        id.shard_for(self.shard_count) % self.worker_count
    }

    /// Adaptive Dragonfly/Seastar queue-affinity policy:
    /// - Single connection (`active_conns <= 2`): stay local (0 hops, 0 contention).
    /// - Multi-connection uncontended multi-queue: execute locally (0 SPSC hops, 0 eventfds).
    /// - Contended hot queue shard: pin to exclusive owner core for a 128-op sticky squash window
    ///   so colliding workers coalesce batches on L1-hot shard owner without RwLock ping-pong.
    #[inline]
    pub(super) fn should_route_remote(
        &self,
        worker_id: usize,
        target: usize,
        active_conns: usize,
        queue: &str,
        contended: bool,
    ) -> bool {
        if target == worker_id || active_conns <= 2 {
            return false;
        }
        let st = &self.shard_state[shard_index(queue, self.shard_count)];
        let rem = st.hot.load(Ordering::Relaxed);
        if rem > 0 {
            st.hot.store(rem - 1, Ordering::Relaxed);
            return true;
        }
        if contended {
            let hits = st.hits.fetch_add(1, Ordering::Relaxed).saturating_add(1);
            if hits >= 4 {
                st.hits.store(0, Ordering::Relaxed);
                st.hot.store(2048, Ordering::Relaxed);
                return true;
            }
        } else {
            let h = st.hits.load(Ordering::Relaxed);
            if h > 0 { st.hits.store(h - 1, Ordering::Relaxed); }
        }
        false
    }

    #[inline]
    pub(super) fn should_route_remote_id(
        &self,
        worker_id: usize,
        target: usize,
        active_conns: usize,
        id: &CompactJobId,
        contended: bool,
    ) -> bool {
        if target == worker_id || active_conns <= 2 {
            return false;
        }
        let st = &self.proc_state[id.shard_for(self.shard_count)];
        let rem = st.hot.load(Ordering::Relaxed);
        if rem > 0 {
            st.hot.store(rem - 1, Ordering::Relaxed);
            return true;
        }
        if contended {
            let hits = st.hits.fetch_add(1, Ordering::Relaxed).saturating_add(1);
            if hits >= 4 {
                st.hits.store(0, Ordering::Relaxed);
                st.hot.store(2048, Ordering::Relaxed);
                return true;
            }
        } else {
            let h = st.hits.load(Ordering::Relaxed);
            if h > 0 { st.hits.store(h - 1, Ordering::Relaxed); }
        }
        false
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
        if !self.has_overflow[dst].load(Ordering::Acquire) {
            return VecDeque::new();
        }
        let mut ov = self.overflow[dst].lock();
        self.has_overflow[dst].store(false, Ordering::Release);
        std::mem::take(&mut *ov)
    }

    pub(super) fn send_reply_from_any_thread(&self, to: usize, slot: usize, generation: u32, frame: Vec<u8>) {
        self.push_overflow(to, CoreMsg::ReplyFrame { slot, generation, frame });
    }

    fn push_overflow(&self, to: usize, msg: CoreMsg) {
        {
            let mut ov = self.overflow[to].lock();
            ov.push_back(msg);
            self.has_overflow[to].store(true, Ordering::Release);
        }
        fence(Ordering::SeqCst);
        if self.sleeping[to].0.load(Ordering::Acquire) {
            self.notifiers[to].wake();
        }
    }

    pub(super) fn send_reply(&self, from: usize, to: usize, slot: usize, generation: u32, frame: Vec<u8>) {
        let msg = CoreMsg::ReplyFrame { slot, generation, frame };
        if let Err(returned) = self.try_send(from, to, msg) {
            self.push_overflow(to, returned);
        }
    }
}
