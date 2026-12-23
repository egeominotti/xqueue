//! Dedicated single-thread ACID group-commit writer for concurrent `durable: true` plain pushes.
//!
//! Replaces per-request `tokio::spawn_blocking` OS-thread futex wakeups with ONE lazily-spawned
//! writer thread that drains all concurrent durable requests into a single same-queue
//! `try_push_plain_batch_sync` (`BEGIN IMMEDIATE ... COMMIT` WAL transaction) before replying.
//! Falls back row-by-row on any batch error so every caller receives its exact individual ACID result.

use super::bridge::{BridgeEvent, WorkerBridge};
use super::mesh_encode::{append_err_frame, append_ok_id_frame};
use bytes::BytesMut;
use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use xqueue_core::{CompactStr, MAX_BATCH_COMMAND_ITEMS, PlainJobInput};
use xqueue_engine::backend::BrokerBackend;

pub(super) struct DurablePushReq {
    pub(super) slot: usize,
    pub(super) generation: u32,
    pub(super) queue: CompactStr,
    pub(super) input: PlainJobInput,
    pub(super) req_id: Option<CompactStr>,
    pub(super) bridge: WorkerBridge,
    pub(super) _permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

pub(super) struct DurableWriter {
    backend: Arc<dyn BrokerBackend>,
    queue: Arc<(Mutex<Vec<DurablePushReq>>, Condvar)>,
    stop: Arc<AtomicBool>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl DurableWriter {
    pub(super) fn new(backend: Arc<dyn BrokerBackend>) -> Self {
        Self {
            backend,
            queue: Arc::new((Mutex::new(Vec::with_capacity(64)), Condvar::new())),
            stop: Arc::new(AtomicBool::new(false)),
            thread: Mutex::new(None),
        }
    }

    pub(super) fn enqueue(&self, req: DurablePushReq) {
        self.ensure_started();
        let (lock, cv) = &*self.queue;
        let mut q = lock.lock();
        let was_empty = q.is_empty();
        q.push(req);
        if was_empty {
            cv.notify_one();
        }
    }

    pub(super) fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.queue.1.notify_all();
        if let Some(h) = self.thread.lock().take() {
            let _ = h.join();
        }
    }

    fn ensure_started(&self) {
        let mut guard = self.thread.lock();
        if guard.is_some() {
            return;
        }
        let backend = Arc::clone(&self.backend);
        let queue = Arc::clone(&self.queue);
        let stop = Arc::clone(&self.stop);
        if let Ok(h) = std::thread::Builder::new()
            .name("xq-durable-writer".into())
            .spawn(move || run_writer_loop(backend, queue, stop))
        {
            *guard = Some(h);
        }
    }
}

fn run_writer_loop(
    backend: Arc<dyn BrokerBackend>,
    queue: Arc<(Mutex<Vec<DurablePushReq>>, Condvar)>,
    stop: Arc<AtomicBool>,
) {
    let (lock, cv) = &*queue;
    let mut batch: Vec<DurablePushReq> = Vec::with_capacity(64);
    loop {
        {
            let mut q = lock.lock();
            while q.is_empty() && !stop.load(Ordering::Acquire) {
                cv.wait(&mut q);
            }
            if q.is_empty() && stop.load(Ordering::Acquire) {
                break;
            }
            std::mem::swap(&mut batch, &mut *q);
        }

        // Partition batch by queue into contiguous same-queue ACID batch commits.
        let mut i = 0usize;
        while i < batch.len() {
            let qname = batch[i].queue.clone();
            let mut end = i + 1;
            while end < batch.len()
                && end - i < MAX_BATCH_COMMAND_ITEMS
                && batch[end].queue == qname
            {
                end += 1;
            }
            commit_same_queue_slice(&backend, qname.as_str(), &mut batch[i..end]);
            i = end;
        }
        batch.clear();
    }
}

fn commit_same_queue_slice(
    backend: &Arc<dyn BrokerBackend>,
    queue: &str,
    slice: &mut [DurablePushReq],
) {
    if slice.len() == 1 {
        let req = &mut slice[0];
        let inp = std::mem::replace(&mut req.input, dummy_input());
        reply_single(backend, queue, req, inp);
        return;
    }

    let mut inputs = Vec::with_capacity(slice.len());
    for req in slice.iter_mut() {
        inputs.push(std::mem::replace(&mut req.input, dummy_input()));
    }

    if let Some(Ok(ids)) = backend.try_push_plain_batch_sync(queue, inputs.clone()) {
        for (req, id) in slice.iter().zip(ids.iter()) {
            let mut frame = Vec::with_capacity(96);
            append_ok_id_frame(&mut frame, id, req.req_id.as_deref());
            req.bridge.send(BridgeEvent::AsyncReply {
                slot: req.slot,
                generation: req.generation,
                frame: BytesMut::from(frame.as_slice()),
            });
        }
        return;
    }

    // Row-by-row isolation fallback on any batch error.
    for (req, inp) in slice.iter().zip(inputs) {
        reply_single(backend, queue, req, inp);
    }
}

fn reply_single(
    backend: &Arc<dyn BrokerBackend>,
    queue: &str,
    req: &DurablePushReq,
    inp: PlainJobInput,
) {
    let mut frame = Vec::with_capacity(96);
    if let Some(res) = backend.try_push_plain_sync(queue, inp) {
        match res {
            Ok(id) => append_ok_id_frame(&mut frame, &id, req.req_id.as_deref()),
            Err(e) => append_err_frame(&mut frame, e, req.req_id.as_deref()),
        }
    }
    req.bridge.send(BridgeEvent::AsyncReply {
        slot: req.slot,
        generation: req.generation,
        frame: BytesMut::from(frame.as_slice()),
    });
}

#[inline]
fn dummy_input() -> PlainJobInput {
    PlainJobInput {
        name: CompactStr::from_str_slice("default"),
        data_msgpack: xqueue_core::CompactBytes::nil(),
        priority: 0.0,
        delay: 0,
        max_attempts: 3,
        timeout: None,
        lifo: false,
        durable: true,
        weight: 1,
    }
}
