//! Shared-nothing queue-affinity cross-core SPSC mesh (`N x N` lock-free queues)
//! routing hot `PUSH`/`PUSHB`/`PULLB`/`ACKB` commands to each queue's exclusive owner core.

use super::UringShared;
use super::bridge::EventFdNotifier;
use super::mesh_encode::{
    append_err_frame, append_jobs_frame, append_ok_frame, append_ok_id_frame, append_ok_ids_frame,
    append_payload_frame,
};
use super::spsc::SpscQueue;
use crate::tcp_dispatch::{json_data, json_error};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use xqueue_core::{CompactJobId, PlainJobInput, PullOptions, shard_index};

pub(super) struct PullBatchMsg {
    pub(super) from: usize,
    pub(super) slot: usize,
    pub(super) generation: u32,
    pub(super) conn_dead: Arc<AtomicBool>,
    pub(super) queue: String,
    pub(super) count: usize,
    pub(super) owner: Option<String>,
    pub(super) lock_ttl_ms: Option<i64>,
    pub(super) client_id: String,
    pub(super) req_id: Option<String>,
}

pub(super) enum CoreMsg {
    PushMicroBatch {
        from: usize,
        slot: usize,
        generation: u32,
        queue: String,
        inputs: Vec<PlainJobInput>,
        req_ids: Vec<Option<String>>,
    },
    PushPlainBatch {
        from: usize,
        slot: usize,
        generation: u32,
        queue: String,
        inputs: Vec<PlainJobInput>,
        req_id: Option<String>,
    },
    PullBatch(Box<PullBatchMsg>),
    AckBatch {
        from: usize,
        slot: usize,
        generation: u32,
        ids: Vec<CompactJobId>,
        tokens: Option<Vec<Option<String>>>,
        req_id: Option<String>,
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
    notifiers: Vec<Arc<EventFdNotifier>>,
}

impl CoreMesh {
    pub(super) fn new(notifiers: Vec<Arc<EventFdNotifier>>) -> Self {
        let n = notifiers.len();
        let mut queues = Vec::with_capacity(n);
        let mut overflow = Vec::with_capacity(n);
        let mut has_overflow = Vec::with_capacity(n);
        for _ in 0..n {
            let mut row = Vec::with_capacity(n);
            for _ in 0..n {
                row.push(SpscQueue::new());
            }
            queues.push(row);
            overflow.push(Mutex::new(VecDeque::new()));
            has_overflow.push(AtomicBool::new(false));
        }
        Self {
            worker_count: n,
            queues,
            overflow,
            has_overflow,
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

    #[inline]
    pub(super) fn should_route_remote(
        &self,
        worker_id: usize,
        target: usize,
        active_conns: usize,
    ) -> bool {
        target != worker_id && active_conns > 4
    }

    #[inline]
    pub(super) fn try_send(&self, from: usize, to: usize, msg: CoreMsg) -> Result<(), CoreMsg> {
        self.queues[from][to].try_push(msg)?;
        self.notifiers[to].wake();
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

    /// Execute a forwarded request on its owning core (L1/L2 local shard) and send the
    /// framed MessagePack reply back to `from`.
    pub(super) fn execute_remote(
        self: &Arc<Self>,
        my_id: usize,
        msg: CoreMsg,
        shared: &Arc<UringShared>,
    ) {
        match msg {
            CoreMsg::PushMicroBatch {
                from,
                slot,
                generation,
                queue,
                inputs,
                req_ids,
            } => {
                let mut frame = Vec::with_capacity(inputs.len() * 64);
                if inputs.len() == 1 {
                    let inp = inputs.into_iter().next().unwrap();
                    if let Some(res) = shared.backend.try_push_plain_sync(&queue, inp) {
                        match res {
                            Ok(id) => append_ok_id_frame(&mut frame, &id, req_ids[0].as_deref()),
                            Err(e) => append_err_frame(&mut frame, e, req_ids[0].as_deref()),
                        }
                    }
                } else if let Some(res) = shared.backend.try_push_plain_batch_sync(&queue, inputs) {
                    match res {
                        Ok(ids) => {
                            for (id, rid) in ids.into_iter().zip(req_ids) {
                                append_ok_id_frame(&mut frame, &id, rid.as_deref());
                            }
                        }
                        Err(e) => {
                            let s = e.to_string();
                            for rid in req_ids {
                                append_payload_frame(
                                    &mut frame,
                                    &json_error(s.clone(), rid.as_deref()).into_msgpack(),
                                );
                            }
                        }
                    }
                }
                self.send_reply(my_id, from, slot, generation, frame);
            }
            CoreMsg::PushPlainBatch {
                from,
                slot,
                generation,
                queue,
                inputs,
                req_id,
            } => {
                let mut frame = Vec::with_capacity(64 + inputs.len() * 38);
                if let Some(res) = shared.backend.try_push_plain_batch_sync(&queue, inputs) {
                    match res {
                        Ok(ids) => append_ok_ids_frame(&mut frame, &ids, req_id.as_deref()),
                        Err(e) => append_err_frame(&mut frame, e, req_id.as_deref()),
                    }
                }
                self.send_reply(my_id, from, slot, generation, frame);
            }
            CoreMsg::PullBatch(req) => {
                let PullBatchMsg {
                    from,
                    slot,
                    generation,
                    conn_dead,
                    queue,
                    count,
                    owner,
                    lock_ttl_ms,
                    client_id,
                    req_id,
                } = *req;
                if conn_dead.load(Ordering::Acquire) {
                    return;
                }
                let has_owner = owner.is_some();
                let opts = PullOptions {
                    timeout_ms: 0,
                    owner,
                    lock_ttl_ms,
                    client_id: Some(client_id),
                    ..PullOptions::default()
                };
                match shared.backend.try_pull_batch_sync(&queue, count, opts.clone()) {
                    Some(Ok(items)) => {
                        let mut frame = Vec::with_capacity(64 + items.len() * 192);
                        append_jobs_frame(&mut frame, &items, has_owner, req_id.as_deref());
                        self.send_reply(my_id, from, slot, generation, frame);
                    }
                    Some(Err(e)) => {
                        let mut frame = Vec::with_capacity(64);
                        append_err_frame(&mut frame, e, req_id.as_deref());
                        self.send_reply(my_id, from, slot, generation, frame);
                    }
                    None => {
                        let mesh = Arc::clone(self);
                        let backend = Arc::clone(&shared.backend);
                        shared.tokio_handle.spawn(async move {
                            let mut frame = Vec::with_capacity(64 + count * 192);
                            match backend.pull_batch(&queue, count, opts).await {
                                Ok(items) => append_jobs_frame(&mut frame, &items, has_owner, req_id.as_deref()),
                                Err(e) => append_err_frame(&mut frame, e, req_id.as_deref()),
                            }
                            mesh.send_reply(my_id, from, slot, generation, frame);
                        });
                    }
                }
            }
            CoreMsg::AckBatch {
                from,
                slot,
                generation,
                ids,
                tokens,
                req_id,
            } => {
                let mut frame = Vec::with_capacity(64);
                if let Some(res) = shared.backend.try_ack_batch_sync(ids, None, tokens, None) {
                    match res {
                        Ok(out) if out.ignored_ids.is_empty() => {
                            append_ok_frame(&mut frame, req_id.as_deref());
                        }
                        Ok(out) => append_payload_frame(
                            &mut frame,
                            &json_data(
                                serde_json::json!({
                                    "ignoredIds": out.ignored_ids,
                                    "ignoredIndices": out.ignored_indices,
                                }),
                                req_id.as_deref(),
                            )
                            .into_msgpack(),
                        ),
                        Err(e) => append_err_frame(&mut frame, e, req_id.as_deref()),
                    }
                }
                self.send_reply(my_id, from, slot, generation, frame);
            }
            CoreMsg::ReplyFrame { .. } => {}
        }
    }

    fn send_reply(&self, from: usize, to: usize, slot: usize, generation: u32, frame: Vec<u8>) {
        let msg = CoreMsg::ReplyFrame {
            slot,
            generation,
            frame,
        };
        if let Err(returned) = self.try_send(from, to, msg) {
            self.overflow[to].lock().push_back(returned);
            self.has_overflow[to].store(true, Ordering::Release);
            self.notifiers[to].wake();
        }
    }
}
