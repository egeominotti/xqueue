//! Coalesced plain `PUSH` micro-batch flusher for Linux `io_uring` connections.
//! Performs a single batched rate-limit check per micro-batch (preserving exact frame order)
//! and routes contended remote queues through the lock-free SPSC core mesh.

use super::UringShared;
use super::conn::{MAX_IN_FLIGHT_PER_CONN, UringConn};
use super::mesh::{CoreMesh, CoreMsg};
use crate::tcp_dispatch::{error_reply, json_error};
use std::sync::Arc;
use xqueue_core::{CompactStr, PlainJobInput};

pub(super) struct PendingPlainPush {
    pub(super) queue: CompactStr,
    pub(super) input: PlainJobInput,
    pub(super) req_id: Option<CompactStr>,
}

impl UringConn {
    pub(super) fn flush_plain_fast(
        &mut self,
        slot: usize,
        worker_id: usize,
        items: &mut Vec<PendingPlainPush>,
        mesh: &Arc<CoreMesh>,
        shared: &Arc<UringShared>,
        now: i64,
    ) {
        if items.is_empty() {
            return;
        }
        let total = items.len();
        let allowed = shared.rate_limiter.consume_up_to_at(
            self.rl_shard,
            &self.client_id,
            total as u32,
            now,
        ) as usize;
        let rejected = if allowed < total {
            items.split_off(allowed)
        } else {
            Vec::new()
        };

        if !items.is_empty() {
            let queue = items[0].queue.clone();
            let target = mesh.owner_for_queue(queue.as_str());
            let mut req_ids = Vec::with_capacity(items.len());
            let mut inputs = Vec::with_capacity(items.len());
            for item in items.drain(..) {
                req_ids.push(item.req_id);
                inputs.push(item.input);
            }
            let active = shared.active_conns.load(std::sync::atomic::Ordering::Relaxed);
            let contended = shared.backend.is_queue_shard_contended(queue.as_str());
            let has_durable = inputs.iter().any(|i| i.durable);
            let can_remote = !has_durable
                && rejected.is_empty()
                && mesh.should_route_remote(worker_id, target, active, queue.as_str(), contended)
                && self.in_flight < MAX_IN_FLIGHT_PER_CONN;
            let (inputs, req_ids) = if can_remote {
                match mesh.try_send(
                    worker_id,
                    target,
                    CoreMsg::PushMicroBatch {
                        from: worker_id,
                        slot,
                        generation: self.generation,
                        queue: queue.clone(),
                        inputs,
                        req_ids,
                    },
                ) {
                    Ok(()) => {
                        self.in_flight += 1;
                        return;
                    }
                    Err(CoreMsg::PushMicroBatch { inputs, req_ids, .. }) => (inputs, req_ids),
                    Err(_) => return,
                }
            } else {
                (inputs, req_ids)
            };

            if inputs.len() == 1 {
                let inp = inputs.into_iter().next().unwrap();
                if let Some(res) = shared.backend.try_push_plain_sync(queue.as_str(), inp) {
                    match res {
                        Ok(id) => {
                            self.queue_ok_id_direct(&id, req_ids[0].as_deref());
                        }
                        Err(e) => {
                            self.queue_payload(
                                &error_reply(e, req_ids[0].as_deref()).into_msgpack(),
                            );
                        }
                    }
                }
            } else if let Some(res) =
                shared.backend.try_push_plain_batch_sync(queue.as_str(), inputs)
            {
                match res {
                    Ok(ids) => {
                        for (id, rid) in ids.into_iter().zip(req_ids) {
                            self.queue_ok_id_direct(&id, rid.as_deref());
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for rid in req_ids {
                            self.queue_payload(
                                &json_error(msg.clone(), rid.as_deref()).into_msgpack(),
                            );
                        }
                    }
                }
            }
        }

        for rej in rejected {
            self.queue_payload(
                &json_error("Rate limit exceeded", rej.req_id.as_deref()).into_msgpack(),
            );
        }
    }
}
