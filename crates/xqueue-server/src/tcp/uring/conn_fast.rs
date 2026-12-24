//! Zero-AST fast-frame handler and compact 64-byte `PlainJobInput` micro-batch flusher
//! for Linux `io_uring` connections (`PUSH`, `PUSHB`, `PULLB` (incl. `tags`), `ACK`, `ACKB`,
//! `RelayPublish`, `RelayAck`, `Ping`, `GetState`).

use super::UringShared;
use super::bridge::WorkerBridge;
use super::bridge_durable::DurablePushReq;
use super::conn::{MAX_IN_FLIGHT_PER_CONN, UringConn};
use super::conn_flush::PendingPlainPush;
use super::mesh::{CoreMesh, CoreMsg, PullBatchMsg};
use crate::tcp_dispatch::{error_reply, json_data, json_error};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use xqueue_core::codec::{FastFrame, try_scan_fast_frame};
use xqueue_core::{CompactBytes, CompactJobId, CompactStr, PullOptions, TransitionOutcome};

pub(super) enum FastOutcome {
    Handled,
    FallbackUncharged,
    FallbackCharged,
}

impl UringConn {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_handle_fast_frame(
        &mut self,
        slot: usize,
        worker_id: usize,
        payload: &[u8],
        pending_plain: &mut Vec<PendingPlainPush>,
        mesh: &Arc<CoreMesh>,
        shared: &Arc<UringShared>,
        bridge: &WorkerBridge,
        now: i64,
    ) -> FastOutcome {
        match try_scan_fast_frame(payload) {
            FastFrame::PlainPush { queue, req_id, input } => {
                if input.durable && shared.active_conns.load(Ordering::Relaxed) > 2 {
                    self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                    if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                        self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                        return FastOutcome::Handled;
                    }
                    self.in_flight += 1;
                    shared.durable_writer.enqueue(DurablePushReq {
                        slot, generation: self.generation,
                        queue: CompactStr::from_str_slice(queue), input,
                        req_id: req_id.map(CompactStr::from_str_slice),
                        bridge: bridge.clone(),
                        _permit: Arc::clone(&self.in_flight_sem).try_acquire_owned().ok(),
                    });
                    return FastOutcome::Handled;
                }
                let max_batch = MAX_IN_FLIGHT_PER_CONN.saturating_sub(self.in_flight).max(1);
                let same_q = pending_plain.first().is_none_or(|p| p.queue.as_str() == queue)
                    && pending_plain.len() < max_batch;
                if !same_q {
                    self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                }
                pending_plain.push(PendingPlainPush {
                    queue: CompactStr::from_str_slice(queue), input,
                    req_id: req_id.map(CompactStr::from_str_slice),
                });
                FastOutcome::Handled
            }
            FastFrame::PlainPushBatch { queue, req_id, inputs } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                    self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                    return FastOutcome::Handled;
                }
                let target = mesh.owner_for_queue(queue);
                let active = shared.active_conns.load(Ordering::Relaxed);
                let contended = shared.backend.is_queue_shard_contended(queue);
                let inputs = if mesh.should_route_remote(worker_id, target, active, queue, contended)
                    && self.in_flight < MAX_IN_FLIGHT_PER_CONN
                {
                    match mesh.try_send(worker_id, target, CoreMsg::PushPlainBatch {
                        from: worker_id, slot, generation: self.generation,
                        queue: CompactStr::from_str_slice(queue), inputs,
                        req_id: req_id.map(CompactStr::from_str_slice),
                    }) {
                        Ok(()) => { self.in_flight += 1; return FastOutcome::Handled; }
                        Err(CoreMsg::PushPlainBatch { inputs, .. }) => inputs,
                        Err(_) => return FastOutcome::FallbackCharged,
                    }
                } else { inputs };
                if let Some(res) = shared.backend.try_push_plain_batch_sync(queue, inputs) {
                    match res {
                        Ok(ids) => { self.queue_ok_ids_direct(&ids, req_id); }
                        Err(e) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); }
                    }
                    return FastOutcome::Handled;
                }
                FastOutcome::FallbackCharged
            }
            FastFrame::FastPushBatch { queue, req_id, inputs } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                    self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                    return FastOutcome::Handled;
                }
                let Some(res) = shared.backend.try_push_batch_sync(queue, inputs) else {
                    return FastOutcome::FallbackCharged;
                };
                match res {
                    Ok(ids) => { self.queue_ok_ids_direct(&ids, req_id); }
                    Err(e) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); }
                }
                FastOutcome::Handled
            }
            FastFrame::FastPushFlow { jobs, req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                    self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                    return FastOutcome::Handled;
                }
                let mut buf = std::mem::take(&mut self.pull_scratch);
                buf.clear();
                let outcome = match shared.backend.try_push_flow_encoded_sync(jobs, req_id, &mut buf) {
                    Some(Ok(())) => { self.queue_payload(&buf); FastOutcome::Handled }
                    Some(Err(e)) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); FastOutcome::Handled }
                    None => FastOutcome::FallbackCharged,
                };
                self.pull_scratch = buf;
                outcome
            }
            FastFrame::FastPullBatch { queue, count, owner, lock_ttl_ms, tags, req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if shared.draining.load(Ordering::Acquire) {
                    return FastOutcome::FallbackUncharged;
                }
                if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                    self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                    return FastOutcome::Handled;
                }
                let target = mesh.owner_for_queue(queue);
                let active = shared.active_conns.load(Ordering::Relaxed);
                let contended = shared.backend.is_queue_shard_contended(queue);
                if mesh.should_route_remote(worker_id, target, active, queue, contended)
                    && self.in_flight < MAX_IN_FLIGHT_PER_CONN
                {
                    let msg = CoreMsg::PullBatch(Box::new(PullBatchMsg {
                        from: worker_id, slot, generation: self.generation,
                        conn_dead: Arc::clone(&self.dead),
                        queue: CompactStr::from_str_slice(queue), count,
                        owner: owner.map(CompactStr::from_str_slice), lock_ttl_ms,
                        tags: tags.iter().map(|t| CompactStr::from_str_slice(t)).collect(),
                        client_id: CompactStr::from_str_slice(&self.client_id),
                        req_id: req_id.map(CompactStr::from_str_slice),
                        _permit: Arc::clone(&self.in_flight_sem).try_acquire_owned().ok(),
                    }));
                    if mesh.try_send(worker_id, target, msg).is_ok() {
                        self.in_flight += 1;
                        return FastOutcome::Handled;
                    }
                }
                let has_owner = owner.is_some();
                let opts = PullOptions {
                    timeout_ms: 0, owner: owner.map(ToString::to_string), lock_ttl_ms,
                    tags: tags.into_iter().map(ToString::to_string).collect(),
                    client_id: Some(self.client_id.clone()), ..PullOptions::default()
                };
                let mut frame = std::mem::take(&mut self.pull_scratch);
                frame.clear();
                let outcome = match shared.backend.try_pull_batch_encoded_sync(
                    queue, count, opts, has_owner, req_id, &mut frame,
                ) {
                    Some(Ok(())) => { self.queue_frame(&frame); FastOutcome::Handled }
                    Some(Err(e)) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); FastOutcome::Handled }
                    None => FastOutcome::FallbackCharged,
                };
                self.pull_scratch = frame;
                outcome
            }
            FastFrame::PlainAck { id, token, req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if let Some(res) = shared.backend.try_ack_sync(
                    &CompactJobId::from_str_smart(id), None, token, None,
                ) {
                    match res {
                        Ok(TransitionOutcome::Applied) => { self.queue_ok_direct(req_id); }
                        Ok(TransitionOutcome::AlreadyFinalized) => {
                            self.queue_payload(&json_data(
                                serde_json::json!({ "applied": false, "reason": "already-finalized" }),
                                req_id,
                            ).into_msgpack());
                        }
                        Err(e) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); }
                    }
                    return FastOutcome::Handled;
                }
                FastOutcome::FallbackUncharged
            }
            FastFrame::PlainAckBatch { ids, tokens, results, req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                let active = shared.active_conns.load(Ordering::Relaxed);
                let uniform_target = ids.first().and_then(|first| {
                    let t = mesh.owner_for_id(first);
                    let contended = shared.backend.is_proc_shard_contended(first);
                    (mesh.should_route_remote_id(worker_id, t, active, first, contended)
                        && ids.iter().all(|id| mesh.owner_for_id(id) == t))
                    .then_some(t)
                });
                let ids = if let Some(target) = uniform_target && self.in_flight < MAX_IN_FLIGHT_PER_CONN {
                    let owned_toks = tokens.as_ref().map(|v| v.iter().map(|o| o.map(CompactStr::from_str_slice)).collect());
                    let owned_res = results.as_ref().map(|v| v.iter().map(|o| o.map(CompactBytes::from_slice)).collect());
                    match mesh.try_send(worker_id, target, CoreMsg::AckBatch {
                        from: worker_id, slot, generation: self.generation,
                        ids, tokens: owned_toks, results: owned_res, req_id: req_id.map(CompactStr::from_str_slice),
                    }) {
                        Ok(()) => { self.in_flight += 1; return FastOutcome::Handled; }
                        Err(CoreMsg::AckBatch { ids, .. }) => ids,
                        Err(_) => return FastOutcome::FallbackUncharged,
                    }
                } else { ids };
                if let Some(res) = shared.backend.try_ack_batch_plain_sync(ids, tokens.as_deref(), results.as_deref()) {
                    match res {
                        Ok(out) if out.ignored_ids.is_empty() => { self.queue_ok_direct(req_id); }
                        Ok(out) => {
                            self.queue_payload(&json_data(
                                serde_json::json!({ "ignoredIds": out.ignored_ids, "ignoredIndices": out.ignored_indices }),
                                req_id,
                            ).into_msgpack());
                        }
                        Err(e) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); }
                    }
                    return FastOutcome::Handled;
                }
                FastOutcome::FallbackUncharged
            }
            FastFrame::RelayPublish { namespace, topic, data, retain_ms, max_size, req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                    self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                    return FastOutcome::Handled;
                }
                match shared.backend.relay().publish_fast(namespace, topic, CompactStr::from_str_slice(data), retain_ms, max_size) {
                    Ok((mid, nodes, endpoints)) => {
                        mid.with_str(|m| { self.queue_relay_publish_direct(m, nodes as u64, endpoints as u64, req_id); });
                    }
                    Err(e) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); }
                }
                FastOutcome::Handled
            }
            FastFrame::RelayAck { namespace, node_id, up_to_seq, req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                // RelayAck is a settlement command (`is_settlement_command`), exempt from rate limiting.
                match shared.backend.relay().ack(namespace, node_id, up_to_seq) {
                    Ok(acked) => { self.queue_relay_ack_direct(acked as u64, req_id); }
                    Err(e) => { self.queue_payload(&error_reply(e, req_id).into_msgpack()); }
                }
                FastOutcome::Handled
            }
            FastFrame::Ping { req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                    self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                } else {
                    self.queue_ping_direct(req_id);
                }
                FastOutcome::Handled
            }
            FastFrame::GetState { id, req_id } => {
                self.flush_plain_fast(slot, worker_id, pending_plain, mesh, shared, now);
                if !shared.rate_limiter.is_allowed_at(self.rl_shard, &self.client_id, now) {
                    self.queue_payload(&json_error("Rate limit exceeded", req_id).into_msgpack());
                    return FastOutcome::Handled;
                }
                let Some(st) = shared.backend.try_get_state_sync(&CompactJobId::from_str_smart(id)) else {
                    return FastOutcome::FallbackCharged;
                };
                self.queue_state_direct(id, st.as_str(), req_id);
                FastOutcome::Handled
            }
            FastFrame::Fallback => FastOutcome::FallbackUncharged,
        }
    }
}
