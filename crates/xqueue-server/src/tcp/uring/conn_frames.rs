//! Protocol v3 frame parser, auth/rate-limit gate, zero-AST fast-path handoff,
//! inline sync dispatch, and async/subscription bridge handoff for `UringConn`.

use super::UringShared;
use super::bridge::{
    SubBridge, WorkerBridge, spawn_async_command, spawn_subscription_command,
};
use super::conn::{
    MAX_FAILED_AUTH_ATTEMPTS, MAX_IN_FLIGHT_PER_CONN, MAX_REQ_ID_LENGTH, UringConn,
};
use super::mesh::{CoreMesh, CoreMsg};
use crate::security::is_settlement_command;
use crate::tcp::writer::is_subscription_command;
use crate::tcp_dispatch::{error_reply, json_error, json_ok, map_get, try_dispatch_sync};
use rmpv::Value;
use std::sync::Arc;
use xqueue_core::codec::decode_wire_value;
use xqueue_core::{MAX_FRAME_SIZE, PRE_AUTH_MAX_FRAME_SIZE, PlainJobInput};

pub(super) struct PendingPlainPush {
    pub(super) queue: String,
    pub(super) input: PlainJobInput,
    pub(super) req_id: Option<String>,
}

impl UringConn {
    /// Drain all complete Protocol v3 frames currently buffered in `read_buf`, grouping
    /// contiguous plain `PUSH` frames for the same queue into a single shard lock acquisition.
    pub(super) fn drain_frames(
        &mut self,
        slot: usize,
        worker_id: usize,
        mesh: &Arc<CoreMesh>,
        shared: &Arc<UringShared>,
        bridge: &WorkerBridge,
    ) {
        let preauth_rl_key = format!("preauth:{}", self.peer_ip);
        let sync_fast = shared.backend.supports_sync_fast_path();
        let mut pending_plain: Vec<PendingPlainPush> = Vec::new();

        while self.can_parse_more() {
            if self.read_buf.len() < 4 {
                break;
            }
            let frame_len = u32::from_be_bytes([
                self.read_buf[0],
                self.read_buf[1],
                self.read_buf[2],
                self.read_buf[3],
            ]) as usize;
            let max_allowed = if self.authenticated {
                MAX_FRAME_SIZE
            } else {
                PRE_AUTH_MAX_FRAME_SIZE
            };
            if frame_len == 0 || frame_len > max_allowed {
                self.flush_plain_fast(slot, worker_id, &mut pending_plain, mesh, shared);
                let msg = json_error(
                    format!("Frame size {frame_len} exceeds limit {max_allowed}"),
                    None,
                );
                self.queue_payload(&msg.into_msgpack());
                self.closing = true;
                break;
            }
            if self.read_buf.len() < 4 + frame_len {
                break;
            }
            let raw_frame = self.read_buf.split_to(4 + frame_len);
            let payload = &raw_frame[4..];

            // Zero-AST single-pass fast path for authenticated hot commands on sync backends.
            if self.authenticated
                && sync_fast
                && self.try_handle_fast_frame(
                    slot,
                    worker_id,
                    payload,
                    &mut pending_plain,
                    mesh,
                    shared,
                )
            {
                continue;
            }
            self.flush_plain_fast(slot, worker_id, &mut pending_plain, mesh, shared);

            let decoded = match decode_wire_value(payload) {
                Ok(Value::Map(entries)) => entries,
                Ok(_) => {
                    let rl_key = if self.authenticated {
                        self.client_id.as_str()
                    } else {
                        preauth_rl_key.as_str()
                    };
                    let msg = if !shared.rate_limiter.is_allowed(rl_key) {
                        json_error("Rate limit exceeded", None)
                    } else {
                        json_error("Command frame must be a map", None)
                    };
                    self.queue_payload(&msg.into_msgpack());
                    continue;
                }
                Err(e) => {
                    let rl_key = if self.authenticated {
                        self.client_id.as_str()
                    } else {
                        preauth_rl_key.as_str()
                    };
                    let msg = if !shared.rate_limiter.is_allowed(rl_key) {
                        json_error("Rate limit exceeded", None)
                    } else {
                        error_reply(e, None)
                    };
                    self.queue_payload(&msg.into_msgpack());
                    continue;
                }
            };

            let cmd_name = map_get(&decoded, "cmd")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let req_id = map_get(&decoded, "reqId")
                .and_then(|v| v.as_str())
                .filter(|s| s.len() <= MAX_REQ_ID_LENGTH)
                .map(ToString::to_string);

            let is_exempt = self.authenticated && is_settlement_command(&cmd_name);
            let rl_allowed = is_exempt || {
                let rl_key = if self.authenticated {
                    self.client_id.as_str()
                } else {
                    preauth_rl_key.as_str()
                };
                shared.rate_limiter.is_allowed(rl_key)
            };
            if !rl_allowed {
                self.queue_payload(
                    &json_error("Rate limit exceeded", req_id.as_deref()).into_msgpack(),
                );
                continue;
            }

            if cmd_name == "Auth" {
                let token = map_get(&decoded, "token")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                if shared.auth.verify(token) {
                    self.authenticated = true;
                    self.failed_auth = 0;
                    self.queue_payload(&json_ok(req_id.as_deref()).into_msgpack());
                } else {
                    self.failed_auth += 1;
                    self.queue_payload(
                        &json_error("Invalid token", req_id.as_deref()).into_msgpack(),
                    );
                    if self.failed_auth >= MAX_FAILED_AUTH_ATTEMPTS {
                        self.closing = true;
                        break;
                    }
                }
                continue;
            }

            if shared.auth.is_enabled() && !self.authenticated {
                self.queue_payload(
                    &json_error("Not authenticated", req_id.as_deref()).into_msgpack(),
                );
                continue;
            }

            if is_subscription_command(&cmd_name) {
                let sub = self.sub.get_or_insert_with(|| {
                    SubBridge::new(slot, self.generation, bridge.clone(), &shared.tokio_handle)
                });
                self.awaiting_sub = true;
                spawn_subscription_command(
                    slot,
                    self.generation,
                    cmd_name,
                    decoded,
                    req_id,
                    self.conn_id,
                    self.peer_ip.clone(),
                    shared,
                    sub,
                    bridge.clone(),
                );
                break;
            }

            if let Some(reply) = try_dispatch_sync(
                &cmd_name,
                &decoded,
                Some(payload),
                &self.ctx,
                req_id.as_deref(),
            ) {
                self.queue_payload(&reply.into_msgpack());
                continue;
            }

            self.in_flight += 1;
            spawn_async_command(
                slot,
                self.generation,
                decoded,
                payload.to_vec(),
                self.ctx.clone(),
                bridge.clone(),
                Arc::clone(&self.in_flight_sem),
                &shared.tokio_handle,
            );
        }

        self.flush_plain_fast(slot, worker_id, &mut pending_plain, mesh, shared);
        self.shrink_idle_buffers();
    }

    pub(super) fn flush_plain_fast(
        &mut self,
        slot: usize,
        worker_id: usize,
        items: &mut Vec<PendingPlainPush>,
        mesh: &Arc<CoreMesh>,
        shared: &Arc<UringShared>,
    ) {
        if items.is_empty() {
            return;
        }
        let batch = std::mem::take(items);
        let queue = batch[0].queue.clone();
        let target = mesh.owner_for_queue(&queue);
        let mut req_ids = Vec::with_capacity(batch.len());
        let mut inputs = Vec::with_capacity(batch.len());
        for item in batch {
            req_ids.push(item.req_id);
            inputs.push(item.input);
        }
        let active = shared.active_conns.load(std::sync::atomic::Ordering::Relaxed);
        let (inputs, req_ids) = if mesh.should_route_remote(worker_id, target, active)
            && self.in_flight < MAX_IN_FLIGHT_PER_CONN
        {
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
            if let Some(res) = shared.backend.try_push_plain_sync(&queue, inp) {
                match res {
                    Ok(id) => {
                        self.queue_ok_id_direct(&id, req_ids[0].as_deref());
                    }
                    Err(e) => {
                        self.queue_payload(&error_reply(e, req_ids[0].as_deref()).into_msgpack());
                    }
                }
            }
            return;
        }
        if let Some(res) = shared.backend.try_push_plain_batch_sync(&queue, inputs) {
            match res {
                Ok(ids) => {
                    for (id, rid) in ids.into_iter().zip(req_ids) {
                        self.queue_ok_id_direct(&id, rid.as_deref());
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for rid in req_ids {
                        self.queue_payload(&json_error(msg.clone(), rid.as_deref()).into_msgpack());
                    }
                }
            }
        }
    }
}
