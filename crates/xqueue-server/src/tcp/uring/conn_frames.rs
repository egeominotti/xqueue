//! Protocol v3 frame parser (zero-copy directly from `ProvidedBufRing` slices when `read_buf`
//! is empty!), auth/rate-limit gate, fast-path handoff, inline sync dispatch, and async bridge.

use super::UringShared;
use super::bridge::{SubBridge, WorkerBridge, spawn_async_command, spawn_subscription_command};
use super::conn::{MAX_FAILED_AUTH_ATTEMPTS, MAX_REQ_ID_LENGTH, UringConn};
use super::conn_fast::FastOutcome;
use super::mesh::CoreMesh;
use crate::security::is_settlement_command;
use crate::tcp::writer::is_subscription_command;
use crate::tcp_dispatch::{error_reply, json_error, json_ok, map_get, try_dispatch_sync};
use bytes::Buf;
use rmpv::Value;
use std::sync::Arc;
use xqueue_core::codec::decode_wire_value;
use xqueue_core::{MAX_FRAME_SIZE, PRE_AUTH_MAX_FRAME_SIZE, now_ms};

#[inline]
fn rl_key_for<'a>(auth: bool, cid: &'a str, peer: &str, cache: &'a mut Option<String>) -> &'a str {
    if auth { cid } else { cache.get_or_insert_with(|| format!("preauth:{peer}")).as_str() }
}

impl UringConn {
    /// Drain all complete Protocol v3 frames from `read_buf`.
    pub(super) fn drain_frames(
        &mut self,
        slot: usize,
        worker_id: usize,
        mesh: &Arc<CoreMesh>,
        shared: &Arc<UringShared>,
        bridge: &WorkerBridge,
    ) {
        let mut read_buf = std::mem::take(&mut self.read_buf);
        let consumed = self.drain_slice(&read_buf, slot, worker_id, mesh, shared, bridge);
        read_buf.advance(consumed);
        self.read_buf = read_buf;
        self.shrink_idle_buffers();
    }

    /// Zero-copy frame drainer over an arbitrary byte slice (e.g., directly from `ProvidedBufRing`!).
    /// Returns the number of bytes consumed so the caller copies only any partial trailing frame.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn drain_slice(
        &mut self,
        data: &[u8],
        slot: usize,
        worker_id: usize,
        mesh: &Arc<CoreMesh>,
        shared: &Arc<UringShared>,
        bridge: &WorkerBridge,
    ) -> usize {
        let mut preauth_rl_key: Option<String> = None;
        let sync_fast = shared.backend.supports_sync_fast_path();
        let now = now_ms();
        let mut pending_plain = std::mem::take(&mut self.pending_plain);
        pending_plain.clear();
        let mut cursor = 0usize;

        while self.can_parse_more() {
            let rem = data.len() - cursor;
            if rem < 4 {
                break;
            }
            let frame_len = u32::from_be_bytes([
                data[cursor],
                data[cursor + 1],
                data[cursor + 2],
                data[cursor + 3],
            ]) as usize;
            let max_allowed = if self.authenticated {
                MAX_FRAME_SIZE
            } else {
                PRE_AUTH_MAX_FRAME_SIZE
            };
            if frame_len == 0 || frame_len > max_allowed {
                self.flush_plain_fast(slot, worker_id, &mut pending_plain, mesh, shared, now);
                let msg = json_error(
                    format!("Frame size {frame_len} exceeds limit {max_allowed}"),
                    None,
                );
                self.queue_payload(&msg.into_msgpack());
                self.closing = true;
                break;
            }
            if rem < 4 + frame_len {
                break;
            }
            let payload = &data[cursor + 4..cursor + 4 + frame_len];
            cursor += 4 + frame_len;

            let mut already_charged = false;
            if self.authenticated && sync_fast {
                match self.try_handle_fast_frame(
                    slot, worker_id, payload, &mut pending_plain, mesh, shared, bridge, now,
                ) {
                    FastOutcome::Handled => continue,
                    FastOutcome::FallbackCharged => already_charged = true,
                    FastOutcome::FallbackUncharged => {}
                }
            }
            self.flush_plain_fast(slot, worker_id, &mut pending_plain, mesh, shared, now);

            let decoded = match decode_wire_value(payload) {
                Ok(Value::Map(entries)) => entries,
                Ok(_) => {
                    let rl_key = rl_key_for(self.authenticated, &self.client_id, &self.peer_ip, &mut preauth_rl_key);
                    let msg = if !shared.rate_limiter.is_allowed(rl_key) {
                        json_error("Rate limit exceeded", None)
                    } else {
                        json_error("Command frame must be a map", None)
                    };
                    self.queue_payload(&msg.into_msgpack());
                    continue;
                }
                Err(e) => {
                    let rl_key = rl_key_for(self.authenticated, &self.client_id, &self.peer_ip, &mut preauth_rl_key);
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

            let is_exempt = already_charged || (self.authenticated && is_settlement_command(&cmd_name));
            let rl_allowed = is_exempt || {
                let rl_key = rl_key_for(self.authenticated, &self.client_id, &self.peer_ip, &mut preauth_rl_key);
                shared.rate_limiter.is_allowed(rl_key)
            };
            if !rl_allowed {
                self.queue_payload(
                    &json_error("Rate limit exceeded", req_id.as_deref()).into_msgpack(),
                );
                continue;
            }

            if cmd_name == "Auth" {
                let token = map_get(&decoded, "token").and_then(|v| v.as_str()).unwrap_or("");
                if shared.auth.verify(token) {
                    self.authenticated = true;
                    self.failed_auth = 0;
                    self.queue_payload(&json_ok(req_id.as_deref()).into_msgpack());
                } else {
                    self.failed_auth += 1;
                    self.queue_payload(&json_error("Invalid token", req_id.as_deref()).into_msgpack());
                    if self.failed_auth >= MAX_FAILED_AUTH_ATTEMPTS {
                        self.closing = true;
                        break;
                    }
                }
                continue;
            }

            if shared.auth.is_enabled() && !self.authenticated {
                self.queue_payload(&json_error("Not authenticated", req_id.as_deref()).into_msgpack());
                continue;
            }

            if is_subscription_command(&cmd_name) {
                let sub = self.sub.get_or_insert_with(|| {
                    SubBridge::new(slot, self.generation, bridge.clone())
                });
                self.awaiting_sub = true;
                spawn_subscription_command(
                    slot, self.generation, cmd_name, decoded, req_id,
                    self.conn_id, self.peer_ip.clone(), shared, sub, bridge.clone(),
                );
                break;
            }

            if let Some(reply) = try_dispatch_sync(
                &cmd_name, &decoded, Some(payload), &self.ctx, req_id.as_deref(),
            ) {
                self.queue_payload(&reply.into_msgpack());
                continue;
            }

            self.in_flight += 1;
            spawn_async_command(
                slot, self.generation, decoded, payload.to_vec(),
                self.ctx.clone(), bridge.clone(), Arc::clone(&self.in_flight_sem), &shared.tokio_handle,
            );
        }

        self.flush_plain_fast(slot, worker_id, &mut pending_plain, mesh, shared, now);
        self.pending_plain = pending_plain;
        cursor
    }
}
