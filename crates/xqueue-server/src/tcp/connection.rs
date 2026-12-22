//! Per-connection Protocol v3 frame loop, auth gate, rate limiter, and pipelined dispatch.

use super::sub_events::{handle_subscribe_events, handle_unsubscribe_events};
use super::sub_relay::{handle_relay_subscribe, handle_relay_unsubscribe};
use super::sub_stream::{handle_subscribe_job_stream, handle_unsubscribe_job_stream};
use super::writer::{BoundedFrameWriter, ConnSubscriptions};
use crate::security::{AuthValidator, ProtocolRateLimiter, is_settlement_command};
use crate::tcp_dispatch::{
    ConnectionCounters, DispatchContext, dispatch_command, error_reply, json_error, json_ok,
    map_get,
};
use bytes::BytesMut;
use parking_lot::Mutex;
use rmpv::Value;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, mpsc, watch};
use xqueue_core::codec::decode_wire_value;
use xqueue_core::{MAX_FRAME_SIZE, PRE_AUTH_MAX_FRAME_SIZE};
use xqueue_engine::backend::{BrokerBackend, PrometheusBackupMetrics};

const MAX_IN_FLIGHT_PER_CONN: usize = 50;
const MAX_FAILED_AUTH_ATTEMPTS: u32 = 5;
const MAX_REQ_ID_LENGTH: usize = 256;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_connection<S>(
    stream: S,
    peer_ip: String,
    _conn_permit: tokio::sync::OwnedSemaphorePermit,
    backend: Arc<dyn BrokerBackend>,
    counters: Arc<ConnectionCounters>,
    draining: Arc<AtomicBool>,
    backup_metrics: Arc<Mutex<PrometheusBackupMetrics>>,
    auth: Arc<AuthValidator>,
    rate_limiter: Arc<ProtocolRateLimiter>,
    auth_timeout_ms: u64,
    mut stop_rx: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
    let client_id = format!("tcp-{conn_id}");
    counters.tcp.fetch_add(1, Ordering::Relaxed);

    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::unbounded_channel::<BytesMut>();
    let queued_bytes = Arc::new(AtomicUsize::new(0));
    let overflowed = Arc::new(AtomicBool::new(false));
    let frame_writer = BoundedFrameWriter {
        tx,
        queued_bytes: Arc::clone(&queued_bytes),
        overflowed: Arc::clone(&overflowed),
    };

    // Dedicated writer task coalescing queued frames with `write_all` + `flush`
    let qb_w = Arc::clone(&queued_bytes);
    let writer_task = tokio::spawn(async move {
        while let Some(first) = rx.recv().await {
            let mut batch = first;
            let mut written = batch.len();
            while let Ok(next) = rx.try_recv() {
                written += next.len();
                batch.extend_from_slice(&next);
                if batch.len() >= 256 * 1024 {
                    break;
                }
            }
            if writer.write_all(&batch).await.is_err() {
                qb_w.fetch_sub(written, Ordering::AcqRel);
                break;
            }
            let _ = writer.flush().await;
            qb_w.fetch_sub(written, Ordering::AcqRel);
        }
    });

    let authenticated = Arc::new(AtomicBool::new(!auth.is_enabled()));
    let failed_auth = Arc::new(AtomicUsize::new(0));
    let in_flight = Arc::new(Semaphore::new(MAX_IN_FLIGHT_PER_CONN));
    let subs = Arc::new(Mutex::new(ConnSubscriptions::default()));
    let ctx = DispatchContext {
        backend: Arc::clone(&backend),
        client_id: Some(client_id.clone()),
        counters: Arc::clone(&counters),
        draining: Arc::clone(&draining),
        backup_metrics,
    };

    let auth_deadline = tokio::time::Instant::now() + Duration::from_millis(auth_timeout_ms);
    let preauth_rl_key = format!("preauth:{peer_ip}");
    let mut len_buf = [0u8; 4];

    loop {
        if overflowed.load(Ordering::Acquire) {
            break;
        }
        let is_auth = authenticated.load(Ordering::Acquire);
        let read_res = if !is_auth {
            tokio::select! {
                _ = stop_rx.changed() => break,
                _ = tokio::time::sleep_until(auth_deadline) => {
                    let _ = frame_writer.send_payload(&json_error("Authentication timeout", None).into_msgpack());
                    break;
                }
                r = reader.read_exact(&mut len_buf) => r,
            }
        } else {
            tokio::select! {
                _ = stop_rx.changed() => break,
                r = reader.read_exact(&mut len_buf) => r,
            }
        };

        if read_res.is_err() {
            break;
        }
        let frame_len = u32::from_be_bytes(len_buf) as usize;
        let max_allowed = if is_auth {
            MAX_FRAME_SIZE
        } else {
            PRE_AUTH_MAX_FRAME_SIZE
        };
        if frame_len == 0 || frame_len > max_allowed {
            let _ = frame_writer.send_payload(
                &json_error(
                    format!("Frame size {frame_len} exceeds limit {max_allowed}"),
                    None,
                )
                .into_msgpack(),
            );
            break;
        }

        let mut payload = vec![0u8; frame_len];
        if reader.read_exact(&mut payload).await.is_err() {
            break;
        }

        let rl_key = if is_auth {
            client_id.as_str()
        } else {
            preauth_rl_key.as_str()
        };

        let decoded = match decode_wire_value(&payload) {
            Ok(Value::Map(entries)) => entries,
            Ok(_) => {
                let msg = if !rate_limiter.is_allowed(rl_key) {
                    json_error("Rate limit exceeded", None)
                } else {
                    json_error("Command frame must be a map", None)
                };
                let _ = frame_writer.send_payload(&msg.into_msgpack());
                continue;
            }
            Err(e) => {
                let msg = if !rate_limiter.is_allowed(rl_key) {
                    json_error("Rate limit exceeded", None)
                } else {
                    error_reply(e, None)
                };
                let _ = frame_writer.send_payload(&msg.into_msgpack());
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

        // 1. Rate-limit BEFORE Auth and command dispatch:
        //    unauthenticated frames (including Auth) key by `preauth:{peer_ip}`;
        //    authenticated frames key by `client_id` (settlement commands exempt).
        let is_exempt = is_auth && is_settlement_command(&cmd_name);
        if !is_exempt && !rate_limiter.is_allowed(rl_key) {
            let _ = frame_writer.send_payload(
                &json_error("Rate limit exceeded", req_id.as_deref()).into_msgpack(),
            );
            continue;
        }

        // 2. Handle `Auth` command inline before spawning pipelined tasks!
        if cmd_name == "Auth" {
            let token = map_get(&decoded, "token")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if auth.verify(token) {
                authenticated.store(true, Ordering::Release);
                failed_auth.store(0, Ordering::Relaxed);
                let _ = frame_writer.send_payload(&json_ok(req_id.as_deref()).into_msgpack());
            } else {
                let fails = failed_auth.fetch_add(1, Ordering::Relaxed) + 1;
                let _ = frame_writer.send_payload(
                    &json_error("Invalid token", req_id.as_deref()).into_msgpack(),
                );
                if fails as u32 >= MAX_FAILED_AUTH_ATTEMPTS {
                    break;
                }
            }
            continue;
        }

        // 3. Enforce authentication (match bunqueue: all non-Auth commands require auth when AUTH_TOKENS configured!)
        if auth.is_enabled() && !authenticated.load(Ordering::Acquire) {
            let _ = frame_writer.send_payload(
                &json_error("Not authenticated", req_id.as_deref()).into_msgpack(),
            );
            continue;
        }

        // 4. Handle the 6 transport subscription commands inline so ACK is ALWAYS queued strictly
        //    BEFORE any replayed or live unsolicited frames!
        if is_subscription_command(&cmd_name) {
            handle_subscription_command(
                &cmd_name,
                &decoded,
                req_id.as_deref(),
                conn_id,
                &peer_ip,
                &backend,
                &subs,
                &frame_writer,
            )
            .await;
            continue;
        }

        // 5. Pipelined execution bounded by `Semaphore(50)`
        let Ok(cmd_permit) = in_flight.clone().acquire_owned().await else {
            break;
        };
        let ctx_c = ctx.clone();
        let fw_c = frame_writer.clone();
        tokio::spawn(async move {
            let _p = cmd_permit;
            let reply = dispatch_command(&decoded, Some(&payload), &ctx_c).await;
            let _ = fw_c.send_payload(&reply.into_msgpack());
        });
    }

    // Connection teardown: cancel all live subscriptions, release active client jobs, clean relay tracking
    subs.lock().abort_all();
    backend.relay().unregister_connection(None, None, conn_id);
    let _ = backend.release_client_jobs(&client_id).await;
    drop(frame_writer);
    let _ = tokio::time::timeout(Duration::from_millis(200), writer_task).await;
    counters.tcp.fetch_sub(1, Ordering::Relaxed);
}

fn is_subscription_command(cmd: &str) -> bool {
    matches!(
        cmd,
        "SubscribeEvents"
            | "UnsubscribeEvents"
            | "SubscribeJobStream"
            | "UnsubscribeJobStream"
            | "RelaySubscribe"
            | "RelayUnsubscribe"
    )
}

#[allow(clippy::too_many_arguments)]
async fn handle_subscription_command(
    cmd_name: &str,
    entries: &[(Value, Value)],
    req_id: Option<&str>,
    conn_id: u64,
    peer_ip: &str,
    backend: &Arc<dyn BrokerBackend>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    match cmd_name {
        "UnsubscribeEvents" => handle_unsubscribe_events(req_id, subs, fw),
        "SubscribeEvents" => handle_subscribe_events(entries, req_id, backend, subs, fw),
        "UnsubscribeJobStream" => handle_unsubscribe_job_stream(entries, req_id, subs, fw),
        "SubscribeJobStream" => {
            handle_subscribe_job_stream(entries, req_id, backend, subs, fw).await;
        }
        "RelayUnsubscribe" => {
            handle_relay_unsubscribe(entries, req_id, conn_id, backend, subs, fw);
        }
        "RelaySubscribe" => {
            handle_relay_subscribe(entries, req_id, conn_id, peer_ip, backend, subs, fw).await;
        }
        _ => {}
    }
}
