//! WebSocket upgrade & bidirectional command/event handler for `/ws` and `/ws/queues/:queue`
//! matching `wsHandler.ts`, `ws/subscriptions.ts`, and `ws/broadcastTimers.ts`.

use super::broadcast_snapshots::{
    build_health_snapshot, build_queue_counts_payload, build_stats_snapshot,
    build_storage_snapshot, compact_ws_event_data, ws_event_name_for,
};
use super::helpers::{apply_cors_headers, dispatch_ctx, err_resp, pct_decode};
use super::server::{HttpState, MAX_WS_CONNECTIONS};
use super::ws_subs::{handle_ws_subscribe, handle_ws_unsubscribe, matches_ws_subscription};
use crate::security::is_ws_settlement_command;
use crate::tcp_dispatch::{dispatch_command, json_command_to_entries};
use axum::body::Body;
use axum::extract::FromRequestParts;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::http::{Request, StatusCode};
use axum::response::Response;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::mpsc;
use xqueue_core::now_ms;

const MAX_REQ_ID_LENGTH: usize = 256;

/// Upgrade an already-CORS/Origin/rate-limit/auth-verified request to WebSocket.
pub(super) async fn handle_ws_upgrade_request(
    state: HttpState,
    req: Request<Body>,
    path: &str,
    req_origin: Option<&str>,
) -> Response {
    if state.counters.ws.load(Ordering::Relaxed) >= MAX_WS_CONNECTIONS {
        return err_resp(
            StatusCode::SERVICE_UNAVAILABLE,
            "Too many WebSocket connections",
            &state.cors,
            req_origin,
        );
    }
    let queue_filter = match path.strip_prefix("/ws/queues/") {
        Some(raw_q) => match pct_decode(raw_q) {
            Ok(q) => Some(q),
            Err(e) => return err_resp(StatusCode::BAD_REQUEST, e, &state.cors, req_origin),
        },
        None => None,
    };

    let (mut parts, _body) = req.into_parts();
    match WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
        Ok(ws) => {
            let ev_rx = state.backend.events().subscribe();
            ws.on_upgrade(move |s| handle_ws_connection(s, state, queue_filter, ev_rx))
        }
        Err(_) => {
            let res = Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("WebSocket upgrade failed"))
                .unwrap();
            apply_cors_headers(res, &state.cors, req_origin)
        }
    }
}

fn ws_err(error: &str, req_id: Option<&str>) -> String {
    let mut obj = serde_json::json!({ "ok": false, "error": error });
    if let (Some(rid), Some(m)) = (req_id, obj.as_object_mut()) {
        m.insert("reqId".into(), serde_json::json!(rid));
    }
    obj.to_string()
}

fn is_subscribed(subs: &Mutex<Option<HashSet<String>>>, event: &str) -> bool {
    subs.lock().as_ref().is_some_and(|set| matches_ws_subscription(event, set))
}

async fn handle_ws_connection(
    socket: WebSocket,
    state: HttpState,
    queue_filter: Option<String>,
    mut ev_rx: tokio::sync::broadcast::Receiver<xqueue_core::JobEvent>,
) {
    state.counters.ws.fetch_add(1, Ordering::Relaxed);
    let client_id = format!("ws-{}", xqueue_core::generate_uuid_v7_string());
    let subscriptions: Arc<Mutex<Option<HashSet<String>>>> = Arc::new(Mutex::new(None));
    let dirty_queues: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));

    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<WsMessage>();

    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    // Forward matching queue events (legacy raw JobEvent vs subscribed { event, ts, data })
    let out_ev = out_tx.clone();
    let qf_ev = queue_filter.clone();
    let subs_ev = Arc::clone(&subscriptions);
    let dirty_ev = Arc::clone(&dirty_queues);
    let ev_task = tokio::spawn(async move {
        loop {
            match ev_rx.recv().await {
                Ok(ev) => {
                    if let Some(ref q) = qf_ev {
                        if &ev.queue != q {
                            continue;
                        }
                    }
                    let frame = {
                        let guard = subs_ev.lock();
                        match guard.as_ref() {
                            None => serde_json::to_string(&ev).ok(),
                            Some(set) => {
                                if matches_ws_subscription("queue:counts", set) {
                                    dirty_ev.lock().insert(ev.queue.clone());
                                }
                                let dash_event = ws_event_name_for(&ev.event_type);
                                if matches_ws_subscription(&dash_event, set) {
                                    Some(
                                        serde_json::json!({
                                            "event": dash_event,
                                            "ts": ev.timestamp,
                                            "data": compact_ws_event_data(&ev),
                                        })
                                        .to_string(),
                                    )
                                } else {
                                    None
                                }
                            }
                        }
                    };
                    if let Some(txt) = frame {
                        if out_ev.send(WsMessage::Text(txt.into())).is_err() {
                            break;
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    // Subscription-gated periodic broadcasts + coalesced queue:counts (`ws/broadcastTimers.ts`)
    let out_bc = out_tx.clone();
    let state_bc = state.clone();
    let subs_bc = Arc::clone(&subscriptions);
    let dirty_bc = Arc::clone(&dirty_queues);
    let bc_task = tokio::spawn(async move {
        let mut counts_tick = tokio::time::interval(Duration::from_millis(100));
        let mut stats_tick = tokio::time::interval(Duration::from_secs(5));
        let mut health_tick = tokio::time::interval(Duration::from_secs(10));
        let mut storage_tick = tokio::time::interval(Duration::from_secs(30));
        counts_tick.tick().await;
        stats_tick.tick().await;
        health_tick.tick().await;
        storage_tick.tick().await;
        loop {
            tokio::select! {
                _ = counts_tick.tick() => {
                    let queues: Vec<String> = {
                        let mut d = dirty_bc.lock();
                        if d.is_empty() { continue; }
                        d.drain().collect()
                    };
                    if !is_subscribed(&subs_bc, "queue:counts") {
                        continue;
                    }
                    for q in queues {
                        if let Some(data) = build_queue_counts_payload(state_bc.backend.as_ref(), &q).await {
                            let msg = serde_json::json!({ "event": "queue:counts", "ts": now_ms(), "data": data });
                            if out_bc.send(WsMessage::Text(msg.to_string().into())).is_err() {
                                return;
                            }
                        }
                    }
                }
                _ = stats_tick.tick() => {
                    if !is_subscribed(&subs_bc, "stats:snapshot") { continue; }
                    if let Some(data) = build_stats_snapshot(state_bc.backend.as_ref()).await {
                        let msg = serde_json::json!({ "event": "stats:snapshot", "ts": now_ms(), "data": data });
                        if out_bc.send(WsMessage::Text(msg.to_string().into())).is_err() { return; }
                    }
                }
                _ = health_tick.tick() => {
                    if !is_subscribed(&subs_bc, "health:status") { continue; }
                    let data = build_health_snapshot(&state_bc, "ws").await;
                    let msg = serde_json::json!({ "event": "health:status", "ts": now_ms(), "data": data });
                    if out_bc.send(WsMessage::Text(msg.to_string().into())).is_err() { return; }
                }
                _ = storage_tick.tick() => {
                    if !is_subscribed(&subs_bc, "storage:status") { continue; }
                    let data = build_storage_snapshot(state_bc.backend.as_ref()).await;
                    let msg = serde_json::json!({ "event": "storage:status", "ts": now_ms(), "data": data });
                    if out_bc.send(WsMessage::Text(msg.to_string().into())).is_err() { return; }
                }
            }
        }
    });

    let ctx = dispatch_ctx(&state, Some(client_id.clone()));
    while let Some(Ok(msg)) = ws_rx.next().await {
        match msg {
            WsMessage::Text(txt) => {
                process_ws_text_frame(&txt, &client_id, &state, &ctx, &subscriptions, &out_tx)
                    .await;
            }
            WsMessage::Binary(bin) => {
                let txt = String::from_utf8_lossy(&bin);
                process_ws_text_frame(&txt, &client_id, &state, &ctx, &subscriptions, &out_tx)
                    .await;
            }
            WsMessage::Ping(p) => {
                let _ = out_tx.send(WsMessage::Pong(p));
            }
            WsMessage::Close(_) => break,
            _ => {}
        }
    }

    ev_task.abort();
    bc_task.abort();
    state.rate_limiter.remove_client(&client_id);
    let _ = state.backend.release_client_jobs(&client_id).await;
    drop(out_tx);
    let _ = tokio::time::timeout(Duration::from_millis(200), writer).await;
    state.counters.ws.fetch_sub(1, Ordering::Relaxed);
}

async fn process_ws_text_frame(
    txt: &str,
    client_id: &str,
    state: &HttpState,
    ctx: &crate::tcp_dispatch::DispatchContext,
    subscriptions: &Mutex<Option<HashSet<String>>>,
    out_tx: &mpsc::UnboundedSender<WsMessage>,
) {
    let val = match serde_json::from_str::<serde_json::Value>(txt) {
        Ok(v) => v,
        Err(_) => {
            if !state.rate_limiter.is_allowed(client_id) {
                let _ = out_tx.send(WsMessage::Text(ws_err("Rate limit exceeded", None).into()));
            } else {
                let _ = out_tx.send(WsMessage::Text(ws_err("Invalid JSON", None).into()));
            }
            return;
        }
    };
    let Some(obj) = val.as_object() else {
        if !state.rate_limiter.is_allowed(client_id) {
            let _ = out_tx.send(WsMessage::Text(ws_err("Rate limit exceeded", None).into()));
        } else {
            let _ = out_tx.send(WsMessage::Text(ws_err("Invalid command", None).into()));
        }
        return;
    };
    let req_id = obj
        .get("reqId")
        .and_then(|v| v.as_str())
        .filter(|s| s.len() <= MAX_REQ_ID_LENGTH);
    let cmd_name = obj.get("cmd").and_then(|v| v.as_str()).unwrap_or("");
    if !is_ws_settlement_command(cmd_name) && !state.rate_limiter.is_allowed(client_id) {
        let _ = out_tx.send(WsMessage::Text(
            ws_err("Rate limit exceeded", req_id).into(),
        ));
        return;
    }
    if cmd_name == "Subscribe" {
        let reply = handle_ws_subscribe(&mut subscriptions.lock(), &val, req_id);
        let _ = out_tx.send(WsMessage::Text(reply.to_string().into()));
        return;
    }
    if cmd_name == "Unsubscribe" {
        let reply = handle_ws_unsubscribe(&mut subscriptions.lock(), &val, req_id);
        let _ = out_tx.send(WsMessage::Text(reply.to_string().into()));
        return;
    }
    if cmd_name.is_empty() {
        let _ = out_tx.send(WsMessage::Text(ws_err("Invalid command", req_id).into()));
        return;
    }
    if let Some(entries) = json_command_to_entries(&val) {
        let reply = dispatch_command(&entries, None, ctx).await.into_json();
        let _ = out_tx.send(WsMessage::Text(reply.to_string().into()));
    } else {
        let _ = out_tx.send(WsMessage::Text(ws_err("Invalid command", req_id).into()));
    }
}
