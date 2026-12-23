//! SSE hub & stream builder for `/events` and `/events/queues/:queue`
//! matching `sseHandler.ts`, `sse/eventBuffer.ts`, and `ws/broadcastTimers.ts`.

use super::broadcast_snapshots::{
    build_health_snapshot, build_stats_snapshot, build_storage_snapshot, compact_sse_event_payload,
    ws_event_name_for,
};
use super::helpers::apply_cors_headers;
use super::server::HttpState;
use crate::tcp_dispatch::ConnectionCounters;
use axum::http::header::{self, HeaderName, HeaderValue};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use xqueue_engine::backend::BrokerBackend;

const SSE_EVENT_BUFFER_SIZE: usize = 1_000;
const SSE_RETRY_MS: u64 = 3_000;
const SSE_HEARTBEAT_SECS: u64 = 30;

#[derive(Debug, Clone)]
pub(super) struct BufferedSseEvent {
    pub(super) id: u64,
    pub(super) event: String,
    pub(super) data: String,
    pub(super) queue: String,
}

/// Shared SSE event ring buffer & live fanout enabling `Last-Event-ID` replay
/// for BOTH global `/events` and `/events/queues/:queue`.
/// Background event ingestion starts lazily on the first SSE client connection so
/// non-SSE workloads incur zero JSON serialization or broadcast channel overhead.
pub(super) struct SseHub {
    event_seq: AtomicU64,
    buffer: Mutex<VecDeque<BufferedSseEvent>>,
    tx: broadcast::Sender<BufferedSseEvent>,
    started: AtomicBool,
    backend: Arc<dyn BrokerBackend>,
    stop_rx: Mutex<Option<watch::Receiver<bool>>>,
}

impl SseHub {
    pub(super) fn start(
        backend: Arc<dyn BrokerBackend>,
        stop_rx: watch::Receiver<bool>,
    ) -> Arc<Self> {
        let (tx, _) = broadcast::channel(4_096);
        Arc::new(Self {
            event_seq: AtomicU64::new(0),
            buffer: Mutex::new(VecDeque::with_capacity(SSE_EVENT_BUFFER_SIZE)),
            tx,
            started: AtomicBool::new(false),
            backend,
            stop_rx: Mutex::new(Some(stop_rx)),
        })
    }

    fn ensure_started(self: &Arc<Self>) {
        if self.started.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(mut stop_rx) = self.stop_rx.lock().take() else {
            return;
        };
        let hub_bg = Arc::clone(self);
        // Subscribe synchronously BEFORE spawning so the first SSE client never misses an event!
        let mut ev_rx = self.backend.events().subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    res = ev_rx.recv() => match res {
                        Ok(ev) => {
                            let id = hub_bg.event_seq.fetch_add(1, Ordering::Relaxed) + 1;
                            let event = ws_event_name_for(&ev.event_type);
                            let data = compact_sse_event_payload(&ev).to_string();
                            let item = BufferedSseEvent {
                                id,
                                event,
                                data,
                                queue: ev.queue,
                            };
                            {
                                let mut buf = hub_bg.buffer.lock();
                                if buf.len() >= SSE_EVENT_BUFFER_SIZE {
                                    buf.pop_front();
                                }
                                buf.push_back(item.clone());
                            }
                            let _ = hub_bg.tx.send(item);
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        });
    }

    pub(super) fn subscribe(self: &Arc<Self>) -> broadcast::Receiver<BufferedSseEvent> {
        self.ensure_started();
        self.tx.subscribe()
    }

    pub(super) fn next_system_id(&self) -> u64 {
        self.event_seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub(super) fn replay_since(
        &self,
        last_id: u64,
        queue_filter: Option<&str>,
    ) -> Vec<BufferedSseEvent> {
        let buf = self.buffer.lock();
        buf.iter()
            .filter(|e| e.id > last_id)
            .filter(|e| match queue_filter {
                Some(q) => e.queue == q,
                None => true,
            })
            .cloned()
            .collect()
    }
}

pub(super) fn build_events_sse_response(
    state: HttpState,
    queue_filter: Option<String>,
    last_event_id: Option<String>,
    req_origin: Option<&str>,
) -> Response {
    state.counters.sse.fetch_add(1, Ordering::Relaxed);
    let counters = Arc::clone(&state.counters);
    let client_id = xqueue_core::generate_uuid_v7_string();
    let (tx, rx) = mpsc::unbounded_channel::<Result<SseEvent, Infallible>>();

    // Subscribe BEFORE reading replay buffer so no events are lost across the handoff.
    let mut live_rx = state.sse_hub.subscribe();
    let numeric_resume = last_event_id
        .as_deref()
        .map(str::trim)
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0);
    let replay_buffered = numeric_resume
        .map(|id| state.sse_hub.replay_since(id, queue_filter.as_deref()))
        .unwrap_or_default();

    // Fallback replay if a client supplies an EventsManager `{ts}-{seq}` Last-Event-ID on a queue
    let replay_legacy = match (&numeric_resume, &queue_filter, &last_event_id) {
        (None, Some(q), Some(lid)) if lid.contains('-') => {
            state.backend.events().get_events_since(q, lid)
        }
        _ => Vec::new(),
    };

    let state_bg = state.clone();
    tokio::spawn(async move {
        struct DropGuard(Arc<ConnectionCounters>);
        impl Drop for DropGuard {
            fn drop(&mut self) {
                self.0.sse.fetch_sub(1, Ordering::Relaxed);
            }
        }
        let _guard = DropGuard(counters);

        // Initial frame: `retry: 3000\ndata: {"connected":true,"clientId":"<uuid>"}\n\n`
        let init_data = format!(r#"{{"connected":true,"clientId":"{client_id}"}}"#);
        let init_ev = SseEvent::default()
            .retry(Duration::from_millis(SSE_RETRY_MS))
            .data(init_data);
        if tx.send(Ok(init_ev)).is_err() {
            return;
        }

        let mut last_sent_id = numeric_resume.unwrap_or(0);
        for item in replay_buffered {
            last_sent_id = last_sent_id.max(item.id);
            let sse_ev = SseEvent::default()
                .id(item.id.to_string())
                .event(item.event)
                .data(item.data);
            if tx.send(Ok(sse_ev)).is_err() {
                return;
            }
        }
        for ev in replay_legacy {
            let mut sse_ev = SseEvent::default()
                .event(ws_event_name_for(&ev.event_type))
                .data(compact_sse_event_payload(&ev).to_string());
            if let Some(eid) = ev.event_id {
                sse_ev = sse_ev.id(eid);
            }
            if tx.send(Ok(sse_ev)).is_err() {
                return;
            }
        }

        let mut stats_tick = tokio::time::interval(Duration::from_secs(5));
        let mut health_tick = tokio::time::interval(Duration::from_secs(10));
        let mut storage_tick = tokio::time::interval(Duration::from_secs(30));
        stats_tick.tick().await;
        health_tick.tick().await;
        storage_tick.tick().await;

        loop {
            tokio::select! {
                res = live_rx.recv() => match res {
                    Ok(item) => {
                        if item.id <= last_sent_id {
                            continue;
                        }
                        if let Some(ref q) = queue_filter {
                            if &item.queue != q {
                                continue;
                            }
                        }
                        last_sent_id = item.id;
                        let sse_ev = SseEvent::default()
                            .id(item.id.to_string())
                            .event(item.event)
                            .data(item.data);
                        if tx.send(Ok(sse_ev)).is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = stats_tick.tick() => {
                    if let Some(snap) = build_stats_snapshot(state_bg.backend.as_ref()).await {
                        let id = state_bg.sse_hub.next_system_id();
                        let ev = SseEvent::default()
                            .id(id.to_string())
                            .event("stats:snapshot")
                            .data(snap.to_string());
                        if tx.send(Ok(ev)).is_err() {
                            break;
                        }
                    }
                },
                _ = health_tick.tick() => {
                    let snap = build_health_snapshot(&state_bg, "sse").await;
                    let id = state_bg.sse_hub.next_system_id();
                    let ev = SseEvent::default()
                        .id(id.to_string())
                        .event("health:status")
                        .data(snap.to_string());
                    if tx.send(Ok(ev)).is_err() {
                        break;
                    }
                },
                _ = storage_tick.tick() => {
                    let snap = build_storage_snapshot(state_bg.backend.as_ref()).await;
                    let id = state_bg.sse_hub.next_system_id();
                    let ev = SseEvent::default()
                        .id(id.to_string())
                        .event("storage:status")
                        .data(snap.to_string());
                    if tx.send(Ok(ev)).is_err() {
                        break;
                    }
                },
            }
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut r| async move {
        r.recv().await.map(|item| (item, r))
    });
    let sse = Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(SSE_HEARTBEAT_SECS))
            .text("heartbeat"),
    );
    let mut res = sse.into_response();
    res.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
    res.headers_mut().insert(
        HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    apply_cors_headers(res, &state.cors, req_origin)
}
