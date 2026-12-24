//! SSE stream builder for `GET /jobs/:id/stream` matching `jobStreamSse.ts` & `jobStreamSseCodec.ts`.

use super::helpers::{apply_cors_headers, err_resp};
use super::server::{HttpState, MAX_SSE_CONNECTIONS};
use crate::tcp_dispatch::ConnectionCounters;
use axum::http::StatusCode;
use axum::http::header::{self, HeaderName, HeaderValue};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::mpsc;
use xqueue_core::CompactJobId;

/// Classify sanitized error messages that map to `503 Service Unavailable` (`jobStreamSseCodec.ts:40-46`).
pub(super) fn is_service_unavailable_error(msg: &str) -> bool {
    if msg == "Internal server error" {
        return true;
    }
    let lower = msg.to_ascii_lowercase();
    lower.contains("unavailable")
        || lower.contains("overloaded")
        || lower.contains("shutting down")
        || lower.contains("shutdown")
        || lower.contains("aborted")
        || lower.contains("degraded")
}

/// Format `done` SSE event payload omitting null `result`/`error` and false `truncated`
/// (`jobStreamSseCodec.ts:28-36`).
fn build_done_payload(
    job_id: &str,
    state: String,
    result: Option<serde_json::Value>,
    error: Option<String>,
    truncated: bool,
) -> String {
    let mut m = serde_json::Map::new();
    m.insert("jobId".into(), serde_json::json!(job_id));
    m.insert("state".into(), serde_json::json!(state));
    if let Some(res) = result
        && !res.is_null() {
            m.insert("result".into(), res);
        }
    if let Some(err) = error {
        m.insert("error".into(), serde_json::json!(err));
    }
    if truncated {
        m.insert("truncated".into(), serde_json::json!(true));
    }
    serde_json::Value::Object(m).to_string()
}

struct SseSlotGuard(Arc<ConnectionCounters>);
impl Drop for SseSlotGuard {
    fn drop(&mut self) {
        self.0.sse.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(super) async fn build_job_stream_sse_response(
    state: HttpState,
    job_id: String,
    after_seq: u64,
    req_origin: Option<&str>,
) -> Response {
    if state.counters.sse.load(Ordering::Relaxed) >= MAX_SSE_CONNECTIONS {
        return err_resp(
            StatusCode::SERVICE_UNAVAILABLE,
            "Too many SSE connections",
            &state.cors,
            req_origin,
        );
    }
    state.counters.sse.fetch_add(1, Ordering::Relaxed);
    let guard = SseSlotGuard(Arc::clone(&state.counters));

    let jid = CompactJobId::from_str_smart(&job_id);
    let (snap, rx_opt) = match state.backend.subscribe_job_stream(&jid, after_seq).await {
        Ok(res) => res,
        Err(e) => {
            let msg = e.to_string();
            let status = if is_service_unavailable_error(&msg) {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::BAD_REQUEST
            };
            drop(guard);
            return err_resp(status, msg, &state.cors, req_origin);
        }
    };

    let (tx, rx) = mpsc::unbounded_channel::<Result<SseEvent, Infallible>>();

    tokio::spawn(async move {
        let _guard = guard;
        let mut last_seq = after_seq;
        for chunk in snap.chunks {
            if chunk.seq > last_seq {
                last_seq = chunk.seq;
                if let Ok(data) = serde_json::to_string(&chunk) {
                    let ev = SseEvent::default()
                        .id(chunk.seq.to_string())
                        .event(&chunk.event)
                        .data(data);
                    if tx.send(Ok(ev)).is_err() {
                        return;
                    }
                }
            }
        }
        if snap.closed || rx_opt.is_none() {
            let done = build_done_payload(
                &job_id,
                snap.state.unwrap_or_else(|| "unknown".into()),
                snap.result,
                snap.error,
                snap.truncated,
            );
            let _ = tx.send(Ok(SseEvent::default().event("done").data(done)));
            return;
        }
        if last_seq == after_seq {
            let _ = tx.send(Ok(SseEvent::default().comment("connected")));
        }

        let mut live_rx = rx_opt.expect("checked is_some above");
        loop {
            let msg = tokio::select! {
                _ = tx.closed() => break,
                res = live_rx.recv() => res,
            };
            match msg {
                Ok(xqueue_engine::streams::JobStreamMessage::Chunk { chunk, .. }) => {
                    if chunk.seq > last_seq {
                        last_seq = chunk.seq;
                        if let Ok(data) = serde_json::to_string(&chunk) {
                            let ev = SseEvent::default()
                                .id(chunk.seq.to_string())
                                .event(&chunk.event)
                                .data(data);
                            if tx.send(Ok(ev)).is_err() {
                                break;
                            }
                        }
                    }
                }
                Ok(xqueue_engine::streams::JobStreamMessage::End {
                    state,
                    result,
                    error,
                    truncated,
                    ..
                }) => {
                    let done = build_done_payload(&job_id, state, result, error, truncated);
                    let _ = tx.send(Ok(SseEvent::default().event("done").data(done)));
                    break;
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut r| async move {
        r.recv().await.map(|item| (item, r))
    });
    let sse = Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(30))
            .text("heartbeat"),
    );
    let mut res = sse.into_response();
    res.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-transform"),
    );
    res.headers_mut().insert(
        HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    apply_cors_headers(res, &state.cors, req_origin)
}
