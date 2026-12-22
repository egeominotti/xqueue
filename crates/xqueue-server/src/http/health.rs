//! Unauthenticated health/liveness/readiness (`GET|HEAD`) and Prometheus metrics handlers.

use super::helpers::{apply_cors_headers, client_storage_status, err_resp, json_resp};
use super::server::HttpState;
use crate::config::BUNQUEUE_COMPAT_VERSION;
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::Response;
use std::sync::atomic::Ordering;
use xqueue_core::now_ms;
use xqueue_engine::prometheus::process_rss_bytes;

pub(super) async fn handle_health(
    state: &HttpState,
    is_head: bool,
    req_origin: Option<&str>,
) -> Response {
    let stats = state.backend.stats().await.unwrap_or_default();
    let storage = state.backend.storage_status().await.unwrap_or_default();
    let is_healthy = !storage.disk_full && storage.error.is_none();
    let status = if is_healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    if is_head {
        let res = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::empty())
            .unwrap();
        return apply_cors_headers(res, &state.cors, req_origin);
    }
    let rss_mb = (process_rss_bytes() as f64 / 1024.0 / 1024.0).round() as u64;
    let uptime_s = now_ms().saturating_sub(state.started_at_ms).max(0) / 1000;
    let mut body = serde_json::json!({
        "ok": is_healthy,
        "status": if is_healthy { "healthy" } else { "degraded" },
        "uptime": uptime_s,
        "version": BUNQUEUE_COMPAT_VERSION,
        "queues": {
            "waiting": stats.waiting,
            "active": stats.active,
            "delayed": stats.delayed,
            "completed": stats.completed,
            "dlq": stats.dlq,
        },
        "connections": {
            "tcp": state.counters.tcp.load(Ordering::Relaxed),
            "ws": state.counters.ws.load(Ordering::Relaxed),
            "sse": state.counters.sse.load(Ordering::Relaxed),
        },
        "memory": { "heapUsed": rss_mb, "heapTotal": rss_mb, "rss": rss_mb },
    });
    if !is_healthy {
        let safe_storage = client_storage_status(&storage);
        if let Some(m) = body.as_object_mut() {
            m.insert(
                "storage".into(),
                serde_json::to_value(&safe_storage).unwrap_or_default(),
            );
        }
    }
    json_resp(body, status, &state.cors, req_origin)
}

pub(super) async fn handle_ready(
    state: &HttpState,
    is_head: bool,
    req_origin: Option<&str>,
) -> Response {
    let storage = state.backend.storage_status().await.unwrap_or_default();
    let degraded = storage.disk_full || storage.error.is_some();
    let draining = state.draining.load(Ordering::Acquire);
    let ready = !draining && !degraded;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    if is_head {
        let res = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::empty())
            .unwrap();
        return apply_cors_headers(res, &state.cors, req_origin);
    }
    let mut body = serde_json::json!({ "ok": ready, "ready": ready });
    if let Some(m) = body.as_object_mut() {
        if draining {
            m.insert("draining".into(), serde_json::json!(true));
        }
        if degraded {
            let safe_storage = client_storage_status(&storage);
            m.insert(
                "storage".into(),
                serde_json::json!({
                    "diskFull": safe_storage.disk_full,
                    "error": safe_storage.error,
                    "since": safe_storage.since,
                }),
            );
        }
    }
    json_resp(body, status, &state.cors, req_origin)
}

pub(super) async fn handle_prometheus(
    state: &HttpState,
    auth_ok: bool,
    req_origin: Option<&str>,
) -> Response {
    if state.require_auth_for_metrics {
        if !state.auth.is_enabled() {
            return err_resp(
                StatusCode::SERVICE_UNAVAILABLE,
                "Metrics authentication is enabled but no tokens are configured",
                &state.cors,
                req_origin,
            );
        }
        if !auth_ok {
            return err_resp(
                StatusCode::UNAUTHORIZED,
                "Unauthorized",
                &state.cors,
                req_origin,
            );
        }
    }
    let backup = state.backup_metrics.lock().clone();
    match state
        .backend
        .prometheus_metrics(
            state.counters.tcp.load(Ordering::Relaxed),
            state.counters.ws.load(Ordering::Relaxed),
            state.counters.sse.load(Ordering::Relaxed),
            &backup,
        )
        .await
    {
        Ok(text) => {
            let res = Response::builder()
                .status(StatusCode::OK)
                .header(
                    header::CONTENT_TYPE,
                    "text/plain; version=0.0.4; charset=utf-8",
                )
                .body(Body::from(text))
                .unwrap();
            apply_cors_headers(res, &state.cors, req_origin)
        }
        Err(_) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal server error",
            &state.cors,
            req_origin,
        ),
    }
}
