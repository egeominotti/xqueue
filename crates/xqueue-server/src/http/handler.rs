//! Master HTTP handler: CORS/CSRF pipeline, GET|HEAD health/readiness, per-IP rate limiting,
//! WebSocket upgrade gating, Prometheus metrics, auth, SSE routes, and REST dispatch.

use super::health::{handle_health, handle_prometheus, handle_ready};
use super::helpers::{
    apply_cors_headers, check_auth, cors_preflight_response, err_resp, parse_query_map, pct_decode,
};
use super::routes_dashboard::handle_dashboard_route;
use super::routes_jobs::handle_jobs_route;
use super::routes_queues::handle_queues_route;
use super::routes_resources::handle_resources_route;
use super::server::{HttpState, MAX_SSE_CONNECTIONS};
use super::sse_events::build_events_sse_response;
use super::ws::handle_ws_upgrade_request;
use crate::security::{is_http_settlement_route, resolve_client_ip};
use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::header;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;

/// Master HTTP dispatcher covering every bunqueue v2.10.2 REST, SSE & WebSocket endpoint.
pub(super) async fn http_master_handler(
    State(state): State<HttpState>,
    req: Request<Body>,
) -> Response {
    let connect_info = req.extensions().get::<ConnectInfo<SocketAddr>>().copied();
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path().to_string();
    let headers = req.headers().clone();
    let req_origin = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let host_hdr = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let sec_fetch_site = headers
        .get("sec-fetch-site")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let query = parse_query_map(&uri);

    // 1. CORS preflight (handles REST, SSE, and /ws paths uniformly)
    if method == Method::OPTIONS {
        return cors_preflight_response(&state.cors, req_origin.as_deref());
    }

    // 2. Browser cross-origin defense (CSRF / CSWSH + Sec-Fetch-Site)
    let is_ws_upgrade = path == "/ws" || path.starts_with("/ws/");
    if let Err(msg) = state.cors.check_browser_origin(
        method.as_str(),
        host_hdr.as_deref(),
        req_origin.as_deref(),
        sec_fetch_site.as_deref(),
        is_ws_upgrade,
    ) {
        return err_resp(StatusCode::FORBIDDEN, msg, &state.cors, req_origin.as_deref());
    }

    // 3. Unauthenticated health/liveness/readiness endpoints (GET & HEAD, no auth, no rate limit)
    let is_get_or_head = method == Method::GET || method == Method::HEAD;
    if path == "/health" && is_get_or_head {
        return handle_health(&state, method == Method::HEAD, req_origin.as_deref()).await;
    }
    if (path == "/healthz" || path == "/live") && is_get_or_head {
        let body = if method == Method::HEAD {
            Body::empty()
        } else {
            Body::from("OK")
        };
        let res = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/plain")
            .body(body)
            .unwrap();
        return apply_cors_headers(res, &state.cors, req_origin.as_deref());
    }
    if path == "/ready" && is_get_or_head {
        return handle_ready(&state, method == Method::HEAD, req_origin.as_deref()).await;
    }

    // 4. Per-IP Rate Limiting (authenticated settlement routes bypass)
    let peer_ip = connect_info
        .map(|ci| ci.0.ip().to_string())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let client_ip = resolve_client_ip(
        &peer_ip,
        headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()),
        headers.get("x-real-ip").and_then(|v| v.to_str().ok()),
        state.trust_proxy,
        state.trust_proxy_hops,
    );
    let auth_ok = check_auth(&headers, &state.auth).is_ok();
    let settlement_bypass = auth_ok && is_http_settlement_route(method.as_str(), &path);
    if !settlement_bypass && !state.rate_limiter.is_allowed(&client_ip) {
        return err_resp(
            StatusCode::TOO_MANY_REQUESTS,
            "Rate limit exceeded",
            &state.cors,
            req_origin.as_deref(),
        );
    }

    // 5. WebSocket upgrade (`/ws`, `/ws/queues/:queue`) — after CORS/Origin/rate-limit/auth
    if is_ws_upgrade {
        if !auth_ok {
            return err_resp(
                StatusCode::UNAUTHORIZED,
                "Unauthorized",
                &state.cors,
                req_origin.as_deref(),
            );
        }
        return handle_ws_upgrade_request(state, req, &path, req_origin.as_deref()).await;
    }

    // 6. Prometheus metrics (`/prometheus`) — optional METRICS_AUTH
    if path == "/prometheus" && method == Method::GET {
        return handle_prometheus(&state, auth_ok, req_origin.as_deref()).await;
    }

    // 7. Authentication for all remaining routes
    if !auth_ok {
        return err_resp(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            &state.cors,
            req_origin.as_deref(),
        );
    }

    // 8. SSE endpoints: `/events` and `/events/queues/:queue`
    if (path == "/events" || path.starts_with("/events/queues/")) && method == Method::GET {
        if state.counters.sse.load(Ordering::Relaxed) >= MAX_SSE_CONNECTIONS {
            return err_resp(
                StatusCode::SERVICE_UNAVAILABLE,
                "Too many SSE connections",
                &state.cors,
                req_origin.as_deref(),
            );
        }
        let queue_filter = match path.strip_prefix("/events/queues/") {
            Some(raw_q) => match pct_decode(raw_q) {
                Ok(q) => Some(q),
                Err(e) => {
                    return err_resp(
                        StatusCode::BAD_REQUEST,
                        e,
                        &state.cors,
                        req_origin.as_deref(),
                    );
                }
            },
            None => None,
        };
        let last_event_id = headers
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);
        return build_events_sse_response(state, queue_filter, last_event_id, req_origin.as_deref());
    }

    // 9. Segmented REST routing
    let segs: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    match segs.first().copied() {
        Some("dashboard") => {
            handle_dashboard_route(&state, &method, &query, &segs, req_origin.as_deref()).await
        }
        Some("queues") => {
            handle_queues_route(&state, &method, &uri, &query, &segs, req, req_origin.as_deref())
                .await
        }
        Some("jobs") => {
            handle_jobs_route(
                state,
                &method,
                &headers,
                &query,
                &segs,
                req,
                req_origin.as_deref(),
            )
            .await
        }
        _ => handle_resources_route(&state, &method, &segs, req, req_origin.as_deref()).await,
    }
}
