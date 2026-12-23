//! Master HTTP handler: CORS/CSRF pipeline, GET|HEAD health/readiness, per-IP rate limiting,
//! WebSocket upgrade gating, Prometheus metrics, auth, SSE routes, and REST dispatch.

use super::health::{handle_health, handle_prometheus, handle_ready};
use super::helpers::{
    apply_cors_headers, check_auth, cors_preflight_response, err_resp, parse_query_map, pct_decode,
};
use super::fast_push::handle_post_queue_job;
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
use std::borrow::Cow;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::Ordering;

/// Master HTTP dispatcher covering every xqueue REST, SSE & WebSocket endpoint.
pub(super) async fn http_master_handler(
    State(state): State<HttpState>,
    req: Request<Body>,
) -> Response {
    let connect_info = req.extensions().get::<ConnectInfo<SocketAddr>>().copied();
    let req_origin = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);

    // 1. CORS preflight (handles REST, SSE, and /ws paths uniformly)
    if *req.method() == Method::OPTIONS {
        return cors_preflight_response(&state.cors, req_origin.as_deref());
    }

    // 2. Browser cross-origin defense (CSRF / CSWSH + Sec-Fetch-Site)
    let path_ref = req.uri().path();
    let is_ws_upgrade = path_ref == "/ws" || path_ref.starts_with("/ws/");
    if let Err(msg) = state.cors.check_browser_origin(
        req.method().as_str(),
        req.headers().get(header::HOST).and_then(|v| v.to_str().ok()),
        req_origin.as_deref(),
        req.headers().get("sec-fetch-site").and_then(|v| v.to_str().ok()),
        is_ws_upgrade,
    ) {
        return err_resp(StatusCode::FORBIDDEN, msg, &state.cors, req_origin.as_deref());
    }

    // 3. Unauthenticated health/liveness/readiness endpoints (GET & HEAD, no auth, no rate limit)
    let is_get_or_head = *req.method() == Method::GET || *req.method() == Method::HEAD;
    if path_ref == "/health" && is_get_or_head {
        return handle_health(&state, *req.method() == Method::HEAD, req_origin.as_deref()).await;
    }
    if (path_ref == "/healthz" || path_ref == "/live") && is_get_or_head {
        let body = if *req.method() == Method::HEAD {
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
    if path_ref == "/ready" && is_get_or_head {
        return handle_ready(&state, *req.method() == Method::HEAD, req_origin.as_deref()).await;
    }

    // 4. Per-IP Rate Limiting (authenticated settlement routes bypass)
    let peer_ip: Cow<'static, str> = match connect_info.map(|ci| ci.0.ip()) {
        None | Some(IpAddr::V4(Ipv4Addr::LOCALHOST)) => Cow::Borrowed("127.0.0.1"),
        Some(IpAddr::V6(Ipv6Addr::LOCALHOST)) => Cow::Borrowed("::1"),
        Some(ip) => Cow::Owned(ip.to_string()),
    };
    let client_ip: Cow<'static, str> = if !state.trust_proxy {
        peer_ip
    } else {
        Cow::Owned(resolve_client_ip(
            &peer_ip,
            req.headers().get("x-forwarded-for").and_then(|v| v.to_str().ok()),
            req.headers().get("x-real-ip").and_then(|v| v.to_str().ok()),
            state.trust_proxy,
            state.trust_proxy_hops,
        ))
    };
    let auth_ok = check_auth(req.headers(), &state.auth).is_ok();
    let settlement_bypass = auth_ok && is_http_settlement_route(req.method().as_str(), path_ref);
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
        let path = path_ref.to_string();
        return handle_ws_upgrade_request(state, req, &path, req_origin.as_deref()).await;
    }

    // 6. Prometheus metrics (`/prometheus`) — optional METRICS_AUTH
    if path_ref == "/prometheus" && *req.method() == Method::GET {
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

    // 8. Zero-clone fast route for `POST /queues/:queue/jobs` (skips HeaderMap/Uri/query/segs allocs)
    if *req.method() == Method::POST
        && let Some(rest) = path_ref.strip_prefix("/queues/")
        && let Some(raw_q) = rest.strip_suffix("/jobs")
        && !raw_q.is_empty()
        && !raw_q.contains('/')
    {
        return handle_post_queue_job(&state, req, req_origin.as_deref()).await;
    }

    // 9. SSE endpoints: `/events` and `/events/queues/:queue`
    if (path_ref == "/events" || path_ref.starts_with("/events/queues/"))
        && *req.method() == Method::GET
    {
        if state.counters.sse.load(Ordering::Relaxed) >= MAX_SSE_CONNECTIONS {
            return err_resp(
                StatusCode::SERVICE_UNAVAILABLE,
                "Too many SSE connections",
                &state.cors,
                req_origin.as_deref(),
            );
        }
        let queue_filter = match path_ref.strip_prefix("/events/queues/") {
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
        let last_event_id = req
            .headers()
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);
        return build_events_sse_response(state, queue_filter, last_event_id, req_origin.as_deref());
    }

    // 10. Segmented REST routing
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path().to_string();
    let query = parse_query_map(&uri);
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
            let headers = req.headers().clone();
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
