//! Streamable HTTP MCP transport matching `src/mcp/httpTransport.ts` & `httpSessions.ts`.

use super::http_security::{HttpHostGuard, HttpTokenGuard, json_rpc_error};
use super::rpc::handle_jsonrpc_message;
use crate::handlers::McpContext;
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Method, Request, StatusCode, header};
use axum::response::Response;
use axum::routing::any;
use dashmap::DashMap;
use serde_json::Value;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{generate_uuid_v7_string, now_ms};

const ALLOWED_METHODS: &str = "GET, POST, DELETE";

#[derive(Clone)]
pub struct SessionState {
    pub id: String,
    pub toolsets: HashSet<String>,
    pub last_active_ms: i64,
    close_tx: watch::Sender<bool>,
}

#[derive(Clone)]
struct McpHttpState {
    ctx: Arc<McpContext>,
    sessions: Arc<DashMap<String, SessionState>>,
    host_guard: HttpHostGuard,
    token_guard: HttpTokenGuard,
}

pub struct McpHttpHandle {
    pub local_addr: SocketAddr,
    stop_tx: watch::Sender<bool>,
    sessions: Arc<DashMap<String, SessionState>>,
    task: tokio::task::JoinHandle<()>,
}

impl McpHttpHandle {
    pub fn stop(self) {
        for entry in self.sessions.iter() {
            let _ = entry.value().close_tx.send(true);
        }
        self.sessions.clear();
        let _ = self.stop_tx.send(true);
        self.task.abort();
    }
}

/// Start Streamable HTTP MCP server (`127.0.0.1:6791/mcp`).
pub async fn start_http_mcp_server(ctx: Arc<McpContext>) -> XResult<McpHttpHandle> {
    ctx.config.validate()?;
    let listener = TcpListener::bind((ctx.config.host.as_str(), ctx.config.port))
        .await
        .map_err(|e| {
            XQueueError::Internal(format!(
                "MCP HTTP bind {}:{} failed: {e}",
                ctx.config.host, ctx.config.port
            ))
        })?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| XQueueError::Internal(e.to_string()))?;

    let host_guard = HttpHostGuard::new(
        &ctx.config.host,
        local_addr.port(),
        &ctx.config.allowed_hosts,
        &ctx.config.allowed_origins,
    );
    let token_guard = HttpTokenGuard::new(&ctx.config.effective_auth_tokens());
    let sessions = Arc::new(DashMap::new());
    let state = McpHttpState {
        ctx: Arc::clone(&ctx),
        sessions: Arc::clone(&sessions),
        host_guard,
        token_guard,
    };

    let app = Router::new().fallback(any(mcp_http_handler)).with_state(state);
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        let srv = axum::serve(listener, app).with_graceful_shutdown(async move {
            let _ = stop_rx.changed().await;
        });
        let _ = srv.await;
    });

    Ok(McpHttpHandle { local_addr, stop_tx, sessions, task })
}

fn contains_initialize(body: &Value) -> bool {
    let is_init = |v: &Value| v.get("method").and_then(Value::as_str) == Some("initialize");
    match body {
        Value::Array(items) => items.iter().any(is_init),
        other => is_init(other),
    }
}

async fn mcp_http_handler(State(state): State<McpHttpState>, req: Request<Body>) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    let headers = req.headers().clone();

    // 1. Host & Origin (403) BEFORE path (404)
    if let Some(rejected) = state.host_guard.check(&headers) {
        return rejected;
    }
    // 2. Path check (404)
    if path != state.ctx.config.path {
        return json_rpc_error(StatusCode::NOT_FOUND, -32000, "Not found", &[]);
    }
    // 3. Bearer auth (401 + WWW-Authenticate)
    if let Some(unauth) = state.token_guard.check(&headers) {
        return unauth;
    }
    // 4. Method check (405 + Allow)
    if !matches!(method, Method::GET | Method::POST | Method::DELETE) {
        return json_rpc_error(
            StatusCode::METHOD_NOT_ALLOWED,
            -32000,
            "Method not allowed.",
            &[("Allow", ALLOWED_METHODS)],
        );
    }

    let now = now_ms();
    let ttl = state.ctx.config.session_ttl_ms as i64;
    state.sessions.retain(|_, s| {
        let alive = now.saturating_sub(s.last_active_ms) < ttl;
        if !alive {
            let _ = s.close_tx.send(true);
        }
        alive
    });

    if let Some(sid) = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string)
    {
        return handle_existing_session(&state, &sid, method, req, now).await;
    }

    // No Mcp-Session-Id: MUST be POST initialize
    if method != Method::POST {
        return json_rpc_error(
            StatusCode::BAD_REQUEST,
            -32000,
            "Bad Request: Mcp-Session-Id header is required",
            &[],
        );
    }
    let msg = match read_json_body(req, state.ctx.config.max_body_bytes).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if !contains_initialize(&msg) {
        return json_rpc_error(
            StatusCode::BAD_REQUEST,
            -32000,
            "Bad Request: Mcp-Session-Id header is required",
            &[],
        );
    }
    if state.sessions.len() >= state.ctx.config.max_sessions {
        return json_rpc_error(
            StatusCode::SERVICE_UNAVAILABLE,
            -32000,
            &format!("Service unavailable: session limit reached ({})", state.ctx.config.max_sessions),
            &[("Retry-After", "1")],
        );
    }

    let sid = generate_uuid_v7_string();
    let (close_tx, _) = watch::channel(false);
    let mut toolsets = state.ctx.config.enabled_toolsets.clone();
    let reply = dispatch_jsonrpc_body(&state.ctx, msg, &mut toolsets).await;
    state.sessions.insert(
        sid.clone(),
        SessionState { id: sid.clone(), toolsets, last_active_ms: now, close_tx },
    );
    finish_post_response(sid, reply)
}

async fn handle_existing_session(
    state: &McpHttpState,
    sid: &str,
    method: Method,
    req: Request<Body>,
    now: i64,
) -> Response {
    let Some(mut entry) = state.sessions.get_mut(sid) else {
        return json_rpc_error(StatusCode::NOT_FOUND, -32001, "Session not found", &[]);
    };
    entry.last_active_ms = now;

    if method == Method::DELETE {
        let _ = entry.close_tx.send(true);
        drop(entry);
        state.sessions.remove(sid);
        return Response::builder().status(StatusCode::NO_CONTENT).body(Body::empty()).unwrap();
    }
    if method == Method::GET {
        let close_rx = entry.close_tx.subscribe();
        drop(entry);
        let stream = futures_util::stream::unfold((true, close_rx), |(first, mut rx)| async move {
            if first {
                return Some((Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(b": connected\n\n")), (false, rx)));
            }
            tokio::select! {
                _ = rx.changed() => None,
                _ = tokio::time::sleep(std::time::Duration::from_secs(15)) => {
                    Some((Ok(axum::body::Bytes::from_static(b": keepalive\n\n")), (false, rx)))
                }
            }
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .header("mcp-session-id", sid)
            .body(Body::from_stream(stream))
            .unwrap();
    }

    let mut toolsets = entry.toolsets.clone();
    drop(entry);
    let msg = match read_json_body(req, state.ctx.config.max_body_bytes).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let reply = dispatch_jsonrpc_body(&state.ctx, msg, &mut toolsets).await;
    if let Some(mut e) = state.sessions.get_mut(sid) {
        e.toolsets = toolsets;
        e.last_active_ms = now_ms();
    }
    finish_post_response(sid.to_string(), reply)
}

async fn read_json_body(req: Request<Body>, max_bytes: usize) -> Result<Value, Response> {
    let body = axum::body::to_bytes(req.into_body(), max_bytes).await.map_err(|_| {
        json_rpc_error(StatusCode::PAYLOAD_TOO_LARGE, -32000, "Request body exceeds 4 MiB limit", &[])
    })?;
    serde_json::from_slice(&body).map_err(|e| {
        json_rpc_error(StatusCode::BAD_REQUEST, -32700, &format!("Parse error: Invalid JSON ({e})"), &[])
    })
}

async fn dispatch_jsonrpc_body(
    ctx: &McpContext,
    msg: Value,
    toolsets: &mut HashSet<String>,
) -> Option<Value> {
    match msg {
        Value::Array(items) => {
            let mut replies = Vec::new();
            for item in items {
                if let Some(r) = handle_jsonrpc_message(ctx, item, toolsets).await {
                    replies.push(r);
                }
            }
            (!replies.is_empty()).then_some(Value::Array(replies))
        }
        single => handle_jsonrpc_message(ctx, single, toolsets).await,
    }
}

fn finish_post_response(sid: String, reply: Option<Value>) -> Response {
    match reply {
        Some(v) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .header("mcp-session-id", sid)
            .body(Body::from(serde_json::to_vec(&v).unwrap_or_else(|_| b"{}".to_vec())))
            .unwrap(),
        None => Response::builder()
            .status(StatusCode::ACCEPTED)
            .header("mcp-session-id", sid)
            .body(Body::empty())
            .unwrap(),
    }
}
