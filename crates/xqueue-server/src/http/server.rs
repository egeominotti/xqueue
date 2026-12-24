//! HTTP / HTTPS / Unix domain socket server startup, state, and shutdown handle.

use super::fast_conn::serve_tcp_http_conn;
use super::handler::http_master_handler;
use super::sse_events::SseHub;
use crate::security::{AuthValidator, CorsPolicy, HotTlsAcceptor, ProtocolRateLimiter};
use crate::tcp_dispatch::ConnectionCounters;
use axum::Router;
use axum::extract::ConnectInfo;
use axum::routing::any;
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::watch;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::now_ms;
use xqueue_engine::backend::{BrokerBackend, PrometheusBackupMetrics};

/// Cap HTTP request body at 16 MiB matching `httpListener.ts:110`.
pub(super) const MAX_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;
pub(super) const MAX_WS_CONNECTIONS: usize = 1_000;
pub(super) const MAX_SSE_CONNECTIONS: usize = 1_000;

pub struct HttpServerConfig {
    pub host: String,
    pub port: u16,
    pub socket_path: Option<PathBuf>,
    pub auth: Arc<AuthValidator>,
    pub cors: Arc<CorsPolicy>,
    pub rate_limiter: Arc<ProtocolRateLimiter>,
    pub require_auth_for_metrics: bool,
    pub trust_proxy: bool,
    pub trust_proxy_hops: usize,
    pub tls: Option<Arc<HotTlsAcceptor>>,
}

pub(super) struct HttpStateInner {
    pub(super) backend: Arc<dyn BrokerBackend>,
    pub(super) counters: Arc<ConnectionCounters>,
    pub(super) draining: Arc<AtomicBool>,
    pub(super) backup_metrics: Arc<Mutex<PrometheusBackupMetrics>>,
    pub(super) auth: Arc<AuthValidator>,
    pub(super) cors: Arc<CorsPolicy>,
    pub(super) rate_limiter: Arc<ProtocolRateLimiter>,
    pub(super) require_auth_for_metrics: bool,
    pub(super) trust_proxy: bool,
    pub(super) trust_proxy_hops: usize,
    pub(super) started_at_ms: i64,
    pub(super) sse_hub: Arc<SseHub>,
}

/// Single-`Arc` wrapper reducing per-request state cloning from 12 atomic ops to 1.
#[derive(Clone)]
pub(super) struct HttpState(Arc<HttpStateInner>);

impl std::ops::Deref for HttpState {
    type Target = HttpStateInner;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub struct HttpServerHandle {
    pub local_addr: Option<SocketAddr>,
    pub socket_path: Option<PathBuf>,
    stop_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl HttpServerHandle {
    pub fn stop(self) {
        let _ = self.stop_tx.send(true);
        self.task.abort();
        if let Some(ref sp) = self.socket_path {
            let _ = std::fs::remove_file(sp);
        }
    }
}

pub async fn start_http_server(
    cfg: HttpServerConfig,
    backend: Arc<dyn BrokerBackend>,
    counters: Arc<ConnectionCounters>,
    draining: Arc<AtomicBool>,
    backup_metrics: Arc<Mutex<PrometheusBackupMetrics>>,
) -> XResult<HttpServerHandle> {
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let sse_hub = SseHub::start(Arc::clone(&backend), stop_rx.clone());

    let state = HttpState(Arc::new(HttpStateInner {
        backend,
        counters,
        draining,
        backup_metrics,
        auth: cfg.auth,
        cors: cfg.cors,
        rate_limiter: cfg.rate_limiter,
        require_auth_for_metrics: cfg.require_auth_for_metrics,
        trust_proxy: cfg.trust_proxy,
        trust_proxy_hops: cfg.trust_proxy_hops,
        started_at_ms: now_ms(),
        sse_hub,
    }));

    // Route ALL paths (including /ws and /ws/queues/:queue) through http_master_handler
    // so OPTIONS preflight, CORS/Origin/Sec-Fetch-Site, rate limiting, and auth always run first.
    let app = Router::new()
        .fallback(any(http_master_handler))
        .with_state(state.clone());

    if let Some(ref sock_path) = cfg.socket_path {
        #[cfg(unix)]
        {
            if sock_path.exists() {
                let _ = std::fs::remove_file(sock_path);
            }
            if let Some(parent) = sock_path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let listener = UnixListener::bind(sock_path)
                .map_err(|e| XQueueError::Internal(format!("Unix HTTP bind failed: {e}")))?;
            let sock_clone = sock_path.clone();
            let task = tokio::spawn(async move {
                let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                    let _ = stop_rx.changed().await;
                });
                let _ = server.await;
            });
            return Ok(HttpServerHandle {
                local_addr: None,
                socket_path: Some(sock_clone),
                stop_tx,
                task,
            });
        }
        #[cfg(not(unix))]
        {
            let _ = sock_path;
            return Err(XQueueError::Validation(
                "Unix domain sockets are not supported on this platform".into(),
            ));
        }
    }

    let bind_addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = TcpListener::bind(&bind_addr)
        .await
        .map_err(|e| XQueueError::Internal(format!("HTTP bind {bind_addr} failed: {e}")))?;
    let local_addr = listener.local_addr().ok();

    if let Some(hot_tls) = cfg.tls {
        let task = tokio::spawn(async move {
            use hyper::server::conn::http1;
            use hyper_util::rt::TokioIo;
            use hyper_util::service::TowerToHyperService;
            use tower::ServiceExt;
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    res = listener.accept() => {
                        let Ok((stream, addr)) = res else { continue };
                        let acceptor = hot_tls.acceptor();
                        let svc = app.clone().map_request(move |mut req: axum::http::Request<_>| {
                            req.extensions_mut().insert(ConnectInfo(addr));
                            req
                        });
                        tokio::spawn(async move {
                            if let Ok(Ok(tls_stream)) = tokio::time::timeout(
                                Duration::from_secs(10),
                                acceptor.accept(stream),
                            ).await {
                                let io = TokioIo::new(tls_stream);
                                let hyper_svc = TowerToHyperService::new(svc);
                                let _ = http1::Builder::new()
                                    .serve_connection(io, hyper_svc)
                                    .with_upgrades()
                                    .await;
                            }
                        });
                    }
                }
            }
        });
        return Ok(HttpServerHandle {
            local_addr,
            socket_path: None,
            stop_tx,
            task,
        });
    }

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => break,
                res = listener.accept() => {
                    let Ok((stream, addr)) = res else { continue };
                    let st = state.clone();
                    let router = app.clone();
                    let rx = stop_rx.clone();
                    tokio::spawn(serve_tcp_http_conn(stream, addr, st, router, rx));
                }
            }
        }
    });

    Ok(HttpServerHandle {
        local_addr,
        socket_path: None,
        stop_tx,
        task,
    })
}
