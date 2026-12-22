//! TCP / TLS / Unix domain socket listener lifecycle and connection acceptor.

use super::connection::handle_connection;
use crate::security::{AuthValidator, HotTlsAcceptor, ProtocolRateLimiter};
use crate::tcp_dispatch::ConnectionCounters;
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::{Semaphore, watch};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_engine::backend::{BrokerBackend, PrometheusBackupMetrics};

pub struct TcpServerConfig {
    pub host: String,
    pub port: u16,
    pub socket_path: Option<PathBuf>,
    pub max_connections: usize,
    pub auth_timeout_ms: u64,
    pub auth: Arc<AuthValidator>,
    pub rate_limiter: Arc<ProtocolRateLimiter>,
    pub tls: Option<Arc<HotTlsAcceptor>>,
}

pub struct TcpServerHandle {
    pub local_addr: Option<SocketAddr>,
    pub socket_path: Option<PathBuf>,
    stop_tx: watch::Sender<bool>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl TcpServerHandle {
    pub fn stop(self) {
        let _ = self.stop_tx.send(true);
        self.accept_task.abort();
        if let Some(ref sp) = self.socket_path {
            let _ = std::fs::remove_file(sp);
        }
    }
}

pub async fn start_tcp_server(
    cfg: TcpServerConfig,
    backend: Arc<dyn BrokerBackend>,
    counters: Arc<ConnectionCounters>,
    draining: Arc<AtomicBool>,
    backup_metrics: Arc<Mutex<PrometheusBackupMetrics>>,
) -> XResult<TcpServerHandle> {
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let max_conns = Arc::new(Semaphore::new(cfg.max_connections.max(1)));
    let auth = cfg.auth;
    let rate_limiter = cfg.rate_limiter;
    let tls = cfg.tls;
    let auth_timeout_ms = cfg.auth_timeout_ms;

    if let Some(ref sock_path) = cfg.socket_path {
        if sock_path.exists() {
            let _ = std::fs::remove_file(sock_path);
        }
        if let Some(parent) = sock_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let listener = UnixListener::bind(sock_path)
            .map_err(|e| XQueueError::Internal(format!("Unix TCP bind failed: {e}")))?;
        let sock_clone = sock_path.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    res = listener.accept() => {
                        let Ok((stream, _)) = res else { continue };
                        let Ok(permit) = max_conns.clone().try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let peer = "unix".to_string();
                        spawn_conn(
                            stream,
                            peer,
                            permit,
                            Arc::clone(&backend),
                            Arc::clone(&counters),
                            Arc::clone(&draining),
                            Arc::clone(&backup_metrics),
                            Arc::clone(&auth),
                            Arc::clone(&rate_limiter),
                            auth_timeout_ms,
                            stop_rx.clone(),
                        );
                    }
                }
            }
        });
        return Ok(TcpServerHandle {
            local_addr: None,
            socket_path: Some(sock_clone),
            stop_tx,
            accept_task,
        });
    }

    let bind_addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = TcpListener::bind(&bind_addr)
        .await
        .map_err(|e| XQueueError::Internal(format!("TCP bind {bind_addr} failed: {e}")))?;
    let local_addr = listener.local_addr().ok();

    let accept_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => break,
                res = listener.accept() => {
                    let Ok((stream, addr)) = res else { continue };
                    let _ = stream.set_nodelay(true);
                    let Ok(permit) = max_conns.clone().try_acquire_owned() else {
                        drop(stream);
                        continue;
                    };
                    let peer = addr.ip().to_string();
                    let backend = Arc::clone(&backend);
                    let counters = Arc::clone(&counters);
                    let draining = Arc::clone(&draining);
                    let backup_metrics = Arc::clone(&backup_metrics);
                    let auth = Arc::clone(&auth);
                    let rate_limiter = Arc::clone(&rate_limiter);
                    let stop_c = stop_rx.clone();

                    if let Some(ref hot_tls) = tls {
                        let acceptor = hot_tls.acceptor();
                        tokio::spawn(async move {
                            match tokio::time::timeout(
                                Duration::from_secs(10),
                                acceptor.accept(stream),
                            )
                            .await
                            {
                                Ok(Ok(tls_stream)) => {
                                    handle_connection(
                                        tls_stream,
                                        peer,
                                        permit,
                                        backend,
                                        counters,
                                        draining,
                                        backup_metrics,
                                        auth,
                                        rate_limiter,
                                        auth_timeout_ms,
                                        stop_c,
                                    )
                                    .await;
                                }
                                _ => drop(permit),
                            }
                        });
                    } else {
                        spawn_conn(
                            stream,
                            peer,
                            permit,
                            backend,
                            counters,
                            draining,
                            backup_metrics,
                            auth,
                            rate_limiter,
                            auth_timeout_ms,
                            stop_c,
                        );
                    }
                }
            }
        }
    });

    Ok(TcpServerHandle {
        local_addr,
        socket_path: None,
        stop_tx,
        accept_task,
    })
}

#[allow(clippy::too_many_arguments)]
fn spawn_conn<S>(
    stream: S,
    peer: String,
    permit: tokio::sync::OwnedSemaphorePermit,
    backend: Arc<dyn BrokerBackend>,
    counters: Arc<ConnectionCounters>,
    draining: Arc<AtomicBool>,
    backup_metrics: Arc<Mutex<PrometheusBackupMetrics>>,
    auth: Arc<AuthValidator>,
    rate_limiter: Arc<ProtocolRateLimiter>,
    auth_timeout_ms: u64,
    stop_rx: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        handle_connection(
            stream,
            peer,
            permit,
            backend,
            counters,
            draining,
            backup_metrics,
            auth,
            rate_limiter,
            auth_timeout_ms,
            stop_rx,
        )
        .await;
    });
}
