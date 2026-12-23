//! Single composition root (`boot_server`) orchestrating storage driver, background tasks,
//! TCP v3 + HTTP/SSE/WS servers, optional S3 backup loop, optional CloudAgent, SIGHUP TLS reload,
//! and graceful active-job shutdown drain.

use crate::cloud::CloudAgent;
use crate::config::{ServerConfig, StorageDriverChoice, XQUEUE_VERSION};
use crate::http::{HttpServerConfig, HttpServerHandle, start_http_server};
use crate::security::{AuthValidator, CorsPolicy, HotTlsAcceptor, ProtocolRateLimiter};
use crate::tcp::{TcpServerConfig, TcpServerHandle, start_tcp_server};
use crate::tcp_dispatch::ConnectionCounters;
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_engine::backend::{BrokerBackend, PrometheusBackupMetrics, StorageDriverKind};
use xqueue_engine::background::{BackgroundTasksHandle, start_background_tasks};
use xqueue_engine::memory_engine::ShardedMemoryEngine;
use xqueue_engine::persistence::PersistenceSink;
use xqueue_storage::postgres::PostgresEngine;
use xqueue_storage::s3_backup::S3BackupManager;
use xqueue_storage::sqlite::{SqliteConfig, SqliteStore};

pub struct ServerHandle {
    pub backend: Arc<dyn BrokerBackend>,
    pub tcp_addr: Option<SocketAddr>,
    pub http_addr: Option<SocketAddr>,
    pub tls: Option<Arc<HotTlsAcceptor>>,
    pub s3_backup: Option<Arc<S3BackupManager>>,
    pub cloud_agent: Option<Arc<CloudAgent>>,
    tcp: TcpServerHandle,
    http: HttpServerHandle,
    bg_tasks: Option<BackgroundTasksHandle>,
    s3_stop: Option<watch::Sender<bool>>,
    draining: Arc<AtomicBool>,
    shutdown_timeout_ms: u64,
}

impl ServerHandle {
    /// Hot-reload TLS certificate & private key (invoked on `SIGHUP`).
    pub fn reload_tls(&self) -> XResult<()> {
        if let Some(ref tls) = self.tls {
            tls.reload()
        } else {
            Ok(())
        }
    }

    /// Graceful shutdown sequence:
    /// 1. Enter draining mode (`/ready` -> 503, pulls return empty without claiming new jobs)
    /// 2. Wait up to `shutdown_timeout_ms` for in-flight active jobs to settle
    /// 3. Stop CloudAgent, S3 timer, HTTP & TCP listeners, background engine loops
    /// 4. Flush persistence & cleanly shut down backend
    pub async fn shutdown(mut self) -> XResult<()> {
        self.draining.store(true, Ordering::Release);
        self.backend.begin_drain().await;

        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(self.shutdown_timeout_ms);
        while tokio::time::Instant::now() < deadline {
            match self.backend.stats().await {
                Ok(s) if s.active == 0 => break,
                _ => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }

        if let Some(ref cloud) = self.cloud_agent {
            cloud.stop().await;
        }
        if let Some(tx) = self.s3_stop.take() {
            let _ = tx.send(true);
        }
        self.http.stop();
        self.tcp.stop().await;
        if let Some(bg) = self.bg_tasks.take() {
            bg.stop().await;
        }
        let _ = self.backend.flush_persistence().await;
        self.backend.shutdown().await
    }
}

/// Boot the complete `xqueue` broker from a validated `ServerConfig`.
pub async fn boot_server(cfg: ServerConfig, print_banner: bool) -> XResult<ServerHandle> {
    let driver = cfg.effective_driver();
    let mut bg_tasks: Option<BackgroundTasksHandle> = None;
    let mut sqlite_sink: Option<Arc<dyn PersistenceSink>> = None;

    let backend: Arc<dyn BrokerBackend> = match driver {
        StorageDriverChoice::Postgres => {
            let pg_cfg = cfg.to_postgres_config().ok_or_else(|| {
                XQueueError::Validation("Missing PostgreSQL URL".into())
            })?;
            PostgresEngine::connect(pg_cfg).await?
        }
        StorageDriverChoice::Sqlite => {
            let db_path = cfg
                .data_path
                .clone()
                .unwrap_or_else(|| std::path::PathBuf::from("./data/xqueue.db"));
            let mut sc = SqliteConfig::new(db_path);
            sc.write_buffer_size = cfg.write_buffer_size;
            sc.write_buffer_flush_ms = cfg.write_buffer_flush_ms;
            let store = SqliteStore::open(sc)?;
            sqlite_sink = Some(store.clone() as Arc<dyn PersistenceSink>);
            let eng = Arc::new(ShardedMemoryEngine::with_persistence(
                cfg.to_engine_config(),
                StorageDriverKind::Sqlite,
                store,
            ));
            eng.recover_from_persistence()?;
            bg_tasks = Some(start_background_tasks(Arc::clone(&eng)));
            eng
        }
        StorageDriverChoice::Memory | StorageDriverChoice::Auto => {
            let eng = Arc::new(ShardedMemoryEngine::new_in_memory(cfg.to_engine_config()));
            bg_tasks = Some(start_background_tasks(Arc::clone(&eng)));
            eng
        }
    };

    let tls = if let Some(ref t) = cfg.tls {
        Some(HotTlsAcceptor::new(t.cert_file.clone(), t.key_file.clone())?)
    } else {
        None
    };

    let auth = Arc::new(AuthValidator::new(&cfg.auth_tokens));
    let cors = Arc::new(CorsPolicy::new(cfg.cors_origins.as_deref()));
    let rate_limiter = Arc::new(ProtocolRateLimiter::new(
        cfg.rate_limit_max_requests,
        cfg.rate_limit_window_ms,
    ));
    let counters = Arc::new(ConnectionCounters::default());
    let draining = Arc::new(AtomicBool::new(false));
    let backup_metrics = Arc::new(Mutex::new(PrometheusBackupMetrics::default()));

    let tcp = start_tcp_server(
        TcpServerConfig {
            host: cfg.host.clone(),
            port: cfg.tcp_port,
            socket_path: cfg.tcp_socket_path.clone(),
            max_connections: cfg.tcp_max_connections,
            auth_timeout_ms: cfg.tcp_auth_timeout_ms,
            tcp_io_engine: cfg.tcp_io_engine,
            tcp_workers: cfg.tcp_workers,
            auth: Arc::clone(&auth),
            rate_limiter: Arc::clone(&rate_limiter),
            tls: tls.clone(),
        },
        Arc::clone(&backend),
        Arc::clone(&counters),
        Arc::clone(&draining),
        Arc::clone(&backup_metrics),
    )
    .await?;

    let http = start_http_server(
        HttpServerConfig {
            host: cfg.host.clone(),
            port: cfg.http_port,
            socket_path: cfg.http_socket_path.clone(),
            auth: Arc::clone(&auth),
            cors: Arc::clone(&cors),
            rate_limiter: Arc::clone(&rate_limiter),
            require_auth_for_metrics: cfg.require_auth_for_metrics,
            trust_proxy: cfg.trust_proxy,
            trust_proxy_hops: cfg.trust_proxy_hops,
            tls: tls.clone(),
        },
        Arc::clone(&backend),
        Arc::clone(&counters),
        Arc::clone(&draining),
        Arc::clone(&backup_metrics),
    )
    .await?;

    // Optional S3 periodic backup scheduler
    let mut s3_backup = None;
    let mut s3_stop = None;
    if let Some(s3_cfg) = cfg.s3_backup.clone() {
        if s3_cfg.enabled {
            let interval_ms = s3_cfg.interval_ms.max(60_000);
            let mgr = Arc::new(S3BackupManager::new(s3_cfg, sqlite_sink)?);
            {
                let mut init_metrics = mgr.metrics();
                init_metrics.scheduler_running = true;
                *backup_metrics.lock() = init_metrics;
            }
            let (tx, mut rx) = watch::channel(false);
            let mgr_bg = Arc::clone(&mgr);
            let bm_bg = Arc::clone(&backup_metrics);
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
                ticker.tick().await;
                loop {
                    tokio::select! {
                        _ = rx.changed() => break,
                        _ = ticker.tick() => {
                            let _ = mgr_bg.backup_now().await;
                            let mut m = mgr_bg.metrics();
                            m.scheduler_running = true;
                            *bm_bg.lock() = m;
                        }
                    }
                }
            });
            s3_backup = Some(mgr);
            s3_stop = Some(tx);
        }
    }

    // Optional CloudAgent
    let cloud_agent = cfg.cloud.clone().map(|cc| {
        CloudAgent::start_with_handles(
            cc,
            Arc::clone(&backend),
            Some(Arc::clone(&counters)),
            s3_backup.clone(),
        )
    });

    let tcp_addr = tcp.local_addr;
    let http_addr = http.local_addr;

    if print_banner {
        let tcp_ep = cfg
            .tcp_socket_path
            .as_ref()
            .map(|p| format!("unix://{}", p.display()))
            .or_else(|| tcp_addr.map(|a| a.to_string()))
            .unwrap_or_else(|| format!("{}:{}", cfg.host, cfg.tcp_port));
        let http_ep = cfg
            .http_socket_path
            .as_ref()
            .map(|p| format!("unix://{}", p.display()))
            .or_else(|| http_addr.map(|a| a.to_string()))
            .unwrap_or_else(|| format!("{}:{}", cfg.host, cfg.http_port));
        let proto_http = if tls.is_some() { "https" } else { "http" };
        eprintln!(
            "xqueue v{XQUEUE_VERSION} (Rust) | driver={driver:?} | io={} | TCP={tcp_ep} | HTTP={proto_http}://{http_ep} | auth={}",
            tcp.io_engine_label(),
            if auth.is_enabled() { "enabled" } else { "open" }
        );
    }

    Ok(ServerHandle {
        backend,
        tcp_addr,
        http_addr,
        tls,
        s3_backup,
        cloud_agent,
        tcp,
        http,
        bg_tasks,
        s3_stop,
        draining,
        shutdown_timeout_ms: cfg.shutdown_timeout_ms,
    })
}
