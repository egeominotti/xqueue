//! Pure-Rust AWS SigV4 S3 Backup & Restore for SQLite WAL databases.
//!
//! Pipeline matches `bunqueue`'s `s3BackupOperations.ts`:
//! 1. Fail-closed flush persistence (reject if WriteBuffer still has pending writes)
//! 2. Readonly `VACUUM INTO '<sibling>.tmp'` (captures WAL cleanly)
//! 3. `PRAGMA integrity_check` === 'ok'
//! 4. Gzip + SHA-256 over uncompressed bytes
//! 5. Upload `<key>.meta.json` FIRST, then `<key>` (`application/gzip`)
//! 6. Prune oldest backups beyond `retention`
//! 7. Crash-safe bounded-gunzip restore with WAL checkpoint & sidecar quarantine.

mod backup;
pub mod config;
mod restore;
mod sigv4;
mod xml;

pub use config::{BackupMetadata, S3BackupConfig, S3BackupObject};

use config::S3_ATTEMPT_TIMEOUT_SECS;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tokio::sync::watch;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_engine::PrometheusBackupMetrics;
use xqueue_engine::persistence::PersistenceSink;

pub struct S3BackupManager {
    pub(crate) config: S3BackupConfig,
    pub(crate) client: reqwest::Client,
    pub(crate) persistence: Option<Arc<dyn PersistenceSink>>,
    pub(crate) in_progress: AtomicBool,
    pub(crate) metrics: Arc<Mutex<PrometheusBackupMetrics>>,
}

impl S3BackupManager {
    pub fn new(
        config: S3BackupConfig,
        persistence: Option<Arc<dyn PersistenceSink>>,
    ) -> XResult<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(S3_ATTEMPT_TIMEOUT_SECS))
            .build()
            .map_err(|e| XQueueError::Internal(format!("HTTP client error: {e}")))?;
        let metrics = PrometheusBackupMetrics {
            enabled: config.enabled,
            scheduler_running: false,
            interval_seconds: config.interval_ms / 1000,
            retention: config.retention,
            ..Default::default()
        };
        Ok(Self {
            config,
            client,
            persistence,
            in_progress: AtomicBool::new(false),
            metrics: Arc::new(Mutex::new(metrics)),
        })
    }

    pub fn metrics(&self) -> PrometheusBackupMetrics {
        self.metrics.lock().clone()
    }

    pub fn metrics_handle(&self) -> Arc<Mutex<PrometheusBackupMetrics>> {
        Arc::clone(&self.metrics)
    }

    pub fn set_scheduler_running(&self, running: bool) {
        self.metrics.lock().scheduler_running = running;
    }

    pub fn is_scheduler_running(&self) -> bool {
        self.metrics.lock().scheduler_running
    }

    /// Start the background periodic backup scheduler matching `s3Backup.ts`.
    /// Immediately marks `scheduler_running = true` and initializes `shared_metrics` on startup
    /// (instead of leaving Prometheus backup metrics at 0 until the first 60s-6h tick).
    pub fn start_scheduler(
        self: &Arc<Self>,
        shared_metrics: Option<Arc<Mutex<PrometheusBackupMetrics>>>,
    ) -> Option<watch::Sender<bool>> {
        if !self.config.enabled || !self.config.config_errors.is_empty() {
            if let Some(ref sink) = shared_metrics {
                *sink.lock() = self.metrics();
            }
            return None;
        }
        let interval_ms = self.config.interval_ms.max(60_000);
        self.set_scheduler_running(true);
        if let Some(ref sink) = shared_metrics {
            *sink.lock() = self.metrics();
        }
        let (tx, mut rx) = watch::channel(false);
        let mgr = Arc::clone(self);
        tokio::spawn(async move {
            let mut initial = tokio::time::interval(Duration::from_secs(60));
            initial.tick().await;
            let mut periodic = tokio::time::interval(Duration::from_millis(interval_ms));
            periodic.tick().await;
            let mut ran_initial = false;
            loop {
                tokio::select! {
                    _ = rx.changed() => break,
                    _ = initial.tick(), if !ran_initial => {
                        ran_initial = true;
                        let _ = mgr.backup_now().await;
                        if let Some(ref sink) = shared_metrics {
                            *sink.lock() = mgr.metrics();
                        }
                    }
                    _ = periodic.tick() => {
                        let _ = mgr.backup_now().await;
                        if let Some(ref sink) = shared_metrics {
                            *sink.lock() = mgr.metrics();
                        }
                    }
                }
            }
            mgr.set_scheduler_running(false);
            if let Some(ref sink) = shared_metrics {
                *sink.lock() = mgr.metrics();
            }
        });
        Some(tx)
    }

    /// Stop a previously started backup scheduler and immediately reflect `scheduler_running = false`.
    pub fn stop_scheduler(
        &self,
        stop_tx: &watch::Sender<bool>,
        shared_metrics: Option<&Arc<Mutex<PrometheusBackupMetrics>>>,
    ) {
        self.set_scheduler_running(false);
        let _ = stop_tx.send(true);
        if let Some(sink) = shared_metrics {
            *sink.lock() = self.metrics();
        }
    }
}
