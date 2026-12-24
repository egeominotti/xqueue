//! SQLite WAL persistence backend (`SCHEMA_VERSION = 41`) implementing `PersistenceSink`.
//!
//! Features:
//! - Exact xqueue schema v41 (`jobs`, `flow_failures`, `dependency_completions`,
//!   `completed_job_counts` + 4 triggers, `job_results`, `dlq`, `cron_jobs`, `queue_state`,
//!   `group_state`, `queue_event_counts`, `queue_metrics_meta`, `queue_metric_buckets`,
//!   `relay_nodes/subscriptions/retained/inbox`, `migrations`, `migration_progress`).
//! - Double-buffered write-behind `WriteBuffer` (10ms / 100 jobs) with background writer thread
//!   and row-by-row conflict isolation + exponential retry backoff.
//! - Immediate ACID transactions for `durable: true`, `PUSHF`, terminal ID retirement,
//!   `commitFailedJob`, and `RelayPublish`.

mod codec;
pub mod config;
mod cron_webhook_ops;
mod group_commit;
mod job_complete_ops;
mod job_state_ops;
mod job_upsert;
mod job_write_ops;
mod queue_ops;
mod recovery_jobs;
mod recovery_meta;
mod recovery_relay;
mod relay_ops;
mod schema;
mod sink_impl;
mod write_buffer;

pub use config::{SQLITE_SCHEMA_VERSION, SqliteConfig};

use group_commit::DurableGroupCommit;
use parking_lot::{Condvar, Mutex};
use rusqlite::{Connection, OpenFlags};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use write_buffer::{WriteBufferState, spawn_flusher_thread};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{StorageHealthStatus, now_ms};
use xqueue_engine::persistence::PersistenceSink;

pub struct SqliteStore {
    pub(crate) path: PathBuf,
    pub(crate) conn: Arc<Mutex<Connection>>,
    pub(crate) flush_mu: Arc<Mutex<()>>,
    pub(crate) group_commit: DurableGroupCommit,
    pub(crate) buffer: Arc<(Mutex<WriteBufferState>, Condvar)>,
    pub(crate) buffer_non_empty: Arc<AtomicBool>,
    pub(crate) health: Arc<Mutex<StorageHealthStatus>>,
    pub(crate) write_buffer_size: usize,
    pub(crate) closed: AtomicBool,
    pub(crate) flusher: Mutex<Option<JoinHandle<()>>>,
}

impl SqliteStore {
    pub fn open(config: SqliteConfig) -> XResult<Arc<Self>> {
        if let Some(parent) = config.path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| XQueueError::Storage(format!("Failed to create DB dir: {e}")))?;
        }

        // Access to `Connection` is strictly serialized by `self.conn: Mutex<Connection>`,
        // so `SQLITE_OPEN_NO_MUTEX` eliminates redundant internal SQLite pthread mutex locking.
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(&config.path, flags)
            .map_err(|e| XQueueError::Storage(format!("Failed to open SQLite: {e}")))?;

        // Apply busy_timeout first before schema check
        conn.pragma_update(None, "busy_timeout", 5000)
            .map_err(|e| XQueueError::Storage(format!("PRAGMA busy_timeout failed: {e}")))?;

        // Fail closed if DB schema version > 41
        let has_migrations: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='migrations')",
                [],
                |r| r.get(0),
            )
            .unwrap_or(false);
        if has_migrations {
            let max_ver: Option<i64> = conn
                .query_row("SELECT MAX(version) FROM migrations", [], |r| r.get(0))
                .ok()
                .flatten();
            if let Some(v) = max_ver
                && v > SQLITE_SCHEMA_VERSION
            {
                return Err(XQueueError::Storage(format!(
                    "Database schema version {v} is newer than supported version {SQLITE_SCHEMA_VERSION}"
                )));
            }
        }

        // Apply xqueue performance PRAGMAs individually (non-fatal if single PRAGMA unsupported)
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        let _ = conn.pragma_update(None, "synchronous", "NORMAL");
        let _ = conn.pragma_update(None, "wal_autocheckpoint", 8000);
        let _ = conn.pragma_update(None, "journal_size_limit", 67_108_864);
        let _ = conn.pragma_update(None, "cache_size", -64_000);
        let _ = conn.pragma_update(None, "temp_store", "MEMORY");
        let _ = conn.pragma_update(None, "mmap_size", 268_435_456);
        let _ = conn.pragma_update(None, "page_size", 4096);
        let _ = conn.pragma_update(None, "busy_timeout", 5000);

        schema::init_schema_v41(&conn)?;

        let conn_arc = Arc::new(Mutex::new(conn));
        let flush_mu = Arc::new(Mutex::new(()));
        let buffer = Arc::new((
            Mutex::new(WriteBufferState {
                pending: VecDeque::with_capacity(config.write_buffer_size * 2),
                closed: false,
                retry_attempts: 0,
            }),
            Condvar::new(),
        ));
        let buffer_non_empty = Arc::new(AtomicBool::new(false));
        let health = Arc::new(Mutex::new(StorageHealthStatus::default()));
        let flush_ms = config.write_buffer_flush_ms.max(1);
        let flusher = spawn_flusher_thread(
            Arc::clone(&buffer),
            Arc::clone(&buffer_non_empty),
            Arc::clone(&flush_mu),
            Arc::clone(&conn_arc),
            Arc::clone(&health),
            flush_ms,
        )?;

        Ok(Arc::new(Self {
            path: config.path,
            conn: conn_arc,
            flush_mu,
            group_commit: DurableGroupCommit::default(),
            buffer,
            buffer_non_empty,
            health,
            write_buffer_size: config.write_buffer_size.max(1),
            closed: AtomicBool::new(false),
            flusher: Mutex::new(Some(flusher)),
        }))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn record_error(&self, err: &rusqlite::Error) {
        let msg = err.to_string();
        let disk_full = msg.contains("SQLITE_FULL")
            || msg.contains("database or disk is full")
            || matches!(
                err,
                rusqlite::Error::SqliteFailure(f, _) if f.code == rusqlite::ErrorCode::DiskFull
            );
        let mut h = self.health.lock();
        h.disk_full = disk_full;
        h.error = Some(if disk_full {
            msg
        } else {
            "Internal server error".to_string()
        });
        if h.since.is_none() {
            h.since = Some(now_ms());
        }
    }

    pub(crate) fn clear_health(&self) {
        let mut h = self.health.lock();
        if h.error.is_some() || h.disk_full {
            *h = StorageHealthStatus::default();
        }
    }

    pub(crate) fn close_impl(&self) -> XResult<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        {
            let (lock, cv) = &*self.buffer;
            lock.lock().closed = true;
            cv.notify_all();
        }
        if let Some(h) = self.flusher.lock().take() {
            let _ = h.join();
        }
        let _ = self.flush_buffer_now();
        let conn = self.conn.lock();
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        Ok(())
    }
}

impl Drop for SqliteStore {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
