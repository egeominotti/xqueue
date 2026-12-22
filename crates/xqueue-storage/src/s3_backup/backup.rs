//! S3 SQLite backup execution, listing, and retention pruning.

use super::S3BackupManager;
use super::config::{BackupMetadata, S3BackupObject, TempFileGuard};
use super::xml::{parse_list_bucket_xml, urlencoding_minimal};
use chrono::Utc;
use flate2::Compression;
use flate2::write::GzEncoder;
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::sync::atomic::Ordering;
use std::time::Instant;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{XQUEUE_VERSION, generate_uuid_v7_string};

impl S3BackupManager {
    /// Execute one full backup (`flush -> VACUUM INTO -> integrity_check -> gzip+SHA-256 -> meta -> db -> prune`).
    pub async fn backup_now(&self) -> XResult<(String, BackupMetadata)> {
        if !self.config.config_errors.is_empty() {
            return Err(XQueueError::Validation(self.config.config_errors.join("; ")));
        }
        if self.in_progress.swap(true, Ordering::AcqRel) {
            self.metrics.lock().overlap_rejections_total += 1;
            return Err(XQueueError::Domain {
                message: "Backup already in progress".to_string(),
                code: None,
            });
        }
        let started = Instant::now();
        {
            let mut m = self.metrics.lock();
            m.in_progress = true;
            m.attempts_total += 1;
        }

        let res = self.backup_inner().await;
        let elapsed = started.elapsed().as_secs_f64();
        self.in_progress.store(false, Ordering::Release);
        {
            let mut m = self.metrics.lock();
            m.in_progress = false;
            m.last_duration_seconds = elapsed;
            let ts_sec = Utc::now().timestamp().max(0) as u64;
            match &res {
                Ok((_, meta)) => {
                    m.successes_total += 1;
                    m.consecutive_failures = 0;
                    m.last_success_timestamp_seconds = ts_sec;
                    m.last_size_bytes = meta.compressed_size;
                }
                Err(_) => {
                    m.failures_total += 1;
                    m.consecutive_failures += 1;
                    m.last_failure_timestamp_seconds = ts_sec;
                }
            }
        }
        res
    }

    async fn backup_inner(&self) -> XResult<(String, BackupMetadata)> {
        // 1. Fail-closed flush persistence
        if let Some(ref p) = self.persistence {
            p.flush()?;
            if p.pending_writes() > 0 {
                return Err(XQueueError::Storage(
                    "Aborting backup: pending writes remain after flush".to_string(),
                ));
            }
        }

        let db_path = self.config.database_path.clone();
        if !db_path.exists() {
            return Err(XQueueError::NotFound(format!(
                "SQLite database not found: {}",
                db_path.display()
            )));
        }

        // 2-4. Run VACUUM INTO + integrity_check + gzip + SHA-256 on blocking thread
        let tmp_snap = db_path.with_extension(format!("backup-{}.tmp", generate_uuid_v7_string()));
        let tmp_clone = tmp_snap.clone();
        let (compressed, meta) =
            tokio::task::spawn_blocking(move || -> XResult<(Vec<u8>, BackupMetadata)> {
                let _cleanup = TempFileGuard(tmp_clone.clone());
                let ro_conn = Connection::open_with_flags(
                    &db_path,
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )
                .map_err(|e| XQueueError::Storage(format!("Open readonly SQLite failed: {e}")))?;
                let _ = ro_conn.pragma_update(None, "busy_timeout", 30_000);

                let esc = tmp_clone.to_string_lossy().replace('\'', "''");
                ro_conn
                    .execute_batch(&format!("VACUUM INTO '{esc}';"))
                    .map_err(|e| XQueueError::Storage(format!("VACUUM INTO failed: {e}")))?;
                drop(ro_conn);

                // Integrity check on snapshot
                let snap_conn = Connection::open_with_flags(
                    &tmp_clone,
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )
                .map_err(|e| XQueueError::Storage(format!("Open snapshot failed: {e}")))?;
                let check: String = snap_conn
                    .query_row("PRAGMA integrity_check", [], |r| r.get(0))
                    .map_err(|e| XQueueError::Storage(format!("Integrity check failed: {e}")))?;
                if check != "ok" {
                    return Err(XQueueError::Storage(format!(
                        "Snapshot integrity_check failed: {check}"
                    )));
                }
                drop(snap_conn);

                let raw = std::fs::read(&tmp_clone)
                    .map_err(|e| XQueueError::Storage(format!("Read snapshot failed: {e}")))?;
                let mut hasher = Sha256::new();
                hasher.update(&raw);
                let checksum = hex::encode(hasher.finalize());

                let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
                encoder
                    .write_all(&raw)
                    .map_err(|e| XQueueError::Storage(format!("Gzip failed: {e}")))?;
                let gz = encoder
                    .finish()
                    .map_err(|e| XQueueError::Storage(format!("Gzip finish failed: {e}")))?;

                let meta = BackupMetadata {
                    version: XQUEUE_VERSION.to_string(),
                    timestamp: Utc::now().to_rfc3339(),
                    size: raw.len() as u64,
                    compressed_size: gz.len() as u64,
                    checksum,
                    compressed: true,
                };
                Ok((gz, meta))
            })
            .await
            .map_err(|e| XQueueError::Internal(format!("Backup task join failed: {e}")))??;

        let ts_slug = Utc::now().format("%Y-%m-%dT%H-%M-%S%.3fZ");
        let key = format!(
            "{}bunqueue-{}-{}.db",
            self.config.prefix,
            ts_slug,
            generate_uuid_v7_string()
        );
        let meta_key = format!("{key}.meta.json");
        let meta_bytes = serde_json::to_vec(&meta)
            .map_err(|e| XQueueError::Internal(format!("Serialize backup meta: {e}")))?;

        // 5. Commit order: upload `.meta.json` FIRST, then `.db` (commit point)!
        self.put_object(&meta_key, meta_bytes, "application/json")
            .await?;
        if let Err(err) = self.put_object(&key, compressed, "application/gzip").await {
            let _ = self.delete_object(&meta_key).await;
            let _ = self.delete_object(&key).await;
            return Err(err);
        }

        // 6. Prune oldest backups beyond `retention`
        let _ = self.prune_old_backups().await;

        Ok((key, meta))
    }

    pub async fn list_backups(&self) -> XResult<Vec<S3BackupObject>> {
        let query = format!(
            "list-type=2&prefix={}",
            urlencoding_minimal(&self.config.prefix)
        );
        let body = self.send_signed("GET", "", &query, &[], "").await?;
        let xml = String::from_utf8_lossy(&body);
        let mut items = parse_list_bucket_xml(&xml);
        items.retain(|o| o.key.ends_with(".db"));
        items.sort_by(|a, b| {
            b.last_modified
                .cmp(&a.last_modified)
                .then_with(|| b.key.cmp(&a.key))
        });
        Ok(items)
    }

    async fn prune_old_backups(&self) -> XResult<usize> {
        let list = self.list_backups().await?;
        if list.len() <= self.config.retention {
            return Ok(0);
        }
        let mut deleted = 0usize;
        for old in &list[self.config.retention..] {
            let _ = self.delete_object(&old.key).await;
            let _ = self.delete_object(&format!("{}.meta.json", old.key)).await;
            deleted += 1;
        }
        Ok(deleted)
    }
}
