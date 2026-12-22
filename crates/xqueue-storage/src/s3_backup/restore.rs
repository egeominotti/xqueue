//! Crash-safe bounded-gunzip S3 backup restore with WAL checkpoint and sidecar quarantine.

use super::S3BackupManager;
use super::config::{
    BackupMetadata, DEFAULT_MAX_RESTORE_BYTES, SQLITE_MAGIC, TempFileGuard, validate_backup_key,
};
use flate2::read::GzDecoder;
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::PathBuf;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::generate_uuid_v7_string;

impl S3BackupManager {
    /// Crash-safe bounded-gunzip restore (requires stopped broker & explicit `force: true`).
    pub async fn restore(&self, key: &str, force: bool) -> XResult<BackupMetadata> {
        if !force {
            return Err(XQueueError::Validation(
                "Restore requires --force confirmation".to_string(),
            ));
        }
        validate_backup_key(key)?;

        let meta_key = format!("{key}.meta.json");
        let meta_raw = self.get_object(&meta_key).await.map_err(|_| {
            XQueueError::Validation(
                "Refusing unauthenticated restore: companion .meta.json not found".to_string(),
            )
        })?;
        let meta: BackupMetadata = serde_json::from_slice(&meta_raw)
            .map_err(|e| XQueueError::Validation(format!("Invalid backup metadata: {e}")))?;
        let max_bytes = meta.size.min(DEFAULT_MAX_RESTORE_BYTES);
        let gz_bytes = self.get_object(key).await?;

        let db_path = self.config.database_path.clone();
        let meta_clone = meta.clone();
        tokio::task::spawn_blocking(move || -> XResult<()> {
            let raw = if meta_clone.compressed {
                let mut decoder = GzDecoder::new(&gz_bytes[..]).take(max_bytes.saturating_add(1));
                let mut buf = Vec::with_capacity(max_bytes.min(16 * 1024 * 1024) as usize);
                decoder
                    .read_to_end(&mut buf)
                    .map_err(|e| XQueueError::Storage(format!("Gunzip failed: {e}")))?;
                if buf.len() as u64 > max_bytes {
                    return Err(XQueueError::Validation(
                        "Backup payload exceeded bounded decompressed size limit".to_string(),
                    ));
                }
                buf
            } else {
                gz_bytes
            };

            if raw.len() as u64 != meta_clone.size {
                return Err(XQueueError::Validation(format!(
                    "Restored size {} != expected {}",
                    raw.len(),
                    meta_clone.size
                )));
            }
            if raw.len() < 16 || &raw[..16] != SQLITE_MAGIC {
                return Err(XQueueError::Validation(
                    "Restored payload is not a valid SQLite 3 database".to_string(),
                ));
            }
            let mut hasher = Sha256::new();
            hasher.update(&raw);
            let actual_sha = hex::encode(hasher.finalize());
            if actual_sha != meta_clone.checksum {
                return Err(XQueueError::Validation(
                    "Restored SHA-256 checksum mismatch".to_string(),
                ));
            }

            if let Some(parent) = db_path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)
                    .map_err(|e| XQueueError::Storage(e.to_string()))?;
            }
            let candidate =
                db_path.with_extension(format!("restore-{}.tmp", generate_uuid_v7_string()));
            std::fs::write(&candidate, &raw).map_err(|e| XQueueError::Storage(e.to_string()))?;
            let _guard = TempFileGuard(candidate.clone());

            // Verify integrity_check on candidate
            let conn = Connection::open_with_flags(
                &candidate,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .map_err(|e| XQueueError::Storage(format!("Open candidate failed: {e}")))?;
            let check: String = conn
                .query_row("PRAGMA integrity_check", [], |r| r.get(0))
                .map_err(|e| XQueueError::Storage(format!("Candidate integrity check: {e}")))?;
            if check != "ok" {
                return Err(XQueueError::Storage(format!(
                    "Candidate integrity_check failed: {check}"
                )));
            }
            drop(conn);

            // Checkpoint existing DB WAL before swapping if present
            let wal = PathBuf::from(format!("{}-wal", db_path.display()));
            let shm = PathBuf::from(format!("{}-shm", db_path.display()));
            let journal = PathBuf::from(format!("{}-journal", db_path.display()));
            if db_path.exists() && (wal.exists() || journal.exists()) {
                let existing = Connection::open(&db_path)
                    .map_err(|e| XQueueError::Storage(format!("Open live DB failed: {e}")))?;
                let _ = existing.pragma_update(None, "busy_timeout", 0);
                let (busy, log, checkpointed): (i64, i64, i64) = existing
                    .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })
                    .map_err(|e| XQueueError::Storage(format!("WAL checkpoint failed: {e}")))?;
                if busy != 0 || log != checkpointed {
                    return Err(XQueueError::Storage(
                        "Cannot restore while another process holds active WAL frames".to_string(),
                    ));
                }
            }

            // Quarantine sidecars, atomically rename candidate over DB, delete sidecars
            let quarantine_suffix = format!(".quarantine-{}", generate_uuid_v7_string());
            let mut quarantined = Vec::new();
            for sidecar in [&wal, &shm, &journal] {
                if sidecar.exists() {
                    let q = PathBuf::from(format!("{}{quarantine_suffix}", sidecar.display()));
                    std::fs::rename(sidecar, &q)
                        .map_err(|e| XQueueError::Storage(format!("Quarantine sidecar: {e}")))?;
                    quarantined.push((sidecar.clone(), q));
                }
            }
            if let Err(e) = std::fs::rename(&candidate, &db_path) {
                for (orig, q) in quarantined {
                    let _ = std::fs::rename(q, orig);
                }
                return Err(XQueueError::Storage(format!("Atomic swap failed: {e}")));
            }
            for (_, q) in quarantined {
                let _ = std::fs::remove_file(q);
            }
            Ok(())
        })
        .await
        .map_err(|e| XQueueError::Internal(format!("Restore join error: {e}")))??;

        Ok(meta)
    }
}
