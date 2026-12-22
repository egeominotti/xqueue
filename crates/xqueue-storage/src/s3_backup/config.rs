//! S3 backup configuration, metadata types, constants, and key/temp-file helpers.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use xqueue_core::error::{XQueueError, XResult};

pub(crate) const DEFAULT_MAX_RESTORE_BYTES: u64 = 4 * 1024 * 1024 * 1024; // 4 GiB
pub(crate) const S3_ATTEMPT_TIMEOUT_SECS: u64 = 30;
pub(crate) const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

#[derive(Debug, Clone)]
pub struct S3BackupConfig {
    pub enabled: bool,
    pub database_path: PathBuf,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub prefix: String,
    pub interval_ms: u64,
    pub retention: usize,
    pub virtual_hosted_style: bool,
    pub config_errors: Vec<String>,
}

impl Default for S3BackupConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            database_path: PathBuf::new(),
            endpoint: String::new(),
            bucket: String::new(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            prefix: "backups/".to_string(),
            interval_ms: 21_600_000, // 6 h
            retention: 7,
            virtual_hosted_style: false,
            config_errors: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupMetadata {
    pub version: String,
    pub timestamp: String,
    pub size: u64,
    pub compressed_size: u64,
    pub checksum: String,
    pub compressed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3BackupObject {
    pub key: String,
    pub size: u64,
    pub last_modified: String,
}

pub(crate) fn validate_backup_key(key: &str) -> XResult<()> {
    if key.is_empty()
        || key.starts_with('/')
        || key.contains("..")
        || key.contains('\\')
        || key.chars().any(|c| c.is_control())
    {
        return Err(XQueueError::Validation(format!(
            "Invalid S3 backup key: '{key}'"
        )));
    }
    Ok(())
}

pub(crate) struct TempFileGuard(pub(crate) PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for suffix in ["-wal", "-shm", "-journal"] {
            let p = PathBuf::from(format!("{}{suffix}", self.0.display()));
            let _ = std::fs::remove_file(p);
        }
    }
}
