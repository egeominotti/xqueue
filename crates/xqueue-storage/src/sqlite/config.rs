//! SQLite WAL persistence configuration and schema version constant.

use std::path::PathBuf;

pub const SQLITE_SCHEMA_VERSION: i64 = 41;

#[derive(Debug, Clone)]
pub struct SqliteConfig {
    pub path: PathBuf,
    pub write_buffer_size: usize,
    pub write_buffer_flush_ms: u64,
}

impl SqliteConfig {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            write_buffer_size: 100,
            write_buffer_flush_ms: 10,
        }
    }
}
