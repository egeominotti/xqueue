//! Persistent storage backends for `xqueue`:
//! - `SqliteStore`: SQLite WAL schema v41 with double-buffered write-behind `WriteBuffer`,
//!   immediate ACID transactions, and 5-phase startup recovery.
//! - `S3BackupManager`: SigV4 S3 backup & crash-safe restore (`VACUUM INTO`, integrity check,
//!   gzip + SHA-256, metadata-first commit, retention pruning).
//! - `PostgresEngine`: PostgreSQL 17-19 active-active multi-broker HA `BrokerBackend`
//!   (schema v31, `SKIP LOCKED`, DB-clock fenced leases, `LISTEN/NOTIFY`, HA Relay).

pub mod postgres;
pub mod postgres_schema;
pub mod s3_backup;
pub mod sqlite;

pub use postgres::{PostgresConfig, PostgresEngine};
pub use s3_backup::{BackupMetadata, S3BackupConfig, S3BackupManager, S3BackupObject};
pub use sqlite::{SqliteConfig, SqliteStore};
