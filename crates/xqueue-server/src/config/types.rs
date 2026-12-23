//! Configuration types, defaults, and backend config adapters.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use xqueue_engine::EngineConfig;
use xqueue_storage::postgres::PostgresConfig;
use xqueue_storage::s3_backup::S3BackupConfig;

pub const XQUEUE_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const PROTOCOL_VERSION: u32 = 3;
pub const PROTOCOL_CAPABILITIES: [&str; 2] = ["pipelining", "separate-job-name"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageDriverChoice {
    Auto,
    Memory,
    Sqlite,
    Postgres,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TcpIoEngine {
    Auto,
    IoUring,
    Tokio,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsConfig {
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub ca_file: Option<PathBuf>,
    pub passphrase: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloudConfig {
    pub url: String,
    pub api_key: String,
    pub signing_secret: Option<String>,
    pub instance_id: String,
    pub instance_name: String,
    pub base_interval_ms: u64,
    pub include_job_data: bool,
    pub redact_fields: Vec<String>,
    pub event_filter: Vec<String>,
    pub enable_commands: bool,
    pub use_websocket: bool,
    pub use_http: bool,
    pub buffer_size: usize,
    pub circuit_breaker_threshold: u32,
    pub circuit_breaker_reset_ms: u64,
}

impl Default for CloudConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            api_key: String::new(),
            signing_secret: None,
            instance_id: String::new(),
            instance_name: String::new(),
            base_interval_ms: 15_000,
            include_job_data: true,
            redact_fields: Vec::new(),
            event_filter: Vec::new(),
            enable_commands: true,
            use_websocket: true,
            use_http: true,
            buffer_size: 720,
            circuit_breaker_threshold: 5,
            circuit_breaker_reset_ms: 60_000,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub host: String,
    pub tcp_port: u16,
    pub http_port: u16,
    pub tcp_socket_path: Option<PathBuf>,
    pub http_socket_path: Option<PathBuf>,
    pub tls: Option<TlsConfig>,
    pub auth_tokens: Vec<String>,
    pub cors_origins: Option<Vec<String>>,
    pub require_auth_for_metrics: bool,
    pub metrics_max_queues: usize,
    pub trust_proxy: bool,
    pub trust_proxy_hops: usize,
    pub rate_limit_max_requests: u32,
    pub rate_limit_window_ms: u64,
    pub tcp_max_connections: usize,
    pub tcp_auth_timeout_ms: u64,
    pub tcp_io_engine: TcpIoEngine,
    pub tcp_workers: Option<usize>,
    pub shutdown_timeout_ms: u64,
    pub storage_driver: StorageDriverChoice,
    pub data_path: Option<PathBuf>,
    pub postgres_url: Option<String>,
    pub postgres_namespace: String,
    pub postgres_pool_size: usize,
    pub postgres_lease_duration_ms: i64,
    pub broker_id: String,
    pub shard_count: usize,
    pub write_buffer_size: usize,
    pub write_buffer_flush_ms: u64,
    pub s3_backup: Option<S3BackupConfig>,
    pub cloud: Option<CloudConfig>,
    pub log_level: String,
    pub log_format: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            tcp_port: 6789,
            http_port: 6790,
            tcp_socket_path: None,
            http_socket_path: None,
            tls: None,
            auth_tokens: Vec::new(),
            cors_origins: None,
            require_auth_for_metrics: false,
            metrics_max_queues: 100,
            trust_proxy: false,
            trust_proxy_hops: 1,
            rate_limit_max_requests: 10_000,
            rate_limit_window_ms: 60_000,
            tcp_max_connections: 1_000,
            tcp_auth_timeout_ms: 10_000,
            tcp_io_engine: TcpIoEngine::Auto,
            tcp_workers: None,
            shutdown_timeout_ms: 30_000,
            storage_driver: StorageDriverChoice::Auto,
            data_path: None,
            postgres_url: None,
            postgres_namespace: "default".to_string(),
            postgres_pool_size: 20,
            postgres_lease_duration_ms: 30_000,
            broker_id: format!("xqueue-{}", &xqueue_core::generate_uuid_v7_string()[..12]),
            shard_count: EngineConfig::default().shard_count,
            write_buffer_size: 100,
            write_buffer_flush_ms: 10,
            s3_backup: None,
            cloud: None,
            log_level: "info".to_string(),
            log_format: "pretty".to_string(),
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct CliConfigOverrides {
    pub host: Option<String>,
    pub tcp_port: Option<u16>,
    pub http_port: Option<u16>,
    pub tcp_socket_path: Option<PathBuf>,
    pub http_socket_path: Option<PathBuf>,
    pub data_path: Option<PathBuf>,
    pub storage_driver: Option<String>,
    pub postgres_url: Option<String>,
    pub auth_tokens: Option<Vec<String>>,
    pub tls_cert_file: Option<PathBuf>,
    pub tls_key_file: Option<PathBuf>,
    pub config_file: Option<PathBuf>,
}

impl ServerConfig {
    pub fn effective_driver(&self) -> StorageDriverChoice {
        match self.storage_driver {
            StorageDriverChoice::Auto => {
                if self.postgres_url.is_some() {
                    StorageDriverChoice::Postgres
                } else if self.data_path.is_some() {
                    StorageDriverChoice::Sqlite
                } else {
                    StorageDriverChoice::Memory
                }
            }
            other => other,
        }
    }

    pub fn to_engine_config(&self) -> EngineConfig {
        EngineConfig {
            shard_count: self.shard_count,
            metrics_max_queues: self.metrics_max_queues,
            ..EngineConfig::default()
        }
    }

    pub fn to_postgres_config(&self) -> Option<PostgresConfig> {
        let url = self.postgres_url.as_ref()?;
        let mut pg = PostgresConfig::new(url);
        pg.namespace = self.postgres_namespace.clone();
        pg.broker_id = self.broker_id.clone();
        pg.pool_size = self.postgres_pool_size;
        pg.lease_duration_ms = self.postgres_lease_duration_ms;
        pg.metrics_max_queues = self.metrics_max_queues;
        Some(pg)
    }
}
