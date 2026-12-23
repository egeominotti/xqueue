//! PostgreSQL multi-broker HA backend configuration.

use xqueue_core::{DEFAULT_LOCK_TTL_MS, generate_uuid_v7_string};

#[derive(Debug, Clone)]
pub struct PostgresConfig {
    pub url: String,
    pub namespace: String,
    pub broker_id: String,
    pub pool_size: usize,
    pub lease_duration_ms: i64,
    pub poll_interval_ms: u64,
    pub statement_timeout_ms: i64,
    pub lock_timeout_ms: i64,
    pub metrics_max_queues: usize,
}

impl PostgresConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            namespace: "default".to_string(),
            broker_id: format!("broker-{}", generate_uuid_v7_string()),
            pool_size: 16,
            lease_duration_ms: DEFAULT_LOCK_TTL_MS,
            poll_interval_ms: 250,
            statement_timeout_ms: 30_000,
            lock_timeout_ms: 5_000,
            metrics_max_queues: 100,
        }
    }
}
