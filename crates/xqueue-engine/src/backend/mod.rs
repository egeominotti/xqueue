//! Clean Architecture Interface-Segregated Broker Backend Ports.
//!
//! Splits the full broker contract into cohesive ports (`CoreBackend`, `OpsBackend`,
//! `RelayBackend`) unified by the `BrokerBackend` supertrait (blanket-implemented for any
//! adapter satisfying all three ports).

pub mod core_port;
pub mod ops_port;
pub mod relay_port;
pub mod snapshots;

pub use core_port::CoreBackend;
pub use ops_port::OpsBackend;
pub use relay_port::RelayBackend;
pub use snapshots::{
    BrokerOverviewSnapshot, BrokerStatsSnapshot, DashboardQueueSnapshot, DashboardQueuesEntry,
    EngineConfig, GlobalMetricsSnapshot, MemoryStatsSnapshot, PrometheusBackupMetrics,
    StorageDriverKind,
};

/// Unified supertrait combining all Clean Architecture broker backend ports.
pub trait BrokerBackend: CoreBackend + OpsBackend + RelayBackend + Send + Sync {}

impl<T: CoreBackend + OpsBackend + RelayBackend + Send + Sync> BrokerBackend for T {}
