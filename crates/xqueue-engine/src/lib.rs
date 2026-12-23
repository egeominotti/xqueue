//! High-performance, multi-core sharded broker engine implementing all xqueue
//! queue, group, flow, DLQ, cron, webhook, Relay, streaming, telemetry, and monitoring capabilities.

pub mod backend;
pub mod background;
pub mod cron;
pub mod events;
pub(crate) mod events_compact;
mod events_metrics;
pub mod memory_engine;
pub mod persistence;
pub mod prometheus;
pub mod relay_manager;
pub mod shard;
mod stream_validate;
pub mod streams;
pub mod waiters;
pub mod webhooks;
pub mod workers;

pub use backend::{
    BrokerBackend, BrokerOverviewSnapshot, BrokerStatsSnapshot, CoreBackend,
    DashboardQueueSnapshot, DashboardQueuesEntry, EngineConfig, GlobalMetricsSnapshot,
    MemoryStatsSnapshot, OpsBackend, PrometheusBackupMetrics, RelayBackend, StorageDriverKind,
};
pub use cron::{CronParser, CronScheduler};
pub use events::EventsManager;
pub use memory_engine::ShardedMemoryEngine;
pub use persistence::{NoopPersistence, PersistenceSink, PersistedGroupState, PersistedQueueState};
pub use relay_manager::{RelayConnectionInfo, RelayManager};
pub use streams::JobStreamManager;
pub use webhooks::{WebhookManager, validate_ssrf_url};
pub use workers::WorkerManager;
