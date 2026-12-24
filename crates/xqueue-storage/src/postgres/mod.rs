//! Active-active Multi-Broker PostgreSQL 17–19 HA `BrokerBackend` (`PostgresEngine`).
//!
//! Uses `deadpool-postgres` + `tokio-postgres` with:
//! - Schema v31 + advisory-locked DDL init & `BOOL_AND` expand-and-contract compatibility check
//! - Authoritative `FOR UPDATE SKIP LOCKED` claims (FIFO/LIFO, grouped, weighted TPM, `tags`, `minWaitMs`, `minWaiting`)
//! - DB `clock_timestamp()` fenced leases (`lease_broker_id`, `lease_broker_session_id`, `lease_token`, `lease_until`)
//! - Broker session heartbeat (`xqueue_brokers`) & active lease recovery sweeper
//! - Atomic single-tx `PUSHF` DAGs, `ACK`/`ACKB`/`FAIL`, `Relay` (`xqueue_relay_*`),
//!   `DashboardOverview.cluster` multi-broker metadata, and `LISTEN/NOTIFY` cross-broker wakeup.

mod ack_batch_fast;
mod ack_ops;
mod codec;
mod codec_bin;
pub mod config;
mod core_backend_impl;
mod cron_ops;
mod cron_tick_ops;
mod dashboard_ops;
mod dlq_ops;
mod fail_ops;
mod flow_failure_ops;
mod flow_propagate_ops;
mod group_admin_ops;
mod group_limits_ops;
mod job_cleanup_ops;
mod limits_ops;
mod listen;
mod lock_ops;
mod logs_ops;
mod logs_streams_ops;
mod manage_ops;
mod monitoring_ops;
mod ops_backend_impl;
mod pull_expiry_ops;
mod pull_fast;
mod pull_group_ops;
mod pull_group_state_ops;
mod pull_ops;
mod push_batch_fast;
mod push_flow_ops;
mod push_flow_validate;
mod push_group_commit;
mod push_ops;
mod query_flow_ops;
mod query_ops;
mod queue_ctrl_ops;
mod reclaim_ops;
mod relay_backend_impl;
mod relay_nodes_ops;
mod relay_pubsub_ops;
mod relay_query_ops;
mod relay_sub_ops;
mod retention_ops;
mod workers_webhooks_ops;

pub use config::PostgresConfig;

use crate::postgres_schema::{
    POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION, POSTGRES_SCHEMA_VERSION, apply_schema,
};
use ahash::{AHashMap, AHashSet};
use deadpool_postgres::{Config as PoolConfig, ManagerConfig, Pool, RecyclingMethod, Runtime};
use parking_lot::{Mutex, RwLock};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::{broadcast, watch};
use tokio_postgres::NoTls;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::metrics::{LatencyHistogram, ThroughputTracker};
use xqueue_core::{StorageHealthStatus, generate_uuid_v7_string, now_ms};
use xqueue_engine::events::EventsManager;
use xqueue_engine::persistence::NoopPersistence;
use xqueue_engine::relay_manager::RelayManager;
use xqueue_engine::streams::{JobStreamManager, JobStreamMessage};
use xqueue_engine::waiters::WaiterManager;
use xqueue_engine::webhooks::WebhookManager;
use xqueue_engine::workers::WorkerManager;

type ClientJobsMap = AHashMap<String, AHashSet<(String, Option<String>)>>;

pub struct PostgresEngine {
    pub(crate) config: PostgresConfig,
    pub(crate) session_id: String,
    pub(crate) started_at_ms: i64,
    pub(crate) pool: Pool,
    pub(crate) push_group_commit: push_group_commit::PgPushGroupCommit,
    pub(crate) events: Arc<EventsManager>,
    pub(crate) streams: Arc<JobStreamManager>,
    pub(crate) pg_stream_hub: RwLock<AHashMap<String, (AtomicU64, broadcast::Sender<JobStreamMessage>)>>,
    pub(crate) waiters: Arc<WaiterManager>,
    pub(crate) client_jobs: RwLock<ClientJobsMap>,
    pub(crate) workers: Arc<WorkerManager>,
    pub(crate) webhooks: Arc<WebhookManager>,
    pub(crate) relay: Arc<RelayManager>,
    pub(crate) throughput: ThroughputTracker,
    pub(crate) push_latency: LatencyHistogram,
    pub(crate) pull_latency: LatencyHistogram,
    pub(crate) ack_latency: LatencyHistogram,
    pub(crate) health: Arc<Mutex<StorageHealthStatus>>,
    pub(crate) draining: AtomicBool,
    pub(crate) bg_shutdown: Mutex<Option<watch::Sender<bool>>>,
}

impl PostgresEngine {
    pub async fn connect(config: PostgresConfig) -> XResult<Arc<Self>> {
        let mut pcfg = PoolConfig::new();
        pcfg.url = Some(config.url.clone());
        pcfg.manager = Some(ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        });
        pcfg.pool = Some(deadpool_postgres::PoolConfig::new(config.pool_size.max(2)));
        let pool = pcfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .map_err(|e| XQueueError::Storage(format!("PG pool create failed: {e}")))?;

        let session_id = generate_uuid_v7_string();
        let started_at_ms = now_ms();

        // Advisory-locked schema initialization & expand-and-contract compatibility check
        {
            let mut client = pool
                .get()
                .await
                .map_err(|e| XQueueError::Storage(format!("PG connect failed: {e}")))?;
            let tx = client
                .transaction()
                .await
                .map_err(|e| XQueueError::Storage(format!("PG init tx failed: {e}")))?;
            tx.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended('xqueue:schema:6:init', 0))",
                &[],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

            // Check expand-and-contract compatibility if table already exists
            let exists: bool = tx
                .query_one(
                    "SELECT to_regclass('xqueue_schema_migrations') IS NOT NULL",
                    &[],
                )
                .await
                .map(|r| r.get(0))
                .unwrap_or(false);
            if exists {
                let compat: Option<bool> = tx
                    .query_one(
                        "SELECT BOOL_AND(min_compatible_version IS NOT NULL AND min_compatible_version > 0 AND min_compatible_version <= $1)
                         FROM xqueue_schema_migrations WHERE version > $1",
                        &[&POSTGRES_SCHEMA_VERSION],
                    )
                    .await
                    .ok()
                    .and_then(|r| r.get(0));
                if compat == Some(false) {
                    return Err(XQueueError::Storage(format!(
                        "PostgreSQL schema is newer than supported version {POSTGRES_SCHEMA_VERSION}"
                    )));
                }
            }

            apply_schema(&tx).await?;
            tx.execute(
                "INSERT INTO xqueue_schema_migrations(version, applied_at, min_compatible_version)
                 VALUES ($1, $2, $3) ON CONFLICT(version) DO NOTHING",
                &[
                    &POSTGRES_SCHEMA_VERSION,
                    &started_at_ms,
                    &POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

            // Register this broker session in `xqueue_brokers`
            tx.execute(
                "INSERT INTO xqueue_brokers(namespace, broker_id, session_id, started_at, heartbeat_at)
                 VALUES ($1, $2, $3, $4, $4)
                 ON CONFLICT(namespace, broker_id) DO UPDATE SET
                   session_id = excluded.session_id,
                   started_at = excluded.started_at,
                   heartbeat_at = excluded.heartbeat_at",
                &[&config.namespace, &config.broker_id, &session_id, &started_at_ms],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }

        let (tx_stop, rx_stop) = watch::channel(false);
        let engine = Arc::new(Self {
            config: config.clone(),
            session_id,
            started_at_ms,
            pool,
            push_group_commit: push_group_commit::PgPushGroupCommit::default(),
            events: Arc::new(EventsManager::new()),
            streams: Arc::new(JobStreamManager::new()),
            pg_stream_hub: RwLock::new(AHashMap::new()),
            waiters: Arc::new(WaiterManager::new()),
            client_jobs: RwLock::new(AHashMap::new()),
            workers: Arc::new(WorkerManager::default()),
            webhooks: Arc::new(WebhookManager::default()),
            relay: Arc::new(RelayManager::new(Arc::new(NoopPersistence))),
            throughput: ThroughputTracker::new(started_at_ms),
            push_latency: LatencyHistogram::new(),
            pull_latency: LatencyHistogram::new(),
            ack_latency: LatencyHistogram::new(),
            health: Arc::new(Mutex::new(StorageHealthStatus::default())),
            draining: AtomicBool::new(false),
            bg_shutdown: Mutex::new(Some(tx_stop)),
        });

        // Start PG background broker heartbeat + expired lease recovery + LISTEN wakeup loop!
        Self::spawn_background_loops(Arc::clone(&engine), rx_stop);

        Ok(engine)
    }

    pub(crate) async fn get_conn(&self) -> XResult<deadpool_postgres::Object> {
        self.pool
            .get()
            .await
            .map_err(|e| XQueueError::Storage(format!("PG pool error: {e}")))
    }

    pub(crate) async fn begin_drain_impl(&self) {
        self.draining.store(true, Ordering::Release);
        self.waiters.notify_all();
    }

    pub(crate) async fn flush_persistence_impl(&self) -> XResult<()> {
        Ok(())
    }

    pub(crate) async fn shutdown_impl(&self) -> XResult<()> {
        self.draining.store(true, Ordering::Release);
        self.waiters.notify_all();
        if let Some(tx) = self.bg_shutdown.lock().take() {
            let _ = tx.send(true);
        }
        if let Ok(client) = self.pool.get().await {
            let _ = client
                .execute(
                    "DELETE FROM xqueue_workers WHERE namespace = $1 AND broker_id = $2 AND broker_session_id = $3",
                    &[&self.config.namespace, &self.config.broker_id, &self.session_id],
                )
                .await;
            let _ = client
                .execute(
                    "DELETE FROM xqueue_brokers WHERE namespace = $1 AND broker_id = $2 AND session_id = $3",
                    &[&self.config.namespace, &self.config.broker_id, &self.session_id],
                )
                .await;
        }
        Ok(())
    }
}
