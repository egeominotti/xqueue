//! `ShardedMemoryEngine` core state container and constructors.

use crate::backend::{EngineConfig, StorageDriverKind};
use crate::cron::CronScheduler;
use crate::events::EventsManager;
use crate::persistence::{NoopPersistence, PersistenceSink};
use crate::relay_manager::RelayManager;
use crate::shard::{ProcessingShard, QueueShard, ShardedClientJobs, ShardedJobIndex};
use crate::streams::JobStreamManager;
use crate::waiters::WaiterManager;
use crate::webhooks::WebhookManager;
use crate::workers::WorkerManager;
use ahash::AHashMap;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use tokio::sync::Notify;
use xqueue_core::dedup::{
    BoundedFifoSet, DependencyCompletionTracker, LruMap, RemovedResultsRing,
};
use xqueue_core::metrics::{LatencyHistogram, ThroughputTracker};
use xqueue_core::{CompactJobId, JobLogEntry, JobRecord, SymbolInterner, now_ms};

pub struct ShardedMemoryEngine {
    pub(crate) config: EngineConfig,
    pub(crate) driver_kind: StorageDriverKind,
    pub(crate) started_at_ms: i64,
    pub(crate) interner: Arc<SymbolInterner>,
    pub(crate) shards: Vec<RwLock<QueueShard>>,
    pub(crate) processing_shards: Vec<RwLock<ProcessingShard>>,
    pub(crate) job_index: ShardedJobIndex,
    pub(crate) completed_jobs: RwLock<BoundedFifoSet<CompactJobId>>,
    pub(crate) completed_job_snapshots: RwLock<LruMap<CompactJobId, JobRecord>>,
    pub(crate) dep_completions: RwLock<DependencyCompletionTracker>,
    pub(crate) job_results: RwLock<LruMap<CompactJobId, Box<[u8]>>>,
    /// Retained child results for `GetChildrenValues` even when child had `removeOnComplete: true`.
    pub(crate) dependency_results: RwLock<LruMap<CompactJobId, Box<[u8]>>>,
    pub(crate) removed_results: Mutex<RemovedResultsRing>,
    pub(crate) custom_id_map: RwLock<LruMap<String, CompactJobId>>,
    pub(crate) job_logs: RwLock<LruMap<CompactJobId, Vec<JobLogEntry>>>,
    /// Flow child-failure recorded errors (`parentId -> { "childQueue:childId" -> error }`).
    pub(crate) failed_children_values: RwLock<AHashMap<CompactJobId, HashMap<String, String>>>,
    pub(crate) ignored_children_failures: RwLock<AHashMap<CompactJobId, HashMap<String, String>>>,
    /// `parentId -> set<childId>` for `GetChildrenValues` lookup.
    pub(crate) parent_children_map: RwLock<AHashMap<CompactJobId, Vec<(CompactJobId, String)>>>,
    /// Waiters parked in `WaitJob(id)` notified on job terminal transition.
    pub(crate) wait_job_notifiers: DashMap<CompactJobId, Vec<Arc<Notify>>, ahash::RandomState>,
    /// Sharded client connection -> active job IDs for disconnect release.
    pub(crate) client_jobs: ShardedClientJobs,
    pub(crate) persistence: Arc<dyn PersistenceSink>,
    pub(crate) events: Arc<EventsManager>,
    pub(crate) streams: Arc<JobStreamManager>,
    pub(crate) waiters: Arc<WaiterManager>,
    pub(crate) workers: Arc<WorkerManager>,
    pub(crate) webhooks: Arc<WebhookManager>,
    pub(crate) relay: Arc<RelayManager>,
    pub(crate) crons: Arc<CronScheduler>,
    pub(crate) throughput: ThroughputTracker,
    pub(crate) push_latency: LatencyHistogram,
    pub(crate) pull_latency: LatencyHistogram,
    pub(crate) ack_latency: LatencyHistogram,
    pub(crate) reverse_dep_edges: AtomicUsize,
    pub(crate) shard_reverse_deps: Vec<AtomicUsize>,
    pub(crate) has_deferred_failure: AtomicBool,
    pub(crate) draining: AtomicBool,
}

impl ShardedMemoryEngine {
    pub fn new_in_memory(config: EngineConfig) -> Self {
        Self::with_persistence(
            config,
            StorageDriverKind::Memory,
            Arc::new(NoopPersistence),
        )
    }

    pub fn with_persistence(
        mut config: EngineConfig,
        driver_kind: StorageDriverKind,
        persistence: Arc<dyn PersistenceSink>,
    ) -> Self {
        config.shard_count = config.shard_count.next_power_of_two().clamp(4, 64);
        let started_at_ms = now_ms();
        let shards = (0..config.shard_count)
            .map(|_| RwLock::new(QueueShard::new()))
            .collect();
        let shard_reverse_deps = (0..config.shard_count)
            .map(|_| AtomicUsize::new(0))
            .collect();
        let processing_shards = (0..config.shard_count)
            .map(|_| RwLock::new(ProcessingShard::new()))
            .collect();
        let job_index = ShardedJobIndex::new(config.shard_count);
        let interner = Arc::new(SymbolInterner::new());
        let events = Arc::new(EventsManager::with_interner(Arc::clone(&interner)));
        let streams = Arc::new(JobStreamManager::new());
        let waiters = Arc::new(WaiterManager::new());
        let workers = Arc::new(WorkerManager::new(config.worker_timeout_ms));
        let webhooks = Arc::new(WebhookManager::new(
            config.webhook_validate_urls,
            config.webhook_max_retries,
            config.webhook_retry_delay_ms,
        ));
        let relay = Arc::new(RelayManager::new(Arc::clone(&persistence)));
        let crons = Arc::new(CronScheduler::new());

        Self {
            completed_jobs: RwLock::new(BoundedFifoSet::new(config.max_completed_jobs)),
            completed_job_snapshots: RwLock::new(LruMap::new(config.max_completed_jobs.min(10_000))),
            dep_completions: RwLock::new(DependencyCompletionTracker::new(
                config.max_completed_jobs,
            )),
            job_results: RwLock::new(LruMap::new(10_000)),
            dependency_results: RwLock::new(LruMap::new(10_000)),
            removed_results: Mutex::new(RemovedResultsRing::new(
                config.removed_result_retention_ms,
                config.max_removed_results,
            )),
            custom_id_map: RwLock::new(LruMap::new(50_000)),
            job_logs: RwLock::new(LruMap::new(10_000)),
            failed_children_values: RwLock::new(AHashMap::new()),
            ignored_children_failures: RwLock::new(AHashMap::new()),
            parent_children_map: RwLock::new(AHashMap::new()),
            wait_job_notifiers: DashMap::with_hasher(ahash::RandomState::new()),
            client_jobs: ShardedClientJobs::new(),
            config,
            driver_kind,
            started_at_ms,
            interner,
            shards,
            processing_shards,
            job_index,
            persistence,
            events,
            streams,
            waiters,
            workers,
            webhooks,
            relay,
            crons,
            throughput: ThroughputTracker::new(started_at_ms),
            push_latency: LatencyHistogram::new(),
            pull_latency: LatencyHistogram::new(),
            ack_latency: LatencyHistogram::new(),
            reverse_dep_edges: AtomicUsize::new(0),
            shard_reverse_deps,
            has_deferred_failure: AtomicBool::new(false),
            draining: AtomicBool::new(false),
        }
    }
}
