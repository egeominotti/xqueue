//! Persisted queue/group state models and startup recovery snapshots.

use xqueue_core::relay::PersistedRelaySnapshot;
use xqueue_core::{
    CompactJobId, CronJob, DlqConfig, DlqEntry, FlowFailureRecord, Job, StallConfig,
};

#[derive(Debug, Clone, Default)]
pub struct PersistedQueueState {
    pub name: String,
    pub paused: bool,
    pub rate_limit: Option<u64>,
    pub rate_limit_duration: Option<i64>,
    pub rate_limit_expires_at: Option<i64>,
    pub concurrency_limit: Option<usize>,
    pub concurrency_expires_at: Option<i64>,
    pub stall_config: Option<StallConfig>,
    pub dlq_config: Option<DlqConfig>,
}

#[derive(Debug, Clone, Default)]
pub struct PersistedGroupState {
    pub queue: String,
    pub group_id: String,
    pub rate_limit: Option<u64>,
    pub rate_duration: Option<i64>,
    pub concurrency_limit: Option<usize>,
    pub concurrency_expires_at: Option<i64>,
    pub paused: bool,
}

#[derive(Debug, Clone, Default)]
pub struct AdmissionPersistence {
    pub retire_generation_id: Option<CompactJobId>,
    pub completion_pins: Vec<CompactJobId>,
}

/// Recovery snapshot loaded from SQLite on boot before network listeners bind.
#[derive(Debug, Clone, Default)]
pub struct RecoverySnapshot {
    pub active_jobs: Vec<Job>,
    pub pending_jobs: Vec<Job>,
    pub dlq_entries: Vec<(String, DlqEntry)>,
    pub completed_ids: Vec<(CompactJobId, String)>,
    pub completed_counts: Vec<(String, u64)>,
    pub dependency_completions: Vec<(CompactJobId, bool)>,
    pub queue_states: Vec<PersistedQueueState>,
    pub group_states: Vec<PersistedGroupState>,
    pub crons: Vec<CronJob>,
    pub flow_failures: Vec<FlowFailureRecord>,
    pub relay: PersistedRelaySnapshot,
}
