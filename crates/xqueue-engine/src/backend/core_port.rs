//! Core Queue, Query, Management, Queue Control, DLQ, Limits, and Lifecycle Port.

use crate::backend::snapshots::StorageDriverKind;
use crate::events::EventsManager;
use crate::relay_manager::RelayManager;
use crate::streams::JobStreamManager;
use crate::webhooks::WebhookManager;
use crate::workers::WorkerManager;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use xqueue_core::error::XResult;
use xqueue_core::{
    AtomicFlowJobInput, BatchAckOutcome, CompactJobId, DlqConfig, DlqEntry, DlqFilter, DlqStats,
    FieldsToUpdate, Job, JobCounts, JobInput, JobState, KeepJobsPolicy, PlainJobInput, PullOptions,
    QueueLimitsView, StallConfig, TransitionOutcome,
};

pub type PulledBatch = Vec<(Job, Option<String>)>;

#[async_trait]
pub trait CoreBackend: Send + Sync {
    fn driver_kind(&self) -> StorageDriverKind;
    fn events(&self) -> Arc<EventsManager>;
    fn streams(&self) -> Arc<JobStreamManager>;
    fn workers(&self) -> Arc<WorkerManager>;
    fn webhooks(&self) -> Arc<WebhookManager>;
    fn relay(&self) -> Arc<RelayManager>;

    // --- Optional synchronous fast-path hooks (bypass async_trait Box::pin on in-memory/SQLite engines) ---
    fn supports_sync_fast_path(&self) -> bool {
        false
    }
    fn try_push_plain_sync(&self, _queue: &str, _input: PlainJobInput) -> Option<XResult<CompactJobId>> {
        None
    }
    fn try_push_plain_batch_sync(
        &self,
        _queue: &str,
        _inputs: Vec<PlainJobInput>,
    ) -> Option<XResult<Vec<CompactJobId>>> {
        None
    }
    fn try_pull_batch_sync(
        &self,
        _queue: &str,
        _count: usize,
        _opts: PullOptions,
    ) -> Option<XResult<PulledBatch>> {
        None
    }
    #[allow(clippy::too_many_arguments)]
    fn try_pull_batch_encoded_sync(
        &self,
        _queue: &str,
        _count: usize,
        _opts: PullOptions,
        _has_owner: bool,
        _req_id: Option<&str>,
        _out: &mut Vec<u8>,
    ) -> Option<XResult<()>> {
        None
    }
    fn is_queue_shard_contended(&self, _queue: &str) -> bool {
        false
    }
    fn is_proc_shard_contended(&self, _id: &CompactJobId) -> bool {
        false
    }
    fn try_push_sync(&self, _queue: &str, _input: JobInput) -> Option<XResult<CompactJobId>> {
        None
    }
    fn try_push_batch_sync(
        &self,
        _queue: &str,
        _inputs: Vec<JobInput>,
    ) -> Option<XResult<Vec<CompactJobId>>> {
        None
    }
    fn try_push_flow_sync(&self, _jobs: Vec<AtomicFlowJobInput>) -> Option<XResult<Vec<Job>>> {
        None
    }
    fn try_push_flow_encoded_sync(
        &self,
        _jobs: Vec<AtomicFlowJobInput>,
        _req_id: Option<&str>,
        _out: &mut Vec<u8>,
    ) -> Option<XResult<()>> {
        None
    }
    fn try_ack_sync(
        &self,
        _id: &CompactJobId,
        _result_msgpack: Option<Box<[u8]>>,
        _token: Option<&str>,
        _remove_on_complete: Option<KeepJobsPolicy>,
    ) -> Option<XResult<TransitionOutcome>> {
        None
    }
    fn try_ack_batch_sync(
        &self,
        _ids: Vec<CompactJobId>,
        _results: Option<Vec<Option<Box<[u8]>>>>,
        _tokens: Option<Vec<Option<String>>>,
        _remove_on_completes: Option<Vec<Option<KeepJobsPolicy>>>,
    ) -> Option<XResult<BatchAckOutcome>> {
        None
    }
    fn try_ack_batch_plain_sync(
        &self,
        _ids: Vec<CompactJobId>,
        _tokens: Option<&[Option<&str>]>,
        _results: Option<&[Option<&[u8]>]>,
    ) -> Option<XResult<BatchAckOutcome>> {
        None
    }
    fn try_get_state_sync(&self, _id: &CompactJobId) -> Option<JobState> {
        None
    }

    // --- Core ---
    async fn push(&self, queue: &str, input: JobInput) -> XResult<Job>;
    async fn push_batch(&self, queue: &str, inputs: Vec<JobInput>) -> XResult<Vec<CompactJobId>>;
    async fn push_flow(&self, jobs: Vec<AtomicFlowJobInput>) -> XResult<Vec<Job>>;
    async fn pull(&self, queue: &str, opts: PullOptions) -> XResult<Option<(Job, Option<String>)>>;
    async fn pull_batch(
        &self,
        queue: &str,
        count: usize,
        opts: PullOptions,
    ) -> XResult<Vec<(Job, Option<String>)>>;
    async fn ack(
        &self,
        id: &CompactJobId,
        result_msgpack: Option<Box<[u8]>>,
        token: Option<&str>,
        remove_on_complete: Option<KeepJobsPolicy>,
    ) -> XResult<TransitionOutcome>;
    async fn ack_batch(
        &self,
        ids: Vec<CompactJobId>,
        results: Option<Vec<Option<Box<[u8]>>>>,
        tokens: Option<Vec<Option<String>>>,
        remove_on_completes: Option<Vec<Option<KeepJobsPolicy>>>,
    ) -> XResult<BatchAckOutcome>;
    #[allow(clippy::too_many_arguments)]
    async fn fail(
        &self,
        id: &CompactJobId,
        error: Option<String>,
        token: Option<&str>,
        unrecoverable: bool,
        stack: Option<Vec<String>>,
        remove_on_fail: Option<KeepJobsPolicy>,
        retry_delay_ms: Option<i64>,
    ) -> XResult<TransitionOutcome>;

    // --- Query ---
    async fn get_job(&self, id: &CompactJobId) -> XResult<Option<Job>>;
    async fn get_job_by_custom_id(&self, custom_id: &str) -> XResult<Option<Job>>;
    async fn get_state(&self, id: &CompactJobId) -> XResult<JobState>;
    async fn get_result(&self, id: &CompactJobId) -> XResult<Option<Box<[u8]>>>;
    async fn get_jobs(
        &self,
        queue: &str,
        states: Option<Vec<JobState>>,
        offset: usize,
        limit: usize,
        asc: bool,
    ) -> XResult<Vec<Job>>;
    async fn get_job_counts(&self, queue: &str) -> XResult<JobCounts>;
    async fn get_counts_per_priority(&self, queue: &str) -> XResult<HashMap<String, u64>>;
    async fn count(&self, queue: &str) -> XResult<u64>;
    async fn get_progress(&self, id: &CompactJobId) -> XResult<(u8, Option<String>)>;
    async fn get_children_values(&self, id: &CompactJobId) -> XResult<HashMap<String, serde_json::Value>>;
    async fn get_failed_children_values(&self, id: &CompactJobId) -> XResult<HashMap<String, String>>;
    async fn get_ignored_children_failures(&self, id: &CompactJobId) -> XResult<HashMap<String, String>>;
    async fn get_queue_limits(&self, queue: &str, max_jobs: Option<u64>) -> XResult<QueueLimitsView>;
    async fn get_deduplication_job_id(&self, queue: &str, dedup_id: &str) -> XResult<Option<String>>;

    // --- Management ---
    async fn cancel(&self, id: &CompactJobId) -> XResult<()>;
    async fn update_progress(&self, id: &CompactJobId, progress: u8, message: Option<String>) -> XResult<()>;
    async fn update_result(&self, id: &CompactJobId, result_msgpack: Box<[u8]>, token: Option<&str>) -> XResult<bool>;
    async fn update_job_data(&self, id: &CompactJobId, data_msgpack: Box<[u8]>) -> XResult<()>;
    async fn update_parent(&self, child_id: &CompactJobId, parent_id: &CompactJobId) -> XResult<()>;
    async fn change_priority(&self, id: &CompactJobId, priority: f64, lifo: Option<bool>) -> XResult<()>;
    async fn promote(&self, id: &CompactJobId) -> XResult<()>;
    async fn promote_jobs(&self, queue: &str, count: Option<usize>) -> XResult<usize>;
    async fn move_to_delayed(
        &self,
        id: &CompactJobId,
        delay_ms: i64,
        token: Option<&str>,
        fields: Option<FieldsToUpdate>,
        skip_attempt: bool,
    ) -> XResult<()>;
    async fn move_to_wait(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        required_state: Option<JobState>,
        fields: Option<FieldsToUpdate>,
        reset_attempts_made: bool,
        reset_attempts_started: bool,
    ) -> XResult<()>;
    async fn move_to_waiting_children(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        child: Option<(CompactJobId, String)>,
    ) -> XResult<bool>;
    async fn change_delay(&self, id: &CompactJobId, delay_ms: i64, token: Option<&str>) -> XResult<()>;
    async fn discard(&self, id: &CompactJobId, token: Option<&str>) -> XResult<()>;
    async fn wait_job(&self, id: &CompactJobId, timeout_ms: u64) -> XResult<(bool, Option<Box<[u8]>>)>;
    async fn extend_lock(&self, id: &CompactJobId, token: Option<&str>, duration_ms: i64) -> XResult<()>;
    async fn extend_locks(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Vec<String>,
        durations: Vec<i64>,
    ) -> XResult<usize>;
    async fn job_heartbeat(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        duration_ms: Option<i64>,
    ) -> XResult<bool>;
    async fn job_heartbeat_batch(
        &self,
        ids: Vec<CompactJobId>,
        tokens: Option<Vec<Option<String>>>,
    ) -> XResult<(usize, Vec<String>)>;
    async fn remove_child_dependency(&self, id: &CompactJobId) -> XResult<bool>;
    async fn remove_unprocessed_children(&self, id: &CompactJobId) -> XResult<()>;
    async fn remove_deduplication_key(&self, queue: &str, dedup_id: &str) -> XResult<usize>;
    async fn remove_job_deduplication_key(&self, id: &CompactJobId) -> XResult<bool>;

    // --- Queue Control & DLQ & Limits ---
    async fn pause(&self, queue: &str) -> XResult<()>;
    async fn resume(&self, queue: &str) -> XResult<()>;
    async fn is_paused(&self, queue: &str) -> XResult<bool>;
    async fn drain(&self, queue: &str) -> XResult<usize>;
    async fn obliterate(&self, queue: &str, force: bool, count: Option<usize>) -> XResult<()>;
    async fn list_queues(&self) -> XResult<Vec<String>>;
    async fn clean(
        &self,
        queue: &str,
        grace_ms: i64,
        state: Option<JobState>,
        limit: Option<usize>,
    ) -> XResult<Vec<String>>;
    async fn get_dlq(
        &self,
        queue: &str,
        count: Option<usize>,
        filter: Option<DlqFilter>,
    ) -> XResult<Vec<DlqEntry>>;
    async fn get_dlq_stats(&self, queue: &str) -> XResult<DlqStats>;
    async fn retry_dlq(
        &self,
        queue: &str,
        job_id: Option<&CompactJobId>,
        count: Option<usize>,
        filter: Option<DlqFilter>,
    ) -> XResult<usize>;
    async fn purge_dlq(&self, queue: &str) -> XResult<usize>;
    async fn remove_dlq_job(&self, queue: &str, job_id: &CompactJobId) -> XResult<bool>;
    async fn retry_completed(
        &self,
        queue: &str,
        id: Option<&CompactJobId>,
        count: Option<usize>,
        timestamp: Option<i64>,
    ) -> XResult<usize>;
    async fn set_rate_limit(
        &self,
        queue: &str,
        limit: u64,
        duration_ms: Option<i64>,
        ttl_ms: Option<i64>,
    ) -> XResult<()>;
    async fn clear_rate_limit(&self, queue: &str) -> XResult<()>;
    async fn set_concurrency(&self, queue: &str, limit: usize, ttl_seconds: Option<f64>) -> XResult<()>;
    async fn clear_concurrency(&self, queue: &str) -> XResult<()>;
    async fn set_stall_config(&self, queue: &str, config: StallConfig) -> XResult<()>;
    async fn get_stall_config(&self, queue: &str) -> XResult<StallConfig>;
    async fn set_dlq_config(&self, queue: &str, config: DlqConfig) -> XResult<()>;
    async fn get_dlq_config(&self, queue: &str) -> XResult<DlqConfig>;

    // --- Lifecycle ---
    async fn release_client_jobs(&self, client_id: &str) -> XResult<usize>;
    async fn begin_drain(&self);
    async fn flush_persistence(&self) -> XResult<()>;
    async fn shutdown(&self) -> XResult<()>;
}
