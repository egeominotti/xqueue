//! `CoreBackend` and `RelayBackend` port adapters for `ShardedMemoryEngine`.

use crate::backend::{CoreBackend, RelayBackend, StorageDriverKind};
use crate::events::EventsManager;
use crate::memory_engine::ShardedMemoryEngine;
use crate::relay_manager::RelayManager;
use crate::streams::JobStreamManager;
use crate::webhooks::WebhookManager;
use crate::workers::WorkerManager;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use xqueue_core::error::XResult;
use xqueue_core::{
    AtomicFlowJobInput, BatchAckOutcome, CompactJobId, DlqConfig, DlqEntry, DlqFilter, DlqStats,
    FailureReason, FieldsToUpdate, Job, JobCounts, JobInput, JobState, KeepJobsPolicy,
    PlainJobInput, PullOptions, QueueLimitsView, StallConfig, TransitionOutcome,
};

#[async_trait]
impl CoreBackend for ShardedMemoryEngine {
    fn driver_kind(&self) -> StorageDriverKind { self.driver_kind }
    fn events(&self) -> Arc<EventsManager> { Arc::clone(&self.events) }
    fn streams(&self) -> Arc<JobStreamManager> { Arc::clone(&self.streams) }
    fn workers(&self) -> Arc<WorkerManager> { Arc::clone(&self.workers) }
    fn webhooks(&self) -> Arc<WebhookManager> { Arc::clone(&self.webhooks) }
    fn relay(&self) -> Arc<RelayManager> { Arc::clone(&self.relay) }

    // --- Sync fast-path hooks ---
    fn supports_sync_fast_path(&self) -> bool { true }
    fn try_push_plain_sync(&self, queue: &str, input: PlainJobInput) -> Option<XResult<CompactJobId>> { Some(self.push_plain_sync(queue, input)) }
    fn try_push_plain_batch_sync(&self, queue: &str, inputs: Vec<PlainJobInput>) -> Option<XResult<Vec<CompactJobId>>> { Some(self.push_plain_batch_sync(queue, inputs)) }
    fn try_pull_batch_sync(&self, queue: &str, count: usize, opts: PullOptions) -> Option<XResult<crate::backend::core_port::PulledBatch>> { self.try_pull_batch_sync_impl(queue, count, opts) }
    fn try_pull_batch_encoded_sync(&self, queue: &str, count: usize, opts: PullOptions, has_owner: bool, req_id: Option<&str>, out: &mut Vec<u8>) -> Option<XResult<()>> { self.try_pull_batch_encoded_sync_impl(queue, count, opts, has_owner, req_id, out) }
    fn is_queue_shard_contended(&self, queue: &str) -> bool { self.is_queue_shard_contended_impl(queue) }
    fn is_proc_shard_contended(&self, id: &CompactJobId) -> bool { self.is_proc_shard_contended_impl(id) }
    fn try_push_sync(&self, queue: &str, input: JobInput) -> Option<XResult<CompactJobId>> {
        if input.durable {
            return None;
        }
        Some(self.push_sync(queue, input).map(|j| j.id))
    }
    fn try_push_batch_sync(&self, queue: &str, inputs: Vec<JobInput>) -> Option<XResult<Vec<CompactJobId>>> {
        if inputs.iter().any(|i| i.durable) {
            return None;
        }
        Some(self.push_batch_sync(queue, inputs))
    }
    fn try_push_flow_sync(&self, jobs: Vec<AtomicFlowJobInput>) -> Option<XResult<Vec<Job>>> {
        (!self.persistence.is_persistent()).then(|| self.push_flow_sync(jobs))
    }
    fn try_push_flow_encoded_sync(&self, jobs: Vec<AtomicFlowJobInput>, req_id: Option<&str>, out: &mut Vec<u8>) -> Option<XResult<()>> {
        self.try_push_flow_encoded_sync_impl(jobs, req_id, out)
    }
    fn try_ack_sync(
        &self,
        id: &CompactJobId,
        result_msgpack: Option<Box<[u8]>>,
        token: Option<&str>,
        remove_on_complete: Option<KeepJobsPolicy>,
    ) -> Option<XResult<TransitionOutcome>> {
        Some(self.ack_sync(id, result_msgpack, token, remove_on_complete))
    }
    fn try_ack_batch_sync(&self, ids: Vec<CompactJobId>, results: Option<Vec<Option<Box<[u8]>>>>, tokens: Option<Vec<Option<String>>>, remove_on_completes: Option<Vec<Option<KeepJobsPolicy>>>) -> Option<XResult<BatchAckOutcome>> {
        Some(self.ack_batch_sync(ids, results, tokens, remove_on_completes))
    }
    fn try_ack_batch_plain_sync(&self, ids: Vec<CompactJobId>, tokens: Option<&[Option<&str>]>, results: Option<&[Option<&[u8]>]>) -> Option<XResult<BatchAckOutcome>> {
        Some(self.ack_batch_plain_sync(ids, tokens, results))
    }
    fn try_get_state_sync(&self, id: &CompactJobId) -> Option<JobState> {
        Some(self.get_state_impl(id))
    }

    // --- Core ---
    async fn push(&self, queue: &str, input: JobInput) -> XResult<Job> { self.push_sync(queue, input) }
    async fn push_batch(&self, queue: &str, inputs: Vec<JobInput>) -> XResult<Vec<CompactJobId>> { self.push_batch_sync(queue, inputs) }
    async fn push_flow(&self, jobs: Vec<AtomicFlowJobInput>) -> XResult<Vec<Job>> { self.push_flow_impl(jobs).await }
    async fn pull(&self, queue: &str, opts: PullOptions) -> XResult<Option<(Job, Option<String>)>> { self.pull_impl(queue, opts).await }
    async fn pull_batch(&self, queue: &str, count: usize, opts: PullOptions) -> XResult<Vec<(Job, Option<String>)>> { self.pull_batch_impl(queue, count, opts).await }
    async fn ack(&self, id: &CompactJobId, result_msgpack: Option<Box<[u8]>>, token: Option<&str>, remove_on_complete: Option<KeepJobsPolicy>) -> XResult<TransitionOutcome> {
        self.ack_sync(id, result_msgpack, token, remove_on_complete)
    }
    async fn ack_batch(&self, ids: Vec<CompactJobId>, results: Option<Vec<Option<Box<[u8]>>>>, tokens: Option<Vec<Option<String>>>, remove_on_completes: Option<Vec<Option<KeepJobsPolicy>>>) -> XResult<BatchAckOutcome> {
        self.ack_batch_sync(ids, results, tokens, remove_on_completes)
    }
    async fn fail(
        &self,
        id: &CompactJobId,
        error: Option<String>,
        token: Option<&str>,
        unrecoverable: bool,
        stack: Option<Vec<String>>,
        remove_on_fail: Option<KeepJobsPolicy>,
        retry_delay_ms: Option<i64>,
    ) -> XResult<TransitionOutcome> {
        self.fail_internal(
            id, error, token, unrecoverable, stack, remove_on_fail, retry_delay_ms,
            FailureReason::ExplicitFail, false,
        ).await
    }

    // --- Query ---
    async fn get_job(&self, id: &CompactJobId) -> XResult<Option<Job>> { self.get_job_impl(id) }
    async fn get_job_by_custom_id(&self, custom_id: &str) -> XResult<Option<Job>> {
        self.get_job_by_custom_id_impl(custom_id)
    }
    async fn get_state(&self, id: &CompactJobId) -> XResult<JobState> { Ok(self.get_state_impl(id)) }
    async fn get_result(&self, id: &CompactJobId) -> XResult<Option<Box<[u8]>>> {
        self.get_result_impl(id)
    }
    async fn get_jobs(
        &self,
        queue: &str,
        states: Option<Vec<JobState>>,
        offset: usize,
        limit: usize,
        asc: bool,
    ) -> XResult<Vec<Job>> {
        self.get_jobs_impl(queue, states, offset, limit, asc)
    }
    async fn get_job_counts(&self, queue: &str) -> XResult<JobCounts> { self.get_job_counts_impl(queue) }
    async fn get_counts_per_priority(&self, queue: &str) -> XResult<HashMap<String, u64>> {
        self.get_counts_per_priority_impl(queue)
    }
    async fn count(&self, queue: &str) -> XResult<u64> { self.count_impl(queue) }
    async fn get_progress(&self, id: &CompactJobId) -> XResult<(u8, Option<String>)> {
        self.get_progress_impl(id)
    }
    async fn get_children_values(&self, id: &CompactJobId) -> XResult<HashMap<String, serde_json::Value>> {
        self.get_children_values_impl(id)
    }
    async fn get_failed_children_values(&self, id: &CompactJobId) -> XResult<HashMap<String, String>> {
        Ok(self.failed_children_values.read().get(id).cloned().unwrap_or_default())
    }
    async fn get_ignored_children_failures(&self, id: &CompactJobId) -> XResult<HashMap<String, String>> {
        Ok(self.ignored_children_failures.read().get(id).cloned().unwrap_or_default())
    }
    async fn get_queue_limits(&self, queue: &str, max_jobs: Option<u64>) -> XResult<QueueLimitsView> {
        self.get_queue_limits_impl(queue, max_jobs)
    }
    async fn get_deduplication_job_id(&self, queue: &str, dedup_id: &str) -> XResult<Option<String>> {
        self.get_deduplication_job_id_impl(queue, dedup_id)
    }

    // --- Management ---
    async fn cancel(&self, id: &CompactJobId) -> XResult<()> { self.cancel_impl(id) }
    async fn update_progress(&self, id: &CompactJobId, progress: u8, message: Option<String>) -> XResult<()> {
        self.update_progress_impl(id, progress, message)
    }
    async fn update_result(&self, id: &CompactJobId, result_msgpack: Box<[u8]>, token: Option<&str>) -> XResult<bool> {
        self.update_result_impl(id, result_msgpack, token)
    }
    async fn update_job_data(&self, id: &CompactJobId, data_msgpack: Box<[u8]>) -> XResult<()> {
        self.update_job_data_impl(id, data_msgpack)
    }
    async fn update_parent(&self, child_id: &CompactJobId, parent_id: &CompactJobId) -> XResult<()> {
        self.update_parent_impl(child_id, parent_id)
    }
    async fn change_priority(&self, id: &CompactJobId, priority: f64, lifo: Option<bool>) -> XResult<()> {
        self.change_priority_impl(id, priority, lifo)
    }
    async fn promote(&self, id: &CompactJobId) -> XResult<()> { self.promote_impl(id) }
    async fn promote_jobs(&self, queue: &str, count: Option<usize>) -> XResult<usize> {
        self.promote_jobs_impl(queue, count)
    }
    async fn move_to_delayed(
        &self,
        id: &CompactJobId,
        delay_ms: i64,
        token: Option<&str>,
        fields: Option<FieldsToUpdate>,
        skip_attempt: bool,
    ) -> XResult<()> {
        self.move_to_delayed_impl(id, delay_ms, token, fields, skip_attempt)
    }
    async fn move_to_wait(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        required_state: Option<JobState>,
        fields: Option<FieldsToUpdate>,
        reset_attempts_made: bool,
        reset_attempts_started: bool,
    ) -> XResult<()> {
        self.move_to_wait_impl(
            id, token, required_state, fields, reset_attempts_made, reset_attempts_started,
        )
    }
    async fn move_to_waiting_children(
        &self,
        id: &CompactJobId,
        token: Option<&str>,
        child: Option<(CompactJobId, String)>,
    ) -> XResult<bool> {
        self.move_to_waiting_children_impl(id, token, child)
    }
    async fn change_delay(&self, id: &CompactJobId, delay_ms: i64, token: Option<&str>) -> XResult<()> {
        self.change_delay_impl(id, delay_ms, token)
    }
    async fn discard(&self, id: &CompactJobId, token: Option<&str>) -> XResult<()> {
        self.discard_impl(id, token)
    }
    async fn wait_job(&self, id: &CompactJobId, timeout_ms: u64) -> XResult<(bool, Option<Box<[u8]>>)> {
        self.wait_job_impl(id, timeout_ms).await
    }
    async fn extend_lock(&self, id: &CompactJobId, token: Option<&str>, duration_ms: i64) -> XResult<()> {
        self.extend_lock_impl(id, token, duration_ms)
    }
    async fn extend_locks(&self, ids: Vec<CompactJobId>, tokens: Vec<String>, durations: Vec<i64>) -> XResult<usize> {
        self.extend_locks_impl(ids, tokens, durations)
    }
    async fn job_heartbeat(&self, id: &CompactJobId, token: Option<&str>, duration_ms: Option<i64>) -> XResult<bool> {
        self.job_heartbeat_impl(id, token, duration_ms)
    }
    async fn job_heartbeat_batch(&self, ids: Vec<CompactJobId>, tokens: Option<Vec<Option<String>>>) -> XResult<(usize, Vec<String>)> {
        self.job_heartbeat_batch_impl(ids, tokens)
    }
    async fn remove_child_dependency(&self, id: &CompactJobId) -> XResult<bool> {
        self.remove_child_dependency_impl(id)
    }
    async fn remove_unprocessed_children(&self, id: &CompactJobId) -> XResult<()> {
        self.remove_unprocessed_children_impl(id)
    }
    async fn remove_deduplication_key(&self, queue: &str, dedup_id: &str) -> XResult<usize> {
        self.remove_deduplication_key_impl(queue, dedup_id)
    }
    async fn remove_job_deduplication_key(&self, id: &CompactJobId) -> XResult<bool> {
        self.remove_job_deduplication_key_impl(id)
    }

    // --- Queue Control & DLQ & Limits ---
    async fn pause(&self, queue: &str) -> XResult<()> { self.pause_impl(queue) }
    async fn resume(&self, queue: &str) -> XResult<()> { self.resume_impl(queue) }
    async fn is_paused(&self, queue: &str) -> XResult<bool> { self.is_paused_impl(queue) }
    async fn drain(&self, queue: &str) -> XResult<usize> { self.drain_impl(queue) }
    async fn obliterate(&self, queue: &str, force: bool, count: Option<usize>) -> XResult<()> {
        self.obliterate_impl(queue, force, count)
    }
    async fn list_queues(&self) -> XResult<Vec<String>> { Ok(self.list_queues_impl()) }
    async fn clean(&self, queue: &str, grace_ms: i64, state: Option<JobState>, limit: Option<usize>) -> XResult<Vec<String>> {
        self.clean_impl(queue, grace_ms, state, limit)
    }
    async fn get_dlq(&self, queue: &str, count: Option<usize>, filter: Option<DlqFilter>) -> XResult<Vec<DlqEntry>> {
        self.get_dlq_impl(queue, count, filter)
    }
    async fn get_dlq_stats(&self, queue: &str) -> XResult<DlqStats> { self.get_dlq_stats_impl(queue) }
    async fn retry_dlq(&self, queue: &str, job_id: Option<&CompactJobId>, count: Option<usize>, filter: Option<DlqFilter>) -> XResult<usize> {
        self.retry_dlq_impl(queue, job_id, count, filter)
    }
    async fn purge_dlq(&self, queue: &str) -> XResult<usize> { self.purge_dlq_impl(queue) }
    async fn remove_dlq_job(&self, queue: &str, job_id: &CompactJobId) -> XResult<bool> {
        self.remove_dlq_job_impl(queue, job_id)
    }
    async fn retry_completed(&self, queue: &str, id: Option<&CompactJobId>, count: Option<usize>, timestamp: Option<i64>) -> XResult<usize> {
        self.retry_completed_impl(queue, id, count, timestamp)
    }
    async fn set_rate_limit(&self, queue: &str, limit: u64, duration_ms: Option<i64>, ttl_ms: Option<i64>) -> XResult<()> {
        self.set_rate_limit_impl(queue, limit, duration_ms, ttl_ms)
    }
    async fn clear_rate_limit(&self, queue: &str) -> XResult<()> { self.clear_rate_limit_impl(queue) }
    async fn set_concurrency(&self, queue: &str, limit: usize, ttl_seconds: Option<f64>) -> XResult<()> {
        self.set_concurrency_impl(queue, limit, ttl_seconds)
    }
    async fn clear_concurrency(&self, queue: &str) -> XResult<()> { self.clear_concurrency_impl(queue) }
    async fn set_stall_config(&self, queue: &str, config: StallConfig) -> XResult<()> {
        self.set_stall_config_impl(queue, config)
    }
    async fn get_stall_config(&self, queue: &str) -> XResult<StallConfig> {
        self.get_stall_config_impl(queue)
    }
    async fn set_dlq_config(&self, queue: &str, config: DlqConfig) -> XResult<()> {
        self.set_dlq_config_impl(queue, config)
    }
    async fn get_dlq_config(&self, queue: &str) -> XResult<DlqConfig> {
        self.get_dlq_config_impl(queue)
    }

    // --- Lifecycle ---
    async fn release_client_jobs(&self, client_id: &str) -> XResult<usize> {
        self.workers.unregister_by_client(client_id);
        self.release_client_jobs_impl(client_id)
    }
    async fn begin_drain(&self) {
        self.draining.store(true, Ordering::Release);
        self.waiters.notify_all();
    }
    async fn flush_persistence(&self) -> XResult<()> { self.persistence.flush() }
    async fn shutdown(&self) -> XResult<()> {
        self.draining.store(true, Ordering::Release);
        self.waiters.notify_all();
        self.persistence.flush()?;
        self.persistence.close()
    }
}

impl RelayBackend for ShardedMemoryEngine {}
