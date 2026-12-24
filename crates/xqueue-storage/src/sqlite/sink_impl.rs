//! `PersistenceSink` trait adapter delegating to modular `SqliteStore` operations.

use super::SqliteStore;
use super::recovery_jobs::load_recovery_jobs;
use super::recovery_meta::load_recovery_meta;
use super::recovery_relay::load_recovery_relay;
use xqueue_core::error::XResult;
use xqueue_core::relay::{RelayInboxEntry, RelayNodeInfo, RelayRetainedEntry};
use xqueue_core::{
    CompactJobId, CronJob, DlqEntry, FlowFailureRecord, Job, JobState, StorageHealthStatus,
};
use xqueue_engine::persistence::{
    AdmissionPersistence, PersistedGroupState, PersistedQueueState, PersistenceSink,
    RecoverySnapshot,
};

impl PersistenceSink for SqliteStore {
    fn is_persistent(&self) -> bool {
        true
    }

    fn insert_job(
        &self,
        job: &Job,
        durable: bool,
        admission: Option<&AdmissionPersistence>,
    ) -> XResult<()> {
        self.insert_job_impl(job, durable, admission)
    }

    fn insert_jobs_batch(&self, jobs: &[Job], durable: bool) -> XResult<()> {
        self.insert_jobs_batch_impl(jobs, durable)
    }

    fn insert_flow_atomic(&self, jobs: &[Job], completion_pins: &[CompactJobId]) -> XResult<()> {
        self.insert_flow_atomic_impl(jobs, completion_pins)
    }

    fn replace_job(&self, old_id: &CompactJobId, new_job: &Job) -> XResult<()> {
        self.replace_job_impl(old_id, new_job)
    }

    fn mark_active(
        &self,
        job_id: &CompactJobId,
        started_at: i64,
        processed_by: Option<&str>,
        attempts_started: u32,
    ) -> XResult<()> {
        self.mark_active_impl(job_id, started_at, processed_by, attempts_started)
    }

    fn mark_active_batch(
        &self,
        updates: &[(CompactJobId, i64, Option<String>, u32)],
    ) -> XResult<()> {
        self.mark_active_batch_impl(updates)
    }

    fn mark_released(&self, job_id: &CompactJobId) -> XResult<()> {
        self.mark_released_impl(job_id)
    }

    fn mark_waiting_children(&self, job_id: &CompactJobId, manually_parked: bool) -> XResult<()> {
        self.mark_waiting_children_impl(job_id, manually_parked)
    }

    fn mark_completed(
        &self,
        job_id: &CompactJobId,
        queue: &str,
        completed_at: i64,
        result_msgpack: Option<&[u8]>,
        remove_on_complete: bool,
        pin_dep_completion: bool,
    ) -> XResult<()> {
        self.mark_completed_impl(job_id, queue, completed_at, result_msgpack, remove_on_complete, pin_dep_completion)
    }

    fn mark_completed_batch(
        &self,
        items: &[(CompactJobId, String, i64, Option<Box<[u8]>>, bool, bool)],
    ) -> XResult<()> {
        self.mark_completed_batch_impl(items)
    }

    fn commit_failed_job(
        &self,
        job_id: &CompactJobId,
        queue: &str,
        dlq_entry: Option<&DlqEntry>,
        flow_failure: Option<&FlowFailureRecord>,
    ) -> XResult<()> {
        self.commit_failed_job_impl(job_id, queue, dlq_entry, flow_failure)
    }

    fn update_for_retry(&self, job: &Job) -> XResult<()> {
        self.update_for_retry_impl(job)
    }

    fn update_job_full(&self, job: &Job, state: JobState) -> XResult<()> {
        self.update_job_full_impl(job, state)
    }

    fn update_job_checkpoint(
        &self,
        job_id: &CompactJobId,
        checkpoint_msgpack: Option<&[u8]>,
    ) -> XResult<()> {
        self.update_job_checkpoint_impl(job_id, checkpoint_msgpack)
    }

    fn delete_job(
        &self,
        job_id: &CompactJobId,
        keep_dep_completion_queue: Option<&str>,
    ) -> XResult<()> {
        self.delete_job_impl(job_id, keep_dep_completion_queue)
    }

    fn delete_jobs_by_queue(&self, queue: &str) -> XResult<()> {
        self.delete_jobs_by_queue_impl(queue)
    }

    fn delete_dlq_entry(&self, queue: &str, job_id: &CompactJobId) -> XResult<()> {
        self.delete_dlq_entry_impl(queue, job_id)
    }

    fn clear_dlq(&self, queue: &str) -> XResult<()> {
        self.clear_dlq_impl(queue)
    }

    fn delete_flow_failure(&self, parent_id: &CompactJobId, child_id: &CompactJobId) -> XResult<()> {
        self.delete_flow_failure_impl(parent_id, child_id)
    }

    fn save_queue_state(&self, state: &PersistedQueueState) -> XResult<()> {
        self.save_queue_state_impl(state)
    }

    fn delete_queue_state(&self, queue: &str) -> XResult<()> {
        self.delete_queue_state_impl(queue)
    }

    fn save_group_state(&self, state: &PersistedGroupState) -> XResult<()> {
        self.save_group_state_impl(state)
    }

    fn delete_group_state(&self, queue: &str, group_id: &str) -> XResult<()> {
        self.delete_group_state_impl(queue, group_id)
    }

    fn save_cron(&self, cron: &CronJob) -> XResult<()> {
        self.save_cron_impl(cron)
    }

    fn delete_cron(&self, name: &str) -> XResult<()> {
        self.delete_cron_impl(name)
    }

    fn record_metric_bucket(
        &self,
        queue: &str,
        metric_type: &str,
        minute: i64,
        ts: i64,
    ) -> XResult<()> {
        self.record_metric_bucket_impl(queue, metric_type, minute, ts)
    }

    fn record_metric_bucket_n(
        &self,
        queue: &str,
        metric_type: &str,
        minute: i64,
        ts: i64,
        count: u64,
    ) -> XResult<()> {
        self.record_metric_bucket_n_impl(queue, metric_type, minute, ts, count)
    }

    fn load_job(&self, job_id: &CompactJobId) -> XResult<Option<Job>> {
        self.load_job_impl(job_id)
    }

    fn load_job_result(&self, job_id: &CompactJobId) -> XResult<Option<Box<[u8]>>> {
        self.load_job_result_impl(job_id)
    }

    fn load_completed_count(&self, queue: &str) -> XResult<Option<u64>> {
        self.load_completed_count_impl(queue)
    }

    fn load_recovery_snapshot(&self, max_completed_jobs: usize) -> XResult<RecoverySnapshot> {
        let conn = self.conn.lock();
        let mut snap = RecoverySnapshot::default();
        load_recovery_jobs(&conn, max_completed_jobs, &mut snap)?;
        load_recovery_meta(&conn, &mut snap)?;
        load_recovery_relay(&conn, &mut snap)?;
        Ok(snap)
    }

    fn persist_relay_register_node(
        &self,
        ns: &str,
        node_id: &str,
        info: &RelayNodeInfo,
        registered_at: i64,
        lease_until: i64,
        inbox_max_length: usize,
    ) -> XResult<()> {
        self.persist_relay_register_node_impl(
            ns,
            node_id,
            info,
            registered_at,
            lease_until,
            inbox_max_length,
        )
    }

    fn persist_relay_heartbeat(
        &self,
        ns: &str,
        node_id: &str,
        lease_until: i64,
        last_hb: i64,
    ) -> XResult<()> {
        self.persist_relay_heartbeat_impl(ns, node_id, lease_until, last_hb)
    }

    fn persist_relay_unregister_node(&self, ns: &str, node_id: &str) -> XResult<()> {
        self.persist_relay_unregister_node_impl(ns, node_id)
    }

    fn persist_relay_subscription_add(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<()> {
        self.persist_relay_subscription_add_impl(ns, node_id, endpoint_id, pattern)
    }

    fn persist_relay_subscription_remove(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: Option<&str>,
    ) -> XResult<()> {
        self.persist_relay_subscription_remove_impl(ns, node_id, endpoint_id, pattern)
    }

    fn persist_relay_publish(
        &self,
        ns: &str,
        retained: Option<&RelayRetainedEntry>,
        deliveries: &[(String, RelayInboxEntry, u64, usize)],
    ) -> XResult<()> {
        self.persist_relay_publish_impl(ns, retained, deliveries)
    }

    fn persist_relay_ack(&self, ns: &str, node_id: &str, up_to_seq: u64) -> XResult<()> {
        self.persist_relay_ack_impl(ns, node_id, up_to_seq)
    }

    fn persist_relay_delete_retained(&self, ns: &str, topic: &str) -> XResult<()> {
        self.persist_relay_delete_retained_impl(ns, topic)
    }

    fn flush(&self) -> XResult<()> {
        self.flush_buffer_now()
    }

    fn pending_writes(&self) -> usize {
        self.buffer.0.lock().pending.len()
    }

    fn database_size_bytes(&self) -> Option<u64> {
        std::fs::metadata(&self.path).ok().map(|m| m.len())
    }

    fn storage_status(&self) -> StorageHealthStatus {
        self.health.lock().clone()
    }

    fn close(&self) -> XResult<()> {
        self.close_impl()
    }
}
