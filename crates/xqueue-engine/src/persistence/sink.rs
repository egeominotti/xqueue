//! Persistence sink port trait and zero-overhead `NoopPersistence` adapter.

use crate::persistence::snapshot::{
    AdmissionPersistence, PersistedGroupState, PersistedQueueState, RecoverySnapshot,
};
use xqueue_core::error::XResult;
use xqueue_core::relay::{RelayInboxEntry, RelayNodeInfo, RelayRetainedEntry};
use xqueue_core::{
    CompactJobId, CronJob, DlqEntry, FlowFailureRecord, Job, JobState, StorageHealthStatus,
};

pub trait PersistenceSink: Send + Sync {
    fn is_persistent(&self) -> bool {
        false
    }

    fn insert_job(
        &self,
        _job: &Job,
        _durable: bool,
        _admission: Option<&AdmissionPersistence>,
    ) -> XResult<()> {
        Ok(())
    }

    fn insert_jobs_batch(&self, _jobs: &[Job], _durable: bool) -> XResult<()> {
        Ok(())
    }

    fn insert_flow_atomic(
        &self,
        _jobs: &[Job],
        _completion_pins: &[CompactJobId],
    ) -> XResult<()> {
        Ok(())
    }

    fn replace_job(&self, _old_id: &CompactJobId, _new_job: &Job) -> XResult<()> {
        Ok(())
    }

    fn mark_active(
        &self,
        _job_id: &CompactJobId,
        _started_at: i64,
        _processed_by: Option<&str>,
        _attempts_started: u32,
    ) -> XResult<()> {
        Ok(())
    }

    fn mark_active_batch(
        &self,
        _updates: &[(CompactJobId, i64, Option<String>, u32)],
    ) -> XResult<()> {
        Ok(())
    }

    fn mark_released(&self, _job_id: &CompactJobId) -> XResult<()> {
        Ok(())
    }

    fn mark_waiting_children(&self, _job_id: &CompactJobId, _manually_parked: bool) -> XResult<()> {
        Ok(())
    }

    fn mark_completed(
        &self,
        _job_id: &CompactJobId,
        _queue: &str,
        _completed_at: i64,
        _result_msgpack: Option<&[u8]>,
        _remove_on_complete: bool,
        _pin_dep_completion: bool,
    ) -> XResult<()> {
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn mark_completed_batch(
        &self,
        _items: &[(CompactJobId, String, i64, Option<Box<[u8]>>, bool, bool)],
    ) -> XResult<()> {
        Ok(())
    }

    fn commit_failed_job(
        &self,
        _job_id: &CompactJobId,
        _queue: &str,
        _dlq_entry: Option<&DlqEntry>,
        _flow_failure: Option<&FlowFailureRecord>,
    ) -> XResult<()> {
        Ok(())
    }

    fn update_for_retry(&self, _job: &Job) -> XResult<()> {
        Ok(())
    }

    fn update_job_full(&self, _job: &Job, _state: JobState) -> XResult<()> {
        Ok(())
    }

    fn update_job_checkpoint(
        &self,
        _job_id: &CompactJobId,
        _checkpoint_msgpack: Option<&[u8]>,
    ) -> XResult<()> {
        Ok(())
    }

    fn delete_job(
        &self,
        _job_id: &CompactJobId,
        _keep_dep_completion_queue: Option<&str>,
    ) -> XResult<()> {
        Ok(())
    }

    fn delete_jobs_by_queue(&self, _queue: &str) -> XResult<()> {
        Ok(())
    }

    fn delete_dlq_entry(&self, _queue: &str, _job_id: &CompactJobId) -> XResult<()> {
        Ok(())
    }

    fn clear_dlq(&self, _queue: &str) -> XResult<()> {
        Ok(())
    }

    fn delete_flow_failure(&self, _parent_id: &CompactJobId, _child_id: &CompactJobId) -> XResult<()> {
        Ok(())
    }

    fn save_queue_state(&self, _state: &PersistedQueueState) -> XResult<()> {
        Ok(())
    }

    fn delete_queue_state(&self, _queue: &str) -> XResult<()> {
        Ok(())
    }

    fn save_group_state(&self, _state: &PersistedGroupState) -> XResult<()> {
        Ok(())
    }

    fn delete_group_state(&self, _queue: &str, _group_id: &str) -> XResult<()> {
        Ok(())
    }

    fn save_cron(&self, _cron: &CronJob) -> XResult<()> {
        Ok(())
    }

    fn delete_cron(&self, _name: &str) -> XResult<()> {
        Ok(())
    }

    fn record_metric_bucket(
        &self,
        _queue: &str,
        _metric_type: &str,
        _minute: i64,
        _ts: i64,
    ) -> XResult<()> {
        Ok(())
    }

    fn record_metric_bucket_n(
        &self,
        queue: &str,
        metric_type: &str,
        minute: i64,
        ts: i64,
        count: u64,
    ) -> XResult<()> {
        if count == 0 {
            return Ok(());
        }
        self.record_metric_bucket(queue, metric_type, minute, ts)
    }

    fn load_job(&self, _job_id: &CompactJobId) -> XResult<Option<Job>> {
        Ok(None)
    }

    fn load_job_result(&self, _job_id: &CompactJobId) -> XResult<Option<Box<[u8]>>> {
        Ok(None)
    }

    fn load_completed_count(&self, _queue: &str) -> XResult<Option<u64>> {
        Ok(None)
    }

    fn load_recovery_snapshot(&self, _max_completed_jobs: usize) -> XResult<RecoverySnapshot> {
        Ok(RecoverySnapshot::default())
    }

    // Relay persistence hooks
    fn persist_relay_register_node(
        &self,
        _ns: &str,
        _node_id: &str,
        _info: &RelayNodeInfo,
        _registered_at: i64,
        _lease_until: i64,
        _inbox_max_length: usize,
    ) -> XResult<()> {
        Ok(())
    }

    fn persist_relay_heartbeat(
        &self,
        _ns: &str,
        _node_id: &str,
        _lease_until: i64,
        _last_hb: i64,
    ) -> XResult<()> {
        Ok(())
    }

    fn persist_relay_unregister_node(&self, _ns: &str, _node_id: &str) -> XResult<()> {
        Ok(())
    }

    fn persist_relay_subscription_add(
        &self,
        _ns: &str,
        _node_id: &str,
        _endpoint_id: &str,
        _pattern: &str,
    ) -> XResult<()> {
        Ok(())
    }

    fn persist_relay_subscription_remove(
        &self,
        _ns: &str,
        _node_id: &str,
        _endpoint_id: &str,
        _pattern: Option<&str>,
    ) -> XResult<()> {
        Ok(())
    }

    fn persist_relay_publish(
        &self,
        _ns: &str,
        _retained: Option<&RelayRetainedEntry>,
        _deliveries: &[(String, RelayInboxEntry, u64, usize)],
    ) -> XResult<()> {
        Ok(())
    }

    fn persist_relay_ack(&self, _ns: &str, _node_id: &str, _up_to_seq: u64) -> XResult<()> {
        Ok(())
    }

    fn persist_relay_delete_retained(&self, _ns: &str, _topic: &str) -> XResult<()> {
        Ok(())
    }

    fn flush(&self) -> XResult<()> {
        Ok(())
    }

    fn pending_writes(&self) -> usize {
        0
    }

    fn database_size_bytes(&self) -> Option<u64> {
        None
    }

    fn storage_status(&self) -> StorageHealthStatus {
        StorageHealthStatus::default()
    }

    fn close(&self) -> XResult<()> {
        Ok(())
    }
}

/// Zero-overhead no-op persistence backend for pure in-memory deployments.
#[derive(Debug, Default)]
pub struct NoopPersistence;

impl PersistenceSink for NoopPersistence {}
