//! Worker registry and webhook CRUD operations on `ShardedMemoryEngine`.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::XResult;
use xqueue_core::{Webhook, WorkerInfo};

impl ShardedMemoryEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn register_worker_impl(
        &self,
        worker_id: Option<String>,
        name: String,
        queues: Vec<String>,
        concurrency: usize,
        hostname: Option<String>,
        pid: Option<u32>,
        started_at: Option<i64>,
        client_id: Option<String>,
    ) -> XResult<WorkerInfo> {
        let valid_name = xqueue_core::validation::validate_worker_name(&name)?;
        Ok(self.workers.register(
            worker_id,
            valid_name,
            queues,
            concurrency,
            hostname,
            pid,
            started_at,
            client_id,
        ))
    }

    pub(crate) fn unregister_worker_impl(&self, worker_id: &str) -> bool {
        self.workers.unregister(worker_id)
    }

    pub(crate) fn worker_heartbeat_impl(
        &self,
        worker_id: &str,
        active_jobs: Option<u64>,
        processed: Option<u64>,
        failed: Option<u64>,
    ) -> bool {
        self.workers
            .heartbeat(worker_id, active_jobs, processed, failed)
    }

    pub(crate) fn list_workers_impl(&self) -> Vec<(WorkerInfo, bool)> {
        self.workers.list()
    }

    pub(crate) fn add_webhook_impl(
        &self,
        url: String,
        events: Vec<String>,
        queue: Option<String>,
        secret: Option<String>,
    ) -> XResult<Webhook> {
        self.webhooks.add(url, events, queue, secret)
    }

    pub(crate) fn remove_webhook_impl(&self, id: &str) -> bool {
        self.webhooks.remove(id)
    }

    pub(crate) fn list_webhooks_impl(&self) -> Vec<Webhook> {
        self.webhooks.list()
    }

    pub(crate) fn set_webhook_enabled_impl(&self, id: &str, enabled: bool) -> bool {
        self.webhooks.set_enabled(id, enabled)
    }
}
