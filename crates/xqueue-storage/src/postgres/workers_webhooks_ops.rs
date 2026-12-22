//! PostgreSQL worker registration/heartbeat and webhook management operations.

use super::PostgresEngine;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{Webhook, WorkerInfo, now_ms};

impl PostgresEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn register_worker_impl(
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
        let info = self.workers.register(
            worker_id,
            xqueue_core::validation::validate_worker_name(&name)?,
            queues.clone(),
            concurrency,
            hostname,
            pid,
            started_at,
            client_id.clone(),
        );
        let bytes = encode_js_safe_value(&json_to_rmpv(
            &serde_json::to_value(&info).unwrap_or(serde_json::Value::Null),
        ))?;
        let client = self.get_conn().await?;
        let _ = client
            .execute(
                "INSERT INTO bunqueue_workers(namespace, id, broker_id, broker_session_id, client_id, queues, payload, last_seen)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT(namespace, id) DO UPDATE SET last_seen = excluded.last_seen, payload = excluded.payload",
                &[
                    &self.config.namespace,
                    &info.id,
                    &self.config.broker_id,
                    &self.session_id,
                    &client_id,
                    &queues,
                    &bytes,
                    &info.last_seen,
                ],
            )
            .await;
        Ok(info)
    }

    pub(crate) async fn unregister_worker_impl(&self, worker_id: &str) -> XResult<bool> {
        let local = self.workers.unregister(worker_id);
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "DELETE FROM bunqueue_workers WHERE namespace = $1 AND id = $2",
                &[&self.config.namespace, &worker_id],
            )
            .await
            .unwrap_or(0);
        Ok(local || n > 0)
    }

    pub(crate) async fn worker_heartbeat_impl(
        &self,
        worker_id: &str,
        active_jobs: Option<u64>,
        processed: Option<u64>,
        failed: Option<u64>,
    ) -> XResult<bool> {
        let ok = self
            .workers
            .heartbeat(worker_id, active_jobs, processed, failed);
        let client = self.get_conn().await?;
        let _ = client
            .execute(
                "UPDATE bunqueue_workers SET last_seen = $1 WHERE namespace = $2 AND id = $3",
                &[&now_ms(), &self.config.namespace, &worker_id],
            )
            .await;
        Ok(ok)
    }

    pub(crate) async fn list_workers_impl(&self) -> XResult<Vec<(WorkerInfo, bool)>> {
        let client = self.get_conn().await?;
        let now = now_ms();
        let rows = client
            .query(
                "SELECT payload, last_seen FROM bunqueue_workers WHERE namespace = $1",
                &[&self.config.namespace],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let b: Vec<u8> = r.get(0);
            let ls: i64 = r.get(1);
            if let Ok(mut w) = serde_json::from_value::<WorkerInfo>(msgpack_bytes_to_json(&b)) {
                w.last_seen = ls;
                let active = now.saturating_sub(ls) < 30_000;
                out.push((w, active));
            }
        }
        Ok(out)
    }

    pub(crate) async fn add_webhook_impl(
        &self,
        url: String,
        events: Vec<String>,
        queue: Option<String>,
        secret: Option<String>,
    ) -> XResult<Webhook> {
        self.webhooks.add(url, events, queue, secret)
    }

    pub(crate) async fn remove_webhook_impl(&self, id: &str) -> XResult<bool> {
        Ok(self.webhooks.remove(id))
    }

    pub(crate) async fn list_webhooks_impl(&self) -> XResult<Vec<Webhook>> {
        Ok(self.webhooks.list())
    }

    pub(crate) async fn set_webhook_enabled_impl(&self, id: &str, enabled: bool) -> XResult<bool> {
        Ok(self.webhooks.set_enabled(id, enabled))
    }
}
