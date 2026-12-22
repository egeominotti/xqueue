//! PostgreSQL queue rate-limit, concurrency, stall config, and DLQ config operations.

use super::PostgresEngine;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{DlqConfig, StallConfig, now_ms};

impl PostgresEngine {
    pub(crate) async fn set_rate_limit_impl(
        &self,
        queue: &str,
        limit: u64,
        duration_ms: Option<i64>,
        ttl_ms: Option<i64>,
    ) -> XResult<()> {
        let dur = duration_ms.filter(|&d| d > 0).unwrap_or(1000);
        let exp = ttl_ms.filter(|&t| t > 0).map(|t| now_ms().saturating_add(t));
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO bunqueue_queue_state(namespace, queue, rate_limit, rate_duration_ms, rate_expires_at, rate_count, rate_window_started_at)
                 VALUES ($1, $2, $3, $4, $5, 0, $6)
                 ON CONFLICT(namespace, queue) DO UPDATE SET
                   rate_limit = excluded.rate_limit,
                   rate_duration_ms = excluded.rate_duration_ms,
                   rate_expires_at = excluded.rate_expires_at,
                   rate_count = 0,
                   rate_window_started_at = excluded.rate_window_started_at",
                &[
                    &self.config.namespace,
                    &queue,
                    &(limit as i64),
                    &dur,
                    &exp,
                    &now_ms(),
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn clear_rate_limit_impl(&self, queue: &str) -> XResult<()> {
        let client = self.get_conn().await?;
        let _ = client
            .execute(
                "UPDATE bunqueue_queue_state SET rate_limit = NULL, rate_duration_ms = NULL, rate_expires_at = NULL
                 WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await;
        Ok(())
    }

    pub(crate) async fn set_concurrency_impl(
        &self,
        queue: &str,
        limit: usize,
        ttl_seconds: Option<f64>,
    ) -> XResult<()> {
        let exp = ttl_seconds
            .filter(|t| t.is_finite() && *t > 0.0)
            .map(|s| now_ms().saturating_add((s * 1000.0).floor() as i64));
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO bunqueue_queue_state(namespace, queue, concurrency_limit, concurrency_expires_at)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT(namespace, queue) DO UPDATE SET concurrency_limit = excluded.concurrency_limit, concurrency_expires_at = excluded.concurrency_expires_at",
                &[&self.config.namespace, &queue, &(limit as i32), &exp],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn clear_concurrency_impl(&self, queue: &str) -> XResult<()> {
        let client = self.get_conn().await?;
        let _ = client
            .execute(
                "UPDATE bunqueue_queue_state SET concurrency_limit = NULL, concurrency_expires_at = NULL
                 WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await;
        Ok(())
    }

    pub(crate) async fn set_stall_config_impl(
        &self,
        queue: &str,
        config: StallConfig,
    ) -> XResult<()> {
        let bytes = encode_js_safe_value(&json_to_rmpv(
            &serde_json::to_value(&config).unwrap_or(serde_json::Value::Null),
        ))?;
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO bunqueue_queue_state(namespace, queue, stall_config) VALUES ($1, $2, $3)
                 ON CONFLICT(namespace, queue) DO UPDATE SET stall_config = excluded.stall_config",
                &[&self.config.namespace, &queue, &bytes],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn get_stall_config_impl(&self, queue: &str) -> XResult<StallConfig> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT stall_config FROM bunqueue_queue_state WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row
            .and_then(|r| r.get::<_, Option<Vec<u8>>>(0))
            .and_then(|b| serde_json::from_value(msgpack_bytes_to_json(&b)).ok())
            .unwrap_or_default())
    }

    pub(crate) async fn set_dlq_config_impl(&self, queue: &str, config: DlqConfig) -> XResult<()> {
        let bytes = encode_js_safe_value(&json_to_rmpv(
            &serde_json::to_value(&config).unwrap_or(serde_json::Value::Null),
        ))?;
        let client = self.get_conn().await?;
        client
            .execute(
                "INSERT INTO bunqueue_queue_state(namespace, queue, dlq_config) VALUES ($1, $2, $3)
                 ON CONFLICT(namespace, queue) DO UPDATE SET dlq_config = excluded.dlq_config",
                &[&self.config.namespace, &queue, &bytes],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) async fn get_dlq_config_impl(&self, queue: &str) -> XResult<DlqConfig> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT dlq_config FROM bunqueue_queue_state WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row
            .and_then(|r| r.get::<_, Option<Vec<u8>>>(0))
            .and_then(|b| serde_json::from_value(msgpack_bytes_to_json(&b)).ok())
            .unwrap_or_default())
    }
}
