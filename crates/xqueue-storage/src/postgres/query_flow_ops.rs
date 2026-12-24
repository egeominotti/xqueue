//! PostgreSQL flow child values, queue limits, and deduplication lookup queries.

use super::PostgresEngine;
use super::codec::decode_pg_job;
use ahash::AHashSet;
use std::collections::HashMap;
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, QueueLimitsView, now_ms};

impl PostgresEngine {
    /// Read parent's `children_ids` / `depends_on` from `xqueue_jobs.payload` and query
    /// `xqueue_completions` DIRECTLY (no INNER JOIN on `xqueue_jobs`) so `removeOnComplete: true`
    /// children's results are always returned (`completionQueries.ts:99-129`).
    pub(crate) async fn get_children_values_impl(
        &self,
        id: &CompactJobId,
    ) -> XResult<HashMap<String, serde_json::Value>> {
        let client = self.get_conn().await?;
        let parent_row = client
            .query_opt(
                "SELECT payload FROM xqueue_jobs WHERE namespace = $1 AND id = $2",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(prow) = parent_row else {
            return Ok(HashMap::new());
        };
        let parent = decode_pg_job(&prow.get::<_, Vec<u8>>(0))?;
        let mut child_set: AHashSet<String> = AHashSet::new();
        for cid in parent.children_ids.iter().chain(parent.depends_on.iter()) {
            child_set.insert(cid.to_string_owned());
        }
        if child_set.is_empty() {
            return Ok(HashMap::new());
        }
        let child_ids: Vec<String> = child_set.into_iter().collect();
        let rows = client
            .query(
                "SELECT job_id, queue, result FROM xqueue_completions
                 WHERE namespace = $1 AND job_id = ANY($2) AND result IS NOT NULL
                 ORDER BY job_id",
                &[&self.config.namespace, &child_ids],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut out = HashMap::with_capacity(rows.len());
        for r in rows {
            let cid: String = r.get(0);
            let q: String = r.get(1);
            let res: Option<Vec<u8>> = r.get(2);
            if let Some(b) = res {
                out.insert(format!("{q}:{cid}"), msgpack_bytes_to_json(&b));
            }
        }
        Ok(out)
    }

    pub(crate) async fn get_failed_children_values_impl(
        &self,
        id: &CompactJobId,
    ) -> XResult<HashMap<String, String>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT f.child_queue, f.child_id, f.error FROM xqueue_flow_failures AS f
                 WHERE f.namespace = $1 AND f.parent_id = $2 AND f.mode = 'continue'
                   AND NOT EXISTS (
                       SELECT 1 FROM xqueue_dependencies AS d
                       WHERE d.namespace = f.namespace AND d.job_id = f.parent_id AND d.dependency_id = f.child_id
                   )
                 ORDER BY f.created_at, f.child_id",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let q: String = r.get(0);
                let c: String = r.get(1);
                let e: String = r.get(2);
                (format!("{q}:{c}"), e)
            })
            .collect())
    }

    pub(crate) async fn get_ignored_children_failures_impl(
        &self,
        id: &CompactJobId,
    ) -> XResult<HashMap<String, String>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT f.child_queue, f.child_id, f.error FROM xqueue_flow_failures AS f
                 WHERE f.namespace = $1 AND f.parent_id = $2 AND f.mode = 'ignore'
                   AND NOT EXISTS (
                       SELECT 1 FROM xqueue_dependencies AS d
                       WHERE d.namespace = f.namespace AND d.job_id = f.parent_id AND d.dependency_id = f.child_id
                   )
                 ORDER BY f.created_at, f.child_id",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let q: String = r.get(0);
                let c: String = r.get(1);
                let e: String = r.get(2);
                (format!("{q}:{c}"), e)
            })
            .collect())
    }

    pub(crate) async fn get_queue_limits_impl(
        &self,
        queue: &str,
        _max_jobs: Option<u64>,
    ) -> XResult<QueueLimitsView> {
        let now = now_ms();
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT rate_limit, rate_expires_at, concurrency_limit, concurrency_expires_at
                 FROM xqueue_queue_state WHERE namespace = $1 AND queue = $2",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(match row {
            Some(r) => {
                let rate_exp: Option<i64> = r.get(1);
                let rate_limit = r
                    .get::<_, Option<i64>>(0)
                    .filter(|_| rate_exp.is_none_or(|e| e > now))
                    .map(|v| v as u64);
                let conc_exp: Option<i64> = r.get(3);
                let concurrency_limit = r
                    .get::<_, Option<i32>>(2)
                    .filter(|_| conc_exp.is_none_or(|e| e > now))
                    .map(|v| v as usize);
                QueueLimitsView {
                    rate_limit,
                    rate_limit_ttl: 0,
                    concurrency_limit,
                    maxed: false,
                }
            }
            None => QueueLimitsView::default(),
        })
    }

    pub(crate) async fn get_deduplication_job_id_impl(
        &self,
        queue: &str,
        dedup_id: &str,
    ) -> XResult<Option<String>> {
        let now = now_ms();
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT id FROM xqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND unique_key = $3
                   AND (unique_expires_at IS NULL OR unique_expires_at > $4)
                   AND state IN ('waiting','prioritized','delayed','waiting-children','active')",
                &[&self.config.namespace, &queue, &dedup_id, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row.map(|r| r.get(0)))
    }
}
