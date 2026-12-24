//! SQLite queue state, group state, and metric bucket persistence operations.

use super::SqliteStore;
use super::codec::encode_json_blob;
use rusqlite::params;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_engine::persistence::{PersistedGroupState, PersistedQueueState};

impl SqliteStore {
    pub(crate) fn save_queue_state_impl(&self, state: &PersistedQueueState) -> XResult<()> {
        let conn = self.conn.lock();
        let dlq_blob = state.dlq_config.as_ref().map(encode_json_blob);
        let (se, si, ms, sg) = match &state.stall_config {
            Some(sc) => (
                Some(i64::from(sc.enabled)),
                Some(sc.stall_interval),
                Some(sc.max_stalls as i64),
                Some(sc.grace_period),
            ),
            None => (None, None, None, None),
        };
        conn.execute(
            "INSERT OR REPLACE INTO queue_state(
                name, paused, rate_limit, concurrency_limit, concurrency_expires_at,
                rate_limit_duration, rate_limit_expires_at,
                stall_enabled, stall_interval, max_stalls, stall_grace_period, dlq_config
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                state.name,
                i64::from(state.paused),
                state.rate_limit.map(|v| v as i64),
                state.concurrency_limit.map(|v| v as i64),
                state.concurrency_expires_at,
                state.rate_limit_duration,
                state.rate_limit_expires_at,
                se,
                si,
                ms,
                sg,
                dlq_blob
            ],
        )
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) fn delete_queue_state_impl(&self, queue: &str) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute("DELETE FROM queue_state WHERE name = ?1", [queue]);
        let _ = conn.execute("DELETE FROM group_state WHERE queue = ?1", [queue]);
        Ok(())
    }

    pub(crate) fn save_group_state_impl(&self, state: &PersistedGroupState) -> XResult<()> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO group_state(
                queue, group_id, rate_limit, rate_duration, concurrency_limit, concurrency_expires_at, paused
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                state.queue,
                state.group_id,
                state.rate_limit.map(|v| v as i64),
                state.rate_duration,
                state.concurrency_limit.map(|v| v as i64),
                state.concurrency_expires_at,
                i64::from(state.paused)
            ],
        )
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) fn delete_group_state_impl(&self, queue: &str, group_id: &str) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "DELETE FROM group_state WHERE queue = ?1 AND group_id = ?2",
            params![queue, group_id],
        );
        Ok(())
    }

    pub(crate) fn record_metric_bucket_impl(
        &self,
        queue: &str,
        metric_type: &str,
        minute: i64,
        ts: i64,
    ) -> XResult<()> {
        self.record_metric_bucket_n_impl(queue, metric_type, minute, ts, 1)
    }

    pub(crate) fn record_metric_bucket_n_impl(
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
        let cnt = count as i64;
        let mut conn = self.conn.lock();
        let _ = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            tx.prepare_cached(
                "INSERT INTO queue_metric_buckets(queue, type, minute, count) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(queue, type, minute) DO UPDATE SET count = count + excluded.count",
            )?
            .execute(params![queue, metric_type, minute, cnt])?;
            tx.prepare_cached(
                "INSERT INTO queue_metrics_meta(queue, type, total_count, prev_ts, prev_count)
                 VALUES (?1, ?2, ?3, ?4, ?3)
                 ON CONFLICT(queue, type) DO UPDATE SET total_count = total_count + excluded.total_count, prev_ts = excluded.prev_ts, prev_count = total_count + excluded.total_count",
            )?
            .execute(params![queue, metric_type, cnt, ts])?;
            tx.commit()
        })();
        Ok(())
    }
}
