//! Edge Store-and-Forward `Forwarder` using local SQLite WAL buffer and deterministic custom IDs.

use crate::queue::{AddJobOptions, Queue};
use crate::transport::ClientTransport;
use parking_lot::Mutex;
use rusqlite::{Connection, params};
use std::path::Path;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::now_ms;

/// Edge Store-and-Forward `Forwarder` using local SQLite WAL buffer + deterministic
/// `fwd:<queue>:<localId>` custom ID deduplication on remote broker push!
pub struct Forwarder {
    conn: Mutex<Connection>,
    transport: ClientTransport,
}

impl Forwarder {
    pub fn open(local_db_path: &Path, transport: ClientTransport) -> XResult<Self> {
        let conn = Connection::open(local_db_path)
            .map_err(|e| XQueueError::Storage(format!("Forwarder DB open failed: {e}")))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE IF NOT EXISTS forwarder_outbox (
                local_id TEXT PRIMARY KEY,
                queue TEXT NOT NULL,
                name TEXT NOT NULL,
                data_json TEXT NOT NULL,
                created_at INTEGER NOT NULL
             );",
        )
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(Self {
            conn: Mutex::new(conn),
            transport,
        })
    }

    /// Persist a job locally into the durable outbox; returns deterministic `fwd:<queue>:<localId>`.
    pub fn enqueue_local(
        &self,
        queue: &str,
        name: &str,
        data: &serde_json::Value,
    ) -> XResult<String> {
        let local_id = xqueue_core::generate_uuid_v7_string();
        let data_json = serde_json::to_string(data).unwrap_or_else(|_| "null".into());
        self.conn
            .lock()
            .execute(
                "INSERT INTO forwarder_outbox (local_id, queue, name, data_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![local_id, queue, name, data_json, now_ms()],
            )
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(format!("fwd:{queue}:{local_id}"))
    }

    /// Flush buffered local jobs to the remote broker with deterministic custom IDs.
    pub async fn flush(&self, batch_limit: usize) -> XResult<usize> {
        let rows: Vec<(String, String, String, String)> = {
            let conn = self.conn.lock();
            let mut stmt = conn
                .prepare(
                    "SELECT local_id, queue, name, data_json FROM forwarder_outbox
                     ORDER BY created_at ASC LIMIT ?1",
                )
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            let iter = stmt
                .query_map(params![batch_limit.max(1) as i64], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            iter.filter_map(Result::ok).collect()
        };

        let mut forwarded = 0usize;
        for (local_id, queue, name, data_json) in rows {
            let data: serde_json::Value =
                serde_json::from_str(&data_json).unwrap_or(serde_json::Value::Null);
            let q = Queue::new(&queue, self.transport.clone());
            let opts = AddJobOptions {
                job_id: Some(format!("fwd:{queue}:{local_id}")),
                ..Default::default()
            };
            if q.add(&name, data, opts).await.is_ok() {
                let _ = self.conn.lock().execute(
                    "DELETE FROM forwarder_outbox WHERE local_id = ?1",
                    params![local_id],
                );
                forwarded += 1;
            } else {
                break;
            }
        }
        Ok(forwarded)
    }

    pub fn pending_count(&self) -> usize {
        self.conn
            .lock()
            .query_row("SELECT COUNT(*) FROM forwarder_outbox", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap_or(0)
            .max(0) as usize
    }
}
