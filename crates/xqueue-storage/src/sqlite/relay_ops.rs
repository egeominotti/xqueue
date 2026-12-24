//! SQLite schema v41 Native Relay persistence operations.

use super::SqliteStore;
use rusqlite::params;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::relay::{RelayInboxEntry, RelayNodeInfo, RelayRetainedEntry};

impl SqliteStore {
    pub(crate) fn persist_relay_register_node_impl(
        &self,
        ns: &str,
        node_id: &str,
        info: &RelayNodeInfo,
        registered_at: i64,
        lease_until: i64,
        inbox_max_length: usize,
    ) -> XResult<()> {
        let info_json = serde_json::to_string(info).unwrap_or_else(|_| "{}".to_string());
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO relay_nodes(namespace, id, info, registered_at, lease_until, inbox_max_length)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(namespace, id) DO UPDATE SET info = excluded.info, lease_until = excluded.lease_until, inbox_max_length = excluded.inbox_max_length",
            params![ns, node_id, info_json, registered_at, lease_until, inbox_max_length as i64],
        )
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(())
    }

    pub(crate) fn persist_relay_heartbeat_impl(
        &self,
        ns: &str,
        node_id: &str,
        lease_until: i64,
        last_hb: i64,
    ) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "UPDATE relay_nodes SET lease_until = ?1, last_heartbeat = ?2 WHERE namespace = ?3 AND id = ?4",
            params![lease_until, last_hb, ns, node_id],
        );
        Ok(())
    }

    pub(crate) fn persist_relay_unregister_node_impl(&self, ns: &str, node_id: &str) -> XResult<()> {
        let mut conn = self.conn.lock();
        let _ = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            tx.execute(
                "DELETE FROM relay_subscriptions WHERE namespace = ?1 AND node_id = ?2",
                params![ns, node_id],
            )?;
            tx.execute(
                "DELETE FROM relay_inbox WHERE namespace = ?1 AND node_id = ?2",
                params![ns, node_id],
            )?;
            tx.execute(
                "DELETE FROM relay_nodes WHERE namespace = ?1 AND id = ?2",
                params![ns, node_id],
            )?;
            tx.commit()
        })();
        Ok(())
    }

    pub(crate) fn persist_relay_subscription_add_impl(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "INSERT OR IGNORE INTO relay_subscriptions(namespace, node_id, endpoint_id, pattern) VALUES (?1, ?2, ?3, ?4)",
            params![ns, node_id, endpoint_id, pattern],
        );
        Ok(())
    }

    pub(crate) fn persist_relay_subscription_remove_impl(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: Option<&str>,
    ) -> XResult<()> {
        let conn = self.conn.lock();
        if let Some(pat) = pattern {
            let _ = conn.execute(
                "DELETE FROM relay_subscriptions WHERE namespace = ?1 AND node_id = ?2 AND endpoint_id = ?3 AND pattern = ?4",
                params![ns, node_id, endpoint_id, pat],
            );
        } else {
            let _ = conn.execute(
                "DELETE FROM relay_subscriptions WHERE namespace = ?1 AND node_id = ?2 AND endpoint_id = ?3",
                params![ns, node_id, endpoint_id],
            );
        }
        Ok(())
    }

    pub(crate) fn persist_relay_publish_impl(
        &self,
        ns: &str,
        retained: Option<&RelayRetainedEntry>,
        deliveries: &[(String, RelayInboxEntry, u64, usize)],
    ) -> XResult<()> {
        let mut conn = self.conn.lock();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            if let Some(r) = retained {
                tx.execute(
                    "INSERT OR REPLACE INTO relay_retained(namespace, topic, mid, ts, expires_at, data)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![ns, r.topic, r.mid, r.ts, r.expires_at, r.data],
                )?;
            }
            for (node_id, entry, dropped, _) in deliveries {
                let eps_json =
                    serde_json::to_string(&entry.endpoint_ids).unwrap_or_else(|_| "[]".to_string());
                tx.execute(
                    "INSERT OR REPLACE INTO relay_inbox(namespace, node_id, seq, mid, topic, data, ts, endpoint_ids)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        ns,
                        node_id,
                        entry.seq as i64,
                        entry.mid,
                        entry.topic,
                        entry.data,
                        entry.ts,
                        eps_json
                    ],
                )?;
                tx.execute(
                    "UPDATE relay_nodes SET next_seq = MAX(next_seq, ?1), dropped = ?2 WHERE namespace = ?3 AND id = ?4",
                    params![(entry.seq + 1) as i64, *dropped as i64, ns, node_id],
                )?;
                if *dropped > 0 {
                    tx.execute(
                        "DELETE FROM relay_inbox
                         WHERE namespace = ?1 AND node_id = ?2
                           AND seq <= (
                             SELECT seq FROM relay_inbox
                             WHERE namespace = ?1 AND node_id = ?2
                             ORDER BY seq DESC
                             LIMIT 1 OFFSET (
                               SELECT MAX(inbox_max_length, 1) FROM relay_nodes
                               WHERE namespace = ?1 AND id = ?2
                             )
                           )",
                        params![ns, node_id],
                    )?;
                }
            }
            tx.commit()
        })();
        res.map_err(|e| XQueueError::Storage(e.to_string()))
    }

    pub(crate) fn persist_relay_ack_impl(
        &self,
        ns: &str,
        node_id: &str,
        up_to_seq: u64,
    ) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "DELETE FROM relay_inbox WHERE namespace = ?1 AND node_id = ?2 AND seq <= ?3",
            params![ns, node_id, up_to_seq as i64],
        );
        Ok(())
    }

    pub(crate) fn persist_relay_delete_retained_impl(&self, ns: &str, topic: &str) -> XResult<()> {
        let conn = self.conn.lock();
        let _ = conn.execute(
            "DELETE FROM relay_retained WHERE namespace = ?1 AND topic = ?2",
            params![ns, topic],
        );
        Ok(())
    }
}
