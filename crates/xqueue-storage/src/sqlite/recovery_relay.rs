//! SQLite startup recovery loader for Native Relay nodes, subscriptions, retained, and inbox.

use rusqlite::Connection;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::relay::{
    PersistedRelayNode, RelayInboxEntry, RelayNodeInfo, RelayRetainedEntry,
};
use xqueue_engine::persistence::RecoverySnapshot;

pub(crate) fn load_recovery_relay(conn: &Connection, snap: &mut RecoverySnapshot) -> XResult<()> {
    {
        let mut stmt = conn
            .prepare("SELECT namespace, id, info, registered_at, lease_until, last_heartbeat, inbox_max_length, dropped, next_seq FROM relay_nodes")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                let info_str: String = r.get(2)?;
                let info = serde_json::from_str::<RelayNodeInfo>(&info_str).unwrap_or_default();
                Ok(PersistedRelayNode {
                    namespace: r.get(0)?,
                    id: r.get(1)?,
                    info,
                    registered_at: r.get(3)?,
                    lease_until: r.get(4)?,
                    last_heartbeat: r.get(5)?,
                    inbox_max_length: r.get::<_, i64>(6)?.max(1) as usize,
                    dropped: r.get::<_, i64>(7)?.max(0) as u64,
                    next_seq: r.get::<_, i64>(8)?.max(1) as u64,
                })
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.relay
                .nodes
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    {
        let mut stmt = conn
            .prepare("SELECT namespace, node_id, endpoint_id, pattern FROM relay_subscriptions")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.relay
                .subscriptions
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    {
        let mut stmt = conn
            .prepare("SELECT namespace, topic, mid, ts, expires_at, data FROM relay_retained")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    RelayRetainedEntry {
                        topic: r.get(1)?,
                        mid: r.get(2)?,
                        ts: r.get(3)?,
                        expires_at: r.get(4)?,
                        data: r.get(5)?,
                    },
                ))
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.relay
                .retained
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    {
        let mut stmt = conn
            .prepare("SELECT namespace, node_id, seq, mid, topic, data, ts, endpoint_ids FROM relay_inbox ORDER BY namespace, node_id, seq ASC")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                let eps_str: String = r.get(7)?;
                let endpoint_ids =
                    serde_json::from_str::<Vec<String>>(&eps_str).unwrap_or_default();
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    RelayInboxEntry {
                        seq: r.get::<_, i64>(2)?.max(0) as u64,
                        mid: r.get(3)?,
                        topic: r.get(4)?,
                        data: r.get(5)?,
                        ts: r.get(6)?,
                        endpoint_ids,
                    },
                ))
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.relay
                .inbox
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    Ok(())
}
