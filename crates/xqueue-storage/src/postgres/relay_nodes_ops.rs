//! PostgreSQL multi-broker Native Relay node registration, heartbeat, unregister, and sweep ops.

use super::PostgresEngine;
use xqueue_core::error::{RelayError, RelayErrorCode, XQueueError, XResult};
use xqueue_core::now_ms;
use xqueue_core::relay::{RelayHeartbeatResult, RelayNodeInfo, RelayNodeState, validate_relay_id};

impl PostgresEngine {
    pub(crate) async fn relay_register_node_impl(
        &self,
        ns: &str,
        node_id: &str,
        info: RelayNodeInfo,
        lease_duration_ms: i64,
        inbox_max_length: usize,
    ) -> XResult<RelayNodeState> {
        let rns = validate_relay_id(ns, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let now = now_ms();
        let lease_until = now.saturating_add(lease_duration_ms.max(1_000));
        let max_len = inbox_max_length.max(1) as i32;
        let info_json = serde_json::to_string(&info).unwrap_or_else(|_| "{}".to_string());
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let row = tx
            .query_one(
                "INSERT INTO bunqueue_relay_nodes
                 (namespace, relay_namespace, node_id, info, registered_at, lease_until, last_heartbeat, inbox_max_length, dropped, next_seq)
                 VALUES ($1, $2, $3, $4, $5, $6, NULL, $7, 0, 1)
                 ON CONFLICT (namespace, relay_namespace, node_id) DO UPDATE SET
                   info = EXCLUDED.info,
                   registered_at = EXCLUDED.registered_at,
                   lease_until = EXCLUDED.lease_until,
                   last_heartbeat = NULL,
                   inbox_max_length = EXCLUDED.inbox_max_length,
                   dropped = 0,
                   next_seq = 1
                 RETURNING registered_at, lease_until",
                &[
                    &self.config.namespace,
                    &rns,
                    &nid,
                    &info_json,
                    &now,
                    &lease_until,
                    &max_len,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let _ = tx
            .execute(
                "DELETE FROM bunqueue_relay_subscriptions WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                &[&self.config.namespace, &rns, &nid],
            )
            .await;
        let _ = tx
            .execute(
                "DELETE FROM bunqueue_relay_inbox WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                &[&self.config.namespace, &rns, &nid],
            )
            .await;
        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(RelayNodeState {
            id: nid,
            info,
            registered_at: row.get(0),
            lease_until: row.get(1),
            last_heartbeat: None,
            backlog: 0,
            dropped: 0,
            subscriptions: 0,
        })
    }

    pub(crate) async fn relay_heartbeat_impl(
        &self,
        ns: &str,
        node_id: &str,
        lease_duration_ms: i64,
    ) -> XResult<RelayHeartbeatResult> {
        let rns = validate_relay_id(ns, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let now = now_ms();
        let lease_until = now.saturating_add(lease_duration_ms.max(1_000));
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "UPDATE bunqueue_relay_nodes SET lease_until = $4, last_heartbeat = $5
                 WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3 AND lease_until > $5
                 RETURNING dropped, lease_until",
                &[&self.config.namespace, &rns, &nid, &lease_until, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let Some(row) = row else {
            return Err(RelayError::new(
                RelayErrorCode::NodeNotRegistered,
                format!("Relay node '{nid}' is not registered or lease expired"),
            )
            .into());
        };
        let backlog: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM bunqueue_relay_inbox WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                &[&self.config.namespace, &rns, &nid],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        Ok(RelayHeartbeatResult {
            backlog: backlog.max(0) as usize,
            dropped: row.get::<_, i64>(0).max(0) as u64,
            lease_until: row.get(1),
        })
    }

    pub(crate) async fn relay_unregister_node_impl(
        &self,
        ns: &str,
        node_id: &str,
    ) -> XResult<bool> {
        let rns = validate_relay_id(ns, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let _ = tx
            .execute(
                "DELETE FROM bunqueue_relay_subscriptions WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                &[&self.config.namespace, &rns, &nid],
            )
            .await;
        let _ = tx
            .execute(
                "DELETE FROM bunqueue_relay_inbox WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                &[&self.config.namespace, &rns, &nid],
            )
            .await;
        let deleted = tx
            .execute(
                "DELETE FROM bunqueue_relay_nodes WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                &[&self.config.namespace, &rns, &nid],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(deleted > 0)
    }

    pub(crate) async fn relay_sweep_nodes_impl(&self, ns: &str) -> XResult<Vec<String>> {
        let rns = validate_relay_id(ns, "namespace")?;
        let now = now_ms();
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = tx
            .query(
                "DELETE FROM bunqueue_relay_nodes
                 WHERE namespace = $1 AND relay_namespace = $2 AND lease_until <= $3
                 RETURNING node_id",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut swept: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
        swept.sort();
        for nid in &swept {
            let _ = tx
                .execute(
                    "DELETE FROM bunqueue_relay_subscriptions WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                    &[&self.config.namespace, &rns, nid],
                )
                .await;
            let _ = tx
                .execute(
                    "DELETE FROM bunqueue_relay_inbox WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                    &[&self.config.namespace, &rns, nid],
                )
                .await;
        }
        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(swept)
    }
}
