//! PostgreSQL multi-broker Native Relay subscription, inbox read, and ACK operations.

use super::PostgresEngine;
use xqueue_core::error::{RelayError, RelayErrorCode, XQueueError, XResult};
use xqueue_core::now_ms;
use xqueue_core::relay::{
    RelayInboxEntry, RelayRetainedPayload, validate_relay_id, validate_relay_pattern,
};

impl PostgresEngine {
    pub(crate) async fn relay_add_subscription_impl(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<Option<RelayRetainedPayload>> {
        let rns = validate_relay_id(ns, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let eid = validate_relay_id(endpoint_id, "endpointId")?;
        validate_relay_pattern(pattern)?;
        let now = now_ms();
        let client = self.get_conn().await?;
        let exists = client
            .query_opt(
                "SELECT 1 FROM bunqueue_relay_nodes WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3 AND lease_until > $4",
                &[&self.config.namespace, &rns, &nid, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if exists.is_none() {
            return Err(RelayError::new(
                RelayErrorCode::NodeNotRegistered,
                format!("Relay node '{nid}' is not registered"),
            )
            .into());
        }
        client
            .execute(
                "INSERT INTO bunqueue_relay_subscriptions (namespace, relay_namespace, node_id, endpoint_id, pattern)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT DO NOTHING",
                &[&self.config.namespace, &rns, &nid, &eid, &pattern],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        // Check exact topic retained payload when pattern is concrete (no wildcards)
        if !pattern.contains('*') && !pattern.contains('>') {
            let ret = client
                .query_opt(
                    "SELECT mid, ts, data FROM bunqueue_relay_retained
                     WHERE namespace = $1 AND relay_namespace = $2 AND topic = $3 AND expires_at > $4",
                    &[&self.config.namespace, &rns, &pattern, &now],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            if let Some(r) = ret {
                return Ok(Some(RelayRetainedPayload {
                    mid: r.get(0),
                    ts: r.get(1),
                    data: r.get(2),
                }));
            }
        }
        Ok(None)
    }

    pub(crate) async fn relay_remove_subscription_impl(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: Option<&str>,
    ) -> XResult<usize> {
        let rns = validate_relay_id(ns, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let eid = validate_relay_id(endpoint_id, "endpointId")?;
        if let Some(pat) = pattern {
            validate_relay_pattern(pat)?;
        }
        let client = self.get_conn().await?;
        let deleted = if let Some(pat) = pattern {
            client
                .execute(
                    "DELETE FROM bunqueue_relay_subscriptions
                     WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3 AND endpoint_id = $4 AND pattern = $5",
                    &[&self.config.namespace, &rns, &nid, &eid, &pat],
                )
                .await
        } else {
            client
                .execute(
                    "DELETE FROM bunqueue_relay_subscriptions
                     WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3 AND endpoint_id = $4",
                    &[&self.config.namespace, &rns, &nid, &eid],
                )
                .await
        }
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(deleted as usize)
    }

    pub(crate) async fn relay_read_inbox_impl(
        &self,
        ns: &str,
        node_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> XResult<Vec<RelayInboxEntry>> {
        let rns = validate_relay_id(ns, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let client = self.get_conn().await?;
        let lim = if limit == 0 { 10_000i64 } else { limit as i64 };
        let rows = client
            .query(
                "SELECT seq, mid, topic, data, ts, endpoint_ids FROM bunqueue_relay_inbox
                 WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3 AND seq > $4
                 ORDER BY seq ASC LIMIT $5",
                &[&self.config.namespace, &rns, &nid, &(after_seq as i64), &lim],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let eids_s: String = r.get(5);
                let eids: Vec<String> = serde_json::from_str(&eids_s).unwrap_or_default();
                RelayInboxEntry {
                    seq: r.get::<_, i64>(0).max(0) as u64,
                    mid: r.get(1),
                    topic: r.get(2),
                    data: r.get(3),
                    ts: r.get(4),
                    endpoint_ids: eids,
                }
            })
            .collect())
    }

    pub(crate) async fn relay_ack_impl(
        &self,
        ns: &str,
        node_id: &str,
        up_to_seq: u64,
    ) -> XResult<usize> {
        let rns = validate_relay_id(ns, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let client = self.get_conn().await?;
        let deleted = client
            .execute(
                "DELETE FROM bunqueue_relay_inbox
                 WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3 AND seq <= $4",
                &[&self.config.namespace, &rns, &nid, &(up_to_seq as i64)],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(deleted as usize)
    }
}
