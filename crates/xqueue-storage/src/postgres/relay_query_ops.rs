//! PostgreSQL multi-broker Native Relay inspection and query operations.

use super::PostgresEngine;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::now_ms;
use xqueue_core::relay::{
    RelayCounts, RelayNodeState, RelayPatternEntry, RelayRetainedEntry, RelaySubscriptionEntry,
    RelaySubscriptionFilter, slice_inclusive, validate_relay_id,
};

impl PostgresEngine {
    pub(crate) async fn relay_get_counts_impl(&self, ns: &str) -> XResult<RelayCounts> {
        let rns = validate_relay_id(ns, "namespace")?;
        let now = now_ms();
        let client = self.get_conn().await?;
        let nodes: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM bunqueue_relay_nodes WHERE namespace = $1 AND relay_namespace = $2 AND lease_until > $3",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        let subs: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM bunqueue_relay_subscriptions s
                 JOIN bunqueue_relay_nodes n ON n.namespace = s.namespace AND n.relay_namespace = s.relay_namespace AND n.node_id = s.node_id
                 WHERE s.namespace = $1 AND s.relay_namespace = $2 AND n.lease_until > $3",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        let patterns: i64 = client
            .query_one(
                "SELECT COUNT(DISTINCT s.pattern) FROM bunqueue_relay_subscriptions s
                 JOIN bunqueue_relay_nodes n ON n.namespace = s.namespace AND n.relay_namespace = s.relay_namespace AND n.node_id = s.node_id
                 WHERE s.namespace = $1 AND s.relay_namespace = $2 AND n.lease_until > $3",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        let retained: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM bunqueue_relay_retained WHERE namespace = $1 AND relay_namespace = $2 AND expires_at > $3",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        Ok(RelayCounts {
            nodes: nodes.max(0) as usize,
            subscriptions: subs.max(0) as usize,
            patterns: patterns.max(0) as usize,
            retained: retained.max(0) as usize,
        })
    }

    pub(crate) async fn relay_get_nodes_impl(
        &self,
        ns: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayNodeState>> {
        let rns = validate_relay_id(ns, "namespace")?;
        let now = now_ms();
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT n.node_id, n.info, n.registered_at, n.lease_until, n.last_heartbeat, n.dropped,
                        (SELECT COUNT(*) FROM bunqueue_relay_inbox i WHERE i.namespace = n.namespace AND i.relay_namespace = n.relay_namespace AND i.node_id = n.node_id),
                        (SELECT COUNT(*) FROM bunqueue_relay_subscriptions s WHERE s.namespace = n.namespace AND s.relay_namespace = n.relay_namespace AND s.node_id = n.node_id)
                 FROM bunqueue_relay_nodes n
                 WHERE n.namespace = $1 AND n.relay_namespace = $2 AND n.lease_until > $3
                 ORDER BY n.registered_at ASC, n.node_id ASC",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let all: Vec<RelayNodeState> = rows
            .into_iter()
            .map(|r| {
                let info_s: String = r.get(1);
                RelayNodeState {
                    id: r.get(0),
                    info: serde_json::from_str(&info_s).unwrap_or_default(),
                    registered_at: r.get(2),
                    lease_until: r.get(3),
                    last_heartbeat: r.get(4),
                    dropped: r.get::<_, i64>(5).max(0) as u64,
                    backlog: r.get::<_, i64>(6).max(0) as usize,
                    subscriptions: r.get::<_, i64>(7).max(0) as usize,
                }
            })
            .collect();
        Ok(slice_inclusive(&all, start, end))
    }

    pub(crate) async fn relay_get_subscriptions_impl(
        &self,
        ns: &str,
        filter: Option<&RelaySubscriptionFilter>,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelaySubscriptionEntry>> {
        let rns = validate_relay_id(ns, "namespace")?;
        let now = now_ms();
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT s.node_id, s.endpoint_id, s.pattern FROM bunqueue_relay_subscriptions s
                 JOIN bunqueue_relay_nodes n ON n.namespace = s.namespace AND n.relay_namespace = s.relay_namespace AND n.node_id = s.node_id
                 WHERE s.namespace = $1 AND s.relay_namespace = $2 AND n.lease_until > $3
                 ORDER BY s.node_id ASC, s.endpoint_id ASC, s.pattern ASC",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut all: Vec<RelaySubscriptionEntry> = rows
            .into_iter()
            .map(|r| RelaySubscriptionEntry {
                node_id: r.get(0),
                endpoint_id: r.get(1),
                pattern: r.get(2),
            })
            .collect();
        if let Some(f) = filter {
            match f {
                RelaySubscriptionFilter::NodeId(nid) => all.retain(|e| &e.node_id == nid),
                RelaySubscriptionFilter::Pattern(pat) => all.retain(|e| &e.pattern == pat),
            }
        }
        Ok(slice_inclusive(&all, start, end))
    }

    pub(crate) async fn relay_get_patterns_impl(
        &self,
        ns: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayPatternEntry>> {
        let rns = validate_relay_id(ns, "namespace")?;
        let now = now_ms();
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT s.pattern, COUNT(*) FROM bunqueue_relay_subscriptions s
                 JOIN bunqueue_relay_nodes n ON n.namespace = s.namespace AND n.relay_namespace = s.relay_namespace AND n.node_id = s.node_id
                 WHERE s.namespace = $1 AND s.relay_namespace = $2 AND n.lease_until > $3
                 GROUP BY s.pattern ORDER BY s.pattern ASC",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let all: Vec<RelayPatternEntry> = rows
            .into_iter()
            .map(|r| RelayPatternEntry {
                pattern: r.get(0),
                subscriptions: r.get::<_, i64>(1).max(0) as usize,
            })
            .collect();
        Ok(slice_inclusive(&all, start, end))
    }

    pub(crate) async fn relay_get_retained_impl(
        &self,
        ns: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayRetainedEntry>> {
        let rns = validate_relay_id(ns, "namespace")?;
        let now = now_ms();
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT topic, mid, ts, expires_at, data FROM bunqueue_relay_retained
                 WHERE namespace = $1 AND relay_namespace = $2 AND expires_at > $3
                 ORDER BY topic ASC",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let all: Vec<RelayRetainedEntry> = rows
            .into_iter()
            .map(|r| RelayRetainedEntry {
                topic: r.get(0),
                mid: r.get(1),
                ts: r.get(2),
                expires_at: r.get(3),
                data: r.get(4),
            })
            .collect();
        Ok(slice_inclusive(&all, start, end))
    }

    pub(crate) async fn relay_get_namespaces_impl(&self) -> XResult<Vec<String>> {
        let now = now_ms();
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT DISTINCT relay_namespace FROM (
                   SELECT relay_namespace FROM bunqueue_relay_nodes WHERE namespace = $1 AND lease_until > $2
                   UNION
                   SELECT relay_namespace FROM bunqueue_relay_retained WHERE namespace = $1 AND expires_at > $2
                 ) t ORDER BY relay_namespace ASC",
                &[&self.config.namespace, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }
}
