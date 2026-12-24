//! PostgreSQL multi-broker Native Relay publish, retained delete, and inbox subscription.

use super::PostgresEngine;
use xqueue_core::error::{RelayError, RelayErrorCode, XQueueError, XResult};
use xqueue_core::relay::{
    DEFAULT_RELAY_MAX_MESSAGE_SIZE, RelayDeliveryEvent, RelayInboxEntry, RelayPublishResult,
    topic_matches_pattern, validate_relay_id, validate_relay_topic,
};
use xqueue_core::{generate_uuid_v7_string, now_ms};

impl PostgresEngine {
    pub(crate) async fn relay_publish_impl(
        &self,
        ns: &str,
        topic: &str,
        data: String,
        retain_ms: i64,
        max_size: Option<usize>,
    ) -> XResult<RelayPublishResult> {
        let rns = validate_relay_id(ns, "namespace")?;
        validate_relay_topic(topic)?;
        let cap = max_size.unwrap_or(DEFAULT_RELAY_MAX_MESSAGE_SIZE);
        if data.len() > cap {
            return Err(RelayError::new(
                RelayErrorCode::DataTooLarge,
                format!("Relay message size {} exceeds limit {cap}", data.len()),
            )
            .into());
        }
        let now = now_ms();
        let mid = generate_uuid_v7_string();
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        if retain_ms > 0 {
            let expires_at = now.saturating_add(retain_ms);
            tx.execute(
                "INSERT INTO xqueue_relay_retained (namespace, relay_namespace, topic, mid, ts, expires_at, data)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (namespace, relay_namespace, topic) DO UPDATE SET
                   mid = EXCLUDED.mid, ts = EXCLUDED.ts, expires_at = EXCLUDED.expires_at, data = EXCLUDED.data",
                &[
                    &self.config.namespace,
                    &rns,
                    &topic,
                    &mid,
                    &now,
                    &expires_at,
                    &data,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }

        // Load active node subscriptions in this relay namespace
        let sub_rows = tx
            .query(
                "SELECT s.node_id, s.endpoint_id, s.pattern
                 FROM xqueue_relay_subscriptions s
                 JOIN xqueue_relay_nodes n
                   ON n.namespace = s.namespace AND n.relay_namespace = s.relay_namespace AND n.node_id = s.node_id
                 WHERE s.namespace = $1 AND s.relay_namespace = $2 AND n.lease_until > $3",
                &[&self.config.namespace, &rns, &now],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let mut matched: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
            std::collections::BTreeMap::new();
        for r in sub_rows {
            let nid: String = r.get(0);
            let eid: String = r.get(1);
            let pat: String = r.get(2);
            if topic_matches_pattern(topic, &pat) {
                matched.entry(nid).or_default().insert(eid);
            }
        }

        let mut nodes_count = 0usize;
        let mut endpoints_count = 0usize;
        let mut deliveries: Vec<(String, RelayDeliveryEvent)> = Vec::new();
        for (nid, eids_set) in matched {
            let eids: Vec<String> = eids_set.into_iter().collect();
            endpoints_count += eids.len();
            nodes_count += 1;
            let seq_row = tx
                .query_one(
                    "UPDATE xqueue_relay_nodes SET next_seq = next_seq + 1
                     WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3
                     RETURNING next_seq - 1, inbox_max_length, dropped",
                    &[&self.config.namespace, &rns, &nid],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            let seq: i64 = seq_row.get(0);
            let max_len: i32 = seq_row.get(1);
            let mut dropped: i64 = seq_row.get(2);
            let eids_json = serde_json::to_string(&eids).unwrap_or_else(|_| "[]".to_string());
            tx.execute(
                "INSERT INTO xqueue_relay_inbox
                 (namespace, relay_namespace, node_id, seq, mid, topic, data, ts, endpoint_ids)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                &[
                    &self.config.namespace,
                    &rns,
                    &nid,
                    &seq,
                    &mid,
                    &topic,
                    &data,
                    &now,
                    &eids_json,
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

            // Trim oldest entries if backlog > max_len
            let trimmed = tx
                .execute(
                    "DELETE FROM xqueue_relay_inbox
                     WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3
                       AND seq <= (
                         SELECT seq FROM xqueue_relay_inbox
                         WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3
                         ORDER BY seq DESC OFFSET $4 LIMIT 1
                       )",
                    &[&self.config.namespace, &rns, &nid, &(max_len.max(1) as i64)],
                )
                .await
                .unwrap_or(0);
            if trimmed > 0 {
                dropped += trimmed as i64;
                let _ = tx
                    .execute(
                        "UPDATE xqueue_relay_nodes SET dropped = $4
                         WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                        &[&self.config.namespace, &rns, &nid, &dropped],
                    )
                    .await;
            }
            let backlog: i64 = tx
                .query_one(
                    "SELECT COUNT(*) FROM xqueue_relay_inbox WHERE namespace = $1 AND relay_namespace = $2 AND node_id = $3",
                    &[&self.config.namespace, &rns, &nid],
                )
                .await
                .map(|r| r.get(0))
                .unwrap_or(1);

            let notify_payload =
                serde_json::json!({ "ns": rns, "nodeId": nid, "seq": seq as u64 }).to_string();
            let _ = tx
                .execute(
                    "SELECT pg_notify('xqueue_relay_changed', $1)",
                    &[&notify_payload],
                )
                .await;

            deliveries.push((
                nid.clone(),
                RelayDeliveryEvent {
                    namespace: xqueue_core::CompactStr::from_str_slice(&rns),
                    node_id: xqueue_core::CompactStr::from_str_slice(&nid),
                    entry: std::sync::Arc::new(
                        xqueue_core::relay::CompactRelayEntry::from_inbox_entry(RelayInboxEntry {
                            seq: seq as u64,
                            mid: mid.clone(),
                            topic: topic.to_string(),
                            data: data.clone(),
                            ts: now,
                            endpoint_ids: eids,
                        }),
                    ),
                    backlog: backlog.max(0) as usize,
                    dropped: dropped.max(0) as u64,
                },
            ));
        }

        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        for (_, ev) in deliveries {
            self.relay.broadcast_delivery(ev);
        }

        Ok(RelayPublishResult {
            mid,
            nodes: nodes_count,
            endpoints: endpoints_count,
        })
    }

    pub(crate) async fn relay_delete_retained_impl(&self, ns: &str, topic: &str) -> XResult<bool> {
        let rns = validate_relay_id(ns, "namespace")?;
        validate_relay_topic(topic)?;
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "DELETE FROM xqueue_relay_retained
                 WHERE namespace = $1 AND relay_namespace = $2 AND topic = $3
                 RETURNING (expires_at > floor(extract(epoch from clock_timestamp()) * 1000)::bigint)",
                &[&self.config.namespace, &rns, &topic],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row.map(|r| r.get::<_, bool>(0)).unwrap_or(false))
    }

    pub(crate) async fn relay_subscribe_inbox_impl(
        &self,
        ns: &str,
        node_id: &str,
        after_seq: u64,
    ) -> XResult<(
        Vec<RelayInboxEntry>,
        tokio::sync::broadcast::Receiver<RelayDeliveryEvent>,
    )> {
        let initial = self.relay_read_inbox_impl(ns, node_id, after_seq, 0).await?;
        let rx = self.relay.subscribe_channel_only(ns, node_id);
        Ok((initial, rx))
    }
}
