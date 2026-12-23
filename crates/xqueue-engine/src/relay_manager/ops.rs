//! Core Relay node lifecycle, subscription, publish, inbox, and introspection operations.

use crate::relay_manager::RelayManager;
use xqueue_core::error::XResult;
use xqueue_core::now_ms;
use xqueue_core::relay::{
    DEFAULT_RELAY_MAX_MESSAGE_SIZE, PersistedRelaySnapshot, RelayCounts, RelayHeartbeatResult,
    RelayInboxEntry, RelayNodeInfo, RelayNodeState, RelayPatternEntry, RelayPublishResult,
    RelayRetainedEntry, RelayRetainedPayload, RelaySubscriptionEntry, RelaySubscriptionFilter,
};

impl RelayManager {
    pub fn register_node(
        &self,
        namespace: &str,
        node_id: &str,
        info: RelayNodeInfo,
        lease_duration_ms: i64,
        inbox_max_length: usize,
    ) -> XResult<RelayNodeState> {
        let now = now_ms();
        let state = self.store.write().register_node(
            namespace,
            node_id,
            info.clone(),
            lease_duration_ms,
            inbox_max_length,
            now,
        )?;
        self.persistence.persist_relay_register_node(
            namespace.trim(),
            &state.id,
            &info,
            state.registered_at,
            state.lease_until,
            inbox_max_length.max(1),
        )?;
        Ok(state)
    }

    pub fn heartbeat(
        &self,
        namespace: &str,
        node_id: &str,
        lease_duration_ms: i64,
    ) -> XResult<RelayHeartbeatResult> {
        let now = now_ms();
        let res = self
            .store
            .write()
            .heartbeat(namespace, node_id, lease_duration_ms, now)?;
        self.persistence.persist_relay_heartbeat(
            namespace.trim(),
            node_id.trim(),
            res.lease_until,
            now,
        )?;
        Ok(res)
    }

    pub fn unregister_node(&self, namespace: &str, node_id: &str) -> XResult<bool> {
        let removed = self.store.write().unregister_node(namespace, node_id)?;
        if removed {
            self.persistence
                .persist_relay_unregister_node(namespace.trim(), node_id.trim())?;
            let mut subs = self.subscribers.write();
            if let Some(ns_map) = subs.get_mut(namespace.trim()) {
                ns_map.remove(node_id.trim());
                if ns_map.is_empty() {
                    subs.remove(namespace.trim());
                }
            }
        }
        Ok(removed)
    }

    pub fn sweep_nodes(&self, namespace: &str) -> XResult<Vec<String>> {
        let now = now_ms();
        let swept = self.store.write().sweep_nodes(namespace, now)?;
        for nid in &swept {
            let _ = self
                .persistence
                .persist_relay_unregister_node(namespace.trim(), nid);
            let mut subs = self.subscribers.write();
            if let Some(ns_map) = subs.get_mut(namespace.trim()) {
                ns_map.remove(nid.as_str());
                if ns_map.is_empty() {
                    subs.remove(namespace.trim());
                }
            }
        }
        Ok(swept)
    }

    pub fn add_subscription(
        &self,
        namespace: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<Option<RelayRetainedPayload>> {
        let now = now_ms();
        let ret = self.store.write().add_subscription(
            namespace,
            node_id,
            endpoint_id,
            pattern,
            now,
        )?;
        self.persistence.persist_relay_subscription_add(
            namespace.trim(),
            node_id.trim(),
            endpoint_id.trim(),
            pattern,
        )?;
        Ok(ret)
    }

    pub fn remove_subscription(
        &self,
        namespace: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: Option<&str>,
    ) -> XResult<usize> {
        let removed = self
            .store
            .write()
            .remove_subscription(namespace, node_id, endpoint_id, pattern)?;
        if removed > 0 {
            self.persistence.persist_relay_subscription_remove(
                namespace.trim(),
                node_id.trim(),
                endpoint_id.trim(),
                pattern,
            )?;
        }
        Ok(removed)
    }

    pub fn publish(
        &self,
        namespace: &str,
        topic: &str,
        data: String,
        retain_ms: i64,
        max_size: Option<usize>,
    ) -> XResult<RelayPublishResult> {
        let now = now_ms();
        let cap = max_size.unwrap_or(DEFAULT_RELAY_MAX_MESSAGE_SIZE);
        // Hold `store.write()` through persistence + broadcast send (strict lock order:
        // `store -> subscribers`) so concurrent publishers enqueue strictly monotonic `seq`
        // order into live subscriber broadcast channels with zero out-of-order drops.
        let is_persistent = self.persistence.is_persistent();
        let persist_data = if is_persistent && retain_ms > 0 {
            Some(data.clone())
        } else {
            None
        };
        let mut store = self.store.write();
        let subs = self.subscribers.read();
        let ns_trimmed = namespace.trim();
        let has_subs = subs.get(ns_trimmed).is_some_and(|m| !m.is_empty());
        let (result, events) = store.publish_with_options(
            namespace,
            topic,
            data,
            retain_ms,
            cap,
            now,
            is_persistent || has_subs,
        )?;

        if is_persistent {
            let retained_entry = persist_data.map(|d| RelayRetainedEntry {
                topic: topic.to_string(),
                mid: result.mid.clone(),
                ts: now,
                expires_at: now.saturating_add(retain_ms),
                data: d,
            });
            let persisted_deliveries: Vec<(String, RelayInboxEntry, u64, usize)> = events
                .iter()
                .map(|e| (e.node_id.as_str().to_string(), (*e.entry).clone(), e.dropped, e.backlog))
                .collect();
            self.persistence.persist_relay_publish(
                ns_trimmed,
                retained_entry.as_ref(),
                &persisted_deliveries,
            )?;
        }

        if has_subs {
            for ev in events {
                if let Some(tx) = subs
                    .get(ev.namespace.as_str())
                    .and_then(|m| m.get(ev.node_id.as_str()))
                {
                    let _ = tx.send(ev);
                }
            }
        }
        Ok(result)
    }

    pub fn read_inbox(
        &self,
        namespace: &str,
        node_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> XResult<Vec<RelayInboxEntry>> {
        let now = now_ms();
        Ok(self
            .store
            .read()
            .read_inbox(namespace, node_id, after_seq, limit, now)?)
    }

    pub fn ack(&self, namespace: &str, node_id: &str, up_to_seq: u64) -> XResult<usize> {
        let now = now_ms();
        let acked = self
            .store
            .write()
            .ack(namespace, node_id, up_to_seq, now)?;
        if acked > 0 {
            self.persistence
                .persist_relay_ack(namespace.trim(), node_id.trim(), up_to_seq)?;
        }
        Ok(acked)
    }

    pub fn delete_retained(&self, namespace: &str, topic: &str) -> XResult<bool> {
        let now = now_ms();
        let (was_unexpired, removed) = self
            .store
            .write()
            .delete_retained_with_status(namespace, topic, now)?;
        if removed {
            self.persistence
                .persist_relay_delete_retained(namespace.trim(), topic)?;
        }
        Ok(was_unexpired)
    }

    pub fn get_counts(&self, namespace: &str) -> XResult<RelayCounts> {
        Ok(self.store.read().get_counts(namespace, now_ms())?)
    }

    pub fn get_nodes(&self, namespace: &str, start: i64, end: i64) -> XResult<Vec<RelayNodeState>> {
        Ok(self.store.read().get_nodes(namespace, start, end, now_ms())?)
    }

    pub fn get_subscriptions(
        &self,
        namespace: &str,
        filter: Option<&RelaySubscriptionFilter>,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelaySubscriptionEntry>> {
        Ok(self
            .store
            .read()
            .get_subscriptions(namespace, filter, start, end, now_ms())?)
    }

    pub fn get_patterns(
        &self,
        namespace: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayPatternEntry>> {
        Ok(self
            .store
            .read()
            .get_patterns(namespace, start, end, now_ms())?)
    }

    pub fn get_retained(
        &self,
        namespace: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayRetainedEntry>> {
        Ok(self
            .store
            .read()
            .get_retained(namespace, start, end, now_ms())?)
    }

    pub fn get_namespaces(&self) -> Vec<String> {
        self.store.read().get_namespaces()
    }

    pub fn restore_persisted(&self, snap: PersistedRelaySnapshot, now: i64) {
        self.store.write().restore_persisted(snap, now);
    }
}
