//! Live Relay inbox broadcast subscriptions and active TCP connection introspection.

use crate::relay_manager::RelayManager;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use xqueue_core::error::RelayError;
use xqueue_core::now_ms;
use xqueue_core::relay::{RelayDeliveryEvent, RelayInboxEntry};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayConnectionInfo {
    pub address: String,
    pub age: i64,
    pub idle: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct TrackedConn {
    conn_id: u64,
    address: String,
    connected_at: i64,
    last_activity_at: i64,
}

impl RelayManager {
    /// Subscribe to live inbox deliveries for `(namespace, node_id)`, returning initial backlog
    /// (`seq > after_seq`) plus a live broadcast receiver.
    pub fn subscribe_inbox(
        &self,
        namespace: &str,
        node_id: &str,
        after_seq: u64,
    ) -> Result<(Vec<RelayInboxEntry>, broadcast::Receiver<RelayDeliveryEvent>), RelayError> {
        let now = now_ms();
        let initial = self
            .store
            .read()
            .read_inbox(namespace, node_id, after_seq, 0, now)?;
        let rx = self.subscribe_channel_only(namespace, node_id);
        Ok((initial, rx))
    }

    /// Subscribe to the live broadcast channel only (used by PostgreSQL backend where initial backlog comes from DB).
    pub fn subscribe_channel_only(
        &self,
        namespace: &str,
        node_id: &str,
    ) -> broadcast::Receiver<RelayDeliveryEvent> {
        let key = (namespace.trim().to_string(), node_id.trim().to_string());
        let mut subs = self.subscribers.write();
        let tx = subs
            .entry(key)
            .or_insert_with(|| broadcast::channel(4_096).0);
        tx.subscribe()
    }

    /// Broadcast a live delivery event to local subscribers (used by PostgreSQL LISTEN/NOTIFY).
    pub fn broadcast_delivery(&self, ev: RelayDeliveryEvent) {
        let subs = self.subscribers.read();
        if let Some(tx) = subs.get(&(ev.namespace.clone(), ev.node_id.clone())) {
            let _ = tx.send(ev);
        }
    }

    pub fn register_connection(
        &self,
        namespace: &str,
        node_id: &str,
        conn_id: u64,
        address: String,
    ) {
        let now = now_ms();
        let key = (namespace.trim().to_string(), node_id.trim().to_string());
        let mut map = self.connections.write();
        let list = map.entry(key).or_default();
        if let Some(existing) = list.iter_mut().find(|c| c.conn_id == conn_id) {
            existing.last_activity_at = now;
        } else {
            list.push(TrackedConn {
                conn_id,
                address,
                connected_at: now,
                last_activity_at: now,
            });
        }
    }

    pub fn unregister_connection(
        &self,
        namespace: Option<&str>,
        node_id: Option<&str>,
        conn_id: u64,
    ) {
        let mut map = self.connections.write();
        if let (Some(ns), Some(nid)) = (namespace, node_id) {
            let key = (ns.trim().to_string(), nid.trim().to_string());
            if let Some(list) = map.get_mut(&key) {
                list.retain(|c| c.conn_id != conn_id);
                if list.is_empty() {
                    map.remove(&key);
                }
            }
        } else {
            map.retain(|_, list| {
                list.retain(|c| c.conn_id != conn_id);
                !list.is_empty()
            });
        }
    }

    /// Refresh `last_activity_at` for an active Relay TCP connection when frames are emitted.
    pub fn touch_activity(&self, conn_id: u64) {
        let now = now_ms();
        let mut map = self.connections.write();
        for list in map.values_mut() {
            for c in list.iter_mut() {
                if c.conn_id == conn_id {
                    c.last_activity_at = now;
                }
            }
        }
    }

    pub fn get_node_connections(&self, namespace: &str, node_id: &str) -> Vec<RelayConnectionInfo> {
        let now = now_ms();
        let key = (namespace.trim().to_string(), node_id.trim().to_string());
        self.connections
            .read()
            .get(&key)
            .map(|list| {
                list.iter()
                    .map(|c| RelayConnectionInfo {
                        address: c.address.clone(),
                        age: now.saturating_sub(c.connected_at).max(0) / 1000,
                        idle: now.saturating_sub(c.last_activity_at).max(0) / 1000,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}
