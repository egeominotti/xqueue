use super::matcher::validate_relay_id;
use super::types::{
    CompactRelayEntry, PersistedRelaySnapshot, RelayHeartbeatResult, RelayNodeInfo, RelayNodeState,
    RelayRetainedEntry,
};
use crate::error::{RelayError, RelayErrorCode};
use ahash::AHashMap;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

pub(super) struct RelayNodeRecord {
    pub(super) id: String,
    pub(super) info: RelayNodeInfo,
    pub(super) registered_at: i64,
    pub(super) lease_until: i64,
    pub(super) last_heartbeat: Option<i64>,
    pub(super) inbox_max_length: usize,
    pub(super) dropped: u64,
    pub(super) next_seq: u64,
    pub(super) inbox: VecDeque<Arc<CompactRelayEntry>>,
    /// `(endpoint_id, pattern)` subscriptions owned by this node.
    pub(super) subscriptions: BTreeSet<(String, String)>,
}

impl RelayNodeRecord {
    pub(super) fn to_state(&self) -> RelayNodeState {
        RelayNodeState {
            id: self.id.clone(),
            info: self.info.clone(),
            registered_at: self.registered_at,
            lease_until: self.lease_until,
            last_heartbeat: self.last_heartbeat,
            backlog: self.inbox.len(),
            dropped: self.dropped,
            subscriptions: self.subscriptions.len(),
        }
    }
}

#[derive(Default)]
pub(super) struct RelayNamespaceBucket {
    pub(super) nodes: BTreeMap<String, RelayNodeRecord>,
    /// O(1) exact-topic index (`pattern` without `*`/`>` -> `set<(node_id, endpoint_id)>`)
    pub(super) exact_index: AHashMap<String, BTreeSet<(String, String)>>,
    /// Wildcard pattern index (`pattern` containing `*`/`>` -> `set<(node_id, endpoint_id)>`)
    pub(super) wildcard_index: BTreeMap<String, BTreeSet<(String, String)>>,
    pub(super) retained: BTreeMap<String, RelayRetainedEntry>,
}

impl RelayNamespaceBucket {
    #[inline]
    pub(super) fn is_wildcard(pattern: &str) -> bool {
        pattern.contains('*') || pattern.contains('>')
    }

    pub(super) fn add_pattern_target(&mut self, pattern: String, nid: String, ep: String) {
        if Self::is_wildcard(&pattern) {
            self.wildcard_index.entry(pattern).or_default().insert((nid, ep));
        } else {
            self.exact_index.entry(pattern).or_default().insert((nid, ep));
        }
    }

    pub(super) fn remove_pattern_target(&mut self, pattern: &str, nid: &str, ep: &str) {
        let key = (nid.to_string(), ep.to_string());
        if Self::is_wildcard(pattern) {
            if let Some(set) = self.wildcard_index.get_mut(pattern) {
                set.remove(&key);
                if set.is_empty() {
                    self.wildcard_index.remove(pattern);
                }
            }
        } else if let Some(set) = self.exact_index.get_mut(pattern) {
            set.remove(&key);
            if set.is_empty() {
                self.exact_index.remove(pattern);
            }
        }
    }
}

/// Lock-independent Relay state store partitioned by namespace.
#[derive(Default)]
pub struct RelayStore {
    pub(super) namespaces: BTreeMap<String, RelayNamespaceBucket>,
}

impl RelayStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_node(
        &mut self,
        namespace: &str,
        node_id: &str,
        info: RelayNodeInfo,
        lease_duration_ms: i64,
        inbox_max_length: usize,
        now: i64,
    ) -> Result<RelayNodeState, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let lease_ms = lease_duration_ms.max(1);
        let max_len = inbox_max_length.max(1);
        let bucket = self.namespaces.entry(ns).or_default();
        // Cleanly replace any existing node record, removing stale subscriptions from pattern_index
        // and resetting inbox/seq/dropped/registered_at/last_heartbeat (`relayStore.ts:62-75`).
        if let Some(old) = bucket.nodes.remove(&nid) {
            for (ep, pat) in old.subscriptions {
                bucket.remove_pattern_target(&pat, &nid, &ep);
            }
        }
        let record = RelayNodeRecord {
            id: nid.clone(),
            info,
            registered_at: now,
            lease_until: now.saturating_add(lease_ms),
            last_heartbeat: None,
            inbox_max_length: max_len,
            dropped: 0,
            next_seq: 1,
            inbox: VecDeque::new(),
            subscriptions: BTreeSet::new(),
        };
        let state = record.to_state();
        bucket.nodes.insert(nid, record);
        Ok(state)
    }

    pub fn heartbeat(
        &mut self,
        namespace: &str,
        node_id: &str,
        lease_duration_ms: i64,
        now: i64,
    ) -> Result<RelayHeartbeatResult, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let bucket = self.namespaces.get_mut(&ns).ok_or_else(|| {
            RelayError::new(RelayErrorCode::NodeNotRegistered, format!("{ns}/{nid}"))
        })?;
        let node = bucket
            .nodes
            .get_mut(&nid)
            .filter(|n| n.lease_until > now)
            .ok_or_else(|| {
                RelayError::new(RelayErrorCode::NodeNotRegistered, format!("{ns}/{nid}"))
            })?;
        node.lease_until = now.saturating_add(lease_duration_ms.max(1));
        node.last_heartbeat = Some(now);
        Ok(RelayHeartbeatResult {
            backlog: node.inbox.len(),
            dropped: node.dropped,
            lease_until: node.lease_until,
        })
    }

    pub fn unregister_node(&mut self, namespace: &str, node_id: &str) -> Result<bool, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let Some(bucket) = self.namespaces.get_mut(&ns) else {
            return Ok(false);
        };
        let Some(node) = bucket.nodes.remove(&nid) else {
            return Ok(false);
        };
        for (ep, pat) in node.subscriptions {
            bucket.remove_pattern_target(&pat, &nid, &ep);
        }
        self.gc_namespace(&ns);
        Ok(true)
    }

    pub fn sweep_nodes(&mut self, namespace: &str, now: i64) -> Result<Vec<String>, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let Some(bucket) = self.namespaces.get_mut(&ns) else {
            return Ok(Vec::new());
        };
        let expired: Vec<String> = bucket
            .nodes
            .iter()
            .filter(|(_, n)| n.lease_until <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for nid in &expired {
            if let Some(node) = bucket.nodes.remove(nid) {
                for (ep, pat) in node.subscriptions {
                    bucket.remove_pattern_target(&pat, nid, &ep);
                }
            }
        }
        // Also prune expired retained messages
        bucket
            .retained
            .retain(|_, r| r.expires_at == 0 || r.expires_at > now);
        self.gc_namespace(&ns);
        Ok(expired)
    }

    pub(super) fn gc_namespace(&mut self, ns: &str) {
        let empty = self
            .namespaces
            .get(ns)
            .is_some_and(|b| b.nodes.is_empty() && b.retained.is_empty());
        if empty {
            self.namespaces.remove(ns);
        }
    }

    pub fn restore_persisted(&mut self, snap: PersistedRelaySnapshot, now: i64) {
        for n in snap.nodes {
            if n.lease_until <= now {
                continue;
            }
            let bucket = self.namespaces.entry(n.namespace).or_default();
            bucket.nodes.insert(
                n.id.clone(),
                RelayNodeRecord {
                    id: n.id,
                    info: n.info,
                    registered_at: n.registered_at,
                    lease_until: n.lease_until,
                    last_heartbeat: n.last_heartbeat,
                    inbox_max_length: n.inbox_max_length.max(1),
                    dropped: n.dropped,
                    next_seq: n.next_seq.max(1),
                    inbox: VecDeque::new(),
                    subscriptions: BTreeSet::new(),
                },
            );
        }
        for (ns, node_id, ep, pattern) in snap.subscriptions {
            let Some(bucket) = self.namespaces.get_mut(&ns) else {
                continue;
            };
            let Some(node) = bucket.nodes.get_mut(&node_id) else {
                continue;
            };
            if node.subscriptions.insert((ep.clone(), pattern.clone())) {
                bucket.add_pattern_target(pattern, node_id, ep);
            }
        }
        for (ns, node_id, entry) in snap.inbox {
            let Some(bucket) = self.namespaces.get_mut(&ns) else {
                continue;
            };
            let Some(node) = bucket.nodes.get_mut(&node_id) else {
                continue;
            };
            node.next_seq = node.next_seq.max(entry.seq.saturating_add(1));
            node.inbox.push_back(Arc::new(CompactRelayEntry::from_inbox_entry(entry)));
            while node.inbox.len() > node.inbox_max_length {
                node.inbox.pop_front();
            }
        }
        for (ns, retained) in snap.retained {
            if retained.expires_at != 0 && retained.expires_at <= now {
                continue;
            }
            let bucket = self.namespaces.entry(ns).or_default();
            bucket.retained.insert(retained.topic.clone(), retained);
        }
    }
}
