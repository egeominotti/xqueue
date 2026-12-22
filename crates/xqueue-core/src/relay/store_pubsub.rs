use super::matcher::{
    topic_matches_pattern, validate_relay_id, validate_relay_pattern, validate_relay_topic,
};
use super::store_nodes::RelayStore;
use super::types::{
    DEFAULT_RELAY_MAX_MESSAGE_SIZE, RelayDeliveryEvent, RelayInboxEntry, RelayPublishResult,
    RelayRetainedEntry, RelayRetainedPayload,
};
use crate::error::{RelayError, RelayErrorCode};
use crate::id::generate_uuid_v7_string;
use std::collections::{BTreeMap, BTreeSet};

impl RelayStore {
    pub fn add_subscription(
        &mut self,
        namespace: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: &str,
        now: i64,
    ) -> Result<Option<RelayRetainedPayload>, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let ep = validate_relay_id(endpoint_id, "endpointId")?;
        validate_relay_pattern(pattern)?;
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
        node.subscriptions.insert((ep.clone(), pattern.to_string()));
        bucket
            .pattern_index
            .entry(pattern.to_string())
            .or_default()
            .insert((nid, ep));

        // Exact-topic subscription returns unexpired retained message if present.
        if !pattern.contains('*') && !pattern.contains('>') {
            if let Some(ret) = bucket.retained.get(pattern) {
                if ret.expires_at == 0 || ret.expires_at > now {
                    return Ok(Some(RelayRetainedPayload {
                        mid: ret.mid.clone(),
                        ts: ret.ts,
                        data: ret.data.clone(),
                    }));
                } else {
                    bucket.retained.remove(pattern);
                }
            }
        }
        Ok(None)
    }

    pub fn remove_subscription(
        &mut self,
        namespace: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: Option<&str>,
    ) -> Result<usize, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let ep = validate_relay_id(endpoint_id, "endpointId")?;
        if let Some(pat) = pattern {
            validate_relay_pattern(pat)?;
        }
        let Some(bucket) = self.namespaces.get_mut(&ns) else {
            return Ok(0);
        };
        let Some(node) = bucket.nodes.get_mut(&nid) else {
            return Ok(0);
        };
        let to_remove: Vec<(String, String)> = node
            .subscriptions
            .iter()
            .filter(|(e, p)| e == &ep && pattern.is_none_or(|target| p == target))
            .cloned()
            .collect();
        let removed = to_remove.len();
        for (e, p) in to_remove {
            node.subscriptions.remove(&(e.clone(), p.clone()));
            if let Some(set) = bucket.pattern_index.get_mut(&p) {
                set.remove(&(nid.clone(), e));
                if set.is_empty() {
                    bucket.pattern_index.remove(&p);
                }
            }
        }
        Ok(removed)
    }

    pub fn publish(
        &mut self,
        namespace: &str,
        topic: &str,
        data: String,
        retain_ms: i64,
        max_size: usize,
        now: i64,
    ) -> Result<(RelayPublishResult, Vec<RelayDeliveryEvent>), RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        validate_relay_topic(topic)?;
        let cap = max_size.min(DEFAULT_RELAY_MAX_MESSAGE_SIZE);
        if data.len() > cap {
            return Err(RelayError::new(
                RelayErrorCode::DataTooLarge,
                format!("payload {} bytes exceeds maximum {cap} bytes", data.len()),
            ));
        }

        let mid = generate_uuid_v7_string();
        let bucket = self.namespaces.entry(ns.clone()).or_default();

        if retain_ms > 0 {
            bucket.retained.insert(
                topic.to_string(),
                RelayRetainedEntry {
                    topic: topic.to_string(),
                    mid: mid.clone(),
                    ts: now,
                    expires_at: now.saturating_add(retain_ms),
                    data: data.clone(),
                },
            );
        }

        // Collect matched live nodes -> sorted endpoint_ids.
        let mut per_node: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (pattern, targets) in &bucket.pattern_index {
            if topic_matches_pattern(topic, pattern) {
                for (nid, ep) in targets {
                    if bucket
                        .nodes
                        .get(nid)
                        .is_some_and(|node| node.lease_until > now)
                    {
                        per_node.entry(nid.clone()).or_default().insert(ep.clone());
                    }
                }
            }
        }

        let mut total_endpoints = 0usize;
        let mut events = Vec::with_capacity(per_node.len());
        for (nid, eps) in per_node {
            let endpoint_ids: Vec<String> = eps.into_iter().collect();
            total_endpoints += endpoint_ids.len();
            if let Some(node) = bucket.nodes.get_mut(&nid) {
                let seq = node.next_seq;
                node.next_seq += 1;
                let entry = RelayInboxEntry {
                    seq,
                    mid: mid.clone(),
                    topic: topic.to_string(),
                    data: data.clone(),
                    ts: now,
                    endpoint_ids,
                };
                node.inbox.push_back(entry.clone());
                while node.inbox.len() > node.inbox_max_length {
                    node.inbox.pop_front();
                    node.dropped += 1;
                }
                events.push(RelayDeliveryEvent {
                    namespace: ns.clone(),
                    node_id: nid,
                    entry,
                    backlog: node.inbox.len(),
                    dropped: node.dropped,
                });
            }
        }

        Ok((
            RelayPublishResult {
                mid,
                nodes: events.len(),
                endpoints: total_endpoints,
            },
            events,
        ))
    }

    pub fn read_inbox(
        &self,
        namespace: &str,
        node_id: &str,
        after_seq: u64,
        limit: usize,
        _now: i64,
    ) -> Result<Vec<RelayInboxEntry>, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let Some(node) = self.namespaces.get(&ns).and_then(|b| b.nodes.get(&nid)) else {
            return Ok(Vec::new());
        };
        if node.inbox.is_empty() {
            return Ok(Vec::new());
        }
        let cap = if limit == 0 { usize::MAX } else { limit };
        Ok(node
            .inbox
            .iter()
            .filter(|e| e.seq > after_seq)
            .take(cap)
            .cloned()
            .collect())
    }

    pub fn ack(
        &mut self,
        namespace: &str,
        node_id: &str,
        up_to_seq: u64,
        _now: i64,
    ) -> Result<usize, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let nid = validate_relay_id(node_id, "nodeId")?;
        let Some(node) = self
            .namespaces
            .get_mut(&ns)
            .and_then(|b| b.nodes.get_mut(&nid))
        else {
            return Ok(0);
        };
        let mut acked = 0usize;
        while let Some(front) = node.inbox.front() {
            if front.seq <= up_to_seq {
                node.inbox.pop_front();
                acked += 1;
            } else {
                break;
            }
        }
        Ok(acked)
    }

    /// Delete a retained topic message, returning `(was_unexpired, removed)` matching `relayStore.ts:243-251`.
    pub fn delete_retained_with_status(
        &mut self,
        namespace: &str,
        topic: &str,
        now: i64,
    ) -> Result<(bool, bool), RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        validate_relay_topic(topic)?;
        let existing = self
            .namespaces
            .get_mut(&ns)
            .and_then(|b| b.retained.remove(topic));
        let Some(entry) = existing else {
            return Ok((false, false));
        };
        let was_unexpired = entry.expires_at == 0 || entry.expires_at > now;
        self.gc_namespace(&ns);
        Ok((was_unexpired, true))
    }

    pub fn delete_retained(
        &mut self,
        namespace: &str,
        topic: &str,
        now: i64,
    ) -> Result<bool, RelayError> {
        Ok(self.delete_retained_with_status(namespace, topic, now)?.0)
    }
}
