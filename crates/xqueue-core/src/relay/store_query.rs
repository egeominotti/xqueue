use super::matcher::{slice_inclusive, validate_relay_id};
use super::store_nodes::{RelayNodeRecord, RelayStore};
use super::types::{
    RelayCounts, RelayNodeState, RelayPatternEntry, RelayRetainedEntry, RelaySubscriptionEntry,
    RelaySubscriptionFilter,
};
use crate::error::RelayError;
use std::collections::{BTreeMap, BTreeSet};

impl RelayStore {
    pub fn get_counts(&self, namespace: &str, now: i64) -> Result<RelayCounts, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let Some(bucket) = self.namespaces.get(&ns) else {
            return Ok(RelayCounts::default());
        };
        let live_nodes: Vec<&RelayNodeRecord> = bucket
            .nodes
            .values()
            .filter(|n| n.lease_until > now)
            .collect();
        let subs: usize = live_nodes.iter().map(|n| n.subscriptions.len()).sum();
        let mut active_patterns = BTreeSet::new();
        for n in &live_nodes {
            for (_, p) in &n.subscriptions {
                active_patterns.insert(p.as_str());
            }
        }
        let retained = bucket
            .retained
            .values()
            .filter(|r| r.expires_at == 0 || r.expires_at > now)
            .count();
        Ok(RelayCounts {
            nodes: live_nodes.len(),
            subscriptions: subs,
            patterns: active_patterns.len(),
            retained,
        })
    }

    pub fn get_nodes(
        &self,
        namespace: &str,
        start: i64,
        end: i64,
        now: i64,
    ) -> Result<Vec<RelayNodeState>, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let Some(bucket) = self.namespaces.get(&ns) else {
            return Ok(Vec::new());
        };
        let mut nodes: Vec<RelayNodeState> = bucket
            .nodes
            .values()
            .filter(|n| n.lease_until > now)
            .map(RelayNodeRecord::to_state)
            .collect();
        nodes.sort_by(|a, b| {
            a.registered_at
                .cmp(&b.registered_at)
                .then_with(|| a.id.as_bytes().cmp(b.id.as_bytes()))
        });
        Ok(slice_inclusive(&nodes, start, end))
    }

    pub fn get_subscriptions(
        &self,
        namespace: &str,
        filter: Option<&RelaySubscriptionFilter>,
        start: i64,
        end: i64,
        now: i64,
    ) -> Result<Vec<RelaySubscriptionEntry>, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let Some(bucket) = self.namespaces.get(&ns) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for (nid, node) in &bucket.nodes {
            if node.lease_until <= now {
                continue;
            }
            if let Some(RelaySubscriptionFilter::NodeId(target)) = filter
                && nid != target
            {
                continue;
            }
            for (ep, pat) in &node.subscriptions {
                if let Some(RelaySubscriptionFilter::Pattern(target)) = filter
                    && pat != target
                {
                    continue;
                }
                out.push(RelaySubscriptionEntry {
                    node_id: nid.clone(),
                    endpoint_id: ep.clone(),
                    pattern: pat.clone(),
                });
            }
        }
        out.sort_by(|a, b| {
            a.pattern
                .as_bytes()
                .cmp(b.pattern.as_bytes())
                .then_with(|| a.node_id.as_bytes().cmp(b.node_id.as_bytes()))
                .then_with(|| a.endpoint_id.as_bytes().cmp(b.endpoint_id.as_bytes()))
        });
        Ok(slice_inclusive(&out, start, end))
    }

    pub fn get_patterns(
        &self,
        namespace: &str,
        start: i64,
        end: i64,
        now: i64,
    ) -> Result<Vec<RelayPatternEntry>, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let Some(bucket) = self.namespaces.get(&ns) else {
            return Ok(Vec::new());
        };
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for node in bucket.nodes.values() {
            if node.lease_until <= now {
                continue;
            }
            for (_, pat) in &node.subscriptions {
                *counts.entry(pat.clone()).or_insert(0) += 1;
            }
        }
        let entries: Vec<RelayPatternEntry> = counts
            .into_iter()
            .map(|(pattern, subscriptions)| RelayPatternEntry {
                pattern,
                subscriptions,
            })
            .collect();
        Ok(slice_inclusive(&entries, start, end))
    }

    pub fn get_retained(
        &self,
        namespace: &str,
        start: i64,
        end: i64,
        now: i64,
    ) -> Result<Vec<RelayRetainedEntry>, RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        let Some(bucket) = self.namespaces.get(&ns) else {
            return Ok(Vec::new());
        };
        let list: Vec<RelayRetainedEntry> = bucket
            .retained
            .values()
            .filter(|r| r.expires_at == 0 || r.expires_at > now)
            .cloned()
            .collect();
        Ok(slice_inclusive(&list, start, end))
    }

    pub fn get_namespaces(&self) -> Vec<String> {
        self.namespaces.keys().cloned().collect()
    }

    pub fn node_exists_live(&self, namespace: &str, node_id: &str, now: i64) -> bool {
        self.namespaces
            .get(namespace)
            .and_then(|b| b.nodes.get(node_id))
            .is_some_and(|n| n.lease_until > now)
    }
}
