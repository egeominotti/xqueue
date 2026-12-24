use super::matcher::{
    topic_matches_pattern, validate_relay_id, validate_relay_id_ref, validate_relay_pattern,
    validate_relay_topic,
};
use super::store_delivery::push_node_inbox;
use super::store_nodes::RelayStore;
use super::types::{
    DEFAULT_RELAY_MAX_MESSAGE_SIZE, RelayDeliveryEvent, RelayInboxEntry, RelayPublishResult,
    RelayRetainedEntry, RelayRetainedPayload,
};
use crate::error::{RelayError, RelayErrorCode};
use crate::id::{CompactJobId, generate_job_id_at};
use crate::slab::CompactStr;
use smallvec::SmallVec;

/// Return payload for zero-alloc compact relay publish: `((mid, nodes, endpoints), deliveries)`.
pub type CompactPublishOutcome = ((CompactJobId, usize, usize), SmallVec<[RelayDeliveryEvent; 2]>);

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
        bucket.add_pattern_target(pattern.to_string(), nid, ep);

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
        for (e, p) in &to_remove {
            node.subscriptions.remove(&(e.clone(), p.clone()));
        }
        for (e, p) in to_remove {
            bucket.remove_pattern_target(&p, &nid, &e);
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
        let (res, evs) =
            self.publish_with_options(namespace, topic, data, retain_ms, max_size, now, true)?;
        Ok((res, evs.into_vec()))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_with_options(
        &mut self,
        namespace: &str,
        topic: &str,
        data: String,
        retain_ms: i64,
        max_size: usize,
        now: i64,
        emit_events: bool,
    ) -> Result<(RelayPublishResult, SmallVec<[RelayDeliveryEvent; 2]>), RelayError> {
        let ((mid, nodes, endpoints), evs) = self.publish_compact(
            namespace, topic, CompactStr::from(data), retain_ms, max_size, now, emit_events,
        )?;
        Ok((RelayPublishResult { mid: mid.to_string_owned(), nodes, endpoints }, evs))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_compact(
        &mut self,
        namespace: &str,
        topic: &str,
        data: CompactStr,
        retain_ms: i64,
        max_size: usize,
        now: i64,
        emit_events: bool,
    ) -> Result<CompactPublishOutcome, RelayError> {
        let ns = validate_relay_id_ref(namespace, "namespace")?;
        validate_relay_topic(topic)?;
        let cap = max_size.min(DEFAULT_RELAY_MAX_MESSAGE_SIZE);
        if data.as_str().len() > cap {
            return Err(RelayError::new(
                RelayErrorCode::DataTooLarge,
                format!("payload {} bytes exceeds maximum {cap} bytes", data.as_str().len()),
            ));
        }

        let mid = generate_job_id_at(now);
        if !self.namespaces.contains_key(ns) {
            if retain_ms <= 0 {
                return Ok(((mid, 0, 0), SmallVec::new()));
            }
            self.namespaces.entry(ns.to_string()).or_default();
        }
        let bucket = self.namespaces.get_mut(ns).unwrap();

        if retain_ms > 0 {
            bucket.retained.insert(
                topic.to_string(),
                RelayRetainedEntry {
                    topic: topic.to_string(),
                    mid: mid.to_string_owned(),
                    ts: now,
                    expires_at: now.saturating_add(retain_ms),
                    data: data.as_str().to_string(),
                },
            );
        }

        let mut matches: SmallVec<[(CompactStr, CompactStr); 8]> = SmallVec::new();
        if let Some(targets) = bucket.exact_index.get(topic) {
            for (nid, ep) in targets {
                if bucket.nodes.get(nid).is_some_and(|node| node.lease_until > now) {
                    matches.push((CompactStr::from_str_slice(nid), CompactStr::from_str_slice(ep)));
                }
            }
        }
        for (pattern, targets) in &bucket.wildcard_index {
            if topic_matches_pattern(topic, pattern) {
                for (nid, ep) in targets {
                    if bucket.nodes.get(nid).is_some_and(|node| node.lease_until > now) {
                        matches.push((
                            CompactStr::from_str_slice(nid),
                            CompactStr::from_str_slice(ep),
                        ));
                    }
                }
            }
        }

        if matches.is_empty() {
            return Ok(((mid, 0, 0), SmallVec::new()));
        }
        if matches.len() == 1 {
            let (nid, ep) = matches.pop().unwrap();
            let mut eps = SmallVec::new();
            eps.push(ep);
            let (delivered, ev_opt) = push_node_inbox(
                bucket, ns, nid.as_str(), eps, mid.clone(), topic, data, now, emit_events,
            );
            if delivered {
                let mut evs = SmallVec::new();
                if let Some(e) = ev_opt { evs.push(e); }
                return Ok(((mid, 1, 1), evs));
            }
            return Ok(((mid, 0, 0), SmallVec::new()));
        }

        matches.sort_unstable_by(|a, b| {
            a.0.as_str().cmp(b.0.as_str()).then_with(|| a.1.as_str().cmp(b.1.as_str()))
        });
        matches.dedup_by(|a, b| a.0.as_str() == b.0.as_str() && a.1.as_str() == b.1.as_str());

        let mut total_nodes = 0usize;
        let mut total_endpoints = 0usize;
        let mut events: SmallVec<[RelayDeliveryEvent; 2]> = SmallVec::new();
        let mut idx = 0usize;
        while idx < matches.len() {
            let mut end = idx + 1;
            while end < matches.len() && matches[end].0.as_str() == matches[idx].0.as_str() {
                end += 1;
            }
            let endpoint_ids: SmallVec<[CompactStr; 2]> =
                matches[idx..end].iter().map(|(_, ep)| ep.clone()).collect();
            let ep_len = endpoint_ids.len();
            let (delivered, ev_opt) = push_node_inbox(
                bucket, ns, matches[idx].0.as_str(), endpoint_ids, mid.clone(), topic, data.clone(), now, emit_events,
            );
            if delivered {
                total_nodes += 1;
                total_endpoints += ep_len;
                if let Some(ev) = ev_opt { events.push(ev); }
            }
            idx = end;
        }
        Ok(((mid, total_nodes, total_endpoints), events))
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
        let Some(node) = self.namespaces.get(&ns).and_then(|b| b.nodes.get(&nid)) else { return Ok(Vec::new()); };
        if node.inbox.is_empty() { return Ok(Vec::new()); }
        let cap = if limit == 0 { usize::MAX } else { limit };
        Ok(node.inbox.iter().filter(|e| e.seq > after_seq).take(cap).map(|e| e.to_inbox_entry()).collect())
    }

    pub fn ack(&mut self, namespace: &str, node_id: &str, up_to_seq: u64, _now: i64) -> Result<usize, RelayError> {
        let ns = validate_relay_id_ref(namespace, "namespace")?;
        let nid = validate_relay_id_ref(node_id, "nodeId")?;
        let Some(node) = self.namespaces.get_mut(ns).and_then(|b| b.nodes.get_mut(nid)) else { return Ok(0); };
        let mut acked = 0usize;
        while node.inbox.front().is_some_and(|f| f.seq <= up_to_seq) {
            node.inbox.pop_front();
            acked += 1;
        }
        Ok(acked)
    }

    pub fn delete_retained_with_status(
        &mut self,
        namespace: &str,
        topic: &str,
        now: i64,
    ) -> Result<(bool, bool), RelayError> {
        let ns = validate_relay_id(namespace, "namespace")?;
        validate_relay_topic(topic)?;
        let Some(entry) = self.namespaces.get_mut(&ns).and_then(|b| b.retained.remove(topic)) else {
            return Ok((false, false));
        };
        let was_unexpired = entry.expires_at == 0 || entry.expires_at > now;
        self.gc_namespace(&ns);
        Ok((was_unexpired, true))
    }

    pub fn delete_retained(&mut self, namespace: &str, topic: &str, now: i64) -> Result<bool, RelayError> {
        Ok(self.delete_retained_with_status(namespace, topic, now)?.0)
    }
}
