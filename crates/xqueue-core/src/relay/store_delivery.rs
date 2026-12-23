//! Node inbox delivery helper for `RelayStore` (keeps `store_pubsub.rs` compact <= 300 LOC).

use super::store_nodes::RelayNamespaceBucket;
use super::types::{RelayDeliveryEvent, RelayInboxEntry};
use crate::slab::CompactStr;
use std::sync::Arc;

#[allow(clippy::too_many_arguments)]
pub(super) fn push_node_inbox(
    bucket: &mut RelayNamespaceBucket,
    ns: &str,
    nid: &str,
    endpoint_ids: Vec<String>,
    mid: &str,
    topic: &str,
    data: String,
    now: i64,
    emit_events: bool,
) -> (bool, Option<RelayDeliveryEvent>) {
    let Some(node) = bucket.nodes.get_mut(nid) else {
        return (false, None);
    };
    if node.lease_until <= now {
        return (false, None);
    }
    let seq = node.next_seq;
    node.next_seq += 1;
    let entry = Arc::new(RelayInboxEntry {
        seq,
        mid: mid.to_string(),
        topic: topic.to_string(),
        data,
        ts: now,
        endpoint_ids,
    });
    if emit_events {
        node.inbox.push_back(Arc::clone(&entry));
        while node.inbox.len() > node.inbox_max_length {
            node.inbox.pop_front();
            node.dropped += 1;
        }
        (
            true,
            Some(RelayDeliveryEvent {
                namespace: CompactStr::from_str_slice(ns),
                node_id: CompactStr::from_str_slice(nid),
                entry,
                backlog: node.inbox.len(),
                dropped: node.dropped,
            }),
        )
    } else {
        node.inbox.push_back(entry);
        while node.inbox.len() > node.inbox_max_length {
            node.inbox.pop_front();
            node.dropped += 1;
        }
        (true, None)
    }
}
