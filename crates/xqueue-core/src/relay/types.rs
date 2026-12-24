use crate::id::CompactJobId;
use crate::slab::CompactStr;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::sync::Arc;

pub const MAX_RELAY_ID_LENGTH: usize = 256;
pub const MAX_RELAY_TOPIC_BYTES: usize = 1024;
pub const MAX_RELAY_TOPIC_SEGMENTS: usize = 128;
pub const DEFAULT_RELAY_MAX_MESSAGE_SIZE: usize = 524_288; // 512 KiB
pub const DEFAULT_RELAY_INBOX_MAX_LENGTH: usize = 10_000;
pub const DEFAULT_RELAY_LAG_THRESHOLD: usize = 5_000;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayNodeInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayNodeState {
    pub id: String,
    pub info: RelayNodeInfo,
    pub registered_at: i64,
    pub lease_until: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_heartbeat: Option<i64>,
    pub backlog: usize,
    pub dropped: u64,
    pub subscriptions: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayMessage {
    pub topic: String,
    pub data: String,
    pub mid: String,
    pub ts: i64,
    pub retained: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayInboxEntry {
    pub seq: u64,
    pub mid: String,
    pub topic: String,
    pub data: String,
    pub ts: i64,
    pub endpoint_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayRetainedEntry {
    pub topic: String,
    pub mid: String,
    pub ts: i64,
    pub expires_at: i64,
    pub data: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayRetainedPayload {
    pub mid: String,
    pub ts: i64,
    pub data: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelaySubscriptionEntry {
    pub node_id: String,
    pub endpoint_id: String,
    pub pattern: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayPatternEntry {
    pub pattern: String,
    pub subscriptions: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayCounts {
    pub nodes: usize,
    pub subscriptions: usize,
    pub patterns: usize,
    pub retained: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayHeartbeatResult {
    pub backlog: usize,
    pub dropped: u64,
    pub lease_until: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayPublishResult {
    pub mid: String,
    pub nodes: usize,
    pub endpoints: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactRelayEntry {
    pub seq: u64,
    pub mid: CompactJobId,
    pub topic: CompactStr,
    pub data: CompactStr,
    pub ts: i64,
    pub endpoint_ids: SmallVec<[CompactStr; 2]>,
}

impl CompactRelayEntry {
    pub fn to_inbox_entry(&self) -> RelayInboxEntry {
        RelayInboxEntry {
            seq: self.seq,
            mid: self.mid.to_string_owned(),
            topic: self.topic.as_str().to_string(),
            data: self.data.as_str().to_string(),
            ts: self.ts,
            endpoint_ids: self.endpoint_ids.iter().map(|s| s.as_str().to_string()).collect(),
        }
    }

    pub fn from_inbox_entry(e: RelayInboxEntry) -> Self {
        Self {
            seq: e.seq,
            mid: CompactJobId::from_str_smart(&e.mid),
            topic: CompactStr::from(e.topic),
            data: CompactStr::from(e.data),
            ts: e.ts,
            endpoint_ids: e.endpoint_ids.into_iter().map(CompactStr::from).collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayDeliveryEvent {
    pub namespace: CompactStr,
    pub node_id: CompactStr,
    pub entry: Arc<CompactRelayEntry>,
    pub backlog: usize,
    pub dropped: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelaySubscriptionFilter {
    NodeId(String),
    Pattern(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedRelayNode {
    pub namespace: String,
    pub id: String,
    pub info: RelayNodeInfo,
    pub registered_at: i64,
    pub lease_until: i64,
    pub last_heartbeat: Option<i64>,
    pub inbox_max_length: usize,
    pub dropped: u64,
    pub next_seq: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistedRelaySnapshot {
    pub nodes: Vec<PersistedRelayNode>,
    pub subscriptions: Vec<(String, String, String, String)>,
    pub retained: Vec<(String, RelayRetainedEntry)>,
    pub inbox: Vec<(String, String, RelayInboxEntry)>,
}
