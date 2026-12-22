use serde::{Deserialize, Serialize};

/// Live worker-to-client streaming chunk (`job.stream()`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobStreamChunk {
    pub seq: u64,
    pub event: String,
    pub data: serde_json::Value,
    pub timestamp: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobStreamSnapshot {
    pub chunks: Vec<JobStreamChunk>,
    pub closed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub truncated: bool,
}

/// Storage health snapshot (redacted for external callers).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageHealthStatus {
    pub disk_full: bool,
    pub error: Option<String>,
    pub since: Option<i64>,
}

/// Outcome of ACK / FAIL when a retired timeout or cron generation is encountered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransitionOutcome {
    Applied,
    AlreadyFinalized,
}

/// Outcome of ACKB with exact positional tracking of ignored indices.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchAckOutcome {
    pub ignored_ids: Vec<String>,
    pub ignored_indices: Vec<usize>,
}

/// Queue limit view returned by `GetQueueLimits`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueLimitsView {
    pub rate_limit: Option<u64>,
    pub rate_limit_ttl: i64,
    pub concurrency_limit: Option<usize>,
    pub maxed: bool,
}

/// Queue metric journal response (`Metrics` scoped to queue + type).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueMetricsMeta {
    pub count: u64,
    #[serde(rename = "prevTS")]
    pub prev_ts: i64,
    pub prev_count: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueMetricsResponse {
    pub meta: QueueMetricsMeta,
    pub data: Vec<u64>,
    pub count: usize,
}
