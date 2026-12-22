use serde::{Deserialize, Serialize};

/// Pull predicate filter (`minWaitMs`, `minWaiting`, `tags`, `group`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PullOptions {
    pub timeout_ms: u64,
    pub owner: Option<String>,
    pub worker_name: Option<String>,
    pub lock_ttl_ms: Option<i64>,
    pub detach: bool,
    pub min_wait_ms: i64,
    pub min_waiting: usize,
    pub tags: Vec<String>,
    pub group: Option<GroupPullOptions>,
    pub client_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupRateLimit {
    pub max: u64,
    pub duration: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupBatchPullOptions {
    pub min_size: usize,
    pub timeout_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupPullOptions {
    pub concurrency: Option<usize>,
    pub limit: Option<GroupRateLimit>,
    pub affinity: Option<String>,
    #[serde(default)]
    pub affinity_ungrouped: bool,
    pub batch: Option<GroupBatchPullOptions>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GroupStatus {
    Waiting,
    Limited,
    Maxed,
    Paused,
}

impl GroupStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Limited => "limited",
            Self::Maxed => "maxed",
            Self::Paused => "paused",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "waiting" => Some(Self::Waiting),
            "limited" => Some(Self::Limited),
            "maxed" => Some(Self::Maxed),
            "paused" => Some(Self::Paused),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupStatusEntry {
    pub id: String,
    pub status: GroupStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupStatusCountEntry {
    pub id: String,
    pub count: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupsCountByStatus {
    pub limited: usize,
    pub maxed: usize,
    pub paused: usize,
    pub waiting: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GroupMetaOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<GroupRateLimit>,
}
