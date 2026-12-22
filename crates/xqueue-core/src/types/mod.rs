//! Complete domain models matching bunqueue v2.10.2 data model & wire protocol.

mod backoff;
mod cron_webhook;
mod dlq_event;
mod job;
mod options;
mod policy;
mod pull_group;
mod stream_metrics;

pub use backoff::*;
pub use cron_webhook::*;
pub use dlq_event::*;
pub use job::*;
pub use options::*;
pub use policy::*;
pub use pull_group::*;
pub use stream_metrics::*;

pub const PROTOCOL_VERSION: u32 = 3;
pub const PROTOCOL_CAPABILITIES: &[&str] = &["pipelining", "separate-job-name"];
pub const SERVER_NAME: &str = "bunqueue";
pub const XQUEUE_VERSION: &str = "2.10.2-xqueue.0.1.0";

pub const MAX_FRAME_SIZE: usize = 67_108_864; // 64 MiB
pub const PRE_AUTH_MAX_FRAME_SIZE: usize = 16_384; // 16 KiB
pub const MAX_MSGPACK_DEPTH: usize = 128;
pub const MAX_BATCH_COMMAND_ITEMS: usize = 10_000;
pub const MAX_PULLB_COUNT: usize = 1_000;
pub const MAX_PULL_TIMEOUT_MS: u64 = 60_000;
pub const MAX_WAIT_JOB_TIMEOUT_MS: u64 = 600_000;
pub const DEFAULT_LOCK_TTL_MS: i64 = 30_000;
pub const DEFAULT_MAX_BACKOFF_MS: i64 = 3_600_000;
pub const MAX_BACKOFF_DELAY_MS: i64 = 86_400_000;
pub const MAX_JOB_DURATION_MS: i64 = 4_320_000_000_000_000;
pub const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
pub const MAX_GROUP_PRIORITY: i64 = 2_097_151;
pub const MAX_GROUP_ID_LEN: usize = 256;
pub const MAX_QUEUE_NAME_LEN: usize = 256;
pub const MAX_TAGS: usize = 64;
pub const MAX_TAG_UTF16_LEN: usize = 256;
pub const MAX_TIMELINE_ENTRIES: usize = 20;
pub const DEFAULT_STACK_TRACE_LIMIT: usize = 10;
pub const MAX_DEFERRED_FAILURE_LEN: usize = 65_536;
pub const MAX_TELEMETRY_METADATA_LEN: usize = 16_384;
pub const MAX_DATA_JSON_CHARS: usize = 10 * 1024 * 1024;
pub const MAX_PUSHF_TOTAL_CHARS: usize = 64 * 1024 * 1024;
pub const POSTGRES_NEVER_EXPIRES_MS: i64 = 8_640_000_000_000_000;
