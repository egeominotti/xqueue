//! Complete Protocol v3 Command Dispatcher covering ALL 139 routed commands + Auth.
//!
//! Uses zero-copy `extract_fast_push_data_slice` on `PUSH` and direct `encode_job_into`
//! on hot job-returning commands (`PULL`, `PULLB`, `GetJob`, `GetJobs`, `Dlq`, `PUSHF`),
//! preserving exact xqueue wire response envelopes and error codes.

mod core_ack_fail;
mod core_pull;
mod core_push;
mod cron;
mod dashboard;
mod dlq;
mod fast_path;
mod fast_relay;
mod group_admin;
mod groups;
mod limits_cfg;
mod manage_job;
mod manage_lock;
mod manage_state;
mod monitoring;
mod monitoring_logs_hb;
mod parse;
mod parse_fields;
mod parse_opts;
mod query;
mod queue_ctrl;
mod relay_nodes;
mod relay_pubsub;
mod relay_query;
mod reply;
mod webhooks_cmd;
mod workers_webhooks;

pub use fast_path::{PlainPushItem, try_dispatch_sync, try_parse_plain_push};
pub use parse::map_get;
pub use reply::{DispatchReply, error_reply, json_data, json_error, json_ok, json_ok_id};

use parse::get_str;
use rmpv::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use xqueue_core::codec::{job_to_json_value, json_to_msgpack_bytes, json_to_rmpv};
use xqueue_core::validation::validate_queue_name;
use xqueue_core::{Job, JobInput};
use xqueue_engine::backend::{BrokerBackend, PrometheusBackupMetrics};

const MAX_REQ_ID_LENGTH: usize = 256;

fn is_queue_scoped_command(cmd: &str) -> bool {
    matches!(
        cmd,
        "PUSH" | "PUSHB" | "PULL" | "PULLB"
            | "Pause" | "Resume" | "IsPaused" | "Drain" | "Obliterate" | "Clean" | "Count"
            | "GetJobCounts" | "GetCountsPerPriority" | "GetJobs" | "PromoteJobs"
            | "GetQueueLimits" | "GetDeduplicationJobId" | "RemoveDeduplicationKey"
            | "Dlq" | "GetDlqStats" | "RetryDlq" | "PurgeDlq" | "RemoveDlqJob" | "RetryCompleted"
            | "RateLimit" | "RateLimitClear" | "SetConcurrency" | "ClearConcurrency"
            | "SetStallConfig" | "GetStallConfig" | "SetDlqConfig" | "GetDlqConfig"
            | "Cron" | "TrimEvents" | "PublishEvent" | "DashboardQueue"
            | "GetGroupsJobsCount" | "GetGroupJobsCount" | "GetGroupActiveCount"
            | "SetGroupRateLimit" | "GetGroupRateLimit" | "RemoveGroupRateLimit"
            | "GetGroupRateLimitTtl" | "SetGroupConcurrency" | "GetGroupConcurrency"
            | "RemoveGroupConcurrency" | "PauseGroup" | "ResumeGroup" | "IsGroupPaused"
            | "RateLimitGroup" | "GetGroups" | "GetGroupsByStatus" | "GetGroupsCount"
            | "GetGroupsCountByStatus" | "GetGroupStatus" | "GetGroupJobs"
            | "GetCountsPerPriorityForGroup" | "DeleteGroup" | "DeleteGroups"
            | "GetGroupMeta" | "RemoveGroupMeta" | "RemoveOrphanedJobs"
            | "RepairMaxedGroup" | "RepairStalledKey"
    )
}

/// Shared server-side connection counters passed into dispatch for `Prometheus` & `Metrics`.
#[derive(Default)]
pub struct ConnectionCounters {
    pub tcp: AtomicUsize,
    pub ws: AtomicUsize,
    pub sse: AtomicUsize,
}

/// Per-request dispatch context shared across TCP, HTTP, and WebSocket transports.
#[derive(Clone)]
pub struct DispatchContext {
    pub backend: Arc<dyn BrokerBackend>,
    pub client_id: Option<String>,
    pub counters: Arc<ConnectionCounters>,
    pub draining: Arc<AtomicBool>,
    pub backup_metrics: Arc<parking_lot::Mutex<PrometheusBackupMetrics>>,
    pub conn_closed: Option<tokio::sync::watch::Receiver<bool>>,
}

pub(super) async fn wait_conn_closed(rx: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    match rx {
        Some(r) => {
            if *r.borrow() {
                return;
            }
            while r.changed().await.is_ok() {
                if *r.borrow() {
                    return;
                }
            }
        }
        None => std::future::pending::<()>().await,
    }
}

/// Dispatch any of the 139 routed Protocol v3 commands (called by TCP, HTTP, and WS).
pub async fn dispatch_command(
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    ctx: &DispatchContext,
) -> DispatchReply {
    let req_id = get_str(entries, "reqId").filter(|s| s.len() <= MAX_REQ_ID_LENGTH);
    let Some(cmd) = get_str(entries, "cmd") else {
        return json_error("Missing command 'cmd'", req_id);
    };

    // Enforce queue-name validation centrally across every queue-scoped command.
    if is_queue_scoped_command(cmd) {
        let Some(q) = get_str(entries, "queue") else {
            return match map_get(entries, "queue") {
                None | Some(Value::Nil) => json_error("Queue name is required", req_id),
                Some(_) => json_error("Queue name must be a string", req_id),
            };
        };
        if let Err(e) = validate_queue_name(q) {
            return error_reply(e, req_id);
        }
    }

    match cmd {
        "PUSH" | "PUSHB" | "PUSHF" => {
            core_push::handle(cmd, entries, raw_frame, ctx, req_id).await
        }
        "PULL" | "PULLB" => core_pull::handle(cmd, entries, ctx, req_id).await,
        "ACK" | "ACKB" | "FAIL" => {
            core_ack_fail::handle(cmd, entries, raw_frame, ctx, req_id).await
        }

        "GetJob"
        | "GetState"
        | "GetResult"
        | "GetJobCounts"
        | "GetCountsPerPriority"
        | "GetJobByCustomId"
        | "GetJobs"
        | "Count"
        | "GetProgress"
        | "GetChildrenValues"
        | "GetQueueLimits"
        | "GetDeduplicationJobId" => query::handle(cmd, entries, ctx, req_id).await,

        "Cancel"
        | "Progress"
        | "UpdateResult"
        | "Update"
        | "UpdateParent"
        | "ChangePriority"
        | "Promote"
        | "PromoteJobs" => manage_job::handle(cmd, entries, raw_frame, ctx, req_id).await,

        "MoveToDelayed"
        | "MoveToWait"
        | "MoveToWaitingChildren"
        | "ChangeDelay"
        | "Discard"
        | "WaitJob" => manage_state::handle(cmd, entries, ctx, req_id).await,

        "ExtendLock"
        | "ExtendLocks"
        | "GetFailedChildrenValues"
        | "GetIgnoredChildrenFailures"
        | "RemoveChildDependency"
        | "RemoveUnprocessedChildren"
        | "RemoveDeduplicationKey"
        | "RemoveJobDeduplicationKey" => manage_lock::handle(cmd, entries, ctx, req_id).await,

        "Pause" | "Resume" | "IsPaused" | "Drain" | "Obliterate" | "ListQueues" | "Clean" => {
            queue_ctrl::handle(cmd, entries, ctx, req_id).await
        }

        "Dlq" | "GetDlqStats" | "RetryDlq" | "PurgeDlq" | "RemoveDlqJob" | "RetryCompleted" => {
            dlq::handle(cmd, entries, ctx, req_id).await
        }

        "RateLimit"
        | "RateLimitClear"
        | "SetConcurrency"
        | "ClearConcurrency"
        | "SetStallConfig"
        | "GetStallConfig"
        | "SetDlqConfig"
        | "GetDlqConfig" => limits_cfg::handle(cmd, entries, ctx, req_id).await,

        "GetGroupsJobsCount"
        | "GetGroupJobsCount"
        | "GetGroupActiveCount"
        | "SetGroupRateLimit"
        | "GetGroupRateLimit"
        | "RemoveGroupRateLimit"
        | "GetGroupRateLimitTtl"
        | "SetGroupConcurrency"
        | "GetGroupConcurrency"
        | "RemoveGroupConcurrency"
        | "PauseGroup"
        | "ResumeGroup"
        | "IsGroupPaused"
        | "RateLimitGroup" => groups::handle(cmd, entries, ctx, req_id).await,

        "GetGroups"
        | "GetGroupsByStatus"
        | "GetGroupsCount"
        | "GetGroupsCountByStatus"
        | "GetGroupStatus"
        | "GetGroupJobs"
        | "GetCountsPerPriorityForGroup"
        | "DeleteGroup"
        | "DeleteGroups"
        | "GetGroupMeta"
        | "RemoveGroupMeta"
        | "RemoveOrphanedJobs"
        | "RepairMaxedGroup"
        | "RepairStalledKey" => group_admin::handle(cmd, entries, ctx, req_id).await,

        "Cron" | "CronGet" | "CronDelete" | "CronList" => {
            cron::handle(cmd, entries, ctx, req_id).await
        }

        "Stats" | "Metrics" | "TrimEvents" | "PublishEvent" | "Prometheus" | "Ping" | "Hello" => {
            monitoring::handle(cmd, entries, ctx, req_id).await
        }

        "AddLog"
        | "GetLogs"
        | "ClearLogs"
        | "StreamChunk"
        | "GetJobStream"
        | "JobHeartbeat"
        | "JobHeartbeatB" => monitoring_logs_hb::handle(cmd, entries, raw_frame, ctx, req_id).await,

        "Heartbeat"
        | "RegisterWorker"
        | "UnregisterWorker"
        | "ListWorkers"
        | "StorageStatus"
        | "CompactMemory" => workers_webhooks::handle(cmd, entries, ctx, req_id).await,

        "AddWebhook" | "RemoveWebhook" | "ListWebhooks" | "SetWebhookEnabled" => {
            webhooks_cmd::handle(cmd, entries, ctx, req_id).await
        }

        "DashboardOverview" | "DashboardQueues" | "DashboardQueue" => {
            dashboard::handle(cmd, entries, ctx, req_id).await
        }

        "RelayRegisterNode"
        | "RelayHeartbeat"
        | "RelayUnregisterNode"
        | "RelaySweepNodes" => relay_nodes::handle(cmd, entries, ctx, req_id).await,

        "RelayAddSubscription"
        | "RelayRemoveSubscription"
        | "RelayPublish"
        | "RelayReadInbox"
        | "RelayAck"
        | "RelayDeleteRetained" => relay_pubsub::handle(cmd, entries, ctx, req_id).await,

        "RelayGetCounts"
        | "RelayGetNodes"
        | "RelayGetSubscriptions"
        | "RelayGetPatterns"
        | "RelayGetRetained"
        | "RelayGetNamespaces"
        | "RelayGetNodeConnections" => relay_query::handle(cmd, entries, ctx, req_id).await,

        unknown => json_error(format!("Unknown command: '{unknown}'"), req_id),
    }
}

/// Convert JSON body + command name into `rmpv::Value::Map` entries so HTTP & WS share
/// the exact same command validation and dispatch pipeline as TCP!
pub fn json_command_to_entries(val: &serde_json::Value) -> Option<Vec<(Value, Value)>> {
    match json_to_rmpv(val) {
        Value::Map(m) => Some(m),
        _ => None,
    }
}

/// Helper to materialize a single Job JSON payload for HTTP endpoints.
pub fn job_view_json(job: &Job) -> serde_json::Value {
    job_to_json_value(job)
}

pub fn _unused_helpers_keep(_: HashMap<String, String>, _: JobInput) {
    let _ = json_to_msgpack_bytes;
}
