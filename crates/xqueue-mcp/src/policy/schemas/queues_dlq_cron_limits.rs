//! JSON Schemas for `queues` (12), `dlq` (5), `cron` (4), and `limits` (5) toolsets.

use super::{
    MAX_DELAY_MS, attempts_prop, backoff_prop, bounded_queue_prop, dedup_prop, empty_obj,
    job_delay_prop, job_name_prop, keep_jobs_prop, obj, priority_prop, queue_prop,
    stall_timeout_prop, timeout_prop,
};
use serde_json::{Value, json};

const LISTABLE_STATES: [&str; 8] = [
    "waiting",
    "prioritized",
    "delayed",
    "active",
    "completed",
    "failed",
    "paused",
    "waiting-children",
];

const DLQ_REASONS: [&str; 7] = [
    "explicit_fail",
    "max_attempts_exceeded",
    "timeout",
    "stalled",
    "ttl_expired",
    "worker_lost",
    "unknown",
];

pub(super) fn schema_for(name: &str) -> Option<Value> {
    let s = match name {
        // ---- queues (12) ----
        "bunqueue_list_queues" => empty_obj(),
        "bunqueue_count_jobs"
        | "bunqueue_get_job_counts"
        | "bunqueue_get_counts_per_priority"
        | "bunqueue_is_paused"
        | "bunqueue_pause_queue"
        | "bunqueue_resume_queue"
        | "bunqueue_drain_queue"
        | "bunqueue_obliterate_queue" => obj(&[("queue", queue_prop("Queue name"))], &["queue"]),
        "bunqueue_get_jobs" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("state", json!({ "type": "string", "enum": LISTABLE_STATES, "description": "Filter by job state" })),
                ("start", json!({ "type": "integer", "minimum": 0, "description": "Start index for pagination (default: 0)" })),
                ("end", json!({ "type": "integer", "minimum": 0, "description": "End index for pagination (default: 20)" })),
            ],
            &["queue"],
        ),
        "bunqueue_list_jobs_page" => obj(
            &[
                ("queue", bounded_queue_prop("Queue name")),
                ("state", json!({ "type": "string", "enum": LISTABLE_STATES, "description": "Filter by job state" })),
                ("offset", json!({ "type": "integer", "minimum": 0, "description": "Pagination offset (default: 0)" })),
                ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 100, "description": "Page size (1..100, default: 20)" })),
                ("includeData", json!({ "type": "boolean", "description": "Include bounded job payload data (default: false)" })),
            ],
            &["queue"],
        ),
        "bunqueue_clean_queue" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("graceMs", json!({ "type": "number", "minimum": 0, "description": "Grace period in ms - only remove jobs older than this" })),
                ("state", json!({ "type": "string", "enum": ["completed", "failed"], "description": "State to clean (default: both completed and failed)" })),
                ("limit", json!({ "type": "integer", "minimum": 1, "description": "Maximum number of jobs to remove in total" })),
            ],
            &["queue", "graceMs"],
        ),

        // ---- dlq (5) ----
        "bunqueue_get_dlq" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 100, "description": "Max entries to return (default: 20, max 100)" })),
                ("offset", json!({ "type": "integer", "minimum": 0, "description": "Matching entries to skip first (default: 0)" })),
                ("reason", json!({ "type": "string", "enum": DLQ_REASONS, "description": "Only entries whose last failure has this reason" })),
            ],
            &["queue"],
        ),
        "bunqueue_get_dlq_stats" | "bunqueue_purge_dlq" => {
            obj(&[("queue", queue_prop("Queue name"))], &["queue"])
        }
        "bunqueue_retry_dlq" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("jobId", json!({ "type": "string", "minLength": 1, "description": "Specific job ID to retry (omit to retry all)" })),
            ],
            &["queue"],
        ),
        "bunqueue_retry_completed" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("jobId", json!({ "type": "string", "minLength": 1, "description": "Specific job ID to retry (omit to retry all completed)" })),
            ],
            &["queue"],
        ),

        // ---- cron (4) ----
        "bunqueue_add_cron" => obj(
            &[
                ("name", json!({ "type": "string", "minLength": 1, "description": "Unique schedule name" })),
                ("queue", queue_prop("Target queue name")),
                ("data", json!({ "type": "object", "description": "Payload of every job the schedule adds" })),
                ("schedule", json!({ "type": "string", "description": "Cron pattern (5 or 6 fields, or shortcut like @hourly)" })),
                ("repeatEvery", json!({ "type": "integer", "minimum": 1, "description": "Alternative to schedule: run every N milliseconds" })),
                ("jobName", job_name_prop("Name of every job the schedule adds (default: \"default\")")),
                ("priority", priority_prop("Priority of every job the schedule adds (default: 0)")),
                ("timezone", json!({ "type": "string", "minLength": 1, "description": "IANA time zone of the cron pattern, e.g. \"Europe/Rome\" (default: UTC)" })),
                ("maxLimit", json!({ "type": "integer", "minimum": 1, "description": "Remove schedule after this many runs" })),
                ("immediately", json!({ "type": "boolean", "description": "Also run once right away when created" })),
                ("skipIfNoWorker", json!({ "type": "boolean", "description": "Skip runs while no worker is registered (default: false)" })),
                ("preventOverlap", json!({ "type": "boolean", "description": "Add nothing while previous job is pending/active (default: true)" })),
                ("skipMissedOnRestart", json!({ "type": "boolean", "description": "After a restart, skip missed runs (default: true)" })),
                ("deduplication", dedup_prop("Deduplicate the schedule's jobs by this key")),
                ("attempts", attempts_prop("Max attempts of every job the schedule adds (default: 3)")),
                ("backoff", backoff_prop()),
                ("timeout", timeout_prop()),
                ("delay", job_delay_prop("Delay in ms before each added job becomes ready")),
                ("stallTimeout", stall_timeout_prop()),
                ("removeOnComplete", keep_jobs_prop("Retention policy for each completed job")),
                ("removeOnFail", keep_jobs_prop("Retention policy for each finally failed job")),
            ],
            &["name", "queue", "data"],
        ),
        "bunqueue_list_crons" => empty_obj(),
        "bunqueue_get_cron" => obj(
            &[("name", json!({ "type": "string", "minLength": 1, "description": "Cron job name" }))],
            &["name"],
        ),
        "bunqueue_delete_cron" => obj(
            &[("name", json!({ "type": "string", "minLength": 1, "description": "Cron job name to delete" }))],
            &["name"],
        ),

        // ---- limits (5) ----
        "bunqueue_set_rate_limit" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("limit", json!({ "type": "integer", "minimum": 1, "description": "Max jobs started per window" })),
                ("duration", json!({ "type": "integer", "minimum": 1, "maximum": MAX_DELAY_MS, "description": "Window length in ms (default: 1000)" })),
            ],
            &["queue", "limit"],
        ),
        "bunqueue_set_concurrency" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("limit", json!({ "type": "integer", "minimum": 1, "description": "Max concurrent active jobs" })),
            ],
            &["queue", "limit"],
        ),
        "bunqueue_clear_rate_limit"
        | "bunqueue_clear_concurrency"
        | "bunqueue_get_queue_limits" => obj(&[("queue", queue_prop("Queue name"))], &["queue"]),
        _ => return None,
    };
    Some(s)
}
