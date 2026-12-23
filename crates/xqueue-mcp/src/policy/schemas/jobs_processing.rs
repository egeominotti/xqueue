//! JSON Schemas for `jobs` (13), `job-control` (7), and `processing` (8) toolsets.

use super::{
    MAX_ID_LENGTH, delay_prop, job_id_prop, job_name_prop, job_option_entries, lock_owner_prop,
    lock_token_prop, lock_ttl_prop, obj, priority_prop, queue_prop,
};
use serde_json::{Value, json};

pub(super) fn schema_for(name: &str) -> Option<Value> {
    let s = match name {
        // ---- jobs (13) ----
        "xqueue_add_job" => {
            let mut props = vec![
                ("queue", queue_prop("Queue name")),
                ("name", job_name_prop("Job name/type")),
                ("data", json!({ "type": "object", "description": "Job payload data" })),
            ];
            props.extend(job_option_entries());
            obj(&props, &["queue", "name", "data"])
        }
        "xqueue_add_jobs_bulk" => {
            let mut item_props = vec![
                ("name", job_name_prop("Job name/type")),
                ("data", json!({ "type": "object", "description": "Job payload data" })),
            ];
            item_props.extend(job_option_entries());
            let item = obj(&item_props, &["name", "data"]);
            obj(
                &[
                    ("queue", queue_prop("Queue name")),
                    ("jobs", json!({ "type": "array", "items": item, "description": "Array of jobs to add" })),
                ],
                &["queue", "jobs"],
            )
        }
        "xqueue_get_job"
        | "xqueue_get_job_state"
        | "xqueue_get_job_result"
        | "xqueue_get_progress"
        | "xqueue_get_job_logs" => obj(&[("jobId", job_id_prop("Job ID"))], &["jobId"]),
        "xqueue_get_job_by_custom_id" => obj(
            &[("customId", json!({ "type": "string", "minLength": 1, "description": "Custom job ID" }))],
            &["customId"],
        ),
        "xqueue_wait_for_job" => obj(
            &[
                ("jobId", job_id_prop("Job ID to wait for")),
                ("timeoutMs", json!({ "type": "number", "minimum": 100, "maximum": 30000, "description": "Maximum wait time in milliseconds" })),
            ],
            &["jobId", "timeoutMs"],
        ),
        "xqueue_observe_job" => obj(
            &[
                ("jobId", json!({ "type": "string", "minLength": 1, "maxLength": MAX_ID_LENGTH, "description": "Job ID" })),
                ("timeoutMs", json!({ "type": "integer", "minimum": 0, "maximum": 30000, "description": "Observation timeout in ms (0 = snapshot)" })),
                ("pollIntervalMs", json!({ "type": "integer", "minimum": 25, "maximum": 1000, "description": "Polling interval in ms" })),
            ],
            &["jobId"],
        ),
        "xqueue_update_progress" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("progress", json!({ "type": "number", "minimum": 0, "maximum": 100, "description": "Progress value (0-100)" })),
                ("message", json!({ "type": "string", "description": "Optional progress message" })),
            ],
            &["jobId", "progress"],
        ),
        "xqueue_add_job_log" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("message", json!({ "type": "string", "description": "Log message" })),
                ("level", json!({ "type": "string", "enum": ["info", "warn", "error"], "description": "Log level (default: info)" })),
            ],
            &["jobId", "message"],
        ),
        "xqueue_clear_job_logs" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("keepLogs", json!({ "type": "integer", "minimum": 0, "description": "Number of recent log entries to keep (default: 0 = clear all)" })),
            ],
            &["jobId"],
        ),

        // ---- job-control (7) ----
        "xqueue_cancel_job" => obj(&[("jobId", job_id_prop("Job ID to cancel"))], &["jobId"]),
        "xqueue_discard_job" => obj(&[("jobId", job_id_prop("Job ID to discard"))], &["jobId"]),
        "xqueue_promote_job" => obj(&[("jobId", job_id_prop("Job ID to promote"))], &["jobId"]),
        "xqueue_update_job_data" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("data", json!({ "type": "object", "description": "New job payload data" })),
            ],
            &["jobId", "data"],
        ),
        "xqueue_change_job_priority" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("priority", priority_prop("New priority value")),
            ],
            &["jobId", "priority"],
        ),
        "xqueue_move_to_delayed" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("delay", delay_prop("Delay in milliseconds")),
            ],
            &["jobId", "delay"],
        ),
        "xqueue_change_delay" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("delay", delay_prop("New delay in milliseconds")),
            ],
            &["jobId", "delay"],
        ),

        // ---- processing (8) ----
        "xqueue_pull_job" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("timeoutMs", json!({ "type": "number", "minimum": 0, "maximum": 30000, "description": "Long-poll timeout in ms (0 = no wait)" })),
                ("owner", lock_owner_prop()),
                ("lockTtl", lock_ttl_prop("Lock lifetime in ms (default: 30000; requires owner)")),
            ],
            &["queue"],
        ),
        "xqueue_pull_job_batch" => obj(
            &[
                ("queue", queue_prop("Queue name")),
                ("count", json!({ "type": "integer", "minimum": 1, "maximum": 1000, "description": "Number of jobs to pull" })),
                ("timeoutMs", json!({ "type": "number", "minimum": 0, "maximum": 30000, "description": "Long-poll timeout in ms (0 = no wait)" })),
                ("owner", lock_owner_prop()),
                ("lockTtl", lock_ttl_prop("Lock lifetime in ms (default: 30000; requires owner)")),
            ],
            &["queue", "count"],
        ),
        "xqueue_ack_job" => obj(
            &[
                ("jobId", job_id_prop("Job ID to acknowledge")),
                ("result", json!({ "description": "Optional result data" })),
                ("token", lock_token_prop("Lock token returned by pull with owner")),
            ],
            &["jobId"],
        ),
        "xqueue_ack_job_batch" => obj(
            &[
                ("jobIds", json!({ "type": "array", "items": { "type": "string", "minLength": 1 }, "minItems": 1, "description": "Array of job IDs to acknowledge" })),
                ("tokens", json!({ "type": "array", "items": { "type": "string" }, "description": "Lock tokens aligned with jobIds (use \"\" for unlocked jobs)" })),
            ],
            &["jobIds"],
        ),
        "xqueue_fail_job" => obj(
            &[
                ("jobId", job_id_prop("Job ID to fail")),
                ("error", json!({ "type": "string", "description": "Error message" })),
                ("token", lock_token_prop("Lock token returned by pull with owner")),
                ("unrecoverable", json!({ "type": "boolean", "description": "Skip remaining attempts and move straight to DLQ (default: false)" })),
            ],
            &["jobId"],
        ),
        "xqueue_job_heartbeat" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("token", lock_token_prop("Lock token of a job pulled with an owner; renews its lock")),
            ],
            &["jobId"],
        ),
        "xqueue_job_heartbeat_batch" => obj(
            &[
                ("jobIds", json!({ "type": "array", "items": { "type": "string", "minLength": 1 }, "minItems": 1, "description": "Array of job IDs" })),
                ("tokens", json!({ "type": "array", "items": { "type": "string" }, "description": "Lock tokens aligned with jobIds" })),
            ],
            &["jobIds"],
        ),
        "xqueue_extend_lock" => obj(
            &[
                ("jobId", job_id_prop("Job ID")),
                ("token", lock_token_prop("Lock token returned by pull with owner")),
                ("duration", lock_ttl_prop("New lock lifetime from now, in ms (1000 to 86,400,000)")),
            ],
            &["jobId", "token", "duration"],
        ),
        _ => return None,
    };
    Some(s)
}
