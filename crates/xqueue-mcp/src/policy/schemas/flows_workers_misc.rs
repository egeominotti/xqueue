//! JSON Schemas for `flows` (5), `workers` (7), `webhooks` (4), `monitoring` (9),
//! `workflows` (3), and dynamic meta-tools (3).

use super::{
    attempts_prop, backoff_prop, bounded_queue_prop, custom_job_id_prop, empty_obj, job_delay_prop,
    job_id_prop, job_name_prop, keep_jobs_prop, obj, priority_prop, queue_prop, stall_timeout_prop,
    strict_obj, timeout_prop,
};
use crate::policy::ALL_TOOLSETS;
use serde_json::{Value, json};

const WEBHOOK_EVENTS: [&str; 5] = [
    "job.pushed",
    "job.started",
    "job.completed",
    "job.failed",
    "job.progress",
];

const WORKFLOW_STATES: [&str; 7] = [
    "running",
    "waiting",
    "completed",
    "failed",
    "cancelled",
    "compensating",
    "compensation-stuck",
];

fn flow_opts_schema() -> Value {
    strict_obj(
        &[
            ("priority", priority_prop("Priority (higher = processed first)")),
            ("delay", job_delay_prop("Delay in milliseconds before processing")),
            ("attempts", attempts_prop("Max attempts, including the first (default: 3)")),
            ("backoff", backoff_prop()),
            ("timeout", timeout_prop()),
            ("jobId", custom_job_id_prop("Custom job id: must be new and contain no \":\"")),
            ("removeOnComplete", keep_jobs_prop("Retention policy on completion")),
            ("removeOnFail", keep_jobs_prop("Retention policy on final failure")),
            ("lifo", json!({ "type": "boolean", "description": "Run before older ready jobs of same priority" })),
            ("stallTimeout", stall_timeout_prop()),
        ],
        &[],
    )
}

fn flow_step_schema() -> Value {
    obj(
        &[
            ("name", job_name_prop("Job name/type")),
            ("queueName", queue_prop("Queue to run in")),
            ("data", json!({ "type": "object", "description": "Job payload data" })),
            ("opts", flow_opts_schema()),
        ],
        &["name", "queueName", "data"],
    )
}

pub(super) fn schema_for(name: &str) -> Option<Value> {
    let s = match name {
        // ---- flows (5) ----
        "bunqueue_add_flow" => obj(
            &[
                ("name", job_name_prop("Root job name/type")),
                ("queueName", queue_prop("Root queue name")),
                ("data", json!({ "type": "object", "description": "Root job payload" })),
                ("opts", flow_opts_schema()),
                ("children", json!({
                    "type": "array",
                    "description": "Child jobs (processed BEFORE this job)",
                    "items": {
                        "type": "object",
                        "properties": {
                            "name": job_name_prop("Job name/type"),
                            "queueName": queue_prop("Queue to run in"),
                            "data": { "type": "object" },
                            "opts": flow_opts_schema(),
                            "children": { "type": "array", "items": { "type": "object" } }
                        },
                        "required": ["name", "queueName"]
                    }
                })),
            ],
            &["name", "queueName"],
        ),
        "bunqueue_add_flow_chain" => obj(
            &[("steps", json!({ "type": "array", "minItems": 1, "items": flow_step_schema(), "description": "Steps executed in order, each depending on the previous" }))],
            &["steps"],
        ),
        "bunqueue_add_flow_bulk_then" => obj(
            &[
                ("parallel", json!({ "type": "array", "minItems": 1, "items": flow_step_schema(), "description": "Jobs that run in parallel" })),
                ("final", flow_step_schema()),
            ],
            &["parallel", "final"],
        ),
        "bunqueue_get_flow" => obj(
            &[
                ("jobId", job_id_prop("Job ID to get flow tree for")),
                ("queueName", queue_prop("Queue name where the job is located")),
                ("depth", json!({ "type": "integer", "minimum": 1, "description": "Max traversal depth (default: 10)" })),
                ("maxChildren", json!({ "type": "integer", "minimum": 1, "description": "Max children per level" })),
            ],
            &["jobId", "queueName"],
        ),
        "bunqueue_get_children_values" => obj(
            &[("parentJobId", job_id_prop("Parent job ID"))],
            &["parentJobId"],
        ),

        // ---- workers & HTTP handlers (7) ----
        "bunqueue_register_worker" => obj(
            &[
                ("name", json!({ "type": "string", "minLength": 1, "description": "Worker name/identifier" })),
                ("queues", json!({ "type": "array", "minItems": 1, "items": queue_prop("Queue name"), "description": "Queues this worker will process" })),
                ("concurrency", json!({ "type": "integer", "minimum": 1, "description": "Optional worker concurrency" })),
            ],
            &["name", "queues"],
        ),
        "bunqueue_unregister_worker" => obj(
            &[("workerId", json!({ "type": "string", "minLength": 1, "description": "Worker ID to unregister" }))],
            &["workerId"],
        ),
        "bunqueue_worker_heartbeat" => obj(
            &[("workerId", json!({ "type": "string", "minLength": 1, "description": "Worker ID" }))],
            &["workerId"],
        ),
        "bunqueue_list_workers" | "bunqueue_list_handlers" => empty_obj(),
        "bunqueue_register_handler" => obj(
            &[
                ("queue", queue_prop("Queue name to attach the handler to")),
                ("url", json!({ "type": "string", "format": "uri", "description": "HTTP/HTTPS endpoint URL to call when a job is processed" })),
                ("method", json!({ "type": "string", "enum": ["GET", "POST", "PUT", "DELETE"], "description": "HTTP method (GET, POST, PUT, DELETE)" })),
                ("headers", json!({ "type": "object", "additionalProperties": { "type": "string", "maxLength": 4096 }, "maxProperties": 32, "description": "Custom HTTP headers" })),
                ("body", json!({ "description": "Request body template for POST/PUT (defaults to job data)" })),
                ("timeoutMs", json!({ "type": "number", "minimum": 1000, "maximum": 120000, "description": "Request timeout in ms (default: 30000)" })),
            ],
            &["queue", "url", "method"],
        ),
        "bunqueue_unregister_handler" => obj(
            &[("queue", queue_prop("Queue name to remove the handler from"))],
            &["queue"],
        ),

        // ---- webhooks (4) ----
        "bunqueue_add_webhook" => obj(
            &[
                ("url", json!({ "type": "string", "format": "uri", "description": "Webhook URL to receive POST requests" })),
                ("events", json!({ "type": "array", "minItems": 1, "items": { "type": "string", "enum": WEBHOOK_EVENTS }, "description": "Events to subscribe to" })),
                ("queue", queue_prop("Limit to a specific queue (omit for all queues)")),
                ("secret", json!({ "type": "string", "description": "Optional HMAC signing secret" })),
            ],
            &["url", "events"],
        ),
        "bunqueue_remove_webhook" => obj(
            &[("id", json!({ "type": "string", "minLength": 1, "description": "Webhook ID to remove" }))],
            &["id"],
        ),
        "bunqueue_list_webhooks" => empty_obj(),
        "bunqueue_set_webhook_enabled" => obj(
            &[
                ("id", json!({ "type": "string", "minLength": 1, "description": "Webhook ID" })),
                ("enabled", json!({ "type": "boolean", "description": "Whether the webhook should be enabled" })),
            ],
            &["id", "enabled"],
        ),

        // ---- monitoring (9 incl. capabilities) ----
        "bunqueue_get_capabilities"
        | "bunqueue_get_stats"
        | "bunqueue_get_per_queue_stats"
        | "bunqueue_get_memory_stats"
        | "bunqueue_get_storage_status"
        | "bunqueue_get_prometheus_metrics"
        | "bunqueue_compact_memory" => empty_obj(),
        "bunqueue_diagnose_queue" => obj(&[("queue", bounded_queue_prop("Queue name"))], &["queue"]),
        "bunqueue_get_queue_stats" => obj(&[("queue", queue_prop("Queue name"))], &["queue"]),

        // ---- workflows (3) ----
        "bunqueue_list_workflow_executions" => obj(
            &[
                ("workflowName", json!({ "type": "string", "minLength": 1, "description": "Only executions of this workflow" })),
                ("state", json!({ "type": "string", "enum": WORKFLOW_STATES, "description": "Only executions in this state" })),
                ("limit", json!({ "type": "integer", "minimum": 1, "maximum": 1000, "description": "Page size (default 50, max 1000)" })),
                ("offset", json!({ "type": "integer", "minimum": 0, "description": "Rows to skip (default 0)" })),
            ],
            &[],
        ),
        "bunqueue_get_workflow_execution" => obj(
            &[("executionId", json!({ "type": "string", "minLength": 1, "description": "Workflow execution id" }))],
            &["executionId"],
        ),
        "bunqueue_signal_workflow" => obj(
            &[
                ("executionId", json!({ "type": "string", "minLength": 1, "description": "Workflow execution id" })),
                ("event", json!({ "type": "string", "minLength": 1, "description": "Event name of the waitFor gate" })),
                ("payload", json!({ "description": "Any JSON value delivered to the workflow" })),
            ],
            &["executionId", "event"],
        ),

        // ---- dynamic discovery meta-tools (3) ----
        "bunqueue_enable_toolsets" => {
            let ids: Vec<&str> = ALL_TOOLSETS.iter().map(|(k, _)| *k).collect();
            obj(
                &[("toolsets", json!({ "type": "array", "minItems": 1, "items": { "type": "string", "enum": ids }, "description": "Toolsets to load" }))],
                &["toolsets"],
            )
        }
        "bunqueue_call_tool" => obj(
            &[
                ("name", json!({ "type": "string", "minLength": 1, "description": "Tool name, e.g. bunqueue_get_job_counts" })),
                ("arguments", json!({ "type": "object", "description": "Tool arguments" })),
            ],
            &["name"],
        ),
        "bunqueue_find_tools" => obj(
            &[("request", json!({ "type": "string", "minLength": 1, "description": "What you want to do, in plain language" }))],
            &["request"],
        ),
        _ => return None,
    };
    Some(s)
}
