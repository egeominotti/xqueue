//! Real JSON Schema definitions for all 85 MCP tools (79 primary + 3 workflow + 3 dynamic).

mod flows_workers_misc;
mod jobs_processing;
mod queues_dlq_cron_limits;

use super::ConfirmMode;
use serde_json::{Map, Value, json};

pub const MAX_PRIORITY: i64 = 1_000_000;
pub const MAX_DELAY_MS: i64 = 365 * 24 * 60 * 60 * 1000;
pub const MAX_ATTEMPTS: i64 = 1_000;
pub const MAX_PROCESSING_MS: i64 = 24 * 60 * 60 * 1000;
pub const MAX_BACKOFF_DELAY_MS: i64 = 86_400_000;
pub const MAX_ID_LENGTH: i64 = 1024;
pub const MAX_TAG_LENGTH: i64 = 256;
pub const MIN_LOCK_MS: i64 = 1000;

/// Build the exact JSON Schema (`inputSchema`) for a tool, adding the `confirm` string
/// property when `confirm_mode == ConfirmMode::Destructive` and the tool is guarded.
pub fn input_schema_for(
    name: &str,
    confirm_target: Option<&str>,
    confirm_mode: ConfirmMode,
) -> Value {
    let mut schema = jobs_processing::schema_for(name)
        .or_else(|| queues_dlq_cron_limits::schema_for(name))
        .or_else(|| flows_workers_misc::schema_for(name))
        .unwrap_or_else(empty_obj);

    if confirm_mode == ConfirmMode::Destructive
        && let Some(target) = confirm_target
        && let Some(props) = schema.get_mut("properties").and_then(Value::as_object_mut)
    {
        props.insert(
            "confirm".into(),
            json!({
                "type": "string",
                "description": format!(
                    "Only when the client cannot ask the user: the exact {target} this call acts on, set after the user explicitly approved it."
                )
            }),
        );
    }
    schema
}

pub(super) fn empty_obj() -> Value {
    json!({
        "type": "object",
        "properties": {},
        "additionalProperties": false
    })
}

pub(super) fn obj(props: &[(&str, Value)], required: &[&str]) -> Value {
    let mut map = Map::with_capacity(props.len());
    for (k, v) in props {
        map.insert((*k).to_string(), v.clone());
    }
    let mut root = Map::new();
    root.insert("type".into(), json!("object"));
    root.insert("properties".into(), Value::Object(map));
    if !required.is_empty() {
        root.insert("required".into(), json!(required));
    }
    Value::Object(root)
}

pub(super) fn strict_obj(props: &[(&str, Value)], required: &[&str]) -> Value {
    let mut v = obj(props, required);
    if let Some(m) = v.as_object_mut() {
        m.insert("additionalProperties".into(), json!(false));
    }
    v
}

pub(super) fn queue_prop(desc: &str) -> Value {
    json!({ "type": "string", "minLength": 1, "description": desc })
}

pub(super) fn bounded_queue_prop(desc: &str) -> Value {
    json!({ "type": "string", "minLength": 1, "maxLength": MAX_ID_LENGTH, "description": desc })
}

pub(super) fn job_name_prop(desc: &str) -> Value {
    json!({ "type": "string", "minLength": 1, "description": desc })
}

pub(super) fn job_id_prop(desc: &str) -> Value {
    json!({ "type": "string", "minLength": 1, "description": desc })
}

pub(super) fn priority_prop(desc: &str) -> Value {
    json!({
        "type": "integer",
        "minimum": -MAX_PRIORITY,
        "maximum": MAX_PRIORITY,
        "description": desc
    })
}

pub(super) fn delay_prop(desc: &str) -> Value {
    json!({ "type": "number", "minimum": 0, "maximum": MAX_DELAY_MS, "description": desc })
}

pub(super) fn job_delay_prop(desc: &str) -> Value {
    json!({ "type": "number", "maximum": MAX_DELAY_MS, "description": desc })
}

pub(super) fn attempts_prop(desc: &str) -> Value {
    json!({ "type": "integer", "minimum": 1, "maximum": MAX_ATTEMPTS, "description": desc })
}

pub(super) fn backoff_prop() -> Value {
    json!({
        "description": "Retry backoff in ms (exponential base) or { type, delay?, maxDelay?, jitter? }",
        "oneOf": [
            { "type": "number", "minimum": 0, "maximum": MAX_BACKOFF_DELAY_MS },
            {
                "type": "object",
                "properties": {
                    "type": { "type": "string", "minLength": 1 },
                    "delay": { "type": "number", "minimum": 0, "maximum": MAX_BACKOFF_DELAY_MS },
                    "maxDelay": { "type": "number", "minimum": 0, "maximum": MAX_BACKOFF_DELAY_MS },
                    "jitter": { "type": "number", "minimum": 0, "maximum": 1 }
                },
                "required": ["type"]
            }
        ]
    })
}

pub(super) fn timeout_prop() -> Value {
    json!({
        "type": "number",
        "minimum": 0,
        "maximum": MAX_PROCESSING_MS,
        "description": "Processing timeout in ms; an attempt that runs longer fails and is retried"
    })
}

pub(super) fn stall_timeout_prop() -> Value {
    json!({
        "type": "number",
        "minimum": 0,
        "maximum": MAX_PROCESSING_MS,
        "description": "Ms without a heartbeat before this active job counts as stalled"
    })
}

pub(super) fn custom_job_id_prop(desc: &str) -> Value {
    json!({ "type": "string", "minLength": 1, "maxLength": MAX_ID_LENGTH, "description": desc })
}

pub(super) fn dedup_prop(desc: &str) -> Value {
    json!({
        "type": "object",
        "description": desc,
        "properties": {
            "id": { "type": "string", "minLength": 1, "maxLength": MAX_ID_LENGTH, "description": "Deduplication key (scoped to the queue)" },
            "ttl": { "type": "number", "minimum": 1, "maximum": MAX_DELAY_MS, "description": "Key lifetime in ms" },
            "extend": { "type": "boolean", "description": "Restart ttl on duplicate (requires ttl)" },
            "replace": { "type": "boolean", "description": "Replace waiting or delayed holder" }
        },
        "required": ["id"]
    })
}

pub(super) fn tags_prop() -> Value {
    json!({
        "type": "array",
        "items": { "type": "string", "maxLength": MAX_TAG_LENGTH },
        "description": "Labels stored on the job"
    })
}

pub(super) fn keep_jobs_prop(desc: &str) -> Value {
    json!({
        "description": desc,
        "oneOf": [
            { "type": "boolean" },
            { "type": "integer", "minimum": -1 },
            {
                "type": "object",
                "properties": {
                    "age": { "type": "number", "minimum": 0, "description": "Keep finished jobs up to this age in seconds" },
                    "count": { "type": "integer", "minimum": -1, "description": "Keep at most this many finished jobs" },
                    "limit": { "type": "integer", "minimum": 1, "description": "Maximum finished jobs pruned per transition" }
                }
            }
        ]
    })
}

pub(super) fn job_option_entries() -> Vec<(&'static str, Value)> {
    vec![
        ("priority", priority_prop("Priority (higher = processed first)")),
        ("delay", job_delay_prop("Delay in milliseconds before processing")),
        ("attempts", attempts_prop("Max attempts, including the first (default: 3)")),
        ("backoff", backoff_prop()),
        ("timeout", timeout_prop()),
        ("jobId", custom_job_id_prop("Custom job id (server-wide)")),
        ("deduplication", dedup_prop("Deduplicate within the queue while the holder is pending or active")),
        ("removeOnComplete", keep_jobs_prop("Retention policy on completion")),
        ("removeOnFail", keep_jobs_prop("Retention policy on final failure")),
        ("durable", json!({ "type": "boolean", "description": "Write to disk before returning" })),
        ("lifo", json!({ "type": "boolean", "description": "Run before older ready jobs of same priority" })),
        ("tags", tags_prop()),
        ("stallTimeout", stall_timeout_prop()),
    ]
}

pub(super) fn lock_owner_prop() -> Value {
    json!({
        "type": "string",
        "minLength": 1,
        "maxLength": MAX_TAG_LENGTH,
        "description": "Lock owner: pulled jobs are locked and returned with a token"
    })
}

pub(super) fn lock_ttl_prop(desc: &str) -> Value {
    json!({ "type": "number", "minimum": MIN_LOCK_MS, "maximum": MAX_PROCESSING_MS, "description": desc })
}

pub(super) fn lock_token_prop(desc: &str) -> Value {
    json!({ "type": "string", "minLength": 1, "description": desc })
}
