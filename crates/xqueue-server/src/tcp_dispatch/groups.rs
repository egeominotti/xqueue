//! Job group count, rate-limit, concurrency, and pause/resume command handlers.

use super::DispatchContext;
use super::parse::{get_i64, get_str, map_get, parse_safe_int, validate_concurrency_ttl_seconds};
use super::reply::{DispatchReply, error_reply, json_data, json_error, json_ok};
use rmpv::Value;
use xqueue_core::validation::validate_group_id;

fn require_group_id(entries: &[(Value, Value)]) -> Result<&str, String> {
    match map_get(entries, "groupId") {
        None | Some(Value::Nil) => Err("groupId is required".into()),
        Some(Value::String(s)) => {
            let gid = s.as_str().unwrap_or("");
            validate_group_id(gid).map_err(|e| e.to_string())?;
            Ok(gid)
        }
        Some(_) => Err("groupId must be a string".into()),
    }
}

fn require_pos_safe_int(entries: &[(Value, Value)], key: &str) -> Result<i64, String> {
    match map_get(entries, key).and_then(parse_safe_int) {
        Some(n) if n > 0 => Ok(n),
        _ => Err(format!("{key} must be a positive safe integer")),
    }
}

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "GetGroupsJobsCount" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let max_count = get_i64(entries, "maxCount").map(|n| n.max(0) as usize);
            match b.get_groups_jobs_count(queue, max_count).await {
                Ok(count) => json_data(serde_json::json!({ "count": count }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupJobsCount" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.get_group_jobs_count(q, g).await {
                Ok(count) => json_data(serde_json::json!({ "count": count }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupActiveCount" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.get_group_active_count(q, g).await {
                Ok(count) => json_data(serde_json::json!({ "count": count }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "SetGroupRateLimit" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let g = match require_group_id(entries) {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            let max = match require_pos_safe_int(entries, "max") {
                Ok(v) => v as u64,
                Err(msg) => return json_error(msg, req_id),
            };
            let dur = match require_pos_safe_int(entries, "duration") {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            match b.set_group_rate_limit(q, g, max, dur).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupRateLimit" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.get_group_rate_limit(q, g).await {
                Ok(limit) => json_data(serde_json::json!({ "limit": limit }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveGroupRateLimit" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.remove_group_rate_limit(q, g).await {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupRateLimitTtl" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            let max_jobs = get_i64(entries, "maxJobs").map(|n| n.max(0) as u64);
            match b.get_group_rate_limit_ttl(q, g, max_jobs).await {
                Ok(ttl) => json_data(serde_json::json!({ "ttl": ttl }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "SetGroupConcurrency" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let g = match require_group_id(entries) {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            let conc = match require_pos_safe_int(entries, "concurrency") {
                Ok(v) => v as usize,
                Err(msg) => return json_error(msg, req_id),
            };
            let ttl_sec = match validate_concurrency_ttl_seconds(entries) {
                Ok(v) => v,
                Err(e) => return error_reply(e, req_id),
            };
            match b.set_group_concurrency(q, g, conc, ttl_sec).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupConcurrency" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.get_group_concurrency(q, g).await {
                Ok(concurrency) => {
                    json_data(serde_json::json!({ "concurrency": concurrency }), req_id)
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveGroupConcurrency" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.remove_group_concurrency(q, g).await {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "PauseGroup" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.pause_group(q, g).await {
                Ok(changed) => json_data(serde_json::json!({ "changed": changed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ResumeGroup" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.resume_group(q, g).await {
                Ok(changed) => json_data(serde_json::json!({ "changed": changed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "IsGroupPaused" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.is_group_paused(q, g).await {
                Ok(paused) => json_data(serde_json::json!({ "paused": paused }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RateLimitGroup" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let g = match require_group_id(entries) {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            let dur = match require_pos_safe_int(entries, "duration") {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            match b.rate_limit_group(q, g, dur).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
