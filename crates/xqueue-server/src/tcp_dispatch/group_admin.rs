//! Job group enumeration, status, metadata, deletion, and repair command handlers.

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_safe_int, parse_strict_number};
use super::reply::{DispatchReply, encode_jobs_reply, error_reply, json_data, json_error, json_ok};
use rmpv::Value;
use xqueue_core::GroupStatus;
use xqueue_core::validation::validate_group_id;

fn parse_opt_bound(entries: &[(Value, Value)], key: &str, default: i64) -> Result<i64, String> {
    match map_get(entries, key) {
        None | Some(Value::Nil) => Ok(default),
        Some(v) => match parse_strict_number(v) {
            Some(n) if n.is_finite() => Ok(n.trunc() as i64),
            _ => Err(format!("{key} must be a finite number")),
        },
    }
}

fn parse_opt_nonneg(entries: &[(Value, Value)], key: &str) -> Result<Option<usize>, String> {
    match map_get(entries, key) {
        None | Some(Value::Nil) => Ok(None),
        Some(v) => match parse_strict_number(v) {
            Some(n) if n.is_finite() && n >= 0.0 => Ok(Some(n.trunc() as usize)),
            _ => Err(format!("{key} must be a non-negative finite number")),
        },
    }
}

fn require_gid(entries: &[(Value, Value)]) -> Result<&str, String> {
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

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "GetGroups" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let start = match parse_opt_bound(entries, "start", 0) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let end = match parse_opt_bound(entries, "end", -1) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b.get_groups(q, start, end).await {
                Ok(groups) => json_data(serde_json::json!({ "groups": groups }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupsByStatus" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let status = match get_str(entries, "status").and_then(GroupStatus::from_str_opt) {
                Some(st) => st,
                None => {
                    return json_error(
                        "status must be one of 'waiting', 'limited', 'maxed', or 'paused'",
                        req_id,
                    );
                }
            };
            let start = match parse_opt_bound(entries, "start", 0) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let end = match parse_opt_bound(entries, "end", -1) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b.get_groups_by_status(q, status, start, end).await {
                Ok(groups) => json_data(serde_json::json!({ "groups": groups }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupsCount" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.get_groups_count(q).await {
                Ok(count) => json_data(serde_json::json!({ "count": count }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupsCountByStatus" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.get_groups_count_by_status(q).await {
                Ok(counts) => json_data(serde_json::json!({ "counts": counts }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupStatus" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.get_group_status(q, g).await {
                Ok(status) => json_data(serde_json::json!({ "status": status }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupJobs" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let g = match require_gid(entries) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let start = match parse_opt_bound(entries, "start", 0) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let end = match parse_opt_bound(entries, "end", -1) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b.get_group_jobs(q, g, start, end).await {
                Ok(jobs) => encode_jobs_reply(&jobs, None, true, req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetCountsPerPriorityForGroup" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let g = match require_gid(entries) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let priorities = match map_get(entries, "priorities") {
                None | Some(Value::Nil) => None,
                Some(Value::Array(arr)) => {
                    let mut list = Vec::with_capacity(arr.len());
                    for item in arr {
                        let Some(n) = parse_safe_int(item) else {
                            return json_error(
                                "priorities must contain only safe integers",
                                req_id,
                            );
                        };
                        list.push(n);
                    }
                    Some(list)
                }
                Some(_) => {
                    return json_error("priorities must be an array of integers", req_id);
                }
            };
            match b.get_counts_per_priority_for_group(q, g, priorities).await {
                Ok(counts) => json_data(serde_json::json!({ "counts": counts }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "DeleteGroup" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.delete_group(q, g).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "DeleteGroups" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.delete_groups(q).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetGroupMeta" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.get_group_meta(q, g).await {
                Ok(meta) => json_data(serde_json::json!({ "meta": meta }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveGroupMeta" => {
            let (Some(q), Some(g)) = (get_str(entries, "queue"), get_str(entries, "groupId"))
            else {
                return json_error("queue and groupId are required", req_id);
            };
            match b.remove_group_meta(q, g).await {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveOrphanedJobs" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let count = match parse_opt_nonneg(entries, "count") {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let limit = match parse_opt_nonneg(entries, "limit") {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b.remove_orphaned_jobs(q, count, limit).await {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RepairMaxedGroup" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let g = match require_gid(entries) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let conc = match map_get(entries, "concurrency") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n > 0 => Some(n as usize),
                    _ => return json_error("concurrency must be a positive safe integer", req_id),
                },
            };
            match b.repair_maxed_group(q, g, conc).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RepairStalledKey" => {
            let Some(q) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.repair_stalled_key(q).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
