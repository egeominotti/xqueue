//! Cron scheduler command handlers (`Cron`, `CronGet`, `CronDelete`, `CronList`).

use super::DispatchContext;
use super::parse::{
    cron_to_json, get_bool, get_i64, get_str, map_get, parse_safe_int, parse_strict_number,
};
use super::reply::{DispatchReply, error_reply, json_error, json_ok, with_req_id};
use rmpv::Value;
use xqueue_core::codec::{encode_js_safe_value, rmpv_to_json};
use xqueue_core::validation::validate_queue_name;
use xqueue_core::{CronJob, CronJobOptions, DeduplicationPolicy};

fn normalize_legacy_cron_payload(
    entries: &[(Value, Value)],
) -> Result<(String, Value), String> {
    let raw_data = map_get(entries, "data").cloned().unwrap_or(Value::Nil);
    match map_get(entries, "jobName") {
        Some(v) if !v.is_nil() => {
            let Some(name) = v.as_str().filter(|s| !s.is_empty() && s.len() <= 256) else {
                return Err("Job name must be a non-empty string of at most 256 characters".into());
            };
            Ok((name.to_string(), raw_data))
        }
        _ => {
            if let Value::Map(ref dm) = raw_data
                && let Some(Value::String(ns)) = map_get(dm, "name")
                && let Some(name_str) = ns.as_str()
            {
                if name_str.is_empty() || name_str.len() > 256 {
                    return Err(
                        "Job name must be a non-empty string of at most 256 characters".into(),
                    );
                }
                let rest: Vec<(Value, Value)> = dm
                    .iter()
                    .filter(|(k, _)| k.as_str() != Some("name"))
                    .cloned()
                    .collect();
                return Ok((name_str.to_string(), Value::Map(rest)));
            }
            Ok(("default".to_string(), raw_data))
        }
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
        "Cron" => {
            let Some(name) = get_str(entries, "name") else {
                return json_error("Cron name must be a non-empty string (max 256 chars)", req_id);
            };
            if name.trim().is_empty() || name.len() > 256 {
                return json_error("Cron name must be a non-empty string (max 256 chars)", req_id);
            }
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            if let Err(e) = validate_queue_name(queue) {
                return error_reply(e, req_id);
            }
            let start_date = match map_get(entries, "startDate") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_strict_number(v) {
                    Some(n) if n.is_finite() => Some(n.trunc() as i64),
                    _ => return json_error("Cron startDate must be a finite timestamp", req_id),
                },
            };
            let end_date = match map_get(entries, "endDate") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_strict_number(v) {
                    Some(n) if n.is_finite() => Some(n.trunc() as i64),
                    _ => return json_error("Cron endDate must be a finite timestamp", req_id),
                },
            };
            let scheduler_key = match map_get(entries, "schedulerKey") {
                None | Some(Value::Nil) => None,
                Some(v) => match v.as_str() {
                    Some(s) => Some(s.to_string()),
                    None => return json_error("Cron schedulerKey must be a string", req_id),
                },
            };
            let priority = match map_get(entries, "priority") {
                None | Some(Value::Nil) => 0.0,
                Some(v) => match parse_strict_number(v) {
                    Some(n) if n.is_finite() => n,
                    _ => return json_error("Cron priority must be a finite number", req_id),
                },
            };
            let repeat_every = match map_get(entries, "repeatEvery") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 1 => Some(n),
                    _ => {
                        return json_error(
                            "Cron repeatEvery must be a positive safe integer number of milliseconds",
                            req_id,
                        );
                    }
                },
            };
            let schedule = match map_get(entries, "schedule") {
                None | Some(Value::Nil) => None,
                Some(v) => match v.as_str() {
                    Some(s) if !s.is_empty() => Some(s.to_string()),
                    Some(_) => None,
                    None => return json_error("Cron schedule must be a string", req_id),
                },
            };
            if schedule.is_none() && repeat_every.is_none() {
                return json_error("Cron job must have either schedule or repeatEvery", req_id);
            }
            let (job_name, data_val) = match normalize_legacy_cron_payload(entries) {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            let data_mp = encode_js_safe_value(&data_val)
                .unwrap_or_default()
                .into_boxed_slice();
            let dedup = map_get(entries, "dedup").and_then(|v| {
                serde_json::from_value::<DeduplicationPolicy>(rmpv_to_json(v)).ok()
            });
            let job_options = map_get(entries, "jobOptions").and_then(|v| {
                serde_json::from_value::<CronJobOptions>(rmpv_to_json(v)).ok()
            });
            let immediately = get_bool(entries, "immediately").unwrap_or(false);
            let max_limit = get_i64(entries, "maxLimit")
                .filter(|&n| n > 0)
                .map(|n| n as u64);
            let cron = CronJob {
                name: name.to_string(),
                job_name,
                queue: queue.to_string(),
                data_msgpack: data_mp,
                schedule,
                repeat_every,
                priority,
                next_run: 0,
                executions: 0,
                max_limit,
                timezone: get_str(entries, "timezone").map(ToString::to_string),
                unique_key: get_str(entries, "uniqueKey").map(ToString::to_string),
                dedup,
                skip_missed_on_restart: get_bool(entries, "skipMissedOnRestart").unwrap_or(true),
                skip_if_no_worker: get_bool(entries, "skipIfNoWorker").unwrap_or(false),
                prevent_overlap: get_bool(entries, "preventOverlap").unwrap_or(true),
                job_options,
                start_date,
                end_date,
                scheduler_key,
            };
            match b.add_cron(cron, immediately).await {
                Ok(saved) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "cron": cron_to_json(&saved) }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "CronGet" => {
            let Some(name) = get_str(entries, "name").filter(|s| !s.is_empty()) else {
                return json_error("Cron name must be a non-empty string", req_id);
            };
            match b.get_cron(name).await {
                Ok(Some(c)) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "cron": cron_to_json(&c) }),
                    req_id,
                )),
                Ok(None) => json_error("Cron job not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "CronDelete" => {
            let Some(name) = get_str(entries, "name").filter(|s| !s.is_empty()) else {
                return json_error("Cron name must be a non-empty string", req_id);
            };
            match b.delete_cron(name).await {
                Ok(true) => json_ok(req_id),
                Ok(false) => json_error("Cron job not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "CronList" => match b.list_crons().await {
            Ok(crons) => {
                let list: Vec<serde_json::Value> = crons.iter().map(cron_to_json).collect();
                DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "crons": list }),
                    req_id,
                ))
            }
            Err(e) => error_reply(e, req_id),
        },
        _ => unreachable!(),
    }
}
