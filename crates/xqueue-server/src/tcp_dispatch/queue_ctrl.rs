//! Queue control command handlers (`Pause`, `Resume`, `IsPaused`, `Drain`, `Obliterate`, `ListQueues`, `Clean`).

use super::DispatchContext;
use super::parse::{get_i64, get_str, map_get, parse_strict_number};
use super::reply::{DispatchReply, error_reply, json_error, json_ok, with_req_id};
use rmpv::Value;
use xqueue_core::JobState;

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "Pause" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.pause(queue).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Resume" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.resume(queue).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "IsPaused" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.is_paused(queue).await {
                Ok(paused) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "paused": paused }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Drain" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.drain(queue).await {
                Ok(count) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "count": count }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Obliterate" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let force = match map_get(entries, "force") {
                None | Some(Value::Nil) => false,
                Some(Value::Boolean(b)) => *b,
                Some(_) => return json_error("force must be a boolean", req_id),
            };
            let count = match map_get(entries, "count") {
                None | Some(Value::Nil) => None,
                Some(v) => match parse_strict_number(v) {
                    Some(n) if n.is_finite() && n >= 0.0 => Some(n.trunc() as usize),
                    _ => return json_error("count must be a non-negative finite number", req_id),
                },
            };
            match b.obliterate(queue, force, count).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ListQueues" => match b.list_queues().await {
            Ok(queues) => DispatchReply::Json(with_req_id(
                serde_json::json!({ "ok": true, "queues": queues }),
                req_id,
            )),
            Err(e) => error_reply(e, req_id),
        },
        "Clean" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let grace = get_i64(entries, "grace").unwrap_or(0).max(0);
            let state = get_str(entries, "state").and_then(JobState::from_str_opt);
            let limit = get_i64(entries, "limit").map(|n| n.max(0) as usize);
            match b.clean(queue, grace, state, limit).await {
                Ok(ids) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "count": ids.len(), "ids": ids }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
