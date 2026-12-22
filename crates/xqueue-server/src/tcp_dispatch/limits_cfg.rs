//! Queue rate limit, concurrency, stall config, and DLQ config command handlers.

use super::DispatchContext;
use super::parse::{
    coerce_numeric, get_bool, get_str, map_get, validate_concurrency_ttl_seconds,
};
use super::reply::{DispatchReply, error_reply, json_error, json_ok, with_req_id};
use rmpv::Value;
use xqueue_core::DlqConfig;

fn to_finite_num(entries: &[(Value, Value)], key: &str) -> Option<f64> {
    let v = map_get(entries, key)?;
    if v.is_nil() {
        return None;
    }
    coerce_numeric(v).filter(|n| n.is_finite())
}

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "RateLimit" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let Some(limit) = to_finite_num(entries, "limit") else {
                return json_error("limit must be a finite number", req_id);
            };
            let duration = to_finite_num(entries, "duration").map(|n| n.floor() as i64);
            let ttl = to_finite_num(entries, "ttl").map(|n| n.floor() as i64);
            match b
                .set_rate_limit(queue, (limit.floor() as i64).max(1) as u64, duration, ttl)
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RateLimitClear" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.clear_rate_limit(queue).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "SetConcurrency" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let Some(limit) = to_finite_num(entries, "limit") else {
                return json_error("limit must be a finite number", req_id);
            };
            let ttl_sec = match validate_concurrency_ttl_seconds(entries) {
                Ok(v) => v,
                Err(e) => return error_reply(e, req_id),
            };
            match b
                .set_concurrency(queue, (limit.floor() as i64).max(1) as usize, ttl_sec)
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ClearConcurrency" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.clear_concurrency(queue).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "SetStallConfig" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let mut cur = b.get_stall_config(queue).await.unwrap_or_default();
            if let Some(Value::Map(cm)) = map_get(entries, "config") {
                if let Some(en) = get_bool(cm, "enabled") {
                    cur.enabled = en;
                }
                if let Some(si) = to_finite_num(cm, "stallInterval") {
                    cur.stall_interval = (si.floor() as i64).max(100);
                }
                if let Some(ms) = to_finite_num(cm, "maxStalls") {
                    cur.max_stalls = (ms.floor() as i64).max(1) as u32;
                }
                if let Some(gp) = to_finite_num(cm, "gracePeriod") {
                    cur.grace_period = (gp.floor() as i64).max(0);
                }
            }
            match b.set_stall_config(queue, cur).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetStallConfig" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.get_stall_config(queue).await {
                Ok(config) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "config": config }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "SetDlqConfig" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let mut cur: DlqConfig = b.get_dlq_config(queue).await.unwrap_or_default();
            if let Some(Value::Map(cm)) = map_get(entries, "config") {
                if let Some(ar) = get_bool(cm, "autoRetry") {
                    cur.auto_retry = ar;
                }
                if let Some(ai) = to_finite_num(cm, "autoRetryInterval") {
                    cur.auto_retry_interval = (ai.floor() as i64).max(1_000);
                }
                if let Some(ma) = to_finite_num(cm, "maxAutoRetries") {
                    cur.max_auto_retries = (ma.floor() as i64).max(0) as u32;
                }
                // Explicitly detect `"maxAge": null` (`Value::Nil`) to CLEAR `max_age` to `None`!
                match map_get(cm, "maxAge") {
                    Some(Value::Nil) => {
                        cur.max_age = None;
                    }
                    Some(v) => {
                        if let Some(age) = coerce_numeric(v).filter(|n| n.is_finite()) {
                            let ms = age.floor() as i64;
                            cur.max_age = if ms <= 0 { None } else { Some(ms) };
                        }
                    }
                    None => {}
                }
                if let Some(me) = to_finite_num(cm, "maxEntries") {
                    cur.max_entries = (me.floor() as i64).max(1) as usize;
                }
            }
            match b.set_dlq_config(queue, cur).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetDlqConfig" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.get_dlq_config(queue).await {
                Ok(config) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "config": config }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
