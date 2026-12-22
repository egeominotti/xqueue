//! Monitoring, stats, metrics, event journal, Prometheus, Ping, and Hello handlers.

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_safe_int, parse_strict_number};
use super::reply::{DispatchReply, error_reply, json_data, json_error, with_req_id};
use crate::config::{BUNQUEUE_COMPAT_VERSION, PROTOCOL_CAPABILITIES, PROTOCOL_VERSION};
use rmpv::Value;
use std::sync::atomic::Ordering;
use xqueue_core::codec::rmpv_to_json;
use xqueue_core::now_ms;
use xqueue_core::validation::validate_queue_name;

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "Stats" => match b.stats().await {
            Ok(s) => DispatchReply::Json(with_req_id(
                serde_json::json!({
                    "ok": true,
                    "stats": {
                        "waiting": s.waiting,
                        "prioritized": s.prioritized,
                        "delayed": s.delayed,
                        "active": s.active,
                        "dlq": s.dlq,
                        "completed": s.completed,
                        "failed": s.total_failed,
                        "waiting-children": s.waiting_children,
                        "totalPushed": s.total_pushed,
                        "totalPulled": s.total_pulled,
                        "totalCompleted": s.total_completed,
                        "totalFailed": s.total_failed,
                        "uptime": s.uptime,
                        "cronJobs": s.cron_jobs,
                        "cronPending": s.cron_pending,
                        "pushPerSec": s.push_per_sec,
                        "pullPerSec": s.pull_per_sec,
                        "completePerSec": s.complete_per_sec,
                        "failPerSec": s.fail_per_sec,
                    }
                }),
                req_id,
            )),
            Err(e) => error_reply(e, req_id),
        },
        "Metrics" => {
            let has_queue = map_get(entries, "queue").is_some_and(|v| !v.is_nil());
            let has_type = map_get(entries, "type").is_some_and(|v| !v.is_nil());
            if has_queue || has_type {
                let Some(queue) = get_str(entries, "queue") else {
                    return json_error("Metrics queue is required", req_id);
                };
                if let Err(e) = validate_queue_name(queue) {
                    return error_reply(e, req_id);
                }
                let Some(mtype) = get_str(entries, "type") else {
                    return json_error("Metrics type must be 'completed' or 'failed'", req_id);
                };
                if mtype != "completed" && mtype != "failed" {
                    return json_error("Metrics type must be 'completed' or 'failed'", req_id);
                }
                let start = match map_get(entries, "start") {
                    None | Some(Value::Nil) => 0usize,
                    Some(v) => match parse_safe_int(v) {
                        Some(n) if n >= 0 => n as usize,
                        _ => {
                            return json_error(
                                "start must be a non-negative safe integer",
                                req_id,
                            );
                        }
                    },
                };
                let end = match map_get(entries, "end") {
                    None | Some(Value::Nil) => -1i64,
                    Some(v) => match parse_safe_int(v) {
                        Some(n) if n == -1 || n >= 0 => n,
                        _ => {
                            return json_error(
                                "end must be -1 or a non-negative safe integer",
                                req_id,
                            );
                        }
                    },
                };
                match b.queue_metrics(queue, mtype, start, end).await {
                    Ok(qm) => json_data(serde_json::to_value(qm).unwrap_or_default(), req_id),
                    Err(e) => error_reply(e, req_id),
                }
            } else {
                match b.global_metrics().await {
                    Ok(mut gm) => {
                        gm.active_connections = ctx.counters.tcp.load(Ordering::Relaxed)
                            + ctx.counters.ws.load(Ordering::Relaxed)
                            + ctx.counters.sse.load(Ordering::Relaxed);
                        DispatchReply::Json(with_req_id(
                            serde_json::json!({ "ok": true, "metrics": gm }),
                            req_id,
                        ))
                    }
                    Err(e) => error_reply(e, req_id),
                }
            }
        }
        "TrimEvents" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let max_len = match map_get(entries, "maxLength") {
                Some(v) => match parse_safe_int(v) {
                    Some(n) if n >= 0 => n as usize,
                    _ => {
                        return json_error(
                            "maxLength must be a non-negative safe integer",
                            req_id,
                        );
                    }
                },
                None => {
                    return json_error("maxLength must be a non-negative safe integer", req_id);
                }
            };
            match b.trim_events(queue, max_len).await {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "PublishEvent" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let Some(event_name) = get_str(entries, "eventName")
                .filter(|s| !s.is_empty() && s.len() <= 128)
            else {
                return json_error(
                    "eventName must be a non-empty string of at most 128 characters",
                    req_id,
                );
            };
            let Some(payload_val) = map_get(entries, "payload") else {
                return json_error("payload must be an object", req_id);
            };
            let payload_json = rmpv_to_json(payload_val);
            if !payload_json.is_object() {
                return json_error("payload must be an object", req_id);
            }
            if let Some(me) = map_get(entries, "maxEvents").filter(|v| !v.is_nil()) {
                match parse_strict_number(me) {
                    Some(n) if n.is_finite() && n >= 0.0 => {}
                    _ => {
                        return json_error(
                            "maxEvents must be a non-negative finite number",
                            req_id,
                        );
                    }
                }
            }
            match b
                .publish_custom_event(queue, event_name.to_string(), payload_json)
                .await
            {
                Ok(()) => json_data(serde_json::json!({ "published": true }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Prometheus" => {
            let backup = ctx.backup_metrics.lock().clone();
            match b
                .prometheus_metrics(
                    ctx.counters.tcp.load(Ordering::Relaxed),
                    ctx.counters.ws.load(Ordering::Relaxed),
                    ctx.counters.sse.load(Ordering::Relaxed),
                    &backup,
                )
                .await
            {
                Ok(text) => json_data(serde_json::json!({ "metrics": text }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Ping" => json_data(serde_json::json!({ "pong": true, "time": now_ms() }), req_id),
        "Hello" => DispatchReply::Json(with_req_id(
            serde_json::json!({
                "ok": true,
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": PROTOCOL_CAPABILITIES,
                "server": "bunqueue",
                "version": BUNQUEUE_COMPAT_VERSION,
            }),
            req_id,
        )),
        _ => unreachable!(),
    }
}
