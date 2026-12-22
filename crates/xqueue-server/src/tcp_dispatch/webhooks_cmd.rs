//! Webhook CRUD command handlers (`AddWebhook`, `RemoveWebhook`, `ListWebhooks`, `SetWebhookEnabled`).

use super::DispatchContext;
use super::parse::{get_bool, get_str, map_get};
use super::reply::{DispatchReply, error_reply, json_data, json_error, json_ok};
use rmpv::Value;
use xqueue_core::WEBHOOK_EVENTS;
use xqueue_core::validation::validate_queue_name;

const MAX_WEBHOOK_SECRET_LEN: usize = 1_024;

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "AddWebhook" => {
            let Some(url) = get_str(entries, "url") else {
                return json_error("Webhook URL is required", req_id);
            };
            let queue = match map_get(entries, "queue") {
                None | Some(Value::Nil) => None,
                Some(v) => match v.as_str() {
                    Some(q) => {
                        if let Err(e) = validate_queue_name(q) {
                            return error_reply(e, req_id);
                        }
                        Some(q.to_string())
                    }
                    None => return json_error("Queue name must be a string", req_id),
                },
            };
            let secret = match map_get(entries, "secret") {
                None | Some(Value::Nil) => None,
                Some(v) => match v.as_str() {
                    Some(s) if s.len() <= MAX_WEBHOOK_SECRET_LEN => Some(s.to_string()),
                    Some(_) => {
                        return json_error(
                            format!("secret exceeds maximum length of {MAX_WEBHOOK_SECRET_LEN}"),
                            req_id,
                        );
                    }
                    None => return json_error("secret must be a string", req_id),
                },
            };
            let Some(Value::Array(raw_ev)) = map_get(entries, "events") else {
                return json_error("events must be an array", req_id);
            };
            let mut events = Vec::with_capacity(raw_ev.len());
            for item in raw_ev {
                let Some(s) = item.as_str() else {
                    return json_error(
                        format!(
                            "Invalid webhook event(s). Valid: {}",
                            WEBHOOK_EVENTS.join(", ")
                        ),
                        req_id,
                    );
                };
                if !WEBHOOK_EVENTS.contains(&s) {
                    return json_error(
                        format!(
                            "Invalid webhook event(s): {s}. Valid: {}",
                            WEBHOOK_EVENTS.join(", ")
                        ),
                        req_id,
                    );
                }
                events.push(s.to_string());
            }
            match b.add_webhook(url.to_string(), events, queue, secret).await {
                Ok(wh) => json_data(
                    serde_json::json!({
                        "webhookId": wh.id,
                        "url": wh.url,
                        "events": wh.events,
                        "queue": wh.queue,
                        "createdAt": wh.created_at,
                    }),
                    req_id,
                ),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveWebhook" => {
            let Some(id) = get_str(entries, "webhookId").or_else(|| get_str(entries, "id")) else {
                return json_error("webhookId is required", req_id);
            };
            match b.remove_webhook(id).await {
                Ok(true) => json_data(serde_json::json!({ "removed": true }), req_id),
                Ok(false) => json_error("Webhook not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ListWebhooks" => match b.list_webhooks().await {
            Ok(webhooks) => {
                let total = webhooks.len();
                let enabled = webhooks.iter().filter(|w| w.enabled).count();
                json_data(
                    serde_json::json!({
                        "webhooks": webhooks,
                        "stats": { "total": total, "enabled": enabled }
                    }),
                    req_id,
                )
            }
            Err(e) => error_reply(e, req_id),
        },
        "SetWebhookEnabled" => {
            let Some(id) = get_str(entries, "id") else {
                return json_error("Webhook id is required", req_id);
            };
            let Some(enabled) = get_bool(entries, "enabled") else {
                return json_error("enabled must be a boolean", req_id);
            };
            match b.set_webhook_enabled(id, enabled).await {
                Ok(true) => json_ok(req_id),
                Ok(false) => json_error("Webhook not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
