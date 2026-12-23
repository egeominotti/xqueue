//! Job state transition & wait command handlers (`MoveToDelayed`, `MoveToWait`, `MoveToWaitingChildren`, `ChangeDelay`, `Discard`, `WaitJob`).

use super::{DispatchContext, wait_conn_closed};
use super::parse::{get_i64, get_str, map_get, parse_delay_arg, parse_fields_to_update};
use super::reply::{
    DispatchReply, encode_value_result_reply, error_reply, json_data, json_error, json_ok,
};
use rmpv::Value;
use xqueue_core::validation::validate_queue_name;
use xqueue_core::{CompactJobId, JobState, MAX_WAIT_JOB_TIMEOUT_MS};

fn parse_opt_bool(entries: &[(Value, Value)], key: &str, default: bool) -> Result<bool, String> {
    match map_get(entries, key) {
        None | Some(Value::Nil) => Ok(default),
        Some(Value::Boolean(b)) => Ok(*b),
        Some(_) => Err(format!("{key} must be a boolean")),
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
        "MoveToDelayed" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let delay = match parse_delay_arg(entries, "delay") {
                Ok(d) => d,
                Err(e) => return error_reply(e, req_id),
            };
            let fields = match parse_fields_to_update(entries) {
                Ok(f) => f,
                Err(e) => return error_reply(e, req_id),
            };
            let skip_attempt = match parse_opt_bool(entries, "skipAttempt", true) {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            let effective_delay = fields.as_ref().and_then(|f| f.delay).unwrap_or(delay);
            let token = get_str(entries, "token");
            match b
                .move_to_delayed(
                    &CompactJobId::from_str_smart(id_str),
                    effective_delay,
                    token,
                    fields,
                    skip_attempt,
                )
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "MoveToWait" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let req_state = match map_get(entries, "state") {
                None | Some(Value::Nil) => None,
                Some(Value::String(s)) => match s.as_str() {
                    Some("completed") => Some(JobState::Completed),
                    Some("failed") => Some(JobState::Failed),
                    _ => return json_error("state must be 'completed' or 'failed'", req_id),
                },
                Some(_) => return json_error("state must be 'completed' or 'failed'", req_id),
            };
            let fields = match parse_fields_to_update(entries) {
                Ok(f) => f,
                Err(e) => return error_reply(e, req_id),
            };
            let reset_made = match parse_opt_bool(entries, "resetAttemptsMade", false) {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            let reset_started = match parse_opt_bool(entries, "resetAttemptsStarted", false) {
                Ok(v) => v,
                Err(msg) => return json_error(msg, req_id),
            };
            let delay_override = fields.as_ref().and_then(|f| f.delay).filter(|&d| d > 0);
            let token = get_str(entries, "token");
            let jid = CompactJobId::from_str_smart(id_str);
            match b
                .move_to_wait(
                    &jid,
                    token,
                    req_state,
                    fields,
                    reset_made,
                    reset_started,
                )
                .await
            {
                Ok(()) => {
                    if let Some(d) = delay_override {
                        let _ = b.change_delay(&jid, d, None).await;
                    }
                    json_ok(req_id)
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        "MoveToWaitingChildren" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let token = get_str(entries, "token");
            let child = match map_get(entries, "child") {
                None | Some(Value::Nil) => None,
                Some(Value::Map(cm)) => {
                    let Some(cid) = get_str(cm, "id") else {
                        return json_error("child.id must be a non-empty string", req_id);
                    };
                    let Some(cq) = get_str(cm, "queue") else {
                        return json_error("child.queue is required", req_id);
                    };
                    if let Err(e) = validate_queue_name(cq) {
                        return error_reply(e, req_id);
                    }
                    Some((CompactJobId::from_str_smart(cid), cq.to_string()))
                }
                _ => return json_error("child must be an object with id and queue", req_id),
            };
            match b
                .move_to_waiting_children(&CompactJobId::from_str_smart(id_str), token, child)
                .await
            {
                Ok(moved) => json_data(serde_json::json!({ "moved": moved }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ChangeDelay" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let delay = match parse_delay_arg(entries, "delay") {
                Ok(d) => d,
                Err(e) => return error_reply(e, req_id),
            };
            let token = get_str(entries, "token");
            match b
                .change_delay(&CompactJobId::from_str_smart(id_str), delay, token)
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Discard" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let token = get_str(entries, "token");
            match b.discard(&CompactJobId::from_str_smart(id_str), token).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "WaitJob" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let timeout = get_i64(entries, "timeout").unwrap_or(30_000);
            if timeout < 0 || (timeout as u64) > MAX_WAIT_JOB_TIMEOUT_MS {
                return json_error(
                    format!("timeout must be between 0 and {MAX_WAIT_JOB_TIMEOUT_MS}"),
                    req_id,
                );
            }
            let jid = CompactJobId::from_str_smart(id_str);
            let mut closed_rx = ctx.conn_closed.clone();
            let waited = tokio::select! {
                biased;
                _ = wait_conn_closed(&mut closed_rx) => Ok((false, None)),
                res = b.wait_job(&jid, timeout as u64) => res,
            };
            match waited {
                Ok((completed, result)) => encode_value_result_reply(
                    "result",
                    None,
                    Some(completed),
                    if completed { result.as_deref() } else { None },
                    req_id,
                ),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
