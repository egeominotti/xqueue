//! Job mutation command handlers (`Cancel`, `Progress`, `UpdateResult`, `Update`, `UpdateParent`, `ChangePriority`, `Promote`, `PromoteJobs`).

use super::DispatchContext;
use super::parse::{
    coerce_numeric, extract_optional_result, get_i64, get_str, map_get, normalize_progress,
};
use super::reply::{DispatchReply, error_reply, json_error, json_ok, with_req_id};
use rmpv::Value;
use xqueue_core::codec::encode_js_safe_value;
use xqueue_core::{CompactJobId, JobState};

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "Cancel" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b.cancel(&CompactJobId::from_str_smart(id_str)).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Progress" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let explicit_msg = get_str(entries, "message").map(ToString::to_string);
            let (progress, message) = normalize_progress(map_get(entries, "progress"), explicit_msg);
            let jid = CompactJobId::from_str_smart(id_str);
            match b.update_progress(&jid, progress, message).await {
                Ok(()) => json_ok(req_id),
                Err(_) => match b.get_state(&jid).await {
                    Ok(JobState::Unknown) => json_error("Job not found", req_id),
                    Ok(st) => json_error(
                        format!("Job is not active (current state: {})", st.as_str()),
                        req_id,
                    ),
                    Err(e) => error_reply(e, req_id),
                },
            }
        }
        "UpdateResult" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID must be a non-empty string", req_id);
            };
            if id_str.is_empty() || id_str.len() > 256 {
                return json_error("Job ID must be a non-empty string", req_id);
            }
            let token = match map_get(entries, "token") {
                None | Some(Value::Nil) => None,
                Some(v) => match v.as_str() {
                    Some(s) => Some(s),
                    None => return json_error("token must be a string", req_id),
                },
            };
            let res_mp = extract_optional_result(entries, "result", raw_frame)
                .unwrap_or_else(|| vec![0xd4, 0x00, 0x00].into_boxed_slice());
            match b
                .update_result(&CompactJobId::from_str_smart(id_str), res_mp, token)
                .await
            {
                Ok(applied) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "applied": applied }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Update" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let data_val = map_get(entries, "data").cloned().unwrap_or(Value::Nil);
            let data_mp = encode_js_safe_value(&data_val)
                .unwrap_or_default()
                .into_boxed_slice();
            match b
                .update_job_data(&CompactJobId::from_str_smart(id_str), data_mp)
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "UpdateParent" => {
            let Some(child_id) = get_str(entries, "childId") else {
                return json_error("childId is required", req_id);
            };
            let Some(parent_id) = get_str(entries, "parentId") else {
                return json_error("parentId is required", req_id);
            };
            match b
                .update_parent(
                    &CompactJobId::from_str_smart(child_id),
                    &CompactJobId::from_str_smart(parent_id),
                )
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ChangePriority" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let priority = match map_get(entries, "priority") {
                None | Some(Value::Nil) => 0.0,
                Some(v) => {
                    let Some(p) = coerce_numeric(v) else {
                        return json_error("priority must be a number", req_id);
                    };
                    if !p.is_finite() {
                        return json_error("priority must be a finite number", req_id);
                    }
                    p
                }
            };
            let lifo = match map_get(entries, "lifo") {
                None | Some(Value::Nil) => None,
                Some(Value::Boolean(b)) => Some(*b),
                Some(Value::Integer(i)) => Some(i.as_f64().unwrap_or(0.0) != 0.0),
                Some(Value::F32(f)) => Some(*f != 0.0 && !f.is_nan()),
                Some(Value::F64(f)) => Some(*f != 0.0 && !f.is_nan()),
                Some(Value::String(s)) => Some(!s.as_str().unwrap_or("").is_empty()),
                Some(_) => Some(true),
            };
            match b
                .change_priority(&CompactJobId::from_str_smart(id_str), priority, lifo)
                .await
            {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Promote" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b.promote(&CompactJobId::from_str_smart(id_str)).await {
                Ok(()) => json_ok(req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "PromoteJobs" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let count = get_i64(entries, "count").map(|n| n.max(0) as usize);
            match b.promote_jobs(queue, count).await {
                Ok(n) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "count": n }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
