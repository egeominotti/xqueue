//! Core push command handlers (`PUSH`, `PUSHB`, `PUSHF`).

use super::DispatchContext;
use super::parse::{get_str, map_get};
use super::reply::{
    DispatchReply, encode_push_flow_reply, error_reply, json_error, json_ok_id, with_req_id,
};
use rmpv::Value;
use xqueue_core::codec::{extract_fast_push_data_slice, parse_job_input_from_map};
use xqueue_core::validation::validate_queue_name;
use xqueue_core::{AtomicFlowJobInput, CompactJobId, MAX_BATCH_COMMAND_ITEMS};

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    raw_frame: Option<&[u8]>,
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "PUSH" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            if let Err(e) = validate_queue_name(queue) {
                return error_reply(e, req_id);
            }
            // Zero-copy raw MessagePack slice extraction for `"data"` when present!
            let raw_data = raw_frame
                .and_then(extract_fast_push_data_slice)
                .map(|ex| ex.data_slice);
            let input = match parse_job_input_from_map(entries, raw_data, true) {
                Ok(inp) => inp,
                Err(e) => return error_reply(e, req_id),
            };
            match b.push(queue, input).await {
                Ok(job) => json_ok_id(&job.id.to_string(), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "PUSHB" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            if let Err(e) = validate_queue_name(queue) {
                return error_reply(e, req_id);
            }
            let Some(Value::Array(raw_jobs)) = map_get(entries, "jobs") else {
                return json_error("jobs must be an array", req_id);
            };
            if raw_jobs.len() > MAX_BATCH_COMMAND_ITEMS {
                return json_error(
                    format!("Batch size exceeds maximum of {MAX_BATCH_COMMAND_ITEMS} jobs"),
                    req_id,
                );
            }
            let mut inputs = Vec::with_capacity(raw_jobs.len());
            for item in raw_jobs {
                let Value::Map(jm) = item else {
                    return json_error("Each job must be an object", req_id);
                };
                match parse_job_input_from_map(jm, None, false) {
                    Ok(inp) => inputs.push(inp),
                    Err(e) => return error_reply(e, req_id),
                }
            }
            match b.push_batch(queue, inputs).await {
                Ok(ids) => {
                    let strs: Vec<String> = ids.into_iter().map(|id| id.to_string()).collect();
                    DispatchReply::Json(with_req_id(
                        serde_json::json!({ "ok": true, "ids": strs }),
                        req_id,
                    ))
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        "PUSHF" => {
            let Some(Value::Array(raw_jobs)) = map_get(entries, "jobs") else {
                return json_error("PUSHF jobs must be an array", req_id);
            };
            if raw_jobs.len() > MAX_BATCH_COMMAND_ITEMS {
                return json_error(
                    format!("PUSHF exceeds maximum batch size of {MAX_BATCH_COMMAND_ITEMS}"),
                    req_id,
                );
            }
            let mut flow_inputs = Vec::with_capacity(raw_jobs.len());
            for (i, item) in raw_jobs.iter().enumerate() {
                let Value::Map(jm) = item else {
                    return json_error(format!("PUSHF jobs[{i}] must be an object"), req_id);
                };
                let Some(q) = get_str(jm, "queue") else {
                    return json_error(format!("PUSHF jobs[{i}].queue is required"), req_id);
                };
                if let Err(e) = validate_queue_name(q) {
                    return error_reply(e, req_id);
                }
                let Some(Value::Map(in_map)) = map_get(jm, "input") else {
                    return json_error(
                        format!("PUSHF jobs[{i}].input must be an object"),
                        req_id,
                    );
                };
                let parsed = match parse_job_input_from_map(in_map, None, false) {
                    Ok(p) => p,
                    Err(e) => return error_reply(e, req_id),
                };
                let id = get_str(jm, "id")
                    .map(CompactJobId::from_str_smart)
                    .unwrap_or_else(xqueue_core::generate_job_id);
                flow_inputs.push(AtomicFlowJobInput {
                    id,
                    queue: q.to_string(),
                    input: parsed,
                });
            }
            match b.push_flow(flow_inputs).await {
                Ok(jobs) => encode_push_flow_reply(&jobs, req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
