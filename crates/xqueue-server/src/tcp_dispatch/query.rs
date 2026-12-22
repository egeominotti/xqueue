//! Query command handlers (12 read-only job and queue lookup commands).

use super::DispatchContext;
use super::parse::{get_i64, get_str, map_get, parse_strict_number};
use super::reply::{
    DispatchReply, encode_jobs_reply, encode_single_job_view_reply, encode_value_result_reply,
    error_reply, json_data, json_error, with_req_id,
};
use rmpv::Value;
use xqueue_core::{CompactJobId, JobState};

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "GetJob" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let jid = CompactJobId::from_str_smart(id_str);
            match b.get_job(&jid).await {
                Ok(Some(mut job)) => {
                    if job.state.is_none() {
                        job.state = b.get_state(&jid).await.ok();
                    }
                    if job.returnvalue_msgpack.is_none() {
                        if let Ok(Some(res)) = b.get_result(&jid).await {
                            job.returnvalue_msgpack = Some(res);
                        }
                    }
                    encode_single_job_view_reply(&job, req_id)
                }
                Ok(None) => json_error("Job not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetState" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let jid = CompactJobId::from_str_smart(id_str);
            match b.get_state(&jid).await {
                Ok(st) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "id": id_str, "state": st.as_str() }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetResult" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let jid = CompactJobId::from_str_smart(id_str);
            match b.get_result(&jid).await {
                Ok(res) => {
                    encode_value_result_reply("result", Some(id_str), None, res.as_deref(), req_id)
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetJobCounts" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.get_job_counts(queue).await {
                Ok(c) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "counts": c }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetCountsPerPriority" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.get_counts_per_priority(queue).await {
                Ok(counts) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "queue": queue, "counts": counts }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetJobByCustomId" => {
            let Some(cid) = get_str(entries, "customId") else {
                return json_error("customId is required", req_id);
            };
            match b.get_job_by_custom_id(cid).await {
                Ok(Some(job)) => encode_single_job_view_reply(&job, req_id),
                Ok(None) => json_error("Job not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetJobs" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let offset = match map_get(entries, "offset") {
                None | Some(Value::Nil) => 0usize,
                Some(v) => match parse_strict_number(v) {
                    Some(n) => n.max(0.0).trunc() as usize,
                    None => return json_error("offset must be a number", req_id),
                },
            };
            let limit = match map_get(entries, "limit") {
                None | Some(Value::Nil) => 100usize,
                Some(v) => match parse_strict_number(v) {
                    Some(n) => n.max(0.0).trunc() as usize,
                    None => return json_error("limit must be a number", req_id),
                },
            };
            let asc = match map_get(entries, "asc") {
                None | Some(Value::Nil) => true,
                Some(Value::Boolean(b)) => *b,
                Some(_) => return json_error("asc must be a boolean", req_id),
            };
            let states = match map_get(entries, "state") {
                None | Some(Value::Nil) => None,
                Some(Value::String(s)) => s
                    .as_str()
                    .and_then(JobState::from_str_opt)
                    .map(|st| vec![st]),
                Some(Value::Array(arr)) => {
                    let list: Vec<JobState> = arr
                        .iter()
                        .filter_map(|v| v.as_str().and_then(JobState::from_str_opt))
                        .collect();
                    if list.is_empty() { None } else { Some(list) }
                }
                _ => None,
            };
            match b.get_jobs(queue, states, offset, limit, asc).await {
                Ok(jobs) => encode_jobs_reply(&jobs, None, true, req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "Count" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.count(queue).await {
                Ok(count) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "count": count }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetProgress" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            let jid = CompactJobId::from_str_smart(id_str);
            match b.get_progress(&jid).await {
                Ok((progress, message)) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "progress": progress, "message": message }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetChildrenValues" => {
            let Some(id_str) = get_str(entries, "id") else {
                return json_error("Job ID is required", req_id);
            };
            match b
                .get_children_values(&CompactJobId::from_str_smart(id_str))
                .await
            {
                Ok(values) => json_data(serde_json::json!({ "values": values }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetQueueLimits" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let max_jobs = get_i64(entries, "maxJobs").map(|n| n.max(0) as u64);
            match b.get_queue_limits(queue, max_jobs).await {
                Ok(limits) => json_data(serde_json::json!({ "limits": limits }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetDeduplicationJobId" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let Some(dedup_id) = get_str(entries, "deduplicationId") else {
                return json_error("deduplicationId is required", req_id);
            };
            match b.get_deduplication_job_id(queue, dedup_id).await {
                Ok(job_id) => json_data(serde_json::json!({ "jobId": job_id }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
