//! Dead-letter queue and retry-completed command handlers.

use super::DispatchContext;
use super::parse::{get_i64, get_str, map_get, parse_dlq_filter};
use super::reply::{
    DispatchReply, encode_dlq_reply, error_reply, json_data, json_error, with_req_id,
};
use rmpv::Value;
use xqueue_core::CompactJobId;

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "Dlq" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let count = get_i64(entries, "count").map(|n| n.max(0) as usize);
            let filter = map_get(entries, "filter").and_then(parse_dlq_filter);
            match b.get_dlq(queue, count, filter).await {
                Ok(list) => encode_dlq_reply(&list, req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "GetDlqStats" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.get_dlq_stats(queue).await {
                Ok(stats) => json_data(serde_json::json!({ "stats": stats }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RetryDlq" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let jid = get_str(entries, "jobId").map(CompactJobId::from_str_smart);
            let count = get_i64(entries, "count").map(|n| n.max(0) as usize);
            let filter = map_get(entries, "filter").and_then(parse_dlq_filter);
            match b.retry_dlq(queue, jid.as_ref(), count, filter).await {
                Ok(c) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "count": c }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "PurgeDlq" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            match b.purge_dlq(queue).await {
                Ok(c) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "count": c }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RemoveDlqJob" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let Some(job_id) = get_str(entries, "jobId") else {
                return json_error("jobId is required", req_id);
            };
            match b
                .remove_dlq_job(queue, &CompactJobId::from_str_smart(job_id))
                .await
            {
                Ok(removed) => json_data(serde_json::json!({ "removed": removed }), req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RetryCompleted" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            let jid = get_str(entries, "id").map(CompactJobId::from_str_smart);
            let count = get_i64(entries, "count").map(|n| n.max(0) as usize);
            let ts = get_i64(entries, "timestamp");
            match b.retry_completed(queue, jid.as_ref(), count, ts).await {
                Ok(c) => DispatchReply::Json(with_req_id(
                    serde_json::json!({ "ok": true, "count": c }),
                    req_id,
                )),
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
