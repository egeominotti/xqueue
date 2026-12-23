//! Core pull command handlers (`PULL`, `PULLB`).

use super::{DispatchContext, wait_conn_closed};
use super::parse::{get_i64, get_str, parse_pull_options};
use super::reply::{
    DispatchReply, encode_jobs_reply, encode_pull_reply, error_reply, json_error,
};
use rmpv::Value;
use std::sync::atomic::Ordering;
use xqueue_core::validation::validate_queue_name;
use xqueue_core::{Job, MAX_PULLB_COUNT};

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "PULL" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            if let Err(e) = validate_queue_name(queue) {
                return error_reply(e, req_id);
            }
            let opts = match parse_pull_options(entries, ctx) {
                Ok(o) => o,
                Err(e) => return error_reply(e, req_id),
            };
            let has_owner = opts.owner.is_some();
            let mut closed_rx = ctx.conn_closed.clone();
            if closed_rx.as_ref().is_some_and(|r| *r.borrow()) {
                return encode_pull_reply(None, if has_owner { Some(None) } else { None }, req_id);
            }
            if ctx.draining.load(Ordering::Acquire) {
                if opts.timeout_ms > 0 {
                    tokio::select! {
                        biased;
                        _ = wait_conn_closed(&mut closed_rx) => {}
                        _ = tokio::time::sleep(std::time::Duration::from_millis(opts.timeout_ms.min(5_000))) => {}
                    }
                }
                return encode_pull_reply(None, if has_owner { Some(None) } else { None }, req_id);
            }
            let pulled = tokio::select! {
                biased;
                _ = wait_conn_closed(&mut closed_rx) => Ok(None),
                res = b.pull(queue, opts) => res,
            };
            match pulled {
                Ok(Some((job, tok))) => encode_pull_reply(
                    Some(&job),
                    if has_owner { Some(tok.as_deref()) } else { None },
                    req_id,
                ),
                Ok(None) => {
                    encode_pull_reply(None, if has_owner { Some(None) } else { None }, req_id)
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        "PULLB" => {
            let Some(queue) = get_str(entries, "queue") else {
                return json_error("Queue name is required", req_id);
            };
            if let Err(e) = validate_queue_name(queue) {
                return error_reply(e, req_id);
            }
            let count = match get_i64(entries, "count") {
                Some(n) if n >= 1 && (n as usize) <= MAX_PULLB_COUNT => n as usize,
                _ => {
                    return json_error(
                        format!("count must be between 1 and {MAX_PULLB_COUNT}"),
                        req_id,
                    );
                }
            };
            let opts = match parse_pull_options(entries, ctx) {
                Ok(o) => o,
                Err(e) => return error_reply(e, req_id),
            };
            let has_owner = opts.owner.is_some();
            let mut closed_rx = ctx.conn_closed.clone();
            if closed_rx.as_ref().is_some_and(|r| *r.borrow()) {
                return encode_jobs_reply(
                    &[],
                    if has_owner { Some(&[]) } else { None },
                    false,
                    req_id,
                );
            }
            if ctx.draining.load(Ordering::Acquire) {
                if opts.timeout_ms > 0 {
                    tokio::select! {
                        biased;
                        _ = wait_conn_closed(&mut closed_rx) => {}
                        _ = tokio::time::sleep(std::time::Duration::from_millis(opts.timeout_ms.min(5_000))) => {}
                    }
                }
                return encode_jobs_reply(
                    &[],
                    if has_owner { Some(&[]) } else { None },
                    false,
                    req_id,
                );
            }
            let pulled = tokio::select! {
                biased;
                _ = wait_conn_closed(&mut closed_rx) => Ok(Vec::new()),
                res = b.pull_batch(queue, count, opts) => res,
            };
            match pulled {
                Ok(items) => {
                    let (jobs, toks): (Vec<Job>, Vec<Option<String>>) = items.into_iter().unzip();
                    encode_jobs_reply(
                        &jobs,
                        if has_owner { Some(&toks) } else { None },
                        false,
                        req_id,
                    )
                }
                Err(e) => error_reply(e, req_id),
            }
        }
        _ => unreachable!(),
    }
}
