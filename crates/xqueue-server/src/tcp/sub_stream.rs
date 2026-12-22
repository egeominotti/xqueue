//! TCP `SubscribeJobStream` and `UnsubscribeJobStream` transport subscription handlers.

use super::writer::{BoundedFrameWriter, ConnSubscriptions, MAX_SUBS_PER_CONN};
use crate::tcp_dispatch::{error_reply, json_data, json_error, json_ok, map_get};
use parking_lot::Mutex;
use rmpv::Value;
use std::sync::Arc;
use xqueue_core::{CompactJobId, MAX_SAFE_INTEGER};
use xqueue_engine::backend::BrokerBackend;

fn parse_non_neg_safe_u64(val: &Value) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        (u <= MAX_SAFE_INTEGER as u64).then_some(u)
    } else if let Some(i) = val.as_i64() {
        (0..=MAX_SAFE_INTEGER).contains(&i).then_some(i as u64)
    } else if let Some(f) = val.as_f64() {
        (f.is_finite() && f.fract() == 0.0 && (0.0..=MAX_SAFE_INTEGER as f64).contains(&f))
            .then_some(f as u64)
    } else {
        None
    }
}

pub(super) fn handle_unsubscribe_job_stream(
    entries: &[(Value, Value)],
    req_id: Option<&str>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    match map_get(entries, "id") {
        None | Some(Value::Nil) => {
            let mut s = subs.lock();
            for (_, t) in s.stream_tasks.drain() {
                t.abort();
            }
        }
        Some(v) => {
            let Some(id_str) = v.as_str().filter(|s| !s.is_empty() && s.len() <= 256) else {
                let _ = fw.send_payload(
                    &json_error("Job ID must be a non-empty string", req_id).into_msgpack(),
                );
                return;
            };
            if let Some(t) = subs.lock().stream_tasks.remove(id_str) {
                t.abort();
            }
        }
    }
    let _ = fw.send_payload(&json_ok(req_id).into_msgpack());
}

pub(super) async fn handle_subscribe_job_stream(
    entries: &[(Value, Value)],
    req_id: Option<&str>,
    backend: &Arc<dyn BrokerBackend>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    let Some(id_str) = map_get(entries, "id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && s.len() <= 256)
    else {
        let _ = fw.send_payload(
            &json_error("Job ID must be a non-empty string", req_id).into_msgpack(),
        );
        return;
    };
    let after_seq = match map_get(entries, "afterSeq") {
        None | Some(Value::Nil) => 0u64,
        Some(v) => match parse_non_neg_safe_u64(v) {
            Some(n) => n,
            None => {
                let _ = fw.send_payload(
                    &json_error("afterSeq must be a non-negative safe integer", req_id)
                        .into_msgpack(),
                );
                return;
            }
        },
    };
    {
        let mut s = subs.lock();
        if let Some(old) = s.stream_tasks.remove(id_str) {
            old.abort();
        }
        if s.stream_tasks.len() >= MAX_SUBS_PER_CONN {
            let _ = fw.send_payload(
                &json_error(
                    format!(
                        "Too many active job stream subscriptions (max {MAX_SUBS_PER_CONN})"
                    ),
                    req_id,
                )
                .into_msgpack(),
            );
            return;
        }
    }

    let jid = CompactJobId::from_str_smart(id_str);
    let (snap, rx_opt) = match backend.subscribe_job_stream(&jid, after_seq).await {
        Ok(res) => res,
        Err(e) => {
            let _ = fw.send_payload(&error_reply(e, req_id).into_msgpack());
            return;
        }
    };

    // 1) Queue ACK strictly BEFORE any replayed chunk or streamEnd frame!
    let mut ack_data = serde_json::json!({
        "subscribed": true,
        "id": id_str,
        "closed": snap.closed,
        "truncated": snap.truncated,
    });
    if let (Some(st), Some(m)) = (&snap.state, ack_data.as_object_mut()) {
        m.insert("state".into(), serde_json::json!(st));
    }
    if !fw.send_payload(&json_data(ack_data, req_id).into_msgpack()) {
        return;
    }

    // 2) Replay buffered chunks
    let mut last_seq = after_seq;
    for chunk in &snap.chunks {
        if chunk.seq > last_seq {
            last_seq = chunk.seq;
            let frame = serde_json::json!({
                "type": "stream",
                "jobId": id_str,
                "chunk": chunk,
            });
            if !fw.send_json(&frame) {
                return;
            }
        }
    }

    // 3) If already closed or no live rx, emit terminal `streamEnd` immediately
    let Some(mut rx) = rx_opt.filter(|_| !snap.closed) else {
        let mut end = serde_json::json!({
            "type": "streamEnd",
            "jobId": id_str,
            "state": snap.state.unwrap_or_else(|| "unknown".into()),
        });
        if let Some(m) = end.as_object_mut() {
            if let Some(res) = snap.result {
                m.insert("result".into(), res);
            }
            if let Some(err) = snap.error {
                m.insert("error".into(), serde_json::json!(err));
            }
            if snap.truncated {
                m.insert("truncated".into(), serde_json::json!(true));
            }
        }
        let _ = fw.send_json(&end);
        return;
    };

    // 4) Forward live chunks until streamEnd
    let target_id = id_str.to_string();
    let fw_c = fw.clone();
    let subs_c = Arc::clone(subs);
    let task = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(xqueue_engine::streams::JobStreamMessage::Chunk { chunk, .. }) => {
                    if chunk.seq > last_seq {
                        last_seq = chunk.seq;
                        let frame = serde_json::json!({
                            "type": "stream",
                            "jobId": target_id,
                            "chunk": chunk,
                        });
                        if !fw_c.send_json(&frame) {
                            break;
                        }
                    }
                }
                Ok(xqueue_engine::streams::JobStreamMessage::End {
                    state,
                    result,
                    error,
                    truncated,
                    ..
                }) => {
                    let mut end = serde_json::json!({
                        "type": "streamEnd",
                        "jobId": target_id,
                        "state": state,
                    });
                    if let Some(m) = end.as_object_mut() {
                        if let Some(res) = result {
                            m.insert("result".into(), res);
                        }
                        if let Some(err) = error {
                            m.insert("error".into(), serde_json::json!(err));
                        }
                        if truncated {
                            m.insert("truncated".into(), serde_json::json!(true));
                        }
                    }
                    let _ = fw_c.send_json(&end);
                    break;
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
        subs_c.lock().stream_tasks.remove(&target_id);
    });
    subs.lock().stream_tasks.insert(id_str.to_string(), task);
}
