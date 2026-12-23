//! TCP `RelaySubscribe` and `RelayUnsubscribe` transport subscription handlers.

use super::writer::{BoundedFrameWriter, ConnSubscriptions, MAX_SUBS_PER_CONN};
use crate::tcp_dispatch::{error_reply, json_data, json_error, json_ok, map_get};
use parking_lot::Mutex;
use rmpv::Value;
use std::sync::Arc;
use xqueue_core::MAX_SAFE_INTEGER;
use xqueue_core::error::{RelayError, RelayErrorCode};
use xqueue_core::relay::{DEFAULT_RELAY_LAG_THRESHOLD, validate_relay_id};
use xqueue_engine::backend::BrokerBackend;

fn parse_safe_int(val: &Value) -> Option<i64> {
    if let Some(i) = val.as_i64() {
        (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&i).then_some(i)
    } else if let Some(u) = val.as_u64() {
        (u <= MAX_SAFE_INTEGER as u64).then_some(u as i64)
    } else if let Some(f) = val.as_f64() {
        (f.is_finite()
            && f.fract() == 0.0
            && (-(MAX_SAFE_INTEGER as f64)..=MAX_SAFE_INTEGER as f64).contains(&f))
            .then_some(f as i64)
    } else {
        None
    }
}

fn require_relay_id<'a>(
    entries: &'a [(Value, Value)],
    key: &str,
) -> Result<&'a str, RelayError> {
    let Some(s) = map_get(entries, key).and_then(|v| v.as_str()) else {
        return Err(RelayError::new(
            RelayErrorCode::InvalidId,
            format!("{key} must be a non-empty string"),
        ));
    };
    validate_relay_id(s, key)?;
    Ok(s)
}

pub(super) fn handle_relay_unsubscribe(
    entries: &[(Value, Value)],
    req_id: Option<&str>,
    conn_id: u64,
    backend: &Arc<dyn BrokerBackend>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    let has_ns = map_get(entries, "namespace").is_some_and(|v| !v.is_nil());
    let has_nid = map_get(entries, "nodeId").is_some_and(|v| !v.is_nil());
    if has_ns && has_nid {
        let ns = match require_relay_id(entries, "namespace") {
            Ok(v) => v,
            Err(e) => { let _ = fw.send_payload(&error_reply(e.into(), req_id).into_msgpack()); return; }
        };
        let nid = match require_relay_id(entries, "nodeId") {
            Ok(v) => v,
            Err(e) => { let _ = fw.send_payload(&error_reply(e.into(), req_id).into_msgpack()); return; }
        };
        if let Some(t) = subs.lock().relay_tasks.remove(&(ns.to_string(), nid.to_string())) {
            t.abort();
        }
        backend.relay().unregister_connection(Some(ns), Some(nid), conn_id);
    } else {
        let mut s = subs.lock();
        for (_, t) in s.relay_tasks.drain() { t.abort(); }
        backend.relay().unregister_connection(None, None, conn_id);
    }
    let _ = fw.send_payload(&json_ok(req_id).into_msgpack());
}

fn encode_relay_msg_into(
    buf: &mut bytes::BytesMut,
    ns: &str,
    nid: &str,
    e: &xqueue_core::relay::RelayInboxEntry,
    bl: usize,
    dr: u64,
    lag: bool,
) {
    use bytes::BufMut;
    use xqueue_core::codec::{write_js_safe_i64, write_js_safe_u64};
    buf.reserve(176 + ns.len() + nid.len() + e.topic.len() + e.data.len());
    let start = buf.len();
    buf.put_u32(0);
    {
        let mut w = buf.writer();
        let _ = rmp::encode::write_map_len(&mut w, 9);
        let _ = rmp::encode::write_str(&mut w, "type"); let _ = rmp::encode::write_str(&mut w, "relayMessage");
        let _ = rmp::encode::write_str(&mut w, "namespace"); let _ = rmp::encode::write_str(&mut w, ns);
        let _ = rmp::encode::write_str(&mut w, "nodeId"); let _ = rmp::encode::write_str(&mut w, nid);
        let _ = rmp::encode::write_str(&mut w, "seq"); let _ = write_js_safe_u64(&mut w, e.seq);
        let _ = rmp::encode::write_str(&mut w, "endpointIds");
        let _ = rmp::encode::write_array_len(&mut w, e.endpoint_ids.len() as u32);
        for ep in &e.endpoint_ids { let _ = rmp::encode::write_str(&mut w, ep); }
        let _ = rmp::encode::write_str(&mut w, "message");
        let _ = rmp::encode::write_map_len(&mut w, 5);
        let _ = rmp::encode::write_str(&mut w, "topic"); let _ = rmp::encode::write_str(&mut w, &e.topic);
        let _ = rmp::encode::write_str(&mut w, "data"); let _ = rmp::encode::write_str(&mut w, &e.data);
        let _ = rmp::encode::write_str(&mut w, "mid"); let _ = rmp::encode::write_str(&mut w, &e.mid);
        let _ = rmp::encode::write_str(&mut w, "ts"); let _ = write_js_safe_i64(&mut w, e.ts);
        let _ = rmp::encode::write_str(&mut w, "retained"); let _ = rmp::encode::write_bool(&mut w, false);
        let _ = rmp::encode::write_str(&mut w, "backlog"); let _ = write_js_safe_u64(&mut w, bl as u64);
        let _ = rmp::encode::write_str(&mut w, "dropped"); let _ = write_js_safe_u64(&mut w, dr);
        let _ = rmp::encode::write_str(&mut w, "lagging"); let _ = rmp::encode::write_bool(&mut w, lag);
    }
    let payload_len = (buf.len() - start - 4) as u32;
    buf[start..start + 4].copy_from_slice(&payload_len.to_be_bytes());
}

pub(super) async fn handle_relay_subscribe(
    entries: &[(Value, Value)],
    req_id: Option<&str>,
    conn_id: u64,
    peer_ip: &str,
    backend: &Arc<dyn BrokerBackend>,
    subs: &Arc<Mutex<ConnSubscriptions>>,
    fw: &BoundedFrameWriter,
) {
    let ns = match require_relay_id(entries, "namespace") {
        Ok(v) => v,
        Err(e) => { let _ = fw.send_payload(&error_reply(e.into(), req_id).into_msgpack()); return; }
    };
    let nid = match require_relay_id(entries, "nodeId") {
        Ok(v) => v,
        Err(e) => { let _ = fw.send_payload(&error_reply(e.into(), req_id).into_msgpack()); return; }
    };
    let after_seq = match map_get(entries, "afterSeq") {
        None | Some(Value::Nil) => 0u64,
        Some(v) => match parse_safe_int(v) {
            Some(n) if n >= 0 => n as u64,
            _ => {
                let _ = fw.send_payload(&json_error("afterSeq must be a non-negative safe integer", req_id).into_msgpack());
                return;
            }
        },
    };
    let threshold = match map_get(entries, "lagThreshold") {
        None | Some(Value::Nil) => DEFAULT_RELAY_LAG_THRESHOLD,
        Some(v) => match parse_safe_int(v) {
            Some(n) if n >= 1 => n as usize,
            _ => {
                let _ = fw.send_payload(
                    &json_error("lagThreshold must be a positive safe integer", req_id)
                        .into_msgpack(),
                );
                return;
            }
        },
    };
    let key = (ns.to_string(), nid.to_string());
    {
        let mut s = subs.lock();
        if let Some(old) = s.relay_tasks.remove(&key) {
            old.abort();
        }
        if s.relay_tasks.len() >= MAX_SUBS_PER_CONN {
            let _ = fw.send_payload(
                &json_error(
                    format!("Too many active relay subscriptions (max {MAX_SUBS_PER_CONN})"),
                    req_id,
                )
                .into_msgpack(),
            );
            return;
        }
    }

    let (initial, mut rx) = match backend.relay_subscribe_inbox(ns, nid, after_seq).await {
        Ok(v) => v,
        Err(e) => {
            let _ = fw.send_payload(&error_reply(e, req_id).into_msgpack());
            return;
        }
    };

    let activity = backend
        .relay()
        .register_connection(ns, nid, conn_id, peer_ip.to_string());

    // 1) Queue ACK strictly BEFORE initial inbox or live relayMessage frames!
    if !fw.send_payload(
        &json_data(
            serde_json::json!({ "subscribed": true, "namespace": ns, "nodeId": nid }),
            req_id,
        )
        .into_msgpack(),
    ) {
        return;
    }

    // 2) Replay initial unread inbox entries
    let mut last_seq = after_seq;
    let backlog = initial.len();
    let lagging = backlog >= threshold;
    let relay = backend.relay();
    if !initial.is_empty() {
        let mut init_buf = bytes::BytesMut::with_capacity(backlog.min(64) * 256);
        for e in initial {
            if e.seq > last_seq {
                last_seq = e.seq;
                encode_relay_msg_into(&mut init_buf, ns, nid, &e, backlog, 0, lagging);
            }
        }
        if !init_buf.is_empty() {
            activity.store(xqueue_core::now_ms(), std::sync::atomic::Ordering::Relaxed);
            if !fw.send_frame(init_buf) {
                relay.unregister_connection(Some(ns), Some(nid), conn_id);
                return;
            }
        }
    }
    if lagging {
        activity.store(xqueue_core::now_ms(), std::sync::atomic::Ordering::Relaxed);
        let _ = fw.send_json(&serde_json::json!({
            "type": "relayLag", "namespace": ns, "nodeId": nid,
            "backlog": backlog, "dropped": 0, "threshold": threshold,
        }));
    }

    // 3) Spawn live relay inbox forwarder with burst coalescing + lossless inbox catch-up
    let ns_owned = ns.to_string();
    let nid_owned = nid.to_string();
    let backend_c = Arc::clone(backend);
    let fw_c = fw.clone();
    let task = tokio::spawn(async move {
        use tokio::sync::broadcast::error::{RecvError, TryRecvError};
        loop {
            let mut need_catchup = false;
            match rx.recv().await {
                Ok(first) => {
                    let mut batch = bytes::BytesMut::with_capacity(512);
                    let mut lag_event: Option<(usize, u64)> = None;
                    let mut closed = false;
                    let mut cur = Some(first);
                    let mut n = 0usize;
                    while let Some(ev) = cur.take() {
                        if ev.entry.seq > last_seq {
                            last_seq = ev.entry.seq;
                            activity.store(ev.entry.ts, std::sync::atomic::Ordering::Relaxed);
                            let is_lag = ev.backlog >= threshold || ev.dropped > 0;
                            encode_relay_msg_into(&mut batch, &ns_owned, &nid_owned, &ev.entry, ev.backlog, ev.dropped, is_lag);
                            if is_lag { lag_event = Some((ev.backlog, ev.dropped)); break; }
                        }
                        n += 1;
                        if n >= 64 { break; }
                        match rx.try_recv() {
                            Ok(next) => cur = Some(next),
                            Err(TryRecvError::Empty) => break,
                            Err(TryRecvError::Lagged(_)) => { need_catchup = true; break; }
                            Err(TryRecvError::Closed) => { closed = true; break; }
                        }
                    }
                    if !batch.is_empty() && !fw_c.send_frame(batch) { break; }
                    if let Some((bl, dr)) = lag_event {
                        activity.store(xqueue_core::now_ms(), std::sync::atomic::Ordering::Relaxed);
                        let lag = serde_json::json!({
                            "type": "relayLag", "namespace": ns_owned, "nodeId": nid_owned,
                            "backlog": bl, "dropped": dr, "threshold": threshold,
                        });
                        if !fw_c.send_json(&lag) { break; }
                    }
                    if closed { break; }
                }
                Err(RecvError::Lagged(_)) => need_catchup = true,
                Err(RecvError::Closed) => break,
            }
            if need_catchup {
                let Ok(missed) = backend_c.relay_read_inbox(&ns_owned, &nid_owned, last_seq, 0).await else { continue; };
                let bl = missed.len();
                let is_lag = bl >= threshold;
                let mut catch = bytes::BytesMut::with_capacity(bl.min(64) * 256);
                for e in missed {
                    if e.seq > last_seq {
                        last_seq = e.seq;
                        encode_relay_msg_into(&mut catch, &ns_owned, &nid_owned, &e, bl, 0, is_lag);
                    }
                }
                if !catch.is_empty() {
                    activity.store(xqueue_core::now_ms(), std::sync::atomic::Ordering::Relaxed);
                    if !fw_c.send_frame(catch) { break; }
                }
            }
        }
        relay.unregister_connection(Some(&ns_owned), Some(&nid_owned), conn_id);
    });
    subs.lock().relay_tasks.insert(key, task);
}
