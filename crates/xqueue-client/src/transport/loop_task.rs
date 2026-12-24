//! Multiplexed background connection, auth barrier, pipelining, and auto-reconnect loop.

use super::options::{ConnectionOptions, UnsolicitedFrame};
use super::stream::{open_stream, send_sync_frame};
use ahash::AHashMap;
use bytes::BytesMut;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use xqueue_core::codec::{decode_wire_value, rmpv_to_json};
use xqueue_core::error::{XQueueError, XResult};

pub(super) async fn connection_loop(
    opts: ConnectionOptions,
    mut outbound_rx: mpsc::UnboundedReceiver<(String, BytesMut)>,
    pending: Arc<Mutex<AHashMap<String, oneshot::Sender<XResult<serde_json::Value>>>>>,
    unsolicited_tx: broadcast::Sender<UnsolicitedFrame>,
    connected: Arc<AtomicBool>,
    mut stop_rx: watch::Receiver<bool>,
    mut init_tx: Option<oneshot::Sender<XResult<()>>>,
) {
    let mut backoff_ms = 100u64;
    loop {
        if *stop_rx.borrow() {
            break;
        }
        let mut stream = match open_stream(&opts).await {
            Ok(s) => s,
            Err(e) => {
                if let Some(tx) = init_tx.take() {
                    let _ = tx.send(Err(e));
                    return;
                }
                if !opts.auto_reconnect {
                    break;
                }
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(5_000);
                continue;
            }
        };

        // Auth barrier before opening outbound pipeline
        if let Some(ref tok) = opts.token
            && let Err(e) = send_sync_frame(
                &mut stream,
                serde_json::json!({ "cmd": "Auth", "token": tok, "reqId": "__auth__" }),
            )
            .await
            {
                if let Some(tx) = init_tx.take() {
                    let _ = tx.send(Err(e));
                    return;
                }
                if !opts.auto_reconnect {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                continue;
            }

        // Negotiate Protocol v3 Hello
        let _ = send_sync_frame(
            &mut stream,
            serde_json::json!({ "cmd": "Hello", "protocolVersion": 3, "reqId": "__hello__" }),
        )
        .await;

        backoff_ms = 100;
        connected.store(true, Ordering::Release);
        if let Some(tx) = init_tx.take() {
            let _ = tx.send(Ok(()));
        }

        let (mut reader, mut writer) = tokio::io::split(stream);
        let mut len_buf = [0u8; 4];

        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    connected.store(false, Ordering::Release);
                    return;
                }
                frame_opt = outbound_rx.recv() => {
                    let Some((rid, first)) = frame_opt else {
                        connected.store(false, Ordering::Release);
                        return;
                    };
                    let mut batch = BytesMut::new();
                    {
                        let p = pending.lock();
                        if p.contains_key(&rid) {
                            batch.extend_from_slice(&first);
                        }
                        while let Ok((more_rid, more)) = outbound_rx.try_recv() {
                            if p.contains_key(&more_rid) {
                                batch.extend_from_slice(&more);
                                if batch.len() >= 256 * 1024 {
                                    break;
                                }
                            }
                        }
                    }
                    if batch.is_empty() {
                        continue;
                    }
                    if writer.write_all(&batch).await.is_err() || writer.flush().await.is_err() {
                        break;
                    }
                }
                read_res = reader.read_exact(&mut len_buf) => {
                    if read_res.is_err() {
                        break;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    if len == 0 || len > xqueue_core::MAX_FRAME_SIZE {
                        break;
                    }
                    let mut payload = vec![0u8; len];
                    if reader.read_exact(&mut payload).await.is_err() {
                        break;
                    }
                    let Ok(val) = decode_wire_value(&payload) else {
                        continue;
                    };
                    let json = rmpv_to_json(&val);
                    if let Some(rid) = json.get("reqId").and_then(|v| v.as_str()) {
                        if let Some(tx) = pending.lock().remove(rid) {
                            let _ = tx.send(Ok(json));
                        }
                    } else if let Some(ftype) = json.get("type").and_then(|v| v.as_str()) {
                        let _ = unsolicited_tx.send(UnsolicitedFrame {
                            frame_type: ftype.to_string(),
                            payload: json,
                        });
                    }
                }
            }
        }

        connected.store(false, Ordering::Release);
        // Fail any in-flight waiters from the dropped connection and purge their queued frames
        // so timed-out/failed commands are never silently replayed on reconnect.
        {
            let mut p = pending.lock();
            for (_, tx) in p.drain() {
                let _ = tx.send(Err(XQueueError::Internal("Connection lost".into())));
            }
            while outbound_rx.try_recv().is_ok() {}
        }

        if !opts.auto_reconnect {
            break;
        }
        tokio::select! {
            _ = stop_rx.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
        }
        backoff_ms = (backoff_ms * 2).min(5_000);
    }
}
