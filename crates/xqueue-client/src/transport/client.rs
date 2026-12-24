//! Pipelined `TcpClient` handle and Protocol v3 wire error mapping.

use super::loop_task::connection_loop;
use super::options::{ConnectionOptions, UnsolicitedFrame};
use ahash::AHashMap;
use bytes::BytesMut;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use xqueue_core::codec::{encode_frame, encode_js_safe_value, json_to_rmpv};
use xqueue_core::error::{ErrorCode, RelayError, RelayErrorCode, XQueueError, XResult};

/// Pipelined, auto-reconnecting Protocol v3 TCP/TLS/Unix client.
pub struct TcpClient {
    options: ConnectionOptions,
    outbound: mpsc::UnboundedSender<(String, BytesMut)>,
    pending: Arc<Mutex<AHashMap<String, oneshot::Sender<XResult<serde_json::Value>>>>>,
    unsolicited_tx: broadcast::Sender<UnsolicitedFrame>,
    next_req_id: AtomicU64,
    connected: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
}

impl TcpClient {
    pub async fn connect(options: ConnectionOptions) -> XResult<Arc<Self>> {
        let (outbound, outbound_rx) = mpsc::unbounded_channel::<(String, BytesMut)>();
        let pending: Arc<Mutex<AHashMap<String, oneshot::Sender<XResult<serde_json::Value>>>>> =
            Arc::new(Mutex::new(AHashMap::new()));
        let (unsolicited_tx, _) = broadcast::channel(4_096);
        let connected = Arc::new(AtomicBool::new(false));
        let (stop_tx, stop_rx) = watch::channel(false);

        let (init_tx, init_rx) = oneshot::channel::<XResult<()>>();

        let opts_c = options.clone();
        let pend_c = Arc::clone(&pending);
        let unsol_c = unsolicited_tx.clone();
        let conn_c = Arc::clone(&connected);

        tokio::spawn(async move {
            connection_loop(opts_c, outbound_rx, pend_c, unsol_c, conn_c, stop_rx, Some(init_tx))
                .await;
        });

        match tokio::time::timeout(
            Duration::from_millis(options.connect_timeout_ms.max(1_000)),
            init_rx,
        )
        .await
        {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) => return Err(e),
            _ => {
                let _ = stop_tx.send(true);
                return Err(XQueueError::Internal("Connection timeout".into()));
            }
        }

        Ok(Arc::new(Self {
            options,
            outbound,
            pending,
            unsolicited_tx,
            next_req_id: AtomicU64::new(1),
            connected,
            stop_tx,
        }))
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    pub fn subscribe_unsolicited(&self) -> broadcast::Receiver<UnsolicitedFrame> {
        self.unsolicited_tx.subscribe()
    }

    /// Send any Protocol v3 command map and await its matched response (`reqId`).
    pub async fn send(&self, mut cmd: serde_json::Value) -> XResult<serde_json::Value> {
        let req_id = format!("r{}", self.next_req_id.fetch_add(1, Ordering::Relaxed));
        if let Some(obj) = cmd.as_object_mut() {
            obj.insert("reqId".into(), serde_json::Value::String(req_id.clone()));
        }
        let mp = encode_js_safe_value(&json_to_rmpv(&cmd))?;
        let frame = encode_frame(&mp)?;
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(req_id.clone(), tx);

        if self.outbound.send((req_id.clone(), frame)).is_err() {
            self.pending.lock().remove(&req_id);
            return Err(XQueueError::Internal("Client disconnected".into()));
        }

        let timeout_ms = self.options.command_timeout_ms.max(1_000);
        match tokio::time::timeout(Duration::from_millis(timeout_ms), rx).await {
            Ok(Ok(Ok(val))) => check_wire_error(val),
            Ok(Ok(Err(e))) => Err(e),
            Ok(Err(_)) => Err(XQueueError::Internal(
                "Connection closed while awaiting reply".into(),
            )),
            Err(_) => {
                self.pending.lock().remove(&req_id);
                Err(XQueueError::Internal(format!(
                    "Command timeout after {timeout_ms}ms"
                )))
            }
        }
    }

    pub fn close(&self) {
        let _ = self.stop_tx.send(true);
        let mut p = self.pending.lock();
        for (_, tx) in p.drain() {
            let _ = tx.send(Err(XQueueError::Internal("Client closed".into())));
        }
    }
}

impl Drop for TcpClient {
    fn drop(&mut self) {
        self.close();
    }
}

pub(super) fn check_wire_error(val: serde_json::Value) -> XResult<serde_json::Value> {
    if val.get("ok").and_then(|v| v.as_bool()) == Some(false) {
        let msg = val
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("Broker error")
            .to_string();
        if let Some(rcode) = val.get("relayErrorCode").and_then(|v| v.as_i64()) {
            let code = RelayErrorCode::from_i32(rcode as i32).unwrap_or(RelayErrorCode::InvalidId);
            return Err(RelayError::new(code, msg).into());
        }
        if let Some(ecode) = val.get("errorCode").and_then(|v| v.as_i64()) {
            let code = match ecode as i32 {
                -1 => Some(ErrorCode::JobNotExist),
                -2 => Some(ErrorCode::JobLockNotExist),
                -3 => Some(ErrorCode::JobNotInState),
                -4 => Some(ErrorCode::JobPendingChildren),
                -5 => Some(ErrorCode::ParentJobNotExist),
                -6 => Some(ErrorCode::JobLockMismatch),
                -7 => Some(ErrorCode::ParentJobCannotBeReplaced),
                -8 => Some(ErrorCode::JobBelongsToJobScheduler),
                -9 => Some(ErrorCode::JobHasFailedChildren),
                -10 => Some(ErrorCode::SchedulerJobIdCollision),
                -11 => Some(ErrorCode::SchedulerJobSlotsBusy),
                _ => None,
            };
            return Err(XQueueError::domain(msg, code));
        }
        return Err(XQueueError::Validation(msg));
    }
    Ok(val)
}
