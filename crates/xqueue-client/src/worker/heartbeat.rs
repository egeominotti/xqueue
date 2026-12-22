//! Batched `JobHeartbeatB` lease renewal and worker heartbeat background task.

use super::LockRenewalFailedFn;
use crate::transport::ClientTransport;
use ahash::AHashMap;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use xqueue_core::CompactJobId;

/// Active lease map tracked by the Worker's batched `JobHeartbeatB` renewal loop.
pub(super) type ActiveLeaseMap = Arc<Mutex<AHashMap<String, String>>>;

pub(super) struct HeartbeatTaskArgs {
    pub transport: ClientTransport,
    pub leases: ActiveLeaseMap,
    pub worker_id: String,
    pub processed: Arc<AtomicU64>,
    pub failed: Arc<AtomicU64>,
    pub on_lock_renewal_failed: Option<LockRenewalFailedFn>,
    pub interval_ms: u64,
    pub stop_rx: watch::Receiver<bool>,
}

pub(super) fn spawn_heartbeat_task(args: HeartbeatTaskArgs) -> tokio::task::JoinHandle<()> {
    let HeartbeatTaskArgs {
        transport: tr,
        leases,
        worker_id: wid,
        processed: proc_c,
        failed: fail_c,
        on_lock_renewal_failed: on_fail,
        interval_ms,
        stop_rx: mut rx,
    } = args;

    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(interval_ms));
        tick.tick().await;
        loop {
            tokio::select! {
                _ = rx.changed() => break,
                _ = tick.tick() => {
                    let pairs: Vec<(String, String)> = leases
                        .lock()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    let active_count = pairs.len() as u64;
                    if !pairs.is_empty() {
                        let ids: Vec<String> = pairs.iter().map(|(id, _)| id.clone()).collect();
                        let toks: Vec<String> = pairs.iter().map(|(_, t)| t.clone()).collect();
                        let stale: Vec<String> = match &tr {
                            ClientTransport::Embedded(b) => {
                                let cids = ids.iter().map(|s| CompactJobId::from_str_smart(s)).collect();
                                let topts = Some(toks.into_iter().map(Some).collect());
                                b.job_heartbeat_batch(cids, topts).await.map(|(_, s)| s).unwrap_or_default()
                            }
                            ClientTransport::Tcp(c) => {
                                c.send(serde_json::json!({
                                    "cmd": "JobHeartbeatB",
                                    "ids": ids,
                                    "tokens": toks,
                                }))
                                .await
                                .ok()
                                .and_then(|r| {
                                    r.pointer("/data/stale").and_then(|v| v.as_array()).map(|a| {
                                        a.iter()
                                            .filter_map(|x| x.as_str().map(ToString::to_string))
                                            .collect()
                                    })
                                })
                                .unwrap_or_default()
                            }
                        };
                        if !stale.is_empty() {
                            let mut guard = leases.lock();
                            for sid in stale {
                                guard.remove(&sid);
                                if let Some(ref cb) = on_fail {
                                    cb(sid);
                                }
                            }
                        }
                    }
                    let p = proc_c.load(Ordering::Relaxed);
                    let f = fail_c.load(Ordering::Relaxed);
                    match &tr {
                        ClientTransport::Embedded(b) => {
                            let _ = b.worker_heartbeat(&wid, Some(active_count), Some(p), Some(f)).await;
                        }
                        ClientTransport::Tcp(c) => {
                            let _ = c
                                .send(serde_json::json!({
                                    "cmd": "Heartbeat",
                                    "id": wid,
                                    "activeJobs": active_count,
                                    "processed": p,
                                    "failed": f,
                                }))
                                .await;
                        }
                    }
                }
            }
        }
    })
}
