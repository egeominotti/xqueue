//! Concurrent `Worker` lifecycle, registration, and Semaphore-bounded pull/dispatch loop.

use super::heartbeat::{ActiveLeaseMap, HeartbeatTaskArgs, spawn_heartbeat_task};
use super::settle::{pull_one, settle_ack, settle_fail, settle_move_delayed};
use super::{BoxJobFuture, JobContext, WorkerError, WorkerOptions};
use crate::transport::ClientTransport;
use ahash::AHashMap;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Semaphore, watch};
use xqueue_core::error::XResult;
use xqueue_core::now_ms;

struct LeaseGuard {
    leases: ActiveLeaseMap,
    job_id: String,
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.leases.lock().remove(&self.job_id);
    }
}

/// Concurrent Worker handle supporting Embedded and TCP transports.
pub struct Worker {
    worker_id: String,
    transport: ClientTransport,
    stop_tx: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    processed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
}

impl Worker {
    pub async fn start<F>(
        queue: impl Into<String>,
        transport: ClientTransport,
        options: WorkerOptions,
        processor: F,
    ) -> XResult<Self>
    where
        F: Fn(JobContext) -> BoxJobFuture + Send + Sync + 'static,
    {
        let queue = queue.into();
        let opts = options.normalized();
        let worker_id = format!("wrk-{}", xqueue_core::generate_uuid_v7_string());
        let processor = Arc::new(processor);

        // Register worker with broker
        match &transport {
            ClientTransport::Embedded(b) => {
                let _ = b
                    .register_worker(
                        Some(worker_id.clone()),
                        opts.name.clone(),
                        vec![queue.clone()],
                        opts.concurrency,
                        None,
                        Some(std::process::id()),
                        Some(now_ms()),
                        None,
                    )
                    .await;
            }
            ClientTransport::Tcp(c) => {
                let _ = c
                    .send(serde_json::json!({
                        "cmd": "RegisterWorker",
                        "workerId": worker_id,
                        "name": opts.name,
                        "queues": [queue],
                        "concurrency": opts.concurrency,
                        "pid": std::process::id(),
                        "startedAt": now_ms(),
                    }))
                    .await;
            }
        }

        let (stop_tx, stop_rx) = watch::channel(false);
        let active_leases: ActiveLeaseMap = Arc::new(Mutex::new(AHashMap::new()));
        let processed = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let slots = Arc::new(Semaphore::new(opts.concurrency));

        // 1. Batched JobHeartbeatB lease renewal + worker heartbeat loop
        let hb_task = spawn_heartbeat_task(HeartbeatTaskArgs {
            transport: transport.clone(),
            leases: Arc::clone(&active_leases),
            worker_id: worker_id.clone(),
            processed: Arc::clone(&processed),
            failed: Arc::clone(&failed),
            on_lock_renewal_failed: opts.on_lock_renewal_failed.clone(),
            interval_ms: opts.heartbeat_interval_ms,
            stop_rx: stop_rx.clone(),
        });

        // 2. Pull + dispatch loop bounded by `Semaphore(concurrency)`
        let pull_task = {
            let tr = transport.clone();
            let q = queue.clone();
            let wid = worker_id.clone();
            let opts_c = opts.clone();
            let leases = Arc::clone(&active_leases);
            let proc_c = Arc::clone(&processed);
            let fail_c = Arc::clone(&failed);
            let slots_c = Arc::clone(&slots);
            let processor_c = Arc::clone(&processor);
            let mut rx = stop_rx;
            tokio::spawn(async move {
                loop {
                    if *rx.borrow() {
                        break;
                    }
                    let permit = tokio::select! {
                        _ = rx.changed() => break,
                        p = slots_c.clone().acquire_owned() => match p {
                            Ok(p) => p,
                            Err(_) => break,
                        },
                    };
                    if *rx.borrow() {
                        drop(permit);
                        break;
                    }

                    // Pull 1 job (with owner = worker_id so lock token fencing is always active)
                    let pulled = pull_one(&tr, &q, &wid, &opts_c).await;
                    let Some((jctx, tok)) = pulled else {
                        drop(permit);
                        tokio::select! {
                            _ = rx.changed() => break,
                            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                        }
                        continue;
                    };

                    if let Some(ref t) = tok {
                        leases.lock().insert(jctx.id.clone(), t.clone());
                    }

                    let tr_run = tr.clone();
                    let leases_run = Arc::clone(&leases);
                    let proc_run = Arc::clone(&proc_c);
                    let fail_run = Arc::clone(&fail_c);
                    let opts_run = opts_c.clone();
                    let processor_run = Arc::clone(&processor_c);
                    tokio::spawn(async move {
                        let _permit = permit;
                        let job_id = jctx.id.clone();
                        let lease_guard = LeaseGuard {
                            leases: leases_run,
                            job_id: job_id.clone(),
                        };
                        let attempts_made = jctx.attempts_made + 1;
                        let outcome = match tokio::spawn(async move { (processor_run)(jctx).await })
                            .await
                        {
                            Ok(res) => res,
                            Err(_) => Err(WorkerError::retriable("Worker processor panicked")),
                        };
                        drop(lease_guard);
                        match outcome {
                            Ok(result) => {
                                let _ = settle_ack(
                                    &tr_run,
                                    &job_id,
                                    result,
                                    tok.as_deref(),
                                    opts_run.remove_on_complete.as_ref(),
                                )
                                .await;
                                proc_run.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(WorkerError::Delayed { delay_ms, .. }) => {
                                let _ = settle_move_delayed(
                                    &tr_run,
                                    &job_id,
                                    delay_ms,
                                    tok.as_deref(),
                                )
                                .await;
                            }
                            Err(WorkerError::Unrecoverable(err)) => {
                                let _ = settle_fail(
                                    &tr_run,
                                    &job_id,
                                    &err,
                                    tok.as_deref(),
                                    true,
                                    opts_run.remove_on_fail.as_ref(),
                                    None,
                                )
                                .await;
                                fail_run.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(WorkerError::Retriable(err)) => {
                                let retry_delay = opts_run
                                    .backoff_strategy
                                    .as_ref()
                                    .map(|f| (f)(attempts_made, &err).max(0));
                                let _ = settle_fail(
                                    &tr_run,
                                    &job_id,
                                    &err,
                                    tok.as_deref(),
                                    false,
                                    opts_run.remove_on_fail.as_ref(),
                                    retry_delay,
                                )
                                .await;
                                fail_run.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    });
                }
            })
        };

        Ok(Self {
            worker_id,
            transport,
            stop_tx,
            tasks: vec![hb_task, pull_task],
            processed,
            failed,
        })
    }

    pub fn id(&self) -> &str {
        &self.worker_id
    }

    pub fn processed_count(&self) -> u64 {
        self.processed.load(Ordering::Relaxed)
    }

    pub fn failed_count(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    pub async fn close(self) -> XResult<()> {
        let _ = self.stop_tx.send(true);
        for t in self.tasks {
            t.abort();
        }
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let _ = b.unregister_worker(&self.worker_id).await;
            }
            ClientTransport::Tcp(c) => {
                let _ = c
                    .send(serde_json::json!({
                        "cmd": "UnregisterWorker",
                        "workerId": self.worker_id,
                    }))
                    .await;
            }
        }
        Ok(())
    }
}
