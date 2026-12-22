//! CloudAgent telemetry ingest + WebSocket remote command bridge (`src/infrastructure/cloud/`).
//!
//! - HTTP `POST /api/v1/ingest`: single `CloudSnapshot`, zstd (level 6) + `application/x-msgpack`,
//!   optional HMAC-SHA256 `X-Signature` & `X-Signature-V2` (omitted when `signing_secret` is `None`).
//! - Adaptive snapshot cadence (5s / 10s / 20s / 30s), configurable ring buffer & circuit breaker,
//!   and final `shutdown: true` snapshot on `stop()`.
//! - WebSocket `/api/v1/commands`: zstd+msgpack remote command receiver (`action` dispatch).

mod breaker;
mod cmd_exec;
mod cmd_integrations;
mod cmd_jobs;
mod ingest;
mod redact;
mod snapshot;
mod snapshot_items;
mod ws_commands;

pub use redact::{compute_hmac_hex, redact_json_value};

use crate::config::CloudConfig;
use crate::tcp_dispatch::ConnectionCounters;
use breaker::CircuitBreaker;
use parking_lot::Mutex;
use redact::filter_cloud_payload;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use xqueue_core::now_ms;
use xqueue_engine::backend::BrokerBackend;
use xqueue_storage::s3_backup::S3BackupManager;

const EVENT_BUFFER_MAX: usize = 1_000;

pub struct CloudAgent {
    config: CloudConfig,
    backend: Arc<dyn BrokerBackend>,
    counters: Option<Arc<ConnectionCounters>>,
    s3_backup: Option<Arc<S3BackupManager>>,
    client: reqwest::Client,
    buffer: Mutex<VecDeque<serde_json::Value>>,
    event_buffer: Mutex<VecDeque<serde_json::Value>>,
    breaker: Mutex<CircuitBreaker>,
    stop_tx: Mutex<Option<watch::Sender<bool>>>,
    stopped: AtomicBool,
    started_at_ms: i64,
    sequence_id: AtomicU64,
    last_compressed_kb: AtomicUsize,
}

impl CloudAgent {
    pub fn start(config: CloudConfig, backend: Arc<dyn BrokerBackend>) -> Arc<Self> {
        Self::start_with_handles(config, backend, None, None)
    }

    pub fn start_with_handles(
        config: CloudConfig,
        backend: Arc<dyn BrokerBackend>,
        counters: Option<Arc<ConnectionCounters>>,
        s3_backup: Option<Arc<S3BackupManager>>,
    ) -> Arc<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let (stop_tx, stop_rx) = watch::channel(false);
        let cap = config.buffer_size.max(1);
        let cb_thresh = config.circuit_breaker_threshold;
        let cb_reset = config.circuit_breaker_reset_ms;

        let agent = Arc::new(Self {
            config,
            backend,
            counters,
            s3_backup,
            client,
            buffer: Mutex::new(VecDeque::with_capacity(cap.min(1024))),
            event_buffer: Mutex::new(VecDeque::with_capacity(EVENT_BUFFER_MAX)),
            breaker: Mutex::new(CircuitBreaker::new(cb_thresh, cb_reset)),
            stop_tx: Mutex::new(Some(stop_tx)),
            stopped: AtomicBool::new(false),
            started_at_ms: now_ms(),
            sequence_id: AtomicU64::new(0),
            last_compressed_kb: AtomicUsize::new(0),
        });

        // Subscribe to queue events for HTTP snapshot embedding
        let a_ev = Arc::clone(&agent);
        let mut rx_ev = stop_rx.clone();
        tokio::spawn(async move {
            a_ev.run_event_buffer_loop(&mut rx_ev).await;
        });

        if agent.config.use_http {
            let a_ingest = Arc::clone(&agent);
            let mut rx_ingest = stop_rx.clone();
            tokio::spawn(async move {
                a_ingest.run_ingest_loop(&mut rx_ingest).await;
            });
        }

        if agent.config.use_websocket {
            let a_ws = Arc::clone(&agent);
            let mut rx_ws = stop_rx;
            tokio::spawn(async move {
                a_ws.run_command_ws_loop(&mut rx_ws).await;
            });
        }

        agent
    }

    async fn run_event_buffer_loop(&self, stop_rx: &mut watch::Receiver<bool>) {
        let mut ev_rx = self.backend.events().subscribe();
        loop {
            tokio::select! {
                _ = stop_rx.changed() => break,
                res = ev_rx.recv() => match res {
                    Ok(ev) => {
                        if !self.config.event_filter.is_empty()
                            && !self.config.event_filter.iter().any(|f| f == &ev.event_type)
                        {
                            continue;
                        }
                        let data = ev.data.and_then(|d| {
                            filter_cloud_payload(d, self.config.include_job_data, &self.config.redact_fields)
                        });
                        let item = serde_json::json!({
                            "instanceId": self.config.instance_id,
                            "timestamp": ev.timestamp,
                            "jobEvent": {
                                "eventType": ev.event_type,
                                "queue": ev.queue,
                                "jobId": ev.job_id,
                                "error": ev.error,
                                "progress": ev.progress,
                                "data": data,
                                "prev": ev.prev_state,
                                "delay": ev.delay,
                            }
                        });
                        let mut buf = self.event_buffer.lock();
                        if buf.len() >= EVENT_BUFFER_MAX {
                            buf.pop_front();
                        }
                        buf.push_back(item);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    pub(super) fn drain_buffered_events(&self) -> Vec<serde_json::Value> {
        self.event_buffer.lock().drain(..).collect()
    }

    /// Graceful shutdown: signal loops to stop and send final `shutdown: true` snapshot (2s timeout).
    pub async fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(true);
        }
        self.send_shutdown_snapshot().await;
    }
}
