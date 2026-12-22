//! CloudAgent adaptive HTTP ingest (`httpSender.ts`, `cloudAgent.ts:144-225`):
//! posts single `CloudSnapshot` objects as `zstd(msgpack)` with `Content-Type: application/x-msgpack`
//! and optional HMAC-SHA256 `X-Signature` / `X-Signature-V2` (omitted when `signing_secret` is `None`).

use super::{CloudAgent, compute_hmac_hex};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::now_ms;

impl CloudAgent {
    /// Adaptive interval matching `cloudAgent.ts:169-174` based on last compressed KB.
    fn compute_adaptive_interval(&self) -> Duration {
        let kb = self.last_compressed_kb.load(Ordering::Relaxed);
        let ms = if kb < 50 {
            5_000
        } else if kb < 200 {
            10_000
        } else if kb < 500 {
            20_000
        } else {
            30_000
        };
        Duration::from_millis(ms)
    }

    /// HTTP POST a single `CloudSnapshot` as `zstd` level 6 + `application/x-msgpack`.
    pub(super) async fn post_single_snapshot(
        &self,
        snapshot: &serde_json::Value,
    ) -> Result<(), String> {
        let raw_mp = encode_js_safe_value(&json_to_rmpv(snapshot))
            .map_err(|e| format!("msgpack encode failed: {e}"))?;
        let compressed = zstd::bulk::compress(&raw_mp, 6)
            .map_err(|e| format!("zstd compress failed: {e}"))?;
        self.last_compressed_kb
            .store(compressed.len() / 1024, Ordering::Relaxed);

        let ts_str = now_ms().to_string();
        let url = format!("{}/api/v1/ingest", self.config.url.trim_end_matches('/'));
        let mut req = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {}", self.config.api_key))
            .header("Content-Type", "application/x-msgpack")
            .header("Content-Encoding", "zstd")
            .header("X-Instance-Id", &self.config.instance_id)
            .header("X-Timestamp", &ts_str);

        if let Some(ref secret) = self.config.signing_secret {
            let sig_v1 = compute_hmac_hex(secret.as_bytes(), &compressed);
            let mut v2_input = Vec::with_capacity(ts_str.len() + 1 + compressed.len());
            v2_input.extend_from_slice(ts_str.as_bytes());
            v2_input.push(b'.');
            v2_input.extend_from_slice(&compressed);
            let sig_v2 = compute_hmac_hex(secret.as_bytes(), &v2_input);
            req = req
                .header("X-Signature", sig_v1)
                .header("X-Signature-V2", sig_v2);
        }

        let res = req.body(compressed).send().await;
        match res {
            Ok(r) if r.status().is_success() => Ok(()),
            Ok(r) => Err(format!("Cloud ingest HTTP {}", r.status().as_u16())),
            Err(e) => Err(format!("Cloud ingest network error: {e}")),
        }
    }

    /// Flush buffered snapshots one-by-one respecting circuit breaker (`httpSender.ts:55-74`).
    pub async fn flush_once(&self) -> Result<(), String> {
        let mut last_err = None;
        loop {
            let now = now_ms();
            if !self.breaker.lock().allow(now) {
                return Err("Circuit breaker open".into());
            }
            let next_snap = self.buffer.lock().pop_front();
            let Some(snap) = next_snap else {
                break;
            };
            match self.post_single_snapshot(&snap).await {
                Ok(()) => {
                    self.breaker.lock().record_success();
                }
                Err(e) => {
                    self.breaker.lock().record_failure(now_ms());
                    self.push_buffer_front(snap);
                    last_err = Some(e);
                    break;
                }
            }
        }
        match last_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn push_buffer_back(&self, snap: serde_json::Value) {
        let max_len = self.config.buffer_size.max(1);
        let mut buf = self.buffer.lock();
        while buf.len() >= max_len {
            buf.pop_front();
        }
        buf.push_back(snap);
    }

    fn push_buffer_front(&self, snap: serde_json::Value) {
        let max_len = self.config.buffer_size.max(1);
        let mut buf = self.buffer.lock();
        while buf.len() >= max_len {
            buf.pop_back();
        }
        buf.push_front(snap);
    }

    pub(super) async fn send_shutdown_snapshot(&self) {
        if !self.config.use_http {
            return;
        }
        let events = self.drain_buffered_events();
        let snap = self.collect_snapshot(true, Some(events)).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), self.post_single_snapshot(&snap)).await;
    }

    pub(super) async fn run_ingest_loop(&self, stop_rx: &mut watch::Receiver<bool>) {
        loop {
            let events = self.drain_buffered_events();
            let snap = self.collect_snapshot(false, Some(events)).await;
            self.push_buffer_back(snap);
            if let Err(err) = self.flush_once().await {
                tracing::debug!(error = %err, "CloudAgent ingest deferred");
            }
            let delay = self.compute_adaptive_interval();
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }
}
