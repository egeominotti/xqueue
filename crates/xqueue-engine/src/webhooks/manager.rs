//! In-memory webhook registry and asynchronous event dispatch coordinator.

use crate::webhooks::dispatch::deliver_webhook;
use crate::webhooks::ssrf::{scrub_url_credentials, validate_ssrf_url};
use ahash::AHashMap;
use parking_lot::RwLock;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{WEBHOOK_EVENTS, Webhook, generate_uuid_v7_string, now_ms};

const MAX_SECRET_LEN: usize = 1_024;

pub struct WebhookManager {
    webhooks: Arc<RwLock<AHashMap<String, Webhook>>>,
    count: AtomicUsize,
    pub validate_urls: bool,
    pub max_retries: u32,
    pub retry_delay_ms: u64,
}

impl Default for WebhookManager {
    fn default() -> Self {
        Self::new(true, 3, 1_000)
    }
}

impl WebhookManager {
    pub fn new(validate_urls: bool, max_retries: u32, retry_delay_ms: u64) -> Self {
        Self {
            webhooks: Arc::new(RwLock::new(AHashMap::new())),
            count: AtomicUsize::new(0),
            validate_urls,
            max_retries: max_retries.max(1),
            retry_delay_ms,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.count.load(Ordering::Relaxed) == 0
    }

    pub fn add(
        &self,
        url: String,
        events: Vec<String>,
        queue: Option<String>,
        secret: Option<String>,
    ) -> XResult<Webhook> {
        validate_ssrf_url(&url, self.validate_urls)?;
        for ev in &events {
            if !WEBHOOK_EVENTS.contains(&ev.as_str()) {
                return Err(XQueueError::validation(format!(
                    "Invalid webhook event(s): {ev}. Valid: {}",
                    WEBHOOK_EVENTS.join(", ")
                )));
            }
        }
        if let Some(ref s) = secret
            && s.len() > MAX_SECRET_LEN
        {
            return Err(XQueueError::validation(format!(
                "Webhook secret exceeds maximum length of {MAX_SECRET_LEN}"
            )));
        }
        let id = generate_uuid_v7_string();
        let wh = Webhook {
            id: id.clone(),
            url,
            events,
            queue,
            secret,
            created_at: now_ms(),
            last_triggered: None,
            success_count: 0,
            failure_count: 0,
            enabled: true,
        };
        let mut map = self.webhooks.write();
        map.insert(id, wh.clone());
        self.count.store(map.len(), Ordering::Relaxed);
        Ok(wh)
    }

    pub fn remove(&self, id: &str) -> bool {
        let mut map = self.webhooks.write();
        let removed = map.remove(id).is_some();
        self.count.store(map.len(), Ordering::Relaxed);
        removed
    }

    pub fn set_enabled(&self, id: &str, enabled: bool) -> bool {
        if let Some(w) = self.webhooks.write().get_mut(id) {
            w.enabled = enabled;
            true
        } else {
            false
        }
    }

    pub fn list(&self) -> Vec<Webhook> {
        self.webhooks
            .read()
            .values()
            .map(|w| {
                let mut cloned = w.clone();
                cloned.url = scrub_url_credentials(&cloned.url);
                cloned.secret = None;
                cloned
            })
            .collect()
    }

    pub fn counts(&self) -> (usize, usize) {
        let map = self.webhooks.read();
        let total = map.len();
        let enabled = map.values().filter(|w| w.enabled).count();
        (total, enabled)
    }

    /// Fire matching enabled webhooks asynchronously with DNS-pinned SSRF protection & HMAC signing.
    pub fn trigger(&self, event: &str, queue: &str, job_id: &str, payload: serde_json::Value) {
        let targets: Vec<Webhook> = {
            let map = self.webhooks.read();
            if map.is_empty() {
                return;
            }
            map.values()
                .filter(|w| {
                    w.enabled
                        && w.events.iter().any(|e| e == event)
                        && w.queue.as_deref().is_none_or(|q| q == queue)
                })
                .cloned()
                .collect()
        };
        if targets.is_empty() {
            return;
        }
        let ts = now_ms();
        let body = serde_json::json!({
            "event": event,
            "timestamp": ts,
            "jobId": job_id,
            "queue": queue,
            "data": payload,
        });
        let body_bytes = match serde_json::to_vec(&body) {
            Ok(b) => b,
            Err(_) => return,
        };

        let store = Arc::clone(&self.webhooks);
        let validate = self.validate_urls;
        let max_retries = self.max_retries;
        let retry_delay_ms = self.retry_delay_ms;
        let event_owned = event.to_string();

        tokio::spawn(async move {
            for wh in targets {
                let ok = deliver_webhook(
                    &wh,
                    &event_owned,
                    ts,
                    &body_bytes,
                    validate,
                    max_retries,
                    retry_delay_ms,
                )
                .await;
                if let Some(entry) = store.write().get_mut(&wh.id) {
                    entry.last_triggered = Some(now_ms());
                    if ok {
                        entry.success_count += 1;
                    } else {
                        entry.failure_count += 1;
                    }
                }
            }
        });
    }
}
