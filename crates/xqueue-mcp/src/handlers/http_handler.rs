//! HTTP Handler Registry keyed by queue name (max 64 concurrent handlers).

use super::http_ssrf::{scrub_url_credentials, validate_handler_headers, validate_handler_url};
use super::http_worker::run_handler_loop;
use ahash::AHashMap;
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::sync::watch;
use xqueue_client::ClientTransport;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{generate_uuid_v7_string, now_ms};

pub const DEFAULT_MAX_HTTP_HANDLERS: usize = 64;

#[derive(Debug, Clone)]
pub struct HttpHandlerSpec {
    pub queue: String,
    pub url: String,
    pub method: String,
    pub headers: HashMap<String, String>,
    pub body: Option<Value>,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisteredHttpHandler {
    pub id: String,
    pub queue: String,
    pub url: String,
    pub method: String,
    pub timeout_ms: u64,
    pub created_at: i64,
}

struct ActiveHandler {
    id: String,
    spec: HttpHandlerSpec,
    created_at: i64,
    stop_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

pub struct HttpHandlerRegistry {
    transport: ClientTransport,
    allow_private: bool,
    max_handlers: usize,
    handlers: Mutex<AHashMap<String, ActiveHandler>>,
}

impl HttpHandlerRegistry {
    pub fn new(transport: ClientTransport, allow_private: bool) -> Self {
        Self {
            transport,
            allow_private,
            max_handlers: DEFAULT_MAX_HTTP_HANDLERS,
            handlers: Mutex::new(AHashMap::new()),
        }
    }

    pub fn register(&self, mut spec: HttpHandlerSpec) -> XResult<RegisteredHttpHandler> {
        spec.method = spec.method.trim().to_ascii_uppercase();
        if !matches!(spec.method.as_str(), "GET" | "POST" | "PUT" | "DELETE") {
            return Err(XQueueError::Validation(format!(
                "Invalid HTTP method '{}' (expected GET, POST, PUT, DELETE)",
                spec.method
            )));
        }
        if !(1_000..=120_000).contains(&spec.timeout_ms) {
            return Err(XQueueError::Validation(
                "timeoutMs must be between 1000 and 120000".into(),
            ));
        }
        validate_handler_url(&spec.url, self.allow_private)?;
        validate_handler_headers(&spec.headers)?;

        let mut map = self.handlers.lock();
        if !map.contains_key(&spec.queue) && map.len() >= self.max_handlers {
            return Err(XQueueError::Validation(format!(
                "Maximum HTTP handler limit reached ({})",
                self.max_handlers
            )));
        }
        if let Some(prev) = map.remove(&spec.queue) {
            let _ = prev.stop_tx.send(true);
            prev.task.abort();
        }

        let id = format!("hdl-{}", generate_uuid_v7_string());
        let created_at = now_ms();
        let (stop_tx, stop_rx) = watch::channel(false);
        let worker_spec = spec.clone();
        let transport = self.transport.clone();
        let allow_private = self.allow_private;
        let owner = format!("mcp-handler-{}-{id}", spec.queue);
        let task = tokio::spawn(async move {
            run_handler_loop(transport, worker_spec, owner, allow_private, stop_rx).await;
        });

        let summary = RegisteredHttpHandler {
            id: id.clone(),
            queue: spec.queue.clone(),
            url: scrub_url_credentials(&spec.url),
            method: spec.method.clone(),
            timeout_ms: spec.timeout_ms,
            created_at,
        };
        map.insert(
            spec.queue.clone(),
            ActiveHandler {
                id,
                spec,
                created_at,
                stop_tx,
                task,
            },
        );
        Ok(summary)
    }

    pub fn unregister(&self, queue_or_id: &str) -> bool {
        let mut map = self.handlers.lock();
        let key = if map.contains_key(queue_or_id) {
            Some(queue_or_id.to_string())
        } else {
            map.iter()
                .find(|(_, v)| v.id == queue_or_id)
                .map(|(k, _)| k.clone())
        };
        if let Some(k) = key
            && let Some(entry) = map.remove(&k)
        {
            let _ = entry.stop_tx.send(true);
            entry.task.abort();
            return true;
        }
        false
    }

    pub fn list(&self) -> Vec<Value> {
        let map = self.handlers.lock();
        map.iter()
            .map(|(queue, entry)| {
                let mut h = json!({
                    "url": scrub_url_credentials(&entry.spec.url),
                    "method": entry.spec.method,
                    "timeoutMs": entry.spec.timeout_ms,
                });
                if !entry.spec.headers.is_empty() {
                    let redacted: HashMap<&String, &str> = entry
                        .spec
                        .headers
                        .keys()
                        .map(|k| (k, "[REDACTED]"))
                        .collect();
                    h["headers"] = json!(redacted);
                }
                json!({
                    "id": entry.id,
                    "queue": queue,
                    "handler": h,
                    "active": !entry.task.is_finished(),
                    "createdAt": entry.created_at,
                })
            })
            .collect()
    }
}

impl Drop for HttpHandlerRegistry {
    fn drop(&mut self) {
        let mut map = self.handlers.lock();
        for (_, entry) in map.drain() {
            let _ = entry.stop_tx.send(true);
            entry.task.abort();
        }
    }
}
