//! MCP handlers for `workers` (7) and `webhooks` (4) toolsets.

use super::{HttpHandlerSpec, McpContext, arg_str, arg_u64, req_str};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use xqueue_client::ClientTransport;
use xqueue_core::error::{XQueueError, XResult};

impl McpContext {
    pub(super) async fn dispatch_workers_webhooks(
        &self,
        name: &str,
        args: &Map<String, Value>,
    ) -> Option<XResult<Value>> {
        let res = match name {
            "bunqueue_register_worker" => async {
                let wname = req_str(args, "name")?;
                let queues: Vec<String> = args
                    .get("queues")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|x| x.as_str().map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                let conc = arg_u64(args, "concurrency").unwrap_or(1) as usize;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let w = b
                            .register_worker(None, wname.into(), queues, conc, None, None, None, None)
                            .await?;
                        Ok(json!({ "success": true, "workerId": w.id, "name": w.name }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "RegisterWorker", "name": wname, "queues": queues, "concurrency": conc }))
                            .await
                    }
                }
            }
            .await,
            "bunqueue_unregister_worker" => async {
                let wid = req_str(args, "workerId")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let removed = b.unregister_worker(wid).await?;
                        Ok(json!({ "success": removed, "removed": removed, "workerId": wid }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "UnregisterWorker", "workerId": wid }))
                            .await
                    }
                }
            }
            .await,
            "bunqueue_worker_heartbeat" => async {
                let wid = req_str(args, "workerId").or_else(|_| req_str(args, "id"))?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let ok = b.worker_heartbeat(wid, None, None, None).await?;
                        Ok(json!({ "success": ok, "ok": ok, "workerId": wid }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "Heartbeat", "id": wid })).await
                    }
                }
            }
            .await,
            "bunqueue_list_workers" => self.send_broker_cmd(json!({ "cmd": "ListWorkers" })).await,
            "bunqueue_register_handler" => self.handle_register_handler(args),
            "bunqueue_unregister_handler" => {
                let key = req_str(args, "queue").or_else(|_| req_str(args, "id"));
                key.map(|k| {
                    let removed = self.http_handlers.unregister(k);
                    json!({ "success": removed, "removed": removed, "queue": k })
                })
            }
            "bunqueue_list_handlers" => {
                let handlers = self.http_handlers.list();
                Ok(json!({ "count": handlers.len(), "handlers": handlers }))
            }
            "bunqueue_add_webhook" => async {
                let url = req_str(args, "url")?;
                let events: Vec<String> = args
                    .get("events")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|x| x.as_str().map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_else(|| vec!["job.completed".into(), "job.failed".into()]);
                let queue = arg_str(args, "queue").map(ToString::to_string);
                let secret = arg_str(args, "secret").map(ToString::to_string);
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let wh = b.add_webhook(url.into(), events, queue, secret).await?;
                        Ok(json!({ "success": true, "webhookId": wh.id, "id": wh.id, "url": wh.url }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "AddWebhook", "url": url, "events": events, "queue": queue, "secret": secret }))
                            .await
                    }
                }
            }
            .await,
            "bunqueue_remove_webhook" => async {
                let id = req_str(args, "id").or_else(|_| req_str(args, "webhookId"))?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let removed = b.remove_webhook(id).await?;
                        Ok(json!({ "success": removed, "removed": removed, "id": id }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "RemoveWebhook", "webhookId": id }))
                            .await
                    }
                }
            }
            .await,
            "bunqueue_list_webhooks" => self.send_broker_cmd(json!({ "cmd": "ListWebhooks" })).await,
            "bunqueue_set_webhook_enabled" => async {
                let id = req_str(args, "id")?;
                let enabled = args.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let ok = b.set_webhook_enabled(id, enabled).await?;
                        Ok(json!({ "success": ok, "updated": ok, "id": id, "enabled": enabled }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "SetWebhookEnabled", "id": id, "enabled": enabled }))
                            .await
                    }
                }
            }
            .await,
            _ => return None,
        };
        Some(res)
    }

    fn handle_register_handler(&self, args: &Map<String, Value>) -> XResult<Value> {
        let queue = req_str(args, "queue")?.to_string();
        let url = req_str(args, "url")?.to_string();
        let method = arg_str(args, "method").unwrap_or("POST").to_string();
        let timeout_ms = arg_u64(args, "timeoutMs").unwrap_or(30_000);
        let mut headers = HashMap::new();
        if let Some(hdr_val) = args.get("headers") {
            let map = hdr_val
                .as_object()
                .ok_or_else(|| XQueueError::Validation("headers must be an object".into()))?;
            for (k, v) in map {
                let s = v.as_str().ok_or_else(|| {
                    XQueueError::Validation(format!("Header '{k}' value must be a string"))
                })?;
                headers.insert(k.clone(), s.to_string());
            }
        }
        let body = args.get("body").cloned();
        let reg = self.http_handlers.register(HttpHandlerSpec {
            queue: queue.clone(),
            url,
            method,
            headers,
            body,
            timeout_ms,
        })?;
        Ok(json!({
            "success": true,
            "id": reg.id,
            "queue": reg.queue,
            "url": reg.url,
            "handler": {
                "url": reg.url,
                "method": reg.method,
                "timeoutMs": reg.timeout_ms,
            },
            "createdAt": reg.created_at,
            "message": format!("Worker started. Jobs in \"{}\" will be processed via {} {}", reg.queue, reg.method, reg.url),
        }))
    }
}
