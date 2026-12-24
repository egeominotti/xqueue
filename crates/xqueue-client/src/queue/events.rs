//! Real-time `QueueEvents` subscriber supporting `lastEventId` replay.

use crate::transport::ClientTransport;
use xqueue_core::JobEvent;
use xqueue_core::error::XResult;

/// Real-time `QueueEvents` subscriber supporting `lastEventId` replay.
pub struct QueueEvents {
    queue: String,
    transport: ClientTransport,
}

impl QueueEvents {
    pub fn new(queue: impl Into<String>, transport: ClientTransport) -> Self {
        Self {
            queue: queue.into(),
            transport,
        }
    }

    pub async fn subscribe(
        &self,
        last_event_id: Option<&str>,
    ) -> XResult<tokio::sync::mpsc::UnboundedReceiver<JobEvent>> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let mut live = b.events().subscribe();
                if let Some(lid) = last_event_id
                    && lid != "$" {
                        for ev in b.events().get_events_since(&self.queue, lid) {
                            let _ = tx.send(ev);
                        }
                    }
                let q = self.queue.clone();
                tokio::spawn(async move {
                    loop {
                        match live.recv().await {
                            Ok(ev) => {
                                if ev.queue == q && tx.send(ev).is_err() {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                });
            }
            ClientTransport::Tcp(c) => {
                let mut unsol = c.subscribe_unsolicited();
                let mut cmd = serde_json::json!({ "cmd": "SubscribeEvents", "queue": self.queue });
                if let Some(lid) = last_event_id {
                    cmd["lastEventId"] = serde_json::json!(lid);
                }
                c.send(cmd).await?;
                let q = self.queue.clone();
                tokio::spawn(async move {
                    loop {
                        let frame = match unsol.recv().await {
                            Ok(f) => f,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        };
                        if frame.frame_type == "event"
                            && let Some(ev_v) = frame.payload.get("event")
                            && let Ok(ev) = serde_json::from_value::<JobEvent>(ev_v.clone())
                            && ev.queue == q
                            && tx.send(ev).is_err()
                        {
                            break;
                        }
                    }
                });
            }
        }
        Ok(rx)
    }
}
