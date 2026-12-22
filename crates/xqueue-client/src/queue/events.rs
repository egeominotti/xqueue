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
                if let Some(lid) = last_event_id {
                    if lid != "$" {
                        for ev in b.events().get_events_since(&self.queue, lid) {
                            let _ = tx.send(ev);
                        }
                    }
                }
                let q = self.queue.clone();
                tokio::spawn(async move {
                    while let Ok(ev) = live.recv().await {
                        if ev.queue == q && tx.send(ev).is_err() {
                            break;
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
                    while let Ok(frame) = unsol.recv().await {
                        if frame.frame_type == "event" {
                            if let Some(ev_v) = frame.payload.get("event") {
                                if let Ok(ev) = serde_json::from_value::<JobEvent>(ev_v.clone()) {
                                    if ev.queue == q && tx.send(ev).is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                });
            }
        }
        Ok(rx)
    }
}
