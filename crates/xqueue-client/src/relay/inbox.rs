//! Relay inbox reading, acknowledgement, and live streaming methods on `RelayClient`.

use super::RelayClient;
use crate::transport::ClientTransport;
use tokio::sync::mpsc;
use xqueue_core::error::XResult;
use xqueue_core::relay::RelayInboxEntry;

impl RelayClient {
    pub async fn read_inbox(&self, after_seq: u64, limit: usize) -> XResult<Vec<RelayInboxEntry>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.relay_read_inbox(&self.namespace, &self.node_id, after_seq, limit)
                    .await
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = serde_json::json!({
                    "cmd": "RelayReadInbox",
                    "namespace": self.namespace,
                    "nodeId": self.node_id,
                    "afterSeq": after_seq,
                });
                if limit > 0 {
                    cmd["limit"] = serde_json::json!(limit);
                }
                let r = c.send(cmd).await?;
                Ok(serde_json::from_value(
                    r.pointer("/data/entries")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!([])),
                )
                .unwrap_or_default())
            }
        }
    }

    pub async fn ack(&self, up_to_seq: u64) -> XResult<usize> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.relay_ack(&self.namespace, &self.node_id, up_to_seq).await
            }
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({
                        "cmd": "RelayAck",
                        "namespace": self.namespace,
                        "nodeId": self.node_id,
                        "upToSeq": up_to_seq,
                    }))
                    .await?;
                Ok(r.pointer("/data/acked").and_then(|v| v.as_u64()).unwrap_or(0) as usize)
            }
        }
    }

    /// Open a live subscription stream of inbox messages (`RelaySubscribe` over TCP or direct broadcast in Embedded).
    pub async fn stream_inbox(
        &self,
        after_seq: u64,
    ) -> XResult<mpsc::UnboundedReceiver<RelayInboxEntry>> {
        let (tx, rx) = mpsc::unbounded_channel();
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let (init, mut live) = b
                    .relay_subscribe_inbox(&self.namespace, &self.node_id, after_seq)
                    .await?;
                let mut last_seq = after_seq;
                for e in init {
                    if e.seq > last_seq {
                        last_seq = e.seq;
                        let _ = tx.send(e);
                    }
                }
                tokio::spawn(async move {
                    loop {
                        match live.recv().await {
                            Ok(ev) => {
                                if ev.entry.seq > last_seq {
                                    last_seq = ev.entry.seq;
                                    if tx.send(ev.entry.to_inbox_entry()).is_err() {
                                        break;
                                    }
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
                c.send(serde_json::json!({
                    "cmd": "RelaySubscribe",
                    "namespace": self.namespace,
                    "nodeId": self.node_id,
                    "afterSeq": after_seq,
                }))
                .await?;
                let ns = self.namespace.clone();
                let nid = self.node_id.clone();
                tokio::spawn(async move {
                    loop {
                        let frame = match unsol.recv().await {
                            Ok(f) => f,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        };
                        if frame.frame_type == "relayMessage"
                            && frame.payload.get("namespace").and_then(|v| v.as_str()) == Some(&ns)
                            && frame.payload.get("nodeId").and_then(|v| v.as_str()) == Some(&nid)
                        {
                            let seq = frame.payload.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
                            let eids: Vec<String> = frame
                                .payload
                                .get("endpointIds")
                                .and_then(|v| v.as_array())
                                .map(|a| {
                                    a.iter()
                                        .filter_map(|x| x.as_str().map(ToString::to_string))
                                        .collect()
                                })
                                .unwrap_or_default();
                            if let Some(m) = frame.payload.get("message") {
                                let entry = RelayInboxEntry {
                                    seq,
                                    mid: m
                                        .get("mid")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("")
                                        .to_string(),
                                    topic: m
                                        .get("topic")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("")
                                        .to_string(),
                                    data: m
                                        .get("data")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("")
                                        .to_string(),
                                    ts: m.get("ts").and_then(|v| v.as_i64()).unwrap_or(0),
                                    endpoint_ids: eids,
                                };
                                if tx.send(entry).is_err() {
                                    break;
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
