//! Native `RelayClient` lifecycle, lease heartbeats, subscriptions, and publishing.

use crate::transport::ClientTransport;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use xqueue_core::error::{RelayErrorCode, XQueueError, XResult};
use xqueue_core::relay::{RelayNodeInfo, RelayPublishResult};

/// High-level Native Relay client with automatic node registration, lease heartbeats,
/// `NodeNotRegistered` recovery, and `mid`-based retained deduplication.
pub struct RelayClient {
    pub(super) namespace: String,
    pub(super) node_id: String,
    info: RelayNodeInfo,
    lease_duration_ms: i64,
    inbox_max_length: usize,
    pub(super) transport: ClientTransport,
    seen_mids: Mutex<HashSet<String>>,
    stop_tx: watch::Sender<bool>,
    hb_task: tokio::task::JoinHandle<()>,
}

impl RelayClient {
    pub async fn connect(
        namespace: impl Into<String>,
        node_id: impl Into<String>,
        info: RelayNodeInfo,
        lease_duration_ms: i64,
        inbox_max_length: usize,
        transport: ClientTransport,
    ) -> XResult<Arc<Self>> {
        let namespace = namespace.into();
        let node_id = node_id.into();
        let lease_duration_ms = lease_duration_ms.max(2_000);
        let inbox_max_length = inbox_max_length.max(1);

        register_node_once(
            &transport,
            &namespace,
            &node_id,
            &info,
            lease_duration_ms,
            inbox_max_length,
        )
        .await?;

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let tr_hb = transport.clone();
        let ns_hb = namespace.clone();
        let nid_hb = node_id.clone();
        let info_hb = info.clone();
        let interval_ms = ((lease_duration_ms / 3).max(500)) as u64;

        let hb_task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(interval_ms));
            tick.tick().await;
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    _ = tick.tick() => {
                        let res = match &tr_hb {
                            ClientTransport::Embedded(b) => b
                                .relay_heartbeat(&ns_hb, &nid_hb, lease_duration_ms)
                                .await
                                .map(|_| ()),
                            ClientTransport::Tcp(c) => c
                                .send(serde_json::json!({
                                    "cmd": "RelayHeartbeat",
                                    "namespace": ns_hb,
                                    "nodeId": nid_hb,
                                    "leaseDurationMs": lease_duration_ms,
                                }))
                                .await
                                .map(|_| ()),
                        };
                        if let Err(XQueueError::Relay(re)) = res
                            && re.code == RelayErrorCode::NodeNotRegistered {
                                let _ = register_node_once(
                                    &tr_hb,
                                    &ns_hb,
                                    &nid_hb,
                                    &info_hb,
                                    lease_duration_ms,
                                    inbox_max_length,
                                )
                                .await;
                            }
                    }
                }
            }
        });

        Ok(Arc::new(Self {
            namespace,
            node_id,
            info,
            lease_duration_ms,
            inbox_max_length,
            transport,
            seen_mids: Mutex::new(HashSet::new()),
            stop_tx,
            hb_task,
        }))
    }

    pub async fn subscribe(
        &self,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<Option<serde_json::Value>> {
        let res = self.try_add_sub(endpoint_id, pattern).await;
        match res {
            Err(XQueueError::Relay(re)) if re.code == RelayErrorCode::NodeNotRegistered => {
                register_node_once(
                    &self.transport,
                    &self.namespace,
                    &self.node_id,
                    &self.info,
                    self.lease_duration_ms,
                    self.inbox_max_length,
                )
                .await?;
                self.try_add_sub(endpoint_id, pattern).await
            }
            other => other,
        }
    }

    async fn try_add_sub(
        &self,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<Option<serde_json::Value>> {
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let ret = b
                    .relay_add_subscription(&self.namespace, &self.node_id, endpoint_id, pattern)
                    .await?;
                if let Some(ref r) = ret {
                    self.seen_mids.lock().insert(r.mid.clone());
                }
                Ok(ret.and_then(|r| serde_json::to_value(r).ok()))
            }
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({
                        "cmd": "RelayAddSubscription",
                        "namespace": self.namespace,
                        "nodeId": self.node_id,
                        "endpointId": endpoint_id,
                        "pattern": pattern,
                    }))
                    .await?;
                let ret = r.pointer("/data/retained").cloned().filter(|v| !v.is_null());
                if let Some(mid) = ret
                    .as_ref()
                    .and_then(|v| v.get("mid"))
                    .and_then(|s| s.as_str())
                {
                    self.seen_mids.lock().insert(mid.to_string());
                }
                Ok(ret)
            }
        }
    }

    pub async fn publish(
        &self,
        topic: &str,
        data: impl Into<String>,
        retain_ms: i64,
    ) -> XResult<RelayPublishResult> {
        let data = data.into();
        match &self.transport {
            ClientTransport::Embedded(b) => {
                b.relay_publish(&self.namespace, topic, data, retain_ms, None)
                    .await
            }
            ClientTransport::Tcp(c) => {
                let r = c
                    .send(serde_json::json!({
                        "cmd": "RelayPublish",
                        "namespace": self.namespace,
                        "topic": topic,
                        "data": data,
                        "retainMs": retain_ms,
                    }))
                    .await?;
                serde_json::from_value(r.get("data").cloned().unwrap_or_default())
                    .map_err(|e| XQueueError::Internal(e.to_string()))
            }
        }
    }

    pub async fn close(&self) {
        let _ = self.stop_tx.send(true);
        self.hb_task.abort();
        match &self.transport {
            ClientTransport::Embedded(b) => {
                let _ = b.relay_unregister_node(&self.namespace, &self.node_id).await;
            }
            ClientTransport::Tcp(c) => {
                let _ = c
                    .send(serde_json::json!({
                        "cmd": "RelayUnregisterNode",
                        "namespace": self.namespace,
                        "nodeId": self.node_id,
                    }))
                    .await;
            }
        }
    }
}

impl Drop for RelayClient {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        self.hb_task.abort();
    }
}

async fn register_node_once(
    transport: &ClientTransport,
    namespace: &str,
    node_id: &str,
    info: &RelayNodeInfo,
    lease_duration_ms: i64,
    inbox_max_length: usize,
) -> XResult<()> {
    match transport {
        ClientTransport::Embedded(b) => {
            b.relay_register_node(
                namespace,
                node_id,
                info.clone(),
                lease_duration_ms,
                inbox_max_length,
            )
            .await?;
            Ok(())
        }
        ClientTransport::Tcp(c) => {
            c.send(serde_json::json!({
                "cmd": "RelayRegisterNode",
                "namespace": namespace,
                "nodeId": node_id,
                "info": info,
                "leaseDurationMs": lease_duration_ms,
                "inboxMaxLength": inbox_max_length,
            }))
            .await?;
            Ok(())
        }
    }
}
