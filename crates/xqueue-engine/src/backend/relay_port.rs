//! Native Relay Port (17 RPC commands + live inbox subscription).

use crate::backend::core_port::CoreBackend;
use crate::relay_manager::RelayConnectionInfo;
use async_trait::async_trait;
use xqueue_core::error::XResult;
use xqueue_core::relay::{
    RelayCounts, RelayDeliveryEvent, RelayHeartbeatResult, RelayInboxEntry, RelayNodeInfo,
    RelayNodeState, RelayPatternEntry, RelayPublishResult, RelayRetainedEntry,
    RelayRetainedPayload, RelaySubscriptionEntry, RelaySubscriptionFilter,
};

#[async_trait]
pub trait RelayBackend: CoreBackend + Send + Sync {
    async fn relay_register_node(
        &self,
        ns: &str,
        node_id: &str,
        info: RelayNodeInfo,
        lease_duration_ms: i64,
        inbox_max_length: usize,
    ) -> XResult<RelayNodeState> {
        self.relay()
            .register_node(ns, node_id, info, lease_duration_ms, inbox_max_length)
    }

    async fn relay_heartbeat(
        &self,
        ns: &str,
        node_id: &str,
        lease_duration_ms: i64,
    ) -> XResult<RelayHeartbeatResult> {
        self.relay().heartbeat(ns, node_id, lease_duration_ms)
    }

    async fn relay_unregister_node(&self, ns: &str, node_id: &str) -> XResult<bool> {
        self.relay().unregister_node(ns, node_id)
    }

    async fn relay_sweep_nodes(&self, ns: &str) -> XResult<Vec<String>> {
        self.relay().sweep_nodes(ns)
    }

    async fn relay_add_subscription(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<Option<RelayRetainedPayload>> {
        self.relay()
            .add_subscription(ns, node_id, endpoint_id, pattern)
    }

    async fn relay_remove_subscription(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: Option<&str>,
    ) -> XResult<usize> {
        self.relay()
            .remove_subscription(ns, node_id, endpoint_id, pattern)
    }

    async fn relay_publish(
        &self,
        ns: &str,
        topic: &str,
        data: String,
        retain_ms: i64,
        max_size: Option<usize>,
    ) -> XResult<RelayPublishResult> {
        self.relay().publish(ns, topic, data, retain_ms, max_size)
    }

    async fn relay_read_inbox(
        &self,
        ns: &str,
        node_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> XResult<Vec<RelayInboxEntry>> {
        self.relay().read_inbox(ns, node_id, after_seq, limit)
    }

    async fn relay_ack(&self, ns: &str, node_id: &str, up_to_seq: u64) -> XResult<usize> {
        self.relay().ack(ns, node_id, up_to_seq)
    }

    async fn relay_delete_retained(&self, ns: &str, topic: &str) -> XResult<bool> {
        self.relay().delete_retained(ns, topic)
    }

    async fn relay_get_counts(&self, ns: &str) -> XResult<RelayCounts> {
        self.relay().get_counts(ns)
    }

    async fn relay_get_nodes(&self, ns: &str, start: i64, end: i64) -> XResult<Vec<RelayNodeState>> {
        self.relay().get_nodes(ns, start, end)
    }

    async fn relay_get_subscriptions(
        &self,
        ns: &str,
        filter: Option<&RelaySubscriptionFilter>,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelaySubscriptionEntry>> {
        self.relay().get_subscriptions(ns, filter, start, end)
    }

    async fn relay_get_patterns(
        &self,
        ns: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayPatternEntry>> {
        self.relay().get_patterns(ns, start, end)
    }

    async fn relay_get_retained(
        &self,
        ns: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayRetainedEntry>> {
        self.relay().get_retained(ns, start, end)
    }

    async fn relay_get_namespaces(&self) -> XResult<Vec<String>> {
        Ok(self.relay().get_namespaces())
    }

    async fn relay_get_node_connections(
        &self,
        ns: &str,
        node_id: &str,
    ) -> XResult<Vec<RelayConnectionInfo>> {
        Ok(self.relay().get_node_connections(ns, node_id))
    }

    async fn relay_subscribe_inbox(
        &self,
        ns: &str,
        node_id: &str,
        after_seq: u64,
    ) -> XResult<(
        Vec<RelayInboxEntry>,
        tokio::sync::broadcast::Receiver<RelayDeliveryEvent>,
    )> {
        Ok(self.relay().subscribe_inbox(ns, node_id, after_seq)?)
    }
}
