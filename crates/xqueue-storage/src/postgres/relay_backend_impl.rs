//! `RelayBackend` ISP port implementation for `PostgresEngine`.

use super::PostgresEngine;
use async_trait::async_trait;
use xqueue_core::error::XResult;
use xqueue_core::relay::{
    RelayCounts, RelayDeliveryEvent, RelayHeartbeatResult, RelayInboxEntry, RelayNodeInfo,
    RelayNodeState, RelayPatternEntry, RelayPublishResult, RelayRetainedEntry,
    RelayRetainedPayload, RelaySubscriptionEntry, RelaySubscriptionFilter,
};
use xqueue_engine::backend::RelayBackend;

#[async_trait]
impl RelayBackend for PostgresEngine {
    async fn relay_register_node(
        &self,
        ns: &str,
        node_id: &str,
        info: RelayNodeInfo,
        lease_duration_ms: i64,
        inbox_max_length: usize,
    ) -> XResult<RelayNodeState> {
        self.relay_register_node_impl(ns, node_id, info, lease_duration_ms, inbox_max_length)
            .await
    }

    async fn relay_heartbeat(
        &self,
        ns: &str,
        node_id: &str,
        lease_duration_ms: i64,
    ) -> XResult<RelayHeartbeatResult> {
        self.relay_heartbeat_impl(ns, node_id, lease_duration_ms)
            .await
    }

    async fn relay_unregister_node(&self, ns: &str, node_id: &str) -> XResult<bool> {
        self.relay_unregister_node_impl(ns, node_id).await
    }

    async fn relay_sweep_nodes(&self, ns: &str) -> XResult<Vec<String>> {
        self.relay_sweep_nodes_impl(ns).await
    }

    async fn relay_add_subscription(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: &str,
    ) -> XResult<Option<RelayRetainedPayload>> {
        self.relay_add_subscription_impl(ns, node_id, endpoint_id, pattern)
            .await
    }

    async fn relay_remove_subscription(
        &self,
        ns: &str,
        node_id: &str,
        endpoint_id: &str,
        pattern: Option<&str>,
    ) -> XResult<usize> {
        self.relay_remove_subscription_impl(ns, node_id, endpoint_id, pattern)
            .await
    }

    async fn relay_publish(
        &self,
        ns: &str,
        topic: &str,
        data: String,
        retain_ms: i64,
        max_size: Option<usize>,
    ) -> XResult<RelayPublishResult> {
        self.relay_publish_impl(ns, topic, data, retain_ms, max_size)
            .await
    }

    async fn relay_read_inbox(
        &self,
        ns: &str,
        node_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> XResult<Vec<RelayInboxEntry>> {
        self.relay_read_inbox_impl(ns, node_id, after_seq, limit)
            .await
    }

    async fn relay_ack(&self, ns: &str, node_id: &str, up_to_seq: u64) -> XResult<usize> {
        self.relay_ack_impl(ns, node_id, up_to_seq).await
    }

    async fn relay_delete_retained(&self, ns: &str, topic: &str) -> XResult<bool> {
        self.relay_delete_retained_impl(ns, topic).await
    }

    async fn relay_get_counts(&self, ns: &str) -> XResult<RelayCounts> {
        self.relay_get_counts_impl(ns).await
    }

    async fn relay_get_nodes(&self, ns: &str, start: i64, end: i64) -> XResult<Vec<RelayNodeState>> {
        self.relay_get_nodes_impl(ns, start, end).await
    }

    async fn relay_get_subscriptions(
        &self,
        ns: &str,
        filter: Option<&RelaySubscriptionFilter>,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelaySubscriptionEntry>> {
        self.relay_get_subscriptions_impl(ns, filter, start, end)
            .await
    }

    async fn relay_get_patterns(
        &self,
        ns: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayPatternEntry>> {
        self.relay_get_patterns_impl(ns, start, end).await
    }

    async fn relay_get_retained(
        &self,
        ns: &str,
        start: i64,
        end: i64,
    ) -> XResult<Vec<RelayRetainedEntry>> {
        self.relay_get_retained_impl(ns, start, end).await
    }

    async fn relay_get_namespaces(&self) -> XResult<Vec<String>> {
        self.relay_get_namespaces_impl().await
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
        self.relay_subscribe_inbox_impl(ns, node_id, after_seq)
            .await
    }
}
