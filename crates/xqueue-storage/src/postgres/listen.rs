//! PostgreSQL background broker heartbeat, expired lease sweeper, 1s cron tick loop,
//! and `LISTEN/NOTIFY` fan-out (`xqueue_jobs_changed`, `xqueue_relay_changed`, `xqueue_job_streams`).

use super::PostgresEngine;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio_postgres::NoTls;
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::relay::RelayDeliveryEvent;
use xqueue_core::{JobStreamChunk, StorageHealthStatus, now_ms};

impl PostgresEngine {
    pub(crate) fn spawn_background_loops(eng: Arc<Self>, mut rx_stop: watch::Receiver<bool>) {
        // 1. Broker heartbeat + expired lease sweeper
        let eng_hb = Arc::clone(&eng);
        let mut rx_hb = rx_stop.clone();
        tokio::spawn(async move {
            let sweep_ms = (eng_hb.config.lease_duration_ms / 2).clamp(250, 1_000) as u64;
            let mut interval = tokio::time::interval(Duration::from_millis(sweep_ms));
            loop {
                tokio::select! {
                    _ = rx_hb.changed() => break,
                    _ = interval.tick() => {
                        eng_hb.heartbeat_and_reclaim_leases().await;
                    }
                }
            }
        });

        // 2. Background cron scheduler tick loop (every 1s, advisory-locked per namespace)
        let eng_cron = Arc::clone(&eng);
        let mut rx_cron = rx_stop.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = rx_cron.changed() => break,
                    _ = interval.tick() => {
                        let _ = eng_cron.tick_due_crons().await;
                    }
                }
            }
        });

        // 3. LISTEN xqueue_jobs_changed + xqueue_relay_changed + xqueue_job_streams
        tokio::spawn(async move {
            loop {
                if *rx_stop.borrow() {
                    break;
                }
                match tokio_postgres::connect(&eng.config.url, NoTls).await {
                    Ok((client, mut connection)) => {
                        let eng_notify = Arc::clone(&eng);
                        let mut conn_task = tokio::spawn(async move {
                            use futures_util::StreamExt;
                            let mut stream = futures_util::stream::poll_fn(move |cx| {
                                connection.poll_message(cx)
                            });
                            while let Some(msg) = stream.next().await {
                                if let Ok(tokio_postgres::AsyncMessage::Notification(n)) = msg {
                                    eng_notify.handle_pg_notification(n.channel(), n.payload());
                                }
                            }
                        });
                        let _ = client
                            .batch_execute(
                                "LISTEN xqueue_jobs_changed; LISTEN xqueue_relay_changed; LISTEN xqueue_job_streams;",
                            )
                            .await;
                        tokio::select! {
                            _ = rx_stop.changed() => {
                                conn_task.abort();
                                break;
                            }
                            _ = &mut conn_task => {}
                        }
                    }
                    Err(_) => {
                        tokio::select! {
                            _ = rx_stop.changed() => break,
                            _ = tokio::time::sleep(Duration::from_millis(eng.config.poll_interval_ms.max(250))) => {}
                        }
                    }
                }
            }
        });
    }

    fn handle_pg_notification(self: &Arc<Self>, channel: &str, payload: &str) {
        match channel {
            "xqueue_relay_changed" => {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(payload)
                    && let (Some(rns), Some(nid), Some(seq)) = (
                        v.get("ns").and_then(|x| x.as_str()),
                        v.get("nodeId").and_then(|x| x.as_str()),
                        v.get("seq").and_then(|x| x.as_u64()),
                    )
                {
                    let eng_r = Arc::clone(self);
                    let rns = rns.to_string();
                    let nid = nid.to_string();
                    tokio::spawn(async move {
                        if let Ok(entries) = eng_r
                            .relay_read_inbox_impl(&rns, &nid, seq.saturating_sub(1), 16)
                            .await
                        {
                            for entry in entries {
                                if entry.seq == seq {
                                    eng_r.relay.broadcast_delivery(RelayDeliveryEvent {
                                        namespace: xqueue_core::CompactStr::from_str_slice(&rns),
                                        node_id: xqueue_core::CompactStr::from_str_slice(&nid),
                                        entry: Arc::new(xqueue_core::relay::CompactRelayEntry::from_inbox_entry(entry)),
                                        backlog: 1,
                                        dropped: 0,
                                    });
                                }
                            }
                        }
                    });
                }
            }
            "xqueue_job_streams" => {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(payload)
                    && v.get("namespace").and_then(|x| x.as_str())
                        == Some(self.config.namespace.as_str())
                    && let Some(job_id) = v.get("jobId").and_then(|x| x.as_str())
                    && self.pg_stream_hub.read().contains_key(job_id)
                {
                    let eng_s = Arc::clone(self);
                    let jid = job_id.to_string();
                    if v.get("closed").and_then(|x| x.as_bool()) == Some(true) {
                        let st = v
                            .get("state")
                            .and_then(|x| x.as_str())
                            .unwrap_or("completed")
                            .to_string();
                        let err = v.get("error").and_then(|x| x.as_str()).map(str::to_string);
                        tokio::spawn(async move {
                            let res = if st == "completed" {
                                eng_s
                                    .get_result_impl(&xqueue_core::CompactJobId::from_str_smart(&jid))
                                    .await
                                    .ok()
                                    .flatten()
                                    .map(|b| msgpack_bytes_to_json(&b))
                            } else {
                                None
                            };
                            eng_s.broadcast_pg_stream_end(&jid, &st, res, err);
                        });
                    } else if let Some(seq) = v.get("seq").and_then(|x| x.as_u64()) {
                        tokio::spawn(async move {
                            if let Ok(client) = eng_s.pool.get().await
                                && let Ok(Some(row)) = client
                                    .query_opt(
                                        "SELECT seq, event, payload, created_at FROM xqueue_job_streams
                                         WHERE namespace = $1 AND job_id = $2 AND seq = $3",
                                        &[&eng_s.config.namespace, &jid, &(seq as i64)],
                                    )
                                    .await
                            {
                                let b: Vec<u8> = row.get(2);
                                eng_s.broadcast_pg_stream_chunk(
                                    &jid,
                                    JobStreamChunk {
                                        seq: row.get::<_, i64>(0) as u64,
                                        event: row.get(1),
                                        data: msgpack_bytes_to_json(&b),
                                        timestamp: row.get(3),
                                    },
                                );
                            }
                        });
                    }
                }
            }
            _ => {
                if payload.is_empty() {
                    self.waiters.notify_all();
                } else {
                    self.waiters.notify(payload, 8);
                }
            }
        }
    }

    async fn heartbeat_and_reclaim_leases(&self) {
        let Ok(client) = self.pool.get().await else {
            let mut h = self.health.lock();
            h.error = Some("Internal server error".to_string());
            if h.since.is_none() {
                h.since = Some(now_ms());
            }
            return;
        };
        let now = now_ms();
        let _ = client
            .execute(
                "UPDATE xqueue_brokers SET heartbeat_at = $1
                 WHERE namespace = $2 AND broker_id = $3 AND session_id = $4",
                &[&now, &self.config.namespace, &self.config.broker_id, &self.session_id],
            )
            .await;

        if let Ok(reclaimed) = client
            .query(
                "WITH expired AS (
                    SELECT id, queue, attempts, max_attempts FROM xqueue_jobs
                    WHERE namespace = $1 AND state = 'active'
                      AND lease_until <= (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
                    FOR UPDATE SKIP LOCKED LIMIT 100
                 ), updated AS (
                    UPDATE xqueue_jobs j
                    SET state = CASE WHEN j.attempts + 1 >= j.max_attempts THEN 'failed' ELSE 'waiting' END,
                        attempts = j.attempts + 1, started_at = NULL,
                        lease_owner = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
                        lease_token = NULL, lease_until = NULL, lease_duration_ms = NULL,
                        error = CASE WHEN j.attempts + 1 >= j.max_attempts THEN 'Lease expired' ELSE j.error END,
                        failure_reason = CASE WHEN j.attempts + 1 >= j.max_attempts THEN 'stalled' ELSE j.failure_reason END
                    FROM expired e
                    WHERE j.namespace = $1 AND j.id = e.id
                    RETURNING j.queue, j.state
                 )
                 SELECT DISTINCT queue FROM updated WHERE state = 'waiting'",
                &[&self.config.namespace],
            )
            .await
        {
            for row in reclaimed {
                let q: String = row.get(0);
                self.waiters.notify(&q, 8);
                let _ = client
                    .execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[&q])
                    .await;
            }
        }

        let mut h = self.health.lock();
        if h.error.is_some() {
            *h = StorageHealthStatus::default();
        }
    }
}
