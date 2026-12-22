//! Integration tests for PostgreSQL 17-19 multi-broker HA (`SKIP LOCKED`, token fencing,
//! cluster dashboard metadata, and cross-broker PG Relay — enabled when `BUNQUEUE_TEST_POSTGRES_URL` is set).

use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv};
use xqueue_core::relay::RelayNodeInfo;
use xqueue_core::{JobInput, PullOptions};
use xqueue_engine::backend::{CoreBackend, OpsBackend, RelayBackend};
use xqueue_storage::postgres::{PostgresConfig, PostgresEngine};

fn enc(v: serde_json::Value) -> Vec<u8> {
    encode_js_safe_value(&json_to_rmpv(&v)).expect("msgpack encode")
}

fn make_input(name: &str, payload: serde_json::Value) -> JobInput {
    JobInput {
        data_msgpack: enc(payload).into_boxed_slice(),
        name: name.to_string(),
        ..Default::default()
    }
}

#[tokio::test]
async fn postgres_multi_broker_skip_locked_fencing_and_relay() {
    let Ok(pg_url) = std::env::var("BUNQUEUE_TEST_POSTGRES_URL") else {
        // Skipped locally when no PostgreSQL instance is configured; always exercised on Proxmox VM!
        return;
    };

    let ns = format!("test_ns_{}", xqueue_core::generate_uuid_v7_string());
    let mut cfg_a = PostgresConfig::new(&pg_url);
    cfg_a.namespace = ns.clone();
    cfg_a.broker_id = "broker-a".into();
    let mut cfg_b = PostgresConfig::new(&pg_url);
    cfg_b.namespace = ns.clone();
    cfg_b.broker_id = "broker-b".into();

    let eng_a = PostgresEngine::connect(cfg_a).await.unwrap();
    let eng_b = PostgresEngine::connect(cfg_b).await.unwrap();

    // Push 10 jobs via broker A
    for i in 0..10 {
        eng_a
            .push(
                "ha-jobs",
                make_input(&format!("job-{i}"), serde_json::json!({"i": i})),
            )
            .await
            .unwrap();
    }

    // Pull concurrently from broker A and broker B -> zero overlap via SKIP LOCKED!
    let (batch_a, batch_b) = tokio::join!(
        eng_a.pull_batch(
            "ha-jobs",
            5,
            PullOptions {
                owner: Some("wa".into()),
                ..Default::default()
            }
        ),
        eng_b.pull_batch(
            "ha-jobs",
            5,
            PullOptions {
                owner: Some("wb".into()),
                ..Default::default()
            }
        ),
    );
    let batch_a = batch_a.unwrap();
    let batch_b = batch_b.unwrap();
    assert_eq!(batch_a.len(), 5);
    assert_eq!(batch_b.len(), 5);

    let mut ids: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (j, tok) in batch_a.iter().chain(batch_b.iter()) {
        assert!(ids.insert(j.id.to_string()), "duplicate SKIP LOCKED claim!");
        assert!(tok.is_some());
    }

    // Wrong token fencing must reject ACK
    let (first_job, first_tok) = &batch_a[0];
    assert!(
        eng_b
            .ack(&first_job.id, None, Some("wrong-token"), None)
            .await
            .is_err()
    );
    // Correct token succeeds even from the other broker!
    eng_b
        .ack(
            &first_job.id,
            Some(enc(serde_json::json!({"done": true})).into()),
            first_tok.as_deref(),
            None,
        )
        .await
        .unwrap();

    // Cluster dashboard shows both brokers online
    let overview = eng_a.dashboard_overview().await.unwrap();
    let nodes = overview.cluster.unwrap()["nodes"].as_array().unwrap().len();
    assert!(
        nodes >= 2,
        "expected >= 2 online brokers in cluster, got {nodes}"
    );

    // Cross-broker PostgreSQL Relay: register & subscribe on A, publish on B, read on A!
    eng_a
        .relay_register_node("prod", "node-1", RelayNodeInfo::default(), 60_000, 100)
        .await
        .unwrap();
    eng_a
        .relay_add_subscription("prod", "node-1", "ep-1", "telemetry.*")
        .await
        .unwrap();
    let pub_res = eng_b
        .relay_publish("prod", "telemetry.cpu", r#"{"pct":42}"#.into(), 60_000, None)
        .await
        .unwrap();
    assert_eq!(pub_res.nodes, 1);
    let inbox = eng_a
        .relay_read_inbox("prod", "node-1", 0, 10)
        .await
        .unwrap();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].topic, "telemetry.cpu");

    eng_a.shutdown().await.unwrap();
    eng_b.shutdown().await.unwrap();
}
