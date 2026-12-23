use parking_lot::Mutex;
use std::sync::Arc;
use xqueue_core::codec::json_to_msgpack_bytes;
use xqueue_core::{
    AtomicFlowJobInput, BackoffConfig, CompactJobId, JobInput, JobState, KeepJobsPolicy,
    PullOptions, generate_job_id, now_ms,
};
use xqueue_engine::persistence::PersistenceSink;
use xqueue_engine::{CoreBackend, EngineConfig, OpsBackend, ShardedMemoryEngine, StorageDriverKind};

#[derive(Default)]
struct RecordingPersistence {
    deleted_dlq: Mutex<Vec<(String, CompactJobId)>>,
}

impl PersistenceSink for RecordingPersistence {
    fn delete_dlq_entry(&self, queue: &str, job_id: &CompactJobId) -> xqueue_core::error::XResult<()> {
        self.deleted_dlq.lock().push((queue.to_string(), job_id.clone()));
        Ok(())
    }
}

fn eng_with_rec() -> (Arc<ShardedMemoryEngine>, Arc<RecordingPersistence>) {
    let rec = Arc::new(RecordingPersistence::default());
    let eng = Arc::new(ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Memory,
        rec.clone(),
    ));
    (eng, rec)
}

#[tokio::test]
async fn keep_jobs_precedence_count_vs_limit_dep_protection_and_dlq_evict() {
    let (eng, rec) = eng_with_rec();

    // Job policy `Count(2)` takes precedence over worker override `Bool(true)`!
    let mut ids = Vec::new();
    for i in 0..4 {
        let j = eng
            .push(
                "retq",
                JobInput {
                    name: format!("j{i}"),
                    remove_on_complete: KeepJobsPolicy::Rule {
                        age: Some(999_999.0),
                        count: Some(1),
                        limit: Some(1),
                    },
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (_, tok) = eng
            .pull("retq", PullOptions { owner: Some("w".into()), ..Default::default() })
            .await
            .unwrap()
            .unwrap();
        // Pass worker override `Bool(true)` — job policy is active so job should NOT be removed immediately!
        eng.ack(&j.id, None, tok.as_deref(), Some(KeepJobsPolicy::Bool(true)))
            .await
            .unwrap();
        ids.push(j.id);
    }
    // Count=1 leaves newest 1 even though limit=1
    assert_eq!(eng.get_job_counts("retq").await.unwrap().completed, 1);
    assert_eq!(eng.get_state(&ids[3]).await.unwrap(), JobState::Completed);

    // Protect live dependency consumers when pruning completed jobs
    let parent = generate_job_id();
    let c1 = generate_job_id();
    let c2 = generate_job_id();
    eng.push_flow(vec![
        AtomicFlowJobInput {
            id: parent.clone(),
            queue: "depq".into(),
            input: JobInput {
                name: "p".into(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__childrenIds": [c1.to_string(), c2.to_string()] })).unwrap(),
                depends_on: vec![c1.clone(), c2.clone()],
                children_ids: vec![c1.clone(), c2.clone()],
                ..Default::default()
            },
        },
        AtomicFlowJobInput {
            id: c1.clone(),
            queue: "depq".into(),
            input: JobInput {
                name: "c1".into(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__parentId": parent.to_string(), "__parentQueue": "depq" })).unwrap(),
                parent_id: Some(parent.clone()),
                remove_on_complete: KeepJobsPolicy::Count(1),
                ..Default::default()
            },
        },
        AtomicFlowJobInput {
            id: c2.clone(),
            queue: "depq".into(),
            input: JobInput {
                name: "c2".into(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__parentId": parent.to_string(), "__parentQueue": "depq" })).unwrap(),
                parent_id: Some(parent.clone()),
                ..Default::default()
            },
        },
    ])
    .await
    .unwrap();
    let (pulled, tok) = eng
        .pull("depq", PullOptions { owner: Some("w".into()), ..Default::default() })
        .await
        .unwrap()
        .unwrap();
    eng.ack(&pulled.id, None, tok.as_deref(), None).await.unwrap();
    // Push and complete another job with count=1: child with live parent must remain protected!
    let extra = eng
        .push(
            "depq",
            JobInput {
                name: "extra".into(),
                remove_on_complete: KeepJobsPolicy::Count(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // Pull extra (or c2)
    while let Some((j, t)) = eng
        .pull("depq", PullOptions { owner: Some("w".into()), ..Default::default() })
        .await
        .unwrap()
    {
        if j.id == extra.id {
            eng.ack(&j.id, None, t.as_deref(), None).await.unwrap();
            break;
        }
        eng.move_to_delayed(&j.id, 60_000, t.as_deref(), None, true)
            .await
            .unwrap();
    }
    assert_eq!(eng.get_state(&pulled.id).await.unwrap(), JobState::Completed);

    // DLQ KeepJobsPolicy eviction persists delete_dlq_entry!
    for i in 0..3 {
        let j = eng
            .push(
                "dlqret",
                JobInput {
                    name: format!("f{i}"),
                    max_attempts: 1,
                    remove_on_fail: KeepJobsPolicy::Count(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (_, t) = eng
            .pull("dlqret", PullOptions { owner: Some("w".into()), ..Default::default() })
            .await
            .unwrap()
            .unwrap();
        eng.fail(&j.id, Some("boom".into()), t.as_deref(), true, None, None, None)
            .await
            .unwrap();
    }
    assert_eq!(eng.get_dlq("dlqret", None, None).await.unwrap().len(), 1);
    assert_eq!(rec.deleted_dlq.lock().len(), 2);
}

#[tokio::test]
async fn events_fast_batch_replay_metrics_and_streams_lifecycle() {
    let (eng, _) = eng_with_rec();
    let mut rx = eng.events().subscribe();

    // Fast push_batch emits Pushed events
    let ids = eng
        .push_batch("evq", vec![JobInput::default(), JobInput::default()])
        .await
        .unwrap();
    assert_eq!(ids.len(), 2);
    let e1 = rx.try_recv().unwrap();
    let e2 = rx.try_recv().unwrap();
    assert_eq!(e1.event_type, "pushed");
    assert_eq!(e2.event_type, "pushed");

    // Unparseable last_event_id returns empty (never all events)
    assert!(eng.events().get_events_since("evq", "garbage-id").is_empty());
    assert_eq!(eng.events().get_events_since("evq", "0-0").len(), 2);

    // Clean emits top-level `count`; publish_custom_event merges eventName & extracts jobId
    let _ = eng.clean("evq", 0, Some(JobState::Waiting), None).await.unwrap();
    let clean_ev = rx.try_recv().unwrap();
    assert_eq!(clean_ev.event_type, "cleaned");
    assert_eq!(clean_ev.count, Some(2));

    eng.publish_custom_event("evq", "my.evt".into(), serde_json::json!({ "jobId": "jid-9", "x": 1 }))
        .await
        .unwrap();
    let cev = rx.try_recv().unwrap();
    assert_eq!(cev.job_id, "jid-9");
    assert_eq!(cev.data.as_ref().unwrap()["eventName"], "my.evt");

    // QueueMetricsMeta.prev_count reflects latest 1-minute bucket count (not total across minutes)
    eng.events().record_completed_metric("mq", 60_000);
    eng.events().record_completed_metric("mq", 60_500);
    eng.events().record_completed_metric("mq", 120_000);
    let m = eng.queue_metrics("mq", "completed", 0, -1).await.unwrap();
    assert_eq!(m.meta.count, 3);
    assert_eq!(m.meta.prev_count, 1);

    // JobStream validation, unknown close, retry reopen, removeOnComplete result
    let unknown_snap = eng.get_job_stream(&CompactJobId::from_str_smart("nope"), 0, 10).await.unwrap();
    assert!(unknown_snap.closed);
    assert_eq!(unknown_snap.state.as_deref(), Some("unknown"));
    let (sub_unk, rx_unk) = eng.subscribe_job_stream(&CompactJobId::from_str_smart("nope"), 0).await.unwrap();
    assert!(sub_unk.closed && rx_unk.is_none());

    let j = eng
        .push(
            "stq",
            JobInput {
                max_attempts: 2,
                backoff: 0.0,
                backoff_config: Some(BackoffConfig::fixed(0.0)),
                remove_on_complete: KeepJobsPolicy::Bool(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (_, tok) = eng
        .pull("stq", PullOptions { owner: Some("w".into()), ..Default::default() })
        .await
        .unwrap()
        .unwrap();
    // Invalid event name & >64KiB payload rejected
    assert!(eng.stream_chunk(&j.id, serde_json::json!("a"), "bad\nevent".into(), tok.as_deref()).await.is_err());
    let big = "x".repeat(70_000);
    assert!(eng.stream_chunk(&j.id, serde_json::json!(big), "chunk".into(), tok.as_deref()).await.is_err());
    eng.stream_chunk(&j.id, serde_json::json!("c1"), "chunk".into(), tok.as_deref()).await.unwrap();
    // Retry with delay=0 preserves earlier run_at and keeps/reopens stream
    let orig_run_at = j.run_at;
    eng.fail(&j.id, Some("try1".into()), tok.as_deref(), false, None, None, Some(0)).await.unwrap();
    let retried = eng.get_job(&j.id).await.unwrap().unwrap();
    assert!(retried.run_at <= orig_run_at.max(now_ms()));
    let (_, tok2) = eng
        .pull("stq", PullOptions { owner: Some("w".into()), ..Default::default() })
        .await
        .unwrap()
        .unwrap();
    let res = json_to_msgpack_bytes(&serde_json::json!({"ok": 1})).unwrap();
    eng.ack(&j.id, Some(res), tok2.as_deref(), None).await.unwrap();
    // Even after stream closed TTL expiry, removed_results resolves removeOnComplete stream!
    eng.streams().remove(&j.id.to_string_owned());
    let post = eng.get_job_stream(&j.id, 0, 10).await.unwrap();
    assert!(post.closed);
    assert_eq!(post.state.as_deref(), Some("completed"));
    assert_eq!(post.result, Some(serde_json::json!({"ok": 1})));

    // Duplicated event carries deduplicationId + deduplicatedJobId
    let mut rx2 = eng.events().subscribe();
    let d1 = eng
        .push("dedq", JobInput { unique_key: Some("uk-1".into()), ..Default::default() })
        .await
        .unwrap();
    let _ = rx2.try_recv().unwrap();
    let d2 = eng
        .push(
            "dedq",
            JobInput {
                custom_id: Some("incoming-dup-id".into()),
                unique_key: Some("uk-1".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(d2.id, d1.id);
    let dev = rx2.try_recv().unwrap();
    assert_eq!(dev.event_type, "duplicated");
    assert_eq!(dev.deduplication_id.as_deref(), Some("uk-1"));
    assert_eq!(dev.deduplicated_job_id.as_deref(), Some("incoming-dup-id"));
}
