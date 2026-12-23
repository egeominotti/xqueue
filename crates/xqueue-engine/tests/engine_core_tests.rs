use std::sync::Arc;
use xqueue_core::codec::json_to_msgpack_bytes;
use xqueue_core::{
    AtomicFlowJobInput, BackoffConfig, JobInput, JobState, PullOptions, TransitionOutcome,
    generate_job_id,
};
use xqueue_engine::{CoreBackend, EngineConfig, ShardedMemoryEngine};

fn test_engine() -> Arc<ShardedMemoryEngine> {
    Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()))
}

#[tokio::test]
async fn lifecycle_push_pull_ack_retry_dlq_and_wait_job() {
    let eng = test_engine();
    let payload = json_to_msgpack_bytes(&serde_json::json!({ "to": "a@b.com" })).unwrap();
    let job = eng
        .push(
            "emails",
            JobInput {
                name: "welcome".into(),
                data_msgpack: payload,
                max_attempts: 2,
                backoff: 10.0,
                backoff_config: Some(BackoffConfig {
                    kind: "fixed".into(),
                    delay: 10.0,
                    max_delay: Some(100.0),
                    jitter: Some(0.0),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(eng.get_state(&job.id).await.unwrap(), JobState::Waiting);

    // Pull with owner & workerName -> processedBy stamped!
    let (pulled, tok) = eng
        .pull(
            "emails",
            PullOptions {
                owner: Some("w-1".into()),
                worker_name: Some("worker-alpha".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pulled.id, job.id);
    assert_eq!(pulled.processed_by.as_deref(), Some("worker-alpha"));
    assert!(tok.is_some());

    // Fail once -> retried with 10ms fixed delay
    let fail_res = eng
        .fail(
            &job.id,
            Some("transient".into()),
            tok.as_deref(),
            false,
            Some(vec!["line1".into(), "line2".into()]),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(fail_res, TransitionOutcome::Applied);

    tokio::time::sleep(std::time::Duration::from_millis(25)).await;

    // Pull again -> ACK with result
    let (pulled2, tok2) = eng
        .pull(
            "emails",
            PullOptions {
                owner: Some("w-2".into()),
                worker_name: Some("worker-beta".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pulled2.id, job.id);
    assert_eq!(pulled2.processed_by.as_deref(), Some("worker-beta"));

    let res_bytes = json_to_msgpack_bytes(&serde_json::json!({ "sent": true })).unwrap();
    let ack_out = eng
        .ack(&job.id, Some(res_bytes.clone()), tok2.as_deref(), None)
        .await
        .unwrap();
    assert_eq!(ack_out, TransitionOutcome::Applied);
    assert_eq!(eng.get_state(&job.id).await.unwrap(), JobState::Completed);

    let (done, got_res) = eng.wait_job(&job.id, 1000).await.unwrap();
    assert!(done);
    assert_eq!(got_res, Some(res_bytes));
}

#[tokio::test]
async fn atomic_pushf_flow_and_child_failure_policies() {
    let eng = test_engine();
    let parent_id = generate_job_id();
    let child_id = generate_job_id();

    let created = eng
        .push_flow(vec![
            AtomicFlowJobInput {
                id: parent_id.clone(),
                queue: "flows".into(),
                input: JobInput {
                    name: "parent".into(),
                    data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__childrenIds": [child_id.to_string()] })).unwrap(),
                    depends_on: vec![child_id.clone()],
                    children_ids: vec![child_id.clone()],
                    ..Default::default()
                },
            },
            AtomicFlowJobInput {
                id: child_id.clone(),
                queue: "flows".into(),
                input: JobInput {
                    name: "child".into(),
                    data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__parentId": parent_id.to_string(), "__parentQueue": "flows" })).unwrap(),
                    parent_id: Some(parent_id.clone()),
                    ..Default::default()
                },
            },
        ])
        .await
        .unwrap();
    assert_eq!(created.len(), 2);
    assert_eq!(
        eng.get_state(&parent_id).await.unwrap(),
        JobState::WaitingChildren
    );
    assert_eq!(eng.get_state(&child_id).await.unwrap(), JobState::Waiting);

    // Child completes -> parent automatically promoted to waiting!
    let (cjob, ctok) = eng
        .pull(
            "flows",
            PullOptions {
                owner: Some("w1".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cjob.id, child_id);
    let cres = json_to_msgpack_bytes(&serde_json::json!({"ok": 42})).unwrap();
    eng.ack(&child_id, Some(cres), ctok.as_deref(), None)
        .await
        .unwrap();
    assert_eq!(eng.get_state(&parent_id).await.unwrap(), JobState::Waiting);

    let children_vals = eng.get_children_values(&parent_id).await.unwrap();
    assert_eq!(
        children_vals.get(&format!("flows:{child_id}")),
        Some(&serde_json::json!({"ok": 42}))
    );

    // Test failParentOnFailure policy
    let p2 = generate_job_id();
    let c2 = generate_job_id();
    eng.push_flow(vec![
        AtomicFlowJobInput {
            id: p2.clone(),
            queue: "flows2".into(),
            input: JobInput {
                name: "p2".into(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__childrenIds": [c2.to_string()] })).unwrap(),
                depends_on: vec![c2.clone()],
                children_ids: vec![c2.clone()],
                ..Default::default()
            },
        },
        AtomicFlowJobInput {
            id: c2.clone(),
            queue: "flows2".into(),
            input: JobInput {
                name: "c2".into(),
                data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__parentId": p2.to_string(), "__parentQueue": "flows2" })).unwrap(),
                parent_id: Some(p2.clone()),
                max_attempts: 1,
                fail_parent_on_failure: true,
                ..Default::default()
            },
        },
    ])
    .await
    .unwrap();
    let (_, tok) = eng
        .pull(
            "flows2",
            PullOptions {
                owner: Some("w".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    eng.fail(
        &c2,
        Some("child boom".into()),
        tok.as_deref(),
        true,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(eng.get_state(&p2).await.unwrap(), JobState::Failed);
}
