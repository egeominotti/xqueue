use parking_lot::Mutex;
use std::sync::Arc;
use xqueue_core::codec::json_to_msgpack_bytes;
use xqueue_core::{
    AtomicFlowJobInput, CompactJobId, CronJob, FailureReason, Job, JobInput, JobState, PullOptions,
    generate_job_id, now_ms,
};
use xqueue_engine::persistence::PersistenceSink;
use xqueue_engine::{
    CoreBackend, EngineConfig, OpsBackend, PrometheusBackupMetrics, ShardedMemoryEngine,
    StorageDriverKind,
};

#[derive(Default)]
struct UpdateTracker {
    updated_jobs: Mutex<Vec<CompactJobId>>,
}

impl PersistenceSink for UpdateTracker {
    fn update_job_full(&self, job: &Job, _state: JobState) -> xqueue_core::error::XResult<()> {
        self.updated_jobs.lock().push(job.id.clone());
        Ok(())
    }
}

#[tokio::test]
async fn flows_deps_group_max_size_root_dedup_and_child_failure_persistence() {
    let tracker = Arc::new(UpdateTracker::default());
    let eng = Arc::new(ShardedMemoryEngine::with_persistence(
        EngineConfig::default(),
        StorageDriverKind::Memory,
        tracker.clone(),
    ));

    // PUSH & PUSHB reject missing dependsOn & self-deps
    let missing_dep = generate_job_id();
    let err = eng
        .push("fq", JobInput { depends_on: vec![missing_dep.clone()], ..Default::default() })
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Dependency job not found:"));

    let self_err = eng
        .push_batch(
            "fq",
            vec![JobInput {
                custom_id: Some("self-1".into()),
                depends_on: vec![CompactJobId::from_str_smart("self-1")],
                ..Default::default()
            }],
        )
        .await
        .unwrap_err();
    assert!(self_err.to_string().contains("cannot depend on itself"));

    // Intra-batch PUSHB dependency works regardless of order
    let batch_ok = eng
        .push_batch(
            "fq",
            vec![
                JobInput {
                    custom_id: Some("b-parent".into()),
                    depends_on: vec![CompactJobId::from_str_smart("b-child")],
                    ..Default::default()
                },
                JobInput { custom_id: Some("b-child".into()), ..Default::default() },
            ],
        )
        .await
        .unwrap();
    assert_eq!(batch_ok.len(), 2);

    // PUSHF rejects colons, asymmetric parent/child, and enforces groupMaxSize
    assert!(
        eng.push_flow(vec![AtomicFlowJobInput {
            id: CompactJobId::from_str_smart("bad:id"),
            queue: "fq".into(),
            input: JobInput::default(),
        }])
        .await
        .is_err()
    );
    let p_bad = generate_job_id();
    let c_bad = generate_job_id();
    assert!(
        eng.push_flow(vec![
            AtomicFlowJobInput {
                id: p_bad.clone(),
                queue: "fq".into(),
                input: JobInput { depends_on: vec![c_bad.clone()], ..Default::default() },
            },
            AtomicFlowJobInput {
                id: c_bad.clone(),
                queue: "fq".into(),
                input: JobInput { parent_id: Some(p_bad), ..Default::default() },
            },
        ])
        .await
        .is_err()
    );
    assert!(
        eng.push_flow(vec![
            AtomicFlowJobInput {
                id: generate_job_id(),
                queue: "gmax".into(),
                input: JobInput { group_id: Some("g1".into()), group_max_size: Some(1), ..Default::default() },
            },
            AtomicFlowJobInput {
                id: generate_job_id(),
                queue: "gmax".into(),
                input: JobInput { group_id: Some("g1".into()), group_max_size: Some(1), ..Default::default() },
            },
        ])
        .await
        .is_err()
    );

    // PUSHF root deduplication skips duplicate root subtree & returns existing root
    let r1 = generate_job_id();
    let r2 = generate_job_id();
    let empty_obj = json_to_msgpack_bytes(&serde_json::json!({})).unwrap();
    let first = eng
        .push_flow(vec![AtomicFlowJobInput {
            id: r1.clone(),
            queue: "fdedup".into(),
            input: JobInput { data_msgpack: empty_obj.clone(), unique_key: Some("rk".into()), ..Default::default() },
        }])
        .await
        .unwrap();
    let second = eng
        .push_flow(vec![AtomicFlowJobInput {
            id: r2.clone(),
            queue: "fdedup".into(),
            input: JobInput { data_msgpack: empty_obj, unique_key: Some("rk".into()), ..Default::default() },
        }])
        .await
        .unwrap();
    assert_eq!(second[0].id, first[0].id);

    // FlowFailureMode::Fail uses FailureReason::Unknown, Continue persists parent update_job_full
    let make_pair = |q: &str, pid: &CompactJobId, cid: &CompactJobId, fail_p: bool, cont_p: bool| {
        vec![
            AtomicFlowJobInput {
                id: pid.clone(),
                queue: q.into(),
                input: JobInput {
                    data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__childrenIds": [cid.to_string()] })).unwrap(),
                    depends_on: vec![cid.clone()],
                    children_ids: vec![cid.clone()],
                    ..Default::default()
                },
            },
            AtomicFlowJobInput {
                id: cid.clone(),
                queue: q.into(),
                input: JobInput {
                    data_msgpack: json_to_msgpack_bytes(&serde_json::json!({ "__parentId": pid.to_string(), "__parentQueue": q })).unwrap(),
                    parent_id: Some(pid.clone()),
                    max_attempts: 1,
                    fail_parent_on_failure: fail_p,
                    continue_parent_on_failure: cont_p,
                    ..Default::default()
                },
            },
        ]
    };
    let (pf, cf) = (generate_job_id(), generate_job_id());
    eng.push_flow(make_pair("ffq", &pf, &cf, true, false)).await.unwrap();
    let (_, tf) = eng.pull("ffq", PullOptions { owner: Some("w".into()), ..Default::default() }).await.unwrap().unwrap();
    eng.fail(&cf, Some("err".into()), tf.as_deref(), true, None, None, None).await.unwrap();
    let dlq = eng.get_dlq("ffq", None, None).await.unwrap();
    let parent_dlq = dlq.iter().find(|e| e.job.id == pf).unwrap();
    assert_eq!(parent_dlq.reason, FailureReason::Unknown);

    let (pc, cc) = (generate_job_id(), generate_job_id());
    eng.push_flow(make_pair("fcq", &pc, &cc, false, true)).await.unwrap();
    let (_, tc) = eng.pull("fcq", PullOptions { owner: Some("w".into()), ..Default::default() }).await.unwrap().unwrap();
    eng.fail(&cc, Some("c-err".into()), tc.as_deref(), true, None, None, None).await.unwrap();
    assert!(tracker.updated_jobs.lock().contains(&pc));
}

#[tokio::test]
async fn queries_dashboard_prometheus_cron_relay_and_webhooks_parity() {
    let eng = Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()));

    // Paused queue GetJobs(Waiting) returns [], GetCountsPerPriority counts ready+delayed+grouped
    eng.push("qq", JobInput { priority: 5.0, ..Default::default() }).await.unwrap();
    eng.push("qq", JobInput { priority: 5.0, delay: 60_000, ..Default::default() }).await.unwrap();
    eng.push("qq", JobInput { priority: 5.0, group_id: Some("g".into()), ..Default::default() }).await.unwrap();
    let pcounts = eng.get_counts_per_priority("qq").await.unwrap();
    assert_eq!(pcounts.get("5"), Some(&3));
    eng.pause("qq").await.unwrap();
    assert!(eng.get_jobs("qq", Some(vec![JobState::Waiting]), 0, 10, true).await.unwrap().is_empty());
    assert!(!eng.get_jobs("qq", Some(vec![JobState::Paused]), 0, 10, true).await.unwrap().is_empty());
    eng.resume("qq").await.unwrap();

    // GetJobByCustomId never matches custom_id: None; GetProgress distinguishes missing vs non-active
    let plain = eng.push("cq", JobInput::default()).await.unwrap();
    assert!(eng.get_job_by_custom_id(&plain.id.to_string_owned()).await.unwrap().is_none());
    assert_eq!(eng.get_progress(&CompactJobId::from_str_smart("ghost")).await.unwrap_err().to_string(), "Job not found");
    assert_eq!(eng.get_progress(&plain.id).await.unwrap_err().to_string(), "Job is not active (current state: waiting)");

    // AddLog errors on missing job and supports keep_logs == Some(0)
    assert!(eng.add_log(&CompactJobId::from_str_smart("ghost"), "hi".into(), "info".into(), None).await.is_err());
    eng.add_log(&plain.id, "hi".into(), "info".into(), Some(0)).await.unwrap();
    assert_eq!(eng.get_logs(&plain.id, None, None, true).await.unwrap().1, 0);

    // Returnvalue checkpoint fallback + stacktrace.last() failed_reason on retrying job
    let rj = eng.push("rq", JobInput { max_attempts: 2, backoff: 60_000.0, ..Default::default() }).await.unwrap();
    let (_, rt) = eng.pull("rq", PullOptions { owner: Some("w".into()), ..Default::default() }).await.unwrap().unwrap();
    let cp = json_to_msgpack_bytes(&serde_json::json!({"step": 2})).unwrap();
    eng.update_result(&rj.id, cp.clone(), rt.as_deref()).await.unwrap();
    let active_v = eng.get_job(&rj.id).await.unwrap().unwrap();
    assert_eq!(active_v.returnvalue_msgpack, Some(cp));
    eng.fail(&rj.id, Some("oops".into()), rt.as_deref(), false, Some(vec!["f1".into(), "f2".into()]), None, None).await.unwrap();
    let retry_v = eng.get_job(&rj.id).await.unwrap().unwrap();
    assert_eq!(retry_v.failed_reason.as_deref(), Some("f2"));

    // Dashboard overview caps workers/crons at 100 + MiB memory + 6-field job summaries + collections queuedTotal
    for i in 0..105 {
        eng.register_worker(None, format!("w{i}"), vec!["qq".into()], 1, None, None, None, None).await.unwrap();
        eng.add_cron(
            CronJob {
                name: format!("c{i}"),
                job_name: "j".into(),
                queue: "cronq".into(),
                data_msgpack: vec![0xc0].into_boxed_slice(),
                schedule: None,
                repeat_every: Some(60_000),
                priority: 0.0,
                timezone: None,
                next_run: 0,
                executions: 0,
                max_limit: None,
                unique_key: None,
                dedup: None,
                skip_missed_on_restart: true,
                skip_if_no_worker: false,
                prevent_overlap: true,
                job_options: None,
                start_date: Some(now_ms() + 120_000),
                end_date: None,
                scheduler_key: None,
            },
            true, // immediately=true with future startDate must NOT fire now!
        )
        .await
        .unwrap();
    }
    assert_eq!(eng.count("cronq").await.unwrap(), 0, "future startDate must suppress immediately");
    let ov = eng.dashboard_overview().await.unwrap();
    assert_eq!(ov.workers["list"].as_array().unwrap().len(), 100);
    assert_eq!(ov.workers["truncated"], true);
    assert_eq!(ov.crons["list"].as_array().unwrap().len(), 100);
    assert_eq!(ov.crons["truncated"], true);
    let coll_json = serde_json::to_value(&ov.collections).unwrap();
    assert!(coll_json.get("queuedTotal").is_some());
    assert!(coll_json.get("delayedHeapTotal").is_some());

    let dq = eng.dashboard_queue("qq", true, 10).await.unwrap();
    let first_summary = &dq.jobs.unwrap()["delayed"][0];
    assert_eq!(first_summary.as_object().unwrap().len(), 6);

    // Prometheus: every # TYPE preceded by # HELP, per-queue metrics grouped (not interleaved)
    let prom = eng.prometheus_metrics(1, 0, 0, &PrometheusBackupMetrics::default()).await.unwrap();
    let lines: Vec<&str> = prom.lines().collect();
    for (idx, line) in lines.iter().enumerate() {
        if line.starts_with("# TYPE ") {
            assert!(idx > 0 && lines[idx - 1].starts_with("# HELP "), "Missing # HELP before {line}");
        }
    }
    let waiting_hdr = lines.iter().position(|l| *l == "# TYPE xqueue_queue_jobs_waiting gauge").unwrap();
    let prio_hdr = lines.iter().position(|l| *l == "# TYPE xqueue_queue_jobs_prioritized gauge").unwrap();
    assert!(lines[waiting_hdr + 1..prio_hdr].iter().all(|l| l.starts_with("xqueue_queue_jobs_waiting{") || l.starts_with("# HELP ")));

    // Relay connections age/idle in seconds + touch_activity
    eng.relay().register_connection("ns", "n1", 42, "127.0.0.1:9".into());
    eng.relay().touch_activity(42);
    let conns = eng.relay().get_node_connections("ns", "n1");
    assert_eq!(conns.len(), 1);
    assert!(conns[0].age <= 1 && conns[0].idle <= 1);

    // Webhooks: empty events allowed, job.stalled rejected
    assert!(eng.add_webhook("https://example.com/hook".into(), vec![], None, None).await.is_ok());
    assert!(eng.add_webhook("https://example.com/hook".into(), vec!["job.stalled".into()], None, None).await.is_err());
}
