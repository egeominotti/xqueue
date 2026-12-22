use std::sync::Arc;
use xqueue_core::{
    CompactJobId, CronJob, DeduplicationPolicy, GroupStatus, JobInput, KeepJobsPolicy, PullOptions,
};
use xqueue_engine::{
    CoreBackend, EngineConfig, OpsBackend, PrometheusBackupMetrics, ShardedMemoryEngine,
};

fn test_engine() -> Arc<ShardedMemoryEngine> {
    Arc::new(ShardedMemoryEngine::new_in_memory(EngineConfig::default()))
}

#[tokio::test]
async fn capability_tags_weighted_tpm_groups_and_dedup() {
    let eng = test_engine();
    eng.push(
        "gpu",
        JobInput {
            name: "h100-task".into(),
            tags: vec!["gpu:h100".into(), "region:eu".into()],
            weight: 600,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    eng.push(
        "gpu",
        JobInput {
            name: "a100-task".into(),
            tags: vec!["gpu:a100".into()],
            weight: 600,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    eng.set_rate_limit("gpu", 1000, Some(60_000), None)
        .await
        .unwrap();

    // Worker asking for gpu:h100 gets h100-task (600 weight consumed, 400 remaining)
    let (j1, _) = eng
        .pull(
            "gpu",
            PullOptions {
                tags: vec!["gpu:h100".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(j1.name, "h100-task");

    // Second job needs 600 > 400 remaining -> blocked by weighted TPM rate limit!
    let j2 = eng
        .pull(
            "gpu",
            PullOptions {
                tags: vec!["gpu:a100".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(j2.is_none());

    // Dedup keepLastIfActive test
    let d1 = eng
        .push(
            "dedupq",
            JobInput {
                name: "sync".into(),
                unique_key: Some("u1".into()),
                dedup: Some(DeduplicationPolicy {
                    keep_last_if_active: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (_, tok) = eng
        .pull(
            "dedupq",
            PullOptions {
                owner: Some("w".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    // Push while active -> stored as next job, returns existing ID
    let d_dup = eng
        .push(
            "dedupq",
            JobInput {
                name: "sync-latest".into(),
                unique_key: Some("u1".into()),
                dedup: Some(DeduplicationPolicy {
                    keep_last_if_active: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(d_dup.id, d1.id);
    // ACK active -> successor automatically enqueued!
    eng.ack(&d1.id, None, tok.as_deref(), None).await.unwrap();
    let (next_j, _) = eng
        .pull("dedupq", PullOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next_j.name, "sync-latest");

    // Group admin commands
    eng.push(
        "gq",
        JobInput {
            name: "g1".into(),
            group_id: Some("tenant-1".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(eng.get_group_jobs_count("gq", "tenant-1").await.unwrap(), 1);
    assert!(eng.pause_group("gq", "tenant-1").await.unwrap());
    assert_eq!(
        eng.get_group_status("gq", "tenant-1").await.unwrap(),
        Some(GroupStatus::Paused)
    );
    assert!(eng.resume_group("gq", "tenant-1").await.unwrap());
    assert_eq!(
        eng.get_group_status("gq", "tenant-1").await.unwrap(),
        Some(GroupStatus::Waiting)
    );

    // KeepJobs count retention + Prometheus export
    for i in 0..4 {
        let j = eng
            .push(
                "keepq",
                JobInput {
                    name: format!("k{i}"),
                    remove_on_complete: KeepJobsPolicy::Count(2),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (_, t) = eng
            .pull(
                "keepq",
                PullOptions {
                    owner: Some("w".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .unwrap();
        eng.ack(&j.id, None, t.as_deref(), None).await.unwrap();
    }
    let counts = eng.get_job_counts("keepq").await.unwrap();
    assert_eq!(counts.completed, 2);

    // Cron add + Prometheus
    let cron = eng
        .add_cron(
            CronJob {
                name: "every-min".into(),
                job_name: "tick".into(),
                queue: "cronq".into(),
                data_msgpack: vec![0xc0].into_boxed_slice(),
                schedule: Some("* * * * *".into()),
                repeat_every: None,
                priority: 0.0,
                timezone: Some("UTC".into()),
                next_run: 0,
                executions: 0,
                max_limit: None,
                unique_key: None,
                dedup: None,
                skip_missed_on_restart: true,
                skip_if_no_worker: false,
                prevent_overlap: true,
                job_options: None,
                start_date: None,
                end_date: None,
                scheduler_key: None,
            },
            false,
        )
        .await
        .unwrap();
    assert!(cron.next_run > 0);

    let prom = eng
        .prometheus_metrics(1, 2, 3, &PrometheusBackupMetrics::default())
        .await
        .unwrap();
    assert!(prom.contains("bunqueue_jobs_pushed_total"));
    assert!(prom.contains("bunqueue_push_duration_seconds_bucket{le=\"+Inf\"}"));
    assert!(prom.contains("bunqueue_cron_jobs_registered 1"));
    let _ = CompactJobId::from_str_smart("x");
}
