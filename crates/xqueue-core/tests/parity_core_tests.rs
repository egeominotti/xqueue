use rmpv::Value;
use xqueue_core::codec::{
    decode_wire_value, dlq_entry_to_json_value, encode_job_into, json_to_msgpack_bytes,
    parse_job_input_from_map,
};
use xqueue_core::dlq::{QueueDlq, build_dlq_entry};
use xqueue_core::group::{GroupDequeueOutcome, GroupScheduler};
use xqueue_core::limiter::{GroupLimiterManager, QueueRateLimiter};
use xqueue_core::relay::{DEFAULT_RELAY_MAX_MESSAGE_SIZE, RelayNodeInfo, RelayStore};
use xqueue_core::{
    BackoffConfig, CompactJobId, CronBackoff, CronJobOptions, FailureReason,
    GroupBatchPullOptions, GroupPullOptions, JobEvent, JobInput, JobRecord,
    JobSlab, KeepJobsPolicy, SymbolInterner, WEBHOOK_EVENTS, calculate_backoff, generate_job_id,
    resolve_effective_keep_jobs,
};

#[test]
fn keep_jobs_policy_wire_precedence_and_dlq_json() {
    assert!(!KeepJobsPolicy::Bool(false).is_active());
    assert!(KeepJobsPolicy::Bool(true).is_active());
    assert!(KeepJobsPolicy::Count(5).is_active());
    assert_eq!(
        resolve_effective_keep_jobs(&KeepJobsPolicy::Count(3), Some(&KeepJobsPolicy::Bool(true))),
        KeepJobsPolicy::Count(3)
    );
    assert_eq!(
        resolve_effective_keep_jobs(&KeepJobsPolicy::Bool(false), Some(&KeepJobsPolicy::Bool(true))),
        KeepJobsPolicy::Bool(true)
    );

    let interner = SymbolInterner::new();
    let payload = json_to_msgpack_bytes(&serde_json::json!({ "hello": "world" })).unwrap();
    let rule = KeepJobsPolicy::Rule {
        age: Some(60.0),
        count: Some(10),
        limit: Some(500),
    };
    let mut rec = JobRecord::from_input(
        generate_job_id(),
        interner.intern_queue("q"),
        JobInput {
            data_msgpack: payload,
            remove_on_complete: rule.clone(),
            remove_on_fail: KeepJobsPolicy::Count(7),
            ..Default::default()
        },
        1_000,
        &interner,
    );
    let next_id = CompactJobId::from_str_smart("next-42");
    rec.extras_mut().deduplication_next_job_id = Some(next_id.clone());

    let view = rec.to_job_view(&interner);
    assert_eq!(view.remove_on_complete, rule);
    assert_eq!(view.remove_on_fail, KeepJobsPolicy::Count(7));
    assert_eq!(view.deduplication_next_job, Some(next_id));

    let mut buf = Vec::new();
    encode_job_into(&mut buf, &view, false).unwrap();
    let decoded = decode_wire_value(&buf).unwrap();
    let map = decoded.as_map().unwrap();
    let roc = map.iter().find(|(k, _)| k.as_str() == Some("removeOnComplete")).unwrap();
    assert!(roc.1.is_map());
    let rof = map.iter().find(|(k, _)| k.as_str() == Some("removeOnFail")).unwrap();
    assert_eq!(rof.1.as_i64(), Some(7));
    let dnj = map.iter().find(|(k, _)| k.as_str() == Some("deduplicationNextJob")).unwrap();
    assert_eq!(dnj.1.as_str(), Some("next-42"));

    let entry = build_dlq_entry(view, FailureReason::ExplicitFail, Some("err".into()), 2_000, vec![]);
    let jv = dlq_entry_to_json_value(&entry);
    assert_eq!(jv["job"]["data"]["hello"], "world");
}

#[test]
fn backoff_validation_jitter_cap_and_large_f64_overflow() {
    // Reject empty/blank backoff.type
    let empty_backoff = vec![(Value::from("backoff"), Value::Map(vec![]))];
    assert!(parse_job_input_from_map(&empty_backoff, None, true).is_err());
    let blank_backoff = vec![(
        Value::from("backoff"),
        Value::Map(vec![(Value::from("type"), Value::from("   "))]),
    )];
    assert!(parse_job_input_from_map(&blank_backoff, None, true).is_err());

    // Default jitter applied BEFORE maxDelay cap: fixed delay 5000 with maxDelay 1000
    // -> 5000 * [0.8..1.2] = [4000..6000] -> capped to 1000 ALWAYS!
    let cfg = BackoffConfig {
        kind: "fixed".into(),
        delay: 5000.0,
        max_delay: Some(1000.0),
        jitter: None,
    };
    for _ in 0..32 {
        assert_eq!(calculate_backoff(5000.0, Some(&cfg), 1), 1000);
    }

    // High attempt exponent capped safely at 1023 without NaN/overflow
    let exp_cfg = BackoffConfig {
        kind: "exponential".into(),
        delay: 1000.0,
        max_delay: Some(60_000.0),
        jitter: Some(0.0),
    };
    assert_eq!(calculate_backoff(1000.0, Some(&exp_cfg), 5000), 60_000);

    // Large f64 backoff preserved on JobRecord without exceeding 144B inline size
    assert!(std::mem::size_of::<JobRecord>() <= 144);
    let interner = SymbolInterner::new();
    let big_backoff = (u32::MAX as f64) + 123_456.5;
    let rec = JobRecord::from_input(
        generate_job_id(),
        interner.intern_queue("q"),
        JobInput {
            backoff: big_backoff,
            ..Default::default()
        },
        100,
        &interner,
    );
    assert_eq!(rec.backoff_f64(), big_backoff);
    assert_eq!(rec.to_job_view(&interner).backoff, big_backoff);
}

#[test]
fn job_event_dlq_stats_cron_backoff_webhook_and_validation() {
    let ev = JobEvent {
        event_type: "retried".into(),
        queue: "q".into(),
        job_id: "j1".into(),
        timestamp: 100,
        name: Some("work".into()),
        prev_state: Some("failed".into()),
        count: Some(3),
        terminal: Some(false),
        attempts_made: Some(2),
        deduplication_id: Some("dk".into()),
        deduplicated_job_id: Some("j2".into()),
        ..Default::default()
    };
    let json = serde_json::to_value(&ev).unwrap();
    assert_eq!(json["prev"], "failed");
    assert!(json.get("prevState").is_none());
    assert_eq!(json["attemptsMade"], 2);
    assert_eq!(json["deduplicationId"], "dk");
    assert_eq!(json["deduplicatedJobId"], "j2");
    assert_eq!(json["count"], 3);
    assert_eq!(json["terminal"], false);

    // DlqStats initializes all 7 reasons + byQueue + pending_retry <= now
    let interner = SymbolInterner::new();
    let rec = JobRecord::from_input(generate_job_id(), interner.intern_queue("q1"), JobInput::default(), 100, &interner);
    let mut dlq = QueueDlq::default();
    dlq.config.auto_retry = true;
    dlq.config.auto_retry_interval = 1_000;
    dlq.push(build_dlq_entry(rec.to_job_view(&interner), FailureReason::Timeout, None, 100, vec![]));
    let s_early = dlq.stats_for_queue("q1", 500);
    assert_eq!(s_early.by_reason.len(), 7);
    assert_eq!(s_early.by_queue.get("q1"), Some(&1));
    assert_eq!(s_early.pending_retry, 0);
    let s_due = dlq.stats_for_queue("q1", 1_100);
    assert_eq!(s_due.pending_retry, 1);

    // CronJobOptions.backoff deserializes from both number and object
    let o_num: CronJobOptions = serde_json::from_value(serde_json::json!({ "backoff": 250 })).unwrap();
    assert_eq!(o_num.backoff, Some(CronBackoff::FixedMs(250.0)));
    let o_obj: CronJobOptions = serde_json::from_value(serde_json::json!({
        "backoff": { "type": "exponential", "delay": 500, "maxDelay": 5000 }
    }))
    .unwrap();
    assert!(matches!(o_obj.backoff, Some(CronBackoff::Config(_))));

    // Webhooks omit deprecated job.stalled
    assert!(!WEBHOOK_EVENTS.contains(&"job.stalled"));
    assert_eq!(WEBHOOK_EVENTS.len(), 5);

    // deferredFailure: "" is allowed
    let mut inp = JobInput {
        deferred_failure: Some(String::new()),
        ..Default::default()
    };
    assert!(xqueue_core::validation::validate_and_normalize_job_input(&mut inp).is_ok());
}

#[test]
fn group_batch_contiguous_tags_and_queue_rate_precheck() {
    let interner = SymbolInterner::new();
    let qid = interner.intern_queue("q");
    let g1 = interner.intern_group("g1");
    let t_gpu = interner.intern_tag("gpu");
    let mut slab = JobSlab::new();
    let mut sched = GroupScheduler::new();
    let mut glim = GroupLimiterManager::new();
    let now = 10_000;

    // 3 jobs in g1: [gpu, cpu, gpu] -> only 1 contiguous head matches `gpu`, so minSize=2 must NOT trigger!
    for (id, tag) in [("j1", "gpu"), ("j2", "cpu"), ("j3", "gpu")] {
        let rec = JobRecord::from_input(
            CompactJobId::from_str_smart(id),
            qid,
            JobInput {
                group_id: Some("g1".into()),
                tags: vec![tag.into()],
                timestamp: Some(now),
                ..Default::default()
            },
            now,
            &interner,
        );
        let k = slab.insert(rec);
        sched.push(k, g1, now, &mut slab);
    }
    let batch_opts = GroupPullOptions {
        batch: Some(GroupBatchPullOptions {
            min_size: 2,
            timeout_ms: 5_000,
        }),
        ..Default::default()
    };
    let mut expired = Vec::new();
    let out = sched.dequeue_next(now, 0, &[t_gpu], Some(&batch_opts), None, &mut glim, &mut slab, &mut expired);
    assert!(matches!(out, GroupDequeueOutcome::Empty { .. }));

    // Queue rate limit rejection must NOT burn group rate limit budget!
    glim.set_rate_limit(g1, 1, 60_000);
    let mut qrl = QueueRateLimiter::new(1, 60_000, None, now);
    assert!(qrl.try_acquire(1, now).is_ok()); // drain queue rate bucket
    let blocked = sched.dequeue_next_with_queue_rate(
        now,
        0,
        &[],
        None,
        None,
        &mut glim,
        Some(&mut qrl),
        &mut slab,
        &mut expired,
    );
    assert!(matches!(blocked, GroupDequeueOutcome::Empty { .. }));
    assert!(!glim.is_rate_limited(g1, now), "group rate budget must not be burned");
}

#[test]
fn relay_store_missing_node_replace_and_delete_retained_expiry() {
    let mut store = RelayStore::new();
    let now = 10_000;
    // Missing node read_inbox/ack returns empty / 0 instead of error
    assert_eq!(store.read_inbox("ns", "missing", 0, 10, now).unwrap().len(), 0);
    assert_eq!(store.ack("ns", "missing", 5, now).unwrap(), 0);

    // Re-registering node clears old subscriptions & resets seq/inbox
    store.register_node("ns", "n1", RelayNodeInfo::default(), 60_000, 10, now).unwrap();
    store.add_subscription("ns", "n1", "ep1", "orders.*", now).unwrap();
    store.publish("ns", "orders.new", "1".into(), 0, DEFAULT_RELAY_MAX_MESSAGE_SIZE, now + 1).unwrap();
    assert_eq!(store.read_inbox("ns", "n1", 0, 10, now + 2).unwrap().len(), 1);

    let re = store.register_node("ns", "n1", RelayNodeInfo::default(), 60_000, 10, now + 5).unwrap();
    assert_eq!(re.subscriptions, 0);
    assert_eq!(re.backlog, 0);
    // Publishing to old pattern delivers to 0 nodes (pattern_index cleaned!)
    let (pub_res, _) = store.publish("ns", "orders.new", "2".into(), 0, DEFAULT_RELAY_MAX_MESSAGE_SIZE, now + 6).unwrap();
    assert_eq!(pub_res.nodes, 0);

    // delete_retained returns false if already expired
    store.publish("ns", "cfg.a", "v".into(), 100, DEFAULT_RELAY_MAX_MESSAGE_SIZE, now).unwrap();
    assert!(!store.delete_retained("ns", "cfg.a", now + 200).unwrap());
    store.publish("ns", "cfg.b", "v".into(), 100, DEFAULT_RELAY_MAX_MESSAGE_SIZE, now).unwrap();
    assert!(store.delete_retained("ns", "cfg.b", now + 50).unwrap());
}
