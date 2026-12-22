use proptest::prelude::*;
use rmpv::Value;
use xqueue_core::codec::{
    decode_wire_value, encode_frame, encode_job_into, encode_js_safe_value,
    extract_fast_push_data_slice, parse_job_input_from_map, validate_msgpack_frame,
};
use xqueue_core::dedup::{
    DependencyCompletionTracker, LruMap, RemovedResultsRing, UniqueKeyManager,
};
use xqueue_core::dlq::{QueueDlq, build_dlq_entry};
use xqueue_core::limiter::QueueConcurrencyLimiter;
use xqueue_core::relay::{
    DEFAULT_RELAY_MAX_MESSAGE_SIZE, RelayNodeInfo, RelayStore, topic_matches_pattern,
    validate_relay_pattern, validate_relay_topic,
};
use xqueue_core::{
    BackoffConfig, FailureReason, JobFlags, JobInput, JobRecord, RelayErrorCode, SymbolInterner,
    calculate_backoff, generate_job_id, now_ms,
};

#[test]
fn relay_wildcards_retained_inbox_and_errors() {
    assert!(validate_relay_topic("orders.created").is_ok());
    assert_eq!(
        validate_relay_topic("orders.*").unwrap_err().code,
        RelayErrorCode::InvalidTopic
    );
    assert!(validate_relay_pattern("orders.*").is_ok());
    assert!(validate_relay_pattern("orders.>").is_ok());
    assert_eq!(
        validate_relay_pattern("orders.>.bad").unwrap_err().code,
        RelayErrorCode::InvalidPattern
    );
    assert!(topic_matches_pattern("a.b.c", "a.>"));
    assert!(topic_matches_pattern("a.b", "a.>"));
    assert!(!topic_matches_pattern("a", "a.>"));
    assert!(topic_matches_pattern("a.b.c", "a.*.c"));
    assert!(!topic_matches_pattern("a.b.d", "a.*.c"));

    let mut store = RelayStore::new();
    let now = 1_000_000i64;
    store
        .register_node("ns", "node-1", RelayNodeInfo::default(), 30_000, 2, now)
        .unwrap();
    // Retain a message before subscribe
    let (pub_res, _) = store
        .publish(
            "ns",
            "cfg.rate",
            "100".into(),
            60_000,
            DEFAULT_RELAY_MAX_MESSAGE_SIZE,
            now,
        )
        .unwrap();
    assert_eq!(pub_res.nodes, 0);

    // Exact subscribe receives retained message
    let ret = store
        .add_subscription("ns", "node-1", "ep-1", "cfg.rate", now)
        .unwrap();
    assert_eq!(ret.unwrap().data, "100");

    // Publish 3 messages with inboxMaxLength=2 -> oldest dropped
    for i in 1..=3 {
        store
            .publish(
                "ns",
                "cfg.rate",
                format!("v{i}"),
                0,
                DEFAULT_RELAY_MAX_MESSAGE_SIZE,
                now + i,
            )
            .unwrap();
    }
    let inbox = store.read_inbox("ns", "node-1", 0, 10, now + 5).unwrap();
    assert_eq!(inbox.len(), 2);
    assert_eq!(inbox[0].data, "v2");
    assert_eq!(inbox[1].data, "v3");
    let hb = store.heartbeat("ns", "node-1", 30_000, now + 5).unwrap();
    assert_eq!(hb.dropped, 1);
    assert_eq!(hb.backlog, 2);
}

#[test]
fn msgpack_security_js_safe_int64_and_ext0() {
    // Int outside i32 encodes as f64 (0xcb), never int64/uint64!
    let big = Value::from(9_999_999_999_999i64);
    let encoded = encode_js_safe_value(&big).unwrap();
    assert_eq!(encoded[0], 0xcb, "int > i32::MAX must encode as float64");

    // Ext 0x00 (JS undefined) decodes to Value::Nil
    let ext0 = [0xd4u8, 0x00, 0x00];
    assert_eq!(decode_wire_value(&ext0).unwrap(), Value::Nil);

    // Banned ext 0x62 rejected
    let bad_ext = [0xd4u8, 0x62, 0x00];
    assert!(validate_msgpack_frame(&bad_ext).is_err());

    // Reserved opcode 0xc1 rejected
    assert!(validate_msgpack_frame(&[0xc1]).is_err());

    // Trailing bytes rejected
    assert!(validate_msgpack_frame(&[0xc0, 0xc0]).is_err());

    // Depth > 128 rejected without stack overflow
    let deep = vec![0x91u8; 200]; // nested 1-elem arrays
    assert!(validate_msgpack_frame(&deep).is_err());

    // Fast raw data extraction & Job wire round-trip
    let cmd = Value::Map(vec![
        (Value::from("cmd"), Value::from("PUSH")),
        (Value::from("queue"), Value::from("emails")),
        (Value::from("name"), Value::from("welcome")),
        (
            Value::from("data"),
            Value::Map(vec![(Value::from("name"), Value::from("user-owned"))]),
        ),
        (Value::from("weight"), Value::from(5)),
    ]);
    let raw_cmd = encode_js_safe_value(&cmd).unwrap();
    let extracted = extract_fast_push_data_slice(&raw_cmd).unwrap();
    let map_entries = cmd.as_map().unwrap();
    let input = parse_job_input_from_map(map_entries, Some(extracted.data_slice), true).unwrap();
    assert_eq!(input.name, "welcome");
    assert_eq!(input.weight, 5);

    let interner = SymbolInterner::new();
    let rec = JobRecord::from_input(
        generate_job_id(),
        interner.intern_queue("emails"),
        input,
        now_ms(),
        &interner,
    );
    let view = rec.to_job_view(&interner);
    let mut wire_buf = Vec::new();
    encode_job_into(&mut wire_buf, &view, false).unwrap();
    let decoded = decode_wire_value(&wire_buf).unwrap();
    let dmap = decoded.as_map().unwrap();
    // Verify user-owned data.name is preserved untouched!
    let data_field = dmap
        .iter()
        .find(|(k, _)| k.as_str() == Some("data"))
        .unwrap()
        .1
        .as_map()
        .unwrap();
    assert_eq!(
        data_field
            .iter()
            .find(|(k, _)| k.as_str() == Some("name"))
            .unwrap()
            .1
            .as_str(),
        Some("user-owned")
    );
    assert!(encode_frame(&wire_buf).is_ok());
}

#[test]
fn backoff_jitter_and_dedup_dlq_structures() {
    // Jitter = 0 -> exact deterministic delay
    let cfg = BackoffConfig {
        kind: "fixed".into(),
        delay: 150.0,
        max_delay: Some(1000.0),
        jitter: Some(0.0),
    };
    assert_eq!(calculate_backoff(150.0, Some(&cfg), 2), 150);

    let mut lru = LruMap::new(2);
    lru.insert("a", 1);
    lru.insert("b", 2);
    assert_eq!(lru.get(&"a"), Some(&1)); // a is MRU
    let evicted = lru.insert("c", 3);
    assert_eq!(evicted, Some(("b", 2)));

    let mut ring = RemovedResultsRing::new(1000, 10);
    let id = generate_job_id();
    ring.record(id.clone(), Some(vec![0xc3].into_boxed_slice()), 100);
    assert_eq!(ring.get(&id, 500), Some(Some(vec![0xc3].into_boxed_slice())));
    assert!(ring.get(&id, 1100).is_none());

    let mut deps = DependencyCompletionTracker::new(2);
    let d1 = generate_job_id();
    let d2 = generate_job_id();
    let d3 = generate_job_id();
    deps.mark_completed(d1.clone(), true); // pinned!
    deps.mark_completed(d2.clone(), false);
    deps.mark_completed(d3.clone(), false);
    assert!(deps.contains(&d1), "pinned proof must survive FIFO cap");
    assert!(deps.contains(&d3));

    let mut uk = UniqueKeyManager::new();
    uk.register("k1", d1.clone(), Some(100), 500);
    assert!(uk.get_live("k1", 550).is_some());
    assert!(uk.get_live("k1", 600).is_none());

    let mut conc = QueueConcurrencyLimiter::new();
    conc.set_limit(1, Some(1.0), [], 100);
    assert!(conc.acquire(d1.clone(), 100));
    assert!(!conc.acquire(d2.clone(), 100));
    assert!(conc.acquire(d2.clone(), 1200)); // TTL expired!

    let interner = SymbolInterner::new();
    let rec = JobRecord::from_input(
        d1.clone(),
        interner.intern_queue("q"),
        JobInput::default(),
        100,
        &interner,
    );
    let mut dlq = QueueDlq::default();
    dlq.config.auto_retry = true;
    dlq.config.auto_retry_interval = 100;
    dlq.push(build_dlq_entry(
        rec.to_job_view(&interner),
        FailureReason::ExplicitFail,
        Some("boom".into()),
        100,
        vec![],
    ));
    assert_eq!(dlq.take_due_auto_retries(150).len(), 0);
    assert_eq!(dlq.take_due_auto_retries(200).len(), 1);
    assert_eq!(JobFlags::LIFO, 1);
}

proptest! {
    #[test]
    fn fuzz_msgpack_validator_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..256)) {
        let _ = validate_msgpack_frame(&bytes);
    }
}
