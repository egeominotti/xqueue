//! Wave A regression & invariant tests: exact 144-byte `JobRecord` inline lifecycle,
//! zero-`Box<JobExtras>` `PULL -> ACK` bit-for-bit MsgPack parity, `CompactJobId::eq_str`,
//! and adaptive O(1) FIFO `ReadyQueue` lazy promotion & auto-revert.

use std::borrow::Cow;
use xqueue_core::codec::{encode_job_into, encode_job_record_into, json_to_msgpack_bytes};
use xqueue_core::heap::{HeapSlotField, ReadyQueue, cmp_ready_ungrouped};
use xqueue_core::id::{CompactJobId, SymbolInterner};
use xqueue_core::slab::{JobRecord, JobSlab};
use xqueue_core::types::{JobTimelineEntry, PlainJobInput};

fn mk_plain(
    id: &str,
    priority: f64,
    run_at: i64,
    lifo: bool,
    interner: &SymbolInterner,
) -> JobRecord {
    let qid = interner.intern_queue("q");
    let mut rec = JobRecord::from_plain(
        CompactJobId::from_str_smart(id),
        qid,
        PlainJobInput {
            name: "work".into(),
            data_msgpack: json_to_msgpack_bytes(&serde_json::json!({"ok": 1}))
                .unwrap()
                .into(),
            priority,
            delay: 0,
            max_attempts: 3,
            timeout: None,
            lifo,
            durable: false,
            weight: 1,
        },
        run_at,
        interner,
    );
    rec.run_at = run_at;
    rec
}

#[test]
fn job_record_size_and_zero_extras_lifecycle_parity() {
    assert_eq!(std::mem::size_of::<JobRecord>(), 144);
    let interner = SymbolInterner::new();
    let wsym = interner.intern_name("worker-fast").0;
    let mut rec = mk_plain(
        "0196a1b2-c3d4-7e5f-8000-000000000001",
        0.0,
        1_700_000_000_000,
        false,
        &interner,
    );
    assert!(rec.extras.is_none());

    // Pull stays 100% inline (zero Box<JobExtras>!) and encodes bit-for-bit identically.
    rec.mark_pulled_inline(1_700_000_000_050, Some(wsym), &interner);
    assert!(rec.extras.is_none());
    assert_eq!(rec.started_at(), Some(1_700_000_000_050));
    assert_eq!(rec.attempts_started_u32(), 1);
    let mut a = Vec::new();
    let mut b = Vec::new();
    encode_job_record_into(&mut a, &rec, "q", &interner).unwrap();
    encode_job_into(&mut b, &rec.to_job_view(&interner), false).unwrap();
    assert_eq!(a, b);
    assert_eq!(rec.to_job_view(&interner).timeline.len(), 1);

    // Mid-flight progress message allocates extras without losing inline active timeline.
    rec.extras_mut().progress_message = Some("halfway".into());
    rec.extras_mut().checkpoint_result_msgpack = Some(vec![0x01].into_boxed_slice());
    assert!(rec.uses_inline_timeline());
    assert_eq!(rec.to_job_view(&interner).timeline.len(), 1);

    // Complete clears checkpoint and appends completed inline entry bit-for-bit.
    rec.mark_completed_inline(1_700_000_000_120, &interner);
    assert!(rec.extras.as_deref().unwrap().checkpoint_result_msgpack.is_none());
    a.clear();
    b.clear();
    encode_job_record_into(&mut a, &rec, "q", &interner).unwrap();
    encode_job_into(&mut b, &rec.to_job_view(&interner), false).unwrap();
    assert_eq!(a, b);
    let view = rec.to_job_view(&interner);
    assert_eq!(view.timeline.len(), 2);
    assert_eq!(view.timeline[0].state, "active");
    assert_eq!(view.timeline[1].state, "completed");
    assert_eq!(view.processed_by.as_deref(), Some("worker-fast"));

    // Plain pull -> complete with zero mid-flight extras never allocates Box<JobExtras>.
    let mut pure = mk_plain(
        "0196a1b2-c3d4-7e5f-8000-000000000002",
        0.0,
        1_700_000_000_000,
        false,
        &interner,
    );
    pure.mark_pulled_inline(1_700_000_000_010, Some(wsym), &interner);
    pure.mark_completed_inline(1_700_000_000_020, &interner);
    assert!(pure.extras.is_none());
    assert_eq!(pure.to_job_view(&interner).timeline.len(), 2);

    // Materializing explicit timeline preserves prior inline entries across retries.
    let mut retried = mk_plain(
        "0196a1b2-c3d4-7e5f-8000-000000000003",
        0.0,
        1_700_000_000_000,
        false,
        &interner,
    );
    retried.mark_pulled_inline(1_700_000_000_010, Some(wsym), &interner);
    retried.materialize_timeline(&interner);
    retried.push_timeline(JobTimelineEntry {
        state: Cow::Borrowed("failed"),
        timestamp: 1_700_000_000_030,
        attempt: Some(1),
        worker: Some("worker-fast".into()),
        error: Some("boom".into()),
    });
    retried.attempts = 1;
    retried.mark_pulled_inline(1_700_000_000_100, Some(wsym), &interner);
    let rview = retried.to_job_view(&interner);
    assert_eq!(rview.timeline.len(), 3);
    assert_eq!(rview.timeline[0].state, "active");
    assert_eq!(rview.timeline[1].state, "failed");
    assert_eq!(rview.timeline[2].state, "active");
    assert_eq!(rview.timeline[2].attempt, Some(2));
}

#[test]
fn compact_job_id_eq_str_and_uuid_hex() {
    let raw = "0196a1b2-c3d4-7e5f-8000-00000000abcd";
    let id = CompactJobId::from_str_smart(raw);
    assert!(id.eq_str(raw));
    assert!(!id.eq_str("0196a1b2-c3d4-7e5f-8000-00000000abce"));
    assert!(!id.eq_str("0196A1B2-C3D4-7E5F-8000-00000000ABCD"));
    assert_eq!(id.to_string_owned(), raw);

    let custom = CompactJobId::from_str_smart("custom-inline-key-1");
    assert!(custom.eq_str("custom-inline-key-1"));
    assert!(!custom.eq_str("custom-inline-key-2"));
}

#[test]
fn ready_queue_fifo_promotion_remove_fix_and_revert() {
    let interner = SymbolInterner::new();
    let mut slab = JobSlab::new();
    let mut rq = ReadyQueue::new();

    // Pure FIFO monotonic pushes stay in O(1) deque and drain in exact order.
    let k1 = slab.insert(mk_plain("0196a1b2-c3d4-7e5f-8000-000000000001", 0.0, 100, false, &interner));
    let k2 = slab.insert(mk_plain("0196a1b2-c3d4-7e5f-8000-000000000002", 0.0, 101, false, &interner));
    let k3 = slab.insert(mk_plain("0196a1b2-c3d4-7e5f-8000-000000000003", 0.0, 102, false, &interner));
    for k in [k1, k2, k3] {
        rq.push(k, &mut slab, HeapSlotField::Primary, cmp_ready_ungrouped);
    }
    // Mid-queue remove promotes transparently and removes exact key.
    assert!(rq.remove_key(k2, &mut slab, HeapSlotField::Primary, cmp_ready_ungrouped));
    assert!(!rq.remove_key(k2, &mut slab, HeapSlotField::Primary, cmp_ready_ungrouped));
    assert_eq!(rq.pop(&mut slab, HeapSlotField::Primary, cmp_ready_ungrouped), Some(k1));
    assert_eq!(rq.pop(&mut slab, HeapSlotField::Primary, cmp_ready_ungrouped), Some(k3));
    assert!(rq.is_empty());

    // After draining empty, it reverts to FIFO, then promotes again on high priority / LIFO.
    let a = slab.insert(mk_plain("0196a1b2-c3d4-7e5f-8000-000000000010", 0.0, 200, false, &interner));
    let b = slab.insert(mk_plain("0196a1b2-c3d4-7e5f-8000-000000000011", 0.0, 201, false, &interner));
    let hi = slab.insert(mk_plain("0196a1b2-c3d4-7e5f-8000-000000000012", 10.0, 202, false, &interner));
    for k in [a, b, hi] {
        rq.push(k, &mut slab, HeapSlotField::Primary, cmp_ready_ungrouped);
    }
    slab.get_mut(b).unwrap().priority = 20.0;
    rq.fix_key(b, &mut slab, HeapSlotField::Primary, cmp_ready_ungrouped);
    assert_eq!(rq.pop(&mut slab, HeapSlotField::Primary, cmp_ready_ungrouped), Some(b));
    assert_eq!(rq.pop(&mut slab, HeapSlotField::Primary, cmp_ready_ungrouped), Some(hi));
    assert_eq!(rq.pop(&mut slab, HeapSlotField::Primary, cmp_ready_ungrouped), Some(a));
}

#[test]
fn encode_job_record_hints_and_rich_parity() {
    use xqueue_core::codec::{
        encode_job_record_with_hints_into, encode_js_safe_value, json_to_rmpv,
    };
    use xqueue_core::types::{BackoffConfig, JobInput, JobTelemetry};

    let interner = SymbolInterner::new();
    let qid = interner.intern_queue("emails");
    let rich_id = CompactJobId::from_str_smart("0196a1b2-c3d4-7e5f-8000-000000000099");
    let mut rich = JobRecord::from_input(
        rich_id,
        qid,
        JobInput {
            name: "rich".to_string(),
            data_msgpack: json_to_msgpack_bytes(&serde_json::json!({"k": [1, "x", null, true]}))
                .unwrap(),
            group_id: Some("tenant-7".to_string()),
            tags: vec!["gpu".to_string(), "eu".to_string()],
            backoff_config: Some(BackoffConfig {
                kind: "exponential".to_string(),
                delay: 250.0,
                max_delay: Some(5000.0),
                jitter: Some(0.1),
            }),
            telemetry: Some(JobTelemetry {
                metadata: Some("trace-1".to_string()),
                omit_context: Some(false),
            }),
            weight: 3,
            ..JobInput::default()
        },
        1_700_000_000_500,
        &interner,
    );
    let wsym = interner.intern_name("w-1").0;
    rich.mark_pulled_inline(1_700_000_000_600, Some(wsym), &interner);

    let mut a = Vec::new();
    let mut b = Vec::new();
    encode_job_record_with_hints_into(
        &mut a,
        &rich,
        "emails",
        &interner,
        Some((rich.name, "rich")),
        Some((wsym, "w-1")),
    )
    .unwrap();
    encode_job_into(&mut b, &rich.to_job_view(&interner), false).unwrap();
    assert_eq!(a, b);

    let sample = serde_json::json!({
        "small": 42, "neg": -7, "bigTs": 1766500000000i64, "flt": 3.25,
        "arr": [null, true, false, "hi", {"nested": 9007199254740991i64}]
    });
    assert_eq!(
        json_to_msgpack_bytes(&sample).unwrap().as_ref(),
        encode_js_safe_value(&json_to_rmpv(&sample)).unwrap().as_slice()
    );
}

#[test]
fn fast_frame_rejects_cross_command_fields_such_as_push_tags() {
    use xqueue_core::codec::{FastFrame, try_scan_fast_frame};

    // Single PUSH carrying `tags` MUST fall back to full dispatch so tags are preserved!
    let push_with_tags = json_to_msgpack_bytes(&serde_json::json!({
        "cmd": "PUSH",
        "queue": "e2e-tags",
        "name": "gpu",
        "data": { "x": 1 },
        "tags": ["gpu:h100", "region:eu"]
    }))
    .unwrap();
    assert!(matches!(try_scan_fast_frame(&push_with_tags), FastFrame::Fallback));

    // Plain PUSH without tags still takes the zero-AST fast path.
    let plain_push = json_to_msgpack_bytes(&serde_json::json!({
        "cmd": "PUSH",
        "queue": "e2e-plain",
        "name": "job",
        "data": { "x": 1 }
    }))
    .unwrap();
    assert!(matches!(try_scan_fast_frame(&plain_push), FastFrame::PlainPush { .. }));

    // PULLB carrying `tags` takes FastPullBatch with exact tag slices.
    let pullb_tags = json_to_msgpack_bytes(&serde_json::json!({
        "cmd": "PULLB",
        "queue": "e2e-tags",
        "count": 4,
        "owner": "w1",
        "tags": ["gpu:h100"]
    }))
    .unwrap();
    match try_scan_fast_frame(&pullb_tags) {
        FastFrame::FastPullBatch { tags, .. } => assert_eq!(tags, vec!["gpu:h100"]),
        _ => panic!("expected FastPullBatch with tags"),
    }
}

#[test]
fn fast_frame_ackb_with_results_distinguishes_null_and_ext0() {
    use xqueue_core::codec::{FastFrame, try_scan_fast_frame};
    let mut frame = Vec::new();
    let _ = (rmp::encode::write_map_len(&mut frame, 4), rmp::encode::write_str(&mut frame, "cmd"), rmp::encode::write_str(&mut frame, "ACKB"));
    let _ = (rmp::encode::write_str(&mut frame, "ids"), rmp::encode::write_array_len(&mut frame, 3));
    for id in ["j1", "j2", "j3"] { let _ = rmp::encode::write_str(&mut frame, id); }
    let _ = (rmp::encode::write_str(&mut frame, "tokens"), rmp::encode::write_array_len(&mut frame, 3));
    for t in ["t1", "t2", "t3"] { let _ = rmp::encode::write_str(&mut frame, t); }
    let _ = (rmp::encode::write_str(&mut frame, "results"), rmp::encode::write_array_len(&mut frame, 3));
    frame.extend_from_slice(&json_to_msgpack_bytes(&serde_json::json!({"ok": true})).unwrap());
    frame.extend_from_slice(&[0xc0, 0xd4, 0x00, 0x00]); // null -> Some(&[0xc0]), ext0 -> None
    match try_scan_fast_frame(&frame) {
        FastFrame::PlainAckBatch { ids, results: Some(res), .. } => {
            assert_eq!(ids.len(), 3);
            assert!(res[0].is_some() && res[1] == Some(&[0xc0][..]) && res[2].is_none());
        }
        _ => panic!("expected PlainAckBatch with results"),
    }
}
