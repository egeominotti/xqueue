use proptest::prelude::*;
use xqueue_core::group::{GroupDequeueOutcome, GroupScheduler};
use xqueue_core::heap::{
    HeapSlotField, IndexedQuadHeap, IntrusiveTemporalList, cmp_ready_ungrouped,
};
use xqueue_core::limiter::{GroupLimiterManager, QueueRateLimiter};
use xqueue_core::{
    CompactJobId, GroupBatchPullOptions, GroupPullOptions, GroupRateLimit, JobInput, JobRecord,
    JobSlab, SymbolInterner, generate_job_id, now_ms,
};

#[test]
fn job_record_is_ultra_compact() {
    let sz = std::mem::size_of::<JobRecord>();
    assert!(
        sz <= 144,
        "JobRecord grew unexpectedly large: {sz} bytes (target <= 144B)"
    );
    assert_eq!(std::mem::size_of::<CompactJobId>(), 24);
    assert_eq!(std::mem::size_of::<xqueue_core::SlotKey>(), 8);
}

#[test]
fn uuidv7_is_strictly_monotonic_and_inline() {
    let mut prev = generate_job_id();
    assert!(prev.is_uuid());
    for _ in 0..5_000 {
        let next = generate_job_id();
        assert!(next.is_uuid());
        assert!(next > prev, "UUIDv7 not monotonic: {prev} vs {next}");
        let s = next.to_string_owned();
        let parsed = CompactJobId::from_str_smart(&s);
        assert!(parsed.is_uuid());
        assert_eq!(parsed, next);
        prev = next;
    }
}

#[test]
fn indexed_quad_heap_priority_lifo_and_zero_tombstone_remove() {
    let interner = SymbolInterner::new();
    let qid = interner.intern_queue("jobs");
    let mut slab = JobSlab::new();
    let mut heap = IndexedQuadHeap::new();
    let now = 1_700_000_000_000i64;

    let make = |prio: f64, lifo: bool, id: &str, run_at: i64| {
        let inp = JobInput {
            priority: prio,
            lifo,
            timestamp: Some(run_at),
            ..Default::default()
        };
        JobRecord::from_input(CompactJobId::from_str_smart(id), qid, inp, now, &interner)
    };

    let k_low = slab.insert(make(1.0, false, "a", now));
    let k_mid1 = slab.insert(make(5.0, false, "b", now + 10));
    let k_mid2 = slab.insert(make(5.0, false, "c", now + 5));
    let k_lifo1 = slab.insert(make(5.0, true, "d", now + 100));
    let k_lifo2 = slab.insert(make(5.0, true, "e", now + 1));
    let k_high = slab.insert(make(10.0, false, "f", now));

    for k in [k_low, k_mid1, k_mid2, k_lifo1, k_lifo2, k_high] {
        heap.push(k, &mut slab, HeapSlotField::Primary, cmp_ready_ungrouped);
    }

    // Remove k_high mid-heap in O(log n)
    assert!(heap.remove_key(
        k_high,
        &mut slab,
        HeapSlotField::Primary,
        cmp_ready_ungrouped
    ));
    assert_eq!(heap.len(), 5);

    // Expected order:
    // 1. prio 5, lifo=true, id DESC -> "e" then "d" (ignores runAt!)
    // 2. prio 5, lifo=false, runAt ASC -> "c" (now+5) then "b" (now+10)
    // 3. prio 1 -> "a"
    let mut popped = Vec::new();
    while let Some(k) = heap.pop(&mut slab, HeapSlotField::Primary, cmp_ready_ungrouped) {
        popped.push(slab.get(k).unwrap().id.to_string_owned());
    }
    assert_eq!(popped, vec!["e", "d", "c", "b", "a"]);
}

#[test]
fn intrusive_temporal_list_unlink_and_order() {
    let interner = SymbolInterner::new();
    let qid = interner.intern_queue("q");
    let mut slab = JobSlab::new();
    let mut list = IntrusiveTemporalList::new();
    let now = now_ms();

    let mut keys = Vec::new();
    for i in 0..10 {
        let inp = JobInput {
            name: format!("j{i}"),
            ..Default::default()
        };
        let k = slab.insert(JobRecord::from_input(
            CompactJobId::from_str_smart(&format!("id-{i}")),
            qid,
            inp,
            now,
            &interner,
        ));
        list.push_back(k.index, &mut slab);
        keys.push(k);
    }
    list.remove(keys[0].index, &mut slab);
    list.remove(keys[5].index, &mut slab);
    list.remove(keys[9].index, &mut slab);
    assert_eq!(list.len(), 7);

    let asc: Vec<String> = list
        .collect_slots(&slab, true)
        .into_iter()
        .map(|k| slab.get(k).unwrap().id.to_string_owned())
        .collect();
    assert_eq!(
        asc,
        vec!["id-1", "id-2", "id-3", "id-4", "id-6", "id-7", "id-8"]
    );
    let desc: Vec<String> = list
        .collect_slots(&slab, false)
        .into_iter()
        .map(|k| slab.get(k).unwrap().id.to_string_owned())
        .collect();
    assert_eq!(
        desc,
        vec!["id-8", "id-7", "id-6", "id-4", "id-3", "id-2", "id-1"]
    );
}

#[test]
fn weighted_tpm_oversize_admission_never_deadlocks() {
    let mut rl = QueueRateLimiter::new(1000, 60_000, None, 0);
    // Normal job weight 600 succeeds
    assert!(rl.try_acquire(600, 0).is_ok());
    // Second 600 fails because only 400 tokens left
    assert!(rl.try_acquire(600, 0).is_err());

    // Oversize job weight 2500 (> 1000 cap) rejected when bucket not full
    assert!(rl.try_acquire(2500, 30_000).is_err());
    // Once bucket fully refills at t=60_000, oversize job admits solo and drains to 0!
    assert!(rl.try_acquire(2500, 60_000).is_ok());
    assert!(rl.try_acquire(1, 60_000).is_err());

    // Group fixed-window oversize rule
    let mut gl = GroupLimiterManager::new();
    let interner = SymbolInterner::new();
    let g = interner.intern_group("tenant-a");
    let lim = GroupRateLimit {
        max: 100,
        duration: 1000,
    };
    assert!(gl.try_acquire_rate(g, 50, Some(&lim), 0).is_ok());
    assert!(gl.try_acquire_rate(g, 200, Some(&lim), 100).is_err()); // window non-empty
    assert!(gl.try_acquire_rate(g, 200, Some(&lim), 1000).is_ok()); // new empty window admits solo
    assert!(gl.try_acquire_rate(g, 1, Some(&lim), 1000).is_err()); // drained for rest of window
}

#[test]
fn group_scheduler_round_robin_ascending_prio_and_nonblocking_batch() {
    let interner = SymbolInterner::new();
    let qid = interner.intern_queue("q");
    let g_a = interner.intern_group("group-a");
    let g_b = interner.intern_group("group-b");
    let mut slab = JobSlab::new();
    let mut sched = GroupScheduler::new();
    let mut limiters = GroupLimiterManager::new();
    let now = 10_000i64;

    let push_g = |slab: &mut JobSlab,
                  sched: &mut GroupScheduler,
                  id: &str,
                  gid: &str,
                  prio: f64,
                  ts: i64| {
        let inp = JobInput {
            group_id: Some(gid.to_string()),
            priority: prio,
            timestamp: Some(ts),
            ..Default::default()
        };
        let rec = JobRecord::from_input(CompactJobId::from_str_smart(id), qid, inp, now, &interner);
        let key = slab.insert(rec);
        sched.push(key, interner.intern_group(gid), now, slab);
        key
    };

    // Group A has only 1 job (below minSize=2, young), Group B has 2 jobs with prio 5 and prio 1
    push_g(&mut slab, &mut sched, "a1", "group-a", 0.0, now);
    push_g(&mut slab, &mut sched, "b-low", "group-b", 5.0, now);
    push_g(&mut slab, &mut sched, "b-high", "group-b", 1.0, now);

    let batch_opts = GroupPullOptions {
        batch: Some(GroupBatchPullOptions {
            min_size: 2,
            timeout_ms: 5000,
        }),
        ..Default::default()
    };

    // Non-blocking batch skips group-a (only 1 ready < 2, timeout not hit) and claims group-b's prio=1 first!
    let mut expired = Vec::new();
    match sched.dequeue_next(
        now,
        0,
        &[],
        Some(&batch_opts),
        None,
        &mut limiters,
        &mut slab,
        &mut expired,
    ) {
        GroupDequeueOutcome::Claimed(k, g) => {
            assert_eq!(g, g_b);
            assert_eq!(slab.get(k).unwrap().id.to_string_owned(), "b-high");
        }
        GroupDequeueOutcome::Empty { .. } => panic!("expected group-b claim"),
    }

    // After timeout (now + 5000), group-a becomes eligible!
    match sched.dequeue_next(
        now + 5000,
        0,
        &[],
        Some(&batch_opts),
        None,
        &mut limiters,
        &mut slab,
        &mut expired,
    ) {
        GroupDequeueOutcome::Claimed(k, g) => {
            assert_eq!(g, g_a);
            assert_eq!(slab.get(k).unwrap().id.to_string_owned(), "a1");
        }
        GroupDequeueOutcome::Empty { .. } => panic!("expected group-a claim after batch timeout"),
    }
}

proptest! {
    #[test]
    fn prop_indexed_heap_matches_sorted_order(
        priorities in prop::collection::vec(-100i32..100i32, 1..64)
    ) {
        let interner = SymbolInterner::new();
        let qid = interner.intern_queue("q");
        let mut slab = JobSlab::new();
        let mut heap = IndexedQuadHeap::new();
        let now = 1_000_000i64;
        let mut expected = Vec::new();
        for (i, p) in priorities.into_iter().enumerate() {
            let inp = JobInput {
                priority: p as f64,
                timestamp: Some(now + i as i64),
                ..Default::default()
            };
            let id = CompactJobId::from_str_smart(&format!("j-{i:04}"));
            let rec = JobRecord::from_input(id, qid, inp, now, &interner);
            let k = slab.insert(rec);
            heap.push(k, &mut slab, HeapSlotField::Primary, cmp_ready_ungrouped);
            expected.push(p);
        }
        expected.sort_by(|a, b| b.cmp(a));
        let mut got = Vec::new();
        while let Some(k) = heap.pop(&mut slab, HeapSlotField::Primary, cmp_ready_ungrouped) {
            got.push(slab.get(k).unwrap().priority as i32);
        }
        prop_assert_eq!(got, expected);
    }
}
