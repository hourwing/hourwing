// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::l1_part::cold::ColdObjectStats;

const RAW_CAP: usize = 128;

struct ArchivedOriginal {
    meta: SingleScopePartMeta,
    key: ArchivedPart,
    bytes: Vec<u8>,
}

struct PageDelta {
    gets: usize,
    get_bytes: usize,
    recovery_attempts: u64,
    recovery_successes: u64,
    recovery_receipts: u64,
    verified_bytes: u64,
}

fn reopen(f: Fixture) -> Fixture {
    let Fixture {
        pool,
        store,
        objects,
    } = f;
    drop(pool);
    let pool = Pool::open(
        RealFs::default(),
        store.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    Fixture {
        pool: Mutex::new(pool),
        store,
        objects,
    }
}

fn record_original(f: &Fixture, meta: SingleScopePartMeta, key: ArchivedPart) -> ArchivedOriginal {
    let bytes = fs::read(f.store.path().join(l1_part_filename(meta.part_id))).unwrap();
    key.verify(&bytes).unwrap();
    assert_eq!(
        fs::read(f.objects.path().join(key.object_name())).unwrap(),
        bytes
    );
    ArchivedOriginal { meta, key, bytes }
}

fn archive_direct(f: &Fixture, metas: &[SingleScopePartMeta]) -> Vec<ArchivedOriginal> {
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    metas
        .iter()
        .map(|meta| {
            let key = tier
                .try_archive(f.store.path(), meta.clone())
                .unwrap()
                .recv_timeout(TIMEOUT)
                .unwrap()
                .unwrap();
            record_original(f, meta.clone(), key)
        })
        .collect()
}

fn receipt(item: &ArchiveCompletion) -> &ArchivedPart {
    match &item.outcome {
        ArchiveOutcome::Archived(key) => key,
        other => panic!("expected verified receipt, got {other:?}"),
    }
}

fn traffic(calls: &Calls) -> ArchiveBudget {
    ArchiveBudget {
        parts: calls.gets.load(Ordering::SeqCst),
        bytes: calls.get_bytes.load(Ordering::SeqCst),
    }
}

fn measure_get<T, S: PartObjects>(
    tier: &ColdTier<Counted<S>>,
    calls: &Calls,
    call: impl FnOnce() -> T,
) -> (T, PageDelta) {
    let before_puts = calls.puts.load(Ordering::SeqCst);
    let before_traffic = traffic(calls);
    let before_stats = tier.object_stats().unwrap();
    let out = call();
    let after_traffic = traffic(calls);
    let after_stats = tier.object_stats().unwrap();
    assert_eq!(calls.puts.load(Ordering::SeqCst), before_puts);
    assert_eq!(after_stats.archive_receipts, before_stats.archive_receipts);
    assert_eq!(after_stats.archive_puts, before_stats.archive_puts);
    assert_eq!(
        after_stats.put_request_bytes,
        before_stats.put_request_bytes
    );
    assert_eq!(
        after_stats.acknowledged_put_bytes,
        before_stats.acknowledged_put_bytes
    );
    assert_eq!(after_stats.archive_gets, before_stats.archive_gets);
    assert_eq!(
        after_stats.archive_verified_bytes,
        before_stats.archive_verified_bytes
    );
    assert_eq!(
        after_stats.recovery_gets.io_failures,
        before_stats.recovery_gets.io_failures
    );
    assert_eq!(
        after_stats.recovery_gets.verify_failures,
        before_stats.recovery_gets.verify_failures
    );
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    let delta = PageDelta {
        gets: after_traffic.parts - before_traffic.parts,
        get_bytes: after_traffic.bytes - before_traffic.bytes,
        recovery_attempts: after_stats.recovery_gets.attempts - before_stats.recovery_gets.attempts,
        recovery_successes: after_stats.recovery_gets.successes
            - before_stats.recovery_gets.successes,
        recovery_receipts: after_stats.recovery_receipts - before_stats.recovery_receipts,
        verified_bytes: after_stats.recovery_verified_bytes - before_stats.recovery_verified_bytes,
    };
    (out, delta)
}

fn assert_delta(delta: &PageDelta, gets: usize, bytes: usize) {
    assert_eq!(delta.gets, gets);
    assert_eq!(delta.get_bytes, bytes);
    assert_eq!(delta.recovery_attempts, gets as u64);
    assert_eq!(delta.recovery_successes, gets as u64);
    assert_eq!(delta.recovery_receipts, gets as u64);
    assert_eq!(delta.verified_bytes, bytes as u64);
}

fn check_recovered_items(f: &Fixture, items: &[ArchiveCompletion], expected: &[ArchivedOriginal]) {
    assert_eq!(items.len(), expected.len());
    for (item, orig) in items.iter().zip(expected) {
        assert_eq!(item.meta, orig.meta);
        let key = receipt(item);
        assert_eq!(key, &orig.key);
        let source = fs::read(f.store.path().join(l1_part_filename(item.meta.part_id))).unwrap();
        assert_eq!(source, orig.bytes);
        key.verify(&source).unwrap();
        assert_eq!(
            fs::read(f.objects.path().join(key.object_name())).unwrap(),
            source
        );
    }
}

fn check_originals_intact(f: &Fixture, originals: &[&ArchivedOriginal]) {
    for orig in originals {
        let local = fs::read(f.store.path().join(l1_part_filename(orig.meta.part_id))).unwrap();
        assert_eq!(local, orig.bytes);
        let object = fs::read(f.objects.path().join(orig.key.object_name())).unwrap();
        assert_eq!(object, orig.bytes);
    }
}

fn page_at(d: &mut Session<'_, impl PartObjects>, route: Route, through_ms: i64, more: bool) {
    let step = d.try_schedule(through_ms);
    assert_eq!((step.tablet_id, step.scope_id), route);
    assert_eq!(step.deferred, 0);
    let round = step.result.unwrap();
    assert_eq!(round.queued, ArchiveBudget::default());
    assert_eq!((round.too_large, round.failed), (0, 0));
    assert!(!round.busy && round.more == more, "{round:?}");
}

#[test]
fn reopen_129_part_route_recheck_page_crosses_128_cap_and_rescans_without_io() {
    let f = Fixture::new();
    let parts_a: Vec<_> = (10..=138).map(|ts| f.seal(A, ts, false)).collect();
    assert_eq!(parts_a.len(), RAW_CAP + 1);
    assert!(parts_a.windows(2).all(|w| w[0].part_id < w[1].part_id));
    let part_b = f.seal(B, 10, false);
    let part_other = f.seal(OTHER, 5, false);

    let (expected_a, expected_b) = {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let share_a = ArchiveBudget {
            parts: RAW_CAP + 1,
            ..TWO
        };
        let mut d = session(&f, &tier, [A, B], ONE, [share_a, TWO]);
        let mut archived_a = Vec::with_capacity(parts_a.len());
        f.enqueue(&mut d, &parts_a[0]);
        let first_key = complete(&mut d, &parts_a[0]);
        archived_a.push(record_original(&f, parts_a[0].clone(), first_key));
        f.enqueue(&mut d, &part_b);
        let b_key = complete(&mut d, &part_b);
        let archived_b = record_original(&f, part_b.clone(), b_key);
        for meta in &parts_a[1..] {
            f.enqueue(&mut d, meta);
            let key = complete(&mut d, meta);
            archived_a.push(record_original(&f, meta.clone(), key));
            page(&mut d, B, false);
        }
        calls.check(130, 130);
        (archived_a, archived_b)
    };
    let expected_other = archive_direct(&f, &[part_other]).pop().unwrap();
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 131);

    // Drop pool, tier and driver; reopen from disk with no saved IDs or keys.
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let share_a = ArchiveBudget {
        parts: RAW_CAP + 1,
        ..TWO
    };
    let mut d = session(&f, &tier, [A, B], ONE, [share_a, TWO]);
    let base = d.record_usage();
    assert_eq!(base.parts, 0);
    assert_eq!(
        base.bytes,
        slot_bytes(&f, &tier, RAW_CAP + 1) + slot_bytes(&f, &tier, 2)
    );
    assert_eq!(d.recorded_parts(), 0);
    assert_eq!(tier.object_stats().unwrap(), ColdObjectStats::default());
    calls.check(0, 0);

    // Caller supplies a page row limit above 128; raw catalog scanning still clamps to 128.
    let over_cap = ArchiveBudget {
        parts: 200,
        bytes: LIMIT,
    };
    let first_128_bytes: usize = expected_a[..RAW_CAP].iter().map(|o| o.bytes.len()).sum();
    assert!(first_128_bytes <= LIMIT);

    let (p1, d1) = measure_get(&tier, &calls, || {
        d.recheck_page(A.0, A.1, 138, over_cap, None).unwrap()
    });
    assert_eq!(p1.examined, RAW_CAP);
    assert_eq!(p1.charged_bytes, first_128_bytes);
    assert_delta(&d1, RAW_CAP, first_128_bytes);
    check_recovered_items(&f, &p1.items, &expected_a[..RAW_CAP]);
    let cursor = p1
        .next
        .unwrap()
        .expect("page 1 must continue to the 129th catalog row");
    assert_eq!(d.recorded_parts(), RAW_CAP);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());

    let last_bytes = expected_a[RAW_CAP].bytes.len();
    let (p2, d2) = measure_get(&tier, &calls, || {
        d.recheck_page(A.0, A.1, 138, over_cap, Some(&cursor))
            .unwrap()
    });
    assert_eq!(p2.examined, 1);
    assert_eq!(p2.charged_bytes, last_bytes);
    assert_delta(&d2, 1, last_bytes);
    check_recovered_items(&f, &p2.items, &expected_a[RAW_CAP..]);
    assert!(p2.next.unwrap().is_none());
    assert_eq!(d.recorded_parts(), RAW_CAP + 1);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());

    // Route B examines both raw rows on TabletId(2) and recovers only B, never OTHER or A.
    let (pb, db) = measure_get(&tier, &calls, || {
        d.recheck_page(B.0, B.1, 138, over_cap, None).unwrap()
    });
    assert_eq!(pb.examined, 2);
    assert_eq!(pb.charged_bytes, expected_b.bytes.len());
    assert_delta(&db, 1, expected_b.bytes.len());
    check_recovered_items(&f, &pb.items, std::slice::from_ref(&expected_b));
    assert!(pb.next.unwrap().is_none());
    assert_eq!(d.recorded_parts(), 130);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());

    let recovered_weak: usize = p1
        .items
        .iter()
        .chain(&p2.items)
        .chain(&pb.items)
        .map(|item| weak_bytes(&item.meta))
        .sum();
    let full = d.record_usage();
    assert_eq!(full.parts, 130);
    assert_eq!(full.bytes, base.bytes + recovered_weak);

    // Two ordinary rescan passes across all routes perform zero PUT and zero GET.
    let recovered_stats = tier.object_stats().unwrap();
    calls.check(0, 130);
    for _ in 0..2 {
        for more in [true, false] {
            page(&mut d, A, more);
            page(&mut d, B, false);
        }
    }
    assert_eq!(tier.object_stats().unwrap(), recovered_stats);
    assert_eq!(d.recorded_parts(), 130);
    assert_eq!(d.record_usage(), full);
    calls.check(0, 130);

    let all: Vec<&ArchivedOriginal> = expected_a
        .iter()
        .chain([&expected_b, &expected_other])
        .collect();
    check_originals_intact(&f, &all);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 131);
}

#[test]
fn filtered_empty_page_still_paginates_to_129th_row_without_cross_route_reads() {
    const CUTOFF: i64 = 138;
    let f = Fixture::new();

    // Fill the first 128 raw rows on TabletId(1) with rows filtered out for route A at CUTOFF:
    // 64 rows from sibling scope C (same tablet) and 64 newer-window rows from route A.
    let c_metas: Vec<_> = (10..=73).map(|ts| f.seal(C, ts, false)).collect();
    let a_newer_metas: Vec<_> = (201..=264).map(|ts| f.seal(A, ts, false)).collect();
    // Raw catalog row #129 on TabletId(1): the only eligible row for route A at CUTOFF.
    let a_target_meta = f.seal(A, 100, false);
    // TabletId(2): registered route B (same scope as A) and unregistered OTHER (same scope as C).
    let b_meta = f.seal(B, 100, false);
    let other_meta = f.seal(OTHER, 100, false);

    assert_eq!(c_metas.len() + a_newer_metas.len(), RAW_CAP);
    let expected_c = archive_direct(&f, &c_metas);
    let expected_a_newer = archive_direct(&f, &a_newer_metas);
    let expected_a_target = archive_direct(&f, &[a_target_meta]).pop().unwrap();
    let expected_b = archive_direct(&f, &[b_meta]).pop().unwrap();
    let expected_other = archive_direct(&f, &[other_meta]).pop().unwrap();
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 131);

    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let share_a = ArchiveBudget { parts: 1, ..TWO };
    let share_c = ArchiveBudget { parts: 64, ..TWO };
    let mut d = session(&f, &tier, [A, B, C], ONE, [share_a, TWO, share_c]);
    let over_cap = ArchiveBudget {
        parts: 256,
        bytes: LIMIT,
    };

    // Route A page 1: 128 raw rows examined, all filtered out -> empty page that must still paginate.
    let (pa1, da1) = measure_get(&tier, &calls, || {
        d.recheck_page(A.0, A.1, CUTOFF, over_cap, None).unwrap()
    });
    assert_eq!(pa1.examined, RAW_CAP);
    assert!(pa1.items.is_empty());
    assert_eq!(pa1.charged_bytes, 0);
    assert_delta(&da1, 0, 0);
    let cursor_a = pa1
        .next
        .unwrap()
        .expect("empty filtered page must still return a cursor");
    assert_eq!(d.recorded_parts(), 0);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());

    // Route A page 2: examines the 129th raw row and recovers only route A's eligible original.
    let (pa2, da2) = measure_get(&tier, &calls, || {
        d.recheck_page(A.0, A.1, CUTOFF, over_cap, Some(&cursor_a))
            .unwrap()
    });
    assert_eq!(pa2.examined, 1);
    assert_eq!(pa2.charged_bytes, expected_a_target.bytes.len());
    assert_delta(&da2, 1, expected_a_target.bytes.len());
    check_recovered_items(&f, &pa2.items, std::slice::from_ref(&expected_a_target));
    assert!(pa2.next.unwrap().is_none());
    assert_eq!(d.recorded_parts(), 1);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());

    // Route C on the same tablet recovers only its 64 rows on page 1, then sees an empty trailing page.
    let c_bytes: usize = expected_c.iter().map(|o| o.bytes.len()).sum();
    assert!(c_bytes <= LIMIT);
    let (pc1, dc1) = measure_get(&tier, &calls, || {
        d.recheck_page(C.0, C.1, CUTOFF, over_cap, None).unwrap()
    });
    assert_eq!(pc1.examined, RAW_CAP);
    assert_eq!(pc1.charged_bytes, c_bytes);
    assert_delta(&dc1, 64, c_bytes);
    check_recovered_items(&f, &pc1.items, &expected_c);
    let cursor_c = pc1
        .next
        .unwrap()
        .expect("row 129 remains unexamined for route C");
    assert_eq!(d.recorded_parts(), 65);

    let (pc2, dc2) = measure_get(&tier, &calls, || {
        d.recheck_page(C.0, C.1, CUTOFF, over_cap, Some(&cursor_c))
            .unwrap()
    });
    assert_eq!(pc2.examined, 1);
    assert!(pc2.items.is_empty());
    assert_eq!(pc2.charged_bytes, 0);
    assert_delta(&dc2, 0, 0);
    assert!(pc2.next.unwrap().is_none());
    assert_eq!(d.recorded_parts(), 65);

    // Route B on TabletId(2) recovers only B and never cross-reads OTHER or A.
    let (pb, db) = measure_get(&tier, &calls, || {
        d.recheck_page(B.0, B.1, CUTOFF, over_cap, None).unwrap()
    });
    assert_eq!(pb.examined, 2);
    assert_eq!(pb.charged_bytes, expected_b.bytes.len());
    assert_delta(&db, 1, expected_b.bytes.len());
    check_recovered_items(&f, &pb.items, std::slice::from_ref(&expected_b));
    assert!(pb.next.unwrap().is_none());
    assert_eq!(d.recorded_parts(), 66);

    // Unregistered OTHER fails before probing or issuing any GET.
    let (unregistered, du) = measure_get(&tier, &calls, || {
        d.recheck_page(OTHER.0, OTHER.1, CUTOFF, ONE, None)
    });
    assert!(matches!(
        unregistered,
        Err(ContractError::InvalidArgument(
            "unregistered cold archive route"
        ))
    ));
    assert_delta(&du, 0, 0);

    // Ordinary rescans at CUTOFF perform zero PUT and zero GET across all registered routes.
    let recovered_stats = tier.object_stats().unwrap();
    calls.check(0, 66);
    for _ in 0..2 {
        for route in [A, B, C] {
            page_at(&mut d, route, CUTOFF, false);
        }
    }
    assert_eq!(tier.object_stats().unwrap(), recovered_stats);
    assert_eq!(d.recorded_parts(), 66);
    calls.check(0, 66);

    let all: Vec<&ArchivedOriginal> = expected_c
        .iter()
        .chain(&expected_a_newer)
        .chain([&expected_a_target, &expected_b, &expected_other])
        .collect();
    check_originals_intact(&f, &all);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 131);
}

#[test]
fn recheck_page_distinguishes_raw_row_cap_caller_limits_and_route_shares() {
    let f = Fixture::new();
    let parts_a: Vec<_> = (10..=138).map(|ts| f.seal(A, ts, false)).collect();
    let part_b = f.seal(B, 10, false);
    assert_eq!(parts_a.len(), RAW_CAP + 1);
    let expected_a = archive_direct(&f, &parts_a);
    let expected_b = archive_direct(&f, &[part_b]).pop().unwrap();
    let f = reopen(f);

    let share_129 = ArchiveBudget {
        parts: RAW_CAP + 1,
        ..TWO
    };
    let over_cap = ArchiveBudget {
        parts: 200,
        bytes: LIMIT,
    };

    // 1. Caller-supplied limit.parts < 128 governs page size (64 + 64 + 1 = 129).
    let weak_a_129: usize = {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B], ONE, [share_129, TWO]);
        let caller_64 = ArchiveBudget {
            parts: 64,
            bytes: LIMIT,
        };
        let mut cursor = None;
        let mut offset = 0;
        let mut weak_sum = 0;
        for (expected_rows, has_more) in [(64, true), (64, true), (1, false)] {
            let expected_slice = &expected_a[offset..offset + expected_rows];
            let expected_bytes: usize = expected_slice.iter().map(|o| o.bytes.len()).sum();
            let (p, delta) = measure_get(&tier, &calls, || {
                d.recheck_page(A.0, A.1, 138, caller_64, cursor.as_ref())
                    .unwrap()
            });
            assert_eq!(p.examined, expected_rows);
            assert_eq!(p.charged_bytes, expected_bytes);
            assert_delta(&delta, expected_rows, expected_bytes);
            check_recovered_items(&f, &p.items, expected_slice);
            weak_sum += p.items.iter().map(|i| weak_bytes(&i.meta)).sum::<usize>();
            cursor = p.next.unwrap();
            assert_eq!(cursor.is_some(), has_more);
            offset += expected_rows;
        }
        assert_eq!(offset, RAW_CAP + 1);
        let (pb, db) = measure_get(&tier, &calls, || {
            d.recheck_page(B.0, B.1, 138, caller_64, None).unwrap()
        });
        assert_eq!(pb.examined, 1);
        assert_delta(&db, 1, expected_b.bytes.len());
        check_recovered_items(&f, &pb.items, std::slice::from_ref(&expected_b));
        assert!(pb.next.unwrap().is_none());
        let recovered_stats = tier.object_stats().unwrap();
        for more in [true, false] {
            page(&mut d, A, more);
            page(&mut d, B, false);
        }
        assert_eq!(tier.object_stats().unwrap(), recovered_stats);
        calls.check(0, 130);
        weak_sum
    };

    // 2. Caller-supplied limit.bytes splits a 128-row selection mid-page and rewinds cleanly.
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B], ONE, [share_129, TWO]);
        let first_two = expected_a[0].bytes.len() + expected_a[1].bytes.len();
        let byte_cap = first_two + expected_a[2].bytes.len() - 1;
        assert!(byte_cap >= expected_a[2].bytes.len());
        let byte_limited = ArchiveBudget {
            parts: 200,
            bytes: byte_cap,
        };
        let (p1, d1) = measure_get(&tier, &calls, || {
            d.recheck_page(A.0, A.1, 138, byte_limited, None).unwrap()
        });
        assert_eq!(p1.examined, RAW_CAP);
        assert_eq!(p1.charged_bytes, first_two);
        assert_delta(&d1, 2, first_two);
        check_recovered_items(&f, &p1.items, &expected_a[..2]);
        let cursor = p1
            .next
            .unwrap()
            .expect("byte-split page must rewind before the third candidate");

        let rest_bytes: usize = expected_a[2..].iter().map(|o| o.bytes.len()).sum();
        assert!(rest_bytes <= LIMIT);
        let (p2, d2) = measure_get(&tier, &calls, || {
            d.recheck_page(A.0, A.1, 138, over_cap, Some(&cursor))
                .unwrap()
        });
        assert_eq!(p2.examined, 127);
        assert_eq!(p2.charged_bytes, rest_bytes);
        assert_delta(&d2, 127, rest_bytes);
        check_recovered_items(&f, &p2.items, &expected_a[2..]);
        assert!(p2.next.unwrap().is_none());
        assert_eq!(d.recorded_parts(), RAW_CAP + 1);
        calls.check(0, 129);
    }

    // 3. Per-route record-count share (128) stops the 129th part before GET without borrowing B.
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let share_a_128 = ArchiveBudget {
            parts: RAW_CAP,
            ..TWO
        };
        let spare_b = ArchiveBudget { parts: 10, ..TWO };
        let mut d = session(&f, &tier, [A, B], ONE, [share_a_128, spare_b]);
        let first_128_bytes: usize = expected_a[..RAW_CAP].iter().map(|o| o.bytes.len()).sum();
        let (p1, d1) = measure_get(&tier, &calls, || {
            d.recheck_page(A.0, A.1, 138, over_cap, None).unwrap()
        });
        assert_eq!(p1.examined, RAW_CAP);
        assert_eq!(p1.charged_bytes, first_128_bytes);
        assert_delta(&d1, RAW_CAP, first_128_bytes);
        check_recovered_items(&f, &p1.items, &expected_a[..RAW_CAP]);
        let cursor = p1.next.unwrap().unwrap();

        let (p2, d2) = measure_get(&tier, &calls, || {
            d.recheck_page(A.0, A.1, 138, over_cap, Some(&cursor))
                .unwrap()
        });
        assert_eq!(p2.examined, 1);
        assert_eq!(p2.items.len(), 1);
        assert_eq!(p2.items[0].meta, expected_a[RAW_CAP].meta);
        assert!(matches!(
            p2.items[0].outcome,
            ArchiveOutcome::Failed(ContractError::InvalidArgument(
                "cold incremental record count exhausted"
            ))
        ));
        // charged_bytes is a conservative pre-GET upper bound; no object GET is issued.
        assert_eq!(p2.charged_bytes, expected_a[RAW_CAP].bytes.len());
        assert_delta(&d2, 0, 0);
        assert!(p2.next.unwrap().is_none());
        assert_eq!(d.recorded_parts(), RAW_CAP);

        let (pb, db) = measure_get(&tier, &calls, || {
            d.recheck_page(B.0, B.1, 138, over_cap, None).unwrap()
        });
        assert_eq!(pb.examined, 1);
        assert_eq!(pb.charged_bytes, expected_b.bytes.len());
        assert_delta(&db, 1, expected_b.bytes.len());
        check_recovered_items(&f, &pb.items, std::slice::from_ref(&expected_b));
        assert!(pb.next.unwrap().is_none());
        assert_eq!(d.recorded_parts(), RAW_CAP + 1);
        calls.check(0, 129);
    }

    // 4. Per-route record-byte share (1 byte short for #129) stops #129 before GET without borrowing B.
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let bytes_129 = slot_bytes(&f, &tier, RAW_CAP + 2) + weak_a_129;
        let short_bytes_a = ArchiveBudget {
            parts: RAW_CAP + 2,
            bytes: bytes_129 - 1,
        };
        let mut d = session(&f, &tier, [A, B], ONE, [short_bytes_a, TWO]);
        let first_128_bytes: usize = expected_a[..RAW_CAP].iter().map(|o| o.bytes.len()).sum();
        let (p1, d1) = measure_get(&tier, &calls, || {
            d.recheck_page(A.0, A.1, 138, over_cap, None).unwrap()
        });
        assert_eq!(p1.examined, RAW_CAP);
        assert_eq!(p1.charged_bytes, first_128_bytes);
        assert_delta(&d1, RAW_CAP, first_128_bytes);
        check_recovered_items(&f, &p1.items, &expected_a[..RAW_CAP]);
        let cursor = p1.next.unwrap().unwrap();

        let (p2, d2) = measure_get(&tier, &calls, || {
            d.recheck_page(A.0, A.1, 138, over_cap, Some(&cursor))
                .unwrap()
        });
        assert_eq!(p2.examined, 1);
        assert_eq!(p2.items.len(), 1);
        assert_eq!(p2.items[0].meta, expected_a[RAW_CAP].meta);
        assert!(matches!(
            p2.items[0].outcome,
            ArchiveOutcome::Failed(ContractError::InvalidArgument(
                "cold incremental record bytes exhausted"
            ))
        ));
        assert_eq!(p2.charged_bytes, expected_a[RAW_CAP].bytes.len());
        assert_delta(&d2, 0, 0);
        assert!(p2.next.unwrap().is_none());
        assert_eq!(d.recorded_parts(), RAW_CAP);

        let (pb, db) = measure_get(&tier, &calls, || {
            d.recheck_page(B.0, B.1, 138, over_cap, None).unwrap()
        });
        assert_eq!(pb.examined, 1);
        assert_eq!(pb.charged_bytes, expected_b.bytes.len());
        assert_delta(&db, 1, expected_b.bytes.len());
        check_recovered_items(&f, &pb.items, std::slice::from_ref(&expected_b));
        assert!(pb.next.unwrap().is_none());
        assert_eq!(d.recorded_parts(), RAW_CAP + 1);
        calls.check(0, 129);
    }

    let all: Vec<&ArchivedOriginal> = expected_a
        .iter()
        .chain(std::iter::once(&expected_b))
        .collect();
    check_originals_intact(&f, &all);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 130);
}
