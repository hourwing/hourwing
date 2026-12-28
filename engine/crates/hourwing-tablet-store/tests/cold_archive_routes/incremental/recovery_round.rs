// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::l1_part::cold::{ArchiveEvent, ArchiveProgress, ArchiveStop};
use std::collections::BTreeMap;

#[test]
fn reopened_routes_share_rows_and_bytes_through_empty_pages_without_reuploads() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(C, 10, false),
            f.seal(A, 31, false),
            f.seal(A, 30, false),
            f.seal(B, 40, true),
            f.seal(OTHER, 10, false),
            f.seal(B, 20, false),
        ],
    );
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B], ONE, [ONE, TWO]);
    // No part IDs, keys or saved cursors. Cutoffs follow pairs, not input order.
    let mut walk = d.start_recovery(&[(B, 40), (A, 30)]).unwrap();
    let (first, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_eq!(first.routes.len(), 2);
    assert_eq!(first.charged_rows, 2);
    assert_eq!(first.charged_bytes, originals[3].bytes.len());
    assert_delta(&delta, 1, first.charged_bytes);
    for (turn, (pair, cutoff)) in first.routes.iter().zip([(A, 30), (B, 40)]) {
        assert_eq!((turn.tablet_id, turn.scope_id), pair);
        assert_eq!(turn.through_ms, cutoff);
        assert_eq!(turn.charged_rows, 1);
        assert!(matches!(turn.more, Ok(true)));
    }
    assert!(first.more && first.routes[0].items.is_empty());
    check_recovered_items(&f, &first.routes[1].items, &originals[3..4]);

    // The entire second round filters out (newer A, sibling scope of B).
    let (empty, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_eq!((empty.charged_rows, empty.charged_bytes), (2, 0));
    assert_delta(&delta, 0, 0);
    assert!(empty.more);
    assert_eq!(empty.routes.len(), 2);
    assert!(empty
        .routes
        .iter()
        .all(|r| r.items.is_empty() && matches!(r.more, Ok(true))));

    let bytes = originals[2].bytes.len() + originals[5].bytes.len();
    let (last, delta) = measure_get(&tier, &calls, || {
        walk.recheck_round(ArchiveBudget { bytes, ..TWO }).unwrap()
    });
    assert_eq!((last.charged_rows, last.charged_bytes), (2, bytes));
    assert_delta(&delta, 2, bytes);
    assert!(!last.more);
    assert_eq!(last.routes.len(), 2);
    assert!(last.routes.iter().all(|r| matches!(r.more, Ok(false))));
    check_recovered_items(&f, &last.routes[0].items, &originals[2..3]);
    check_recovered_items(&f, &last.routes[1].items, &originals[5..]);
    assert!(walk.recheck_round(TWO).unwrap().routes.is_empty());
    assert_eq!(d.recorded_parts(), 3);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    let recovered = tier.object_stats().unwrap();
    for _ in 0..2 {
        page_at(&mut d, A, 30, false);
        page_at(&mut d, B, 40, false);
    }
    assert_eq!(tier.object_stats().unwrap(), recovered);
    calls.check(0, 3);
    check_originals_intact(&f, &originals.iter().collect::<Vec<_>>());
}

#[test]
fn exhausted_budgets_rotate_and_a_one_byte_shortfall_preserves_the_previous_cursor() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(A, 10, false),
            f.seal(A, 20, false),
            f.seal(B, 10, false),
            f.seal(B, 20, true),
        ],
    );
    f.seal(C, 30, false); // A stays active after its second receipt.
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B], ONE, [TWO; 2]);
    let mut walk = d.start_recovery(&[(A, 20), (B, 20)]).unwrap();
    for invalid in [
        ArchiveBudget { parts: 0, ..TWO },
        ArchiveBudget { bytes: 0, ..TWO },
    ] {
        assert!(matches!(
            walk.recheck_round(invalid),
            Err(ContractError::InvalidArgument(_))
        ));
    }
    calls.check(0, 0);
    // Stop once for the shared row cap, then once for the exact byte cap.
    let exact = ArchiveBudget {
        bytes: originals[2].bytes.len(),
        ..TWO
    };
    for (budget, index) in [(ONE, 0), (exact, 2)] {
        let (round, delta) = measure_get(&tier, &calls, || walk.recheck_round(budget).unwrap());
        assert!(round.more);
        assert_eq!(round.routes.len(), 1);
        assert_eq!(round.charged_rows, 1);
        assert_eq!(round.charged_bytes, originals[index].bytes.len());
        assert_delta(&delta, 1, round.charged_bytes);
        check_recovered_items(&f, &round.routes[0].items, &originals[index..=index]);
    }

    let short = ArchiveBudget {
        bytes: originals[1].bytes.len() + originals[3].bytes.len() - 1,
        ..TWO
    };
    let (partial, delta) = measure_get(&tier, &calls, || walk.recheck_round(short).unwrap());
    assert!(partial.more);
    assert_eq!(partial.charged_rows, 2);
    assert_eq!(partial.charged_bytes, originals[1].bytes.len());
    assert_delta(&delta, 1, partial.charged_bytes);
    check_recovered_items(&f, &partial.routes[0].items, &originals[1..2]);
    let deferred = &partial.routes[1];
    assert!(deferred.deferred && matches!(deferred.more, Ok(true)));
    assert_eq!(deferred.charged_bytes, 0);
    assert_eq!(deferred.items[0].meta, originals[3].meta);
    assert!(matches!(
        deferred.items[0].outcome,
        ArchiveOutcome::Failed(ContractError::InvalidArgument(_))
    ));

    // B gets the first full allowance, then A consumes its filtered tail.
    let (last, delta) = measure_get(&tier, &calls, || walk.recheck_round(short).unwrap());
    assert!(!last.more);
    assert_eq!(last.charged_rows, 2);
    assert_eq!(last.charged_bytes, originals[3].bytes.len());
    assert_delta(&delta, 1, last.charged_bytes);
    check_recovered_items(&f, &last.routes[0].items, &originals[3..]);
    assert!(last.routes[1].items.is_empty());
    assert_eq!(d.recorded_parts(), 4);
    page(&mut d, A, false);
    page(&mut d, B, false);
    calls.check(0, 4);
}

#[test]
fn uncommitted_and_missing_parts_leave_diagnostics_while_a_neighbor_recovers() {
    let f = Fixture::new();
    let old = f.seal(A, 10, false);
    f.pool
        .lock()
        .advance_incumbent_epoch(A.0, Epoch(2))
        .unwrap();
    let new = f.seal(A, 20, false);
    let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
    let merged = f
        .pool
        .lock()
        .compact_l1_parts(A.0, &[old.part_id, new.part_id], 1, policy)
        .unwrap();
    let CompactionExecution::Merged { output: (_, m), .. } = merged else {
        panic!("expected mixed-epoch merge");
    };
    let good = f.seal(OTHER, 10, true);
    let missing = f.seal(B, 10, false);
    let originals = archive_direct(&f, &[m.clone(), good]);
    f.write_with_commit(A, 30, false, false);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B, OTHER], ONE, [ONE; 3]);
    let mut walk = d.start_recovery(&[(A, 20), (B, 10), (OTHER, 10)]).unwrap();
    let bytes = f.len(&missing) + originals[1].bytes.len();
    let budget = ArchiveBudget { parts: 6, bytes };
    let round = walk.recheck_round(budget).unwrap();
    assert_eq!((round.charged_rows, round.charged_bytes), (4, bytes));
    assert_eq!(round.routes.len(), 3);
    let blocked = &round.routes[0];
    assert_eq!(blocked.items[0].meta, m);
    assert_eq!(blocked.charged_bytes, 0);
    assert!(matches!(
        blocked.items[0].outcome,
        ArchiveOutcome::Failed(ContractError::InvalidArgument(
            "cold recovery part awaiting committed visibility"
        ))
    ));
    let failed = &round.routes[1];
    assert_eq!(failed.items[0].meta, missing);
    assert_eq!(failed.charged_bytes, f.len(&missing));
    assert!(matches!(
        failed.items[0].outcome,
        ArchiveOutcome::Failed(ContractError::StorageIo(_))
    ));
    assert!(matches!(blocked.more, Ok(false)) && matches!(failed.more, Ok(false)));
    check_recovered_items(&f, &round.routes[2].items, &originals[1..]);
    assert!(round.more);
    let tail = walk.recheck_round(budget).unwrap();
    assert!(!tail.more);
    assert_eq!((tail.charged_rows, tail.charged_bytes), (1, 0));
    assert_eq!(d.recorded_parts(), 1);
    assert_eq!(traffic(&calls), ArchiveBudget { parts: 2, bytes });
    calls.check(0, 2);
    assert_eq!(tier.object_stats().unwrap().recovery_gets.io_failures, 1);
    check_originals_intact(&f, &[&originals[0], &originals[1]]);
}

#[test]
fn invalid_requests_do_no_io_and_a_changed_publication_retires_only_its_own_walk() {
    let f = Fixture::new();
    f.seal(C, 5, false);
    f.seal(OTHER, 5, false);
    let originals = archive_direct(&f, &[f.seal(A, 10, false), f.seal(B, 10, false)]);
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let mut d = session(&f, &tier, [A, B], ONE, [TWO; 2]);
    {
        let _guard = f.pool.lock();
        for invalid in [&[][..], &[(A, 5), (A, 10)], &[(B, 10), (C, 10)]] {
            assert!(matches!(
                d.start_recovery(invalid),
                Err(ContractError::InvalidArgument(_))
            ));
        }
    }
    let mut walk = d.start_recovery(&[(A, 10), (B, 10)]).unwrap();
    assert!(walk.recheck_round(TWO).unwrap().more);
    calls.check(0, 0);
    f.seal(A, 15, false);
    let changed = walk.recheck_round(TWO).unwrap();
    assert!(!changed.more);
    assert_eq!(changed.routes.len(), 2);
    assert!(matches!(
        changed.routes[0].more,
        Err(ContractError::InvalidArgument(_))
    ));
    assert!(changed.routes[0].items.is_empty());
    check_recovered_items(&f, &changed.routes[1].items, &originals[1..]);
    assert_eq!(d.recorded_parts(), 1);
    calls.check(0, 1);

    // A fresh subset may retry. Replacing the pool under the same mutex with
    // an identical catalog in another directory cannot resume even that walk.
    let replacement = Fixture::new();
    replacement.seal(C, 5, false);
    replacement.seal(OTHER, 5, false);
    replacement.seal(A, 10, false);
    replacement.seal(B, 10, false);
    replacement.seal(A, 15, false);
    let mut retry = d.start_recovery(&[(A, 10)]).unwrap();
    assert!(retry.recheck_round(ONE).unwrap().more);
    std::mem::swap(&mut *f.pool.lock(), &mut *replacement.pool.lock());
    let stale = retry.recheck_round(ONE).unwrap();
    assert!(!stale.more);
    assert!(matches!(
        stale.routes[0].more,
        Err(ContractError::InvalidArgument(_))
    ));
    assert!(stale.routes[0].items.is_empty());
    calls.check(0, 1);
}

fn run_background_until_clean<S: PartObjects>(
    driver: &mut Session<'_, S>,
    routes: &[Route],
    now_ms: i64,
    retentions: &[(Route, u64)],
) -> Vec<ArchiveCompletion> {
    let stop = ArchiveStop::default();
    let progress = ArchiveProgress::new(routes);
    let deadline = Instant::now() + TIMEOUT;
    let mut replies = Vec::new();
    driver
        .run_background_with_route_retention(
            || {
                assert!(Instant::now() < deadline);
                now_ms
            },
            retentions,
            Duration::from_millis(2),
            &stop,
            progress.subscribe(|event| match event {
                ArchiveEvent::Round(turn) => {
                    assert_eq!(turn.deferred, 0);
                    let round = turn.result.unwrap();
                    assert_eq!((round.failed, round.too_large), (0, 0));
                    if routes
                        .iter()
                        .all(|&(t, s)| progress.snapshot(t, s).unwrap().last_scan_clean())
                    {
                        stop.request_stop();
                    }
                }
                ArchiveEvent::Completion(done) => replies.push(done),
            }),
        )
        .unwrap();
    replies
}

#[test]
fn route_retention_recovery_matches_background_archive_after_reopen_without_reuploads() {
    let f = Fixture::new();
    let now_ms = 100;
    // Deliberately supply per-route ages out of [A, B, C] registration order.
    let retentions = [(C, 40), (A, 10), (B, 25)];
    let a_old_1 = f.seal(A, 70, false);
    let a_edge = f.seal(A, 90, false); // Exactly at A's cutoff (100 - 10).
    let c_old = f.seal(C, 59, false);
    let c_edge = f.seal(C, 60, false); // Exactly at C's cutoff (100 - 40).
    let a_old_2 = f.seal(A, 89, true);
    let other = f.seal(OTHER, 10, false);
    let b_old = f.seal(B, 74, false);
    let b_edge = f.seal(B, 75, false); // Exactly at B's cutoff (100 - 25).

    let share = ArchiveBudget { parts: 4, ..TWO };
    let mut archived = BTreeMap::new();
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let mut d = session(&f, &tier, [A, B, C], ONE, [share; 3]);
        let replies = run_background_until_clean(&mut d, &[A, B, C], now_ms, &retentions);
        assert_eq!(replies.len(), 4);
        assert_eq!(d.recorded_parts(), 4);
        assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
        calls.check(4, 4);
        for done in replies {
            let key = receipt(&done).clone();
            let meta = done.meta;
            let orig = record_original(&f, meta.clone(), key);
            assert!(archived
                .insert((meta.tablet_id, meta.scope_id, meta.part_id), orig)
                .is_none());
        }
    }
    let expected_keys = [
        (a_old_1.tablet_id, a_old_1.scope_id, a_old_1.part_id),
        (a_old_2.tablet_id, a_old_2.scope_id, a_old_2.part_id),
        (b_old.tablet_id, b_old.scope_id, b_old.part_id),
        (c_old.tablet_id, c_old.scope_id, c_old.part_id),
    ];
    for key in &expected_keys {
        assert!(archived.contains_key(key));
    }
    // Pre-populate one at-cutoff object too so recovery proves it never reads it.
    let b_edge_obj = archive_direct(&f, &[b_edge.clone()]).pop().unwrap();
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 5);

    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B, C], ONE, [share; 3]);
    let mut walk = d
        .start_recovery_with_route_retention(now_ms, &retentions)
        .unwrap();
    let mut pending_expected = archived;
    let mut verified_originals = Vec::new();
    let mut visit_order = Vec::new();
    let mut rounds = 0;
    loop {
        let (round, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        rounds += 1;
        assert!(round.charged_rows <= TWO.parts);
        assert!(round.charged_bytes <= TWO.bytes);
        let round_items: usize = round.routes.iter().map(|turn| turn.items.len()).sum();
        assert_delta(&delta, round_items, round.charged_bytes);
        for turn in round.routes {
            let route = (turn.tablet_id, turn.scope_id);
            visit_order.push(route);
            let expected_through = match route {
                A => 89,
                B => 74,
                C => 59,
                unexpected => panic!("unexpected route {unexpected:?}"),
            };
            assert_eq!(turn.through_ms, expected_through);
            assert!(!turn.deferred);
            assert!(turn.more.is_ok(), "{turn:?}");
            for item in turn.items {
                let key = (item.meta.tablet_id, item.meta.scope_id, item.meta.part_id);
                let orig = pending_expected
                    .remove(&key)
                    .expect("unexpected or at-cutoff part recovered");
                check_recovered_items(&f, &[item], std::slice::from_ref(&orig));
                verified_originals.push(orig);
            }
        }
        if !round.more {
            break;
        }
    }
    assert!(rounds > 1);
    assert_eq!(visit_order[..3], [A, B, C]);
    assert!(pending_expected.is_empty());
    assert!(walk.recheck_round(TWO).unwrap().routes.is_empty());
    assert_eq!(d.recorded_parts(), 4);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    calls.check(0, 4);

    // Re-running the same background policy must perform zero re-uploads or GETs.
    let recovered_stats = tier.object_stats().unwrap();
    let rescan_replies = run_background_until_clean(&mut d, &[A, B, C], now_ms, &retentions);
    assert!(rescan_replies.is_empty());
    assert_eq!(d.recorded_parts(), 4);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(tier.object_stats().unwrap(), recovered_stats);
    calls.check(0, 4);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 5);
    let mut intact: Vec<&ArchivedOriginal> = verified_originals.iter().collect();
    intact.push(&b_edge_obj);
    check_originals_intact(&f, &intact);
    for unarchived in [&a_edge, &c_edge, &other] {
        assert!(f
            .store
            .path()
            .join(l1_part_filename(unarchived.part_id))
            .is_file());
    }
}

#[test]
fn route_retention_recovery_rejects_invalid_configs_before_locking_or_io() {
    let f = Fixture::new();
    let originals = archive_direct(&f, &[f.seal(A, 5, false), f.seal(C, 5, false)]);
    f.seal(B, 5, false);
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, C], ONE, [TWO; 2]);
    let invalid: [&[(Route, u64)]; 9] = [
        &[],
        &[(A, 10)],
        &[(A, 0), (C, 20)],
        &[(A, 10), (C, 0)],
        &[(A, 10), (A, 10)],
        &[(A, 10), (A, 20)],
        &[(A, 10), (C, 20), (B, 30)],
        &[(B, 10), (C, 20)], // Right scope, wrong tablet.
        &[(A, 10), ((C.0, ScopeId(9)), 20)],
    ];
    {
        let _guard = f.pool.lock();
        for ages in invalid {
            assert!(matches!(
                d.start_recovery_with_route_retention(20, ages),
                Err(ContractError::InvalidArgument(_))
            ));
        }
    }
    calls.check(0, 0);
    assert_eq!(tier.object_stats().unwrap(), ColdObjectStats::default());
    assert_eq!(d.recorded_parts(), 0);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());

    // A valid out-of-order request still works cleanly on the same driver.
    let mut walk = d
        .start_recovery_with_route_retention(20, &[(C, 10), (A, 10)])
        .unwrap();
    let mut recovered = Vec::new();
    loop {
        let round = walk.recheck_round(TWO).unwrap();
        for turn in round.routes {
            assert_eq!(turn.through_ms, 9);
            assert!(turn.more.is_ok());
            recovered.extend(turn.items);
        }
        if !round.more {
            break;
        }
    }
    check_recovered_items(&f, &recovered, &originals);
    assert_eq!(d.recorded_parts(), 2);
    calls.check(0, 2);
}

#[test]
fn route_retention_recovery_skips_underflow_at_min_ts_without_blocking_neighbor() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(A, i64::MIN, false),
            f.seal(B, i64::MIN, false),
            f.seal(B, 9, false),
            f.seal(B, 10, false),
        ],
    );
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let share = ArchiveBudget { parts: 4, ..TWO };
    let mut d = session(&f, &tier, [A, B], ONE, [share; 2]);

    // All routes underflow (both subtraction underflow and landing on i64::MIN).
    for (now_ms, ages) in [
        (i64::MIN + 10, [(B, 10), (A, u64::MAX)]),
        (i64::MAX, [(B, u64::MAX), (A, u64::MAX)]),
    ] {
        let mut empty_walk = d
            .start_recovery_with_route_retention(now_ms, &ages)
            .unwrap();
        for invalid in [
            ArchiveBudget { parts: 0, ..TWO },
            ArchiveBudget { bytes: 0, ..TWO },
        ] {
            assert!(matches!(
                empty_walk.recheck_round(invalid),
                Err(ContractError::InvalidArgument(_))
            ));
        }
        let _guard = f.pool.lock();
        for _ in 0..2 {
            let (empty, delta) =
                measure_get(&tier, &calls, || empty_walk.recheck_round(TWO).unwrap());
            assert!(empty.routes.is_empty());
            assert_eq!((empty.charged_rows, empty.charged_bytes), (0, 0));
            assert!(!empty.more);
            assert_delta(&delta, 0, 0);
        }
    }
    assert_eq!(d.recorded_parts(), 0);
    assert_eq!(tier.object_stats().unwrap(), ColdObjectStats::default());
    calls.check(0, 0);

    // A underflows and is omitted; B is visited immediately on a 1-row budget.
    let mut walk = d
        .start_recovery_with_route_retention(20, &[(B, 10), (A, u64::MAX)])
        .unwrap();
    for index in [1, 2] {
        let (round, delta) = measure_get(&tier, &calls, || walk.recheck_round(ONE).unwrap());
        assert!(round.more);
        assert_eq!(round.routes.len(), 1);
        assert_eq!((round.routes[0].tablet_id, round.routes[0].scope_id), B);
        assert_eq!(round.routes[0].through_ms, 9);
        assert_eq!(round.charged_rows, 1);
        assert_eq!(round.charged_bytes, originals[index].bytes.len());
        assert!(matches!(round.routes[0].more, Ok(true)));
        assert_delta(&delta, 1, originals[index].bytes.len());
        check_recovered_items(&f, &round.routes[0].items, &originals[index..=index]);
    }
    // B's third row sits right on its cutoff (10) and must not be read.
    let (tail, delta) = measure_get(&tier, &calls, || walk.recheck_round(ONE).unwrap());
    assert!(!tail.more);
    assert_eq!(tail.routes.len(), 1);
    assert_eq!((tail.routes[0].tablet_id, tail.routes[0].scope_id), B);
    assert_eq!(tail.routes[0].through_ms, 9);
    assert_eq!((tail.charged_rows, tail.charged_bytes), (1, 0));
    assert!(tail.routes[0].items.is_empty());
    assert!(matches!(tail.routes[0].more, Ok(false)));
    assert_delta(&delta, 0, 0);
    assert_eq!(d.recorded_parts(), 2);
    calls.check(0, 2);

    // One millisecond above underflow yields through_ms == i64::MIN for A only.
    let mut min_walk = d
        .start_recovery_with_route_retention(i64::MIN + 11, &[(B, u64::MAX), (A, 10)])
        .unwrap();
    let (only_a, delta) = measure_get(&tier, &calls, || min_walk.recheck_round(ONE).unwrap());
    assert!(!only_a.more);
    assert_eq!(only_a.routes.len(), 1);
    assert_eq!((only_a.routes[0].tablet_id, only_a.routes[0].scope_id), A);
    assert_eq!(only_a.routes[0].through_ms, i64::MIN);
    assert_eq!(only_a.charged_rows, 1);
    assert_eq!(only_a.charged_bytes, originals[0].bytes.len());
    assert!(matches!(only_a.routes[0].more, Ok(false)));
    assert_delta(&delta, 1, originals[0].bytes.len());
    check_recovered_items(&f, &only_a.routes[0].items, &originals[0..1]);
    assert_eq!(d.recorded_parts(), 3);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    calls.check(0, 3);
    check_originals_intact(&f, &originals.iter().collect::<Vec<_>>());
}

mod budget {
    include!("recovery_round/budget.rs");
}

mod get_limit {
    include!("recovery_round/get_limit.rs");
}

mod progress {
    include!("recovery_round/progress.rs");
}

mod subset {
    include!("recovery_round/subset.rs");
}
