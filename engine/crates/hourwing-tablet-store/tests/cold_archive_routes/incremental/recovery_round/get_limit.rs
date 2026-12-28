// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn zero_gets_then_single_slots_keep_filtered_pages_and_rotate_from_the_unread_row() {
    let f = Fixture::new();
    f.seal(C, 1, false);
    f.seal(B, 40, false);
    f.seal(A, 31, false);
    f.seal(OTHER, 1, false);
    let originals = archive_direct(
        &f,
        &[
            f.seal(A, 10, false),
            f.seal(A, 20, true),
            f.seal(B, 30, false),
        ],
    );
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B], ONE, [TWO, ONE]);
    let total = ArchiveBudget {
        parts: 7,
        bytes: originals.iter().map(|orig| orig.bytes.len()).sum(),
    };
    let mut walk = d
        .start_recovery(&[(B, 30), (A, 30)])
        .unwrap()
        .with_budget_and_get_limit(total, 0);
    {
        let _guard = f.pool.lock();
        let paused = walk.recheck_round(total).unwrap();
        assert!(paused.round.routes.is_empty() && paused.round.more);
        assert!(paused.budget_exhausted && paused.gets_exhausted);
        assert!(!paused.rows_exhausted && !paused.bytes_exhausted);
        assert_eq!(paused.used, ArchiveBudget::default());
        assert_eq!(paused.remaining, total);
        assert_eq!((paused.charged_gets, paused.remaining_gets), (0, Some(0)));
        calls.check(0, 0);
    }

    walk.add_get_budget(1).unwrap();
    let (empty, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_delta(&delta, 0, 0);
    assert_eq!(empty.round.charged_rows, 2);
    assert!(empty.round.routes.iter().all(|r| r.items.is_empty()));
    assert!(!empty.budget_exhausted && empty.round.more);
    assert_eq!((empty.charged_gets, empty.remaining_gets), (0, Some(1)));

    // A has a three-row grant. Skip 31, recover 10, leave 20 unexamined.
    // The next slot belongs to B, even though A's page ended early.
    for (step, index) in [0, 2, 1].into_iter().enumerate() {
        if step != 0 {
            walk.add_get_budget(1).unwrap();
        }
        let (round, delta) = measure_get(&tier, &calls, || walk.recheck_round(total).unwrap());
        assert_delta(&delta, 1, originals[index].bytes.len());
        assert_eq!(round.round.routes.len(), 1);
        let turn = &round.round.routes[0];
        check_recovered_items(&f, &turn.items, &originals[index..=index]);
        assert_eq!(turn.charged_rows, [2, 2, 1][step]);
        assert!(!turn.deferred && !round.has_failures());
        let pending = step < 2;
        assert_eq!(round.round.more, pending);
        assert_eq!(round.gets_exhausted, pending);
        assert_eq!(round.budget_exhausted, pending);
        assert_eq!(
            (round.charged_gets, round.remaining_gets),
            (step + 1, Some(0))
        );
        let snap = walk.progress();
        assert_eq!(snap.charged_gets, walk.charged_gets());
        assert_eq!(snap.remaining_gets, walk.remaining_gets());
        assert_eq!(snap.gets_exhausted, pending);
        assert_eq!(snap.routes[0].charged_gets, [1, 1, 2][step]);
        assert_eq!(snap.routes[1].charged_gets, [0, 1, 1][step]);
        for route in &snap.routes {
            assert_eq!(route.gets_exhausted, route.is_pending());
            assert_eq!(route.waiting_budget, route.is_pending());
            assert_eq!(
                walk.route_progress(route.tablet_id, route.scope_id),
                Some(*route)
            );
        }
        if pending {
            let _guard = f.pool.lock();
            assert!(walk.add_get_budget(usize::MAX).is_err());
            assert!(walk.recheck_round(total).unwrap().round.routes.is_empty());
            assert_eq!(walk.progress(), snap);
        }
    }
    assert_eq!(walk.used(), total);
    assert!(walk.progress().all_catalog_walks_clean());
    assert_eq!(d.recorded_parts(), 3);
    calls.check(0, 3);
}

#[test]
fn failed_get_spends_the_last_slot_and_a_record_rejection_is_not_an_actual_get() {
    let f = Fixture::new();
    let missing = f.seal(A, 10, false);
    let originals = archive_direct(&f, &[f.seal(A, 20, false), f.seal(A, 30, false)]);
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A], ONE, [ONE]);
    let total = ArchiveBudget { parts: 3, ..TWO };
    let mut walk = d
        .start_recovery(&[(A, 30)])
        .unwrap()
        .with_budget_and_get_limit(total, 1);

    let first = walk.recheck_round(total).unwrap();
    assert!(first.gets_exhausted && first.round.more && first.has_failures());
    assert_eq!(first.charged_gets, 1);
    assert_eq!(first.used.parts, 1);
    assert_eq!(first.used.bytes, f.len(&missing));
    let failed = &first.round.routes[0].items;
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].meta, missing);
    assert!(matches!(
        failed[0].outcome,
        ArchiveOutcome::Failed(ContractError::StorageIo(_))
    ));
    calls.check(0, 1);
    assert_eq!(tier.object_stats().unwrap().recovery_gets.io_failures, 1);

    walk.add_get_budget(2).unwrap();
    let (last, delta) = measure_get(&tier, &calls, || walk.recheck_round(total).unwrap());
    assert_delta(&delta, 1, originals[0].bytes.len());
    assert!(last.is_complete() && last.has_failures() && !last.budget_exhausted);
    let items = &last.round.routes[0].items;
    assert_eq!(items.len(), 2);
    check_recovered_items(&f, &items[..1], &originals[..1]);
    assert_eq!(items[1].meta, originals[1].meta);
    assert!(matches!(
        items[1].outcome,
        ArchiveOutcome::Failed(ContractError::InvalidArgument(
            "cold incremental record count exhausted"
        ))
    ));
    let snap = walk.progress();
    assert_eq!((snap.failed(), snap.verified()), (2, 1));
    assert_eq!((snap.charged_gets, snap.remaining_gets), (3, Some(0)));
    assert_eq!(tier.object_stats().unwrap().recovery_gets.attempts, 2);
    calls.check(0, 2);
    assert_eq!(d.recorded_parts(), 1);
}

#[test]
fn one_get_short_respects_row_and_byte_stops_without_charging_deferred_probes() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(A, 10, false),
            f.seal(A, 20, true),
            f.seal(A, 30, false),
        ],
    );
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A], ONE, [ArchiveBudget { parts: 3, ..TWO }]);
    let total = ArchiveBudget {
        parts: 3,
        bytes: originals[0].bytes.len() + originals[1].bytes.len(),
    };
    let mut walk = d
        .start_recovery(&[(A, 30)])
        .unwrap()
        .with_budget_and_get_limit(total, 2);
    let short_round = ArchiveBudget {
        bytes: total.bytes - 1,
        ..TWO
    };
    let first = walk.recheck_round(short_round).unwrap();
    assert!(first.round.routes[0].deferred && !first.budget_exhausted);
    assert_eq!(first.used.parts, 2);
    assert_eq!((first.charged_gets, first.remaining_gets), (1, Some(1)));
    check_recovered_items(&f, &first.round.routes[0].items, &originals[..1]);
    calls.check(0, 1);

    let second = walk.recheck_round(TWO).unwrap();
    assert_eq!(second.used, total);
    assert!(second.rows_exhausted && second.bytes_exhausted && second.gets_exhausted);
    check_recovered_items(&f, &second.round.routes[0].items, &originals[1..2]);
    calls.check(0, 2);

    let need = originals[2].bytes.len();
    walk.add_budget(ArchiveBudget {
        parts: 2,
        bytes: need - 1,
    })
    .unwrap();
    assert!(walk.gets_exhausted() && walk.recheck_round(TWO).unwrap().round.routes.is_empty());
    walk.add_get_budget(1).unwrap();
    let deferred = walk.recheck_round(TWO).unwrap();
    assert!(deferred.bytes_exhausted && !deferred.gets_exhausted && !deferred.has_failures());
    assert_eq!(walk.min_needed_bytes(), Some(need));
    assert_eq!(walk.remaining_gets(), Some(1));
    assert!(walk.recheck_round(TWO).unwrap().round.routes.is_empty());
    calls.check(0, 2);

    walk.add_budget(ArchiveBudget { parts: 0, bytes: 1 })
        .unwrap();
    let (last, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_delta(&delta, 1, need);
    check_recovered_items(&f, &last.round.routes[0].items, &originals[2..]);
    assert!(last.is_complete() && !last.budget_exhausted);
    assert_eq!(last.remaining, ArchiveBudget::default());
    assert_eq!((last.charged_gets, last.remaining_gets), (3, Some(0)));
    assert!(walk.progress().all_catalog_walks_clean());
    calls.check(0, 3);
}
