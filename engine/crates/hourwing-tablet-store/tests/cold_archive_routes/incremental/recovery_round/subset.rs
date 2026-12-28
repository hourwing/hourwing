// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn reopened_subset_rotates_across_topups_without_probing_a_corrupt_neighbor() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(A, 89, false),
            f.seal(B, 74, true),
            f.seal(A, 90, false),
            f.seal(B, 75, false),
            f.seal(C, 60, false),
            f.seal(C, 59, true),
        ],
    );
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [B, A, C], ONE, [ONE; 3]);
    let ages = [(A, 10), (C, 40), (B, 25)];
    let four = ArchiveBudget { parts: 4, ..TWO };

    // A shares B's scope and C's tablet. Only its pre-cutoff part qualifies.
    let single = d
        .start_recovery_subset_with_route_retention(100, &ages, &[A])
        .unwrap()
        .recheck_round(four)
        .unwrap();
    assert!(!single.more);
    assert_eq!(single.routes.len(), 1);
    let a = &single.routes[0];
    assert_eq!((a.tablet_id, a.scope_id), A);
    assert_eq!(a.through_ms, 89);
    check_recovered_items(&f, &a.items, &originals[..1]);
    calls.check(0, 1);
    let path = f.objects.path().join(originals[0].key.object_name());
    let mut corrupt = originals[0].bytes.clone();
    corrupt[0] ^= 1;
    fs::write(&path, &corrupt).unwrap();

    let mut walk = d
        .start_recovery_subset_with_route_retention(100, &ages, &[C, B])
        .unwrap()
        .with_budget_and_get_limit(TWO, 1);
    assert!(walk.route_progress(A.0, A.1).is_none());
    let (first, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_delta(&delta, 1, originals[1].bytes.len());
    assert!(first.gets_exhausted && !first.rows_exhausted);
    assert_eq!(first.round.routes.len(), 1);
    check_recovered_items(&f, &first.round.routes[0].items, &originals[1..2]);
    let paused = walk.progress();
    assert_eq!(paused.routes.len(), 2);
    assert!(paused.routes[1].gets_exhausted);
    {
        let _guard = f.pool.lock();
        assert!(walk.recheck_round(TWO).unwrap().round.routes.is_empty());
        assert_eq!(walk.progress(), paused);
    }

    // C gets the next row. Its tablet starts with A's corrupt object, so
    // only a catalog row is charged and the replenished GET is still free.
    walk.add_get_budget(1).unwrap();
    let (filtered, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_delta(&delta, 0, 0);
    assert!(filtered.rows_exhausted && !filtered.gets_exhausted);
    assert_eq!(filtered.remaining_gets, Some(1));
    assert_eq!(filtered.round.routes.len(), 1);
    let turn = &filtered.round.routes[0];
    assert_eq!((turn.tablet_id, turn.scope_id), C);
    assert!(turn.items.is_empty());

    walk.add_budget(ArchiveBudget { parts: 4, bytes: 0 })
        .unwrap();
    let (last, delta) = measure_get(&tier, &calls, || walk.recheck_round(four).unwrap());
    assert_delta(&delta, 1, originals[5].bytes.len());
    assert!(last.is_complete() && !last.budget_exhausted);
    assert_eq!(last.round.routes.len(), 2);
    assert!(last.round.routes[0].items.is_empty());
    check_recovered_items(&f, &last.round.routes[1].items, &originals[5..]);
    let done = walk.progress();
    assert!(done.all_catalog_walks_clean());
    assert_eq!((done.charged_gets, done.remaining_gets), (2, Some(0)));
    assert_eq!(done.used.parts, 6);
    assert_eq!(
        done.used.bytes,
        originals[1].bytes.len() + originals[5].bytes.len()
    );
    assert_eq!(done.routes.len(), 2);
    for (route, (pair, cutoff, rows)) in done.routes.iter().zip([(B, 74, 2), (C, 59, 4)]) {
        assert_eq!((route.tablet_id, route.scope_id), pair);
        assert_eq!((route.through_ms, route.charged_rows), (cutoff, rows));
        assert_eq!((route.turns, route.charged_gets, route.verified), (2, 1, 1));
    }
    assert_eq!(d.recorded_parts(), 3); // A's earlier hit was untouched.
    calls.check(0, 3);

    // The same full policy still rechecks all three and retires only A's hit.
    let all = ArchiveBudget { parts: 12, ..TWO };
    let full = d
        .start_recovery_with_route_retention(100, &ages)
        .unwrap()
        .with_budget(all)
        .recheck_round(all)
        .unwrap();
    assert!(full.is_complete() && full.has_failures());
    assert_eq!(full.round.routes.len(), 3);
    let bad = &full.round.routes[1].items;
    assert_eq!(bad.len(), 1);
    assert_eq!(bad[0].meta, originals[0].meta);
    assert!(matches!(
        bad[0].outcome,
        ArchiveOutcome::Failed(ContractError::CorruptFormat(_))
    ));
    assert_eq!(d.recorded_parts(), 2);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    calls.check(0, 6);
    assert_eq!(fs::read(path).unwrap(), corrupt);
    let source = f
        .store
        .path()
        .join(l1_part_filename(originals[0].meta.part_id));
    assert_eq!(fs::read(source).unwrap(), originals[0].bytes);
    check_originals_intact(&f, &originals[1..].iter().collect::<Vec<_>>());
}

#[test]
fn validate_full_policy_and_selection_before_omitting_underflows() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[f.seal(A, i64::MIN, false), f.seal(B, i64::MIN, false)],
    );
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let mut d = session(&f, &tier, [C, A, B], ONE, [ONE; 3]);
    let now = i64::MIN + 10;
    let ages = [(B, 9), (C, u64::MAX), (A, 10)];
    {
        let _guard = f.pool.lock();
        for invalid in [
            &[(B, 9)][..],
            &[(B, 9), (C, 0), (A, 10)],
            &[(B, 9), (A, 10), (A, 11)],
            &[(B, 9), (OTHER, 10), (A, 10)],
        ] {
            assert!(matches!(
                d.start_recovery_subset_with_route_retention(now, invalid, &[B]),
                Err(ContractError::InvalidArgument(_))
            ));
        }
        for invalid in [&[][..], &[B, A, A], &[B, OTHER]] {
            assert!(matches!(
                d.start_recovery_subset_with_route_retention(now, &ages, invalid),
                Err(ContractError::InvalidArgument(_))
            ));
        }

        // A's exclusive cutoff lands on MIN, C's falls below it. B would
        // qualify but must not turn an empty walk into a full-policy scan.
        let mut empty = d
            .start_recovery_subset_with_route_retention(now, &ages, &[A, C])
            .unwrap()
            .with_budget_and_get_limit(ONE, 1);
        let round = empty.recheck_round(ONE).unwrap();
        assert!(round.is_complete() && round.round.routes.is_empty());
        assert_eq!(round.remaining, ONE);
        assert_eq!(round.remaining_gets, Some(1));
        assert!(empty.progress().routes.is_empty());
    }
    calls.check(0, 0);
    assert_eq!(d.recorded_parts(), 0);

    let mut mixed = d
        .start_recovery_subset_with_route_retention(now, &ages, &[B, A])
        .unwrap()
        .with_budget_and_get_limit(ONE, 1);
    let round = mixed.recheck_round(ONE).unwrap();
    assert!(round.is_complete() && !round.has_failures());
    assert_eq!(round.round.routes.len(), 1);
    assert_eq!(round.round.routes[0].through_ms, i64::MIN);
    check_recovered_items(&f, &round.round.routes[0].items, &originals[1..]);
    assert!(mixed.route_progress(A.0, A.1).is_none());
    assert_eq!(mixed.progress().routes.len(), 1);
    calls.check(0, 1);
}
