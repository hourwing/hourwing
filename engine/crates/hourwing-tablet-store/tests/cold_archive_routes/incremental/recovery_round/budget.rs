// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn reopened_budgeted_walk_handles_zero_budget_empty_pages_and_replenish_without_repeat_gets() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(C, 10, false),
            f.seal(A, 31, false),
            f.seal(A, 30, false),
            f.seal(OTHER, 10, false),
            f.seal(B, 40, true),
            f.seal(B, 20, false),
        ],
    );
    let f = reopen(f);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);

    // An all-underflow route-retention walk is already complete even under zero budget.
    {
        let mut empty_walk = d
            .start_recovery_with_route_retention(i64::MIN + 10, &[(B, 10), (A, u64::MAX)])
            .unwrap()
            .with_budget(ArchiveBudget::default());
        for invalid in [
            ArchiveBudget { parts: 0, ..TWO },
            ArchiveBudget { bytes: 0, ..TWO },
        ] {
            assert!(matches!(
                empty_walk.recheck_round(invalid),
                Err(ContractError::InvalidArgument(_))
            ));
        }
        assert!(!empty_walk.more());
        assert!(!empty_walk.budget_exhausted());
        assert_eq!(empty_walk.used(), ArchiveBudget::default());
        assert_eq!(empty_walk.remaining(), ArchiveBudget::default());
        assert_eq!(empty_walk.limit(), ArchiveBudget::default());
        assert_eq!(empty_walk.min_needed_bytes(), None);
        let _guard = f.pool.lock();
        let (done, delta) = measure_get(&tier, &calls, || empty_walk.recheck_round(TWO).unwrap());
        assert!(done.is_complete());
        assert!(!done.round.more);
        assert!(!done.budget_exhausted);
        assert!(!done.rows_exhausted);
        assert!(!done.bytes_exhausted);
        assert!(!done.has_failures());
        assert!(done.round.routes.is_empty());
        assert_eq!((done.round.charged_rows, done.round.charged_bytes), (0, 0));
        assert_delta(&delta, 0, 0);
    }

    // Zero row, zero byte and double-zero budgets perform no pool lock or I/O and never spin.
    for (zero, expect_rows, expect_bytes) in [
        (
            ArchiveBudget {
                parts: 0,
                bytes: LIMIT,
            },
            true,
            false,
        ),
        (
            ArchiveBudget {
                parts: LIMIT,
                bytes: 0,
            },
            false,
            true,
        ),
        (ArchiveBudget::default(), true, true),
    ] {
        let mut walk = d
            .start_recovery(&[(B, 40), (A, 30)])
            .unwrap()
            .with_budget(zero);
        for invalid in [
            ArchiveBudget { parts: 0, ..TWO },
            ArchiveBudget { bytes: 0, ..TWO },
        ] {
            assert!(matches!(
                walk.recheck_round(invalid),
                Err(ContractError::InvalidArgument(_))
            ));
        }
        assert!(walk.more());
        assert!(walk.budget_exhausted());
        assert_eq!(walk.used(), ArchiveBudget::default());
        assert_eq!(walk.remaining(), zero);
        assert_eq!(walk.limit(), zero);
        assert_eq!(walk.min_needed_bytes(), None);
        let _guard = f.pool.lock();
        for _ in 0..3 {
            let (paused, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
            assert!(paused.round.routes.is_empty());
            assert_eq!(
                (paused.round.charged_rows, paused.round.charged_bytes),
                (0, 0)
            );
            assert!(paused.round.more && !paused.is_complete());
            assert!(!paused.has_failures());
            assert!(paused.budget_exhausted);
            assert_eq!(paused.rows_exhausted, expect_rows);
            assert_eq!(paused.bytes_exhausted, expect_bytes);
            assert_eq!(paused.used, ArchiveBudget::default());
            assert_eq!(paused.remaining, zero);
            assert_delta(&delta, 0, 0);
        }
    }
    calls.check(0, 0);

    // Start from zero budget, replenish step-by-step across filtered empty pages and two routes.
    let mut walk = d
        .start_recovery(&[(B, 40), (A, 30)])
        .unwrap()
        .with_budget(ArchiveBudget::default());
    walk.add_budget(ArchiveBudget {
        parts: 2,
        bytes: LIMIT,
    })
    .unwrap();
    assert!(!walk.budget_exhausted());
    assert_eq!(
        walk.remaining(),
        ArchiveBudget {
            parts: 2,
            bytes: LIMIT,
        }
    );

    // Round 1: both routes hit filtered rows (C@10 for A, OTHER@10 for B) -> empty pages.
    let (empty, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_eq!(empty.round.routes.len(), 2);
    assert_eq!(
        (empty.round.charged_rows, empty.round.charged_bytes),
        (2, 0)
    );
    assert_delta(&delta, 0, 0);
    assert!(empty.round.more && !empty.is_complete());
    assert!(!empty.has_failures());
    assert!(empty.budget_exhausted && empty.rows_exhausted && !empty.bytes_exhausted);
    assert_eq!(empty.used, ArchiveBudget { parts: 2, bytes: 0 });
    assert_eq!(
        empty.remaining,
        ArchiveBudget {
            parts: 0,
            bytes: LIMIT,
        }
    );
    assert_eq!(
        walk.limit(),
        ArchiveBudget {
            parts: 2,
            bytes: LIMIT,
        }
    );
    assert!(empty
        .round
        .routes
        .iter()
        .all(|r| r.items.is_empty() && !r.deferred && matches!(r.more, Ok(true))));

    // Repeating without adding rows performs zero locks, scans or GETs.
    {
        let _guard = f.pool.lock();
        for _ in 0..2 {
            let (stalled, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
            assert!(stalled.round.routes.is_empty());
            assert_eq!(
                (stalled.round.charged_rows, stalled.round.charged_bytes),
                (0, 0)
            );
            assert!(stalled.budget_exhausted && stalled.rows_exhausted && !stalled.bytes_exhausted);
            assert_delta(&delta, 0, 0);
        }
    }

    // Round 2: replenish 2 rows only. A filters out newer A@31; B recovers B@40.
    walk.add_budget(ArchiveBudget { parts: 2, bytes: 0 })
        .unwrap();
    let (mid, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    let b40_bytes = originals[4].bytes.len();
    assert_eq!(
        (mid.round.charged_rows, mid.round.charged_bytes),
        (2, b40_bytes)
    );
    assert_delta(&delta, 1, b40_bytes);
    assert!(mid.round.more && !mid.is_complete());
    assert!(!mid.has_failures());
    assert!(mid.budget_exhausted && mid.rows_exhausted && !mid.bytes_exhausted);
    assert!(mid.round.routes[0].items.is_empty());
    check_recovered_items(&f, &mid.round.routes[1].items, &originals[4..5]);
    assert_eq!(
        mid.used,
        ArchiveBudget {
            parts: 4,
            bytes: b40_bytes,
        }
    );
    assert_eq!(
        mid.remaining,
        ArchiveBudget {
            parts: 0,
            bytes: LIMIT - b40_bytes,
        }
    );

    // Round 3: replenish the exact final 2 rows; completion is not reported as budget_exhausted.
    walk.add_budget(ArchiveBudget { parts: 2, bytes: 0 })
        .unwrap();
    let (last, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    let final_bytes = originals[2].bytes.len() + originals[5].bytes.len();
    assert_eq!(
        (last.round.charged_rows, last.round.charged_bytes),
        (2, final_bytes)
    );
    assert_delta(&delta, 2, final_bytes);
    assert!(last.is_complete() && !last.round.more);
    assert!(!last.budget_exhausted && !last.rows_exhausted && !last.bytes_exhausted);
    assert!(!last.has_failures());
    check_recovered_items(&f, &last.round.routes[0].items, &originals[2..3]);
    check_recovered_items(&f, &last.round.routes[1].items, &originals[5..6]);
    let total_bytes = b40_bytes + final_bytes;
    assert_eq!(
        last.used,
        ArchiveBudget {
            parts: 6,
            bytes: total_bytes,
        }
    );
    assert_eq!(
        last.remaining,
        ArchiveBudget {
            parts: 0,
            bytes: LIMIT - total_bytes,
        }
    );

    let (after, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert!(after.is_complete() && !after.budget_exhausted && after.round.routes.is_empty());
    assert_delta(&delta, 0, 0);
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
fn one_byte_shortfall_preserves_progress_without_false_failure_or_repeat_gets() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(A, 10, false),
            f.seal(A, 20, true),
            f.seal(B, 10, false),
            f.seal(B, 20, false),
        ],
    );
    let bytes_a1 = originals[0].bytes.len();
    let bytes_a2 = originals[1].bytes.len();
    let bytes_b1 = originals[2].bytes.len();
    let bytes_b2 = originals[3].bytes.len();
    assert!(bytes_a2 > bytes_b2);
    let f = reopen(f);

    // 1. Mid-page 1-byte shortfall on a single route recovers a1, preserves cursor before a2
    //    without marking a2 failed, refuses to spin, and finishes after +1 byte with 0 repeat GETs.
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
        let mut walk = d
            .start_recovery(&[(A, 20)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 3,
                bytes: bytes_a1 + bytes_a2 - 1,
            });

        let (first, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_eq!(first.round.routes.len(), 1);
        assert_eq!(
            (first.round.charged_rows, first.round.charged_bytes),
            (2, bytes_a1)
        );
        assert_delta(&delta, 1, bytes_a1);
        assert!(first.round.routes[0].deferred);
        assert!(matches!(first.round.routes[0].more, Ok(true)));
        check_recovered_items(&f, &first.round.routes[0].items, &originals[0..1]);
        assert!(!first.has_failures());
        assert!(first.round.more && first.budget_exhausted && first.bytes_exhausted);
        assert!(!first.rows_exhausted);
        assert_eq!(
            first.used,
            ArchiveBudget {
                parts: 2,
                bytes: bytes_a1,
            }
        );
        assert_eq!(
            first.remaining,
            ArchiveBudget {
                parts: 1,
                bytes: bytes_a2 - 1,
            }
        );
        assert_eq!(walk.min_needed_bytes(), Some(bytes_a2));

        {
            let _guard = f.pool.lock();
            for _ in 0..3 {
                let (stalled, delta) =
                    measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
                assert!(stalled.round.routes.is_empty());
                assert_eq!(
                    (stalled.round.charged_rows, stalled.round.charged_bytes),
                    (0, 0)
                );
                assert!(stalled.budget_exhausted && stalled.bytes_exhausted);
                assert!(!stalled.rows_exhausted && !stalled.has_failures());
                assert_delta(&delta, 0, 0);
            }
        }

        walk.add_budget(ArchiveBudget { parts: 0, bytes: 1 })
            .unwrap();
        assert!(!walk.budget_exhausted());
        assert_eq!(walk.min_needed_bytes(), None);

        let (second, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert!(second.is_complete() && !second.budget_exhausted && !second.has_failures());
        assert_eq!(
            (second.round.charged_rows, second.round.charged_bytes),
            (1, bytes_a2)
        );
        assert_delta(&delta, 1, bytes_a2);
        check_recovered_items(&f, &second.round.routes[0].items, &originals[1..2]);
        assert_eq!(
            second.used,
            ArchiveBudget {
                parts: 3,
                bytes: bytes_a1 + bytes_a2,
            }
        );
        assert_eq!(second.remaining, ArchiveBudget::default());
        assert_eq!(d.recorded_parts(), 2);
        calls.check(0, 2);
    }

    // 2. Cross-route 1-byte shortfall: large a2 defers while smaller b2 still recovers;
    //    insufficient top-up keeps zero-I/O protection until exact shortfall is supplied.
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
        let mut walk = d
            .start_recovery(&[(A, 20), (B, 20)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 10,
                bytes: bytes_a1 + bytes_b1 + bytes_a2 - 1,
            });

        let (r1, d1) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_eq!(
            (r1.round.charged_rows, r1.round.charged_bytes),
            (2, bytes_a1 + bytes_b1)
        );
        assert_delta(&d1, 2, bytes_a1 + bytes_b1);
        assert!(r1.round.more && !r1.budget_exhausted && !r1.has_failures());
        check_recovered_items(&f, &r1.round.routes[0].items, &originals[0..1]);
        check_recovered_items(&f, &r1.round.routes[1].items, &originals[2..3]);

        // Round 2: A defers at 1-byte shortfall (no failure); B still fits and finishes.
        let (r2, d2) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_eq!(r2.round.routes.len(), 2);
        assert_eq!(
            (r2.round.charged_rows, r2.round.charged_bytes),
            (2, bytes_b2)
        );
        assert_delta(&d2, 1, bytes_b2);
        let turn_a = &r2.round.routes[0];
        assert!(turn_a.deferred && turn_a.items.is_empty() && turn_a.charged_bytes == 0);
        assert!(matches!(turn_a.more, Ok(true)));
        let turn_b = &r2.round.routes[1];
        assert!(!turn_b.deferred && matches!(turn_b.more, Ok(false)));
        check_recovered_items(&f, &turn_b.items, &originals[3..4]);
        assert!(!r2.has_failures());
        assert!(r2.round.more && r2.budget_exhausted && r2.bytes_exhausted && !r2.rows_exhausted);
        assert_eq!(walk.min_needed_bytes(), Some(bytes_a2));

        // Partial replenishment still below a2 must remain non-spinning with zero locks/GETs.
        walk.add_budget(ArchiveBudget { parts: 0, bytes: 1 })
            .unwrap();
        assert!(walk.budget_exhausted());
        assert_eq!(walk.min_needed_bytes(), Some(bytes_a2));
        {
            let _guard = f.pool.lock();
            let (stalled, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
            assert!(stalled.round.routes.is_empty());
            assert_eq!(
                (stalled.round.charged_rows, stalled.round.charged_bytes),
                (0, 0)
            );
            assert!(stalled.budget_exhausted && stalled.bytes_exhausted);
            assert_delta(&delta, 0, 0);
        }

        let shortfall = bytes_a2 - walk.remaining().bytes;
        assert_eq!(shortfall, bytes_b2);
        walk.add_budget(ArchiveBudget {
            parts: 0,
            bytes: shortfall,
        })
        .unwrap();
        assert!(!walk.budget_exhausted());

        let (r3, d3) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert!(r3.is_complete() && !r3.budget_exhausted && !r3.has_failures());
        assert_eq!(
            (r3.round.charged_rows, r3.round.charged_bytes),
            (1, bytes_a2)
        );
        assert_delta(&d3, 1, bytes_a2);
        check_recovered_items(&f, &r3.round.routes[0].items, &originals[1..2]);
        assert_eq!(d.recorded_parts(), 4);
        assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
        let recovered = tier.object_stats().unwrap();
        page(&mut d, A, false);
        page(&mut d, B, false);
        assert_eq!(tier.object_stats().unwrap(), recovered);
        calls.check(0, 4);
    }

    check_originals_intact(&f, &originals.iter().collect::<Vec<_>>());
}

#[test]
fn cross_route_budget_distinguishes_item_failures_deducts_failed_gets_and_rotates() {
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
    let missing_bytes = f.len(&missing);
    let good_bytes = originals[1].bytes.len();
    let per_round = ArchiveBudget {
        parts: 6,
        bytes: LIMIT,
    };
    // Total byte budget is 1 byte short for OTHER *after* deducting B's failed GET.
    let mut walk = d
        .start_recovery(&[(A, 20), (B, 10), (OTHER, 10)])
        .unwrap()
        .with_budget(ArchiveBudget {
            parts: 10,
            bytes: missing_bytes + good_bytes - 1,
        });

    let round = walk.recheck_round(per_round).unwrap();
    assert_eq!(round.round.routes.len(), 3);
    assert_eq!(
        (round.round.charged_rows, round.round.charged_bytes),
        (5, missing_bytes)
    );
    assert!(round.has_failures());
    assert!(round.round.more && round.budget_exhausted && round.bytes_exhausted);
    assert!(!round.rows_exhausted);

    // A's uncommitted part fails genuinely (never misclassified as byte-deferred).
    let blocked = &round.round.routes[0];
    assert!(!blocked.deferred && matches!(blocked.more, Ok(false)));
    assert_eq!(blocked.charged_bytes, 0);
    assert_eq!(blocked.items[0].meta, m);
    assert!(matches!(
        blocked.items[0].outcome,
        ArchiveOutcome::Failed(ContractError::InvalidArgument(
            "cold recovery part awaiting committed visibility"
        ))
    ));

    // B's missing object issues one failed GET and really deducts its encoded bytes.
    let failed = &round.round.routes[1];
    assert!(!failed.deferred && matches!(failed.more, Ok(false)));
    assert_eq!(failed.charged_bytes, missing_bytes);
    assert_eq!(failed.items[0].meta, missing);
    assert!(matches!(
        failed.items[0].outcome,
        ArchiveOutcome::Failed(ContractError::StorageIo(_))
    ));

    // OTHER defers cleanly at 1-byte shortfall after B's real deduction.
    let deferred = &round.round.routes[2];
    assert!(deferred.deferred && matches!(deferred.more, Ok(true)));
    assert!(deferred.items.is_empty());
    assert_eq!(deferred.charged_bytes, 0);
    assert_eq!(
        round.used,
        ArchiveBudget {
            parts: 5,
            bytes: missing_bytes,
        }
    );
    assert_eq!(
        round.remaining,
        ArchiveBudget {
            parts: 5,
            bytes: good_bytes - 1,
        }
    );
    assert_eq!(walk.min_needed_bytes(), Some(good_bytes));
    assert_eq!(tier.object_stats().unwrap().recovery_gets.io_failures, 1);
    calls.check(0, 1);

    // Overflowing replenishment is rejected atomically without altering remaining budget.
    for overflow in [
        ArchiveBudget {
            parts: usize::MAX,
            bytes: 0,
        },
        ArchiveBudget {
            parts: 0,
            bytes: usize::MAX,
        },
    ] {
        assert!(matches!(
            walk.add_budget(overflow),
            Err(ContractError::InvalidArgument(_))
        ));
    }
    assert_eq!(walk.remaining(), round.remaining);

    // Anti-spin check under pool lock before replenishing +1 byte.
    {
        let _guard = f.pool.lock();
        let (stalled, delta) =
            measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
        assert!(stalled.round.routes.is_empty());
        assert!(stalled.budget_exhausted && stalled.bytes_exhausted && !stalled.has_failures());
        assert_delta(&delta, 0, 0);
    }

    // +1 byte unblocks OTHER only; A and B finished and are not re-probed.
    walk.add_budget(ArchiveBudget { parts: 0, bytes: 1 })
        .unwrap();
    let (resumed, delta) = measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
    assert!(resumed.is_complete() && !resumed.budget_exhausted && !resumed.has_failures());
    assert_eq!(resumed.round.routes.len(), 1);
    assert_eq!(
        (
            resumed.round.routes[0].tablet_id,
            resumed.round.routes[0].scope_id
        ),
        OTHER
    );
    assert_eq!(
        (resumed.round.charged_rows, resumed.round.charged_bytes),
        (2, good_bytes)
    );
    assert_delta(&delta, 1, good_bytes);
    check_recovered_items(&f, &resumed.round.routes[0].items, &originals[1..2]);
    assert_eq!(d.recorded_parts(), 1);
    assert_eq!(
        traffic(&calls),
        ArchiveBudget {
            parts: 2,
            bytes: missing_bytes + good_bytes,
        }
    );
    calls.check(0, 2);
    check_originals_intact(&f, &[&originals[0], &originals[1]]);
}

#[test]
fn within_round_byte_limit_rotates_without_total_exhaustion_on_route_retention_walk() {
    let f = Fixture::new();
    let now_ms = 100;
    let retentions = [(B, 25), (A, 10)];
    let a_old = f.seal(A, 70, false);
    let a_edge = f.seal(A, 90, false); // Exactly at A's cutoff (100 - 10).
    let b_old = f.seal(B, 74, true);
    let b_edge = f.seal(B, 75, false); // Exactly at B's cutoff (100 - 25).
    let originals = archive_direct(&f, &[a_old, a_edge, b_old, b_edge]);
    let f = reopen(f);

    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
    let bytes_a = originals[0].bytes.len();
    let bytes_b = originals[2].bytes.len();
    let per_round = ArchiveBudget {
        parts: 2,
        bytes: bytes_a + bytes_b - 1,
    };
    let mut walk = d
        .start_recovery_with_route_retention(now_ms, &retentions)
        .unwrap()
        .with_budget(ArchiveBudget {
            parts: 10,
            bytes: bytes_a + bytes_b + 1,
        });

    // Round 1 hits only the per-round byte cap; total budget still covers B, so budget_exhausted is false.
    let (r1, d1) = measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
    assert_eq!(
        (r1.round.charged_rows, r1.round.charged_bytes),
        (2, bytes_a)
    );
    assert_delta(&d1, 1, bytes_a);
    assert!(r1.round.more && !r1.budget_exhausted && !r1.bytes_exhausted && !r1.has_failures());
    check_recovered_items(&f, &r1.round.routes[0].items, &originals[0..1]);
    assert!(r1.round.routes[1].deferred && r1.round.routes[1].items.is_empty());

    // Round 2 needs no replenishment: deferred B runs first, then A consumes its at-cutoff tail.
    let (r2, d2) = measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
    assert_eq!(
        (r2.round.charged_rows, r2.round.charged_bytes),
        (2, bytes_b)
    );
    assert_delta(&d2, 1, bytes_b);
    assert!(r2.round.more && !r2.budget_exhausted && !r2.has_failures());
    assert_eq!(
        (r2.round.routes[0].tablet_id, r2.round.routes[0].scope_id),
        B
    );
    check_recovered_items(&f, &r2.round.routes[0].items, &originals[2..3]);
    assert_eq!(
        (r2.round.routes[1].tablet_id, r2.round.routes[1].scope_id),
        A
    );
    assert!(r2.round.routes[1].items.is_empty() && matches!(r2.round.routes[1].more, Ok(false)));

    // Round 3 finishes B's at-cutoff tail without reading b_edge.
    let (r3, d3) = measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
    assert!(r3.is_complete() && !r3.budget_exhausted && !r3.has_failures());
    assert_eq!((r3.round.charged_rows, r3.round.charged_bytes), (1, 0));
    assert_delta(&d3, 0, 0);
    assert!(r3.round.routes[0].items.is_empty() && matches!(r3.round.routes[0].more, Ok(false)));
    assert_eq!(
        r3.used,
        ArchiveBudget {
            parts: 5,
            bytes: bytes_a + bytes_b,
        }
    );
    assert_eq!(r3.remaining, ArchiveBudget { parts: 5, bytes: 1 });
    assert_eq!(d.recorded_parts(), 2);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());

    let recovered = tier.object_stats().unwrap();
    let rescan = run_background_until_clean(&mut d, &[A, B], now_ms, &retentions);
    assert!(rescan.is_empty());
    assert_eq!(tier.object_stats().unwrap(), recovered);
    calls.check(0, 2);
    check_originals_intact(&f, &originals.iter().collect::<Vec<_>>());
}
