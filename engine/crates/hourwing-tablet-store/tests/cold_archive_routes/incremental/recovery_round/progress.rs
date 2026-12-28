// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::atomic::AtomicBool;

#[derive(Clone, Copy, Debug)]
struct ExpectedRoute {
    route: Route,
    through_ms: i64,
    turns: usize,
    charged_rows: usize,
    charged_bytes: usize,
    verified: usize,
    verified_bytes: usize,
    failed: usize,
    stale: usize,
    deferred: usize,
    catalog_done: bool,
    route_failed: bool,
}

impl ExpectedRoute {
    fn new(route: Route, through_ms: i64) -> Self {
        Self {
            route,
            through_ms,
            turns: 0,
            charged_rows: 0,
            charged_bytes: 0,
            verified: 0,
            verified_bytes: 0,
            failed: 0,
            stale: 0,
            deferred: 0,
            catalog_done: false,
            route_failed: false,
        }
    }

    fn is_pending(&self) -> bool {
        !self.catalog_done && !self.route_failed
    }

    fn unconfirmed(&self) -> usize {
        self.failed + self.stale
    }

    fn has_failures(&self) -> bool {
        self.route_failed || self.failed != 0 || self.stale != 0
    }

    fn catalog_walk_clean(&self) -> bool {
        self.catalog_done && !self.has_failures()
    }
}

struct TurnObservation<'a> {
    route: Route,
    through_ms: i64,
    charged_rows: usize,
    charged_bytes: usize,
    deferred: bool,
    items: &'a [ArchiveCompletion],
    more: &'a hourwing_tablet_contract::Result<bool>,
}

struct ExpectedWalk {
    routes: Vec<ExpectedRoute>,
}

impl ExpectedWalk {
    fn new(entries: &[(Route, i64)]) -> Self {
        Self {
            routes: entries
                .iter()
                .map(|&(route, through_ms)| ExpectedRoute::new(route, through_ms))
                .collect(),
        }
    }

    fn route(&self, target: Route) -> &ExpectedRoute {
        self.routes
            .iter()
            .find(|entry| entry.route == target)
            .expect("missing expected route")
    }

    fn route_mut(&mut self, target: Route) -> &mut ExpectedRoute {
        self.routes
            .iter_mut()
            .find(|entry| entry.route == target)
            .expect("unexpected participating route in turn")
    }

    fn record_turn(&mut self, turn: TurnObservation<'_>) {
        let entry = self.route_mut(turn.route);
        assert_eq!(entry.through_ms, turn.through_ms);
        assert!(entry.is_pending());
        entry.turns += 1;
        entry.charged_rows += turn.charged_rows;
        entry.charged_bytes += turn.charged_bytes;
        if turn.deferred {
            entry.deferred += 1;
        }
        for item in turn.items {
            match &item.outcome {
                ArchiveOutcome::Archived(part) => {
                    entry.verified += 1;
                    entry.verified_bytes += part.bytes();
                }
                ArchiveOutcome::Failed(_) => entry.failed += 1,
                ArchiveOutcome::Stale => entry.stale += 1,
            }
        }
        match turn.more {
            Ok(true) => {}
            Ok(false) => entry.catalog_done = true,
            Err(_) => entry.route_failed = true,
        }
    }
}

macro_rules! record_round_events {
    ($expected:expr, $round:expr) => {{
        for turn in &$round.round.routes {
            $expected.record_turn(TurnObservation {
                route: (turn.tablet_id, turn.scope_id),
                through_ms: turn.through_ms,
                charged_rows: turn.charged_rows,
                charged_bytes: turn.charged_bytes,
                deferred: turn.deferred,
                items: &turn.items,
                more: &turn.more,
            });
        }
    }};
}

macro_rules! assert_walk_progress {
    ($walk:expr, $expected:expr, $excluded:expr) => {{
        let snap = $walk.progress();
        assert_eq!(snap.used, $walk.used());
        assert_eq!(snap.remaining, $walk.remaining());
        assert_eq!(snap.limit, $walk.limit());
        assert_eq!(snap.more, $walk.more());
        assert_eq!(snap.is_complete(), !$walk.more());
        assert_eq!(snap.budget_exhausted, $walk.budget_exhausted());
        assert_eq!(snap.min_needed_bytes, $walk.min_needed_bytes());
        assert_eq!(snap.routes.len(), $expected.routes.len());

        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        let mut total_verified = 0usize;
        let mut total_verified_bytes = 0usize;
        let mut total_failed = 0usize;
        let mut total_stale = 0usize;
        let mut total_deferred = 0usize;
        let mut all_catalog_done = true;
        let mut any_failures = false;
        let mut all_clean = true;

        for (actual, want) in snap.routes.iter().zip($expected.routes.iter()) {
            let direct = $walk
                .route_progress(want.route.0, want.route.1)
                .expect("participating route must have progress");
            assert_eq!(*actual, direct);
            assert_eq!(snap.route(want.route.0, want.route.1), Some(direct));
            assert_eq!((actual.tablet_id, actual.scope_id), want.route);
            assert_eq!(actual.through_ms, want.through_ms);
            assert_eq!(actual.turns, want.turns);
            assert_eq!(actual.charged_rows, want.charged_rows);
            assert_eq!(actual.charged_bytes, want.charged_bytes);
            assert_eq!(actual.verified, want.verified);
            assert_eq!(actual.verified_bytes, want.verified_bytes);
            assert!(actual.verified_bytes <= actual.charged_bytes);
            assert_eq!(actual.failed, want.failed);
            assert_eq!(actual.stale, want.stale);
            assert_eq!(actual.deferred, want.deferred);
            assert_eq!(actual.catalog_done, want.catalog_done);
            assert_eq!(actual.route_failed, want.route_failed);
            assert_eq!(actual.is_catalog_done(), want.catalog_done);
            assert_eq!(actual.is_route_failed(), want.route_failed);
            assert_eq!(actual.is_pending(), want.is_pending());
            assert_eq!(actual.is_waiting_budget(), actual.waiting_budget);
            assert_eq!(actual.unconfirmed(), want.unconfirmed());
            assert_eq!(actual.has_failures(), want.has_failures());
            assert_eq!(actual.catalog_walk_clean(), want.catalog_walk_clean());
            if !actual.is_pending() {
                assert!(!actual.waiting_budget);
                assert!(!actual.rows_exhausted);
                assert!(!actual.bytes_exhausted);
                assert_eq!(actual.min_needed_bytes, None);
            } else {
                assert_eq!(
                    actual.waiting_budget,
                    actual.rows_exhausted || actual.bytes_exhausted
                );
                assert_eq!(actual.rows_exhausted, $walk.remaining().parts == 0);
            }

            total_rows += actual.charged_rows;
            total_bytes += actual.charged_bytes;
            total_verified += actual.verified;
            total_verified_bytes += actual.verified_bytes;
            total_failed += actual.failed;
            total_stale += actual.stale;
            total_deferred += actual.deferred;
            all_catalog_done &= want.catalog_done;
            any_failures |= want.has_failures();
            all_clean &= want.catalog_walk_clean();
        }

        assert_eq!(total_rows, $walk.used().parts);
        assert_eq!(total_bytes, $walk.used().bytes);
        assert_eq!(snap.verified(), total_verified);
        assert_eq!(snap.verified_bytes(), total_verified_bytes);
        assert_eq!(snap.failed(), total_failed);
        assert_eq!(snap.stale(), total_stale);
        assert_eq!(snap.unconfirmed(), total_failed + total_stale);
        assert_eq!(snap.deferred(), total_deferred);
        assert_eq!(snap.all_catalog_done(), all_catalog_done);
        assert_eq!(snap.has_failures(), any_failures);
        assert_eq!(snap.all_catalog_walks_clean(), all_clean);

        for &(tablet, scope) in $excluded {
            assert_eq!($walk.route_progress(tablet, scope), None);
            assert_eq!(snap.route(tablet, scope), None);
        }
        snap
    }};
}

#[test]
fn multi_route_progress_isolates_non_participating_routes_and_tracks_replenish_without_reset() {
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
    let a30_bytes = originals[2].bytes.len();
    let b40_bytes = originals[4].bytes.len();
    let b20_bytes = originals[5].bytes.len();
    let f = reopen(f);

    let (tier, calls) = counted(f.directory(), LIMIT);
    let tier = tier.with_object_stats();
    // Register C too so we prove a registered non-participating route never leaks.
    let mut d = session(&f, &tier, [A, B, C], ONE, [TWO, TWO, TWO]);

    // 1. All-underflow route-retention walk has zero participating routes and never leaks any.
    {
        let mut empty_walk = d
            .start_recovery_with_route_retention(i64::MIN + 10, &[(C, 10), (B, 10), (A, u64::MAX)])
            .unwrap()
            .with_budget(ArchiveBudget::default());
        let expected = ExpectedWalk::new(&[]);
        let before = assert_walk_progress!(empty_walk, expected, &[A, B, C, OTHER]);
        assert!(before.is_complete() && before.all_catalog_done() && !before.has_failures());
        assert!(before.all_catalog_walks_clean() && !before.budget_exhausted);
        let _guard = f.pool.lock();
        let (done, delta) = measure_get(&tier, &calls, || empty_walk.recheck_round(TWO).unwrap());
        assert!(done.is_complete() && done.round.routes.is_empty());
        assert_delta(&delta, 0, 0);
        assert_eq!(empty_walk.progress(), before);
    }

    // 2. Partial-underflow route-retention walk tracks only participating route B.
    {
        let partial_walk = d
            .start_recovery_with_route_retention(20, &[(C, u64::MAX), (B, 10), (A, u64::MAX)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 1,
                bytes: LIMIT,
            });
        let expected = ExpectedWalk::new(&[(B, 9)]);
        let snap = assert_walk_progress!(partial_walk, expected, &[A, C, OTHER]);
        assert!(!snap.is_complete() && !snap.budget_exhausted);
        let slot_b = partial_walk.route_progress(B.0, B.1).unwrap();
        assert!(slot_b.is_pending() && !slot_b.waiting_budget);
    }

    // 3. Multi-route walk on [A, B] (input out of registration order): C and OTHER stay absent.
    let mut walk = d
        .start_recovery(&[(B, 40), (A, 30)])
        .unwrap()
        .with_budget(ArchiveBudget::default());
    let mut expected = ExpectedWalk::new(&[(A, 30), (B, 40)]);
    let initial = assert_walk_progress!(walk, expected, &[C, OTHER]);
    assert!(!initial.is_complete() && initial.budget_exhausted);
    assert!(initial.rows_exhausted && initial.bytes_exhausted);
    for route in [A, B] {
        let slot = walk.route_progress(route.0, route.1).unwrap();
        assert!(slot.waiting_budget && slot.rows_exhausted && slot.bytes_exhausted);
        assert_eq!(slot.min_needed_bytes, None);
    }

    // Invalid per-round budgets and stalled no-progress calls never mutate or double-charge.
    for invalid in [
        ArchiveBudget { parts: 0, ..TWO },
        ArchiveBudget { bytes: 0, ..TWO },
    ] {
        assert!(matches!(
            walk.recheck_round(invalid),
            Err(ContractError::InvalidArgument(_))
        ));
    }
    assert_eq!(walk.progress(), initial);
    {
        let _guard = f.pool.lock();
        for _ in 0..3 {
            let (paused, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
            assert!(paused.round.routes.is_empty() && paused.budget_exhausted);
            assert_delta(&delta, 0, 0);
            assert_eq!(walk.progress(), initial);
        }
    }

    // Adding only rows keeps bytes_exhausted; adding bytes unblocks both without resetting state.
    walk.add_budget(ArchiveBudget { parts: 2, bytes: 0 })
        .unwrap();
    let rows_only = assert_walk_progress!(walk, expected, &[C, OTHER]);
    assert!(rows_only.budget_exhausted && !rows_only.rows_exhausted && rows_only.bytes_exhausted);
    for route in [A, B] {
        let slot = walk.route_progress(route.0, route.1).unwrap();
        assert!(slot.waiting_budget && !slot.rows_exhausted && slot.bytes_exhausted);
    }

    walk.add_budget(ArchiveBudget {
        parts: 0,
        bytes: LIMIT,
    })
    .unwrap();
    let ready = assert_walk_progress!(walk, expected, &[C, OTHER]);
    assert!(!ready.budget_exhausted);
    for route in [A, B] {
        let slot = walk.route_progress(route.0, route.1).unwrap();
        assert!(!slot.waiting_budget && !slot.rows_exhausted && !slot.bytes_exhausted);
    }

    // Round 1: both routes examine filtered rows only (C@10, OTHER@10) and hit row exhaustion.
    let (r1, d1) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_delta(&d1, 0, 0);
    record_round_events!(expected, r1);
    let snap1 = assert_walk_progress!(walk, expected, &[C, OTHER]);
    assert!(snap1.budget_exhausted && snap1.rows_exhausted && !snap1.bytes_exhausted);
    for route in [A, B] {
        let slot = walk.route_progress(route.0, route.1).unwrap();
        assert_eq!(
            (slot.turns, slot.charged_rows, slot.charged_bytes),
            (1, 1, 0)
        );
        assert!(slot.waiting_budget && slot.rows_exhausted && !slot.bytes_exhausted);
    }

    // Stalled calls under pool lock do not advance turns or double-charge rows.
    {
        let _guard = f.pool.lock();
        for _ in 0..2 {
            let (stalled, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
            assert!(stalled.round.routes.is_empty());
            assert_delta(&delta, 0, 0);
            assert_eq!(walk.progress(), snap1);
        }
    }

    // Replenish 2 rows: counters must not reset while waiting_budget clears.
    walk.add_budget(ArchiveBudget { parts: 2, bytes: 0 })
        .unwrap();
    let after_topup1 = assert_walk_progress!(walk, expected, &[C, OTHER]);
    assert!(!after_topup1.budget_exhausted);
    for route in [A, B] {
        let slot = walk.route_progress(route.0, route.1).unwrap();
        assert_eq!(
            (slot.turns, slot.charged_rows, slot.charged_bytes),
            (1, 1, 0)
        );
        assert!(!slot.waiting_budget && !slot.rows_exhausted);
    }

    // Round 2: A filters A@31; B verifies B@40. Both wait for rows again.
    let (r2, d2) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_delta(&d2, 1, b40_bytes);
    check_recovered_items(&f, &r2.round.routes[1].items, &originals[4..5]);
    record_round_events!(expected, r2);
    let snap2 = assert_walk_progress!(walk, expected, &[C, OTHER]);
    assert!(snap2.budget_exhausted && snap2.rows_exhausted && !snap2.bytes_exhausted);
    let slot_a2 = walk.route_progress(A.0, A.1).unwrap();
    let slot_b2 = walk.route_progress(B.0, B.1).unwrap();
    assert_eq!(
        (
            slot_a2.turns,
            slot_a2.charged_rows,
            slot_a2.charged_bytes,
            slot_a2.verified
        ),
        (2, 2, 0, 0)
    );
    assert_eq!(
        (
            slot_b2.turns,
            slot_b2.charged_rows,
            slot_b2.charged_bytes,
            slot_b2.verified,
            slot_b2.verified_bytes
        ),
        (2, 2, b40_bytes, 1, b40_bytes)
    );

    // Round 3: exact 2-row topup finishes both routes; remaining.parts == 0 must not look waiting.
    walk.add_budget(ArchiveBudget { parts: 2, bytes: 0 })
        .unwrap();
    assert_walk_progress!(walk, expected, &[C, OTHER]);
    let (r3, d3) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
    assert_delta(&d3, 2, a30_bytes + b20_bytes);
    check_recovered_items(&f, &r3.round.routes[0].items, &originals[2..3]);
    check_recovered_items(&f, &r3.round.routes[1].items, &originals[5..6]);
    record_round_events!(expected, r3);
    let final_snap = assert_walk_progress!(walk, expected, &[C, OTHER]);
    assert!(final_snap.is_complete() && final_snap.all_catalog_done());
    assert!(!final_snap.has_failures() && final_snap.all_catalog_walks_clean());
    assert!(!final_snap.budget_exhausted && final_snap.remaining.parts == 0);
    assert_eq!(final_snap.verified(), 3);
    assert_eq!(
        final_snap.verified_bytes(),
        a30_bytes + b40_bytes + b20_bytes
    );
    assert_eq!(expected.route(A).verified, 1);
    assert_eq!(expected.route(B).verified, 2);

    // Post-completion calls under pool lock do zero work and preserve final progress exactly.
    {
        let _guard = f.pool.lock();
        let (done, delta) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert!(done.is_complete() && done.round.routes.is_empty());
        assert_delta(&delta, 0, 0);
        assert_eq!(walk.progress(), final_snap);
    }
    assert_eq!(d.recorded_parts(), 3);
    calls.check(0, 3);
    check_originals_intact(&f, &originals.iter().collect::<Vec<_>>());
}

#[test]
fn one_byte_shortfall_tracks_per_route_budget_wait_neighbor_progress_and_exact_topup() {
    let f = Fixture::new();
    let originals = archive_direct(
        &f,
        &[
            f.seal(A, 10, false),
            f.seal(A, 20, true),
            f.seal(B, 10, false),
            f.seal(B, 20, false),
            f.seal(B, 30, false),
        ],
    );
    let bytes_a1 = originals[0].bytes.len();
    let bytes_a2 = originals[1].bytes.len();
    let bytes_b1 = originals[2].bytes.len();
    let bytes_b2 = originals[3].bytes.len();
    assert!(bytes_a2 > bytes_b2 + 1);
    let f = reopen(f);

    // 1. Cross-route 1-byte shortfall: A defers and enters waiting_budget while neighbor B keeps
    //    advancing across another round; skipping A never double-charges or re-increments deferred.
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B, C], ONE, [TWO, TWO, TWO]);
        let mut walk = d
            .start_recovery(&[(A, 20), (B, 20)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 10,
                bytes: bytes_a1 + bytes_b1 + bytes_a2 - 1,
            });
        let mut expected = ExpectedWalk::new(&[(A, 20), (B, 20)]);
        assert_walk_progress!(walk, expected, &[C, OTHER]);

        let (r1, d1) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_delta(&d1, 2, bytes_a1 + bytes_b1);
        record_round_events!(expected, r1);
        let snap1 = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(!snap1.budget_exhausted);

        // Round 2: A defers at 1-byte shortfall; B recovers b2 and still has B@30 left.
        let (r2, d2) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_delta(&d2, 1, bytes_b2);
        record_round_events!(expected, r2);
        let snap2 = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(!snap2.budget_exhausted);
        assert_eq!(snap2.min_needed_bytes, None);
        let a_after_r2 = walk.route_progress(A.0, A.1).unwrap();
        let b_after_r2 = walk.route_progress(B.0, B.1).unwrap();
        assert_eq!(
            (
                a_after_r2.turns,
                a_after_r2.charged_rows,
                a_after_r2.charged_bytes,
                a_after_r2.verified,
                a_after_r2.deferred
            ),
            (2, 2, bytes_a1, 1, 1)
        );
        assert!(
            a_after_r2.waiting_budget && a_after_r2.bytes_exhausted && !a_after_r2.rows_exhausted
        );
        assert_eq!(a_after_r2.min_needed_bytes, Some(bytes_a2));
        assert!(!a_after_r2.has_failures());
        assert!(b_after_r2.is_pending() && !b_after_r2.waiting_budget && b_after_r2.deferred == 0);

        // Round 3 without topup: A is skipped while B consumes filtered B@30 and finishes cleanly.
        let (r3, d3) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_eq!(r3.round.routes.len(), 1);
        assert_delta(&d3, 0, 0);
        record_round_events!(expected, r3);
        let snap3 = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(snap3.budget_exhausted && snap3.bytes_exhausted && !snap3.rows_exhausted);
        assert_eq!(snap3.min_needed_bytes, Some(bytes_a2));
        assert_eq!(walk.route_progress(A.0, A.1).unwrap(), a_after_r2);
        let b_done = walk.route_progress(B.0, B.1).unwrap();
        assert!(b_done.catalog_done && !b_done.route_failed && b_done.catalog_walk_clean());
        assert_eq!(
            (
                b_done.turns,
                b_done.charged_rows,
                b_done.charged_bytes,
                b_done.verified
            ),
            (3, 3, bytes_b1 + bytes_b2, 2)
        );

        // Partial topup (+1 byte) still leaves A waiting and non-spinning with zero extra charges.
        walk.add_budget(ArchiveBudget { parts: 0, bytes: 1 })
            .unwrap();
        let partial_topup = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(partial_topup.budget_exhausted && partial_topup.bytes_exhausted);
        assert_eq!(
            walk.route_progress(A.0, A.1).unwrap().min_needed_bytes,
            Some(bytes_a2)
        );
        {
            let _guard = f.pool.lock();
            for _ in 0..2 {
                let (stalled, delta) =
                    measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
                assert!(stalled.round.routes.is_empty());
                assert_delta(&delta, 0, 0);
                assert_eq!(walk.progress(), partial_topup);
            }
        }

        // Supply the exact remaining shortfall: waiting_budget clears, deferred=1 is preserved.
        let shortfall = bytes_a2 - walk.remaining().bytes;
        assert_eq!(shortfall, bytes_b2);
        walk.add_budget(ArchiveBudget {
            parts: 0,
            bytes: shortfall,
        })
        .unwrap();
        let unblocked = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(!unblocked.budget_exhausted);
        let a_ready = walk.route_progress(A.0, A.1).unwrap();
        assert!(!a_ready.waiting_budget && !a_ready.bytes_exhausted);
        assert_eq!(a_ready.min_needed_bytes, None);
        assert_eq!(
            (
                a_ready.turns,
                a_ready.charged_rows,
                a_ready.charged_bytes,
                a_ready.deferred
            ),
            (2, 2, bytes_a1, 1)
        );

        // Round 4 finishes A without revisiting B.
        let (r4, d4) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_eq!(r4.round.routes.len(), 1);
        assert_delta(&d4, 1, bytes_a2);
        check_recovered_items(&f, &r4.round.routes[0].items, &originals[1..2]);
        record_round_events!(expected, r4);
        let done_snap = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(done_snap.is_complete() && done_snap.all_catalog_done());
        assert!(!done_snap.has_failures() && done_snap.all_catalog_walks_clean());
        assert_eq!(done_snap.verified(), 4);
        assert_eq!(done_snap.deferred(), 1);
        assert_eq!(walk.route_progress(B.0, B.1).unwrap(), b_done);
        assert_eq!(d.recorded_parts(), 4);
        calls.check(0, 4);
    }

    // 2. Within-round byte cap deferral when cross-round budget still covers the deferred part:
    //    deferred increments to 1, while waiting_budget stays false and round 2 runs without topup.
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
        let per_round = ArchiveBudget {
            parts: 2,
            bytes: bytes_a1 + bytes_b1 - 1,
        };
        let mut walk = d
            .start_recovery(&[(A, 20), (B, 20)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 10,
                bytes: bytes_a1 + bytes_b1 + bytes_a2 + bytes_b2,
            });
        let mut expected = ExpectedWalk::new(&[(A, 20), (B, 20)]);

        let (r1, d1) = measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
        assert_delta(&d1, 1, bytes_a1);
        record_round_events!(expected, r1);
        let snap1 = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(!snap1.budget_exhausted);
        let slot_b = walk.route_progress(B.0, B.1).unwrap();
        assert_eq!(slot_b.deferred, 1);
        assert!(!slot_b.waiting_budget && !slot_b.bytes_exhausted);
        assert_eq!(slot_b.min_needed_bytes, None);

        let (r2, d2) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_delta(&d2, 2, bytes_b1 + bytes_a2);
        record_round_events!(expected, r2);
        assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert_eq!(walk.route_progress(B.0, B.1).unwrap().verified, 1);
        assert_eq!(walk.route_progress(B.0, B.1).unwrap().deferred, 1);
        assert_eq!(d.recorded_parts(), 3);
        calls.check(0, 3);
    }

    check_originals_intact(&f, &originals.iter().collect::<Vec<_>>());
}

struct SealOnFirstAGet {
    fixture: Arc<Fixture>,
    fired: AtomicBool,
}

impl PartObjects for SealOnFirstAGet {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected upload during recovery")
    }

    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.fixture.directory().get(key, dst)?;
        if !self.fired.swap(true, Ordering::SeqCst) {
            self.fixture.seal(A, 5, false);
        }
        Ok(())
    }
}

#[test]
fn item_failures_stale_and_route_errors_keep_neighbor_advancing_without_claiming_full_recovery() {
    // 1. Item failures (uncommitted visibility + missing object) end those routes' catalog walks
    //    with catalog_done=true and has_failures=true (never clean) while neighbor OTHER defers
    //    and later recovers cleanly.
    {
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
        let mut walk = d
            .start_recovery(&[(A, 20), (B, 10), (OTHER, 10)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 10,
                bytes: missing_bytes + good_bytes - 1,
            });
        let mut expected = ExpectedWalk::new(&[(A, 20), (B, 10), (OTHER, 10)]);
        assert_walk_progress!(walk, expected, &[C]);

        let r1 = walk.recheck_round(per_round).unwrap();
        record_round_events!(expected, r1);
        let snap1 = assert_walk_progress!(walk, expected, &[C]);
        assert!(snap1.budget_exhausted && snap1.bytes_exhausted && !snap1.rows_exhausted);
        assert_eq!(snap1.min_needed_bytes, Some(good_bytes));

        let slot_a = walk.route_progress(A.0, A.1).unwrap();
        assert!(slot_a.catalog_done && !slot_a.route_failed && !slot_a.waiting_budget);
        assert_eq!(
            (
                slot_a.charged_bytes,
                slot_a.verified,
                slot_a.failed,
                slot_a.stale
            ),
            (0, 0, 1, 0)
        );
        assert!(slot_a.has_failures() && !slot_a.catalog_walk_clean());

        let slot_b = walk.route_progress(B.0, B.1).unwrap();
        assert!(slot_b.catalog_done && !slot_b.route_failed && !slot_b.waiting_budget);
        assert_eq!(
            (
                slot_b.charged_bytes,
                slot_b.verified,
                slot_b.verified_bytes,
                slot_b.failed,
                slot_b.stale
            ),
            (missing_bytes, 0, 0, 1, 0)
        );
        assert!(slot_b.has_failures() && !slot_b.catalog_walk_clean());

        let slot_other = walk.route_progress(OTHER.0, OTHER.1).unwrap();
        assert!(slot_other.is_pending() && slot_other.waiting_budget && slot_other.bytes_exhausted);
        assert_eq!(slot_other.min_needed_bytes, Some(good_bytes));
        assert_eq!(
            (slot_other.deferred, slot_other.failed, slot_other.stale),
            (1, 0, 0)
        );
        assert!(!slot_other.has_failures());

        // Overflowing topup and stalled round under pool lock never alter progress.
        assert!(matches!(
            walk.add_budget(ArchiveBudget {
                parts: usize::MAX,
                bytes: 0,
            }),
            Err(ContractError::InvalidArgument(_))
        ));
        assert_eq!(walk.progress(), snap1);
        {
            let _guard = f.pool.lock();
            let (stalled, delta) =
                measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
            assert!(stalled.round.routes.is_empty());
            assert_delta(&delta, 0, 0);
            assert_eq!(walk.progress(), snap1);
        }

        // +1 byte unblocks OTHER only; finished A and B stay untouched.
        walk.add_budget(ArchiveBudget { parts: 0, bytes: 1 })
            .unwrap();
        assert!(
            !walk
                .route_progress(OTHER.0, OTHER.1)
                .unwrap()
                .waiting_budget
        );
        let (r2, d2) = measure_get(&tier, &calls, || walk.recheck_round(per_round).unwrap());
        assert_delta(&d2, 1, good_bytes);
        record_round_events!(expected, r2);
        let done_snap = assert_walk_progress!(walk, expected, &[C]);
        assert!(done_snap.is_complete() && done_snap.all_catalog_done());
        assert!(done_snap.has_failures() && !done_snap.all_catalog_walks_clean());
        assert_eq!(
            (
                done_snap.verified(),
                done_snap.verified_bytes(),
                done_snap.failed(),
                done_snap.stale(),
                done_snap.unconfirmed(),
                done_snap.deferred()
            ),
            (1, good_bytes, 2, 0, 2, 1)
        );
        assert_eq!(walk.route_progress(A.0, A.1).unwrap(), slot_a);
        assert_eq!(walk.route_progress(B.0, B.1).unwrap(), slot_b);
        let other_done = walk.route_progress(OTHER.0, OTHER.1).unwrap();
        assert!(
            other_done.catalog_done && !other_done.route_failed && other_done.catalog_walk_clean()
        );
        assert_eq!(
            (
                other_done.turns,
                other_done.charged_bytes,
                other_done.verified,
                other_done.verified_bytes,
                other_done.deferred
            ),
            (2, good_bytes, 1, good_bytes, 1)
        );
        assert_eq!(d.recorded_parts(), 1);
        calls.check(0, 2);
        check_originals_intact(&f, &[&originals[0], &originals[1]]);
    }

    // 2. Publication change during A's GET downgrades A's item to Stale and retires A with
    //    route_failed=true (not catalog_done), while neighbor B recovers cleanly.
    {
        let f = Arc::new(Fixture::new());
        let originals = archive_direct(&f, &[f.seal(A, 10, false), f.seal(B, 10, false)]);
        let a_bytes = originals[0].bytes.len();
        let b_bytes = originals[1].bytes.len();
        let objects = SealOnFirstAGet {
            fixture: f.clone(),
            fired: AtomicBool::new(false),
        };
        let (tier, calls) = counted(objects, LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
        let mut walk = d
            .start_recovery(&[(A, 10), (B, 10)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 4,
                bytes: LIMIT,
            });
        let mut expected = ExpectedWalk::new(&[(A, 10), (B, 10)]);

        let round = walk.recheck_round(TWO).unwrap();
        record_round_events!(expected, round);
        let snap = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(snap.is_complete() && !snap.all_catalog_done());
        assert!(snap.has_failures() && !snap.all_catalog_walks_clean());
        assert_eq!(
            (
                snap.verified(),
                snap.failed(),
                snap.stale(),
                snap.unconfirmed()
            ),
            (1, 0, 1, 1)
        );

        let slot_a = walk.route_progress(A.0, A.1).unwrap();
        assert!(!slot_a.catalog_done && slot_a.route_failed && !slot_a.waiting_budget);
        assert_eq!(
            (
                slot_a.turns,
                slot_a.charged_rows,
                slot_a.charged_bytes,
                slot_a.verified,
                slot_a.verified_bytes,
                slot_a.failed,
                slot_a.stale
            ),
            (1, 1, a_bytes, 0, 0, 0, 1)
        );
        assert!(slot_a.has_failures() && !slot_a.catalog_walk_clean());

        let slot_b = walk.route_progress(B.0, B.1).unwrap();
        assert!(slot_b.catalog_done && !slot_b.route_failed && slot_b.catalog_walk_clean());
        assert_eq!(
            (
                slot_b.turns,
                slot_b.charged_rows,
                slot_b.charged_bytes,
                slot_b.verified,
                slot_b.verified_bytes
            ),
            (1, 1, b_bytes, 1, b_bytes)
        );
        assert_eq!(d.recorded_parts(), 1);
        calls.check(0, 2);
    }

    // 3. Selection-time publication change retires A with conservative row charging and
    //    route_failed=true (0 bytes, 0 items) while neighbor B finishes cleanly.
    {
        let f = Fixture::new();
        f.seal(C, 5, false);
        f.seal(OTHER, 5, false);
        let originals = archive_direct(&f, &[f.seal(A, 10, false), f.seal(B, 10, false)]);
        let b_bytes = originals[1].bytes.len();
        let f = reopen(f);
        let (tier, calls) = counted(f.directory(), LIMIT);
        let tier = tier.with_object_stats();
        let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
        let mut walk = d
            .start_recovery(&[(A, 10), (B, 10)])
            .unwrap()
            .with_budget(ArchiveBudget {
                parts: 4,
                bytes: LIMIT,
            });
        let mut expected = ExpectedWalk::new(&[(A, 10), (B, 10)]);

        let (r1, d1) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_delta(&d1, 0, 0);
        record_round_events!(expected, r1);
        assert_walk_progress!(walk, expected, &[C, OTHER]);

        f.seal(A, 15, false);
        let (r2, d2) = measure_get(&tier, &calls, || walk.recheck_round(TWO).unwrap());
        assert_delta(&d2, 1, b_bytes);
        record_round_events!(expected, r2);
        let snap = assert_walk_progress!(walk, expected, &[C, OTHER]);
        assert!(snap.is_complete() && !snap.all_catalog_done());
        assert!(snap.has_failures() && !snap.all_catalog_walks_clean());

        let slot_a = walk.route_progress(A.0, A.1).unwrap();
        assert!(!slot_a.catalog_done && slot_a.route_failed && !slot_a.waiting_budget);
        assert_eq!(
            (
                slot_a.turns,
                slot_a.charged_rows,
                slot_a.charged_bytes,
                slot_a.verified,
                slot_a.failed,
                slot_a.stale
            ),
            (2, 2, 0, 0, 0, 0)
        );
        assert!(slot_a.has_failures() && !slot_a.catalog_walk_clean());

        let slot_b = walk.route_progress(B.0, B.1).unwrap();
        assert!(slot_b.catalog_done && !slot_b.route_failed && slot_b.catalog_walk_clean());
        assert_eq!(
            (
                slot_b.turns,
                slot_b.charged_rows,
                slot_b.charged_bytes,
                slot_b.verified
            ),
            (2, 2, b_bytes, 1)
        );
        assert_eq!(d.recorded_parts(), 1);
        calls.check(0, 1);
    }
}
