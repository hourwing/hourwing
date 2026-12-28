// SPDX-License-Identifier: Apache-2.0

#[path = "background/progress.rs"]
mod progress;
#[path = "background/retention.rs"]
mod retention;

use super::*;
use hourwing_tablet_store::l1_part::cold::{
    ArchiveEvent, ArchiveProgress, ArchiveRouteProgress, ArchiveStop,
};
use std::cell::Cell;

const INTERVAL: Duration = Duration::from_millis(2);

fn snapshot(progress: &ArchiveProgress, (tablet, scope): Route) -> ArchiveRouteProgress {
    progress.snapshot(tablet, scope).unwrap()
}

fn routes<'a, S: PartObjects, const N: usize>(
    f: &'a Fixture,
    tier: &'a ColdTier<S>,
    pairs: [Route; N],
    limit: ArchiveBudget,
) -> Driver<'a, S, true> {
    let records = ArchiveBudget {
        parts: N * TWO.parts,
        bytes: N * TWO.bytes,
    };
    Driver::new_incremental(tier, &f.pool, &pairs, limit, records, &[TWO; N]).unwrap()
}

#[test]
fn one_run_observes_the_retention_boundary_and_later_seals() {
    let f = Fixture::new();
    let a = f.seal(A, 9, false);
    let b = f.seal(B, 10, false);
    f.seal(C, 1, false); // Outside the authorized routes.
    let tier = ColdTier::start(f.directory(), LIMIT, 0)
        .unwrap()
        .with_object_stats();
    let mut driver = routes(&f, &tier, [A, B], ArchiveBudget { parts: 1, ..TWO });
    let stop = ArchiveStop::default();
    let now = Cell::new(20);
    let mut later = None;
    let mut replies = Vec::new();
    let deadline = Instant::now() + TIMEOUT;
    driver
        .run_background(
            || {
                assert!(Instant::now() < deadline);
                now.get()
            },
            10,
            INTERVAL,
            &stop,
            |event| match event {
                ArchiveEvent::Round(turn) => {
                    let round = turn.result.unwrap();
                    assert_eq!(round.failed, 0);
                    if (turn.tablet_id, turn.scope_id) == B && !round.busy && later.is_none() {
                        assert_eq!(replies.len(), 1);
                        assert_eq!(round.queued.parts, 0); // Exactly at the cutoff.
                        later = Some(f.seal(A, 11, true));
                        now.set(22);
                    }
                }
                ArchiveEvent::Completion(done) => {
                    replies.push(done);
                    if replies.len() == 3 {
                        stop.request_stop();
                    }
                }
            },
        )
        .unwrap();
    assert_eq!(replies.len(), 3);
    assert_eq!(driver.recorded_parts(), 3);
    assert_eq!(tier.object_stats().unwrap().archive_puts.attempts, 3);
    for (done, expected) in replies.into_iter().zip([a, later.unwrap(), b]) {
        f.verify(&tier, done, &expected);
    }
}

#[test]
fn stop_closes_admission_and_drains_failed_and_verified_routes() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let b = f.seal(B, 20, false);
    let waiting = f.seal(A, 30, false);
    let (tier, gate) = Gate::start(&f);
    let mut driver = routes(&f, &tier, [A, B], TWO);
    let stop = ArchiveStop::default();
    let progress = ArchiveProgress::new(&[A, B]);
    assert_eq!(snapshot(&progress, A), ArchiveRouteProgress::default());
    assert!(!snapshot(&progress, A).last_scan_clean());
    assert!(progress.snapshot(C.0, C.1).is_none());
    let (queued, admissions) = mpsc::channel();
    let (completed, replies) = mpsc::channel();
    thread::scope(|scope| {
        let handle = scope.spawn(|| {
            let deadline = Instant::now() + TIMEOUT;
            driver.run_background(
                || {
                    assert!(Instant::now() < deadline);
                    50
                },
                10,
                INTERVAL,
                &stop,
                progress.subscribe(|event| match event {
                    ArchiveEvent::Round(turn) => {
                        let route = (turn.tablet_id, turn.scope_id);
                        let charge = turn.result.unwrap().queued;
                        if charge.parts != 0 {
                            assert_eq!(snapshot(&progress, route).in_flight, charge);
                            if route == B {
                                f.write(A, 40, false); // A's PUT still cannot finish.
                            }
                            queued.send(route).unwrap();
                        }
                    }
                    ArchiveEvent::Completion(done) => completed.send(done).unwrap(),
                }),
            )
        });
        let first = gate.started();
        for (route, meta) in [(A, &a), (B, &b)] {
            assert_eq!(admissions.recv_timeout(TIMEOUT).unwrap(), route);
            let live = snapshot(&progress, route);
            assert_eq!(live.in_flight.parts, 1);
            assert_eq!(live.in_flight.bytes, f.len(meta));
            assert_eq!(live.totals.queued, 1);
            assert_eq!(live.totals.queued_bytes, f.len(meta) as u64);
            assert_eq!(live.totals.verified, 0);
            assert!(!live.last_scan_clean());
        }
        stop.request_stop();
        gate.lose_reply();
        assert_eq!(gate.started(), first);
        gate.lose_reply();
        let second = gate.started();
        let failed = replies.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(failed.meta, a);
        assert!(matches!(
            failed.outcome,
            ArchiveOutcome::Failed(ContractError::StorageIo(_))
        ));
        let failed = snapshot(&progress, A);
        assert_eq!(failed.in_flight, ArchiveBudget::default());
        assert_eq!(failed.totals.completion_failures, 1);
        assert_eq!((failed.totals.verified, failed.totals.stale), (0, 0));
        assert!(!failed.last_scan_clean());
        assert_eq!(snapshot(&progress, B).in_flight.bytes, f.len(&b));
        gate.finish();
        handle.join().unwrap().unwrap();
        let drained = snapshot(&progress, B);
        assert_eq!(drained.in_flight, ArchiveBudget::default());
        assert_eq!(drained.totals.queued, 1);
        assert_eq!(drained.totals.verified, 1);
        assert_eq!(drained.totals.verified_bytes, f.len(&b) as u64);
        assert_eq!(drained.totals.completion_failures, 0);
        assert!(!drained.last_scan_clean()); // No scan after the receipt.
        assert_eq!(snapshot(&progress, A), failed);
        assert_eq!(
            f.verify(&tier, replies.recv_timeout(TIMEOUT).unwrap(), &b),
            second
        );
    });
    assert!(admissions.try_recv().is_err() && replies.try_recv().is_err());
    assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(driver.recorded_parts(), 1);
    assert!(f.len(&a) > 0 && f.len(&waiting) > 0);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 2);
}
