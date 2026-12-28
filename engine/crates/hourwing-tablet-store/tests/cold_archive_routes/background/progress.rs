// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn busy_stale_and_local_failure_stay_separate_from_another_scopes_skips() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let c = f.seal(C, 20, true);
    let bytes = f.len(&c) - 1;
    assert!(bytes > f.len(&a)); // Leave a partial allowance for C.
    let (tier, gate) = Gate::start(&f);
    let mut driver = routes(&f, &tier, [A, C], ArchiveBudget { bytes, ..TWO });
    let progress = ArchiveProgress::new(&[A, C]);
    let stop = ArchiveStop::default();
    let deadline = Instant::now() + TIMEOUT;
    let mut released = false;
    driver
        .run_background(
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
                    let live = snapshot(&progress, route);
                    let scan = live.last_round.unwrap();
                    assert!(!live.last_scan_clean());
                    let round = turn.result.unwrap();
                    if turn.deferred != 0 {
                        assert_eq!(route, C);
                        assert_eq!((scan.deferred, scan.too_large), (1, 0));
                        assert!(scan.more && !scan.busy);
                        assert_eq!(live.in_flight, ArchiveBudget::default());
                    }
                    if route == A && round.busy && !released {
                        assert!(scan.busy && scan.more);
                        assert_eq!(live.in_flight.bytes, f.len(&a));
                        assert_eq!(snapshot(&progress, C).totals.deferred, 1);
                        // Lose the local source after the directory PUT. The
                        // verified object alone cannot produce a valid receipt.
                        gate.started();
                        fs::remove_file(f.store.path().join(l1_part_filename(a.part_id))).unwrap();
                        gate.finish();
                        released = true;
                    }
                    if round.failed != 0 {
                        assert_eq!(route, A);
                        assert_eq!(scan.probe_failures, 1);
                        stop.request_stop();
                    }
                }
                ArchiveEvent::Completion(done) => {
                    assert_eq!(done.meta, a);
                    assert!(matches!(done.outcome, ArchiveOutcome::Stale));
                    let live = snapshot(&progress, A);
                    assert_eq!(live.in_flight, ArchiveBudget::default());
                    assert_eq!(live.totals.stale, 1);
                    assert!(!live.last_scan_clean());
                }
            }),
        )
        .unwrap();
    let a = snapshot(&progress, A).totals;
    assert!(a.busy_rounds > 0);
    assert_eq!((a.queued, a.stale, a.probe_failures), (1, 1, 1));
    assert_eq!(
        (a.verified, a.completion_failures, a.route_failures),
        (0, 0, 0)
    );
    assert_eq!((a.deferred, a.too_large), (0, 0));
    let c = snapshot(&progress, C);
    assert_eq!((c.totals.deferred, c.totals.too_large), (1, 1));
    assert_eq!(c.last_round.unwrap().too_large, 1);
    assert_eq!(
        (c.totals.queued, c.totals.stale, c.totals.probe_failures),
        (0, 0, 0)
    );
    assert_eq!(driver.recorded_parts(), 0);
}

#[test]
fn only_a_clean_scan_clears_backlog_and_unsubscribed_receipts_still_arrive() {
    let f = Fixture::new();
    let parts = [10, 20].map(|ts| f.seal(A, ts, false));
    let b = f.seal(B, 30, false);
    let missing = (TabletId(99), A.1);
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    let mut driver = routes(&f, &tier, [missing, A, B], TWO);
    let progress = ArchiveProgress::new(&[missing, A]);
    let stop = ArchiveStop::default();
    let deadline = Instant::now() + TIMEOUT;
    let mut verified = 0;
    let mut forwarded = false;
    driver
        .run_background(
            || {
                assert!(Instant::now() < deadline);
                50
            },
            10,
            INTERVAL,
            &stop,
            progress.subscribe(|event| {
                match event {
                    ArchiveEvent::Round(turn) => {
                        if let Err(err) = turn.result {
                            assert!(
                                matches!(err, ContractError::UnknownTablet(id) if id == missing.0)
                            );
                            let failed = snapshot(&progress, missing);
                            assert!(failed.last_round.unwrap().route_failed);
                            assert!(!failed.last_scan_clean());
                        }
                    }
                    ArchiveEvent::Completion(done) if done.meta == b => {
                        assert!(progress.snapshot(B.0, B.1).is_none());
                        f.verify(&tier, done, &b);
                        forwarded = true;
                    }
                    ArchiveEvent::Completion(done) => {
                        f.verify(&tier, done, &parts[verified]);
                        verified += 1;
                        let live = snapshot(&progress, A);
                        assert_eq!(live.totals.verified, verified as u64);
                        assert_eq!(live.in_flight, ArchiveBudget::default());
                        assert!(!live.last_scan_clean());
                    }
                }
                if forwarded && snapshot(&progress, A).last_scan_clean() {
                    stop.request_stop();
                }
            }),
        )
        .unwrap();
    let live = snapshot(&progress, A);
    assert!(live.last_scan_clean());
    assert_eq!((live.totals.queued, live.totals.verified), (2, 2));
    assert_eq!(live.totals.queued_bytes, live.totals.verified_bytes);
    assert_eq!(live.totals.route_failures, 0);
    let failed = snapshot(&progress, missing).totals;
    assert!(failed.route_failures > 0);
    assert_eq!((failed.probe_failures, failed.completion_failures), (0, 0));
    assert!(progress.snapshot(B.0, B.1).is_none());
}
