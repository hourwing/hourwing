// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn require_exactly_one_positive_age_per_registered_pair_before_starting() {
    let f = Fixture::new();
    f.seal(A, 1, false);
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    let mut driver = routes(&f, &tier, [A, C], TWO);
    let stop = ArchiveStop::default();
    let invalid: [(&[(Route, u64)], Duration); 7] = [
        (&[(A, 10)], INTERVAL),
        (&[(A, 10), (A, 20)], INTERVAL),
        (&[(A, 10), (C, 20), (B, 30)], INTERVAL),
        (&[(B, 10), (C, 20)], INTERVAL), // Right scope, wrong tablet.
        (&[(A, 10), ((C.0, ScopeId(9)), 20)], INTERVAL),
        (&[(A, 10), (C, 0)], INTERVAL),
        (&[(A, 10), (C, 20)], Duration::ZERO),
    ];
    for (ages, interval) in invalid {
        let result = driver.run_background_with_route_retention(
            || panic!("invalid configuration read the clock"),
            ages,
            interval,
            &stop,
            |_| panic!("invalid configuration produced an event"),
        );
        assert!(matches!(result, Err(ContractError::InvalidArgument(_))));
    }
    assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 0);
}

#[test]
fn two_scopes_keep_their_own_cutoffs_across_a_busy_turn_and_drain_on_stop() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let c = f.seal(C, 10, true);
    let (tier, gate) = Gate::start(&f);
    let mut driver = routes(&f, &tier, [A, C], ArchiveBudget { parts: 1, ..TWO });

    // At the uniform cutoff both windows stay hot. Reuse this same session.
    let stop = ArchiveStop::default();
    let mut initial = Vec::new();
    driver
        .run_background(
            || 20,
            10,
            INTERVAL,
            &stop,
            |event| {
                let ArchiveEvent::Round(turn) = event else {
                    panic!("unexpected upload at the cutoff");
                };
                assert_eq!(turn.result.unwrap().queued.parts, 0);
                initial.push((turn.tablet_id, turn.scope_id));
                if initial.len() == 2 {
                    stop.request_stop();
                }
            },
        )
        .unwrap();
    assert_eq!(initial, [A, C]);

    let stop = ArchiveStop::default();
    let now = Cell::new(20);
    let deadline = Instant::now() + TIMEOUT;
    let mut released = false;
    let mut turns = Vec::new();
    let mut replies = Vec::new();
    driver
        .run_background_with_route_retention(
            || {
                assert!(Instant::now() < deadline);
                now.get()
            },
            &[(C, 10), (A, 9)], // Deliberately reverse the registration order.
            INTERVAL,
            &stop,
            |event| match event {
                ArchiveEvent::Round(turn) => {
                    let key = (turn.tablet_id, turn.scope_id);
                    let round = turn.result.unwrap();
                    assert_eq!(round.failed, 0);
                    if round.busy {
                        assert_eq!((key, now.get(), round.queued.parts), (C, 20, 0));
                        if !released {
                            gate.started();
                            gate.finish();
                            released = true;
                        }
                        return;
                    }
                    turns.push((key, now.get(), round.queued.parts));
                    if key == C && now.get() == 20 {
                        // C retried after the shared slot drained. Its window
                        // still ends exactly at its own cutoff.
                        assert_eq!(replies.len(), 1);
                        assert_eq!(round.queued.parts, 0);
                        now.set(21);
                    } else if key == C {
                        assert_eq!(round.queued.parts, 1);
                        stop.request_stop();
                        gate.started();
                        gate.finish();
                    }
                }
                ArchiveEvent::Completion(done) => replies.push(done),
            },
        )
        .unwrap();
    assert!(released);
    assert_eq!(turns, [(A, 20, 1), (C, 20, 0), (A, 21, 0), (C, 21, 1)]);
    assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(driver.recorded_parts(), 2);
    assert_eq!(replies.len(), 2);
    for (done, expected) in replies.into_iter().zip([a, c]) {
        f.verify(&tier, done, &expected);
    }
}

#[test]
fn underflow_yields_to_the_other_tablet_even_at_the_minimum_cutoff() {
    let f = Fixture::new();
    f.seal(A, 1, false);
    let b = f.seal(B, 10, false);
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    let mut driver = routes(&f, &tier, [A, B], TWO);
    let stop = ArchiveStop::default();
    // A's subtraction first underflows, then lands exactly on i64::MIN.
    // B has the same scope and a representable cutoff on both passes.
    let mut times = [20, 20, i64::MAX, i64::MAX].into_iter();
    let mut queued = Vec::new();
    let mut replies = Vec::new();
    driver
        .run_background_with_route_retention(
            || times.next().expect("B did not get its turn"),
            &[(A, u64::MAX), (B, 10)],
            INTERVAL,
            &stop,
            |event| match event {
                ArchiveEvent::Round(turn) => {
                    assert_eq!((turn.tablet_id, turn.scope_id), B);
                    let parts = turn.result.unwrap().queued.parts;
                    queued.push(parts);
                    if parts != 0 {
                        stop.request_stop();
                    }
                }
                ArchiveEvent::Completion(done) => replies.push(done),
            },
        )
        .unwrap();
    assert_eq!(times.next(), None);
    assert_eq!(queued, [0, 1]);
    assert_eq!(replies.len(), 1);
    f.verify(&tier, replies.pop().unwrap(), &b);
    assert_eq!(driver.recorded_parts(), 1);
}
