// SPDX-License-Identifier: Apache-2.0

use super::*;

fn check_copy(f: &Fixture, meta: &SingleScopePartMeta, key: &ArchivedPart) {
    let source = fs::read(f.store.path().join(l1_part_filename(meta.part_id))).unwrap();
    key.verify(&source).unwrap();
    assert_eq!(
        fs::read(f.objects.path().join(key.object_name())).unwrap(),
        source
    );
}

fn recheck(
    f: &Fixture,
    d: &mut Session<'_, impl PartObjects>,
    meta: &SingleScopePartMeta,
) -> ArchivedPart {
    let before = d.in_flight().unwrap();
    let (live, key) = d
        .recheck_part(
            meta.tablet_id,
            meta.scope_id,
            meta.part_id,
            meta.time_window.max_ts,
        )
        .unwrap();
    assert_eq!(&live, meta);
    assert_eq!(d.in_flight().unwrap(), before);
    check_copy(f, meta, &key);
    key
}

#[test]
fn reopen_two_tablets_recheck_in_reverse_then_only_put_new_seals() {
    let f = Fixture::new();
    {
        let (tier, calls) = counted(f.directory(), LIMIT);
        let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
        for route in [A, B] {
            let meta = f.seal(route, 10, route == B);
            f.enqueue(&mut d, &meta);
            check_copy(&f, &meta, &complete(&mut d, &meta));
        }
        calls.check(2, 2);
    }

    // Only the two directories survive. Rediscover IDs in the reopened pool.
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
    let f = Fixture {
        pool: Mutex::new(pool),
        store,
        objects,
    };
    let [a, b] = [A, B].map(|route| {
        let mut parts = f.pool.lock().l1_parts(route.0).unwrap();
        assert_eq!(parts.len(), 1);
        let meta = parts.pop().unwrap();
        assert_eq!((meta.tablet_id, meta.scope_id), route);
        meta
    });
    let (tier, calls) = counted(f.directory(), LIMIT);
    let mut d = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
    let base = d.record_usage();
    assert_eq!(base.parts, 0);
    calls.check(0, 0);
    recheck(&f, &mut d, &b);
    recheck(&f, &mut d, &a);
    assert_eq!(d.recorded_parts(), 2);
    assert_eq!(
        d.record_usage().bytes,
        base.bytes + weak_bytes(&a) + weak_bytes(&b)
    );
    calls.check(0, 2);
    page(&mut d, A, false);
    page(&mut d, B, false);
    calls.check(0, 2);

    for route in [A, B] {
        let new = f.seal(route, 20, false);
        f.enqueue(&mut d, &new);
        check_copy(&f, &new, &complete(&mut d, &new));
    }
    page(&mut d, A, false);
    page(&mut d, B, false);
    assert_eq!(d.recorded_parts(), 4);
    calls.check(2, 4);

    // A fresh session without explicit recovery still does a conditional PUT.
    drop(d);
    let mut fresh = session(&f, &tier, [A, B], ONE, [TWO, TWO]);
    f.enqueue(&mut fresh, &a);
    check_copy(&f, &a, &complete(&mut fresh, &a));
    calls.check(3, 5);
}

fn publish(f: &Fixture, parts: &[&SingleScopePartMeta]) {
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    for &meta in parts {
        let key = tier
            .try_archive(f.store.path(), meta.clone())
            .unwrap()
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        check_copy(f, meta, &key);
    }
}

#[test]
fn route_and_id_must_match_and_a_failed_refresh_only_invalidates_its_own_hit() {
    let f = Fixture::new();
    let [a, b, c, outside] = [A, B, C, OTHER].map(|route| f.seal(route, 10, false));
    publish(&f, &[&a, &b, &c, &outside]);
    let (tier, calls) = counted(f.directory(), LIMIT);
    let mut d = session(&f, &tier, [A, B, C], TWO, [TWO; 3]);
    recheck(&f, &mut d, &b);
    recheck(&f, &mut d, &c);
    let others = d.record_usage();
    let key = recheck(&f, &mut d, &a);
    let all = d.record_usage();

    // Both components of OTHER are registered, but never as a pair. Even
    // a real object for that pair must be rejected before probing the pool.
    {
        let _guard = f.pool.lock();
        assert_eq!(
            d.recheck_part(OTHER.0, OTHER.1, outside.part_id, 10),
            Err(ContractError::InvalidArgument(
                "unregistered cold archive route"
            ))
        );
    }
    for ((tablet, scope), id) in [(B, a.part_id), (C, a.part_id), (A, c.part_id)] {
        assert!(matches!(
            d.recheck_part(tablet, scope, id, 10),
            Err(ContractError::InvalidArgument(_))
        ));
        assert_eq!(d.record_usage(), all);
    }
    assert!(d.recheck_part(A.0, A.1, a.part_id, 9).is_err());
    assert_eq!(d.record_usage(), others);
    calls.check(0, 3);
    assert_eq!(recheck(&f, &mut d, &a), key);

    let path = f.objects.path().join(key.object_name());
    let original = fs::read(&path).unwrap();
    let mut corrupt = original.clone();
    corrupt[0] ^= 1;
    fs::write(&path, &corrupt).unwrap();
    assert!(matches!(
        d.recheck_part(A.0, A.1, a.part_id, 10),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(d.record_usage(), others);
    assert_eq!(
        fs::read(f.store.path().join(l1_part_filename(a.part_id))).unwrap(),
        original
    );
    calls.check(0, 5);

    // Repairing the object outside the driver cannot resurrect the failed hit.
    fs::write(&path, original).unwrap();
    f.enqueue(&mut d, &a);
    assert_eq!(complete(&mut d, &a), key);
    page(&mut d, B, false);
    page(&mut d, C, false);
    replace(&f, &a);
    assert!(d.recheck_part(A.0, A.1, a.part_id, 10).is_err());
    assert_eq!(d.record_usage(), others);
    calls.check(1, 7);
    f.enqueue(&mut d, &a);
    let new = complete(&mut d, &a);
    assert_ne!(new, key);
    check_copy(&f, &a, &new);
    page(&mut d, B, false);
    page(&mut d, C, false);
    page(&mut d, A, false);
    assert_eq!(d.record_usage(), all);
    calls.check(2, 8);
}

#[test]
fn a_probe_can_only_borrow_spare_work_and_its_own_routes_records() {
    let f = Fixture::new();
    let first = f.seal(A, 10, false);
    let same = f.seal(A, 20, false);
    let other = f.seal(B, 20, true);
    publish(&f, &[&same, &other]);
    let (objects, gate) = Gate::paused(&f);
    let (tier, calls) = counted(objects, LIMIT);
    let work = |part: &SingleScopePartMeta| ArchiveBudget {
        bytes: f.len(&first) + f.len(part),
        ..TWO
    };
    let records = ArchiveBudget {
        bytes: slot_bytes(&f, &tier, 2) + weak_bytes(&first) + weak_bytes(&same),
        ..TWO
    };
    let short = |budget: ArchiveBudget| ArchiveBudget {
        bytes: budget.bytes - 1,
        ..budget
    };
    let mut probes = 0;
    for (i, (target, limit, share, fits)) in [
        (&other, ONE, TWO, false),
        (&other, short(work(&other)), TWO, false),
        (&other, work(&other), TWO, true),
        (&same, short(work(&same)), records, false),
        (&same, work(&same), ONE, false),
        (&same, work(&same), short(records), false),
        (&same, work(&same), records, true),
    ]
    .into_iter()
    .enumerate()
    {
        let mut d = session(&f, &tier, [A, B], limit, [share, TWO]);
        // Admit just the first window, even when A has no space for the second.
        let step = d.try_schedule(10);
        assert_eq!((step.tablet_id, step.scope_id), A);
        let used = ArchiveBudget {
            parts: 1,
            bytes: f.len(&first),
        };
        assert_eq!(step.result.unwrap().queued, used);
        gate.started();
        let pending = d.record_usage();
        assert_eq!(
            d.recheck_part(A.0, A.1, first.part_id, 10),
            Err(ContractError::InvalidArgument("cold archive part pending"))
        );
        if fits {
            recheck(&f, &mut d, target);
            probes += 1;
            assert_eq!(d.record_usage().bytes, pending.bytes + weak_bytes(target));
        } else {
            assert!(matches!(
                d.recheck_part(target.tablet_id, target.scope_id, target.part_id, 20),
                Err(ContractError::InvalidArgument(_))
            ));
            assert_eq!(d.record_usage(), pending);
        }
        assert_eq!(d.recorded_parts(), usize::from(fits));
        assert_eq!(d.in_flight().unwrap(), used);
        calls.check(i + 1, i + probes);

        // On both success and error, an active A must still have exactly
        // its original job's charge. No residual loan for another upload.
        if limit.parts > 1 {
            let step = d.try_schedule(10);
            assert_eq!((step.tablet_id, step.scope_id), B);
            assert_eq!(step.result.unwrap().queued.parts, 0);
            busy(&mut d, A);
        } else {
            busy(&mut d, B);
        }
        gate.finish();
        complete(&mut d, &first);
        calls.check(i + 1, i + 1 + probes);
    }
}

#[test]
fn unread_replies_stay_charged_and_rechecks_preserve_the_turn_and_scan_tail() {
    let f = Fixture::new();
    let [first, known, tail] = [10, 20, 30].map(|ts| f.seal(A, ts, false));
    let b = f.seal(B, 10, false);
    publish(&f, &[&known]);
    let (objects, gate) = Gate::paused(&f);
    let (tier, calls) = counted(objects, LIMIT);
    let four = ArchiveBudget { parts: 4, ..TWO };
    let mut d = session(&f, &tier, [A, B], four, [four, ONE]);
    recheck(&f, &mut d, &known);
    f.enqueue(&mut d, &first);
    gate.started();
    f.enqueue(&mut d, &b);
    gate.finish();
    gate.started(); // A's reply is now unread and B is inside PUT.
    let used = d.in_flight().unwrap();
    assert_eq!(used.parts, 2);
    assert_eq!(
        d.recheck_part(A.0, A.1, first.part_id, 10),
        Err(ContractError::InvalidArgument("cold archive part pending"))
    );
    // Even a caller-supplied third slot cannot bypass the two-job ceiling.
    assert_eq!(
        d.recheck_part(A.0, A.1, known.part_id, 20),
        Err(ContractError::InvalidArgument(
            "cold archive part budget exhausted"
        ))
    );
    assert_eq!(d.in_flight().unwrap(), used);
    assert_eq!(d.recorded_parts(), 0);
    assert_eq!(d.record_usage().parts, 2);
    calls.check(2, 2);
    complete(&mut d, &first);
    recheck(&f, &mut d, &known);
    let late = f.seal(A, 5, false);
    gate.finish();
    complete(&mut d, &b);

    // A's cursor was past the late seal. Finish the tail before wrapping.
    for part in [&tail, &late] {
        f.enqueue(&mut d, part);
        gate.started();
        gate.finish();
        complete(&mut d, part);
        page(&mut d, B, false);
    }
    page(&mut d, A, false);
    assert_eq!(d.recorded_parts(), 5);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    calls.check(4, 6);
}

struct PauseFirstGet {
    inner: DirectoryObjects,
    entered: mpsc::Sender<()>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
}

impl PartObjects for PauseFirstGet {
    fn put_if_absent(&self, key: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.inner.put_if_absent(key, bytes)
    }

    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.inner.get(key, dst)?;
        if let Some(wait) = self.release.lock().take() {
            self.entered.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        }
        Ok(())
    }
}

#[test]
fn a_generation_change_during_get_rejects_the_receipt_and_preserves_rotation() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let b = f.seal(B, 10, false);
    publish(&f, &[&a]);
    let (entered, ready) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let objects = PauseFirstGet {
        inner: f.directory(),
        entered,
        release: Mutex::new(Some(wait)),
    };
    let (tier, calls) = counted(objects, LIMIT);
    let mut d = session(&f, &tier, [B, A], ONE, [ONE, ONE]);
    let empty = d.record_usage();
    let result = thread::scope(|scope| {
        let job = scope.spawn(|| d.recheck_part(A.0, A.1, a.part_id, 10));
        ready.recv_timeout(TIMEOUT).unwrap();
        f.pool
            .try_lock()
            .expect("GET must release the pool")
            .advance_incumbent_epoch(A.0, Epoch(2))
            .unwrap();
        release.send(()).unwrap();
        job.join().unwrap()
    });
    assert!(matches!(result, Err(ContractError::StorageIo(_))));
    assert_eq!(d.record_usage(), empty);
    assert_eq!(d.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    calls.check(0, 1);
    for part in [&b, &a] {
        f.enqueue(&mut d, part);
        check_copy(&f, part, &complete(&mut d, part));
    }
    calls.check(2, 3);
}
