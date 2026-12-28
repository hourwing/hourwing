// SPDX-License-Identifier: Apache-2.0

use super::*;

fn reopen(f: &Fixture) {
    let open = |path: &std::path::Path| {
        Pool::open(
            RealFs::default(),
            path,
            Arc::new(SimClock::new(1_000_000)),
            TabletPoolConfig::default(),
        )
        .unwrap()
    };
    let spare = tempdir().unwrap();
    let mut pool = f.pool.try_lock().expect("GET must not hold the pool lock");
    drop(std::mem::replace(&mut *pool, open(spare.path())));
    *pool = open(f.store.path());
}

#[test]
fn restart_rechecks_129_originals_then_only_uploads_a_new_seal() {
    let f = Fixture::new();
    let records = ArchiveBudget { parts: 130, ..TWO };
    {
        let parts: Vec<_> = (10..=138).map(|ts| f.seal(ts)).collect();
        let (tier, calls) = counted(&f);
        let mut s = session(&f, &tier, records);
        for part in &parts {
            uploaded(&mut s, 138, part);
        }
        calls.check(129, 129);
        assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 129);
        eprintln!(
            "initial PUT={} GET={} source_limit={ONE:?} records={:?} record_limit={records:?}",
            calls.puts.load(Ordering::SeqCst),
            calls.gets.load(Ordering::SeqCst),
            s.record_usage(),
        );
    }

    // No old metadata, replies, scheduler, tier or pool survive this restart.
    reopen(&f);
    let parts = f.pool.lock().l1_parts(TABLET).unwrap();
    assert_eq!(parts.len(), 129);
    let (tier, calls) = counted(&f);
    let mut s = session(&f, &tier, records);
    let empty = s.record_usage();
    assert_eq!(empty.parts, 0);
    calls.check(0, 0);
    let mut previous = (0, 0);
    let mut report = |phase: &str, used: ArchiveBudget| {
        let puts = calls.puts.load(Ordering::SeqCst);
        let gets = calls.gets.load(Ordering::SeqCst);
        eprintln!(
            "{phase} PUT={} GET={} slot_bytes={} records={used:?} record_limit={records:?}",
            puts - previous.0,
            gets - previous.1,
            empty.bytes,
        );
        previous = (puts, gets);
    };
    for part in &parts {
        let (live, receipt) = s.recheck_part(part.part_id, 138).unwrap();
        assert_eq!(&live, part);
        assert_eq!(
            receipt.bytes() as u64,
            fs::metadata(f.path(part)).unwrap().len()
        );
    }
    let full = s.record_usage();
    // The retired L0 ID between two live entries must not select either
    // neighbor or disturb its success in the subsequent two-page scan.
    let gap = parts[63].part_id + 1;
    assert!(gap < parts[64].part_id);
    assert_eq!(
        s.recheck_part(gap, 138),
        Err(ContractError::InvalidArgument(
            "cold recheck part outside route"
        ))
    );
    assert_eq!(
        f.schedule(&tier, ONE).resume_part(gap, 138),
        Err(ContractError::InvalidArgument(
            "cold resume part outside committed route or window"
        ))
    );
    assert_eq!(s.record_usage(), full);
    assert_eq!(s.recorded_parts(), 129);
    assert_eq!(full.parts, 129);
    assert_eq!(
        full.bytes,
        empty.bytes + parts.iter().map(weak_bytes).sum::<usize>()
    );
    assert!(full.bytes <= records.bytes);
    assert_eq!(s.in_flight(), ArchiveBudget::default());
    calls.check(0, 129);
    report("recheck", full);
    page(&mut s, 138, true);
    page(&mut s, 138, false);
    assert_eq!(s.record_usage(), full);
    calls.check(0, 129);
    report("rescan", s.record_usage());

    let new = f.seal(139);
    page(&mut s, 139, true);
    uploaded(&mut s, 139, &new);
    page(&mut s, 139, true);
    page(&mut s, 139, false);
    calls.check(1, 130);
    assert_eq!(s.recorded_parts(), 130);
    assert_eq!(s.record_usage().bytes, full.bytes + weak_bytes(&new));
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 130);
    report("new seal and rescan", s.record_usage());
}

#[test]
fn reopened_adjacent_ids_keep_distinct_visibility_across_a_mixed_epoch_merge() {
    let f = Fixture::new();
    let a = f.seal(10);
    f.pool
        .lock()
        .advance_incumbent_epoch(TABLET, Epoch(2))
        .unwrap();
    let b = f.seal(20);
    let single = f.seal(30);
    let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
    let compaction = f
        .pool
        .lock()
        .compact_l1_parts(TABLET, &[a.part_id, b.part_id], 1, policy)
        .unwrap();
    let CompactionExecution::Merged {
        output: (_, mixed), ..
    } = compaction
    else {
        panic!("expected merge");
    };
    assert_eq!(mixed.part_id, single.part_id + 1);
    assert!(mixed.level > 1);
    assert_ne!(mixed.min_origin.epoch, mixed.max_origin.epoch);
    let (mixed_receipt, single_receipt) = {
        let (tier, calls) = counted(&f);
        let mut s = session(&f, &tier, TWO);
        let receipts = (uploaded(&mut s, 20, &mixed), uploaded(&mut s, 30, &single));
        calls.check(2, 2);
        receipts
    };

    reopen(&f);
    let (tier, calls) = counted(&f);
    let mut s = session(&f, &tier, TWO);
    assert_eq!(
        s.recheck_part(single.part_id, 30).unwrap().1,
        single_receipt
    );
    let only_single = s.record_usage();
    assert_eq!(s.recheck_part(mixed.part_id, 20).unwrap().1, mixed_receipt);
    calls.check(0, 2);

    // A WAL tail invalidates only the mixed-epoch proof. Neither entry
    // point may read its object or mistake the adjacent L1 for the merge.
    f.write(TABLET, SCOPE, 40, None, false);
    let outside =
        ContractError::InvalidArgument("cold resume part outside committed route or window");
    assert_eq!(s.recheck_part(mixed.part_id, 30), Err(outside.clone()));
    assert_eq!(s.record_usage(), only_single);
    let mut fifo = f.schedule(&tier, ONE);
    assert_eq!(fifo.resume_part(mixed.part_id, 30), Err(outside));
    calls.check(0, 2);
    assert_eq!(
        fifo.resume_part(single.part_id, 30).unwrap(),
        (single, single_receipt)
    );
    {
        let mut pool = f.pool.lock();
        let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq;
        pool.advance_committed_seq(TABLET, Epoch(2), seq).unwrap();
    }
    assert_eq!(
        s.recheck_part(mixed.part_id, 20).unwrap(),
        (mixed, mixed_receipt)
    );
    page(&mut s, 30, false);
    calls.check(0, 4);
}

fn backend(f: &Fixture, calls: &Arc<Calls>) -> Counted {
    Counted {
        dir: DirectoryObjects::open(f.objects.path()).unwrap(),
        calls: calls.clone(),
    }
}

#[test]
fn warm_cache_and_old_receipts_cannot_mask_loss_corruption_or_replacement() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let calls = Arc::new(Calls::default());
    let tier =
        ColdTier::start_with_shared_read_budget(backend(&f, &calls), LIMIT, LIMIT, LIMIT).unwrap();
    let original = {
        let mut s = session(&f, &tier, TWO);
        let receipt = uploaded(&mut s, 10, &a);
        uploaded(&mut s, 20, &b);
        receipt
    };
    let mut s = session(&f, &tier, TWO);
    assert_eq!(tier.recover_receipt(f.store.path(), &a).unwrap(), original);
    let _reader = tier.open(&original, &a).unwrap();
    let cache = tier.cache_stats().unwrap();
    assert_eq!(cache.resident_parts, 1);
    calls.check(2, 4);
    assert_eq!(s.recorded_parts(), 0);
    s.recheck_part(b.part_id, 20).unwrap();
    let only_b = s.record_usage();
    assert_eq!(s.recheck_part(a.part_id, 10).unwrap().1, original);
    calls.check(2, 6);

    let object = f.objects.path().join(original.object_name());
    let mut bytes = fs::read(&object).unwrap();
    bytes[0] ^= 1;
    fs::write(&object, &bytes).unwrap();
    assert!(matches!(
        s.recheck_part(a.part_id, 10),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(s.record_usage(), only_b);
    calls.check(2, 7);

    bytes[0] ^= 1;
    fs::write(&object, &bytes).unwrap();
    assert_eq!(s.recheck_part(a.part_id, 10).unwrap().1, original);
    fs::remove_file(&object).unwrap();
    assert!(s.recheck_part(a.part_id, 10).is_err());
    assert_eq!(s.record_usage(), only_b);
    assert!(!object.exists());
    assert_eq!(fs::read(f.path(&a)).unwrap(), bytes);
    assert_eq!(tier.cache_stats().unwrap(), cache);
    calls.check(2, 9);
    assert_eq!(uploaded(&mut s, 10, &a), original);

    replace(&f, &a);
    assert!(s.recheck_part(a.part_id, 10).is_err());
    assert_eq!(s.record_usage(), only_b);
    calls.check(3, 11);
    assert_ne!(uploaded(&mut s, 10, &a), original);
    page(&mut s, 20, false);
    calls.check(4, 12);
}

#[test]
fn route_time_visibility_contention_and_missing_original_fail_before_get() {
    let f = Fixture::new();
    f.write(TABLET, SCOPE, 1, Some(10), true);
    let a = f.flush();
    let (tier, calls) = counted(&f);
    let mut s = session(&f, &tier, ONE);
    let empty = s.record_usage();
    uploaded(&mut s, 10, &a);
    f.write(OTHER, SCOPE, 2, None, true);
    let other_tablet = f.flush();
    f.write(TABLET, ScopeId(8), 3, None, true);
    let other_scope = f.flush();
    f.write(TABLET, SCOPE, 4, None, false);
    let uncommitted = f.flush();
    for (id, through) in [
        (a.part_id, 9),
        (other_tablet.part_id, 10),
        (other_scope.part_id, 10),
        (uncommitted.part_id, 10),
        (u64::MAX, i64::MAX),
    ] {
        assert!(matches!(
            s.recheck_part(id, through),
            Err(ContractError::InvalidArgument(_))
        ));
        assert_eq!(s.record_usage(), empty);
    }
    calls.check(1, 1);

    s.recheck_part(a.part_id, 10).unwrap();
    {
        let _guard = f.pool.lock();
        assert!(matches!(
            s.recheck_part(a.part_id, 10),
            Err(ContractError::StorageIo(_))
        ));
    }
    assert_eq!(s.record_usage(), empty);
    s.recheck_part(a.part_id, 10).unwrap();
    let path = f.path(&a);
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    assert!(s.recheck_part(a.part_id, 10).is_err());
    assert_eq!(s.record_usage(), empty);
    fs::rename(saved, path).unwrap();
    calls.check(1, 3);
}

#[test]
fn pending_jobs_and_rechecks_share_slots_source_bytes_and_weak_records() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let tier = f.tier();
    let mut initial = session(&f, &tier, TWO);
    let x = uploaded(&mut initial, 10, &a).bytes();
    let y = uploaded(&mut initial, 20, &b).bytes();
    let records = initial.record_usage();
    let limit = ArchiveBudget {
        parts: 2,
        bytes: x + y,
    };
    let short = |budget: ArchiveBudget| ArchiveBudget {
        bytes: budget.bytes - 1,
        ..budget
    };
    for (limit, records, fits) in [
        (ONE, records, false),
        (short(limit), records, false),
        (limit, ONE, false),
        (limit, short(records), false),
        (limit, records, true),
    ] {
        let (tier, calls) = counted(&f);
        let mut s =
            Scheduler::new_incremental(&tier, &f.pool, TABLET, SCOPE, limit, records).unwrap();
        queue_one(&mut s, 10);
        let pending = s.record_usage();
        assert!(matches!(
            s.recheck_part(a.part_id, 10),
            Err(ContractError::InvalidArgument("cold archive part pending"))
        ));
        let result = s.recheck_part(b.part_id, 20);
        if fits {
            assert_eq!(result.unwrap().0, b);
            assert_eq!(s.record_usage(), records);
        } else {
            assert!(matches!(result, Err(ContractError::InvalidArgument(_))));
            assert_eq!(s.record_usage(), pending);
        }
        assert_eq!(s.recorded_parts(), usize::from(fits));
        assert_eq!(s.in_flight(), ArchiveBudget { parts: 1, bytes: x });
        assert!(matches!(
            collect(&mut s)[0].outcome,
            ArchiveOutcome::Archived(_)
        ));
        calls.check(1, 1 + usize::from(fits));
        if fits {
            page(&mut s, 20, false);
        }
    }

    // A caller-supplied third slot cannot bypass the scheduler's hard cap.
    let c = f.seal(30);
    let (tier, gate) = gated(&f, 0);
    let three = ArchiveBudget { parts: 3, ..TWO };
    let mut s = Scheduler::new_incremental(&tier, &f.pool, TABLET, SCOPE, three, three).unwrap();
    queue_one(&mut s, 10);
    gate.started.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
    assert!(matches!(
        s.recheck_part(c.part_id, 30),
        Err(ContractError::InvalidArgument(
            "cold archive part budget exhausted"
        ))
    ));
    assert_eq!(s.recorded_parts(), 0);
    assert_eq!(s.record_usage().parts, 2);
    gate.release.send(()).unwrap();
    assert_eq!(collect(&mut s).len(), 2);
}

#[test]
fn live_reader_can_refuse_recheck_before_get_and_retry_releases_its_charge() {
    let f = Fixture::new();
    let a = f.seal(10);
    let bytes = fs::metadata(f.path(&a)).unwrap().len() as usize;
    let calls = Arc::new(Calls::default());
    let tier =
        ColdTier::start_with_shared_read_budget(backend(&f, &calls), LIMIT, 0, bytes).unwrap();
    let mut s = session(&f, &tier, ONE);
    let empty = s.record_usage();
    let receipt = uploaded(&mut s, 10, &a);
    let reader = tier.open(&receipt, &a).unwrap();
    assert!(matches!(
        s.recheck_part(a.part_id, 10),
        Err(ContractError::StorageIo(_))
    ));
    let stats = tier.read_budget_stats().unwrap();
    assert_eq!(
        (stats.budget_bytes, stats.used_bytes, stats.rejections),
        (bytes, bytes, 1)
    );
    assert_eq!(s.record_usage(), empty);
    calls.check(1, 2);
    drop(reader);
    assert_eq!(s.recheck_part(a.part_id, 10).unwrap().1, receipt);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    page(&mut s, 10, false);
    calls.check(1, 3);
    eprintln!(
        "shared read budget at rejection={stats:?} records={:?} limit={ONE:?}",
        s.record_usage()
    );
}

type Pause = (mpsc::Sender<()>, mpsc::Receiver<()>);

struct PausedGet {
    inner: Counted,
    pause: Arc<Mutex<Option<Pause>>>,
}

impl PartObjects for PausedGet {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.inner.put_if_absent(part, bytes)
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.inner.get(part, dst)?;
        if let Some((entered, wait)) = self.pause.lock().take() {
            entered.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        }
        Ok(())
    }
}

#[test]
fn get_releases_the_pool_but_only_the_same_visible_generation_can_finish() {
    let f = Fixture::new();
    let a = f.seal(10);
    let calls = Arc::new(Calls::default());
    let pause = Arc::new(Mutex::new(None));
    let objects = PausedGet {
        inner: backend(&f, &calls),
        pause: pause.clone(),
    };
    let tier = ColdTier::start(objects, LIMIT, 0).unwrap();
    let mut s = session(&f, &tier, ONE);
    let empty = s.record_usage();
    let original = uploaded(&mut s, 10, &a);
    let mut check = |change: &dyn Fn(), succeeds: bool| {
        let (entered, started) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        *pause.lock() = Some((entered, wait));
        let result = thread::scope(|scope| {
            let job = scope.spawn(|| s.recheck_part(a.part_id, 10));
            started.recv_timeout(TIMEOUT).unwrap();
            change();
            release.send(()).unwrap();
            job.join().unwrap()
        });
        if succeeds {
            assert_eq!(result.unwrap(), (a.clone(), original.clone()));
            page(&mut s, 10, false);
        } else {
            assert!(result.is_err());
            assert_eq!(s.record_usage(), empty);
        }
    };

    check(
        &|| {
            f.write(TABLET, SCOPE, 20, None, true);
        },
        true,
    );
    check(
        &|| {
            reopen(&f);
            assert_eq!(f.pool.lock().l1_parts(TABLET).unwrap(), vec![a.clone()]);
        },
        false,
    );
    check(
        &|| {
            let path = f.path(&a);
            let next = path.with_extension("replacement");
            fs::copy(&path, &next).unwrap();
            fs::rename(next, path).unwrap();
        },
        false,
    );
    check(
        &|| {
            f.pool
                .try_lock()
                .unwrap()
                .advance_incumbent_epoch(TABLET, Epoch(2))
                .unwrap();
        },
        false,
    );
    check(
        &|| {
            f.pool
                .try_lock()
                .unwrap()
                .fence_tablet(TABLET, Epoch(3))
                .unwrap();
        },
        false,
    );
    calls.check(1, 6);
}
