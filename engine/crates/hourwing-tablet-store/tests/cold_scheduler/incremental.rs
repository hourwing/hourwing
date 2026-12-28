// SPDX-License-Identifier: Apache-2.0

#[path = "incremental/collect.rs"]
mod collect;
#[path = "incremental/recovery.rs"]
mod recovery;
#[path = "incremental/scan.rs"]
mod scan;

use super::*;

type Incremental<'a, S> = ArchiveScheduler<'a, S, SimClock, Mutex<Pool>, true>;
const ONE: ArchiveBudget = ArchiveBudget { parts: 1, ..TWO };

#[derive(Default)]
struct Calls {
    puts: AtomicUsize,
    gets: AtomicUsize,
}

impl Calls {
    fn check(&self, puts: usize, gets: usize) {
        assert_eq!(self.puts.load(Ordering::SeqCst), puts);
        assert_eq!(self.gets.load(Ordering::SeqCst), gets);
    }
}

struct Counted {
    dir: DirectoryObjects,
    calls: Arc<Calls>,
}

impl PartObjects for Counted {
    fn put_if_absent(&self, key: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.calls.puts.fetch_add(1, Ordering::SeqCst);
        self.dir.put_if_absent(key, bytes)
    }

    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.calls.gets.fetch_add(1, Ordering::SeqCst);
        self.dir.get(key, dst)
    }
}

fn counted(f: &Fixture) -> (ColdTier<Counted>, Arc<Calls>) {
    let calls = Arc::new(Calls::default());
    let objects = Counted {
        dir: DirectoryObjects::open(f.objects.path()).unwrap(),
        calls: calls.clone(),
    };
    (ColdTier::start(objects, LIMIT, 0).unwrap(), calls)
}

fn session<'a, S: PartObjects>(
    f: &'a Fixture,
    tier: &'a ColdTier<S>,
    records: ArchiveBudget,
) -> Incremental<'a, S> {
    ArchiveScheduler::new_incremental(tier, &f.pool, TABLET, SCOPE, ONE, records).unwrap()
}

fn collect(s: &mut Incremental<'_, impl PartObjects>) -> Vec<ArchiveCompletion> {
    let deadline = Instant::now() + TIMEOUT;
    let mut done = Vec::new();
    while s.in_flight().parts != 0 {
        done.extend(s.try_collect());
        assert!(Instant::now() < deadline, "upload did not finish");
        if s.in_flight().parts != 0 {
            thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(s.in_flight(), ArchiveBudget::default());
    assert_eq!(s.record_usage().parts, s.recorded_parts());
    done
}

fn queue_one(s: &mut Incremental<'_, impl PartObjects>, through: i64) {
    let round = s.try_schedule(through).unwrap();
    assert_eq!(round.queued.parts, 1, "{round:?}");
    assert!(round.more && !round.busy);
    assert_eq!((round.failed, round.too_large), (0, 0));
    assert_eq!(s.record_usage().parts, s.recorded_parts() + 1);
}

fn uploaded(
    s: &mut Incremental<'_, impl PartObjects>,
    through: i64,
    expected: &SingleScopePartMeta,
) -> ArchivedPart {
    queue_one(s, through);
    let done = collect(s).pop().unwrap();
    assert_eq!(&done.meta, expected);
    match done.outcome {
        ArchiveOutcome::Archived(part) => part,
        other => panic!("expected successful upload, got {other:?}"),
    }
}

fn page(s: &mut Incremental<'_, impl PartObjects>, through: i64, more: bool) {
    let round = s.try_schedule(through).unwrap();
    assert_eq!(round.more, more, "{round:?}");
    assert!(!round.busy && round.first_error.is_none());
    assert_eq!(round.queued, ArchiveBudget::default());
    assert_eq!((round.failed, round.too_large), (0, 0));
}

fn weak_bytes(part: &SingleScopePartMeta) -> usize {
    part.series_bitmap
        .index_stamp(&part.series_time_bounds)
        .retained_bytes()
}

// Same ID and catalog, different inode and a valid, different L1 value.
fn replace(f: &Fixture, part: &SingleScopePartMeta) {
    let path = f.path(part);
    let file = RealFs::default().open(&path, Open::READ).unwrap();
    let mut rows = L1PartReader::open(file)
        .unwrap()
        .read_all_samples()
        .unwrap();
    rows[0].value = SampleValue::Float(999.0);
    let (bytes, meta) = encode_l1_part_bytes(
        L1PartBuildParams {
            part_id: part.part_id,
            tablet_id: TABLET,
            scope_id: SCOPE,
            level: part.level,
            hash_shard: part.hash_shard,
            zstd_level: 1,
        },
        rows,
    )
    .unwrap();
    assert_eq!(&meta, part);
    assert_ne!(fs::read(&path).unwrap(), bytes);
    let replacement = path.with_extension("replacement");
    fs::write(&replacement, bytes).unwrap();
    fs::rename(replacement, path).unwrap();
}

#[test]
fn real_129_part_rescan_and_late_seal_behind_the_cursor_only_put_changes() {
    let f = Fixture::new();
    let parts: Vec<_> = (10..=138).map(|ts| f.seal(ts)).collect();
    let (tier, calls) = counted(&f);
    let records = ArchiveBudget { parts: 130, ..TWO };
    let mut s = session(&f, &tier, records);
    let empty = s.record_usage();
    assert_eq!(empty.parts, 0);
    assert!(empty.bytes > 0);
    let first = uploaded(&mut s, 138, &parts[0]);
    for part in &parts[1..] {
        uploaded(&mut s, 138, part);
    }
    let full = s.record_usage();
    assert_eq!(s.recorded_parts(), 129);
    assert_eq!(
        full.bytes,
        empty.bytes + parts.iter().map(weak_bytes).sum::<usize>()
    );
    assert!(full.bytes <= records.bytes);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 129);
    calls.check(129, 129);

    // Exactly two pages for 129 hits. A narrower window cannot evict the tail.
    page(&mut s, 138, true);
    page(&mut s, 138, false);
    page(&mut s, 10, false);
    assert_eq!(s.record_usage(), full);
    calls.check(129, 129);
    eprintln!(
        "rescan parts=129 PUT={} GET={} slot_bytes={} usage={full:?} limit={records:?}",
        calls.puts.load(Ordering::SeqCst),
        calls.gets.load(Ordering::SeqCst),
        empty.bytes,
    );

    page(&mut s, 138, true);
    let late = f.seal(5);
    page(&mut s, 138, true); // The old tail is clean, but the new head is missing.
    uploaded(&mut s, 138, &late);
    page(&mut s, 138, true);
    page(&mut s, 138, false);
    calls.check(130, 130);
    assert_eq!(s.recorded_parts(), 130);
    assert_eq!(s.record_usage().bytes, full.bytes + weak_bytes(&late));

    replace(&f, &parts[0]);
    let changed = uploaded(&mut s, 138, &parts[0]);
    assert_ne!(changed, first);
    page(&mut s, 138, false);
    assert_eq!(s.recorded_parts(), 130);
    calls.check(131, 131);
    assert_eq!(
        fs::read(f.objects.path().join(changed.object_name())).unwrap(),
        fs::read(f.path(&parts[0])).unwrap()
    );
}

#[test]
fn count_and_weak_bytes_must_cover_the_window_before_any_new_put() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let (tier, calls) = counted(&f);
    let base = session(&f, &tier, TWO).record_usage().bytes;
    let exact = ArchiveBudget {
        parts: 2,
        bytes: base + weak_bytes(&a) + weak_bytes(&b),
    };
    for records in [
        ArchiveBudget::default(),
        ArchiveBudget { parts: 1, bytes: 0 },
        ArchiveBudget {
            parts: usize::MAX,
            bytes: usize::MAX,
        },
    ] {
        assert!(Scheduler::new_incremental(&tier, &f.pool, TABLET, SCOPE, TWO, records).is_err());
    }
    let small = ArchiveBudget {
        parts: 1,
        bytes: fs::metadata(f.path(&a)).unwrap().len() as usize - 1,
    };
    let mut capped = Scheduler::new_incremental(&tier, &f.pool, TABLET, SCOPE, small, TWO).unwrap();
    let round = capped.try_schedule(10).unwrap();
    assert!(round.more && round.too_large == 1 && round.queued.parts == 0);
    assert_eq!(capped.record_usage().parts, 0);
    calls.check(0, 0);
    for records in [
        ONE,
        ArchiveBudget {
            bytes: exact.bytes - 1,
            ..exact
        },
    ] {
        let mut s = session(&f, &tier, records);
        assert!(matches!(
            s.try_schedule(20),
            Err(ContractError::InvalidArgument(_))
        ));
        assert_eq!(s.in_flight(), ArchiveBudget::default());
        uploaded(&mut s, 10, &a);
        let used = s.record_usage();
        assert!(used.parts == 1 && used.bytes <= records.bytes);
        assert!(s.try_schedule(20).is_err());
        assert_eq!(s.record_usage(), used);
        page(&mut s, 10, false);
    }
    calls.check(2, 2);

    // Both running and queued jobs reserve their future record. A contended
    // collection cannot release the slots or start a third upload.
    let (tier, gate) = gated(&f, 0);
    let mut s = Scheduler::new_incremental(&tier, &f.pool, TABLET, SCOPE, TWO, exact).unwrap();
    queue_one(&mut s, 10);
    gate.started.recv_timeout(TIMEOUT).unwrap();
    let round = s.try_schedule(20).unwrap();
    assert!(round.more && round.queued.parts == 1);
    assert_eq!(s.recorded_parts(), 0);
    assert_eq!(s.record_usage(), exact);
    let busy = s.try_schedule(20).unwrap();
    assert!(busy.busy && busy.more);
    {
        let _guard = f.pool.lock();
        assert!(s.try_collect().is_empty());
        assert_eq!(s.record_usage(), exact);
    }
    gate.release.send(()).unwrap();
    let done = collect(&mut s);
    assert_eq!(done.len(), 2);
    assert!(done
        .iter()
        .all(|r| matches!(r.outcome, ArchiveOutcome::Archived(_))));
    assert_eq!(s.record_usage(), exact);
    page(&mut s, 20, false);
    assert_eq!(gate.puts.load(Ordering::SeqCst), 2);
}

#[test]
fn lost_replies_missing_file_and_stale_replacement_cannot_seed_a_hit() {
    let f = Fixture::new();
    let part = f.seal(10);
    let (tier, gate) = gated(&f, 2);
    let mut s = session(&f, &tier, ONE);
    let empty = s.record_usage();
    queue_one(&mut s, 10);
    gate.started.recv_timeout(TIMEOUT).unwrap();
    f.write(TABLET, SCOPE, 20, None, true);
    gate.release.send(()).unwrap();
    assert!(matches!(
        collect(&mut s)[0].outcome,
        ArchiveOutcome::Failed(_)
    ));
    assert_eq!(s.record_usage(), empty);
    assert_eq!(gate.puts.load(Ordering::SeqCst), 2);
    let original = uploaded(&mut s, 10, &part);
    page(&mut s, 10, false);

    let path = f.path(&part);
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    let failed = s.try_schedule(10).unwrap();
    assert!(failed.more && failed.failed == 1);
    assert_eq!(failed.first_error.unwrap().0, part.part_id);
    assert_eq!(s.record_usage(), empty);
    fs::rename(saved, path).unwrap();
    queue_one(&mut s, 10);
    replace(&f, &part);
    assert!(matches!(collect(&mut s)[0].outcome, ArchiveOutcome::Stale));
    assert_eq!(s.record_usage(), empty);
    assert_ne!(uploaded(&mut s, 10, &part), original);
    page(&mut s, 10, false);
    assert_eq!(gate.puts.load(Ordering::SeqCst), 5);
}

#[test]
fn compaction_reclaims_slots_and_loss_of_visibility_drops_the_merged_hit() {
    let f = Fixture::new();
    let a = f.seal(10);
    f.pool
        .lock()
        .advance_incumbent_epoch(TABLET, Epoch(2))
        .unwrap();
    let b = f.seal(20);
    let (tier, calls) = counted(&f);
    let mut s = session(&f, &tier, TWO);
    uploaded(&mut s, 10, &a);
    queue_one(&mut s, 20);
    let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
    let compaction = f
        .pool
        .lock()
        .compact_l1_parts(TABLET, &[a.part_id, b.part_id], 1, policy)
        .unwrap();
    let CompactionExecution::Merged {
        output: (_, merged),
        ..
    } = compaction
    else {
        panic!("expected merge");
    };
    assert!(matches!(collect(&mut s)[0].outcome, ArchiveOutcome::Stale));
    assert_eq!(s.record_usage().parts, 0);
    let receipt = uploaded(&mut s, 20, &merged);
    page(&mut s, 20, false);
    calls.check(3, 3);

    // A mixed-epoch part loses its visibility proof while the WAL is ahead.
    assert_ne!(merged.min_origin.epoch, merged.max_origin.epoch);
    let lose_and_restore = |s: &mut Incremental<'_, Counted>, ts| {
        f.write(TABLET, SCOPE, ts, None, false);
        let blocked = s.try_schedule(20).unwrap();
        assert!(blocked.more && blocked.busy && blocked.queued.parts == 0);
        assert_eq!(s.recorded_parts(), 0);
        let mut pool = f.pool.lock();
        let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq;
        pool.advance_committed_seq(TABLET, Epoch(2), seq).unwrap();
    };
    lose_and_restore(&mut s, 30);
    // The same rule holds across an outstanding job, even if the exact
    // catalog entry regains visibility before its reply is collected.
    queue_one(&mut s, 20);
    lose_and_restore(&mut s, 40);
    assert!(matches!(collect(&mut s)[0].outcome, ArchiveOutcome::Stale));
    assert_eq!(uploaded(&mut s, 20, &merged), receipt);
    calls.check(5, 5);
    f.pool.lock().fence_tablet(TABLET, Epoch(3)).unwrap();
    assert!(matches!(
        s.try_schedule(20),
        Err(ContractError::RoleMismatch { .. })
    ));
    assert_eq!(s.recorded_parts(), 0);
    calls.check(5, 5);
}

#[test]
fn reopened_catalog_and_new_session_do_not_inherit_local_successes() {
    let f = Fixture::new();
    let part = f.seal(10);
    let (tier, calls) = counted(&f);
    let mut s = session(&f, &tier, ONE);
    let receipt = uploaded(&mut s, 10, &part);
    let open = |path: &std::path::Path| {
        Pool::open(
            RealFs::default(),
            path,
            Arc::new(SimClock::new(1_000_000)),
            TabletPoolConfig::default(),
        )
        .unwrap()
    };
    {
        let spare = tempdir().unwrap();
        let mut pool = f.pool.lock();
        drop(std::mem::replace(&mut *pool, open(spare.path())));
        *pool = open(f.store.path());
        assert_eq!(pool.l1_parts(TABLET).unwrap(), vec![part.clone()]);
    }
    assert_eq!(uploaded(&mut s, 10, &part), receipt);
    calls.check(2, 2);

    // Stamps are local hints. Only an independent, uncached probe notices
    // remote loss. It cannot silently mutate another scheduler's records.
    let object = f.objects.path().join(receipt.object_name());
    fs::remove_file(&object).unwrap();
    page(&mut s, 10, false);
    calls.check(2, 2);
    assert!(tier.recover_receipt(f.store.path(), &part).is_err());
    page(&mut s, 10, false);
    calls.check(2, 3);
    assert!(f.path(&part).exists() && !object.exists());
    drop(s);
    let mut fresh = session(&f, &tier, ONE);
    assert_eq!(uploaded(&mut fresh, 10, &part), receipt);
    calls.check(3, 4);
    assert_eq!(fs::read(object).unwrap(), fs::read(f.path(&part)).unwrap());
}
