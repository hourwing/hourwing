// SPDX-License-Identifier: Apache-2.0

use super::*;

// The single worker sends a reply before it starts the next readback. Pause
// inside GET to leave exactly one reply ready, even on a slow test machine.
struct Stepped {
    inner: Counted,
    entered: mpsc::Sender<mpsc::Sender<()>>,
}

impl PartObjects for Stepped {
    fn put_if_absent(&self, key: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.inner.put_if_absent(key, bytes)
    }

    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.inner.get(key, dst)?;
        let (release, wait) = mpsc::channel();
        if self.entered.send(release).is_ok() {
            wait.recv_timeout(TIMEOUT).unwrap();
        }
        Ok(())
    }
}

struct Readbacks(mpsc::Receiver<mpsc::Sender<()>>);

impl Readbacks {
    fn next(&self) -> mpsc::Sender<()> {
        self.0.recv_timeout(TIMEOUT).unwrap()
    }
}

fn stepped(f: &Fixture) -> (ColdTier<Stepped>, Arc<Calls>, Readbacks) {
    let calls = Arc::new(Calls::default());
    let (entered, waiting) = mpsc::channel();
    let objects = Stepped {
        inner: Counted {
            dir: DirectoryObjects::open(f.objects.path()).unwrap(),
            calls: calls.clone(),
        },
        entered,
    };
    let tier = ColdTier::start(objects, LIMIT, 0).unwrap();
    (tier, calls, Readbacks(waiting))
}

#[test]
fn fifo_checks_the_pinned_files_on_both_sides_of_a_ready_reply() {
    let f = Fixture::new();
    let a = f.seal(10);
    for ts in 1..=129 {
        f.write(TABLET, ScopeId(8), ts, None, true);
        f.flush();
    }
    let b = f.seal(20);
    let (tier, calls, reads) = stepped(&f);
    let mut s = f.schedule(&tier, TWO);
    let first = s.try_schedule(10).unwrap().queued;
    assert_eq!(first.parts, 1);
    let release_a = reads.next();
    let second = s.try_schedule(20).unwrap().queued;
    assert_eq!(second.parts, 1);
    let both = ArchiveBudget {
        parts: 2,
        bytes: first.bytes + second.bytes,
    };
    assert!(s.try_collect().is_empty());
    assert_eq!(s.in_flight(), both);

    // Replace the queued file before its PUT. Remove the first original
    // only after the worker has already returned its successful receipt.
    replace(&f, &b);
    release_a.send(()).unwrap();
    let release_b = reads.next();
    let saved = f.path(&a).with_extension("saved");
    fs::rename(f.path(&a), &saved).unwrap();
    {
        let _guard = f.pool.lock();
        assert!(s.try_collect().is_empty());
        assert_eq!(s.in_flight(), both);
    }
    let done = s.try_collect();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].meta, a);
    assert!(matches!(done[0].outcome, ArchiveOutcome::Stale));
    assert_eq!(s.in_flight(), second);
    drop(reads);
    release_b.send(()).unwrap();
    let done = one(&mut s);
    assert_eq!(done.meta, b);
    assert!(matches!(done.outcome, ArchiveOutcome::Stale));
    calls.check(2, 2);

    fs::rename(saved, f.path(&a)).unwrap();
    for part in [&a, &b] {
        let round = s.try_schedule(part.time_window.max_ts).unwrap();
        assert_eq!(round.queued.parts, 1);
        let done = one(&mut s);
        assert_eq!(&done.meta, part);
        let ArchiveOutcome::Archived(receipt) = done.outcome else {
            panic!("expected a fresh receipt");
        };
        assert_eq!(
            fs::read(f.objects.path().join(receipt.object_name())).unwrap(),
            fs::read(f.path(part)).unwrap()
        );
    }
    assert_eq!(s.try_schedule(i64::MAX).unwrap().queued.parts, 0);
    calls.check(4, 4);
}

fn merge(f: &Fixture, a: &SingleScopePartMeta, b: &SingleScopePartMeta) -> SingleScopePartMeta {
    let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
    let merged = f
        .pool
        .lock()
        .compact_l1_parts(TABLET, &[a.part_id, b.part_id], 1, policy)
        .unwrap();
    let CompactionExecution::Merged {
        output: (_, part), ..
    } = merged
    else {
        panic!("expected a mixed-epoch merge");
    };
    assert_ne!(part.min_origin.epoch, part.max_origin.epoch);
    part
}

#[test]
fn one_reply_reconciles_prior_successes_and_retires_the_unfinished_job() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(40);
    f.pool
        .lock()
        .advance_incumbent_epoch(TABLET, Epoch(2))
        .unwrap();
    let kept = f.seal(5);
    let early = merge(&f, &a, &f.seal(20));
    let ready = f.seal(30);
    let late = merge(&f, &b, &f.seal(50));
    let (tier, calls, reads) = stepped(&f);
    let records = ArchiveBudget { parts: 4, ..TWO };
    let mut s = Scheduler::new_incremental(&tier, &f.pool, TABLET, SCOPE, TWO, records).unwrap();
    let base = s.record_usage().bytes;
    for part in [&kept, &early] {
        queue_one(&mut s, part.time_window.max_ts);
        reads.next().send(()).unwrap();
        let done = collect(&mut s);
        assert_eq!(&done[0].meta, part);
        assert!(matches!(done[0].outcome, ArchiveOutcome::Archived(_)));
    }
    queue_one(&mut s, 30);
    let release_ready = reads.next();
    let outstanding = s.try_schedule(50).unwrap().queued;
    assert_eq!(outstanding.parts, 1);
    let full = s.record_usage();
    assert_eq!(full.parts, 4);
    assert_eq!(
        full.bytes,
        base + weak_bytes(&kept) + weak_bytes(&early) + weak_bytes(&ready) + weak_bytes(&late)
    );
    f.write(TABLET, SCOPE, 60, None, false);
    // An empty poll must not reconcile the records yet.
    assert!(s.try_collect().is_empty());
    assert_eq!(s.record_usage(), full);
    release_ready.send(()).unwrap();
    let release_late = reads.next();

    // Only collection observes the WAL gap. The two single-epoch entries
    // stay visible. Both mixed entries lose their proof at the same fence.
    let done = s.try_collect();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].meta, ready);
    assert!(matches!(done[0].outcome, ArchiveOutcome::Archived(_)));
    assert_eq!(s.recorded_parts(), 2);
    assert_eq!(s.in_flight(), outstanding);
    assert_eq!(s.record_usage().parts, 3);
    assert_eq!(s.record_usage().bytes, full.bytes - weak_bytes(&early));
    calls.check(4, 4);
    {
        let mut pool = f.pool.lock();
        let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq;
        pool.advance_committed_seq(TABLET, Epoch(2), seq).unwrap();
    }
    drop(reads);
    release_late.send(()).unwrap();
    let done = collect(&mut s);
    assert_eq!(done[0].meta, late);
    assert!(matches!(done[0].outcome, ArchiveOutcome::Stale));
    assert_eq!(s.record_usage().parts, 2);
    assert_eq!(
        s.record_usage().bytes,
        base + weak_bytes(&kept) + weak_bytes(&ready)
    );
    calls.check(4, 4);

    uploaded(&mut s, 20, &early);
    uploaded(&mut s, 50, &late);
    page(&mut s, 50, false);
    assert_eq!(s.record_usage(), full);
    f.seal(70);
    assert_eq!(
        s.try_schedule(70).unwrap_err(),
        ContractError::InvalidArgument("cold incremental record count exhausted")
    );
    assert_eq!(s.record_usage(), full);
    assert_eq!(s.in_flight(), ArchiveBudget::default());
    calls.check(6, 6);
}

#[test]
fn reopening_equal_entries_invalidates_the_reply_and_the_other_success() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let (tier, calls) = counted(&f);
    let mut s = session(&f, &tier, TWO);
    let empty = s.record_usage();
    let first = uploaded(&mut s, 10, &a);
    queue_one(&mut s, 20);
    {
        let spare = Fixture::new();
        let mut pool = f.pool.lock();
        drop(std::mem::replace(&mut *pool, spare.pool.into_inner()));
        *pool = Pool::open(
            RealFs::default(),
            f.store.path(),
            Arc::new(SimClock::new(1_000_000)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        assert_eq!(pool.l1_parts(TABLET).unwrap(), [a.clone(), b.clone()]);
    }
    let done = collect(&mut s);
    assert_eq!(done[0].meta, b);
    assert!(matches!(done[0].outcome, ArchiveOutcome::Stale));
    assert_eq!(s.record_usage(), empty);
    calls.check(2, 2);

    assert_eq!(s.recheck_part(a.part_id, 10).unwrap(), (a, first));
    uploaded(&mut s, 20, &b);
    page(&mut s, 20, false);
    assert_eq!(s.recorded_parts(), 2);
    calls.check(3, 4);
}

#[test]
fn fencing_fails_incremental_collection_but_marks_fifo_stale() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let (tier, calls, reads) = stepped(&f);
    let mut s = session(&f, &tier, TWO);
    let mut fifo = f.schedule(&tier, ONE);
    let empty = s.record_usage();
    queue_one(&mut s, 10);
    reads.next().send(()).unwrap();
    assert!(matches!(
        collect(&mut s)[0].outcome,
        ArchiveOutcome::Archived(_)
    ));
    queue_one(&mut s, 20);
    let release = reads.next();
    assert_eq!(fifo.try_schedule(10).unwrap().queued.parts, 1);
    release.send(()).unwrap();
    let release_fifo = reads.next();
    f.pool.lock().fence_tablet(TABLET, Epoch(2)).unwrap();
    let done = s.try_collect();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].meta, b);
    assert!(matches!(
        done[0].outcome,
        ArchiveOutcome::Failed(ContractError::RoleMismatch { .. })
    ));
    assert_eq!(s.record_usage(), empty);
    assert_eq!(s.in_flight(), ArchiveBudget::default());
    release_fifo.send(()).unwrap();
    let done = one(&mut fifo);
    assert_eq!(done.meta, a);
    assert!(matches!(done.outcome, ArchiveOutcome::Stale));
    calls.check(3, 3);
}
