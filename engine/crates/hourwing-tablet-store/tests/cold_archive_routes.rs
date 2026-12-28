// SPDX-License-Identifier: Apache-2.0

#[path = "cold_archive_routes/background.rs"]
mod background;
#[path = "cold_archive_routes/incremental.rs"]
mod incremental;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeWriteBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, ScopeTier, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
    WriteExemplar,
};
use hourwing_tablet_store::{
    l1_part::cold::{
        ArchiveBudget, ArchiveCompletion, ArchiveOutcome, ArchiveRouteRound, ArchiveRoutes,
        ArchivedPart, ColdTier, DirectoryObjects, PartObjects,
    },
    l1_part_filename, CompactionExecution, PersistentTabletPool, ScopeTierConfig, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};
use std::{fs, io, thread};
use tempfile::{tempdir, TempDir};

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Driver<'a, S, const INCREMENTAL: bool = false> =
    ArchiveRoutes<'a, S, SimClock, Mutex<Pool>, INCREMENTAL>;
type Route = (TabletId, ScopeId);
const A: Route = (TabletId(1), ScopeId(7));
const B: Route = (TabletId(2), ScopeId(7));
const C: Route = (TabletId(1), ScopeId(8));
const OTHER: Route = (TabletId(2), ScopeId(8));
const EPOCH: Epoch = Epoch(1);
const TIMEOUT: Duration = Duration::from_secs(10);
const LIMIT: usize = 1 << 20;
const TWO: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: LIMIT,
};

struct Fixture {
    pool: Mutex<Pool>,
    store: TempDir,
    objects: TempDir,
}

impl Fixture {
    fn new() -> Self {
        let store = tempdir().unwrap();
        let mut pool = Pool::open(
            RealFs::default(),
            store.path(),
            Arc::new(SimClock::new(1_000_000)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        for (tablet, start) in [(A.0, 0), (B.0, 128)] {
            let slots = SlotRange::new(start, start + 127).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tablet,
                slots,
                EPOCH,
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, EPOCH),
            ))
            .unwrap();
        }
        Self {
            pool: Mutex::new(pool),
            store,
            objects: tempdir().unwrap(),
        }
    }

    fn write(&self, route: Route, ts: i64, exemplar: bool) -> SeriesId {
        self.write_with_commit(route, ts, exemplar, true)
    }

    fn write_with_commit(
        &self,
        (tablet, scope): Route,
        ts: i64,
        exemplar: bool,
        commit: bool,
    ) -> SeriesId {
        let mut pool = self.pool.try_lock().expect("archiving must release pool");
        let fence = pool.tablet_fence_state(tablet).unwrap();
        let epoch = fence.installed_epoch;
        let seq = fence.durable_seq.0 + 1;
        let slot = SlotId(fence.slot_range.start + 1);
        let (def, new) = pool
            .allocate_series(
                tablet,
                scope,
                slot,
                vec![CanonicalLabel::new("__name__", "archive_routes").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        let sid = def.series_id;
        let ack = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tablet,
                epoch,
                scope_id: scope,
                sub_batch_id: SubBatchId((u128::from(tablet.0) << 64) | u128::from(seq)),
                payload_sha256: [seq as u8; 32],
                series_defs: if new { vec![def] } else { Vec::new() },
                samples: vec![(sid, ts, SampleValue::Float(ts as f64))],
                exemplars: if exemplar {
                    vec![WriteExemplar {
                        series_id: sid,
                        timestamp_ms: ts,
                        value: 3.5,
                        labels: vec![CanonicalLabel::new("trace_id", "larger-part").unwrap()],
                    }]
                } else {
                    Vec::new()
                },
            }],
        });
        assert_eq!(ack.wal_sync_ops, 1);
        assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
        if commit {
            pool.advance_committed_seq(tablet, epoch, TabletSeq(seq))
                .unwrap();
        }
        sid
    }

    fn seal(&self, route: Route, ts: i64, exemplar: bool) -> SingleScopePartMeta {
        self.write(route, ts, exemplar);
        let mut pool = self.pool.lock();
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 1);
        let mut parts = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
        assert_eq!(parts.len(), 1);
        parts.pop().unwrap()
    }

    fn directory(&self) -> DirectoryObjects {
        DirectoryObjects::open(self.objects.path()).unwrap()
    }

    fn len(&self, meta: &SingleScopePartMeta) -> usize {
        fs::metadata(self.store.path().join(l1_part_filename(meta.part_id)))
            .unwrap()
            .len() as usize
    }

    fn enqueue<const INCREMENTAL: bool>(
        &self,
        driver: &mut Driver<'_, impl PartObjects, INCREMENTAL>,
        meta: &SingleScopePartMeta,
    ) {
        let before = driver.in_flight().unwrap();
        let step = turn(driver, (meta.tablet_id, meta.scope_id));
        assert_eq!(step.deferred, 0);
        let round = step.result.unwrap();
        assert!(!round.busy);
        assert_eq!(round.failed, 0);
        let bytes = self.len(meta);
        assert_eq!(round.queued, ArchiveBudget { parts: 1, bytes });
        assert_eq!(
            driver.in_flight().unwrap(),
            ArchiveBudget {
                parts: before.parts + 1,
                bytes: before.bytes + bytes,
            }
        );
    }

    fn verify(
        &self,
        tier: &ColdTier<impl PartObjects>,
        done: ArchiveCompletion,
        expected: &SingleScopePartMeta,
    ) -> ArchivedPart {
        assert_eq!(&done.meta, expected);
        let part = match done.outcome {
            ArchiveOutcome::Archived(key) => key,
            other => panic!("unexpected outcome {other:?}"),
        };
        let source = self.store.path().join(l1_part_filename(expected.part_id));
        assert_eq!(
            fs::read(self.objects.path().join(part.object_name())).unwrap(),
            fs::read(source).unwrap()
        );
        let cold = tier.open(&part, expected).unwrap();
        assert!(!cold.read_all_samples().unwrap().is_empty());
        part
    }
}

fn turn<const INCREMENTAL: bool>(
    driver: &mut Driver<'_, impl PartObjects, INCREMENTAL>,
    route: Route,
) -> ArchiveRouteRound {
    let step = driver.try_schedule(i64::MAX);
    assert_eq!((step.tablet_id, step.scope_id), route);
    step
}

fn busy<const INCREMENTAL: bool>(
    driver: &mut Driver<'_, impl PartObjects, INCREMENTAL>,
    route: Route,
) {
    let before = driver.in_flight().unwrap();
    let round = turn(driver, route).result.unwrap();
    assert!(round.busy);
    assert_eq!(round.queued, ArchiveBudget::default());
    assert_eq!(driver.in_flight().unwrap(), before);
}

fn collect_one<const INCREMENTAL: bool>(
    driver: &mut Driver<'_, impl PartObjects, INCREMENTAL>,
) -> ArchiveCompletion {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let mut ready = driver.try_collect();
        if let Some(done) = ready.pop() {
            assert!(ready.is_empty());
            return done;
        }
        assert!(Instant::now() < deadline, "missing archive reply");
        thread::sleep(Duration::from_millis(1));
    }
}

// Pause each PUT after the atomic create. Starting the next one proves the
// preceding job's reply is ready, without relying on worker timing.
struct PausedDirectory {
    inner: DirectoryObjects,
    entered: mpsc::Sender<ArchivedPart>,
    release: Mutex<mpsc::Receiver<io::Result<()>>>,
}

impl PartObjects for PausedDirectory {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.inner.put_if_absent(part, bytes)?;
        self.entered.send(part.clone()).map_err(io::Error::other)?;
        self.release
            .lock()
            .recv_timeout(TIMEOUT)
            .map_err(io::Error::other)?
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.inner.get(part, dst)
    }
}

struct Gate {
    entered: mpsc::Receiver<ArchivedPart>,
    release: mpsc::Sender<io::Result<()>>,
}

impl Gate {
    fn start(f: &Fixture) -> (ColdTier<PausedDirectory>, Self) {
        let (objects, gate) = Self::paused(f);
        (ColdTier::start(objects, LIMIT, 0).unwrap(), gate)
    }

    fn paused(f: &Fixture) -> (PausedDirectory, Self) {
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let objects = PausedDirectory {
            inner: f.directory(),
            entered,
            release: Mutex::new(wait),
        };
        let gate = Self {
            entered: ready,
            release,
        };
        (objects, gate)
    }

    fn started(&self) -> ArchivedPart {
        self.entered.recv_timeout(TIMEOUT).unwrap()
    }

    fn finish(&self) {
        self.release.send(Ok(())).unwrap();
    }

    fn lose_reply(&self) {
        self.release
            .send(Err(io::ErrorKind::TimedOut.into()))
            .unwrap();
    }
}

#[test]
fn registration_is_explicit_unique_and_disabled_by_either_zero() {
    let f = Fixture::new();
    f.seal(A, 10, false);
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    let invalid_routes: [&[Route]; 3] = [&[], &[A, B, A], &[(TabletId::INVALID, A.1)]];
    for invalid in invalid_routes {
        assert!(matches!(
            Driver::new(&tier, &f.pool, invalid, TWO),
            Err(ContractError::InvalidArgument(_))
        ));
    }
    for limit in [
        ArchiveBudget { parts: 0, ..TWO },
        ArchiveBudget { bytes: 0, ..TWO },
    ] {
        let mut driver = Driver::new(&tier, &f.pool, &[A, B], limit).unwrap();
        let step = turn(&mut driver, A).result.unwrap();
        assert!(!step.busy);
        assert_eq!(step.queued, ArchiveBudget::default());
        assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
    }
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 0);
}

#[test]
fn one_slot_alternates_real_tablets_and_scopes_in_registration_order() {
    let f = Fixture::new();
    f.seal(OTHER, 1, false);
    let first = [B, C, A].map(|route| f.seal(route, 10, false));
    let second = [B, C, A].map(|route| f.seal(route, 20, false));
    let tier = ColdTier::start(f.directory(), LIMIT, 0).unwrap();
    let limit = ArchiveBudget { parts: 1, ..TWO };
    let mut driver = Driver::new(&tier, &f.pool, &[B, C, A], limit).unwrap();
    for pass in [&first, &second] {
        for (meta, next) in pass.iter().zip([C, A, B]) {
            f.enqueue(&mut driver, meta);
            busy(&mut driver, next);
            let key = f.verify(&tier, collect_one(&mut driver), meta);
            assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
            if meta.tablet_id == B.0 {
                assert!(tier.open(&key, &first[2]).is_err());
            }
        }
    }
    for route in [B, C, A] {
        let round = turn(&mut driver, route).result.unwrap();
        assert_eq!(round.queued.parts, 0);
        assert!(!round.more);
    }
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 6);
}

#[test]
fn remaining_bytes_are_lent_once_and_a_deferred_route_gets_a_full_turn() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let b = f.seal(B, 20, true);
    let c = f.seal(C, 30, false);
    let bytes = (f.len(&a) + f.len(&c)).max(f.len(&b));
    assert!(bytes < f.len(&a) + f.len(&b));
    let (tier, gate) = Gate::start(&f);
    let limit = ArchiveBudget { bytes, ..TWO };
    let mut driver = Driver::new(&tier, &f.pool, &[A, B, C], limit).unwrap();
    f.enqueue(&mut driver, &a);
    let running = gate.started();
    let step = turn(&mut driver, B);
    assert_eq!(step.deferred, 1);
    let round = step.result.unwrap();
    assert_eq!(round.too_large, 0);
    assert_eq!(round.queued.parts, 0);
    assert_eq!(driver.in_flight().unwrap().bytes, f.len(&a));
    f.enqueue(&mut driver, &c);
    busy(&mut driver, A);
    gate.finish();
    let queued = gate.started();
    {
        let _guard = f.pool.lock();
        assert!(driver.try_collect().is_empty());
        let used = driver.in_flight().unwrap();
        assert_eq!(used.parts, 2);
        assert_eq!(used.bytes, f.len(&a) + f.len(&c));
        busy(&mut driver, A);
    }
    assert_eq!(f.verify(&tier, collect_one(&mut driver), &a), running);
    assert_eq!(driver.in_flight().unwrap().bytes, f.len(&c));
    assert_eq!(turn(&mut driver, A).result.unwrap().queued.parts, 0);
    busy(&mut driver, B);
    gate.finish();
    assert_eq!(f.verify(&tier, collect_one(&mut driver), &c), queued);
    f.enqueue(&mut driver, &b);
    let retried = gate.started();
    gate.finish();
    assert_eq!(f.verify(&tier, collect_one(&mut driver), &b), retried);
    assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
}

#[test]
fn a_partial_pass_that_queued_a_smaller_part_still_revisits_the_skipped_prefix() {
    let f = Fixture::new();
    let [a1, a2, a3] = [10, 20, 30].map(|ts| f.seal(A, ts, false));
    let large = f.seal(B, 10, true);
    let small = f.seal(B, 20, false);
    let tail = f.seal(B, 30, false);
    let bytes = (f.len(&a1) + f.len(&small)).max(f.len(&large));
    assert!(bytes < f.len(&a1) + f.len(&large));
    let (tier, gate) = Gate::start(&f);
    let limit = ArchiveBudget { bytes, ..TWO };
    let mut driver = Driver::new(&tier, &f.pool, &[A, B], limit).unwrap();
    f.enqueue(&mut driver, &a1);
    gate.started();
    let step = turn(&mut driver, B);
    assert_eq!(step.deferred, 1);
    let round = step.result.unwrap();
    assert_eq!(round.too_large, 0);
    assert_eq!(round.queued.bytes, f.len(&small));
    assert!(round.more);
    assert!(driver.in_flight().unwrap().bytes <= bytes);
    gate.finish();
    gate.started();
    f.verify(&tier, collect_one(&mut driver), &a1);
    gate.finish();
    f.verify(&tier, collect_one(&mut driver), &small);

    // B first finishes the tail, then wraps to the skipped large file.
    for (competing, expected) in [(&a2, &tail), (&a3, &large)] {
        f.enqueue(&mut driver, competing);
        gate.started();
        busy(&mut driver, B);
        gate.finish();
        f.verify(&tier, collect_one(&mut driver), competing);
        f.enqueue(&mut driver, expected);
        gate.started();
        gate.finish();
        f.verify(&tier, collect_one(&mut driver), expected);
    }
    assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
}

#[test]
fn contention_and_lost_replies_preserve_charges_and_do_not_block_hot_writes() {
    let f = Fixture::new();
    let a = f.seal(A, 10, false);
    let b = f.seal(B, 20, false);
    let outside = f.seal(OTHER, 5, false);
    let (tier, gate) = Gate::start(&f);
    let limit = ArchiveBudget {
        parts: usize::MAX,
        bytes: usize::MAX,
    };
    let mut driver = Driver::new(&tier, &f.pool, &[A, B], limit).unwrap();
    {
        let _guard = f.pool.lock();
        busy(&mut driver, A);
    }
    f.enqueue(&mut driver, &a);
    let first = gate.started();
    let early = driver.try_schedule(10);
    assert_eq!((early.tablet_id, early.scope_id), B);
    assert_eq!(early.result.unwrap().queued.parts, 0);
    busy(&mut driver, A);
    // This independent caller occupies the tier queue but is outside our budget.
    let external = tier.try_archive(f.store.path(), outside).unwrap();
    busy(&mut driver, B);
    assert_eq!(driver.in_flight().unwrap().bytes, f.len(&a));
    let sid = f.write(A, 30, false);
    {
        let pool = f.pool.try_lock().unwrap();
        let view = pool
            .open_read_view(A.0, A.1, ReadWatermark::new(EPOCH, TabletSeq(2)))
            .unwrap();
        let rows = view
            .query_series_samples(sid, TimeRange::inclusive(10, 30).unwrap())
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].timestamp_ms, 30);
    }
    gate.lose_reply();
    assert_eq!(gate.started(), first);
    gate.lose_reply();
    let outside_key = gate.started();
    // Both attempts have failed. A still counts until its reply is collected.
    f.enqueue(&mut driver, &b);
    busy(&mut driver, A);
    gate.finish();
    let healthy = gate.started();
    assert_eq!(
        external.recv_timeout(TIMEOUT).unwrap().unwrap(),
        outside_key
    );
    let failed = collect_one(&mut driver);
    assert_eq!(failed.meta, a);
    assert!(matches!(
        failed.outcome,
        ArchiveOutcome::Failed(ContractError::StorageIo(_))
    ));
    assert_eq!(driver.in_flight().unwrap().bytes, f.len(&b));
    f.enqueue(&mut driver, &a);
    gate.finish();
    assert_eq!(gate.started(), first);
    assert_eq!(f.verify(&tier, collect_one(&mut driver), &b), healthy);
    gate.finish();
    assert_eq!(f.verify(&tier, collect_one(&mut driver), &a), first);
    assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 3);
}

#[test]
fn permanent_limits_and_a_missing_tablet_do_not_starve_eligible_files() {
    let f = Fixture::new();
    let large = f.seal(A, 10, true);
    let small = f.seal(A, 20, false);
    let other = f.seal(B, 10, false);
    let cap = f.len(&small).max(f.len(&other));
    assert!(f.len(&large) > cap);
    let absent = (TabletId(99), A.1);
    for (tier_bytes, bytes) in [(LIMIT, cap), (cap, LIMIT)] {
        let tier = ColdTier::start(f.directory(), tier_bytes, 0).unwrap();
        let limit = ArchiveBudget { bytes, ..TWO };
        let mut driver = Driver::new(&tier, &f.pool, &[A, absent, B], limit).unwrap();
        let step = turn(&mut driver, A);
        assert_eq!(step.deferred, 0);
        let round = step.result.unwrap();
        assert_eq!(round.too_large, 1);
        assert_eq!(round.queued.bytes, f.len(&small));
        f.verify(&tier, collect_one(&mut driver), &small);
        assert!(matches!(
            turn(&mut driver, absent).result,
            Err(ContractError::UnknownTablet(id)) if id == absent.0
        ));
        f.enqueue(&mut driver, &other);
        f.verify(&tier, collect_one(&mut driver), &other);
        assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
    }
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 2);
}

#[test]
fn compaction_invalidates_only_the_replaced_route_running_or_queued() {
    for order in [[A, B], [B, A]] {
        let f = Fixture::new();
        let a = f.seal(A, 10, false);
        let newer = f.seal(A, 20, false);
        let b = f.seal(B, 15, false);
        let (tier, gate) = Gate::start(&f);
        let mut driver = Driver::new(&tier, &f.pool, &order, TWO).unwrap();
        let [first, second] = order.map(|route| if route == A { &a } else { &b });
        f.enqueue(&mut driver, first);
        let running = gate.started();
        f.enqueue(&mut driver, second);
        let charged = driver.in_flight().unwrap();
        let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
        let merged = f
            .pool
            .try_lock()
            .unwrap()
            .compact_l1_parts(A.0, &[a.part_id, newer.part_id], 1, policy)
            .unwrap();
        let CompactionExecution::Merged {
            output: (_, meta), ..
        } = merged
        else {
            panic!("expected a merged part");
        };
        assert_eq!(driver.in_flight().unwrap(), charged);
        busy(&mut driver, order[0]);
        gate.finish();
        let queued = gate.started();
        for (expected, key) in [(first, running), (second, queued)] {
            let done = collect_one(&mut driver);
            assert_eq!(&done.meta, expected);
            if expected.tablet_id == A.0 {
                assert!(matches!(done.outcome, ArchiveOutcome::Stale));
                assert!(tier.open(&key, &meta).is_err());
            } else {
                assert_eq!(f.verify(&tier, done, &b), key);
            }
            if expected == first {
                gate.finish();
            }
        }
        assert_eq!(driver.in_flight().unwrap(), ArchiveBudget::default());
        for route in order {
            if route == A {
                f.enqueue(&mut driver, &meta);
                gate.started();
                gate.finish();
                let receipt = f.verify(&tier, collect_one(&mut driver), &meta);
                let cold = tier.open(&receipt, &meta).unwrap();
                assert_eq!(cold.read_all_samples().unwrap().len(), 2);
            } else {
                assert_eq!(turn(&mut driver, B).result.unwrap().queued.parts, 0);
            }
        }
    }
}
