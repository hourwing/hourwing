// SPDX-License-Identifier: Apache-2.0

#[path = "cold_scheduler/incremental.rs"]
mod incremental;

use hourwing_faultfs::{Fs, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeWriteBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, ScopeTier, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
    WriteExemplar,
};
use hourwing_tablet_store::{
    encode_l1_part_bytes,
    l1_part::cold::{
        ArchiveBudget, ArchiveCompletion, ArchiveOutcome, ArchiveScheduler, ArchivedPart, ColdTier,
        DirectoryObjects, PartObjects,
    },
    l1_part_filename, CompactionExecution, L1PartBuildParams, L1PartReader, PersistentTabletPool,
    ScopeTierConfig, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
};
use std::time::{Duration, Instant};
use std::{fs, io, thread};
use tempfile::{tempdir, TempDir};

const TABLET: TabletId = TabletId(1);
const OTHER: TabletId = TabletId(2);
const SCOPE: ScopeId = ScopeId(7);
const EPOCH: Epoch = Epoch(1);
const LIMIT: usize = 1 << 20;
const TIMEOUT: Duration = Duration::from_secs(10);
const TWO: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: LIMIT,
};

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Scheduler<'a, S> = ArchiveScheduler<'a, S, SimClock, Mutex<Pool>>;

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
        for (tablet, start) in [(TABLET, 0), (OTHER, 128)] {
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

    fn write(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        ts: i64,
        exemplar: Option<i64>,
        commit: bool,
    ) -> SeriesId {
        let mut pool = self.pool.try_lock().expect("archive must release pool");
        let fence = pool.tablet_fence_state(tablet).unwrap();
        let epoch = fence.installed_epoch;
        let seq = fence.durable_seq.0 + 1;
        let slot = SlotId(fence.slot_range.start + 1);
        let (def, new) = pool
            .allocate_series(
                tablet,
                scope,
                slot,
                vec![CanonicalLabel::new("__name__", "archive_history").unwrap()],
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
                exemplars: exemplar
                    .into_iter()
                    .map(|timestamp_ms| WriteExemplar {
                        series_id: sid,
                        timestamp_ms,
                        value: 3.5,
                        labels: vec![CanonicalLabel::new("trace_id", "sealed").unwrap()],
                    })
                    .collect(),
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

    fn flush(&self) -> SingleScopePartMeta {
        let mut pool = self.pool.lock();
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 1);
        let mut out = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
        assert_eq!(out.len(), 1);
        out.pop().unwrap()
    }

    fn seal(&self, ts: i64) -> SingleScopePartMeta {
        self.write(TABLET, SCOPE, ts, None, true);
        self.flush()
    }

    fn path(&self, meta: &SingleScopePartMeta) -> PathBuf {
        self.store.path().join(l1_part_filename(meta.part_id))
    }

    fn tier(&self) -> ColdTier<DirectoryObjects> {
        ColdTier::start(
            DirectoryObjects::open(self.objects.path()).unwrap(),
            LIMIT,
            0,
        )
        .unwrap()
    }

    fn schedule<'a, S: PartObjects>(
        &'a self,
        tier: &'a ColdTier<S>,
        limit: ArchiveBudget,
    ) -> Scheduler<'a, S> {
        ArchiveScheduler::new(tier, &self.pool, TABLET, SCOPE, limit)
    }

    fn verify(
        &self,
        tier: &ColdTier<impl PartObjects>,
        done: ArchiveCompletion,
        expected: &SingleScopePartMeta,
    ) -> ArchivedPart {
        assert_eq!(&done.meta, expected);
        let part = match done.outcome {
            ArchiveOutcome::Archived(part) => part,
            other => panic!("unexpected outcome {other:?}"),
        };
        let source = self.path(expected);
        assert_eq!(
            fs::read(self.objects.path().join(part.object_name())).unwrap(),
            fs::read(&source).unwrap()
        );
        let local =
            L1PartReader::open(RealFs::default().open(&source, Open::READ).unwrap()).unwrap();
        let cold = tier.open(&part, &done.meta).unwrap();
        assert_eq!(
            cold.read_all_samples().unwrap(),
            local.read_all_samples().unwrap()
        );
        assert_eq!(
            cold.read_all_exemplars().unwrap(),
            local.read_all_exemplars().unwrap()
        );
        part
    }
}

fn drain(scheduler: &mut Scheduler<'_, impl PartObjects>) -> Vec<ArchiveCompletion> {
    let deadline = Instant::now() + TIMEOUT;
    let mut results = Vec::new();
    while scheduler.in_flight().parts != 0 {
        results.extend(scheduler.try_collect());
        assert!(Instant::now() < deadline, "archive did not finish");
        if scheduler.in_flight().parts != 0 {
            thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(scheduler.in_flight(), ArchiveBudget::default());
    results
}

fn one(scheduler: &mut Scheduler<'_, impl PartObjects>) -> ArchiveCompletion {
    let mut results = drain(scheduler);
    assert_eq!(results.len(), 1);
    results.pop().unwrap()
}

#[test]
fn only_published_route_and_complete_windows_are_selected_oldest_first() {
    let f = Fixture::new();
    let newer = f.seal(30);
    f.write(OTHER, SCOPE, 1, None, true);
    f.flush();
    f.write(TABLET, ScopeId(8), 2, None, true);
    f.flush();
    f.write(TABLET, SCOPE, 5, Some(20), true);
    let straddling = f.flush();
    let oldest = f.seal(10);
    f.write(TABLET, SCOPE, 3, None, true);
    assert_eq!(f.pool.lock().sim_step_checkpoint_l0().unwrap().len(), 1);
    f.write(TABLET, SCOPE, 4, None, true);
    let tier = f.tier();
    let mut s = f.schedule(&tier, ArchiveBudget { parts: 1, ..TWO });
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 0);
    {
        let _guard = f.pool.lock();
        assert!(s.try_schedule(30).unwrap().busy);
    }
    assert_eq!(s.try_schedule(9).unwrap().queued.parts, 0);
    assert_eq!(s.try_schedule(30).unwrap().queued.parts, 1);
    assert_eq!(s.try_schedule(30).unwrap().queued.parts, 0);
    f.verify(&tier, one(&mut s), &oldest);
    assert_eq!(s.try_schedule(19).unwrap().queued.parts, 0);
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
    f.verify(&tier, one(&mut s), &straddling);
    assert_eq!(s.try_schedule(30).unwrap().queued.parts, 1);
    f.verify(&tier, one(&mut s), &newer);
    assert_eq!(s.try_schedule(i64::MAX).unwrap().queued.parts, 0);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 3);
}

#[test]
fn sealed_but_uncommitted_data_waits_for_visibility() {
    let f = Fixture::new();
    f.write(TABLET, SCOPE, 10, None, false);
    let meta = f.flush();
    let tier = f.tier();
    let mut s = f.schedule(&tier, TWO);
    assert_eq!(s.try_schedule(10).unwrap().queued.parts, 0);
    f.pool
        .lock()
        .advance_committed_seq(TABLET, EPOCH, TabletSeq(1))
        .unwrap();
    assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
    f.verify(&tier, one(&mut s), &meta);
}

#[test]
fn encoded_byte_budget_includes_uncollected_jobs_across_rounds() {
    let f = Fixture::new();
    f.write(TABLET, SCOPE, 10, Some(10), true);
    let a = f.flush();
    let b = f.seal(20);
    let len = |m| fs::metadata(f.path(m)).unwrap().len() as usize;
    let (x, y) = (len(&a), len(&b));
    assert!(x > y);
    let tier = f.tier();
    for limit in [
        ArchiveBudget::default(),
        ArchiveBudget {
            parts: 0,
            bytes: LIMIT,
        },
        ArchiveBudget { parts: 1, bytes: 0 },
    ] {
        assert_eq!(
            f.schedule(&tier, limit)
                .try_schedule(20)
                .unwrap()
                .queued
                .parts,
            0
        );
    }
    let mut small = f.schedule(&tier, ArchiveBudget { parts: 2, bytes: y });
    let round = small.try_schedule(20).unwrap();
    assert_eq!(round.too_large, 1);
    assert_eq!(round.queued, ArchiveBudget { parts: 1, bytes: y });
    f.verify(&tier, one(&mut small), &b);
    let capped = ColdTier::start(DirectoryObjects::open(f.objects.path()).unwrap(), y, 0).unwrap();
    let mut limited = f.schedule(&capped, TWO);
    let round = limited.try_schedule(20).unwrap();
    assert_eq!(round.too_large, 1);
    assert_eq!(round.queued, ArchiveBudget { parts: 1, bytes: y });
    f.verify(&capped, one(&mut limited), &b);
    let mut s = f.schedule(
        &tier,
        ArchiveBudget {
            parts: 2,
            bytes: x + y - 1,
        },
    );
    let round = s.try_schedule(20).unwrap();
    assert_eq!(round.too_large, 1);
    assert_eq!(round.queued, ArchiveBudget { parts: 1, bytes: x });
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 0);
    assert_eq!(s.in_flight(), round.queued);
    f.verify(&tier, one(&mut s), &a);
    assert_eq!(s.try_schedule(20).unwrap().queued.bytes, y);
    f.verify(&tier, one(&mut s), &b);
}

#[test]
fn bad_page_does_not_publish_or_starve_other_parts_and_repair_is_retryable() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let path = f.path(&a);
    let saved = f.store.path().join("saved");
    fs::rename(&path, &saved).unwrap();
    let mut broken = fs::read(&saved).unwrap();
    broken[0] ^= 1;
    fs::write(&path, &broken).unwrap();
    let tier = f.tier();
    let mut s = f.schedule(&tier, ArchiveBudget { parts: 1, ..TWO });
    let first = s.try_schedule(20).unwrap();
    assert_eq!(first.queued.parts, 1);
    assert!(first.more);
    let failed = one(&mut s);
    assert_eq!(failed.meta, a);
    assert!(matches!(failed.outcome, ArchiveOutcome::Failed(_)));
    assert_eq!(fs::read(&path).unwrap(), broken);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 0);
    let next = s.try_schedule(20).unwrap();
    assert_eq!(next.queued.parts, 1);
    assert!(!next.more);
    f.verify(&tier, one(&mut s), &b);
    fs::rename(&path, f.store.path().join("damaged")).unwrap();
    fs::copy(&saved, &path).unwrap();
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
    let first = f.verify(&tier, one(&mut s), &a);
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 0);
    // The same ID, metadata and length on a different inode require revalidation.
    fs::rename(&path, f.store.path().join("previous")).unwrap();
    fs::rename(&saved, &path).unwrap();
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
    assert_eq!(f.verify(&tier, one(&mut s), &a), first);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 2);
}

// Pause the first PUT before publication. If requested, lose both initial
// acknowledgements after actual atomic creates. No sleeps coordinate the race.
struct GatedDirectory {
    dir: DirectoryObjects,
    started: mpsc::Sender<()>,
    wait: Mutex<Option<mpsc::Receiver<()>>>,
    puts: Arc<AtomicUsize>,
    lose: usize,
}

impl PartObjects for GatedDirectory {
    fn put_if_absent(&self, key: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        let attempt = self.puts.fetch_add(1, Ordering::SeqCst);
        if let Some(wait) = self.wait.lock().take() {
            self.started.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        }
        self.dir.put_if_absent(key, bytes)?;
        if attempt < self.lose {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }

    fn get(&self, key: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.dir.get(key, dst)
    }
}

struct Gate {
    started: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
    puts: Arc<AtomicUsize>,
}

fn gated(f: &Fixture, lose: usize) -> (ColdTier<GatedDirectory>, Gate) {
    let (started, ready) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let puts = Arc::new(AtomicUsize::new(0));
    let backend = GatedDirectory {
        dir: DirectoryObjects::open(f.objects.path()).unwrap(),
        started,
        wait: Mutex::new(Some(wait)),
        puts: puts.clone(),
        lose,
    };
    (
        ColdTier::start(backend, LIMIT, 0).unwrap(),
        Gate {
            started: ready,
            release,
            puts,
        },
    )
}

#[test]
fn saturation_and_lost_replies_leave_writes_and_local_reads_available() {
    let f = Fixture::new();
    let a = f.seal(10);
    let b = f.seal(20);
    let original = fs::read(f.path(&a)).unwrap();
    f.write(TABLET, ScopeId(8), 5, None, true);
    let unrelated = f.flush();
    let (tier, gate) = gated(&f, 2);
    let mut s = f.schedule(&tier, TWO);
    assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
    gate.started.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(s.try_schedule(10).unwrap().queued.parts, 0);
    let other = tier.try_archive(f.store.path(), unrelated).unwrap();
    let round = s.try_schedule(20).unwrap();
    assert!(round.busy);
    assert!(round.more);
    assert_eq!(round.queued.parts, 0);
    assert_eq!(s.in_flight().parts, 1);

    let sid = f.write(TABLET, SCOPE, 30, None, true);
    let read = || {
        let pool = f.pool.try_lock().unwrap();
        let view = pool
            .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq(4)))
            .unwrap();
        let rows = view
            .query_series_samples(sid, TimeRange::inclusive(10, 30).unwrap())
            .unwrap();
        assert_eq!(rows.len(), 3);
        for (row, ts) in rows.iter().zip([10, 20, 30]) {
            assert_eq!(
                (row.timestamp_ms, &row.value),
                (ts, &SampleValue::Float(ts as f64))
            );
        }
    };
    read();
    gate.release.send(()).unwrap();
    other.recv_timeout(TIMEOUT).unwrap().unwrap();
    {
        let _guard = f.pool.lock();
        assert!(s.try_collect().is_empty());
        assert_eq!(s.in_flight().parts, 1);
    }
    assert!(matches!(
        one(&mut s).outcome,
        ArchiveOutcome::Failed(ContractError::StorageIo(_))
    ));
    read();
    assert_eq!(fs::read(f.path(&a)).unwrap(), original);
    assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
    f.verify(&tier, one(&mut s), &a);
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
    f.verify(&tier, one(&mut s), &b);
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 0);
    assert_eq!(gate.puts.load(Ordering::SeqCst), 5);
    assert_eq!(fs::read_dir(f.objects.path()).unwrap().count(), 3);
    read();
}

#[test]
fn compaction_invalidates_running_and_queued_receipts_and_archives_the_merge() {
    let f = Fixture::new();
    let a = f.seal(10);
    f.pool
        .lock()
        .advance_incumbent_epoch(TABLET, Epoch(2))
        .unwrap();
    let b = f.seal(20);
    let (tier, gate) = gated(&f, 0);
    let mut s = f.schedule(&tier, TWO);
    assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
    gate.started.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
    assert_eq!(s.in_flight().parts, 2);
    assert!(s.try_schedule(20).unwrap().busy);
    let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
    let merged = f
        .pool
        .try_lock()
        .unwrap()
        .compact_l1_parts(TABLET, &[a.part_id, b.part_id], 1, policy)
        .unwrap();
    let CompactionExecution::Merged {
        output: (path, meta),
        ..
    } = merged
    else {
        panic!("expected merge");
    };
    let original = fs::read(&path).unwrap();
    assert_ne!(meta.min_origin.epoch, meta.max_origin.epoch);
    gate.release.send(()).unwrap();
    let results = drain(&mut s);
    assert_eq!(results.len(), 2);
    assert!(results
        .iter()
        .all(|r| matches!(r.outcome, ArchiveOutcome::Stale)));
    assert_eq!(s.try_schedule(19).unwrap().queued.parts, 0);
    assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
    let receipt = f.verify(&tier, one(&mut s), &meta);
    let cold = tier.open(&receipt, &meta).unwrap();
    let samples = cold.read_all_samples().unwrap();
    assert_eq!(samples.len(), 2);
    assert_eq!(
        cold.query_series(
            samples[0].series_id,
            ReadWatermark::new(EPOCH, TabletSeq(1)),
            meta.time_window
        )
        .unwrap(),
        samples[..1]
    );
    assert_eq!(fs::read(path).unwrap(), original);
}

#[test]
fn queued_source_disappearance_or_valid_replacement_never_inherits_a_receipt() {
    for replace in [false, true] {
        let f = Fixture::new();
        let a = f.seal(10);
        let b = f.seal(20);
        let (tier, gate) = gated(&f, 0);
        let mut s = f.schedule(&tier, TWO);
        assert_eq!(s.try_schedule(10).unwrap().queued.parts, 1);
        gate.started.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
        let source = f.path(&b);
        let retained = f.store.path().join("retained");
        let original = fs::read(&source).unwrap();
        fs::rename(&source, &retained).unwrap();
        if replace {
            let file = RealFs::default().open(&retained, Open::READ).unwrap();
            let mut rows = L1PartReader::open(file)
                .unwrap()
                .read_all_samples()
                .unwrap();
            rows[0].value = SampleValue::Float(99.0);
            let (bytes, meta) = encode_l1_part_bytes(
                L1PartBuildParams {
                    part_id: b.part_id,
                    tablet_id: TABLET,
                    scope_id: SCOPE,
                    level: b.level,
                    hash_shard: b.hash_shard,
                    zstd_level: 1,
                },
                rows,
            )
            .unwrap();
            assert_eq!(meta, b);
            assert_ne!(bytes, original);
            fs::write(&source, bytes).unwrap();
        }
        gate.release.send(()).unwrap();
        let mut results = drain(&mut s);
        assert_eq!(results.len(), 2);
        let stale = results.remove(results.iter().position(|r| r.meta == b).unwrap());
        assert!(matches!(stale.outcome, ArchiveOutcome::Stale));
        f.verify(&tier, results.pop().unwrap(), &a);
        assert_eq!(fs::read(&retained).unwrap(), original);
        if !replace {
            let missing = s.try_schedule(20).unwrap();
            assert_eq!(missing.failed, 1);
            assert_eq!(missing.first_error.unwrap().0, b.part_id);
            assert_eq!(missing.queued.parts, 0);
            fs::rename(&retained, &source).unwrap();
        }
        assert_eq!(s.try_schedule(20).unwrap().queued.parts, 1);
        let receipt = f.verify(&tier, one(&mut s), &b);
        let read = tier.open(&receipt, &b).unwrap().read_all_samples().unwrap();
        let value = if replace { 99.0 } else { 20.0 };
        assert_eq!(read[0].value, SampleValue::Float(value));
        assert_eq!(s.try_schedule(20).unwrap().queued.parts, 0);
    }
}
