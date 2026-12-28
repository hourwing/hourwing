// SPDX-License-Identifier: Apache-2.0

#[path = "cold_shared_budget/archive.rs"]
mod archive;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, SampleValue,
    ScopeGroupId, ScopeId, SimClock, SimStepEngine, SingleScopePartMeta, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch,
};
use hourwing_tablet_store::{
    l1_part::cold::{
        ArchiveBudget, ArchiveScheduler, ArchivedPart, ColdReadBudgetStats, ColdTier,
        DirectoryObjects, PartObjects,
    },
    l1_part_filename, PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;
use std::{fs, io, thread};
use tempfile::{tempdir, TempDir};

const LIMIT: usize = 1 << 20;
const TIMEOUT: Duration = Duration::from_secs(10);
const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(7);
const EPOCH: Epoch = Epoch(1);
type Pool = PersistentTabletPool<RealFs, SimClock>;
type Tier = ColdTier<Observed>;

#[derive(Default)]
struct Calls {
    gets: AtomicUsize,
    puts: AtomicUsize,
    pause: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl Calls {
    fn check(&self, gets: usize, puts: usize) {
        assert_eq!(self.gets.load(Ordering::SeqCst), gets);
        assert_eq!(self.puts.load(Ordering::SeqCst), puts);
    }

    fn during_get<T: Send>(&self, job: impl FnOnce() -> T + Send, check: impl FnOnce()) -> T {
        let (entered, started) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        *self.pause.lock() = Some((entered, wait));
        thread::scope(|scope| {
            let handle = scope.spawn(job);
            started.recv_timeout(TIMEOUT).unwrap();
            check();
            release.send(()).unwrap();
            handle.join().unwrap()
        })
    }
}

struct Observed {
    dir: DirectoryObjects,
    calls: Arc<Calls>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.calls.puts.fetch_add(1, Ordering::SeqCst);
        self.dir.put_if_absent(part, bytes)
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.calls.gets.fetch_add(1, Ordering::SeqCst);
        self.dir.get(part, dst)?;
        let pause = self.calls.pause.lock().take();
        if let Some((entered, wait)) = pause {
            entered.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        }
        Ok(())
    }
}

struct Part {
    meta: SingleScopePartMeta,
    receipt: ArchivedPart,
}

struct Store {
    pool: Mutex<Pool>,
    local: TempDir,
    objects: TempDir,
    calls: Arc<Calls>,
}

impl Store {
    fn observed(&self) -> Observed {
        Observed {
            dir: DirectoryObjects::open(self.objects.path()).unwrap(),
            calls: self.calls.clone(),
        }
    }

    fn shared(&self, cache: usize, budget: usize) -> Tier {
        ColdTier::start_with_shared_read_budget(self.observed(), LIMIT, cache, budget).unwrap()
    }

    fn scheduler<'a>(
        &'a self,
        tier: &'a Tier,
        bytes: usize,
    ) -> ArchiveScheduler<'a, Observed, SimClock, Mutex<Pool>> {
        ArchiveScheduler::new(
            tier,
            &self.pool,
            TABLET,
            SCOPE,
            ArchiveBudget { parts: 1, bytes },
        )
    }
}

fn open_pool(root: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn commit(pool: &mut Pool, seq: u8) {
    let (def, new) = pool
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "shared_budget").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let sid = def.series_id;
    let ack = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq; 32],
            series_defs: if new { vec![def] } else { Vec::new() },
            samples: vec![(sid, i64::from(seq), SampleValue::Float(f64::from(seq)))],
            exemplars: Vec::new(),
        }],
    });
    assert_eq!(ack.wal_sync_ops, 1);
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq.into()))
        .unwrap();
}

fn restarted<const N: usize>() -> (Store, [Part; N]) {
    let local = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let mut pool = open_pool(local.path());
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
    ))
    .unwrap();
    let tier = ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let published: [_; N] = std::array::from_fn(|i| {
        commit(&mut pool, (i + 1) as u8);
        let l0 = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
        let meta = pool
            .sim_step_compact_l0_to_l1(l0.part_id)
            .unwrap()
            .pop()
            .unwrap();
        let id = meta.part_id;
        let receipt = tier
            .try_archive(local.path(), meta)
            .unwrap()
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        (id, receipt)
    });
    drop(tier);
    drop(pool);

    let pool = open_pool(local.path());
    let catalog = pool.l1_parts(TABLET).unwrap();
    let parts = published.map(|(id, receipt)| Part {
        meta: catalog
            .iter()
            .find(|meta| meta.part_id == id)
            .unwrap()
            .clone(),
        receipt,
    });
    let store = Store {
        pool: Mutex::new(pool),
        local,
        objects,
        calls: Arc::default(),
    };
    (store, parts)
}

fn exhausted<T>(result: hourwing_tablet_contract::Result<T>) {
    assert!(matches!(
        result,
        Err(ContractError::StorageIo(msg)) if msg == "cold read byte budget exhausted"
    ));
}

#[test]
fn one_byte_short_rejects_both_recovery_paths_before_validation_and_get() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let tier = store.shared(0, 2 * len - 1);
    let mut scheduler = store.scheduler(&tier, len);
    let held = tier.open(&part.receipt, &part.meta).unwrap();
    let before = tier.cache_stats().unwrap();
    assert_eq!(before.budget_bypasses, 1);
    let root = store.local.path();
    exhausted(tier.recover_receipt(root, &part.meta));
    exhausted(scheduler.resume_part(part.meta.part_id, 1));

    // With no room for the source, even a stale entry fails admission first.
    let mut stale = part.meta.clone();
    stale.sample_count += 1;
    exhausted(tier.recover_receipt(root, &stale));
    store.calls.check(1, 0);
    assert_eq!(
        tier.read_budget_stats(),
        Some(ColdReadBudgetStats {
            budget_bytes: 2 * len - 1,
            used_bytes: len,
            rejections: 3,
        })
    );
    assert_eq!(held.read_all_samples().unwrap()[0].timestamp_ms, 1);
    drop(held);
    assert!(matches!(
        tier.recover_receipt(root, &stale),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    store.calls.check(1, 0);
    assert_eq!(
        tier.recover_receipt(root, &part.meta).unwrap(),
        part.receipt
    );
    assert_eq!(
        scheduler.resume_part(part.meta.part_id, 1).unwrap(),
        (part.meta, part.receipt)
    );
    assert_eq!(scheduler.try_schedule(1).unwrap().queued.parts, 0);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    assert_eq!(tier.cache_stats(), Some(before));
    store.calls.check(3, 0);
}

#[test]
fn evicted_readers_hold_one_charge_and_recovery_leaves_hits_and_wal_available() {
    let (store, [a, b]) = restarted::<2>();
    let total = a.receipt.bytes() + b.receipt.bytes();
    let tier = store.shared(a.receipt.bytes().max(b.receipt.bytes()), total);
    let mut scheduler = store.scheduler(&tier, a.receipt.bytes());
    let first = tier.open(&a.receipt, &a.meta).unwrap();
    let last = tier.open(&a.receipt, &a.meta).unwrap();
    let other = tier.open(&b.receipt, &b.meta).unwrap();
    assert_eq!(tier.cache_stats().unwrap().evictions, 1);
    assert_eq!(tier.cached_bytes(), b.receipt.bytes());
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, total);
    exhausted(scheduler.resume_part(a.meta.part_id, 1));
    drop(first);
    exhausted(tier.recover_receipt(store.local.path(), &a.meta));
    store.calls.check(2, 0);
    assert_eq!(last.read_all_samples().unwrap()[0].timestamp_ms, 1);
    drop(last);
    assert_eq!(
        tier.read_budget_stats().unwrap().used_bytes,
        b.receipt.bytes()
    );

    let result = store.calls.during_get(
        || scheduler.resume_part(a.meta.part_id, 1),
        || {
            // The two bodies fit exactly. The local validation buffer is gone.
            assert_eq!(tier.read_budget_stats().unwrap().used_bytes, total);
            assert_eq!(tier.cache_stats().unwrap().object_gets, 2);
            let hit = tier.open(&b.receipt, &b.meta).unwrap();
            assert_eq!(
                hit.read_all_samples().unwrap(),
                other.read_all_samples().unwrap()
            );
            commit(&mut store.pool.try_lock().expect("pool held during GET"), 3);
        },
    );
    assert_eq!(result.unwrap(), (a.meta, a.receipt));
    assert_eq!(
        tier.read_budget_stats().unwrap().used_bytes,
        b.receipt.bytes()
    );
    let stats = tier.cache_stats().unwrap();
    assert_eq!(
        (stats.object_gets, stats.hot_hits, stats.evictions),
        (2, 2, 1)
    );
    store.calls.check(3, 0);
}

#[test]
fn cache_only_owner_is_reclaimed_and_only_the_eviction_counts() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let tier = store.shared(LIMIT, len);
    let reader = tier.open(&part.receipt, &part.meta).unwrap();
    exhausted(tier.recover_receipt(store.local.path(), &part.meta));
    drop(reader);
    store.calls.check(1, 0);
    let before = tier.cache_stats().unwrap();
    assert_eq!(before.resident_parts, 1);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, len);
    assert_eq!(
        tier.recover_receipt(store.local.path(), &part.meta)
            .unwrap(),
        part.receipt
    );
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    let after = tier.cache_stats().unwrap();
    assert_eq!((after.resident_bytes, after.resident_parts), (0, 0));
    assert_eq!(after.evictions, 1);
    assert_eq!(after.evicted_bytes, before.resident_bytes as u64);
    assert_eq!(after.object_gets, 1);
    assert_eq!(after.fetched_bytes, len as u64);
    assert_eq!(after.total_hits(), 0);
    store.calls.check(2, 0);
}

#[test]
fn damaged_source_missing_object_and_bad_digest_refund_the_full_body() {
    let (store, [part]) = restarted::<1>();
    let root = store.local.path();
    let source = root.join(l1_part_filename(part.meta.part_id));
    let object = store.objects.path().join(part.receipt.object_name());
    let original = fs::read(&source).unwrap();
    let mut damaged = original.clone();
    damaged[0] ^= 1;
    let len = original.len();
    let tier = store.shared(LIMIT, 2 * len);
    // A live, verified cache entry must never satisfy a recovery probe or
    // lose its own reservation when that probe fails.
    let warm = tier.open(&part.receipt, &part.meta).unwrap();
    let before = tier.cache_stats();
    let check = |gets: usize| {
        store.calls.check(1 + gets, 0);
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, len);
        assert_eq!(tier.cache_stats(), before);
    };

    fs::write(&source, &damaged).unwrap();
    assert!(tier.recover_receipt(root, &part.meta).is_err());
    check(0);
    fs::write(&source, &original).unwrap();
    fs::remove_file(&object).unwrap();
    assert!(matches!(
        tier.recover_receipt(root, &part.meta),
        Err(ContractError::StorageIo(_))
    ));
    check(1);
    fs::write(&object, damaged).unwrap();
    assert!(matches!(
        tier.recover_receipt(root, &part.meta),
        Err(ContractError::CorruptFormat(_))
    ));
    check(2);
    fs::write(&object, original).unwrap();
    assert_eq!(
        tier.recover_receipt(root, &part.meta).unwrap(),
        part.receipt
    );
    check(3);
    assert_eq!(warm.read_all_samples().unwrap()[0].timestamp_ms, 1);
}

#[test]
fn growth_or_identical_replacement_during_resume_refunds_before_retry() {
    let (store, [part]) = restarted::<1>();
    let len = part.receipt.bytes();
    let tier = store.shared(0, len);
    let mut scheduler = store.scheduler(&tier, len);
    let path = store.local.path().join(l1_part_filename(part.meta.part_id));
    let original = fs::read(&path).unwrap();
    for replace in [false, true] {
        let result = store.calls.during_get(
            || scheduler.resume_part(part.meta.part_id, 1),
            || {
                assert_eq!(tier.read_budget_stats().unwrap().used_bytes, len);
                if replace {
                    let next = path.with_extension("replacement");
                    fs::write(&next, &original).unwrap();
                    fs::rename(next, &path).unwrap();
                } else {
                    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
                    file.set_len((len + 1) as u64).unwrap();
                }
            },
        );
        assert!(matches!(result, Err(ContractError::CorruptFormat(_))));
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
        assert_eq!(scheduler.in_flight(), ArchiveBudget::default());
        if !replace {
            // A fresh attempt must charge the grown file, not the old receipt.
            exhausted(tier.recover_receipt(store.local.path(), &part.meta));
            store.calls.check(1, 0);
        }
        fs::write(&path, &original).unwrap();
    }
    assert_eq!(
        scheduler.resume_part(part.meta.part_id, 1).unwrap(),
        (part.meta, part.receipt)
    );
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    assert_eq!(tier.cache_stats().unwrap().object_gets, 0);
    store.calls.check(3, 0);
}

#[test]
fn part_and_scheduler_limits_still_apply_before_shared_admission() {
    let (store, [part]) = restarted::<1>();
    let short = part.receipt.bytes() - 1;
    let small = ColdTier::start_with_shared_read_budget(store.observed(), short, 0, 0).unwrap();
    assert!(matches!(
        small.recover_receipt(store.local.path(), &part.meta),
        Err(ContractError::InvalidArgument(
            "cold part exceeds byte limit"
        ))
    ));
    assert_eq!(small.read_budget_stats().unwrap().rejections, 0);
    let tier = store.shared(0, 0);
    let mut scheduler = store.scheduler(&tier, short);
    assert!(matches!(
        scheduler.resume_part(part.meta.part_id, 1),
        Err(ContractError::InvalidArgument(
            "cold resume exceeds available byte budget"
        ))
    ));
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 0);
    store.calls.check(0, 0);
}

#[test]
fn zero_shared_budget_excludes_publication_and_preserves_legacy_recovery() {
    let (store, [part]) = restarted::<1>();
    let root = store.local.path();
    let tier = store.shared(LIMIT, 0);
    let before = tier.cache_stats();
    exhausted(tier.open(&part.receipt, &part.meta));
    exhausted(tier.recover_receipt(root, &part.meta));
    let mut scheduler = store.scheduler(&tier, LIMIT);
    exhausted(scheduler.resume_part(part.meta.part_id, 1));
    store.calls.check(0, 0);

    let published = tier
        .try_archive(root, part.meta.clone())
        .unwrap()
        .recv_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(published, part.receipt);
    store.calls.check(1, 1);
    assert_eq!(tier.cache_stats(), before);
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 3);
    let legacy = ColdTier::start_with_read_budget(store.observed(), LIMIT, 0, 0).unwrap();
    assert_eq!(
        store
            .scheduler(&legacy, LIMIT)
            .resume_part(part.meta.part_id, 1)
            .unwrap(),
        (part.meta, part.receipt)
    );
    assert_eq!(legacy.read_budget_stats().unwrap().rejections, 0);
    store.calls.check(2, 1);
}
