// SPDX-License-Identifier: Apache-2.0

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    ContractError, Epoch, OriginSeq, SampleValue, ScopeId, SeriesId, SingleScopePartMeta, SlotId,
    TabletId, TabletSeq, TimedSample,
};
use hourwing_tablet_store::{
    l1_part::cold::{
        ArchivedPart, ColdReadBudgetStats, ColdTier, DirectoryObjects, PartObjects, ReadOnlyPart,
    },
    l1_part_filename, write_l1_part_file, L1PartBuildParams, L1PartReader,
};
use parking_lot::Mutex;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};
use std::{fs, io, thread};
use tempfile::{tempdir, TempDir};

const LIMIT: usize = 1 << 20;
const TIMEOUT: Duration = Duration::from_secs(10);

struct Part {
    meta: SingleScopePartMeta,
    key: ArchivedPart,
    rows: Vec<TimedSample>,
}

impl Part {
    fn open(&self, tier: &ColdTier<impl PartObjects>) -> L1PartReader<ReadOnlyPart> {
        tier.open(&self.key, &self.meta).unwrap()
    }

    fn check(&self, reader: &L1PartReader<ReadOnlyPart>) {
        assert_eq!(reader.meta(), &self.meta);
        assert_eq!(reader.read_all_samples().unwrap(), self.rows);
    }

    fn expect_rejection(&self, tier: &ColdTier<impl PartObjects>) {
        assert!(matches!(
            tier.open(&self.key, &self.meta),
            Err(ContractError::StorageIo(msg)) if msg == "cold read byte budget exhausted"
        ));
    }
}

fn publish<const N: usize>() -> (TempDir, TempDir, [Part; N]) {
    let local = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let series_id = SeriesId::encode(SlotId(1), 1).unwrap();
    let parts = std::array::from_fn(|index| {
        let part_id = index as u64 + 1;
        let rows: Vec<_> = (1..=2)
            .map(|seq| TimedSample {
                series_id,
                timestamp_ms: (part_id * 100 + seq) as i64,
                start_timestamp_ms: 0,
                value: SampleValue::Float((part_id + seq) as f64),
                origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
            })
            .collect();
        let meta = write_l1_part_file(
            &RealFs::default(),
            &local.path().join(l1_part_filename(part_id)),
            L1PartBuildParams {
                part_id,
                tablet_id: TabletId(1),
                scope_id: ScopeId(7),
                level: 1,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            rows.clone(),
        )
        .unwrap();
        let key = publisher
            .try_archive(local.path(), meta.clone())
            .unwrap()
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        Part { meta, key, rows }
    });
    (local, objects, parts)
}

struct Gate {
    started: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

#[derive(Clone)]
struct Observed {
    dir: DirectoryObjects,
    gets: Arc<AtomicUsize>,
    next_get: Arc<Mutex<Option<Gate>>>,
}

impl Observed {
    fn new(root: &Path) -> Self {
        Self {
            dir: DirectoryObjects::open(root).unwrap(),
            gets: Arc::default(),
            next_get: Arc::default(),
        }
    }

    fn gets(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }
}

impl PartObjects for Observed {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.dir.put_if_absent(part, bytes)
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        let gate = self.next_get.lock().take();
        if let Some(gate) = gate {
            gate.started.send(()).unwrap();
            gate.resume.recv_timeout(TIMEOUT).unwrap();
        }
        self.dir.get(part, dst)
    }
}

#[test]
fn eviction_keeps_one_charge_until_the_last_shared_reader_drops() {
    let (_local, objects, [a, b]) = publish::<2>();
    let backend = Observed::new(objects.path());
    let cache = a.key.bytes().max(b.key.bytes());
    let total = a.key.bytes() + b.key.bytes();
    let tier = ColdTier::start_with_read_budget(backend.clone(), LIMIT, cache, total).unwrap();

    let first = a.open(&tier);
    let second = a.open(&tier);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, a.key.bytes());
    assert_eq!(backend.gets(), 1);
    let other = b.open(&tier);
    assert_eq!(tier.cached_bytes(), b.key.bytes());
    assert_eq!(tier.cache_stats().unwrap().evictions, 1);
    a.check(&first);
    a.check(&second);
    // A new download of A would be a distinct allocation, even for the same key.
    a.expect_rejection(&tier);
    drop(first);
    a.expect_rejection(&tier);
    a.check(&second);
    assert_eq!(backend.gets(), 2);
    assert_eq!(
        tier.read_budget_stats(),
        Some(ColdReadBudgetStats {
            budget_bytes: total,
            used_bytes: total,
            rejections: 2,
        })
    );
    let stats = tier.cache_stats().unwrap();
    assert_eq!(stats.hot_hits, 1);
    assert_eq!(stats.object_gets, 2);
    assert_eq!(stats.total_failures(), 0);
    assert_eq!(stats.waiting_for_fill, 0);

    drop(second);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, b.key.bytes());
    let retry = a.open(&tier);
    assert_eq!(backend.gets(), 3);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, total);
    b.check(&other);
    drop(other);
    drop(retry);
    // The cache is now A's sole owner.
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, a.key.bytes());
    a.check(&a.open(&tier));
    assert_eq!(backend.gets(), 3);
}

#[test]
fn pressure_reclaims_idle_cache_entries_and_preserves_pinned_hits() {
    let (_local, objects, [a, b, c]) = publish::<3>();
    let backend = Observed::new(objects.path());
    let total = a.key.bytes() + b.key.bytes().max(c.key.bytes());
    let tier = ColdTier::start_with_read_budget(backend.clone(), LIMIT, LIMIT, total).unwrap();
    let oldest = a.open(&tier);
    let busy = b.open(&tier);
    c.expect_rejection(&tier);
    assert_eq!(backend.gets(), 2);
    assert_eq!(tier.cache_stats().unwrap().evictions, 0);
    drop(busy);
    c.check(&c.open(&tier));
    a.check(&a.open(&tier));
    a.check(&oldest);
    assert_eq!(backend.gets(), 3);
    let stats = tier.cache_stats().unwrap();
    assert_eq!(stats.evictions, 1);
    assert_eq!(stats.evicted_bytes, b.key.bytes() as u64);
    assert_eq!(stats.hot_hits, 1);
    assert_eq!(stats.resident_parts, 2);
    assert_eq!(
        tier.read_budget_stats().unwrap().used_bytes,
        a.key.bytes() + c.key.bytes()
    );
}

#[test]
fn bypassed_downloads_have_independent_charges_even_for_one_key() {
    let (_local, objects, [part]) = publish::<1>();
    let backend = Observed::new(objects.path());
    let len = part.key.bytes();
    let tier = ColdTier::start_with_read_budget(backend.clone(), LIMIT, len - 1, 2 * len).unwrap();
    let first = part.open(&tier);
    let second = part.open(&tier);
    assert_eq!(tier.cached_bytes(), 0);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 2 * len);
    part.expect_rejection(&tier);
    assert_eq!(backend.gets(), 2);
    drop(first);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, len);
    part.check(&part.open(&tier));
    part.check(&second);
    drop(second);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    let stats = tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 3);
    assert_eq!(stats.budget_bypasses, 3);
    assert_eq!(stats.bypassed_bytes, (3 * len) as u64);
}

#[test]
fn failed_get_corruption_and_catalog_mismatch_refund_the_entire_reservation() {
    let (_local, objects, [part]) = publish::<1>();
    let backend = Observed::new(objects.path());
    let len = part.key.bytes();
    let tier = ColdTier::start_with_read_budget(backend.clone(), LIMIT, LIMIT, len).unwrap();
    let path = objects.path().join(part.key.object_name());
    let original = fs::read(&path).unwrap();
    let check_empty = || {
        assert_eq!(tier.cached_bytes(), 0);
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    };
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        tier.open(&part.key, &part.meta),
        Err(ContractError::StorageIo(_))
    ));
    check_empty();
    let mut flipped = original.clone();
    flipped[0] ^= 1;
    for bad in [&original[..len - 1], &flipped[..]] {
        fs::write(&path, bad).unwrap();
        assert!(matches!(
            tier.open(&part.key, &part.meta),
            Err(ContractError::CorruptFormat(_))
        ));
        check_empty();
    }
    fs::write(&path, original).unwrap();
    let mut stale = part.meta.clone();
    stale.sample_count += 1;
    assert!(matches!(
        tier.open(&part.key, &stale),
        Err(ContractError::CorruptFormat(_))
    ));
    check_empty();
    part.check(&part.open(&tier));
    assert_eq!(backend.gets(), 5);
    let stats = tier.cache_stats().unwrap();
    assert_eq!(stats.get_failures, 1);
    assert_eq!(stats.verify_failures, 2);
    assert_eq!(stats.successful_gets(), 2);
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 0);
}

#[test]
fn in_flight_get_is_charged_and_shared_fill_waiters_reuse_the_same_body() {
    let (_local, objects, [hot, cold]) = publish::<2>();
    let backend = Observed::new(objects.path());
    let total = hot.key.bytes() + cold.key.bytes();
    let tier = ColdTier::start_with_read_budget(backend.clone(), LIMIT, LIMIT, total).unwrap();
    hot.check(&hot.open(&tier));
    let (started, entered) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    *backend.next_get.lock() = Some(Gate { started, resume });
    let (first, second) = thread::scope(|scope| {
        let leader = scope.spawn(|| cold.open(&tier));
        entered.recv_timeout(TIMEOUT).unwrap();
        let waiter = scope.spawn(|| cold.open(&tier));
        let deadline = Instant::now() + TIMEOUT;
        while tier.cache_stats().unwrap().waiting_for_fill == 0 {
            assert!(Instant::now() < deadline, "shared reader did not queue");
            thread::yield_now();
        }
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, total);
        assert_eq!(tier.cache_stats().unwrap().object_gets, 1);
        assert_eq!(tier.cached_bytes(), hot.key.bytes());
        hot.check(&hot.open(&tier));
        release.send(()).unwrap();
        (leader.join().unwrap(), waiter.join().unwrap())
    });
    assert_eq!(backend.gets(), 2);
    let stats = tier.cache_stats().unwrap();
    assert_eq!(stats.hot_hits, 1);
    assert_eq!(stats.shared_fill_hits, 1);
    assert_eq!(stats.waiting_for_fill, 0);
    assert_eq!(stats.object_gets, 2);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, total);
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 0);
    drop(tier);
    cold.check(&first);
    cold.check(&second);
}

#[test]
fn budget_is_opt_in_and_zero_does_not_limit_archive_or_recovery() {
    let (local, objects, [part]) = publish::<1>();
    let backend = Observed::new(objects.path());
    let plain = ColdTier::start(backend.dir.clone(), LIMIT, 0).unwrap();
    let measured = ColdTier::start_with_cache_stats(backend.dir.clone(), LIMIT, 0).unwrap();
    assert_eq!(plain.cache_stats(), None);
    for tier in [&plain, &measured] {
        assert_eq!(tier.read_budget_stats(), None);
        let reader = part.open(tier);
        part.check(&part.open(tier));
        part.check(&reader);
    }
    assert_eq!(measured.cache_stats().unwrap().object_gets, 2);

    let tier = ColdTier::start_with_read_budget(backend.clone(), LIMIT, LIMIT, 0).unwrap();
    let receipt = tier
        .try_archive(local.path(), part.meta.clone())
        .unwrap()
        .recv_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(receipt, part.key);
    assert_eq!(
        tier.recover_receipt(local.path(), &part.meta).unwrap(),
        receipt
    );
    assert_eq!(backend.gets(), 2);
    part.expect_rejection(&tier);
    assert_eq!(backend.gets(), 2);
    assert_eq!(tier.cache_stats().unwrap().object_gets, 0);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 1);
}
