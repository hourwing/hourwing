// SPDX-License-Identifier: Apache-2.0

#[path = "cold_cache_stats/no_admit.rs"]
mod no_admit;
#[path = "cold_cache_stats/objects.rs"]
mod objects;
#[path = "cold_cache_stats/resize.rs"]
mod resize;

use hourwing_faultfs::{Fs, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeWriteBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
    TimedExemplar, TimedSample, WriteExemplar,
};
use hourwing_tablet_store::{
    l1_part::cold::{
        ArchiveBudget, ArchiveOutcome, ArchiveScheduler, ArchivedPart, ColdCacheStats, ColdTier,
        DirectoryObjects, PartObjects, ReadOnlyPart,
    },
    l1_part_filename, write_l1_part_file_with_exemplars, L1PartBuildParams, L1PartReader,
    PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::path::Path;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
};
use std::time::{Duration, Instant};
use std::{fs, io, thread};
use tempfile::tempdir;

const LIMIT: usize = 1 << 20;
const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(7);
const EPOCH: Epoch = Epoch(1);
const TIMEOUT: Duration = Duration::from_secs(10);

type Pool = PersistentTabletPool<RealFs, SimClock>;

#[derive(Default)]
struct ObjectCounts {
    gets: AtomicUsize,
    get_bytes: AtomicUsize,
    puts: AtomicUsize,
}

impl ObjectCounts {
    fn gets(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }

    fn read_body(
        &self,
        dir: &DirectoryObjects,
        part: &ArchivedPart,
        dst: &mut [u8],
    ) -> io::Result<()> {
        dir.get(part, dst)?;
        self.get_bytes.fetch_add(dst.len(), Ordering::SeqCst);
        Ok(())
    }

    fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }
}

struct ObservedObjects {
    dir: DirectoryObjects,
    counts: Arc<ObjectCounts>,
    next_get_error: Arc<Mutex<Option<io::ErrorKind>>>,
}

impl ObservedObjects {
    fn new(root: &Path) -> (Self, Arc<ObjectCounts>) {
        let (backend, counts, _) = Self::with_error_slot(root);
        (backend, counts)
    }

    fn with_error_slot(
        root: &Path,
    ) -> (Self, Arc<ObjectCounts>, Arc<Mutex<Option<io::ErrorKind>>>) {
        let counts = Arc::new(ObjectCounts::default());
        let next_get_error = Arc::new(Mutex::new(None));
        let backend = Self {
            dir: DirectoryObjects::open(root).unwrap(),
            counts: counts.clone(),
            next_get_error: next_get_error.clone(),
        };
        (backend, counts, next_get_error)
    }
}

impl PartObjects for ObservedObjects {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.counts.puts.fetch_add(1, Ordering::SeqCst);
        self.dir.put_if_absent(part, bytes)
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.counts.gets.fetch_add(1, Ordering::SeqCst);
        if let Some(kind) = self.next_get_error.lock().take() {
            return Err(kind.into());
        }
        self.counts.read_body(&self.dir, part, dst)
    }
}

struct StalledGetObjects {
    dir: DirectoryObjects,
    counts: Arc<ObjectCounts>,
    stall_key: ArchivedPart,
    gate: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl PartObjects for StalledGetObjects {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()> {
        self.counts.puts.fetch_add(1, Ordering::SeqCst);
        self.dir.put_if_absent(part, bytes)
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.counts.gets.fetch_add(1, Ordering::SeqCst);
        if part == &self.stall_key {
            if let Some((entered, release)) = self.gate.lock().take() {
                entered.send(()).unwrap();
                release.recv_timeout(TIMEOUT).unwrap();
            }
        }
        self.counts.read_body(&self.dir, part, dst)
    }
}

fn open_pool(store: &Path) -> Pool {
    let mut pool = Pool::open(
        RealFs::default(),
        store,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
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
    pool
}

fn write_committed(pool: &mut Pool, seq: u8) -> SeriesId {
    let (def, is_new) = pool
        .allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "cold_cache_stats").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    let series_id = def.series_id;
    let timestamp_ms = i64::from(seq) * 10;
    let value = f64::from(seq);
    let ack = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq; 32],
            series_defs: if is_new { vec![def] } else { vec![] },
            samples: vec![(series_id, timestamp_ms, SampleValue::Float(value))],
            exemplars: vec![WriteExemplar {
                series_id,
                timestamp_ms,
                value,
                labels: vec![CanonicalLabel::new("trace_id", "cold-stats").unwrap()],
            }],
        }],
    });
    assert_eq!(ack.wal_sync_ops, 1);
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq.into()))
        .unwrap();
    series_id
}

fn seal_pool_l1(pool: &mut Pool) -> SingleScopePartMeta {
    let l0 = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(l0.len(), 1);
    let mut out = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
    assert_eq!(out.len(), 1);
    out.pop().unwrap()
}

fn seal_sized_l1(root: &Path, part_id: u64, sample_count: usize) -> SingleScopePartMeta {
    let series_id = SeriesId::encode(SlotId(1), 1).unwrap();
    let samples: Vec<TimedSample> = (1..=sample_count)
        .map(|idx| {
            let seq = idx as u64;
            let mixed = part_id.wrapping_mul(0x9e37_79b9_7f4a_7c15)
                ^ seq.wrapping_mul(0xbf58_476d_1ce4_e5b9);
            TimedSample {
                series_id,
                timestamp_ms: (idx as i64) * 10 + (part_id as i64) * 10_000,
                start_timestamp_ms: 0,
                value: SampleValue::Float(((mixed & 0x000f_ffff_ffff_ffff) as f64) * 1e-9),
                origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
            }
        })
        .collect();
    let (last_ts, last_origin) = samples.last().map(|s| (s.timestamp_ms, s.origin)).unwrap();
    write_l1_part_file_with_exemplars(
        &RealFs::default(),
        &root.join(l1_part_filename(part_id)),
        L1PartBuildParams {
            part_id,
            tablet_id: TABLET,
            scope_id: SCOPE,
            level: 1,
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        samples,
        vec![TimedExemplar {
            series_id,
            timestamp_ms: last_ts,
            origin: last_origin,
            value: part_id as f64,
            labels: vec![CanonicalLabel::new("trace_id", "l1-sized").unwrap()],
        }],
    )
    .unwrap()
}

fn archive_part(
    tier: &ColdTier<impl PartObjects>,
    root: &Path,
    meta: &SingleScopePartMeta,
) -> ArchivedPart {
    tier.try_archive(root, meta.clone())
        .unwrap()
        .recv_timeout(TIMEOUT)
        .unwrap()
        .unwrap()
}

fn assert_matches_local(
    store: &Path,
    meta: &SingleScopePartMeta,
    cold: &L1PartReader<ReadOnlyPart>,
) {
    let source = store.join(l1_part_filename(meta.part_id));
    let local = L1PartReader::open(RealFs::default().open(&source, Open::READ).unwrap()).unwrap();
    let rows = local.read_all_samples().unwrap();
    assert!(!rows.is_empty());
    assert_eq!(cold.meta(), meta);
    assert_eq!(cold.read_all_samples().unwrap(), rows);
    assert_eq!(
        cold.read_all_exemplars().unwrap(),
        local.read_all_exemplars().unwrap()
    );
    let first_origin = rows[0].origin;
    let wm = ReadWatermark::new(
        Epoch(first_origin.epoch),
        TabletSeq(first_origin.tablet_seq),
    );
    assert_eq!(
        cold.query_series(rows[0].series_id, wm, meta.time_window)
            .unwrap(),
        local
            .query_series(rows[0].series_id, wm, meta.time_window)
            .unwrap()
    );
}

#[test]
fn default_off_and_archive_recover_precheck_are_excluded_from_cache_stats() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let mut pool = open_pool(store.path());
    let sid = write_committed(&mut pool, 1);
    write_committed(&mut pool, 2);
    let meta = seal_pool_l1(&mut pool);

    // Default ColdTier::start keeps cache stats disabled.
    let (default_backend, default_counts) = ObservedObjects::new(objects.path());
    let default_tier = ColdTier::start(default_backend, LIMIT, LIMIT).unwrap();
    assert_eq!(default_tier.cache_stats(), None);
    let key = archive_part(&default_tier, store.path(), &meta);
    assert_eq!(default_counts.puts(), 1);
    assert_eq!(default_counts.gets(), 1);
    assert_eq!(
        default_tier.recover_receipt(store.path(), &meta).unwrap(),
        key
    );
    assert_eq!(default_counts.gets(), 2);
    let reader = default_tier.open(&key, &meta).unwrap();
    assert_matches_local(store.path(), &meta, &reader);
    assert_eq!(default_counts.gets(), 3);
    assert_eq!(default_tier.cached_bytes(), key.bytes());
    assert_eq!(default_tier.cache_stats(), None);

    // Explicit opt-in starts at zero and excludes archive readbacks, receipt recovery,
    // and pre-load validation errors.
    let (opt_in_backend, opt_in_counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_cache_stats(opt_in_backend, LIMIT, LIMIT).unwrap();
    let empty = ColdCacheStats {
        budget_bytes: LIMIT,
        ..Default::default()
    };
    assert_eq!(tier.cache_stats(), Some(empty));

    let receipt = archive_part(&tier, store.path(), &meta);
    assert_eq!(receipt, key);
    assert_eq!(opt_in_counts.puts(), 1);
    assert_eq!(opt_in_counts.gets(), 1);
    assert_eq!(tier.cache_stats(), Some(empty));

    assert_eq!(tier.recover_receipt(store.path(), &meta).unwrap(), key);
    assert_eq!(opt_in_counts.gets(), 2);
    assert_eq!(tier.cache_stats(), Some(empty));

    let mut wrong_scope = meta.clone();
    wrong_scope.scope_id = ScopeId(SCOPE.0 + 1);
    assert!(matches!(
        tier.open(&key, &wrong_scope),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(opt_in_counts.gets(), 2);
    assert_eq!(tier.cache_stats(), Some(empty));

    let (small_limit_backend, small_limit_counts) = ObservedObjects::new(objects.path());
    let small_limit =
        ColdTier::start_with_cache_stats(small_limit_backend, key.bytes() - 1, LIMIT).unwrap();
    assert!(matches!(
        small_limit.open(&key, &meta),
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(small_limit_counts.gets(), 0);
    assert_eq!(
        small_limit.cache_stats(),
        Some(ColdCacheStats {
            budget_bytes: LIMIT,
            ..Default::default()
        })
    );

    // Hot write and local committed read path remain independent.
    write_committed(&mut pool, 3);
    let view = pool
        .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq(3)))
        .unwrap();
    let rows = view
        .query_series_samples(sid, TimeRange::inclusive(10, 30).unwrap())
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(tier.cache_stats(), Some(empty));
}

#[test]
fn first_load_and_repeated_hot_hits_match_actual_gets_and_content() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let mut pool = open_pool(store.path());
    write_committed(&mut pool, 1);
    write_committed(&mut pool, 2);
    let meta = seal_pool_l1(&mut pool);

    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let key = archive_part(&publisher, store.path(), &meta);

    let (backend, counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, LIMIT).unwrap();

    // First read: cold miss -> 1 GET -> cached.
    let first = tier.open(&key, &meta).unwrap();
    assert_matches_local(store.path(), &meta, &first);
    assert_eq!(counts.gets(), 1);
    assert_eq!(tier.cached_bytes(), key.bytes());
    let after_first = tier.cache_stats().unwrap();
    assert_eq!(
        after_first,
        ColdCacheStats {
            budget_bytes: LIMIT,
            resident_bytes: key.bytes(),
            resident_parts: 1,
            waiting_for_fill: 0,
            hot_hits: 0,
            shared_fill_hits: 0,
            object_gets: 1,
            fetched_bytes: key.bytes() as u64,
            get_failures: 0,
            verify_failures: 0,
            budget_bypasses: 0,
            bypassed_bytes: 0,
            evictions: 0,
            evicted_bytes: 0,
        }
    );
    assert_eq!(after_first.total_hits(), 0);
    assert_eq!(after_first.total_failures(), 0);
    assert_eq!(after_first.successful_gets(), 1);

    // Repeated hits serve identical content with zero additional GETs, even after
    // removing the backing object file.
    let second = tier.open(&key, &meta).unwrap();
    assert_matches_local(store.path(), &meta, &second);
    fs::remove_file(objects.path().join(key.object_name())).unwrap();
    let third = tier.open(&key, &meta).unwrap();
    assert_matches_local(store.path(), &meta, &third);

    assert_eq!(counts.gets(), 1);
    let after_hits = tier.cache_stats().unwrap();
    assert_eq!(after_hits.hot_hits, 2);
    assert_eq!(after_hits.shared_fill_hits, 0);
    assert_eq!(after_hits.total_hits(), 2);
    assert_eq!(after_hits.object_gets, 1);
    assert_eq!(after_hits.fetched_bytes, key.bytes() as u64);
    assert_eq!(after_hits.resident_bytes, key.bytes());
    assert_eq!(after_hits.resident_parts, 1);
    assert_eq!(after_hits.evictions, 0);
    assert_eq!(after_hits.budget_bypasses, 0);
}

#[test]
fn budget_bypass_preserves_resident_entries_and_repeats_object_gets() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let small_meta = seal_sized_l1(store.path(), 1, 2);
    let large_meta = seal_sized_l1(store.path(), 2, 256);

    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let k_small = archive_part(&publisher, store.path(), &small_meta);
    let k_large = archive_part(&publisher, store.path(), &large_meta);
    assert!(k_large.bytes() > k_small.bytes());

    // Zero budget: every read bypasses cache and issues a GET.
    let (zero_backend, zero_counts) = ObservedObjects::new(objects.path());
    let zero_tier = ColdTier::start_with_cache_stats(zero_backend, LIMIT, 0).unwrap();
    for _ in 0..2 {
        let reader = zero_tier.open(&k_small, &small_meta).unwrap();
        assert_matches_local(store.path(), &small_meta, &reader);
    }
    assert_eq!(zero_counts.gets(), 2);
    assert_eq!(zero_tier.cached_bytes(), 0);
    assert_eq!(
        zero_tier.cache_stats().unwrap(),
        ColdCacheStats {
            budget_bytes: 0,
            resident_bytes: 0,
            resident_parts: 0,
            waiting_for_fill: 0,
            hot_hits: 0,
            shared_fill_hits: 0,
            object_gets: 2,
            fetched_bytes: (k_small.bytes() * 2) as u64,
            get_failures: 0,
            verify_failures: 0,
            budget_bypasses: 2,
            bypassed_bytes: (k_small.bytes() * 2) as u64,
            evictions: 0,
            evicted_bytes: 0,
        }
    );

    // Budget fits small_meta but not large_meta: large_meta bypasses without evicting small_meta.
    let (backend, counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, k_small.bytes()).unwrap();
    assert_matches_local(
        store.path(),
        &small_meta,
        &tier.open(&k_small, &small_meta).unwrap(),
    );
    assert_matches_local(
        store.path(),
        &large_meta,
        &tier.open(&k_large, &large_meta).unwrap(),
    );
    assert_matches_local(
        store.path(),
        &small_meta,
        &tier.open(&k_small, &small_meta).unwrap(),
    );
    assert_matches_local(
        store.path(),
        &large_meta,
        &tier.open(&k_large, &large_meta).unwrap(),
    );

    assert_eq!(counts.gets(), 3);
    assert_eq!(tier.cached_bytes(), k_small.bytes());
    assert_eq!(
        tier.cache_stats().unwrap(),
        ColdCacheStats {
            budget_bytes: k_small.bytes(),
            resident_bytes: k_small.bytes(),
            resident_parts: 1,
            waiting_for_fill: 0,
            hot_hits: 1,
            shared_fill_hits: 0,
            object_gets: 3,
            fetched_bytes: (k_small.bytes() + k_large.bytes() * 2) as u64,
            get_failures: 0,
            verify_failures: 0,
            budget_bypasses: 2,
            bypassed_bytes: (k_large.bytes() * 2) as u64,
            evictions: 0,
            evicted_bytes: 0,
        }
    );
}

#[test]
fn lru_eviction_and_multi_entry_eviction_account_counts_and_bytes() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let ma = seal_sized_l1(store.path(), 1, 2);
    let mb = seal_sized_l1(store.path(), 2, 2);
    let mc = seal_sized_l1(store.path(), 3, 2);
    let mbig = seal_sized_l1(store.path(), 4, 256);

    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let ka = archive_part(&publisher, store.path(), &ma);
    let kb = archive_part(&publisher, store.path(), &mb);
    let kc = archive_part(&publisher, store.path(), &mc);
    let kbig = archive_part(&publisher, store.path(), &mbig);
    assert!(kbig.bytes() >= ka.bytes() + kb.bytes());

    // Any two of (a, b, c) fit together; all three exceed budget.
    let pair_budget = (ka.bytes() + kb.bytes())
        .max(ka.bytes() + kc.bytes())
        .max(kb.bytes() + kc.bytes());
    let (backend, counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, pair_budget).unwrap();

    let pinned_a = tier.open(&ka, &ma).unwrap();
    let pinned_b = tier.open(&kb, &mb).unwrap();
    // Touch a so b becomes LRU.
    assert_matches_local(store.path(), &ma, &tier.open(&ka, &ma).unwrap());
    // Loading c evicts b (LRU) while keeping a hot.
    assert_matches_local(store.path(), &mc, &tier.open(&kc, &mc).unwrap());
    assert_eq!(counts.gets(), 3);
    assert_eq!(
        tier.cache_stats().unwrap(),
        ColdCacheStats {
            budget_bytes: pair_budget,
            resident_bytes: ka.bytes() + kc.bytes(),
            resident_parts: 2,
            waiting_for_fill: 0,
            hot_hits: 1,
            shared_fill_hits: 0,
            object_gets: 3,
            fetched_bytes: (ka.bytes() + kb.bytes() + kc.bytes()) as u64,
            get_failures: 0,
            verify_failures: 0,
            budget_bypasses: 0,
            bypassed_bytes: 0,
            evictions: 1,
            evicted_bytes: kb.bytes() as u64,
        }
    );

    // a and c remain hot hits; reloading b triggers a GET and evicts a (now LRU).
    assert_matches_local(store.path(), &ma, &tier.open(&ka, &ma).unwrap());
    assert_matches_local(store.path(), &mc, &tier.open(&kc, &mc).unwrap());
    assert_matches_local(store.path(), &mb, &tier.open(&kb, &mb).unwrap());
    assert_eq!(counts.gets(), 4);
    let after_reload = tier.cache_stats().unwrap();
    assert_eq!(after_reload.hot_hits, 3);
    assert_eq!(after_reload.object_gets, 4);
    assert_eq!(after_reload.evictions, 2);
    assert_eq!(after_reload.evicted_bytes, (kb.bytes() + ka.bytes()) as u64);
    assert_eq!(after_reload.resident_bytes, kc.bytes() + kb.bytes());
    assert_eq!(after_reload.resident_parts, 2);
    // Pinned readers survive eviction.
    assert_matches_local(store.path(), &ma, &pinned_a);
    assert_matches_local(store.path(), &mb, &pinned_b);

    // Multi-entry eviction: loading kbig with budget == kbig.bytes() evicts both ka and kb.
    let (multi_backend, multi_counts) = ObservedObjects::new(objects.path());
    let multi_tier = ColdTier::start_with_cache_stats(multi_backend, LIMIT, kbig.bytes()).unwrap();
    assert_matches_local(store.path(), &ma, &multi_tier.open(&ka, &ma).unwrap());
    assert_matches_local(store.path(), &mb, &multi_tier.open(&kb, &mb).unwrap());
    assert_matches_local(store.path(), &mbig, &multi_tier.open(&kbig, &mbig).unwrap());
    assert_eq!(multi_counts.gets(), 3);
    assert_eq!(
        multi_tier.cache_stats().unwrap(),
        ColdCacheStats {
            budget_bytes: kbig.bytes(),
            resident_bytes: kbig.bytes(),
            resident_parts: 1,
            waiting_for_fill: 0,
            hot_hits: 0,
            shared_fill_hits: 0,
            object_gets: 3,
            fetched_bytes: (ka.bytes() + kb.bytes() + kbig.bytes()) as u64,
            get_failures: 0,
            verify_failures: 0,
            budget_bypasses: 0,
            bypassed_bytes: 0,
            evictions: 2,
            evicted_bytes: (ka.bytes() + kb.bytes()) as u64,
        }
    );
}

#[test]
fn concurrent_same_key_coalesces_without_extra_get_and_never_blocks_hot_hits() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let hot_meta = seal_sized_l1(store.path(), 1, 2);
    let cold_meta = seal_sized_l1(store.path(), 2, 4);

    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let k_hot = archive_part(&publisher, store.path(), &hot_meta);
    let k_cold = archive_part(&publisher, store.path(), &cold_meta);

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let counts = Arc::new(ObjectCounts::default());
    let backend = StalledGetObjects {
        dir: DirectoryObjects::open(objects.path()).unwrap(),
        counts: counts.clone(),
        stall_key: k_cold.clone(),
        gate: Mutex::new(Some((entered_tx, release_rx))),
    };
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, LIMIT).unwrap();

    // Warm hot_meta first.
    assert_matches_local(
        store.path(),
        &hot_meta,
        &tier.open(&k_hot, &hot_meta).unwrap(),
    );
    assert_eq!(counts.gets(), 1);

    thread::scope(|scope| {
        let leader = scope.spawn(|| tier.open(&k_cold, &cold_meta).unwrap());
        entered_rx.recv_timeout(TIMEOUT).unwrap();

        let waiter_a = scope.spawn(|| tier.open(&k_cold, &cold_meta).unwrap());
        let waiter_b = scope.spawn(|| tier.open(&k_cold, &cold_meta).unwrap());

        // Wait deterministically until both concurrent readers have missed the fast lookup
        // and entered the shared fill queue.
        let deadline = Instant::now() + TIMEOUT;
        while tier.cache_stats().unwrap().waiting_for_fill < 2 {
            assert!(
                Instant::now() < deadline,
                "waiters did not queue on fill slot"
            );
            thread::yield_now();
        }

        // While the fill download is stalled on k_cold, hot hits on k_hot and stats snapshots
        // proceed immediately without blocking on object I/O.
        assert_matches_local(
            store.path(),
            &hot_meta,
            &tier.open(&k_hot, &hot_meta).unwrap(),
        );
        let mid = tier.cache_stats().unwrap();
        assert_eq!(mid.waiting_for_fill, 2);
        assert_eq!(mid.hot_hits, 1);
        assert_eq!(mid.shared_fill_hits, 0);
        // In-flight GET is not committed into stats until download + verify finish.
        assert_eq!(mid.object_gets, 1);

        release_tx.send(()).unwrap();
        assert_matches_local(store.path(), &cold_meta, &leader.join().unwrap());
        assert_matches_local(store.path(), &cold_meta, &waiter_a.join().unwrap());
        assert_matches_local(store.path(), &cold_meta, &waiter_b.join().unwrap());
    });

    // Exactly 2 total GETs: 1 for k_hot + 1 shared fill for k_cold.
    assert_eq!(counts.gets(), 2);
    let after_coalesce = tier.cache_stats().unwrap();
    assert_eq!(
        after_coalesce,
        ColdCacheStats {
            budget_bytes: LIMIT,
            resident_bytes: k_hot.bytes() + k_cold.bytes(),
            resident_parts: 2,
            waiting_for_fill: 0,
            hot_hits: 1,
            shared_fill_hits: 2,
            object_gets: 2,
            fetched_bytes: (k_hot.bytes() + k_cold.bytes()) as u64,
            get_failures: 0,
            verify_failures: 0,
            budget_bypasses: 0,
            bypassed_bytes: 0,
            evictions: 0,
            evicted_bytes: 0,
        }
    );
    assert_eq!(after_coalesce.total_hits(), 3);
    assert_eq!(after_coalesce.successful_gets(), 2);

    // Subsequent open on k_cold is a fast hot_hit, distinct from shared_fill_hits.
    assert_matches_local(
        store.path(),
        &cold_meta,
        &tier.open(&k_cold, &cold_meta).unwrap(),
    );
    assert_eq!(counts.gets(), 2);
    let after_hot = tier.cache_stats().unwrap();
    assert_eq!(after_hot.hot_hits, 2);
    assert_eq!(after_hot.shared_fill_hits, 2);
    assert_eq!(after_hot.object_gets, 2);
}

#[test]
fn corrupt_truncated_trailing_missing_and_io_errors_distinguish_failures() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let meta = seal_sized_l1(store.path(), 1, 3);

    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let key = archive_part(&publisher, store.path(), &meta);
    let obj_path = objects.path().join(key.object_name());
    let original = fs::read(&obj_path).unwrap();

    let (backend, counts, next_error) = ObservedObjects::with_error_slot(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, LIMIT).unwrap();

    // 1. Same-length bit flip -> SHA-256 verify failure.
    let mut flipped = original.clone();
    flipped[0] ^= 1;
    fs::write(&obj_path, &flipped).unwrap();
    assert!(matches!(
        tier.open(&key, &meta),
        Err(ContractError::CorruptFormat(_))
    ));

    // 2. Truncated object -> DirectoryObjects::get rejects with InvalidData -> verify failure.
    fs::write(&obj_path, &original[1..]).unwrap();
    assert!(matches!(
        tier.open(&key, &meta),
        Err(ContractError::CorruptFormat(_))
    ));

    // 3. Trailing byte -> DirectoryObjects::get rejects with InvalidData -> verify failure.
    let mut trailing = original.clone();
    trailing.push(1);
    fs::write(&obj_path, &trailing).unwrap();
    assert!(matches!(
        tier.open(&key, &meta),
        Err(ContractError::CorruptFormat(_))
    ));

    // 4. Missing object -> NotFound -> GET I/O failure.
    fs::remove_file(&obj_path).unwrap();
    assert!(matches!(
        tier.open(&key, &meta),
        Err(ContractError::StorageIo(_))
    ));

    // 5. Restore valid bytes, inject TimedOut -> GET I/O failure.
    fs::write(&obj_path, &original).unwrap();
    *next_error.lock() = Some(io::ErrorKind::TimedOut);
    assert!(matches!(
        tier.open(&key, &meta),
        Err(ContractError::StorageIo(_))
    ));

    assert_eq!(counts.gets(), 5);
    assert_eq!(tier.cached_bytes(), 0);
    let after_errors = tier.cache_stats().unwrap();
    assert_eq!(
        after_errors,
        ColdCacheStats {
            budget_bytes: LIMIT,
            resident_bytes: 0,
            resident_parts: 0,
            waiting_for_fill: 0,
            hot_hits: 0,
            shared_fill_hits: 0,
            object_gets: 5,
            fetched_bytes: 0,
            get_failures: 2,
            verify_failures: 3,
            budget_bypasses: 0,
            bypassed_bytes: 0,
            evictions: 0,
            evicted_bytes: 0,
        }
    );
    assert_eq!(after_errors.total_failures(), 5);
    assert_eq!(after_errors.successful_gets(), 0);

    // 6. Clean retry succeeds, populates cache, and subsequent read is a hot hit.
    assert_matches_local(store.path(), &meta, &tier.open(&key, &meta).unwrap());
    assert_matches_local(store.path(), &meta, &tier.open(&key, &meta).unwrap());
    assert_eq!(counts.gets(), 6);
    let recovered = tier.cache_stats().unwrap();
    assert_eq!(recovered.object_gets, 6);
    assert_eq!(recovered.successful_gets(), 1);
    assert_eq!(recovered.get_failures, 2);
    assert_eq!(recovered.verify_failures, 3);
    assert_eq!(recovered.fetched_bytes, key.bytes() as u64);
    assert_eq!(recovered.hot_hits, 1);
    assert_eq!(recovered.resident_parts, 1);
    assert_eq!(recovered.resident_bytes, key.bytes());
}

#[test]
fn scheduler_uploads_stay_excluded_and_snapshot_contains_no_user_labels() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let pool = Mutex::new(open_pool(store.path()));
    let meta = {
        let mut guard = pool.lock();
        write_committed(&mut guard, 1);
        write_committed(&mut guard, 2);
        seal_pool_l1(&mut guard)
    };

    let (backend, counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, LIMIT).unwrap();
    let mut scheduler = ArchiveScheduler::new(
        &tier,
        &pool,
        TABLET,
        SCOPE,
        ArchiveBudget {
            parts: 1,
            bytes: LIMIT,
        },
    );
    assert_eq!(scheduler.try_schedule(i64::MAX).unwrap().queued.parts, 1);
    let deadline = Instant::now() + TIMEOUT;
    let mut done = Vec::new();
    while scheduler.in_flight().parts != 0 {
        done.extend(scheduler.try_collect());
        assert!(
            Instant::now() < deadline,
            "scheduler archive did not finish"
        );
        if scheduler.in_flight().parts != 0 {
            thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(done.len(), 1);
    let completion = done.pop().unwrap();
    assert_eq!(completion.meta, meta);
    let receipt = match completion.outcome {
        ArchiveOutcome::Archived(part) => part,
        other => panic!("unexpected archive outcome: {other:?}"),
    };

    // Scheduler performed PUT + archive readback GET, neither counted as cache traffic.
    assert_eq!(counts.puts(), 1);
    assert_eq!(counts.gets(), 1);
    let before_open = tier.cache_stats().unwrap();
    assert_eq!(before_open.object_gets, 0);
    assert_eq!(before_open.fetched_bytes, 0);
    assert_eq!(before_open.resident_parts, 0);

    // Explicit open now records the cold fetch and subsequent hot hit.
    assert_matches_local(store.path(), &meta, &tier.open(&receipt, &meta).unwrap());
    assert_matches_local(store.path(), &meta, &tier.open(&receipt, &meta).unwrap());
    assert_eq!(counts.gets(), 2);
    let stats = tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 1);
    assert_eq!(stats.hot_hits, 1);
    assert_eq!(stats.fetched_bytes, receipt.bytes() as u64);

    // Snapshot is label-free and contains no user/metric/object identifiers.
    let rendered = format!("{stats:?}");
    assert!(!rendered.contains("cold_cache_stats"));
    assert!(!rendered.contains("trace_id"));
    assert!(!rendered.contains(&receipt.object_name()));
}
