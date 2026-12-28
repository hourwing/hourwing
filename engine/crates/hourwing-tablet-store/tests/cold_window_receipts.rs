// SPDX-License-Identifier: Apache-2.0
//! End-to-end restart reads. Only the test oracle remembers expected object
//! names and lengths. Neither a receipt nor a cache crosses the restart.

#[path = "cold_window_receipts/batch.rs"]
mod batch;

use hourwing_faultfs::{Fs, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeReplicateBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TimeRange, TimedExemplar,
    TimedSample,
};
use hourwing_tablet_store::{
    encode_l1_part_bytes_with_exemplars,
    l1_part::{
        cold::{ArchiveBudget, ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, L1WindowReader, WindowLimits},
    },
    l1_part_filename,
    store_pool::cold_index::{
        receipts::{ObjectReads, ReceiptLimits, ReceiptSource, RecoveredWindow},
        window::ColdWindowError,
        ColdIndexBudget, ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget,
    },
    L1PartBuildParams, L1PartReader, PersistentTabletPool, SharedPoolLock, TabletPoolConfig,
    WindowQueryError,
};
use parking_lot::{Mutex, MutexGuard};
use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;
use std::{fs, io};
use tempfile::{tempdir, TempDir};

type Pool = PersistentTabletPool<RealFs, SimClock>;
const TABLET: TabletId = TabletId(1);
const TENANT: ScopeId = ScopeId(2);
const OTHER: ScopeId = ScopeId(3);
const EPOCH: Epoch = Epoch(1);
const A: SeriesId = SeriesId(1);
const B: SeriesId = SeriesId(2);
const FOREIGN: SeriesId = SeriesId(3);
const LIMITS: ReceiptLimits = ReceiptLimits {
    index: ColdIndexBudget {
        max_catalog_parts: 9,
        max_index_bytes: 1 << 16,
    },
    query: ColdQueryBudget {
        max_examined_parts: 20,
        max_index_blocks: 16,
        max_candidates: 9,
    },
    recovery: ArchiveBudget {
        parts: 9,
        bytes: 1 << 20,
    },
    window: WindowLimits {
        max_parts: 9,
        max_part_bytes: 1 << 20,
        max_backfill_bytes: 1 << 20,
        max_selected_rows: 64,
        max_payload_bytes: 1 << 20,
        max_series_quota: 3,
    },
};

fn request(cut: u64) -> L1Window {
    L1Window {
        tablet_id: TABLET,
        scope_id: TENANT,
        range: TimeRange::inclusive(0, 1).unwrap(),
        watermark: ReadWatermark::new(EPOCH, TabletSeq(cut)),
    }
}

fn open(path: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        path,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn reopen_in_place(pool: &mut Pool) {
    let root = pool.root().to_owned();
    let spare = tempdir().unwrap();
    drop(std::mem::replace(pool, open(spare.path())));
    *pool = open(&root);
}

fn seal(
    pool: &mut Pool,
    scope_id: ScopeId,
    ids: &[SeriesId],
    samples: &[(SeriesId, i64)],
    traces: &[(SeriesId, i64, &str)],
) {
    let seq = pool
        .tablet_fence_state(TABLET)
        .unwrap()
        .durable_seq
        .checked_next()
        .unwrap();
    let origin = OriginSeq::new(EPOCH, seq, 0);
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id,
        sub_batch_id: SubBatchId(seq.0.into()),
        payload_sha256: [seq.0 as u8; 32],
        inline_series_defs: ids
            .iter()
            .map(|&id| {
                let name = CanonicalLabel::new("__name__", format!("receipt_{}", id.0)).unwrap();
                SeriesDef::new(scope_id, id, vec![name], origin).unwrap()
            })
            .collect(),
        samples: samples
            .iter()
            .map(|&(series_id, timestamp_ms)| TimedSample {
                series_id,
                timestamp_ms,
                start_timestamp_ms: 0,
                value: SampleValue::Float(seq.0 as f64),
                origin,
            })
            .collect(),
        exemplars: traces
            .iter()
            .map(|&(series_id, timestamp_ms, trace)| TimedExemplar {
                series_id,
                timestamp_ms,
                value: 1.0,
                labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
                origin,
            })
            .collect(),
        piggybacked_committed_seq: seq,
    };
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    let l0 = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(l0.len(), 1);
    assert_eq!(
        pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap().len(),
        1
    );
}

fn publish(root: &Path, objects: &Path) -> Vec<(String, usize)> {
    let mut pool = open(root);
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))
    .unwrap();
    seal(&mut pool, TENANT, &[A, B], &[(A, -1000), (B, -999)], &[]);
    seal(
        &mut pool,
        TENANT,
        &[],
        &[(A, 0), (B, 0)],
        &[(A, 0, "local")],
    );
    // One series miss and one per-series time miss.
    seal(&mut pool, TENANT, &[], &[(B, 1)], &[]);
    seal(&mut pool, TENANT, &[], &[(A, -8), (B, 1)], &[]);
    // A is absent from the bitmap in both of these parts.
    seal(&mut pool, TENANT, &[], &[(B, 1)], &[(A, 1, "mixed")]);
    seal(&mut pool, TENANT, &[], &[], &[(A, 0, "solo"), (B, 0, "b")]);
    seal(&mut pool, TENANT, &[], &[(A, 0)], &[]);
    seal(
        &mut pool,
        OTHER,
        &[FOREIGN],
        &[(FOREIGN, 0)],
        &[(FOREIGN, 0, "other")],
    );
    seal(&mut pool, TENANT, &[], &[(A, 0)], &[(A, 0, "later")]);

    let tier = ColdTier::start(
        DirectoryObjects::open(objects).unwrap(),
        LIMITS.window.max_part_bytes,
        0,
    )
    .unwrap();
    pool.l1_parts(TABLET)
        .unwrap()
        .into_iter()
        .map(|meta| {
            let receipt = tier
                .try_archive(root, meta)
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap();
            (receipt.object_name(), receipt.bytes())
        })
        .collect()
}

type Hook = Box<dyn FnOnce(&mut Pool) + Send>;

#[derive(Default)]
struct Calls {
    gets: Vec<(String, usize)>,
    hook: Option<(usize, Hook)>,
}

struct Observed {
    dir: DirectoryObjects,
    calls: Arc<Mutex<Calls>>,
    pool: Weak<Mutex<Pool>>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected PUT after restart")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let pool = self.pool.upgrade().unwrap();
        assert!(pool.try_lock().is_some(), "GET under the pool lock");
        let hook = {
            let mut calls = self.calls.lock();
            calls.gets.push((part.object_name(), dst.len()));
            if calls
                .hook
                .as_ref()
                .is_some_and(|(at, _)| *at == calls.gets.len())
            {
                calls.hook.take()
            } else {
                None
            }
        };
        self.dir.get(part, dst)?;
        if let Some((_, change)) = hook {
            change(&mut pool.try_lock().unwrap());
        }
        Ok(())
    }
}

struct Store {
    pool: Arc<Mutex<Pool>>,
    tier: ColdTier<Observed>,
    root: TempDir,
    local: TempDir,
    objects: TempDir,
    catalog: Vec<SingleScopePartMeta>,
    expected: Vec<(String, usize)>,
    calls: Arc<Mutex<Calls>>,
}

impl Store {
    fn reopened(cache_bytes: usize) -> Self {
        let root = tempdir().unwrap();
        let objects = tempdir().unwrap();
        let local = tempdir().unwrap();
        let expected = publish(root.path(), objects.path());
        let pool = Arc::new(Mutex::new(open(root.path())));
        let catalog = pool.lock().l1_parts(TABLET).unwrap();
        assert_eq!(catalog.len(), 9);
        for (i, part) in catalog.iter().enumerate() {
            assert_eq!(part.min_origin.tablet_seq, i as u64 + 1);
        }
        let name = l1_part_filename(catalog[1].part_id);
        fs::copy(root.path().join(&name), local.path().join(&name)).unwrap();
        let calls = Arc::new(Mutex::new(Calls::default()));
        let backend = Observed {
            dir: DirectoryObjects::open(objects.path()).unwrap(),
            pool: Arc::downgrade(&pool),
            calls: calls.clone(),
        };
        Self {
            pool,
            tier: ColdTier::start_with_cache_stats(
                backend,
                LIMITS.window.max_part_bytes,
                cache_bytes,
            )
            .unwrap(),
            root,
            local,
            objects,
            catalog,
            expected,
            calls,
        }
    }

    fn index(&self, cut: u64) -> ColdL1Index {
        let scope = ColdL1Scope {
            tablet_id: TABLET,
            scope_id: TENANT,
            watermark: request(cut).watermark,
        };
        self.pool
            .lock()
            .build_cold_l1_index(scope, LIMITS.index)
            .unwrap()
    }

    fn query(
        &mut self,
        index: &ColdL1Index,
        series: SeriesId,
        window: L1Window,
        limits: ReceiptLimits,
    ) -> Result<RecoveredWindow, ColdWindowError> {
        index.query_series_with_receipts(
            &self.pool,
            series,
            window,
            ReceiptSource {
                local_root: self.local.path(),
                tier: &mut self.tier,
            },
            limits,
        )
    }

    fn compare(&mut self, cut: u64, limits: ReceiptLimits) -> RecoveredWindow {
        let req = request(cut);
        let index = self.index(cut);
        let mut full = L1WindowReader::new(
            self.root.path(),
            &self.tier,
            &self.catalog,
            req,
            LIMITS.window,
        )
        .unwrap()
        .query_window(req)
        .unwrap();
        let actual = self.query(&index, A, req, limits).unwrap();
        assert_eq!(actual.window.series_id, A);
        assert_eq!(
            actual.window.samples,
            full.samples.series_samples.remove(&A).unwrap_or_default()
        );
        assert_eq!(
            actual.window.exemplars,
            full.exemplars.remove(&A).unwrap_or_default()
        );
        actual
    }

    // Part IDs need not be consecutive. Identify test fixtures by origin.
    fn source(&self, seq: usize) -> PathBuf {
        self.root
            .path()
            .join(l1_part_filename(self.catalog[seq - 1].part_id))
    }

    fn object(&self, seq: usize) -> PathBuf {
        self.objects.path().join(&self.expected[seq - 1].0)
    }

    fn offline(&self, seq: usize) {
        let path = self.object(seq);
        fs::rename(&path, path.with_extension("offline")).unwrap();
    }

    fn reads(&self, seqs: &[usize]) -> ObjectReads {
        ObjectReads {
            gets: seqs.len() as u64,
            bytes: seqs.iter().map(|&s| self.expected[s - 1].1 as u64).sum(),
        }
    }

    fn expect_gets(&self, seqs: &[usize]) {
        let expected: Vec<_> = seqs.iter().map(|&s| self.expected[s - 1].clone()).collect();
        assert_eq!(std::mem::take(&mut self.calls.lock().gets), expected);
    }

    fn during(&self, at: usize, change: impl FnOnce(&mut Pool) + Send + 'static) {
        self.calls.lock().hook = Some((at, Box::new(change)));
    }
}

#[test]
fn restarted_reads_bind_mixed_and_exemplar_only_parts_once_and_count_real_gets() {
    let mut store = Store::reopened(1 << 20);
    let recovery = store.reads(&[2, 5, 6, 7]);
    let query = store.reads(&[5, 6, 7]);
    let mut exact = LIMITS;
    exact.recovery = ArchiveBudget {
        parts: 4,
        bytes: recovery.bytes as usize,
    };
    exact.window.max_parts = 4;
    exact.window.max_selected_rows = 8;
    exact.window.max_backfill_bytes = query.bytes as usize;
    exact.query.max_candidates = 4;
    let result = store.compare(8, exact);
    assert_eq!(result.window.samples.len(), 1);
    assert_eq!(result.window.samples[0].origin.tablet_seq, 7);
    assert_eq!(result.window.exemplars.len(), 3);
    let access = result.window.access;
    assert_eq!(access.exemplar_additions, 2);
    assert_eq!(access.archive_bindings, 4);
    assert_eq!(access.local_parts, 1);
    assert_eq!(access.archived_parts, 3);
    assert_eq!(access.backfill_bytes, query.bytes as usize);
    assert_eq!(result.recovery, recovery);
    assert_eq!(result.query, query);
    store.expect_gets(&[2, 5, 6, 7, 5, 6, 7]);

    // Recovery always rereads the objects. Backfill can now hit the cache.
    let warm = store.compare(8, exact);
    assert_eq!(warm.window, result.window);
    assert_eq!(warm.recovery, recovery);
    assert_eq!(warm.query, ObjectReads::default());
    store.expect_gets(&[2, 5, 6, 7]);
    let historical = store.compare(3, LIMITS);
    assert_eq!(historical.window.samples[0].origin.tablet_seq, 2);
    assert_eq!(historical.window.exemplars.len(), 1);
    store.expect_gets(&[2]);
    for seq in 1..=9 {
        assert_eq!(
            fs::read(store.source(seq)).unwrap(),
            fs::read(store.object(seq)).unwrap()
        );
    }
}

#[test]
fn only_proven_misses_are_optional_and_empty_windows_do_no_io() {
    let mut store = Store::reopened(0);
    let index = store.index(8);
    let mut coarse = LIMITS;
    coarse.query.max_index_blocks = 0;
    let all = store.compare(8, coarse);
    assert_eq!(all.window.access.unverified_parts, 5);
    assert_eq!(all.recovery, store.reads(&[2, 3, 4, 5, 6, 7]));
    assert_eq!(all.query, store.reads(&[3, 4, 5, 6, 7]));
    store.expect_gets(&[2, 3, 4, 5, 6, 7, 3, 4, 5, 6, 7]);

    // History, two sample misses, another tenant and a newer origin.
    for seq in [1, 3, 4, 8, 9] {
        store.offline(seq);
    }
    store.compare(8, LIMITS);
    store.expect_gets(&[2, 5, 6, 7, 5, 6, 7]);
    assert!(store.query(&index, A, request(8), coarse).is_err());
    store.expect_gets(&[2, 3]);

    let mut limits = LIMITS;
    limits.recovery = ArchiveBudget::default();
    let empty = L1Window {
        range: TimeRange::inclusive(300, 400).unwrap(),
        ..request(8)
    };
    let result = store.query(&index, A, empty, limits).unwrap();
    assert!(result.window.samples.is_empty() && result.window.exemplars.is_empty());
    assert_eq!(result.recovery, ObjectReads::default());
    assert_eq!(result.query, ObjectReads::default());
    store.expect_gets(&[]);
}

#[test]
fn recovery_is_admitted_as_one_batch_and_read_limits_remain_independent() {
    let mut store = Store::reopened(0);
    let index = store.index(8);
    let bytes = store.reads(&[2, 5, 6, 7]).bytes as usize;
    for case in 0..9 {
        let mut limits = LIMITS;
        match case {
            0 => limits.recovery.parts = 3,
            1 => limits.recovery.bytes = bytes - 1,
            2 => limits.query.max_candidates = 3,
            3 => limits.query.max_examined_parts = 0,
            4 => limits.index.max_catalog_parts = 8,
            5 => limits.index.max_index_bytes = 1,
            6 => limits.window.max_parts = 3,
            7 => limits.window.max_selected_rows = 7,
            _ => limits.window.max_part_bytes = 1,
        }
        assert!(
            store.query(&index, A, request(8), limits).is_err(),
            "case {case}"
        );
        store.expect_gets(&[]);
    }
    let mut short = LIMITS;
    short.window.max_backfill_bytes = store.reads(&[5, 6, 7]).bytes as usize - 1;
    assert!(matches!(
        store.query(&index, A, request(8), short),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument(_)
        )))
    ));
    store.expect_gets(&[2, 5, 6, 7]);
    short = LIMITS;
    short.window.max_payload_bytes = 0;
    assert!(store.query(&index, A, request(8), short).is_err());
    store.expect_gets(&[2, 5, 6, 7]);
}

#[test]
fn wrong_route_cut_series_or_catalog_never_reaches_the_object_store() {
    let mut store = Store::reopened(0);
    let index = store.index(8);
    let other = L1Window {
        scope_id: OTHER,
        ..request(8)
    };
    let wrong_tablet = L1Window {
        tablet_id: TabletId(2),
        ..request(8)
    };
    for (series, req) in [
        (FOREIGN, other),
        (FOREIGN, request(8)),
        (A, wrong_tablet),
        (A, request(9)),
        (A, request(10)),
    ] {
        assert!(store.query(&index, series, req, LIMITS).is_err());
    }
    // The same bytes and names after another restart cannot revive the grant.
    {
        let mut pool = store.pool.lock();
        reopen_in_place(&mut pool);
        assert_eq!(pool.l1_parts(TABLET).unwrap(), store.catalog);
    }
    assert_eq!(
        store.query(&index, A, request(8), LIMITS).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    let current = store.index(8);
    store.pool.lock().fence_tablet(TABLET, Epoch(2)).unwrap();
    assert!(store.query(&current, A, request(8), LIMITS).is_err());
    store.expect_gets(&[]);
}

#[test]
fn recheck_before_the_first_restart_probe_even_if_the_new_catalog_is_identical() {
    struct Reopening<'a>(&'a Mutex<Pool>, Cell<bool>);

    impl SharedPoolLock<RealFs, SimClock> for Reopening<'_> {
        type Guard<'g>
            = MutexGuard<'g, Pool>
        where
            Self: 'g;

        fn lock_exclusive(&self) -> Self::Guard<'_> {
            self.0.lock()
        }

        fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
            let mut guard = self.0.try_lock()?;
            if self.1.replace(false) {
                reopen_in_place(&mut guard);
            }
            Some(guard)
        }
    }

    let mut store = Store::reopened(0);
    let index = store.index(8);
    let pool = Reopening(&store.pool, Cell::new(true));
    let source = ReceiptSource {
        local_root: store.local.path(),
        tier: &mut store.tier,
    };
    let err = index
        .query_series_with_receipts(&pool, A, request(8), source, LIMITS)
        .unwrap_err();
    assert!(!pool.1.get());
    assert_eq!(err, ColdWindowError::Index(ColdIndexError::StaleIndex));
    store.expect_gets(&[]);
}

#[test]
fn a_warm_cache_never_hides_a_wrong_or_missing_exemplar_object() {
    let mut store = Store::reopened(1 << 20);
    let index = store.index(8);
    store.compare(8, LIMITS);
    store.expect_gets(&[2, 5, 6, 7, 5, 6, 7]);
    let path = store.object(6);
    let mut bad = fs::read(&path).unwrap();
    bad[0] ^= 1;
    fs::write(&path, &bad).unwrap();
    assert!(matches!(
        store.query(&index, A, request(8), LIMITS),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    store.expect_gets(&[2, 5, 6]);
    assert_eq!(fs::read(&path).unwrap(), bad);
    store.offline(6);
    assert!(store.query(&index, A, request(8), LIMITS).is_err());
    store.expect_gets(&[2, 5, 6]);
    assert!(!path.exists());
    assert!(store.source(6).is_file());
}

#[test]
fn a_lost_source_or_wrong_projection_cannot_fall_back_to_a_good_object() {
    let mut store = Store::reopened(0);
    let index = store.index(8);
    let source = store.source(7);
    let saved = source.with_extension("saved");
    fs::rename(&source, &saved).unwrap();
    assert!(store.query(&index, A, request(8), LIMITS).is_err());
    store.expect_gets(&[]);
    fs::rename(saved, source).unwrap();
    // A well-formed projection with the same ID, watermarks, time and series
    // metadata can still contain a different value. Only the digest catches it.
    let meta = &store.catalog[1];
    let local = store.local.path().join(l1_part_filename(meta.part_id));
    let reader = L1PartReader::open(RealFs::default().open(&local, Open::READ).unwrap()).unwrap();
    let mut samples = reader.read_all_samples().unwrap();
    samples[0].value = SampleValue::Float(99.0);
    let (other, same_meta) = encode_l1_part_bytes_with_exemplars(
        L1PartBuildParams {
            part_id: meta.part_id,
            tablet_id: TABLET,
            scope_id: TENANT,
            level: meta.level,
            hash_shard: meta.hash_shard,
            zstd_level: 1,
        },
        samples,
        reader.read_all_exemplars().unwrap(),
    )
    .unwrap();
    assert_eq!(&same_meta, meta);
    assert_ne!(fs::read(&local).unwrap(), other);
    fs::write(&local, &other).unwrap();
    assert!(matches!(
        store.query(&index, A, request(8), LIMITS),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    store.expect_gets(&[2, 5, 6, 7]);
    assert_eq!(fs::read(local).unwrap(), other);
}

#[test]
fn successful_recovery_cannot_hide_a_failed_read_of_the_same_object() {
    let mut store = Store::reopened(0);
    let index = store.index(8);
    let path = store.object(6);
    store.during(4, move |_| {
        fs::rename(&path, path.with_extension("offline")).unwrap();
    });
    assert!(matches!(
        store.query(&index, A, request(8), LIMITS),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    store.expect_gets(&[2, 5, 6, 7, 5, 6]);
}

#[test]
fn changed_catalog_during_recovery_or_fence_during_read_discards_the_answer() {
    let mut store = Store::reopened(0);
    let index = store.index(8);
    // Existing part 2 survives. Only the catalog generation changes.
    store.during(1, |pool| seal(pool, TENANT, &[], &[], &[(A, 0, "changed")]));
    assert!(store.query(&index, A, request(8), LIMITS).is_err());
    store.expect_gets(&[2]);

    let mut store = Store::reopened(0);
    let index = store.index(8);
    // Last GET is an actual window read, after all receipts were recovered.
    store.during(7, |pool| {
        pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    });
    assert!(store.query(&index, A, request(8), LIMITS).is_err());
    store.expect_gets(&[2, 5, 6, 7, 5, 6, 7]);
}

#[test]
fn replacing_an_earlier_original_with_identical_bytes_invalidates_the_batch() {
    let mut store = Store::reopened(0);
    let index = store.index(8);
    let first = store.source(2);
    store.during(2, move |_| {
        let saved = first.with_extension("original");
        fs::rename(&first, &saved).unwrap();
        fs::copy(saved, first).unwrap();
    });
    assert!(store.query(&index, A, request(8), LIMITS).is_err());
    assert_eq!(
        fs::read(store.source(2)).unwrap(),
        fs::read(store.object(2)).unwrap()
    );
    // A new request can obtain fresh pins and receipts.
    store.expect_gets(&[2, 5, 6, 7]);
    store.compare(8, LIMITS);
    store.expect_gets(&[2, 5, 6, 7, 5, 6, 7]);
}
