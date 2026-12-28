// SPDX-License-Identifier: Apache-2.0
//! Real staging, L0 and archived L1. Keep the full store as the independent
//! committed-read oracle and use a separate, initially empty L1 projection.

#[path = "selected_tiered/batch.rs"]
mod batch;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::hourwing_remote::histogram::STALE_NAN_BITS;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, Histogram,
    HistogramCounts, LogicalSliceChunk, LogicalSliceHeader, LogicalSliceSelector, NodeId,
    NodeReplicateBatch, OriginSeq, ReadWatermark, ResetHint, SampleValue, ScopeGroupId, ScopeId,
    SeqRange, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletReplicateFrame, TabletSeq, TabletStorageEngine, TimeRange,
    TimedSample,
};
use hourwing_tablet_store::{
    compute_logical_slice_digest, l0_part_filename,
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, WindowLimits},
    },
    l1_part_filename,
    store_pool::cold_index::{
        window::{ColdWindowError, ColdWindowSource},
        ColdIndexBudget, ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget,
    },
    PersistentTabletPool, TabletPoolConfig, WindowQueryError,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use std::{fs, io};
use tempfile::{tempdir, TempDir};

type Pool = PersistentTabletPool<RealFs, SimClock>;
const TABLET: TabletId = TabletId(1);
const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const SCOPE: ScopeId = ScopeId(2);
const OTHER: ScopeId = ScopeId(3);
const A: SeriesId = SeriesId(1);
const B: SeriesId = SeriesId(2);
const FOREIGN: SeriesId = SeriesId(3);
const EPOCH: Epoch = Epoch(2);
const QUERY: ColdQueryBudget = ColdQueryBudget {
    max_examined_parts: 8,
    max_candidates: 8,
    max_index_blocks: 16,
};
const LIMITS: WindowLimits = WindowLimits {
    max_parts: 8,
    max_part_bytes: 1 << 20,
    max_backfill_bytes: 1 << 20,
    max_selected_rows: 64,
    max_payload_bytes: 1 << 20,
    max_series_quota: 2,
};

fn window(seq: u64, lo: i64, hi: i64) -> L1Window {
    L1Window {
        tablet_id: TABLET,
        scope_id: SCOPE,
        watermark: ReadWatermark::new(EPOCH, TabletSeq(seq)),
        range: TimeRange::inclusive(lo, hi).unwrap(),
    }
}

fn point(seq: u64, ts: i64) -> TimedSample {
    TimedSample {
        series_id: A,
        timestamp_ms: ts,
        start_timestamp_ms: ts - 1,
        value: SampleValue::Float(seq as f64),
        origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
    }
}

fn histogram(seq: u64, ts: i64) -> TimedSample {
    TimedSample {
        value: SampleValue::Histogram(Arc::new(Histogram {
            schema: -53,
            zero_threshold: 0.0,
            sum: 0.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![1.0, 2.0],
            counts: if seq == 6 {
                HistogramCounts::Float {
                    count: 0.0,
                    zero_count: 0.0,
                    positive_counts: vec![],
                    negative_counts: vec![],
                }
            } else {
                HistogramCounts::Integer {
                    count: 0,
                    zero_count: 0,
                    positive_deltas: vec![],
                    negative_deltas: vec![],
                }
            },
        })),
        ..point(seq, ts)
    }
}

fn definition(scope: ScopeId, id: SeriesId, origin: OriginSeq) -> SeriesDef {
    let name = CanonicalLabel::new("__name__", format!("metric_{}", id.0)).unwrap();
    SeriesDef::new(scope, id, vec![name], origin).unwrap()
}

// Install a real page whose minimum origin (1,2) is invisible at (2,1)
// and whose maximum origin (2,1) is visible. Neither endpoint suffices.
fn install_history(pool: &mut Pool) {
    let slots = SlotRange::new(0, 127).unwrap();
    let cut = TabletSeq(2);
    let all = CoverageManifest::ALL_TIME;
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        slots,
        EPOCH,
        cut,
        Some(all),
        NodeId(1),
    )
    .unwrap();
    let maxima = BTreeMap::from([(A.slot(), A.local())]);
    pool.register_tablet(TabletRegistration::backfilling_secondary(
        GROUP,
        TABLET,
        slots,
        EPOCH,
        cut,
        maxima.clone(),
        coverage,
    ))
    .unwrap();
    let selector = LogicalSliceSelector {
        scope_group: GROUP,
        tablet_id: TABLET,
        slot_range: slots,
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, cut).unwrap(),
        time_range: all,
    };
    let mut older = point(2, 20);
    older.origin.epoch = 1;
    let chunks = vec![LogicalSliceChunk {
        scope_id: SCOPE,
        series_defs: vec![definition(
            SCOPE,
            A,
            OriginSeq::new(Epoch(1), TabletSeq::FIRST, 0),
        )],
        samples: vec![point(1, 10), older],
        exemplars: vec![],
    }];
    let header = LogicalSliceHeader {
        content_sha256: compute_logical_slice_digest(&selector, &chunks),
        selector,
        source_epoch: EPOCH,
        max_local_by_slot: maxima,
        retry_ledger_entries: vec![],
        chunk_count: 1,
    };
    let parts = pool
        .slice_part_writer(TABLET, EPOCH, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    assert!(
        pool.install_backfill_page(&header, &chunks, parts, None, false)
            .unwrap()
            .fully_caught_up
    );
}

fn append(
    pool: &mut Pool,
    scope: ScopeId,
    seq: u64,
    committed: u64,
    new: &[SeriesId],
    samples: Vec<TimedSample>,
) {
    let origin = OriginSeq::new(EPOCH, TabletSeq(seq), 0);
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: TabletSeq(seq),
        scope_id: scope,
        sub_batch_id: SubBatchId(seq.into()),
        payload_sha256: [seq as u8; 32],
        inline_series_defs: new
            .iter()
            .map(|&id| definition(scope, id, origin))
            .collect(),
        samples,
        exemplars: vec![],
        piggybacked_committed_seq: TabletSeq(committed),
    };
    let result = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
}

struct Observed {
    objects: DirectoryObjects,
    gets: Arc<Mutex<Vec<ArchivedPart>>>,
    pool: Weak<Mutex<Pool>>,
    write_on_get: Arc<AtomicBool>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected publication")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.gets.lock().push(part.clone());
        let pool = self.pool.upgrade().unwrap();
        let mut guard = pool.try_lock().expect("pool lock held during GET");
        if self.write_on_get.swap(false, Ordering::SeqCst) {
            // Deterministic interleaving between the first and second L1 reads.
            append(
                &mut guard,
                SCOPE,
                8,
                8,
                &[],
                vec![point(8, 40), point(8, 90)],
            );
        }
        drop(guard);
        self.objects.get(part, dst)
    }
}

struct Store {
    pool: Arc<Mutex<Pool>>,
    root: TempDir,
    projection: TempDir,
    objects: TempDir,
    receipts: BTreeMap<u64, ArchivedPart>,
    tier: ColdTier<Observed>,
    gets: Arc<Mutex<Vec<ArchivedPart>>>,
    write_on_get: Arc<AtomicBool>,
}

impl Store {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let mut pool = Pool::open(
            RealFs::default(),
            root.path(),
            Arc::new(SimClock::new(1_000_000)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        pool.enable_catalog_v2();
        install_history(&mut pool);
        append(
            &mut pool,
            SCOPE,
            3,
            3,
            &[B],
            vec![
                point(3, 20),
                histogram(3, 25),
                point(3, 30),
                point(3, 40),
                TimedSample {
                    series_id: B,
                    value: SampleValue::Float(f64::from_bits(STALE_NAN_BITS)),
                    ..point(3, 20)
                },
            ],
        );
        let checkpoint = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(checkpoint.len(), 1);
        pool.sim_step_compact_l0_to_l1(checkpoint[0].part_id)
            .unwrap();
        append(
            &mut pool,
            SCOPE,
            4,
            4,
            &[],
            vec![point(4, 30), point(4, 40), histogram(4, 45), point(4, 50)],
        );
        append(
            &mut pool,
            OTHER,
            5,
            5,
            &[FOREIGN],
            vec![TimedSample {
                series_id: FOREIGN,
                ..point(5, 40)
            }],
        );
        let checkpoint = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(checkpoint.len(), 1);
        assert_eq!(checkpoint[0].sections.len(), 2);
        let last = TimedSample {
            origin: OriginSeq::new(EPOCH, TabletSeq(6), 1),
            value: SampleValue::Float(61.0),
            ..point(6, 40)
        };
        append(
            &mut pool,
            SCOPE,
            6,
            6,
            &[],
            vec![point(6, 40), last, point(6, 60), histogram(6, 65)],
        );
        append(
            &mut pool,
            SCOPE,
            7,
            6,
            &[],
            vec![point(7, 40), point(7, 80)],
        );
        let fence = pool.tablet_fence_state(TABLET).unwrap();
        assert_eq!(
            (fence.committed_seq, fence.durable_seq),
            (TabletSeq(6), TabletSeq(7))
        );

        let catalog = pool.l1_parts(TABLET).unwrap();
        assert_eq!(catalog.len(), 2);
        assert_eq!(
            (catalog[0].min_origin.epoch, catalog[0].max_origin.epoch),
            (1, 2)
        );
        Self::archive(root, pool)
    }

    fn archive(root: TempDir, pool: Pool) -> Self {
        let objects = tempdir().unwrap();
        let dir = DirectoryObjects::open(objects.path()).unwrap();
        let publisher = ColdTier::start(dir.clone(), LIMITS.max_part_bytes, 0).unwrap();
        let mut receipts = BTreeMap::new();
        for part in pool.l1_parts(TABLET).unwrap() {
            let id = part.part_id;
            let receipt = publisher
                .try_archive(root.path(), part)
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap();
            receipts.insert(id, receipt);
        }
        let pool = Arc::new(Mutex::new(pool));
        let gets = Arc::new(Mutex::new(Vec::new()));
        let write_on_get = Arc::new(AtomicBool::new(false));
        let observed = Observed {
            objects: dir,
            gets: gets.clone(),
            pool: Arc::downgrade(&pool),
            write_on_get: write_on_get.clone(),
        };
        Self {
            pool,
            root,
            projection: tempdir().unwrap(),
            objects,
            receipts,
            tier: ColdTier::start(observed, LIMITS.max_part_bytes, 0).unwrap(),
            gets,
            write_on_get,
        }
    }

    fn index(&self, seq: u64) -> ColdL1Index {
        self.pool
            .lock()
            .build_cold_l1_index(
                ColdL1Scope {
                    tablet_id: TABLET,
                    scope_id: SCOPE,
                    watermark: ReadWatermark::new(EPOCH, TabletSeq(seq)),
                },
                ColdIndexBudget {
                    max_catalog_parts: 8,
                    max_index_bytes: 1 << 16,
                },
            )
            .unwrap()
    }

    fn source(&self) -> ColdWindowSource<'_, Observed> {
        ColdWindowSource {
            local_root: self.projection.path(),
            tier: &self.tier,
            receipts: &self.receipts,
        }
    }

    fn ordinary(&self, request: L1Window) -> Vec<TimedSample> {
        let view = self
            .pool
            .lock()
            .open_read_view(TABLET, SCOPE, request.watermark)
            .unwrap();
        assert_eq!(view.watermark(), request.watermark);
        view.query_series_samples(A, request.range).unwrap()
    }

    fn expect_both_gets(&self) {
        let expected: Vec<_> = self.receipts.values().cloned().collect();
        assert_eq!(std::mem::take(&mut *self.gets.lock()), expected);
    }
}

#[test]
fn three_layers_match_the_complete_committed_view_at_every_cut() {
    let store = Store::new();
    let request = window(6, 10, 80);
    let expected = store.ordinary(request);
    assert!(store.gets.lock().is_empty());
    let result = store
        .index(6)
        .query_tiered_samples(&store.pool, A, request, store.source(), QUERY, LIMITS)
        .unwrap();
    assert_eq!(result.series_id, A);
    assert_eq!(result.watermark, request.watermark);
    assert_eq!(result.samples, expected);
    assert_eq!(result.staging_rows, 4);
    assert_eq!(result.l0_parts, 1);
    assert!(result.l0_pages > 0);
    assert_eq!(result.l1.touched_parts, 2);
    assert_eq!(result.l1.archive_bindings, 2);
    assert_eq!(result.l1.archived_parts, 2);
    assert_eq!(result.l1.local_parts, 0);
    assert_eq!(
        result.l1.backfill_bytes,
        store
            .receipts
            .values()
            .map(ArchivedPart::bytes)
            .sum::<usize>()
    );
    store.expect_both_gets();
    // 20 is overwritten in L1, 30 in L0, 40 twice in staging. Neither
    // the uncommitted overwrite at 40 nor the uncommitted 80 can appear.
    let mut last = point(6, 40);
    last.origin.ordinal = 1;
    last.value = SampleValue::Float(61.0);
    assert_eq!(
        result.samples,
        vec![
            point(1, 10),
            point(3, 20),
            histogram(3, 25),
            point(4, 30),
            last,
            histogram(4, 45),
            point(4, 50),
            point(6, 60),
            histogram(6, 65),
        ]
    );
    for seq in 1..=6 {
        let index = store.index(seq);
        for (lo, hi) in [(10, 80), (20, 20), (30, 40), (45, 65), (80, 80)] {
            let request = window(seq, lo, hi);
            let expected = store.ordinary(request);
            let got = index
                .query_tiered_samples(&store.pool, A, request, store.source(), QUERY, LIMITS)
                .unwrap();
            assert_eq!(got.samples, expected, "cut {seq}, [{lo},{hi}]");
            if (seq, lo, hi) == (1, 10, 80) {
                assert_eq!(got.samples, vec![point(1, 10)]);
            }
        }
    }
}

#[test]
fn a_stale_float_survives_the_archive_with_its_exact_bits() {
    let store = Store::new();
    let request = window(6, 20, 20);
    let view = store
        .pool
        .lock()
        .open_read_view(TABLET, SCOPE, request.watermark)
        .unwrap();
    let ordinary = view.query_series_samples(B, request.range).unwrap();
    let read = store
        .index(6)
        .query_tiered_samples(&store.pool, B, request, store.source(), QUERY, LIMITS)
        .unwrap();
    assert_eq!(read.l1.archived_parts, 1);
    for samples in [ordinary, read.samples] {
        let [row] = samples.as_slice() else {
            panic!("expected exactly one marker")
        };
        assert_eq!(row.series_id, B);
        assert_eq!(row.timestamp_ms, 20);
        assert_eq!(row.origin, OriginSeq::new(EPOCH, TabletSeq(3), 0));
        let SampleValue::Float(value) = &row.value else {
            panic!("expected a float")
        };
        assert_eq!(value.to_bits(), STALE_NAN_BITS);
    }
}

#[test]
fn a_missing_or_corrupt_second_object_aborts_after_the_first_get() {
    let store = Store::new();
    let request = window(6, 10, 80);
    let expected = store.ordinary(request);
    let index = store.index(6);
    let read =
        || index.query_tiered_samples(&store.pool, A, request, store.source(), QUERY, LIMITS);
    let last = store.receipts.values().next_back().unwrap();
    let path = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        read(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    store.expect_both_gets();
    fs::remove_file(path).unwrap();
    assert!(matches!(
        read(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    store.expect_both_gets();
    assert_eq!(store.ordinary(request), expected);
}

#[test]
fn a_warm_ordinary_reader_cannot_mask_bad_or_missing_l0() {
    let store = Store::new();
    let request = window(6, 10, 80);
    assert!(!store.ordinary(request).is_empty());
    let index = store.index(6);
    let read =
        || index.query_tiered_samples(&store.pool, A, request, store.source(), QUERY, LIMITS);
    let part = store.pool.lock().l0_parts(TABLET).unwrap().pop().unwrap();
    let offset = part.section_for_scope(SCOPE).unwrap().page_offset as usize;
    let path = store.root.path().join(l0_part_filename(part.part_id));
    let mut bytes = fs::read(&path).unwrap();
    bytes[offset] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        read(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    fs::remove_file(path).unwrap();
    assert!(matches!(
        read(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn local_projection_hits_need_the_same_trusted_binding() {
    let mut store = Store::new();
    let request = window(6, 10, 80);
    let index = store.index(6);
    let (&first, _) = store.receipts.first_key_value().unwrap();
    let name = l1_part_filename(first);
    fs::copy(
        store.root.path().join(&name),
        store.projection.path().join(&name),
    )
    .unwrap();
    let read =
        |s: &Store| index.query_tiered_samples(&s.pool, A, request, s.source(), QUERY, LIMITS);
    let result = read(&store).unwrap();
    assert_eq!(result.samples, store.ordinary(request));
    assert_eq!((result.l1.local_parts, result.l1.archived_parts), (1, 1));
    let second = store.receipts.values().next_back().unwrap().clone();
    assert_eq!(
        std::mem::take(&mut *store.gets.lock()),
        vec![second.clone()]
    );
    store.receipts.remove(&first);
    assert!(matches!(
        read(&store),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument(_)
        )))
    ));
    store.receipts.insert(first, second);
    assert!(matches!(
        read(&store),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn row_payload_part_and_backfill_budgets_apply_to_the_whole_read() {
    let store = Store::new();
    let index = store.index(6);
    let read = |request, budget, limits| {
        index.query_tiered_samples(&store.pool, A, request, store.source(), budget, limits)
    };
    let request = window(6, 10, 80);
    let bytes: usize = store.receipts.values().map(ArchivedPart::bytes).sum();
    // Six staged rows, four rows in this L0 scope and seven in L1.
    let exact = WindowLimits {
        max_selected_rows: 17,
        max_backfill_bytes: bytes,
        max_parts: 3,
        ..LIMITS
    };
    assert_eq!(
        read(request, QUERY, exact).unwrap().samples,
        store.ordinary(request)
    );
    store.expect_both_gets();
    for short in [
        WindowLimits {
            max_selected_rows: 16,
            ..exact
        },
        WindowLimits {
            max_parts: 2,
            ..exact
        },
        WindowLimits {
            max_part_bytes: 1,
            ..exact
        },
        WindowLimits {
            max_payload_bytes: 1,
            ..exact
        },
        WindowLimits {
            max_backfill_bytes: bytes - 1,
            ..exact
        },
    ] {
        assert!(matches!(
            read(request, QUERY, short),
            Err(ColdWindowError::Index(ColdIndexError::QueryBudget))
                | Err(ColdWindowError::Read(WindowQueryError::Contract(
                    ContractError::InvalidArgument(_)
                )))
        ));
    }
    let one = ColdQueryBudget {
        max_candidates: 1,
        ..QUERY
    };
    assert_eq!(
        read(request, one, LIMITS).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::QueryBudget)
    );
    let none = WindowLimits {
        max_series_quota: 0,
        ..LIMITS
    };
    // A hot-only read still has to pay for a histogram's variable payload.
    // The six staging slots and the Arc body alone are not enough.
    let no_buckets = WindowLimits {
        max_payload_bytes: 6
            * (std::mem::size_of::<((SeriesId, i64), TimedSample)>()
                + 2 * std::mem::size_of::<TimedSample>())
            + std::mem::size_of::<([usize; 2], Histogram)>(),
        ..LIMITS
    };
    assert_eq!(
        read(window(6, 65, 65), QUERY, no_buckets).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::QueryBudget)
    );
    assert!(matches!(
        read(window(6, 65, 65), QUERY, none),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn stale_route_catalog_invisible_series_and_uncommitted_cut_fail_before_get() {
    let store = Store::new();
    let index = store.index(6);
    let read = |idx: &ColdL1Index, id, request| {
        idx.query_tiered_samples(&store.pool, id, request, store.source(), QUERY, LIMITS)
    };
    let request = window(6, 10, 80);
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    assert_eq!(read(&index, A, window(5, 10, 80)).unwrap_err(), stale);
    assert_eq!(
        read(
            &index,
            FOREIGN,
            L1Window {
                scope_id: OTHER,
                ..request
            }
        )
        .unwrap_err(),
        stale
    );
    for result in [
        read(&index, FOREIGN, request),
        read(&store.index(2), B, window(2, 20, 20)),
    ] {
        assert!(matches!(
            result,
            Err(ColdWindowError::Index(ColdIndexError::Storage(
                ContractError::UnknownSeriesId { .. }
            )))
        ));
    }
    assert!(matches!(
        read(&index, A, window(7, 10, 80)),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    let id = store.pool.lock().l0_part_ids(TABLET).unwrap()[0];
    store.pool.lock().sim_step_compact_l0_to_l1(id).unwrap();
    assert_eq!(read(&index, A, window(6, 90, 90)).unwrap_err(), stale);
    assert_eq!(read(&index, A, request).unwrap_err(), stale);
    let fresh = store.index(6);
    store.pool.lock().fence_tablet(TABLET, Epoch(3)).unwrap();
    assert!(matches!(
        read(&fresh, A, request),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::RoleMismatch { .. }
        )))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn a_real_write_during_get_invalidates_the_read_and_retry_matches_the_new_cut() {
    let store = Store::new();
    let before = window(6, 10, 90);
    let after = window(8, 10, 90);
    let old = store.ordinary(before);
    store.write_on_get.store(true, Ordering::SeqCst);
    let read = |request: L1Window| {
        store
            .index(request.watermark.committed_seq.0)
            .query_tiered_samples(&store.pool, A, request, store.source(), QUERY, LIMITS)
    };
    assert_eq!(
        read(before).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    store.expect_both_gets();
    assert_eq!(read(before).unwrap().samples, old);
    let current = read(after).unwrap();
    assert_eq!(current.samples, store.ordinary(after));
    for row in [point(7, 80), point(8, 40), point(8, 90)] {
        assert!(current.samples.contains(&row));
    }
}

#[test]
fn even_an_empty_plan_must_have_committed_coverage() {
    let root = tempdir().unwrap();
    let mut pool = Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let request = window(3, 10, 20);
    let slots = SlotRange::new(0, 127).unwrap();
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        slots,
        EPOCH,
        TabletSeq(2),
        Some(request.range),
        NodeId(1),
    )
    .unwrap();
    pool.register_tablet(TabletRegistration::backfilling_secondary(
        GROUP,
        TABLET,
        slots,
        EPOCH,
        TabletSeq(2),
        BTreeMap::new(),
        coverage,
    ))
    .unwrap();
    append(&mut pool, SCOPE, 3, 3, &[A], vec![point(3, 30)]);
    let store = Store::archive(root, pool);
    let index = store.index(3);
    let read = |request| {
        index.query_tiered_samples(&store.pool, A, request, store.source(), QUERY, LIMITS)
    };
    assert!(matches!(
        read(request),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::CoverageGap(_)
        )))
    ));
    assert!(read(window(3, 21, 29)).unwrap().samples.is_empty());
    assert_eq!(read(window(3, 30, 30)).unwrap().samples, vec![point(3, 30)]);
    assert!(store.gets.lock().is_empty());
}

// Only the low-level compatibility reader admits an old origin inside a
// later WAL frame. Use the existing encoder on a closed test store. Both
// ordinary and tiered reads must honor the enclosing frame's commit first.
fn replay_ties(pool: Pool, frames: &[(u64, &[i64])]) -> Pool {
    use hourwing_faultfs::{write_all_at, File, Fs, Open};
    use hourwing_tablet_contract::MonoMillis;
    use hourwing_tablet_store::{
        scan_wal_segment, wal_segment_filename, SegmentScanOutcome, WalRecordPayload,
    };

    let root = pool.root().to_owned();
    let wal = root.join(wal_segment_filename(pool.active_wal_segment_seq()));
    drop(pool);
    let fs = RealFs::default();
    let SegmentScanOutcome::Valid {
        seg_header,
        records,
        valid_byte_len,
        had_torn_tail: false,
    } = scan_wal_segment(&fs, &wal).unwrap()
    else {
        panic!("expected a clean active segment");
    };
    let first = records
        .last()
        .map_or(seg_header.first_node_lsn, |r| r.node_lsn + 1);
    let mut bytes = Vec::new();
    for (i, &(seq, times)) in frames.iter().enumerate() {
        let payload = WalRecordPayload::SecondaryReplicate {
            recorded_at: MonoMillis(1_000_000),
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            piggybacked_committed_seq: TabletSeq(seq.min(3)),
            inline_series_defs: vec![],
            samples: times
                .iter()
                .map(|&ts| TimedSample {
                    value: SampleValue::Float(seq as f64),
                    ..point(1, ts)
                })
                .collect(),
            exemplars: vec![],
        };
        let (header, body) = payload
            .encode_with_lsn(first + i as u64, TABLET, EPOCH, TabletSeq(seq), SCOPE)
            .unwrap();
        header.encode_frame(&body, &mut bytes).unwrap();
    }
    let file = fs.open(&wal, Open::RW).unwrap();
    write_all_at(&file, &bytes, valid_byte_len).unwrap();
    file.sync_all().unwrap();
    drop(file);
    Pool::open(
        fs,
        root,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn store_with_origin_ties() -> Store {
    use hourwing_tablet_contract::TabletRole;

    let root = tempdir().unwrap();
    let mut pool = Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        GROUP,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(GROUP, TABLET, slots, EPOCH),
    ))
    .unwrap();
    append(
        &mut pool,
        SCOPE,
        1,
        1,
        &[A, B],
        vec![
            point(1, 10),
            point(1, 20),
            point(1, 30),
            TimedSample {
                series_id: B,
                ..point(1, 30)
            },
        ],
    );
    let l0 = pool.sim_step_checkpoint_l0().unwrap();
    pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
    let mut pool = replay_ties(pool, &[(2, &[20, 30])]);
    assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
    let pool = replay_ties(pool, &[(3, &[30]), (4, &[10, 30, 40])]);
    assert_eq!(
        pool.tablet_fence_state(TABLET).unwrap().durable_seq,
        TabletSeq(4)
    );
    Store::archive(root, pool)
}

#[test]
fn exact_origin_ties_follow_layer_order_and_never_leak_a_future_frame() {
    let store = store_with_origin_ties();
    let request = window(3, 10, 40);
    let expected = store.ordinary(request);
    let actual = store
        .index(3)
        .query_tiered_samples(&store.pool, A, request, store.source(), QUERY, LIMITS)
        .unwrap();
    assert_eq!(actual.staging_rows, 1);
    assert_eq!(actual.l0_parts, 1);
    assert_eq!(actual.l1.archived_parts, 1);
    assert_eq!(actual.samples, expected);
    assert_eq!(
        actual.samples,
        vec![
            point(1, 10),
            TimedSample {
                value: SampleValue::Float(2.0),
                ..point(1, 20)
            },
            TimedSample {
                value: SampleValue::Float(3.0),
                ..point(1, 30)
            },
        ]
    );
}
