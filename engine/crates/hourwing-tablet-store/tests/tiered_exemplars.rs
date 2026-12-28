// SPDX-License-Identifier: Apache-2.0
//! The ordinary exemplar view retains every original. The explicit read uses
//! an independent projection and directory objects, with a zero-byte cache.

#[path = "tiered_exemplars/batch.rs"]
mod batch;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, LogicalSliceChunk, LogicalSliceHeader,
    LogicalSliceSelector, NodeId, NodeReplicateBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeqRange, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletSeq, TabletStorageEngine,
    TimeRange, TimedExemplar, TimedSample, MAX_EXEMPLAR_LABEL_RUNES,
};
use hourwing_tablet_store::{
    compute_logical_slice_digest, l0_part_filename,
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, WindowLimits},
    },
    l1_part_filename,
    store_pool::cold_index::{
        window::{ColdWindowError, ColdWindowIndex, ColdWindowSource},
        ColdIndexBudget, ColdIndexError, ColdL1Scope, ColdQueryBudget,
    },
    PersistentTabletPool, TabletPoolConfig, WindowQueryError,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::mem::size_of;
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
const ALIAS: SeriesId = SeriesId(2);
const FOREIGN: SeriesId = SeriesId(3);
const EPOCH: Epoch = Epoch(2);
const QUERY: ColdQueryBudget = ColdQueryBudget {
    max_examined_parts: 16,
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

fn definition(scope: ScopeId, id: SeriesId, origin: OriginSeq) -> SeriesDef {
    // A and ALIAS have identical labels but must never be merged by this API.
    let label = CanonicalLabel::new("__name__", "requests").unwrap();
    SeriesDef::new(scope, id, vec![label], origin).unwrap()
}

fn trace(id: SeriesId, seq: u64, ts: i64, label: &str) -> TimedExemplar {
    TimedExemplar {
        series_id: id,
        timestamp_ms: ts,
        value: 1.0,
        labels: vec![CanonicalLabel::new("trace_id", label).unwrap()],
        origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
    }
}

fn enroll(root: &TempDir, pending: TimeRange) -> Pool {
    let mut pool = Pool::open_product(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    pool.enable_catalog_v2();
    let slots = SlotRange::new(0, 127).unwrap();
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        TABLET,
        slots,
        EPOCH,
        TabletSeq(2),
        Some(pending),
        NodeId(1),
    )
    .unwrap();
    pool.register_tablet(TabletRegistration::backfilling_secondary(
        GROUP,
        TABLET,
        slots,
        EPOCH,
        TabletSeq(2),
        BTreeMap::from([(A.slot(), A.local())]),
        coverage,
    ))
    .unwrap();
    pool
}

// The minimum origin (1,2) is invisible at (2,1), while (2,1) is visible.
// This part has no samples, sample time bounds or bitmap entries.
fn install_history(pool: &mut Pool) {
    let selector = LogicalSliceSelector {
        scope_group: GROUP,
        tablet_id: TABLET,
        slot_range: SlotRange::new(0, 127).unwrap(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, TabletSeq(2)).unwrap(),
        time_range: CoverageManifest::ALL_TIME,
    };
    let mut older = trace(A, 2, 20, "older");
    older.origin.epoch = 1;
    let chunks = vec![LogicalSliceChunk {
        scope_id: SCOPE,
        series_defs: vec![definition(
            SCOPE,
            A,
            OriginSeq::new(Epoch(1), TabletSeq::FIRST, 0),
        )],
        samples: vec![],
        exemplars: vec![trace(A, 1, 10, "left"), older, trace(A, 1, 30, "dup")],
    }];
    let header = LogicalSliceHeader {
        content_sha256: compute_logical_slice_digest(&selector, &chunks),
        selector,
        source_epoch: EPOCH,
        max_local_by_slot: BTreeMap::from([(A.slot(), A.local())]),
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
    new_id: Option<SeriesId>,
    samples: Vec<TimedSample>,
    mut exemplars: Vec<TimedExemplar>,
) {
    let origin = OriginSeq::new(EPOCH, TabletSeq(seq), 0);
    for (i, row) in exemplars.iter_mut().enumerate() {
        assert_eq!(row.origin, origin);
        row.origin.ordinal = i as u32;
    }
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: TabletSeq(seq),
        scope_id: scope,
        sub_batch_id: SubBatchId(seq.into()),
        payload_sha256: [seq as u8; 32],
        inline_series_defs: new_id
            .into_iter()
            .map(|id| definition(scope, id, origin))
            .collect(),
        samples,
        exemplars,
        piggybacked_committed_seq: TabletSeq(committed),
    };
    let result = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
}

enum DuringGet {
    Write,
    Checkpoint,
    Compact,
    Fence,
}

#[derive(Default)]
struct Observations {
    gets: Vec<ArchivedPart>,
    action: Option<DuringGet>,
}

struct Objects {
    directory: DirectoryObjects,
    observed: Arc<Mutex<Observations>>,
    pool: Weak<Mutex<Pool>>,
}

impl PartObjects for Objects {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected object write from a query")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let pool = self.pool.upgrade().unwrap();
        let mut guard = pool.try_lock().expect("GET under pool lock");
        let action = {
            let mut observed = self.observed.lock();
            observed.gets.push(part.clone());
            observed.action.take()
        };
        match action {
            Some(DuringGet::Write) => append(
                &mut guard,
                SCOPE,
                8,
                8,
                None,
                vec![],
                vec![trace(A, 8, 70, "new")],
            ),
            Some(DuringGet::Checkpoint) => {
                assert_eq!(guard.sim_step_checkpoint_l0().unwrap().len(), 1);
            }
            Some(DuringGet::Compact) => {
                // Change the catalogs while keeping both watermarks and the
                // checkpoint cut unchanged. The initial L0 must stay pinned.
                let id = guard.l0_part_ids(TABLET).unwrap()[0];
                guard.sim_step_compact_l0_to_l1(id).unwrap();
            }
            Some(DuringGet::Fence) => {
                guard.fence_tablet(TABLET, Epoch(3)).unwrap();
            }
            None => {}
        }
        drop(guard);
        self.directory.get(part, dst)
    }
}

struct Store {
    root: TempDir,
    projection: TempDir,
    objects: TempDir,
    pool: Arc<Mutex<Pool>>,
    receipts: BTreeMap<u64, ArchivedPart>,
    tier: ColdTier<Objects>,
    observed: Arc<Mutex<Observations>>,
}

impl Store {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let mut pool = enroll(&root, CoverageManifest::ALL_TIME);
        install_history(&mut pool);

        // The only sample in the second L1 belongs to the other ID.
        append(
            &mut pool,
            SCOPE,
            3,
            3,
            Some(ALIAS),
            vec![TimedSample {
                series_id: ALIAS,
                timestamp_ms: 30,
                start_timestamp_ms: 0,
                value: SampleValue::Float(3.0),
                origin: OriginSeq::new(EPOCH, TabletSeq(3), 0),
            }],
            vec![
                trace(A, 3, 30, "dup"),
                TimedExemplar {
                    value: 2.0,
                    ..trace(A, 3, 30, "dup")
                },
                trace(A, 3, 35, "mixed"),
                trace(ALIAS, 3, 30, "alias-cold"),
            ],
        );
        let first = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(
            pool.sim_step_compact_l0_to_l1(first[0].part_id)
                .unwrap()
                .len(),
            1
        );
        let catalog = pool.l1_parts(TABLET).unwrap();
        assert_eq!(catalog.len(), 2);
        assert_eq!((catalog[0].sample_count, catalog[0].exemplar_count), (0, 3));
        assert_eq!(
            (catalog[0].min_origin.epoch, catalog[0].max_origin.epoch),
            (1, 2)
        );
        assert!(catalog[0].series_bitmap.is_empty());
        assert!(!catalog[1].series_bitmap.contains(A));

        // A multi-tenant, exemplar-only checkpoint.
        append(
            &mut pool,
            SCOPE,
            4,
            4,
            None,
            vec![],
            vec![
                trace(A, 4, 30, "dup"),
                trace(A, 4, 30, "l0"),
                trace(A, 4, 40, "edge"),
                trace(ALIAS, 4, 30, "alias-l0"),
            ],
        );
        append(
            &mut pool,
            OTHER,
            5,
            5,
            Some(FOREIGN),
            vec![],
            vec![trace(FOREIGN, 5, 30, "foreign")],
        );
        let checkpoint = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(checkpoint[0].sections.len(), 2);
        let section = checkpoint[0].section_for_scope(SCOPE).unwrap();
        assert_eq!((section.sample_count, section.exemplar_count), (0, 4));

        append(
            &mut pool,
            SCOPE,
            6,
            6,
            None,
            vec![],
            vec![
                trace(A, 6, 30, "dup"),
                trace(A, 6, 30, "stage"),
                TimedExemplar {
                    value: -0.0,
                    ..trace(A, 6, 30, "zero")
                },
                TimedExemplar {
                    value: 0.0,
                    ..trace(A, 6, 30, "zero")
                },
                trace(A, 6, 40, "edge"),
                trace(A, 6, 50, "right"),
                trace(ALIAS, 6, 30, "alias-staged"),
            ],
        );
        append(
            &mut pool,
            SCOPE,
            7,
            6,
            None,
            vec![],
            vec![trace(A, 7, 30, "pending"), trace(A, 7, 60, "pending")],
        );
        let fence = pool.tablet_fence_state(TABLET).unwrap();
        assert_eq!(
            (fence.committed_seq, fence.durable_seq),
            (TabletSeq(6), TabletSeq(7))
        );
        Self::archive(root, pool)
    }

    fn archive(root: TempDir, pool: Pool) -> Self {
        let objects = tempdir().unwrap();
        let directory = DirectoryObjects::open(objects.path()).unwrap();
        let publisher = ColdTier::start(directory.clone(), LIMITS.max_part_bytes, 0).unwrap();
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
        let observed = Arc::new(Mutex::new(Observations::default()));
        let backend = Objects {
            directory,
            observed: observed.clone(),
            pool: Arc::downgrade(&pool),
        };
        Self {
            root,
            projection: tempdir().unwrap(),
            objects,
            pool,
            receipts,
            tier: ColdTier::start(backend, LIMITS.max_part_bytes, 0).unwrap(),
            observed,
        }
    }

    fn index(&self, seq: u64) -> ColdWindowIndex {
        self.pool
            .lock()
            .build_cold_window_index(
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

    fn source(&self) -> ColdWindowSource<'_, Objects> {
        ColdWindowSource {
            local_root: self.projection.path(),
            tier: &self.tier,
            receipts: &self.receipts,
        }
    }

    fn gets(&self) -> Vec<ArchivedPart> {
        std::mem::take(&mut self.observed.lock().gets)
    }

    fn ordinary(&self, series: SeriesId, request: L1Window) -> Vec<TimedExemplar> {
        let view = self
            .pool
            .lock()
            .open_exemplar_read_view(
                request.tablet_id,
                request.scope_id,
                request.watermark,
                request.range,
            )
            .unwrap();
        let mut rows = Vec::new();
        view.visit_exemplars(
            Some(&[series]),
            |def| def.series_id == series,
            |e| e,
            |def, points| {
                assert_eq!((def.scope_id, def.series_id), (request.scope_id, series));
                assert!(rows.is_empty());
                rows = points;
                Ok(())
            },
        )
        .unwrap();
        rows
    }

    fn compare(&self, series: SeriesId, request: L1Window) -> Vec<TimedExemplar> {
        let expected = self.ordinary(series, request);
        let result = self
            .index(request.watermark.committed_seq.0)
            .query_tiered_exemplars(&self.pool, series, request, self.source(), QUERY, LIMITS)
            .unwrap();
        assert_eq!(result.watermark, request.watermark);
        assert_eq!(result.series_id, series);
        assert_eq!(result.exemplars, expected, "{request:?}");
        for (row, reference) in result.exemplars.iter().zip(&expected) {
            assert_eq!(row.value.to_bits(), reference.value.to_bits());
        }
        result.exemplars
    }
}

#[test]
fn real_three_layer_read_matches_the_exact_id_and_first_origin() {
    let store = Store::new();
    let request = window(6, 10, 60);
    let expected = store.ordinary(A, request);
    let result = store
        .index(6)
        .query_tiered_exemplars(&store.pool, A, request, store.source(), QUERY, LIMITS)
        .unwrap();
    assert_eq!(result.exemplars, expected);
    assert_eq!(
        (result.l0_parts, result.l0_rows, result.staging_rows),
        (1, 3, 6)
    );
    assert_eq!(result.l1.exemplar_additions, 2);
    assert_eq!(result.l1.touched_parts, 2);
    assert_eq!(result.l1.archive_bindings, 2);
    assert_eq!(result.l1.archived_parts, 2);
    assert_eq!(result.l1.local_parts, 0);
    assert_eq!(
        store.gets(),
        store.receipts.values().cloned().collect::<Vec<_>>()
    );
    assert_eq!(expected.len(), 11);
    assert!(expected
        .iter()
        .all(|e| e.origin.tablet_seq <= 6 && e.series_id == A));
    assert!(expected.contains(&trace(A, 1, 30, "dup")));
    let edge = expected.iter().find(|e| e.timestamp_ms == 40).unwrap();
    assert_eq!(edge.origin, OriginSeq::new(EPOCH, TabletSeq(4), 2));

    let same_ms = store.compare(A, window(6, 30, 30));
    let values: Vec<_> = same_ms.iter().map(|e| e.value.to_bits()).collect();
    assert_eq!(
        values,
        [-0.0_f64, 0.0, 1.0, 1.0, 1.0, 2.0].map(f64::to_bits)
    );
    let aliases = store.compare(ALIAS, request);
    assert_eq!(aliases.len(), 3);
    assert!(aliases.iter().all(|e| e.series_id == ALIAS));
    for id in store.receipts.keys() {
        assert!(store.root.path().join(l1_part_filename(*id)).is_file());
        assert!(!store.projection.path().join(l1_part_filename(*id)).exists());
    }
}

#[test]
fn mixed_epochs_inclusive_edges_empty_windows_and_historical_cuts() {
    let store = Store::new();
    let earliest = store.compare(A, window(1, 10, 30));
    assert_eq!(
        earliest,
        vec![trace(A, 1, 10, "left"), trace(A, 1, 30, "dup")]
    );
    assert_eq!(
        store.gets(),
        vec![store.receipts.values().next().unwrap().clone()]
    );
    assert!(store.compare(A, window(1, 20, 20)).is_empty());
    assert_eq!(store.compare(A, window(2, 20, 20))[0].origin.epoch, 1);
    for cut in 1..=6 {
        store.compare(A, window(cut, i64::MIN, i64::MAX));
    }
    for (start, end, count) in [
        (9, 9, 0),
        (10, 10, 1),
        (11, 19, 0),
        (30, 30, 6),
        (35, 40, 2),
        (40, 50, 2),
        (50, 50, 1),
        (51, 60, 0),
    ] {
        assert_eq!(store.compare(A, window(6, start, end)).len(), count);
    }

    // Checkpoint the uncommitted tail too. The same cut must still filter it.
    let all = window(6, 10, 60);
    let expected = store.ordinary(A, all);
    let checkpoint = store.pool.lock().sim_step_checkpoint_l0().unwrap();
    assert_eq!(checkpoint.len(), 1);
    assert_eq!(store.compare(A, all), expected);
    store
        .pool
        .lock()
        .sim_step_compact_l0_to_l1(checkpoint[0].part_id)
        .unwrap();
    // Archive the new part too. Once the newer copy of "edge" is in L1
    // it precedes the older L0 copy. The new ordinary view determines which
    // origin survives for the unchanged logical point.
    let Store { root, pool, .. } = store;
    let Ok(pool) = Arc::try_unwrap(pool) else {
        panic!("expected the sole pool owner");
    };
    let archived = Store::archive(root, pool.into_inner());
    let rows = archived.compare(A, all);
    assert_eq!(archived.gets().len(), 3);
    assert_eq!(rows.len(), expected.len());
    assert!(rows.iter().zip(&expected).all(|(a, b)| a.same_point(b)));
    assert!(rows.iter().all(|e| e.origin.tablet_seq <= 6));
    assert_eq!(
        rows.iter()
            .find(|e| e.timestamp_ms == 40)
            .unwrap()
            .origin
            .tablet_seq,
        6
    );
}

#[test]
fn missing_or_corrupt_objects_abort_a_partial_merge_without_changing_the_store() {
    let store = Store::new();
    let request = window(6, 10, 60);
    let expected = store.ordinary(A, request);
    let index = store.index(6);
    let read =
        || index.query_tiered_exemplars(&store.pool, A, request, store.source(), QUERY, LIMITS);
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
    assert_eq!(store.gets().len(), 2);
    fs::remove_file(path).unwrap();
    assert!(matches!(
        read(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    assert_eq!(store.gets().len(), 2);
    assert_eq!(store.ordinary(A, request), expected);
    append(
        &mut store.pool.lock(),
        SCOPE,
        8,
        8,
        None,
        vec![],
        vec![trace(A, 8, 70, "new")],
    );
    assert_eq!(
        store.ordinary(A, window(8, 70, 70)),
        vec![trace(A, 8, 70, "new")]
    );
}

#[test]
fn projection_and_retained_original_must_both_match_the_receipt() {
    let mut store = Store::new();
    let request = window(6, 10, 60);
    let index = store.index(6);
    let read =
        |s: &Store| index.query_tiered_exemplars(&s.pool, A, request, s.source(), QUERY, LIMITS);
    let first = *store.receipts.keys().next().unwrap();
    let original = store.root.path().join(l1_part_filename(first));
    let copy = store.projection.path().join(l1_part_filename(first));
    fs::copy(&original, &copy).unwrap();
    let result = read(&store).unwrap();
    assert_eq!((result.l1.local_parts, result.l1.archived_parts), (1, 1));
    assert_eq!(result.exemplars, store.ordinary(A, request));
    let second = store.receipts.values().next_back().unwrap().clone();
    assert_eq!(store.gets(), vec![second.clone()]);

    let receipt = store.receipts.remove(&first).unwrap();
    assert!(read(&store).is_err());
    store.receipts.insert(first, second);
    assert!(read(&store).is_err());
    store.receipts.insert(first, receipt);
    let mut bytes = fs::read(&copy).unwrap();
    bytes[0] ^= 1;
    fs::write(&copy, &bytes).unwrap();
    assert!(read(&store).is_err());
    fs::remove_file(copy).unwrap();
    fs::write(&original, bytes).unwrap();
    assert!(read(&store).is_err());
    fs::remove_file(original).unwrap();
    assert!(read(&store).is_err());
    assert!(store.gets().is_empty());
}

#[test]
fn fresh_l0_read_checks_the_selected_exemplar_block_even_after_an_ordinary_hit() {
    let store = Store::new();
    let request = window(6, 30, 40);
    let index = store.index(6);
    let read =
        || index.query_tiered_exemplars(&store.pool, A, request, store.source(), QUERY, LIMITS);
    let expected = store.ordinary(A, request);
    let part = store.pool.lock().l0_parts(TABLET).unwrap().pop().unwrap();
    let path = store.root.path().join(l0_part_filename(part.part_id));
    let mut bytes = fs::read(&path).unwrap();
    let short = WindowLimits {
        max_part_bytes: bytes.len() - 1,
        ..LIMITS
    };
    let error = index
        .query_tiered_exemplars(
            &store.pool,
            A,
            window(6, 40, 40),
            store.source(),
            QUERY,
            short,
        )
        .unwrap_err();
    assert_eq!(error, ColdWindowError::Index(ColdIndexError::QueryBudget));
    assert!(store.gets().is_empty());
    let offset = |scope| part.section_for_scope(scope).unwrap().exemplar_offset as usize;
    bytes[offset(OTHER)] = 0;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(read().unwrap().exemplars, expected);
    bytes[offset(SCOPE)] = 0;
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
}

#[test]
fn stale_scope_cut_catalog_role_and_unknown_ids_fail_before_get() {
    let store = Store::new();
    let index = store.index(6);
    let request = window(6, 10, 60);
    let read = |idx: &ColdWindowIndex, id, w| {
        idx.query_tiered_exemplars(&store.pool, id, w, store.source(), QUERY, LIMITS)
    };
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    assert_eq!(read(&index, A, window(5, 10, 60)).unwrap_err(), stale);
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
    for denied in [
        read(&index, FOREIGN, request),
        read(&store.index(2), ALIAS, window(2, 20, 20)),
        read(&index, SeriesId(9999), window(6, 90, 90)),
    ] {
        assert!(matches!(
            denied,
            Err(ColdWindowError::Index(ColdIndexError::Storage(
                ContractError::UnknownSeriesId { .. }
            )))
        ));
    }
    assert!(matches!(
        read(&index, A, window(7, 10, 60)),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    assert!(read(
        &index,
        A,
        L1Window {
            tablet_id: TabletId(2),
            ..request
        }
    )
    .is_err());
    assert!(read(
        &index,
        A,
        L1Window {
            range: TimeRange {
                min_ts: 2,
                max_ts: 1
            },
            ..request
        }
    )
    .is_err());
    assert!(read(
        &index,
        A,
        L1Window {
            watermark: ReadWatermark::new(Epoch(1), TabletSeq(6)),
            ..request
        }
    )
    .is_err());
    let id = store.pool.lock().l0_part_ids(TABLET).unwrap()[0];
    store.pool.lock().sim_step_compact_l0_to_l1(id).unwrap();
    assert_eq!(read(&index, A, window(6, 90, 90)).unwrap_err(), stale);
    assert_eq!(read(&index, A, request).unwrap_err(), stale);
    let fresh = store.index(6);
    store.pool.lock().fence_tablet(TABLET, Epoch(3)).unwrap();
    assert!(read(&fresh, A, request).is_err());
    assert!(store.gets().is_empty());
}

#[test]
fn pending_coverage_rejects_even_an_empty_plan() {
    let root = tempdir().unwrap();
    let request = window(3, 10, 20);
    let mut pool = enroll(&root, request.range);
    append(
        &mut pool,
        SCOPE,
        3,
        3,
        Some(A),
        vec![],
        vec![trace(A, 3, 30, "ready")],
    );
    let store = Store::archive(root, pool);
    let index = store.index(3);
    let read =
        |req| index.query_tiered_exemplars(&store.pool, A, req, store.source(), QUERY, LIMITS);
    assert!(matches!(
        read(request),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::CoverageGap(_)
        )))
    ));
    assert!(read(window(3, 21, 29)).unwrap().exemplars.is_empty());
    assert_eq!(
        read(window(3, 30, 30)).unwrap().exemplars,
        vec![trace(A, 3, 30, "ready")]
    );
    assert!(store.gets().is_empty());
}

#[test]
fn concurrent_write_checkpoint_compaction_or_fence_invalidates_the_read() {
    for action in [
        DuringGet::Write,
        DuringGet::Checkpoint,
        DuringGet::Compact,
        DuringGet::Fence,
    ] {
        let store = Store::new();
        let request = window(6, 10, 70);
        let expected = store.ordinary(A, request);
        let index = store.index(6);
        let write = matches!(action, DuringGet::Write);
        let can_retry = matches!(action, DuringGet::Write | DuringGet::Checkpoint);
        store.observed.lock().action = Some(action);
        let result =
            index.query_tiered_exemplars(&store.pool, A, request, store.source(), QUERY, LIMITS);
        assert!(matches!(
            result,
            Err(ColdWindowError::Index(ColdIndexError::StaleIndex))
                | Err(ColdWindowError::Index(ColdIndexError::Storage(
                    ContractError::RoleMismatch { .. }
                )))
        ));
        assert_eq!(store.gets().len(), 2);
        if can_retry {
            assert_eq!(store.compare(A, request), expected);
        }
        if write {
            let current = store.compare(A, window(8, 10, 70));
            assert!(current.contains(&trace(A, 8, 70, "new")));
            assert!(current.iter().any(|e| e.origin.tablet_seq == 7));
        }
    }
}

#[test]
fn candidate_row_output_and_object_limits_are_cumulative_before_deduplication() {
    let store = Store::new();
    let request = window(6, 10, 60);
    let index = store.index(6);
    let read = |budget, limits| {
        index.query_tiered_exemplars(&store.pool, A, request, store.source(), budget, limits)
    };

    // Admission and two pin scans (nine headers), one sample probe, two exemplar headers.
    // A hits neither sample index. Both archived parts are necessary anyway.
    let budget = ColdQueryBudget {
        max_examined_parts: 12,
        max_candidates: 3,
        ..QUERY
    };
    let staging = 9; // includes the other ID and the future suffix
    let l0 = 4;
    let staged_labels = ["dup", "stage", "zero", "zero", "edge", "right"];
    let staging_payload = staged_labels
        .iter()
        .map(|value| size_of::<CanonicalLabel>() + "trace_id".len() + value.len())
        .sum::<usize>();
    let cold = 3 + 4; // both L1 streams include alias rows and duplicate points
    let label_bound =
        MAX_EXEMPLAR_LABEL_RUNES / 2 * size_of::<CanonicalLabel>() + 4 * MAX_EXEMPLAR_LABEL_RUNES;
    let output_and_sort = 2 * (staged_labels.len() + l0 + cold) * size_of::<TimedExemplar>();
    let cold_payload = size_of::<TimedSample>()
        + cold * (size_of::<TimedExemplar>() + size_of::<CanonicalLabel>() + "trace_id".len())
        + ["left", "older", "dup", "dup", "dup", "mixed", "alias-cold"]
            .iter()
            .map(|value| value.len())
            .sum::<usize>();
    let limits = WindowLimits {
        max_parts: 3,
        max_selected_rows: (staging + l0 + cold + 1) as u64, // plus the alias sample
        max_payload_bytes: output_and_sort + l0 * label_bound + staging_payload + cold_payload,
        max_backfill_bytes: store.receipts.values().map(ArchivedPart::bytes).sum(),
        max_series_quota: 1,
        ..LIMITS
    };
    let result = read(budget, limits).unwrap();
    assert_eq!(result.exemplars, store.ordinary(A, request));
    assert_eq!(result.l1.backfill_bytes, limits.max_backfill_bytes);
    assert_eq!(store.gets().len(), 2);
    for short in [
        ColdQueryBudget {
            max_examined_parts: 11,
            ..budget
        },
        ColdQueryBudget {
            max_candidates: 2,
            ..budget
        },
    ] {
        assert_eq!(
            read(short, limits).unwrap_err(),
            ColdWindowError::Index(ColdIndexError::QueryBudget)
        );
    }
    for short in [
        WindowLimits {
            max_parts: 2,
            ..limits
        },
        WindowLimits {
            max_selected_rows: limits.max_selected_rows - 1,
            ..limits
        },
        WindowLimits {
            max_backfill_bytes: limits.max_backfill_bytes - 1,
            ..limits
        },
        WindowLimits {
            max_part_bytes: 1,
            ..limits
        },
        WindowLimits {
            max_payload_bytes: output_and_sort - 1,
            ..limits
        },
    ] {
        assert!(read(budget, short).is_err());
    }
    assert!(store.gets().is_empty());
    let short = WindowLimits {
        max_payload_bytes: limits.max_payload_bytes - 1,
        ..limits
    };
    assert!(matches!(
        read(budget, short),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument(_)
        )))
    ));
    assert!(matches!(
        read(
            budget,
            WindowLimits {
                max_series_quota: 0,
                ..limits
            }
        ),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
}

#[test]
fn staging_alone_still_pays_for_the_unfiltered_snapshot_and_returned_labels() {
    let store = Store::new();
    let request = window(6, 50, 50);
    let index = store.index(6);
    let read = |limits| {
        index.query_tiered_exemplars(
            &store.pool,
            A,
            request,
            store.source(),
            ColdQueryBudget {
                max_candidates: 0,
                ..QUERY
            },
            limits,
        )
    };
    let exact = WindowLimits {
        max_selected_rows: 9,
        max_payload_bytes: 2 * size_of::<TimedExemplar>()
            + size_of::<CanonicalLabel>()
            + "trace_id".len()
            + "right".len(),
        max_part_bytes: 0,
        max_backfill_bytes: 0,
        max_series_quota: 0,
        ..LIMITS
    };
    let result = read(exact).unwrap();
    assert_eq!(result.exemplars, store.ordinary(A, request));
    assert_eq!(
        (
            result.l1.touched_parts,
            result.l0_parts,
            result.staging_rows
        ),
        (0, 0, 1)
    );
    for short in [
        WindowLimits {
            max_selected_rows: 8,
            ..exact
        },
        WindowLimits {
            max_payload_bytes: exact.max_payload_bytes - 1,
            ..exact
        },
    ] {
        assert_eq!(
            read(short).unwrap_err(),
            ColdWindowError::Index(ColdIndexError::QueryBudget)
        );
    }
    assert!(store.gets().is_empty());
}

#[test]
fn reopening_the_same_files_requires_a_new_index_and_preserves_the_pending_cut() {
    let before = Store::new();
    let request = window(6, 10, 60);
    let expected = before.ordinary(A, request);
    let old = before.index(6);
    let Store { root, pool, .. } = before;
    drop(pool);
    let pool = Pool::open_product(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let store = Store::archive(root, pool);
    assert_eq!(
        old.query_tiered_exemplars(&store.pool, A, request, store.source(), QUERY, LIMITS)
            .unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    assert!(store.gets().is_empty());
    assert_eq!(store.compare(A, request), expected);
    assert_eq!(store.gets().len(), 2);
}

#[test]
fn legacy_replay_cannot_expose_an_old_exemplar_after_a_pending_frame() {
    use hourwing_faultfs::{write_all_at, File, Fs, Open};
    use hourwing_tablet_contract::MonoMillis;
    use hourwing_tablet_store::{
        scan_wal_segment, wal_segment_filename, SegmentScanOutcome, WalRecordPayload,
    };

    // A malformed frame 8 claims the committed origin 6 after pending 7.
    // Use the normal encoder on a closed fixture. Serving recovery rejects it.
    let Store { root, pool, .. } = Store::new();
    let wal = root
        .path()
        .join(wal_segment_filename(pool.lock().active_wal_segment_seq()));
    drop(pool);
    let fs = RealFs::default();
    let SegmentScanOutcome::Valid {
        seg_header,
        records,
        valid_byte_len,
        had_torn_tail: false,
        ..
    } = scan_wal_segment(&fs, &wal).unwrap()
    else {
        panic!("expected an intact active segment");
    };
    let payload = WalRecordPayload::SecondaryReplicate {
        recorded_at: MonoMillis(1_000_000),
        sub_batch_id: SubBatchId(8),
        payload_sha256: [8; 32],
        piggybacked_committed_seq: TabletSeq(6),
        inline_series_defs: vec![],
        samples: vec![],
        exemplars: vec![trace(A, 6, 70, "wrong-frame")],
    };
    let lsn = records
        .last()
        .map_or(seg_header.first_node_lsn, |record| record.node_lsn + 1);
    let (header, body) = payload
        .encode_with_lsn(lsn, TABLET, EPOCH, TabletSeq(8), SCOPE)
        .unwrap();
    let mut frame = Vec::new();
    header.encode_frame(&body, &mut frame).unwrap();
    let file = fs.open(&wal, Open::RW).unwrap();
    write_all_at(&file, &frame, valid_byte_len).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let clock = Arc::new(SimClock::new(1_000_000));
    assert!(matches!(
        Pool::open_product(
            RealFs::default(),
            root.path(),
            clock.clone(),
            TabletPoolConfig::default()
        ),
        Err(ContractError::CorruptFormat(_))
    ));

    // Even on the low-level inspection path, do not silently treat the
    // backwards sequence as a committed staging row or an empty window.
    let pool = Pool::open(fs, root.path(), clock, TabletPoolConfig::default()).unwrap();
    let store = Store::archive(root, pool);
    let result = store.index(6).query_tiered_exemplars(
        &store.pool,
        A,
        window(6, 70, 70),
        store.source(),
        QUERY,
        LIMITS,
    );
    assert!(matches!(
        result,
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    assert!(store.gets().is_empty());
}
