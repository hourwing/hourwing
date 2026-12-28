// SPDX-License-Identifier: Apache-2.0
//! Compare each single-series result with the ordinary reader over the
//! complete live L1 catalog, filtering only after its merge.

#[path = "indexed_cold_window/batch.rs"]
mod batch;
#[path = "indexed_cold_window/no_admit.rs"]
mod no_admit;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeId, NodeReplicateBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TimeRange, TimedExemplar,
    TimedSample,
};
use hourwing_tablet_store::{
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, L1WindowReader, WindowLimits},
    },
    l1_part_filename,
    store_pool::cold_index::{
        window::{ColdSeriesWindow, ColdWindowError, ColdWindowIndex, ColdWindowSource},
        ColdIndexBudget, ColdIndexError, ColdL1Scope, ColdQueryBudget,
    },
    PersistentTabletPool, TabletPoolConfig, WindowQueryError,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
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
const NEW: SeriesId = SeriesId(4);
const BUILD: ColdIndexBudget = ColdIndexBudget {
    max_catalog_parts: 9,
    max_index_bytes: 1 << 16,
};
const QUERY: ColdQueryBudget = ColdQueryBudget {
    max_examined_parts: 16,
    max_index_blocks: 16,
    max_candidates: 9,
};
const LIMITS: WindowLimits = WindowLimits {
    max_parts: 9,
    max_part_bytes: 1 << 20,
    max_backfill_bytes: 1 << 20,
    max_selected_rows: 64,
    max_payload_bytes: 1 << 20,
    max_series_quota: 3,
};

fn scope(seq: u64) -> ColdL1Scope {
    ColdL1Scope {
        tablet_id: TABLET,
        scope_id: TENANT,
        watermark: ReadWatermark::new(EPOCH, TabletSeq(seq)),
    }
}

fn window(seq: u64, start: i64, end: i64) -> L1Window {
    L1Window {
        tablet_id: TABLET,
        scope_id: TENANT,
        watermark: scope(seq).watermark,
        range: TimeRange::inclusive(start, end).unwrap(),
    }
}

fn open_pool(root: &TempDir, registration: TabletRegistration) -> Pool {
    let mut pool = Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    pool.register_tablet(registration).unwrap();
    pool
}

fn append_frame(
    pool: &mut Pool,
    scope_id: ScopeId,
    ids: &[SeriesId],
    rows: &[(SeriesId, i64)],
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
                let name = CanonicalLabel::new("__name__", format!("m_{}", id.0)).unwrap();
                SeriesDef::new(scope_id, id, vec![name], origin).unwrap()
            })
            .collect(),
        samples: rows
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
}

fn seal(
    pool: &mut Pool,
    scope_id: ScopeId,
    ids: &[SeriesId],
    rows: &[(SeriesId, i64)],
    traces: &[(SeriesId, i64, &str)],
) {
    append_frame(pool, scope_id, ids, rows, traces);
    let checkpoint = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(checkpoint.len(), 1);
    let parts = pool
        .sim_step_compact_l0_to_l1(checkpoint[0].part_id)
        .unwrap();
    assert_eq!(parts.len(), 1);
}

struct Observed {
    objects: DirectoryObjects,
    gets: Arc<Mutex<Vec<ArchivedPart>>>,
    pool: Weak<Mutex<Pool>>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected publish from a read")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        assert!(self.pool.upgrade().unwrap().try_lock().is_some());
        self.gets.lock().push(part.clone());
        self.objects.get(part, dst)
    }
}

struct Store {
    pool: Arc<Mutex<Pool>>,
    root: TempDir,
    local: TempDir,
    objects: TempDir,
    catalog: Vec<SingleScopePartMeta>,
    receipts: BTreeMap<u64, ArchivedPart>,
    tier: ColdTier<Observed>,
    gets: Arc<Mutex<Vec<ArchivedPart>>>,
}

impl Store {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let local = tempdir().unwrap();
        let objects = tempdir().unwrap();
        let group = ScopeGroupId::SHARED;
        let slots = SlotRange::new(0, 127).unwrap();
        let registration = TabletRegistration::standard(
            group,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(group, TABLET, slots, EPOCH),
        );
        let mut pool = open_pool(&root, registration);
        seal(
            &mut pool,
            TENANT,
            &[A, B],
            &[(A, -1_000_000), (B, -999_999)],
            &[],
        );
        // This long local part spans zero. Its exemplar is repeated in part 5.
        seal(
            &mut pool,
            TENANT,
            &[],
            &[(A, -100_001), (A, 0), (A, 100_001), (B, 0)],
            &[(A, 0, "shared"), (B, 0, "b")],
        );
        // Parts 3 and 4 intersect [0,1]. A is absent or outside that range.
        seal(&mut pool, TENANT, &[], &[(B, 0)], &[]);
        seal(&mut pool, TENANT, &[], &[(A, -8), (B, 0)], &[]);
        // A occurs only in the exemplar stream of both of these parts.
        seal(
            &mut pool,
            TENANT,
            &[],
            &[(B, 0)],
            &[(A, 0, "shared"), (A, 1, "mixed")],
        );
        seal(&mut pool, TENANT, &[], &[], &[(A, 0, "solo"), (B, 0, "b2")]);
        // Late point and overwrite in a different time partition.
        seal(&mut pool, TENANT, &[], &[(A, -1), (A, 0), (B, 1)], &[]);
        seal(
            &mut pool,
            OTHER,
            &[FOREIGN],
            &[(FOREIGN, 0)],
            &[(FOREIGN, 0, "other")],
        );
        // Both sides of a historical cut in the same archived part and page.
        append_frame(
            &mut pool,
            TENANT,
            &[NEW],
            &[(A, 2_000_000), (NEW, 2_000_000)],
            &[(A, 2_000_000, "before")],
        );
        seal(
            &mut pool,
            TENANT,
            &[],
            &[(A, 2_000_000), (A, 2_000_001)],
            &[(A, 2_000_001, "after")],
        );

        let catalog = pool.l1_parts(TABLET).unwrap();
        assert_eq!(catalog.len(), 9);
        let dir = DirectoryObjects::open(objects.path()).unwrap();
        let publisher = ColdTier::start(dir.clone(), LIMITS.max_part_bytes, 0).unwrap();
        let mut receipts = BTreeMap::new();
        for part in &catalog {
            let receipt = publisher
                .try_archive(root.path(), part.clone())
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap();
            receipts.insert(part.part_id, receipt);
        }
        let name = l1_part_filename(catalog[1].part_id);
        fs::copy(root.path().join(&name), local.path().join(&name)).unwrap();
        let pool = Arc::new(Mutex::new(pool));
        let gets = Arc::new(Mutex::new(Vec::new()));
        let observed = Observed {
            objects: dir,
            gets: gets.clone(),
            pool: Arc::downgrade(&pool),
        };
        Self {
            pool,
            root,
            local,
            objects,
            catalog,
            receipts,
            tier: ColdTier::start(observed, LIMITS.max_part_bytes, 0).unwrap(),
            gets,
        }
    }

    fn index(&self, seq: u64) -> ColdWindowIndex {
        self.pool
            .lock()
            .build_cold_window_index(scope(seq), BUILD)
            .unwrap()
    }

    fn source(&self) -> ColdWindowSource<'_, Observed> {
        ColdWindowSource {
            local_root: self.local.path(),
            tier: &self.tier,
            receipts: &self.receipts,
        }
    }

    // Address each part by its first sequence. Part IDs need not be contiguous.
    fn receipt(&self, seq: usize) -> &ArchivedPart {
        let part = &self.catalog[seq - 1];
        assert_eq!(part.min_origin.tablet_seq, seq as u64);
        &self.receipts[&part.part_id]
    }

    fn offline(&self, seq: usize) {
        let path = self.objects.path().join(self.receipt(seq).object_name());
        fs::rename(&path, path.with_extension("offline")).unwrap();
    }

    fn expect_gets(&self, sequences: &[usize]) {
        let expected: Vec<_> = sequences.iter().map(|&s| self.receipt(s).clone()).collect();
        assert_eq!(std::mem::take(&mut *self.gets.lock()), expected);
    }

    fn compare(
        &self,
        index: &ColdWindowIndex,
        series: SeriesId,
        request: L1Window,
        budget: ColdQueryBudget,
    ) -> ColdSeriesWindow {
        let mut full =
            L1WindowReader::new(self.root.path(), &self.tier, &self.catalog, request, LIMITS)
                .unwrap()
                .query_window(request)
                .unwrap();
        let actual = index
            .query_series(&self.pool, series, request, self.source(), budget, LIMITS)
            .unwrap();
        assert_eq!(actual.series_id, series);
        assert_eq!(
            actual.samples,
            full.samples
                .series_samples
                .remove(&series)
                .unwrap_or_default()
        );
        assert_eq!(
            actual.exemplars,
            full.exemplars.remove(&series).unwrap_or_default()
        );
        assert_eq!(
            actual.access.touched_parts,
            actual.access.local_parts + actual.access.archived_parts
        );
        actual
    }
}

#[test]
fn filtered_windows_match_every_sample_and_exemplar_across_cuts_and_partitions() {
    let store = Store::new();
    let index = store.index(9);
    let narrow = window(9, 0, 1);
    let result = store.compare(&index, A, narrow, QUERY);
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].origin.tablet_seq, 7);
    assert_eq!(result.exemplars.len(), 3);
    assert_eq!(result.access.exemplar_additions, 2);
    assert_eq!(result.access.archive_bindings, 4);
    assert_eq!(result.access.local_parts, 1);
    assert_eq!(result.access.archived_parts, 3);
    assert_eq!(result.access.decoded_pages, 3);
    assert_eq!(result.access.unverified_parts, 0);
    assert!(result.access.index_blocks > 0);
    let bytes: usize = (5..=7).map(|s| store.receipt(s).bytes()).sum();
    assert_eq!(result.access.backfill_bytes, bytes);
    store.expect_gets(&[5, 6, 7]);

    let old = store.compare(&store.index(4), A, window(4, 0, 1), QUERY);
    assert_eq!(old.samples[0].origin.tablet_seq, 2);
    assert_eq!(old.exemplars.len(), 1);
    store.expect_gets(&[]);
    let traces = store.compare(&index, A, window(9, 1, 1), QUERY);
    assert!(traces.samples.is_empty());
    assert_eq!(traces.exemplars.len(), 1);
    store.expect_gets(&[5]);
    for (cut, points) in [(9, 1), (10, 2)] {
        let request = window(cut, 2_000_000, 2_000_001);
        let mixed = store.compare(&store.index(cut), A, request, QUERY);
        assert_eq!(mixed.samples.len(), points);
        assert_eq!(mixed.samples[0].origin.tablet_seq, cut);
        assert_eq!(mixed.exemplars.len(), points);
        store.expect_gets(&[9]);
    }
    for (lo, hi) in [
        (-100_001, 100_001),
        (-8, -1),
        (-1, 0),
        (100_001, 100_001),
        (i64::MIN, i64::MAX),
        (3_000_000, 3_000_000),
    ] {
        for series in [A, B] {
            store.compare(&index, series, window(9, lo, hi), QUERY);
        }
    }
}

#[test]
fn only_proven_misses_can_survive_an_object_outage() {
    let store = Store::new();
    let index = store.index(9);
    let request = window(9, 0, 1);
    let headers = ColdQueryBudget {
        max_index_blocks: 0,
        ..QUERY
    };
    let coarse = store.compare(&index, A, request, headers);
    assert_eq!(coarse.access.index_blocks, 0);
    assert_eq!(coarse.access.unverified_parts, 5);
    assert_eq!(coarse.access.exemplar_additions, 1);
    store.expect_gets(&[3, 4, 5, 6, 7]);

    // Distant history, the local hit, two series misses, and a foreign tenant.
    for seq in [1, 2, 3, 4, 8, 9] {
        store.offline(seq);
    }
    store.compare(&index, A, request, QUERY);
    store.expect_gets(&[5, 6, 7]);
    let unavailable = |budget| {
        assert!(matches!(
            index.query_series(&store.pool, A, request, store.source(), budget, LIMITS),
            Err(ColdWindowError::Read(WindowQueryError::Contract(
                ContractError::StorageIo(_)
            )))
        ));
    };
    unavailable(headers);
    store.expect_gets(&[3]);
    store.offline(7);
    unavailable(QUERY);
    store.expect_gets(&[5, 6, 7]);
    store.offline(6);
    unavailable(QUERY);
    store.expect_gets(&[5, 6]);
}

#[test]
fn both_indexes_and_the_reader_enforce_their_own_limits() {
    let store = Store::new();
    let bytes = store.index(9).bytes();
    let build = |budget| store.pool.lock().build_cold_window_index(scope(9), budget);
    let exact = ColdIndexBudget {
        max_index_bytes: bytes,
        ..BUILD
    };
    for short in [
        ColdIndexBudget {
            max_catalog_parts: 8,
            ..exact
        },
        ColdIndexBudget {
            max_index_bytes: bytes - 1,
            ..exact
        },
    ] {
        assert_eq!(build(short).unwrap_err(), ColdIndexError::BuildBudget);
    }
    let index = build(exact).unwrap();
    assert_eq!(index.bytes(), bytes);
    let request = window(9, 0, 1);
    let read = |budget, limits| {
        index.query_series(&store.pool, A, request, store.source(), budget, limits)
    };
    // Five sample probes, three exemplar headers and four unique parts.
    let budget = ColdQueryBudget {
        max_examined_parts: 8,
        max_candidates: 4,
        ..QUERY
    };
    let limits = WindowLimits {
        max_parts: 4,
        max_backfill_bytes: (5..=7).map(|s| store.receipt(s).bytes()).sum(),
        max_selected_rows: 14,
        ..LIMITS
    };
    let data = read(budget, limits).unwrap();
    assert_eq!(data.access.examined_parts, 8);
    assert_eq!(data.access.touched_parts, 4);
    store.expect_gets(&[5, 6, 7]);
    for short in [
        ColdQueryBudget {
            max_examined_parts: 7,
            ..budget
        },
        ColdQueryBudget {
            max_candidates: 3,
            ..budget
        },
        ColdQueryBudget {
            max_index_blocks: 0,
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
            max_parts: 3,
            ..limits
        },
        WindowLimits {
            max_selected_rows: 13,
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
            max_payload_bytes: 0,
            ..limits
        },
    ] {
        assert!(matches!(
            read(budget, short),
            Err(ColdWindowError::Read(WindowQueryError::Contract(
                ContractError::InvalidArgument(_)
            )))
        ));
    }
    // The local part has two visible sample series. Projection is no reason
    // to relax the reader's quota or to return a partially filtered answer.
    let one = WindowLimits {
        max_series_quota: 1,
        ..limits
    };
    assert!(matches!(
        read(budget, one),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    store.expect_gets(&[]);
}

#[test]
fn stale_views_wrong_routes_and_invisible_ids_fail_before_io() {
    let store = Store::new();
    let index = store.index(9);
    let request = window(9, 0, 1);
    let read = |idx: &ColdWindowIndex, series, req| {
        idx.query_series(&store.pool, series, req, store.source(), QUERY, LIMITS)
    };
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    assert_eq!(read(&index, A, window(8, 0, 1)).unwrap_err(), stale);
    let other = L1Window {
        scope_id: OTHER,
        ..request
    };
    assert_eq!(read(&index, FOREIGN, other).unwrap_err(), stale);
    let old = store.index(8);
    for err in [
        read(&old, NEW, window(8, 0, 1)).unwrap_err(),
        read(&index, FOREIGN, request).unwrap_err(),
    ] {
        assert!(matches!(
            err,
            ColdWindowError::Index(ColdIndexError::Storage(
                ContractError::UnknownSeriesId { .. }
            ))
        ));
    }
    assert!(matches!(
        read(&index, A, window(11, 0, 1)),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    let twin = Store::new();
    assert_eq!(twin.catalog, store.catalog);
    assert_eq!(read(&twin.index(9), A, request).unwrap_err(), stale);
    // A new exemplar-only part changes the generation, even at the old cut
    // and even when no sample partition could match the request.
    seal(&mut store.pool.lock(), TENANT, &[], &[], &[(A, 0, "new")]);
    assert_eq!(
        read(&index, A, window(9, 3_000_000, 3_000_000)).unwrap_err(),
        stale
    );
    assert_eq!(read(&index, A, request).unwrap_err(), stale);
    let expanded = ColdIndexBudget {
        max_catalog_parts: 10,
        ..BUILD
    };
    let fresh = store
        .pool
        .lock()
        .build_cold_window_index(scope(9), expanded)
        .unwrap();
    store.pool.lock().fence_tablet(TABLET, Epoch(2)).unwrap();
    assert!(matches!(
        read(&fresh, A, request),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::RoleMismatch { .. }
        )))
    ));
    store.expect_gets(&[]);
}

#[test]
fn a_projected_local_hit_also_needs_a_trusted_binding() {
    let store = Store::new();
    let index = store.index(9);
    let request = window(9, 0, 1);
    let mut receipts = store.receipts.clone();
    let local = store.catalog[1].part_id;
    receipts.remove(&local);
    let read = |receipts: &BTreeMap<u64, ArchivedPart>| {
        let source = ColdWindowSource {
            receipts,
            ..store.source()
        };
        index.query_series(&store.pool, A, request, source, QUERY, LIMITS)
    };
    assert!(matches!(
        read(&receipts),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument(_)
        )))
    ));
    receipts.insert(local, store.receipt(5).clone());
    assert!(matches!(
        read(&receipts),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    let trusted = ColdWindowSource {
        local_root: store.root.path(),
        tier: &store.tier,
        receipts: &BTreeMap::new(),
    };
    let result = index
        .query_series(&store.pool, A, request, trusted, QUERY, LIMITS)
        .unwrap();
    assert_eq!(result.access.archive_bindings, 0);
    assert_eq!(result.access.local_parts, 4);
    assert_eq!(result.access.backfill_bytes, 0);
    store.expect_gets(&[]);
}

#[test]
fn an_empty_partition_must_still_pass_the_committed_coverage_check() {
    let root = tempdir().unwrap();
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(0, 127).unwrap();
    let gap = window(2, 0, 5);
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletSeq::FIRST,
        Some(gap.range),
        NodeId(1),
    )
    .unwrap();
    let registration = TabletRegistration::backfilling_secondary(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletSeq::FIRST,
        BTreeMap::new(),
        coverage,
    );
    let mut pool = open_pool(&root, registration);
    seal(&mut pool, TENANT, &[A], &[(A, 9)], &[]);
    let index = pool.build_cold_window_index(scope(2), BUILD).unwrap();
    let pool = Mutex::new(pool);
    let objects = tempdir().unwrap();
    let dir = DirectoryObjects::open(objects.path()).unwrap();
    let tier = ColdTier::start(dir, LIMITS.max_part_bytes, 0).unwrap();
    let read = |request| {
        let source = ColdWindowSource {
            local_root: root.path(),
            tier: &tier,
            receipts: &BTreeMap::new(),
        };
        index.query_series(&pool, A, request, source, QUERY, LIMITS)
    };
    assert!(matches!(
        read(gap),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::CoverageGap(_)
        )))
    ));
    let empty = read(window(2, 6, 8)).unwrap();
    assert!(empty.samples.is_empty() && empty.exemplars.is_empty());
    assert_eq!(empty.access.touched_parts, 0);
    assert_eq!(read(window(2, 9, 9)).unwrap().samples.len(), 1);
}
