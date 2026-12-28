// SPDX-License-Identifier: Apache-2.0
//! A real tablet retains its originals for the ordinary entity oracle.
//! The tiered reader sees an empty L1 projection and verified objects.

#[path = "tiered_pod_samples/segments.rs"]
mod segments;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, ContractError, CoverageManifest, Epoch, Histogram, HistogramCounts,
    MonoInstant, NodeId, NodeReplicateBatch, OriginSeq, ReadWatermark, ResetHint, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotRange, SubBatchId,
    TabletId, TabletRegistration, TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine,
    TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    l0_part_filename,
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, WindowLimits},
    },
    store_pool::cold_index::{
        window::{
            entity::{ColdPodError, ColdPodRequest},
            ColdWindowError, ColdWindowSource,
        },
        ColdIndexBudget, ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget,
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
const EPOCH: Epoch = Epoch(1);
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const OTHER: ScopeId = ScopeId(3);
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "api",
    replica_set_uid: "rs-1",
    pod_uid: "uid-1",
    node_uid: "node-1",
    pod: "api-0",
    instance: "10.0.0.1:80",
    from_ms: 10,
    until_ms: Some(20),
};
const NEW: PodPlacement<'static> = PodPlacement {
    pod_uid: "uid-2",
    node_uid: "node-2",
    replica_set_uid: "rs-2",
    from_ms: 20,
    until_ms: Some(30),
    ..OLD
};
const SHARED: SeriesId = SeriesId(1);
const SIMILAR: SeriesId = SeriesId(2);
const WRONG_UID: SeriesId = SeriesId(3);
const CPU0: SeriesId = SeriesId(4);
const CPU1: SeriesId = SeriesId(5);
const WRONG_NODE: SeriesId = SeriesId(6);
const ADDRESS_ONLY: SeriesId = SeriesId(7);
const FOREIGN: SeriesId = SeriesId(8);
const HOT: SeriesId = SeriesId(9);
const FUTURE: SeriesId = SeriesId(10);
const FORK: SeriesId = SeriesId(11);

const ENTITY_BYTES: usize = 1 << 20;
const DEADLINE: MonoInstant = MonoInstant(10_000_000);
const QUERY: ColdQueryBudget = ColdQueryBudget {
    max_examined_parts: 8,
    max_index_blocks: 16,
    max_candidates: 4,
};
const LIMITS: WindowLimits = WindowLimits {
    max_parts: 8,
    max_part_bytes: 1 << 20,
    max_backfill_bytes: 1 << 20,
    max_selected_rows: 64,
    max_payload_bytes: 1 << 20,
    max_series_quota: 8,
};

fn range(from: i64, through: i64) -> TimeRange {
    TimeRange::inclusive(from, through).unwrap()
}

fn definition(scope: ScopeId, id: SeriesId, origin: OriginSeq) -> SeriesDef {
    let metric = match id {
        SIMILAR => "requests_total",
        CPU0 | CPU1 => "cpu",
        WRONG_NODE => "contradiction",
        HOT => "hot",
        FUTURE => "future",
        FORK => "fork",
        _ => "requests",
    };
    let mut pairs = vec![
        ("__name__", metric),
        ("cluster", "east"),
        ("namespace", OWNER.namespace),
        ("instance", OLD.instance),
    ];
    if id != ADDRESS_ONLY {
        pairs.push(("pod", OLD.pod));
    }
    match id {
        CPU0 => pairs.push(("core", "0")),
        CPU1 => pairs.push(("core", "1")),
        WRONG_UID => pairs.push(("pod_uid", "another-uid")),
        WRONG_NODE => pairs.push(("node_uid", NEW.node_uid)),
        HOT => pairs.push(("uid", OLD.pod_uid)),
        _ => {}
    }
    let mut labels: Vec<_> = pairs
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    labels.sort_unstable();
    SeriesDef::new(scope, id, labels, origin).unwrap()
}

fn point(series_id: SeriesId, timestamp_ms: i64, seq: u64) -> TimedSample {
    let value = if series_id == SHARED && timestamp_ms == 11 {
        SampleValue::Histogram(Arc::new(Histogram {
            schema: -53,
            zero_threshold: 0.0,
            sum: 0.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![1.0, 2.0],
            counts: HistogramCounts::Integer {
                count: 0,
                zero_count: 0,
                positive_deltas: vec![],
                negative_deltas: vec![],
            },
        }))
    } else {
        SampleValue::Float((series_id.0 * 1000 + seq * 100) as f64 + timestamp_ms as f64)
    };
    TimedSample {
        series_id,
        timestamp_ms,
        start_timestamp_ms: timestamp_ms - 1,
        value,
        origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
    }
}

fn append(
    pool: &mut Pool,
    scope: ScopeId,
    defs: &[SeriesId],
    rows: &[(SeriesId, i64)],
    commit: bool,
) {
    let fence = pool.tablet_fence_state(TABLET).unwrap();
    let seq = fence.durable_seq.checked_next().unwrap();
    let origin = OriginSeq::new(EPOCH, seq, 0);
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id: scope,
        sub_batch_id: SubBatchId(seq.0.into()),
        payload_sha256: [seq.0 as u8; 32],
        inline_series_defs: defs
            .iter()
            .map(|&id| definition(scope, id, origin))
            .collect(),
        samples: rows.iter().map(|&(id, ts)| point(id, ts, seq.0)).collect(),
        exemplars: vec![],
        piggybacked_committed_seq: if commit { seq } else { fence.committed_seq },
    };
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
}

fn seal(pool: &mut Pool) {
    let l0 = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(l0.len(), 1);
    let sealed = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
    assert_eq!(sealed.len(), 1);
}

enum Change {
    ForkDirectory,
    SealL0(u64),
}

#[derive(Default)]
struct Probe {
    gets: Vec<ArchivedPart>,
    change: Option<Change>,
}

struct Observed {
    objects: DirectoryObjects,
    pool: Weak<Mutex<Pool>>,
    clock: Arc<SimClock>,
    probe: Arc<Mutex<Probe>>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("read attempted to publish")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let pool = self.pool.upgrade().unwrap();
        let mut guard = pool.try_lock().expect("pool lock held during GET");
        let change = {
            let mut probe = self.probe.lock();
            probe.gets.push(part.clone());
            probe.change.take()
        };
        match change {
            Some(Change::ForkDirectory) => {
                append(&mut guard, OWNER.scope, &[FORK], &[(FORK, 18)], false);
            }
            Some(Change::SealL0(id)) => {
                guard.sim_step_compact_l0_to_l1(id).unwrap();
            }
            None => {}
        }
        drop(guard);
        self.clock.advance_ns(1);
        self.objects.get(part, dst)
    }
}

struct Store {
    pool: Arc<Mutex<Pool>>,
    root: TempDir,
    objects: TempDir,
    projection: TempDir,
    clock: Arc<SimClock>,
    history: EntityHistory,
    receipts: BTreeMap<u64, ArchivedPart>,
    tier: ColdTier<Observed>,
    probe: Arc<Mutex<Probe>>,
}

impl Store {
    fn new() -> Self {
        Self::with_gap(None)
    }

    fn with_gap(gap: Option<TimeRange>) -> Self {
        let root = tempdir().unwrap();
        let clock = Arc::new(SimClock::new(1_000_000));
        let mut pool = Pool::open_product(
            RealFs::default(),
            root.path(),
            clock.clone(),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let group = ScopeGroupId::SHARED;
        let slots = SlotRange::new(0, 127).unwrap();
        let registration = if let Some(gap) = gap {
            let coverage = CoverageManifest::new_enrolling_with_backfill(
                group,
                TABLET,
                slots,
                EPOCH,
                TabletSeq::FIRST,
                Some(gap),
                NodeId(1),
            )
            .unwrap();
            TabletRegistration::backfilling_secondary(
                group,
                TABLET,
                slots,
                EPOCH,
                TabletSeq::FIRST,
                BTreeMap::new(),
                coverage,
            )
        } else {
            TabletRegistration::standard(
                group,
                TABLET,
                slots,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(group, TABLET, slots, EPOCH),
            )
        };
        pool.register_tablet(registration).unwrap();

        // Both generations use the same physical series, name and address.
        append(
            &mut pool,
            OWNER.scope,
            &[
                SHARED,
                SIMILAR,
                WRONG_UID,
                CPU0,
                CPU1,
                WRONG_NODE,
                ADDRESS_ONLY,
            ],
            &[
                (SHARED, 9),
                (SHARED, 10),
                (SHARED, 11),
                (SHARED, 12),
                (SHARED, 14),
                (SHARED, 19),
                (SHARED, 20),
                (SHARED, 29),
                (SHARED, 30),
                (SIMILAR, 11),
                (WRONG_UID, 11),
                (CPU0, 12),
                (CPU1, 12),
                (WRONG_NODE, 14),
                (ADDRESS_ONLY, 13),
            ],
            true,
        );
        seal(&mut pool);
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 12), (SHARED, 13), (SHARED, 19)],
            true,
        );
        seal(&mut pool);
        append(&mut pool, OTHER, &[FOREIGN], &[(FOREIGN, 15)], true);
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 14), (SHARED, 15), (SHARED, 19), (SHARED, 21)],
            true,
        );
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 1);
        assert_eq!(l0[0].sections.len(), 2);
        append(
            &mut pool,
            OWNER.scope,
            &[HOT],
            &[(SHARED, 16), (SHARED, 19), (SHARED, 22), (HOT, 18)],
            true,
        );
        append(
            &mut pool,
            OWNER.scope,
            &[FUTURE],
            &[(SHARED, 17), (SHARED, 19), (SHARED, 23), (FUTURE, 18)],
            false,
        );

        let objects = tempdir().unwrap();
        let dir = DirectoryObjects::open(objects.path()).unwrap();
        let publisher = ColdTier::start(dir.clone(), LIMITS.max_part_bytes, 0).unwrap();
        let mut receipts = BTreeMap::new();
        for meta in pool.l1_parts(TABLET).unwrap() {
            let id = meta.part_id;
            let receipt = publisher
                .try_archive(root.path(), meta)
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap();
            receipts.insert(id, receipt);
        }
        assert_eq!(receipts.len(), 2);
        let pool = Arc::new(Mutex::new(pool));
        let probe = Arc::new(Mutex::new(Probe::default()));
        let observed = Observed {
            objects: dir,
            pool: Arc::downgrade(&pool),
            clock: clock.clone(),
            probe: probe.clone(),
        };
        Self {
            pool,
            root,
            objects,
            projection: tempdir().unwrap(),
            clock,
            history: EntityHistory::build(OWNER, &[NEW, OLD], ENTITY_BYTES).unwrap(),
            receipts,
            tier: ColdTier::start(observed, LIMITS.max_part_bytes, 0).unwrap(),
            probe,
        }
    }

    fn request(&self, pod_uid: &'static str) -> ColdPodRequest<'static> {
        let seq = self
            .pool
            .lock()
            .tablet_fence_state(TABLET)
            .unwrap()
            .committed_seq;
        ColdPodRequest {
            owner: OWNER,
            pod_uid,
            metric: "requests",
            window: L1Window {
                tablet_id: TABLET,
                scope_id: OWNER.scope,
                range: range(9, 30),
                watermark: ReadWatermark::new(EPOCH, seq),
            },
        }
    }

    fn index(&self, watermark: ReadWatermark) -> ColdL1Index {
        self.pool
            .lock()
            .build_cold_l1_index(
                ColdL1Scope {
                    tablet_id: TABLET,
                    scope_id: OWNER.scope,
                    watermark,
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

    fn ordinary(&self, request: ColdPodRequest<'_>, path: PodPlacement<'_>) -> Vec<TimedSample> {
        let window = request.window;
        let view = self
            .pool
            .lock()
            .open_selected_read_view(TABLET, window.scope_id, window.watermark, &[window.range])
            .unwrap();
        let query = EntityQuery {
            entity: Entity::Pod(request.pod_uid),
            metric: request.metric,
            labels: &[],
            max_bytes: ENTITY_BYTES,
        };
        let mut rows = Vec::new();
        view.visit_entity_series(&self.history, query, |placement, def, row| {
            assert_eq!(placement, path);
            assert_eq!(def.scope_id, OWNER.scope);
            assert_eq!(def.series_id, row.series_id);
            rows.push(row);
            Ok(())
        })
        .unwrap();
        rows
    }

    fn take_gets(&self) -> Vec<ArchivedPart> {
        std::mem::take(&mut self.probe.lock().gets)
    }

    fn samples(
        &self,
        index: &ColdL1Index,
        history: &EntityHistory,
        request: ColdPodRequest<'_>,
    ) -> Result<Vec<TimedSample>, ColdPodError> {
        index
            .query_tiered_pod_samples(
                &self.pool,
                history,
                request,
                self.source(),
                QUERY,
                LIMITS,
                ENTITY_BYTES,
                self.clock.as_ref(),
                DEADLINE,
            )
            .map(|out| out.series.samples)
    }
}

#[test]
fn real_gets_and_both_hot_layers_match_the_ordinary_entity_reader_at_each_cut() {
    let store = Store::new();
    let fence = store
        .pool
        .lock()
        .tablet_fence_state(TABLET)
        .unwrap()
        .clone();
    assert_eq!(
        (fence.committed_seq, fence.durable_seq),
        (TabletSeq(5), TabletSeq(6))
    );
    let index = store.index(ReadWatermark::new(EPOCH, TabletSeq(5)));
    // A late L1 wins at 12, L0 wins at 14, staging wins at 19. The
    // uncommitted frame can neither overwrite 19 nor add 17 or 23.
    for (path, staging_rows, points) in [
        (
            OLD,
            2,
            vec![
                (10, 1),
                (11, 1),
                (12, 2),
                (13, 2),
                (14, 4),
                (15, 4),
                (16, 5),
                (19, 5),
            ],
        ),
        (NEW, 1, vec![(20, 1), (21, 4), (22, 5), (29, 1)]),
    ] {
        let request = store.request(path.pod_uid);
        let expected = store.ordinary(request, path);
        assert!(store.take_gets().is_empty());
        assert_eq!(
            expected,
            points
                .into_iter()
                .map(|(ts, seq)| point(SHARED, ts, seq))
                .collect::<Vec<_>>()
        );
        let result = index
            .query_tiered_pod_samples(
                &store.pool,
                &store.history,
                request,
                store.source(),
                QUERY,
                LIMITS,
                ENTITY_BYTES,
                store.clock.as_ref(),
                DEADLINE,
            )
            .unwrap();
        let covered = TimeRange::half_open(path.from_ms, path.until_ms.unwrap()).unwrap();
        assert_eq!(result.request.window.range, request.window.range);
        assert_eq!(result.covered, covered);
        assert_eq!(result.placement, path);
        assert_eq!(
            result.unconfirmed_ranges(),
            [
                Some(range(9, covered.min_ts - 1)),
                Some(range(covered.max_ts + 1, 30))
            ]
        );
        let series = result.series;
        assert_eq!(series.watermark, request.window.watermark);
        assert_eq!(series.series_id, SHARED);
        assert_eq!(series.samples, expected);
        assert_eq!(series.staging_rows, staging_rows);
        assert_eq!(series.l0_parts, 1);
        assert!(series.l0_pages > 0);
        let gets = store.take_gets();
        assert!(!gets.is_empty());
        if path == OLD {
            assert_eq!(gets, store.receipts.values().cloned().collect::<Vec<_>>());
        }
        assert_eq!(series.l1.touched_parts, gets.len());
        assert_eq!(series.l1.archived_parts, gets.len());
        assert_eq!(series.l1.archive_bindings, gets.len());
        assert_eq!(series.l1.local_parts, 0);
        assert_eq!(
            series.l1.backfill_bytes,
            gets.iter().map(ArchivedPart::bytes).sum::<usize>()
        );
    }

    for seq in 1..=5 {
        let cut = ReadWatermark::new(EPOCH, TabletSeq(seq));
        let index = store.index(cut);
        for path in [OLD, NEW] {
            let mut request = store.request(path.pod_uid);
            request.window.watermark = cut;
            assert_eq!(
                store.samples(&index, &store.history, request).unwrap(),
                store.ordinary(request, path),
                "cut {seq}, Pod {}",
                path.pod_uid
            );
        }
    }
}

#[test]
fn clips_at_original_milliseconds_and_separates_empty_from_unconfirmed() {
    let store = Store::new();
    let mut request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let read = |req| {
        index.query_tiered_pod_samples(
            &store.pool,
            &store.history,
            req,
            store.source(),
            QUERY,
            LIMITS,
            ENTITY_BYTES,
            store.clock.as_ref(),
            DEADLINE,
        )
    };
    request.window.range = range(19, 20);
    let last = read(request).unwrap();
    assert_eq!(last.series.samples, [point(SHARED, 19, 5)]);
    assert_eq!(last.unconfirmed_ranges(), [None, Some(range(20, 20))]);
    request.pod_uid = NEW.pod_uid;
    let first = read(request).unwrap();
    assert_eq!(first.series.samples, [point(SHARED, 20, 1)]);
    assert_eq!(first.unconfirmed_ranges(), [Some(range(19, 19)), None]);

    request.pod_uid = OLD.pod_uid;
    request.window.range = range(17, 17);
    let empty = read(request).unwrap();
    assert!(empty.series.samples.is_empty());
    assert_eq!(empty.covered, range(17, 17));
    assert_eq!(empty.unconfirmed_ranges(), [None, None]);
    request.window.range = range(20, 20);
    assert_eq!(read(request).unwrap_err(), ColdPodError::UnknownBinding);

    // No history after 15. Later samples carry the same aliases.
    let short = PodPlacement {
        until_ms: Some(16),
        ..OLD
    };
    let history = EntityHistory::build(OWNER, &[short], ENTITY_BYTES).unwrap();
    request.window.range = range(15, 29);
    let clipped = index
        .query_tiered_pod_samples(
            &store.pool,
            &history,
            request,
            store.source(),
            QUERY,
            LIMITS,
            ENTITY_BYTES,
            store.clock.as_ref(),
            DEADLINE,
        )
        .unwrap();
    assert_eq!(clipped.placement, short);
    assert_eq!(clipped.series.samples, [point(SHARED, 15, 4)]);
    assert_eq!(clipped.unconfirmed_ranges(), [None, Some(range(16, 29))]);

    let open = PodPlacement {
        until_ms: None,
        ..NEW
    };
    let history = EntityHistory::build(OWNER, &[open], ENTITY_BYTES).unwrap();
    request.pod_uid = open.pod_uid;
    request.window.range = range(19, i64::MAX);
    let tail = index
        .query_tiered_pod_samples(
            &store.pool,
            &history,
            request,
            store.source(),
            QUERY,
            LIMITS,
            ENTITY_BYTES,
            store.clock.as_ref(),
            DEADLINE,
        )
        .unwrap();
    assert_eq!(tail.covered, range(20, i64::MAX));
    assert_eq!(tail.unconfirmed_ranges(), [Some(range(19, 19)), None]);
    assert_eq!(tail.series.samples.last(), Some(&point(SHARED, 30, 1)));
}

#[test]
fn exact_metric_and_explicit_uid_are_bound_even_for_a_hot_only_series() {
    let store = Store::new();
    let mut request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    for (metric, expected) in [
        ("requests_total", point(SIMILAR, 11, 1)),
        ("hot", point(HOT, 18, 5)),
    ] {
        request.metric = metric;
        let got = store.samples(&index, &store.history, request).unwrap();
        assert_eq!(got, store.ordinary(request, OLD));
        assert_eq!(got, [expected]);
    }
    let earlier = ReadWatermark::new(EPOCH, TabletSeq(4));
    request.window.watermark = earlier;
    assert_eq!(
        store
            .samples(&store.index(earlier), &store.history, request)
            .unwrap_err(),
        ColdPodError::UnknownBinding
    );
    request = store.request(NEW.pod_uid);
    request.metric = "hot";
    assert_eq!(
        store.samples(&index, &store.history, request).unwrap_err(),
        ColdPodError::UnknownBinding
    );
}

#[test]
fn no_alias_scope_path_or_series_fallback_before_io() {
    let store = Store::new();
    let original = store.request(OLD.pod_uid);
    let index = store.index(original.window.watermark);
    let reject = |request| store.samples(&index, &store.history, request).unwrap_err();
    for uid in [OLD.instance, OLD.pod, "absent"] {
        assert_eq!(reject(store.request(uid)), ColdPodError::UnknownBinding);
    }
    let mut request = original;
    for metric in ["requests.*", "future"] {
        request.metric = metric;
        assert_eq!(reject(request), ColdPodError::UnknownBinding);
    }
    request.metric = "cpu";
    assert_eq!(reject(request), ColdPodError::MultipleSeries);
    request.metric = "contradiction";
    assert_eq!(
        reject(request),
        ColdPodError::Entity(EntityError::AmbiguousHistory)
    );
    request.metric = "";
    assert_eq!(
        reject(request),
        ColdPodError::Entity(EntityError::InvalidInput)
    );
    let mismatch = ColdPodError::Entity(EntityError::ScopeMismatch);
    request = original;
    request.owner.cluster = Some("west");
    assert_eq!(reject(request), mismatch);
    request = original;
    request.window.scope_id = OTHER;
    assert_eq!(reject(request), mismatch);
    request.owner.scope = OTHER;
    assert_eq!(reject(request), mismatch);

    // Even touching paths are distinct. Never span a change of node or
    // silently choose the first of two disjoint intervals.
    for start in [20, 24] {
        let next = PodPlacement {
            from_ms: start,
            pod_uid: OLD.pod_uid,
            ..NEW
        };
        let history = EntityHistory::build(OWNER, &[OLD, next], ENTITY_BYTES).unwrap();
        assert_eq!(
            store.samples(&index, &history, original).unwrap_err(),
            ColdPodError::MultipleIntervals
        );
    }
    assert!(store.take_gets().is_empty());
}

#[test]
fn a_twin_pool_or_a_different_cut_cannot_supply_the_binding() {
    let store = Store::new();
    let twin = Store::new();
    let mut request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    assert_eq!(store.receipts, twin.receipts);
    let stale = ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::StaleIndex));
    assert_eq!(
        twin.samples(&index, &twin.history, request).unwrap_err(),
        stale
    );
    request.window.watermark = ReadWatermark::new(EPOCH, TabletSeq(4));
    assert_eq!(
        store.samples(&index, &store.history, request).unwrap_err(),
        stale
    );
    for cut in [
        ReadWatermark::new(EPOCH, TabletSeq(6)),
        ReadWatermark::new(Epoch(2), TabletSeq(5)),
    ] {
        request.window.watermark = cut;
        assert_eq!(
            store.samples(&index, &store.history, request).unwrap_err(),
            ColdPodError::StaleSnapshot
        );
    }
    assert!(store.take_gets().is_empty() && twin.take_gets().is_empty());
}

#[test]
fn require_storage_coverage_only_within_the_single_grant() {
    let store = Store::with_gap(Some(range(17, 17)));
    let mut request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    request.window.range = range(17, 17);
    assert!(matches!(
        store.samples(&index, &store.history, request),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CoverageGap(_))
        )))
    ));
    assert!(store.take_gets().is_empty());
    let new = store.request(NEW.pod_uid);
    assert_eq!(
        store.samples(&index, &store.history, new).unwrap(),
        store.ordinary(new, NEW)
    );
}

#[test]
fn directory_fork_or_catalog_publication_during_get_discards_all_layers() {
    for fork in [true, false] {
        let store = Store::new();
        let request = store.request(OLD.pod_uid);
        let index = store.index(request.window.watermark);
        let directory = store
            .pool
            .lock()
            .secondary_directory(TABLET, EPOCH)
            .unwrap();
        let manifest = store.pool.lock().manifest_seq();
        let part = store.pool.lock().l0_parts(TABLET).unwrap()[0].part_id;
        store.probe.lock().change = Some(if fork {
            Change::ForkDirectory
        } else {
            Change::SealL0(part)
        });
        assert_eq!(
            store.samples(&index, &store.history, request).unwrap_err(),
            ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::StaleIndex))
        );
        assert!(!store.take_gets().is_empty());
        assert_eq!(
            store.request(OLD.pod_uid).window.watermark,
            request.window.watermark
        );
        let guard = store.pool.lock();
        if fork {
            assert!(!Arc::ptr_eq(
                &directory,
                &guard.secondary_directory(TABLET, EPOCH).unwrap()
            ));
        } else {
            assert_ne!(manifest, guard.manifest_seq());
        }
    }
}

#[test]
fn a_change_after_the_tiered_reader_returns_is_still_stale() {
    // Advance the directory on the first deadline check after I/O. This
    // interleaving is later than the inner reader's own revalidation.
    struct AfterRead<'a>(&'a Store);
    impl Clock for AfterRead<'_> {
        fn now(&self) -> MonoInstant {
            if !self.0.take_gets().is_empty() {
                let mut guard = self.0.pool.try_lock().unwrap();
                append(&mut guard, OWNER.scope, &[FORK], &[(FORK, 18)], false);
            }
            self.0.clock.now()
        }
    }
    let store = Store::new();
    let request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let result = index.query_tiered_pod_samples(
        &store.pool,
        &store.history,
        request,
        store.source(),
        QUERY,
        LIMITS,
        ENTITY_BYTES,
        &AfterRead(&store),
        DEADLINE,
    );
    assert_eq!(result.unwrap_err(), ColdPodError::StaleSnapshot);
    assert_eq!(
        store.request(OLD.pod_uid).window.watermark,
        request.window.watermark
    );
}

#[test]
fn missing_receipt_or_failed_second_get_never_returns_a_hot_or_cold_prefix() {
    let store = Store::new();
    let request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let expected = store.ordinary(request, OLD);
    let mut partial = store.receipts.clone();
    let (_, last) = partial.pop_last().unwrap();
    let trusted = store.pool.lock().root().to_owned();
    let read = |root, receipts| {
        index.query_tiered_pod_samples(
            &store.pool,
            &store.history,
            request,
            ColdWindowSource {
                local_root: root,
                receipts,
                tier: &store.tier,
            },
            QUERY,
            LIMITS,
            ENTITY_BYTES,
            store.clock.as_ref(),
            DEADLINE,
        )
    };
    assert_eq!(
        read(&trusted, &partial).unwrap_err(),
        ColdPodError::MissingReceipt
    );
    assert!(matches!(
        read(store.projection.path(), &partial),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        )))
    ));
    assert!(store.take_gets().is_empty());
    let path = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        read(store.projection.path(), &store.receipts),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        )))
    ));
    let both = store.receipts.values().cloned().collect::<Vec<_>>();
    assert_eq!(store.take_gets(), both);
    fs::remove_file(path).unwrap();
    assert!(matches!(
        read(store.projection.path(), &store.receipts),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::StorageIo(_))
        )))
    ));
    assert_eq!(store.take_gets(), both);
    assert_eq!(store.ordinary(request, OLD), expected);
}

#[test]
fn a_warmed_ordinary_reader_cannot_hide_a_missing_l0_file() {
    let store = Store::new();
    let request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    assert!(!store.ordinary(request, OLD).is_empty());
    let part = store.pool.lock().l0_parts(TABLET).unwrap()[0].part_id;
    fs::remove_file(store.root.path().join(l0_part_filename(part))).unwrap();
    assert!(matches!(
        store.samples(&index, &store.history, request),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::StorageIo(_))
        )))
    ));
    assert!(store.take_gets().is_empty());
}

#[test]
fn admission_and_total_deadline_never_return_a_partial_result() {
    let store = Store::new();
    let request = store.request(OLD.pod_uid);
    let index = store.index(request.window.watermark);
    let read = |query, limits, bytes, deadline| {
        index.query_tiered_pod_samples(
            &store.pool,
            &store.history,
            request,
            store.source(),
            query,
            limits,
            bytes,
            store.clock.as_ref(),
            deadline,
        )
    };
    let timeout = ColdPodError::from(ContractError::InvalidArgument(
        "tiered Pod read deadline exceeded",
    ));
    assert_eq!(
        read(QUERY, LIMITS, ENTITY_BYTES, store.clock.now()).unwrap_err(),
        timeout
    );
    assert_eq!(
        read(QUERY, LIMITS, 0, DEADLINE).unwrap_err(),
        ColdPodError::Entity(EntityError::Budget)
    );
    let budget = ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::QueryBudget));
    for short in [
        ColdQueryBudget {
            max_examined_parts: 0,
            ..QUERY
        },
        ColdQueryBudget {
            max_candidates: 1,
            ..QUERY
        },
    ] {
        assert_eq!(
            read(short, LIMITS, ENTITY_BYTES, DEADLINE).unwrap_err(),
            budget
        );
    }
    for short in [
        WindowLimits {
            max_parts: 2,
            ..LIMITS
        },
        WindowLimits {
            max_selected_rows: 1,
            ..LIMITS
        },
        WindowLimits {
            max_selected_rows: 8,
            ..LIMITS
        },
        WindowLimits {
            max_part_bytes: 1,
            ..LIMITS
        },
        WindowLimits {
            max_payload_bytes: 1,
            ..LIMITS
        },
    ] {
        assert_eq!(
            read(QUERY, short, ENTITY_BYTES, DEADLINE).unwrap_err(),
            budget
        );
    }
    let backfill = store
        .receipts
        .values()
        .map(ArchivedPart::bytes)
        .sum::<usize>();
    let short = WindowLimits {
        max_backfill_bytes: backfill - 1,
        ..LIMITS
    };
    assert!(matches!(
        read(QUERY, short, ENTITY_BYTES, DEADLINE),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        )))
    ));
    assert!(store.take_gets().is_empty());
    // The object observer advances the same clock by one nanosecond per GET.
    let expires = store.clock.now().saturating_add_ns(2);
    assert_eq!(
        read(QUERY, LIMITS, ENTITY_BYTES, expires).unwrap_err(),
        timeout
    );
    assert_eq!(store.take_gets().len(), 2);
    let none = WindowLimits {
        max_series_quota: 0,
        ..LIMITS
    };
    assert!(matches!(
        read(QUERY, none, ENTITY_BYTES, DEADLINE),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        )))
    ));
}
