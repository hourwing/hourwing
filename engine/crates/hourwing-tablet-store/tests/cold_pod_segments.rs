// SPDX-License-Identifier: Apache-2.0
//! Real committed frames, sealed files and a separate, empty projection.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    EntityError, EntityHistory, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, ContractError, CoverageManifest, Epoch, MonoInstant, NodeId,
    NodeReplicateBatch, OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef,
    SeriesId, SimClock, SimStepEngine, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, L1WindowReader, WindowLimits},
    },
    store_pool::cold_index::{
        window::{
            entity::{
                segments::{
                    ColdPodSegmentBudget, ColdPodSegmentError as Error, ColdPodSegmentRead,
                    ColdPodSegments,
                },
                ColdPodBudget, ColdPodError, ColdPodRead, ColdPodRequest,
            },
            ColdWindowError, ColdWindowSource,
        },
        ColdIndexBudget, ColdIndexError, ColdQueryBudget,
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
const FIRST: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "api",
    replica_set_uid: "rs-a",
    pod_uid: "uid-a",
    node_uid: "node-a",
    pod: "api-0",
    instance: "10.0.0.1:80",
    from_ms: 10,
    until_ms: Some(20),
};
const REUSED: PodPlacement<'static> = PodPlacement {
    pod_uid: "uid-b",
    node_uid: "node-b",
    from_ms: 20,
    until_ms: Some(25),
    ..FIRST
};
const LAST: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-c",
    node_uid: "node-c",
    from_ms: 30,
    until_ms: Some(40),
    ..FIRST
};
const MOVED: PodPlacement<'static> = PodPlacement {
    pod: "api-moved",
    instance: "10.0.0.2:80",
    ..LAST
};
const MOVED_ID: SeriesId = SeriesId(1);
const SHARED: SeriesId = SeriesId(2);
const PINNED: SeriesId = SeriesId(3);
const OTHER_UID: SeriesId = SeriesId(4);
const CPU0: SeriesId = SeriesId(5);
const CPU1: SeriesId = SeriesId(6);
const FOREIGN: SeriesId = SeriesId(7);
const NEW: SeriesId = SeriesId(8);

const BUDGET: ColdPodSegmentBudget = ColdPodSegmentBudget {
    build: ColdPodBudget {
        index: ColdIndexBudget {
            max_catalog_parts: 16,
            max_index_bytes: 1 << 18,
        },
        max_staging_rows: 32,
        max_entity_bytes: 1 << 20,
    },
    query: ColdQueryBudget {
        max_examined_parts: 64,
        max_index_blocks: 64,
        max_candidates: 32,
    },
    window: WindowLimits {
        max_parts: 16,
        max_part_bytes: 1 << 20,
        max_backfill_bytes: 1 << 22,
        max_selected_rows: 128,
        max_payload_bytes: 1 << 20,
        max_series_quota: 32,
    },
    max_segments: 8,
    max_scan_bytes: 16 << 20,
    max_backfill_parts: 16,
    max_samples: 32,
    deadline: MonoInstant(1_000_000_000),
};

fn range(from: i64, through: i64) -> TimeRange {
    TimeRange::inclusive(from, through).unwrap()
}

fn definition(scope: ScopeId, id: SeriesId, origin: OriginSeq) -> SeriesDef {
    let metric = match id {
        PINNED => "pinned",
        CPU0 | CPU1 => "cpu",
        NEW => "requests_total",
        _ => "requests",
    };
    let path = if id == MOVED_ID { MOVED } else { FIRST };
    let mut pairs = vec![
        ("__name__", metric),
        ("cluster", "east"),
        ("namespace", OWNER.namespace),
        ("pod", path.pod),
        ("instance", path.instance),
    ];
    match id {
        PINNED => pairs.push(("node_uid", FIRST.node_uid)),
        OTHER_UID => pairs.push(("pod_uid", REUSED.pod_uid)),
        CPU0 => pairs.push(("core", "0")),
        CPU1 => pairs.push(("core", "1")),
        _ => {}
    }
    let mut labels: Vec<_> = pairs
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    labels.sort_unstable();
    SeriesDef::new(scope, id, labels, origin).unwrap()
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
        samples: rows
            .iter()
            .map(|&(series_id, timestamp_ms)| TimedSample {
                series_id,
                timestamp_ms,
                start_timestamp_ms: 0,
                value: SampleValue::Float(
                    (seq.0 * 10_000 + series_id.0 * 100) as f64 + timestamp_ms as f64,
                ),
                origin,
            })
            .collect(),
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
    let parts = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
    assert_eq!(parts.len(), 1);
}

enum Change {
    Fork,
    Seal(u64),
}

#[derive(Default)]
struct Probe {
    gets: Vec<ArchivedPart>,
    change: Option<(ArchivedPart, Change)>,
}

struct Observed {
    objects: DirectoryObjects,
    pool: Weak<Mutex<Pool>>,
    clock: Arc<SimClock>,
    probe: Arc<Mutex<Probe>>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected publish during a read")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let pool = self.pool.upgrade().unwrap();
        let mut guard = pool.try_lock().expect("pool held during backfill");
        let mut probe = self.probe.lock();
        probe.gets.push(part.clone());
        if probe.change.as_ref().is_some_and(|(at, _)| at == part) {
            match probe.change.take().unwrap().1 {
                Change::Fork => append(&mut guard, OWNER.scope, &[NEW], &[(NEW, 31)], false),
                Change::Seal(id) => {
                    guard.sim_step_compact_l0_to_l1(id).unwrap();
                }
            }
        }
        drop(probe);
        drop(guard);
        self.clock.advance_ns(1);
        self.objects.get(part, dst)
    }
}

struct Store {
    pool: Arc<Mutex<Pool>>,
    clock: Arc<SimClock>,
    probe: Arc<Mutex<Probe>>,
    root: TempDir,
    projection: TempDir,
    objects: TempDir,
    tier: ColdTier<Observed>,
    receipts: BTreeMap<u64, ArchivedPart>,
    history: EntityHistory,
}

impl Store {
    fn new() -> Self {
        Self::with_pending(None)
    }

    fn with_pending(gap: Option<TimeRange>) -> Self {
        let root = tempdir().unwrap();
        let clock = Arc::new(SimClock::new(1_000_000));
        let mut pool = Pool::open(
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
        append(
            &mut pool,
            OWNER.scope,
            &[MOVED_ID, SHARED, PINNED, OTHER_UID, CPU0, CPU1],
            &[
                (MOVED_ID, 12),
                (SHARED, 9),
                (SHARED, 10),
                (SHARED, 15),
                (SHARED, 19),
                (PINNED, 10),
                (OTHER_UID, 11),
                (CPU0, 12),
                (CPU1, 12),
            ],
            true,
        );
        seal(&mut pool);
        // One file contains only another Pod and the following unknown gap.
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 20), (SHARED, 24), (SHARED, 25), (SHARED, 29)],
            true,
        );
        seal(&mut pool);
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[
                (MOVED_ID, 31),
                (SHARED, 30),
                (SHARED, 34),
                (SHARED, 39),
                (SHARED, 40),
                (PINNED, 39),
            ],
            true,
        );
        seal(&mut pool);
        // Late insertion and replacement after the second segment was sealed.
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 14), (SHARED, 19)],
            true,
        );
        seal(&mut pool);
        append(
            &mut pool,
            OTHER,
            &[FOREIGN],
            &[(FOREIGN, 14), (FOREIGN, 39)],
            true,
        );
        seal(&mut pool);

        let objects = tempdir().unwrap();
        let dir = DirectoryObjects::open(objects.path()).unwrap();
        let publisher = ColdTier::start(dir.clone(), BUDGET.window.max_part_bytes, 0).unwrap();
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
        let probe = Arc::new(Mutex::new(Probe::default()));
        let reader = Observed {
            objects: dir,
            pool: Arc::downgrade(&pool),
            clock: clock.clone(),
            probe: probe.clone(),
        };
        Self {
            pool,
            clock,
            probe,
            root,
            projection: tempdir().unwrap(),
            objects,
            tier: ColdTier::start(reader, BUDGET.window.max_part_bytes, 0).unwrap(),
            receipts,
            history: EntityHistory::build(
                OWNER,
                &[LAST, REUSED, FIRST],
                BUDGET.build.max_entity_bytes,
            )
            .unwrap(),
        }
    }

    fn request(&self) -> ColdPodRequest<'static> {
        let seq = self
            .pool
            .lock()
            .tablet_fence_state(TABLET)
            .unwrap()
            .committed_seq;
        ColdPodRequest {
            owner: OWNER,
            pod_uid: FIRST.pod_uid,
            metric: "requests",
            window: L1Window {
                tablet_id: TABLET,
                scope_id: OWNER.scope,
                watermark: ReadWatermark::new(EPOCH, seq),
                range: range(9, 40),
            },
        }
    }

    fn part(&self, seq: u64) -> u64 {
        self.pool
            .lock()
            .l1_parts(TABLET)
            .unwrap()
            .iter()
            .find(|p| p.min_origin.tablet_seq == seq)
            .unwrap()
            .part_id
    }

    fn receipt(&self, seq: u64) -> &ArchivedPart {
        &self.receipts[&self.part(seq)]
    }

    fn source(&self) -> ColdWindowSource<'_, Observed> {
        ColdWindowSource {
            local_root: self.projection.path(),
            tier: &self.tier,
            receipts: &self.receipts,
        }
    }

    fn prepare(
        &self,
        request: ColdPodRequest<'static>,
        budget: ColdPodSegmentBudget,
    ) -> Result<ColdPodSegmentRead<'_>, Error> {
        ColdPodSegmentRead::prepare(
            &self.pool,
            self.clock.as_ref(),
            &self.history,
            request,
            budget,
        )
    }

    fn read(&self, budget: ColdPodSegmentBudget) -> Result<ColdPodSegments<'_>, Error> {
        self.prepare(self.request(), budget)?
            .read(&self.pool, self.source())
    }
}

#[test]
fn sealed_segments_match_full_l1_including_late_values_and_never_fetch_the_gap() {
    let store = Store::new();
    let request = store.request();
    assert_eq!(
        ColdPodRead::prepare(&store.pool, &store.history, request, BUDGET.build).unwrap_err(),
        ColdPodError::MultipleIntervals
    );
    let window = request.window;
    let catalog = store.pool.lock().l1_parts(TABLET).unwrap();
    assert_eq!(catalog.len(), 5);
    let local = L1WindowReader::new(
        store.root.path(),
        &store.tier,
        &catalog,
        window,
        BUDGET.window,
    )
    .unwrap()
    .query_window(window)
    .unwrap();
    let all = &local.samples.series_samples[&SHARED];
    assert!(all.iter().any(|p| p.timestamp_ms == 20));
    assert!(all.iter().any(|p| p.timestamp_ms == 25));
    assert!(!local.samples.series_samples.contains_key(&FOREIGN));
    // Neither the foreign object nor the gap object is required for this UID.
    for seq in [2, 5] {
        fs::remove_file(store.objects.path().join(store.receipt(seq).object_name())).unwrap();
    }
    let result = store.read(BUDGET).unwrap();
    assert_eq!(result.request.window.range, window.range);
    assert_eq!(result.manifest_seq, store.pool.lock().manifest_seq());
    assert_eq!(
        result.directory_reset_gen,
        store
            .pool
            .lock()
            .tablet_directory_reset_gen(TABLET)
            .unwrap()
    );
    assert_eq!(result.segments.len(), 2);
    assert_eq!(
        result.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(9, 9), range(20, 29), range(40, 40)]
    );
    for (segment, (path, timestamps, parts)) in result.segments.iter().zip([
        (FIRST, vec![10, 14, 15, 19], 2),
        (LAST, vec![30, 34, 39], 1),
    ]) {
        let until = path.until_ms.unwrap();
        let expected: Vec<_> = all
            .iter()
            .filter(|p| (path.from_ms..until).contains(&p.timestamp_ms))
            .cloned()
            .collect();
        assert_eq!(segment.samples, expected);
        assert_eq!(
            segment
                .samples
                .iter()
                .map(|p| p.timestamp_ms)
                .collect::<Vec<_>>(),
            timestamps
        );
        assert_eq!(segment.series_id, SHARED);
        assert_eq!(segment.placement, path);
        assert_eq!(segment.covered_l1, range(path.from_ms, until - 1));
        assert_eq!(segment.request.window.range, segment.covered_l1);
        assert_eq!(segment.request.window.watermark, window.watermark);
        assert_eq!(segment.access.touched_parts, parts);
        assert_eq!(segment.access.archive_bindings, parts);
        assert_eq!(segment.access.archived_parts, parts);
        assert_eq!(segment.access.local_parts, 0);
        assert!(segment.access.backfill_bytes > 0);
    }
    let replacement = &result.segments[0].samples[3];
    assert_eq!(replacement.origin.tablet_seq, 4);
    assert_eq!(replacement.value, SampleValue::Float(40_219.0));
    let expected_gets = [1, 4, 3].map(|seq| store.receipt(seq).clone());
    assert_eq!(store.probe.lock().gets, expected_gets);
}

#[test]
fn clipping_keeps_singletons_empty_grants_adjacent_paths_and_an_open_end() {
    let store = Store::new();
    let empty = PodPlacement {
        from_ms: 26,
        until_ms: Some(27),
        ..FIRST
    };
    let tail = PodPlacement {
        from_ms: 40,
        until_ms: None,
        node_uid: "node-d",
        ..LAST
    };
    let history = EntityHistory::build(
        OWNER,
        &[tail, LAST, empty, REUSED, FIRST],
        BUDGET.build.max_entity_bytes,
    )
    .unwrap();
    let mut request = store.request();
    request.window.range = range(19, i64::MAX);
    let result =
        ColdPodSegmentRead::prepare(&store.pool, store.clock.as_ref(), &history, request, BUDGET)
            .unwrap()
            .read(&store.pool, store.source())
            .unwrap();
    assert_eq!(
        result
            .segments
            .iter()
            .map(|s| s.covered_l1)
            .collect::<Vec<_>>(),
        [
            range(19, 19),
            range(26, 26),
            range(30, 39),
            range(40, i64::MAX)
        ]
    );
    assert_eq!(
        result.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(20, 25), range(27, 29)]
    );
    assert_eq!(result.segments[0].samples.len(), 1);
    assert_eq!(result.segments[0].samples[0].timestamp_ms, 19);
    assert_eq!(result.segments[1].placement, empty);
    assert!(result.segments[1].samples.is_empty());
    assert_eq!(result.segments[2].samples.last().unwrap().timestamp_ms, 39);
    assert_eq!(result.segments[3].placement, tail);
    assert_eq!(result.segments[3].samples.len(), 1);
    assert_eq!(result.segments[3].samples[0].timestamp_ms, 40);
    // The same sealed file is charged separately for the adjacent grants.
    let bytes = store.receipt(3).bytes();
    assert_eq!(result.segments[2].access.backfill_bytes, bytes);
    assert_eq!(result.segments[3].access.backfill_bytes, bytes);
}

#[test]
fn a_physical_series_change_requires_disjoint_bitmap_windows() {
    let store = Store::new();
    let history = EntityHistory::build(
        OWNER,
        &[MOVED, REUSED, FIRST],
        BUDGET.build.max_entity_bytes,
    )
    .unwrap();
    let mut request = store.request();
    request.window.range = range(19, 31);
    let result =
        ColdPodSegmentRead::prepare(&store.pool, store.clock.as_ref(), &history, request, BUDGET)
            .unwrap()
            .read(&store.pool, store.source())
            .unwrap();
    assert_eq!(result.segments.len(), 2);
    // The earlier path has the higher ID. The second path has a different
    // name and instance. Neither earlier nor later aliases can be widened.
    for (segment, (path, id, ts)) in result
        .segments
        .iter()
        .zip([(FIRST, SHARED, 19), (MOVED, MOVED_ID, 31)])
    {
        assert_eq!(segment.placement, path);
        assert_eq!(segment.series_id, id);
        assert_eq!(segment.samples.len(), 1);
        assert_eq!(segment.samples[0].series_id, id);
        assert_eq!(segment.samples[0].timestamp_ms, ts);
    }
    assert_eq!(
        result.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(20, 29)]
    );
    request.metric = "cpu";
    assert_eq!(
        store.prepare(request, BUDGET).err(),
        Some(Error::Pod(ColdPodError::MultipleSeries))
    );
}

#[test]
fn rejects_wrong_scope_owner_uid_metric_and_later_path_before_io() {
    let store = Store::new();
    let original = store.request();
    let rejected = |request| store.prepare(request, BUDGET).err();
    let wrong_scope = Some(Error::Pod(ColdPodError::Entity(EntityError::ScopeMismatch)));
    let mut request = original;
    request.window.scope_id = OTHER;
    assert_eq!(rejected(request), wrong_scope);
    request.owner.scope = OTHER;
    assert_eq!(rejected(request), wrong_scope);
    request = original;
    request.owner.namespace = "another";
    assert_eq!(rejected(request), wrong_scope);
    request = original;
    request.owner.cluster = None;
    assert_eq!(rejected(request), wrong_scope);
    let unknown = Some(Error::Pod(ColdPodError::UnknownBinding));
    for pod_uid in [FIRST.instance, FIRST.pod, "missing"] {
        assert_eq!(
            rejected(ColdPodRequest {
                pod_uid,
                ..original
            }),
            unknown
        );
    }
    request = original;
    request.window.range = range(20, 29);
    assert_eq!(rejected(request), unknown);
    request = original;
    request.metric = "requests.*";
    assert_eq!(rejected(request), unknown);
    // The node label agrees at the first placement, conflicts at the last.
    request.metric = "pinned";
    assert_eq!(
        rejected(request),
        Some(Error::Pod(ColdPodError::Entity(
            EntityError::AmbiguousHistory
        )))
    );
    for cut in [
        ReadWatermark::new(EPOCH, TabletSeq(4)),
        ReadWatermark::new(EPOCH, TabletSeq(6)),
        ReadWatermark::new(Epoch(2), TabletSeq(5)),
    ] {
        request = original;
        request.window.watermark = cut;
        assert_eq!(
            rejected(request),
            Some(Error::Pod(ColdPodError::StaleSnapshot))
        );
    }
    assert!(store.probe.lock().gets.is_empty());
}

#[test]
fn aggregate_limits_cover_every_probe_scan_backfill_and_returned_sample() {
    let store = Store::new();
    let mut short = BUDGET;
    short.max_segments = 1;
    assert_eq!(store.read(short).unwrap_err(), Error::SegmentLimit);
    short = BUDGET;
    short.build.max_entity_bytes = 0;
    assert_eq!(
        store.read(short).unwrap_err(),
        Error::Pod(ColdPodError::Entity(EntityError::Budget))
    );
    short = BUDGET;
    short.build.index.max_index_bytes = 0;
    assert_eq!(
        store.read(short).unwrap_err(),
        Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
            ColdIndexError::BuildBudget
        )))
    );
    assert!(store.probe.lock().gets.is_empty());

    let baseline = store.read(BUDGET).unwrap();
    let first = baseline.segments[0].access;
    let second = baseline.segments[1].access;
    assert!(first.index_blocks > 0 && second.index_blocks > 0);
    let mut exact = BUDGET;
    exact.max_segments = 2;
    exact.query.max_examined_parts = first.examined_parts + second.examined_parts;
    exact.query.max_index_blocks = first.index_blocks + second.index_blocks;
    exact.window.max_parts = 3;
    exact.max_scan_bytes = 3 * exact.window.max_part_bytes;
    exact.max_backfill_parts = 3;
    exact.window.max_backfill_bytes = first.backfill_bytes + second.backfill_bytes;
    exact.max_samples = 7;
    assert_eq!(store.read(exact).unwrap().segments.len(), 2);
    // Zero remaining probes mean header-only candidates in the existing
    // index. This is still bounded by the global header and reader limits.
    short = exact;
    short.query.max_index_blocks = first.index_blocks;
    let coarse = store.read(short).unwrap();
    assert_eq!(coarse.segments[1].access.index_blocks, 0);
    assert_eq!(coarse.segments[1].access.unverified_parts, 1);
    assert_eq!(coarse.segments[1].samples, baseline.segments[1].samples);

    short = exact;
    short.query.max_examined_parts -= 1;
    assert_eq!(
        store.read(short).unwrap_err(),
        Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
            ColdIndexError::QueryBudget
        )))
    );
    short = exact;
    short.max_samples -= 1;
    assert_eq!(store.read(short).unwrap_err(), Error::SampleLimit);

    let mut parts = exact;
    parts.window.max_parts = 2;
    let mut scans = exact;
    scans.max_scan_bytes = 2 * scans.window.max_part_bytes;
    let mut gets = exact;
    gets.max_backfill_parts = 2;
    let mut bytes = exact;
    bytes.window.max_backfill_bytes -= 1;
    for budget in [parts, scans, gets, bytes] {
        store.probe.lock().gets.clear();
        assert!(matches!(
            store.read(budget),
            Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
                WindowQueryError::Contract(ContractError::InvalidArgument(_))
            ))))
        ));
        // The first grant fits. No GET is admitted for the second.
        assert_eq!(store.probe.lock().gets.len(), 2);
    }
}

#[test]
fn hidden_reader_costs_are_reserved_up_front_and_deadlines_do_not_restart() {
    let store = Store::new();
    let mut budget = BUDGET;
    budget.query.max_candidates = 2;
    assert_eq!(
        store.read(budget).unwrap_err(),
        Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
            ColdIndexError::QueryBudget
        )))
    );
    budget = BUDGET;
    budget.window.max_selected_rows = 11;
    assert!(matches!(
        store.read(budget),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        ))))
    ));
    budget = BUDGET;
    budget.deadline = store.clock.now();
    assert_eq!(store.read(budget).unwrap_err(), Error::DeadlineExceeded);
    assert!(store.probe.lock().gets.is_empty());
    // One nanosecond per successful GET. Expiration on the last object
    // invalidates both segments, including the completed first one.
    budget.deadline = store.clock.now().saturating_add_ns(3);
    assert_eq!(store.read(budget).unwrap_err(), Error::DeadlineExceeded);
    assert_eq!(store.probe.lock().gets.len(), 3);
    budget = BUDGET;
    budget.window.max_payload_bytes = 1;
    assert!(matches!(
        store.read(budget),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        ))))
    ));
    budget = BUDGET;
    budget.window.max_series_quota = 1;
    assert!(matches!(
        store.read(budget),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))))
    ));
}

#[test]
fn missing_receipt_on_a_local_hit_or_corrupt_later_object_discards_the_prefix() {
    let store = Store::new();
    let mut receipts = store.receipts.clone();
    receipts.remove(&store.part(3));
    let source = ColdWindowSource {
        local_root: store.root.path(),
        receipts: &receipts,
        ..store.source()
    };
    let mut local = BUDGET;
    local.max_backfill_parts = 0;
    let plan = store.prepare(store.request(), local).unwrap();
    assert_eq!(
        plan.read(&store.pool, source).unwrap_err(),
        Error::Pod(ColdPodError::MissingReceipt)
    );
    assert!(store.probe.lock().gets.is_empty());

    let file = store.objects.path().join(store.receipt(3).object_name());
    let mut bytes = fs::read(&file).unwrap();
    bytes[0] ^= 1;
    fs::write(file, bytes).unwrap();
    assert!(matches!(
        store.read(BUDGET),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat("invalid cold L1 object"))
        ))))
    ));
    let expected_gets = [1, 4, 3].map(|seq| store.receipt(seq).clone());
    assert_eq!(store.probe.lock().gets, expected_gets);
}

#[test]
fn a_different_pool_or_a_directory_fork_on_the_last_get_is_stale() {
    let store = Store::new();
    let twin = Store::new();
    let request = store.request();
    let plan = store.prepare(request, BUDGET).unwrap();
    assert_eq!(
        plan.read(&twin.pool, twin.source()).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    assert!(twin.probe.lock().gets.is_empty());
    let at = store.receipt(3).clone();
    store.probe.lock().change = Some((at, Change::Fork));
    assert_eq!(
        store.read(BUDGET).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    assert_eq!(store.probe.lock().gets.len(), 3);
    assert_eq!(store.request().window.watermark, request.window.watermark);
}

#[test]
fn advancing_the_cut_or_epoch_invalidates_the_entire_plan_before_backfill() {
    let store = Store::new();
    let plan = store.prepare(store.request(), BUDGET).unwrap();
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[],
        &[(SHARED, 33)],
        true,
    );
    assert_eq!(
        plan.read(&store.pool, store.source()).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    let plan = store.prepare(store.request(), BUDGET).unwrap();
    store
        .pool
        .lock()
        .promote_to_primary(TABLET, Epoch(2))
        .unwrap();
    assert_eq!(
        plan.read(&store.pool, store.source()).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    assert!(store.probe.lock().gets.is_empty());
}

#[test]
fn staging_and_l0_stay_out_and_manifest_publication_during_backfill_is_stale() {
    let store = Store::new();
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[],
        &[(SHARED, 33)],
        true,
    );
    let staged = store.read(BUDGET).unwrap();
    assert!(staged.segments[1]
        .samples
        .iter()
        .all(|p| p.timestamp_ms != 33));
    let old = store.prepare(store.request(), BUDGET).unwrap();
    let l0 = store.pool.lock().sim_step_checkpoint_l0().unwrap();
    assert_eq!(l0.len(), 1);
    assert_eq!(
        old.read(&store.pool, store.source()).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    let checkpointed = store.read(BUDGET).unwrap();
    assert_eq!(staged.segments[1].samples, checkpointed.segments[1].samples);
    let at = store.receipt(3).clone();
    store.probe.lock().change = Some((at, Change::Seal(l0[0].part_id)));
    assert_eq!(
        store.read(BUDGET).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    assert!(store.probe.lock().change.is_none());
    assert_ne!(store.pool.lock().manifest_seq(), checkpointed.manifest_seq);
    assert_eq!(
        store.request().window.watermark,
        checkpointed.request.window.watermark
    );
}

#[test]
fn storage_coverage_is_required_only_inside_each_granted_interval() {
    let outside = Store::with_pending(Some(range(20, 29)));
    let result = outside.read(BUDGET).unwrap();
    assert_eq!(result.segments.len(), 2);
    assert_eq!(
        result.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(9, 9), range(20, 29), range(40, 40)]
    );

    let inside = Store::with_pending(Some(range(33, 33)));
    assert!(matches!(
        inside.read(BUDGET),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
            ColdIndexError::Storage(ContractError::CoverageGap(_))
        ))))
    ));
    // The second grant fails despite an intact object and visible samples.
    assert_eq!(inside.probe.lock().gets.len(), 2);
}
