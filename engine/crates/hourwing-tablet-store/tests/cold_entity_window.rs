// SPDX-License-Identifier: Apache-2.0
//! Real committed definitions, sealed parts, retained originals and a separate
//! projection backed by read-after-write verified directory objects.

#[path = "cold_entity_window/metrics.rs"]
mod metrics;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeId, NodeReplicateBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SimStepEngine, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame,
    TabletRole, TabletSeq, TabletStorageEngine, TimeRange, TimedExemplar, TimedSample,
};
use hourwing_tablet_store::{
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects, PartObjects},
        tiered_read::{L1Window, L1WindowReader, WindowLimits},
    },
    l1_part_filename,
    store_pool::cold_index::{
        window::{
            entity::{ColdPodBudget, ColdPodError, ColdPodRead, ColdPodRequest},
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
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "api",
    replica_set_uid: "rs-old",
    pod_uid: "uid-old",
    node_uid: "node-old",
    pod: "api-0",
    instance: "10.0.0.1:80",
    from_ms: 10,
    until_ms: Some(20),
};
const NEW: PodPlacement<'static> = PodPlacement {
    pod_uid: "uid-new",
    replica_set_uid: "rs-new",
    node_uid: "node-new",
    from_ms: 20,
    until_ms: Some(30),
    ..OLD
};
const SHARED: SeriesId = SeriesId(1);
const SIMILAR: SeriesId = SeriesId(2);
const DIFFERENT_POD: SeriesId = SeriesId(3);
const DIFFERENT_UID: SeriesId = SeriesId(4);
const CPU0: SeriesId = SeriesId(5);
const CPU1: SeriesId = SeriesId(6);
const FOREIGN: SeriesId = SeriesId(7);
const LATER: SeriesId = SeriesId(8);
const BUILD: ColdPodBudget = ColdPodBudget {
    index: ColdIndexBudget {
        max_catalog_parts: 8,
        max_index_bytes: 1 << 16,
    },
    max_staging_rows: 16,
    max_entity_bytes: 1 << 20,
};
const QUERY: ColdQueryBudget = ColdQueryBudget {
    max_examined_parts: 16,
    max_index_blocks: 16,
    max_candidates: 8,
};
const LIMITS: WindowLimits = WindowLimits {
    max_parts: 8,
    max_part_bytes: 1 << 20,
    max_backfill_bytes: 1 << 20,
    max_selected_rows: 64,
    max_payload_bytes: 1 << 20,
    max_series_quota: 8,
};

fn open(root: &TempDir, gap: Option<TimeRange>) -> Pool {
    let mut pool = Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(0, 127).unwrap();
    let registration = if let Some(range) = gap {
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            group,
            TABLET,
            slots,
            EPOCH,
            TabletSeq::FIRST,
            Some(range),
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
    pool
}

fn definition(scope: ScopeId, id: SeriesId, origin: OriginSeq) -> SeriesDef {
    let metric = match id {
        SIMILAR => "requests_total",
        CPU0 | CPU1 => "cpu",
        LATER => "later",
        _ => "requests",
    };
    let pod = if id == DIFFERENT_POD {
        "shadow"
    } else {
        OLD.pod
    };
    let mut pairs = vec![
        ("__name__", metric),
        ("cluster", "east"),
        ("namespace", OWNER.namespace),
        ("pod", pod),
        ("instance", OLD.instance),
    ];
    match id {
        DIFFERENT_UID => pairs.push(("pod_uid", "uid-shadow")),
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
                    (series_id.0 * 1000 + seq.0 * 100) as f64 + timestamp_ms as f64,
                ),
                origin,
            })
            .collect(),
        exemplars: if defs.contains(&SHARED) {
            vec![TimedExemplar {
                series_id: SHARED,
                timestamp_ms: 13,
                value: 1.0,
                labels: vec![CanonicalLabel::new("trace_id", "excluded").unwrap()],
                origin,
            }]
        } else {
            vec![]
        },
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

enum DuringGet {
    ForkDirectory,
    SealL0(u64),
}

struct Observed {
    objects: DirectoryObjects,
    pool: Weak<Mutex<Pool>>,
    gets: Arc<Mutex<Vec<ArchivedPart>>>,
    during_get: Arc<Mutex<Option<DuringGet>>>,
}

impl PartObjects for Observed {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("read attempted to publish")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let pool = self.pool.upgrade().unwrap();
        let mut guard = pool.try_lock().expect("pool lock held during GET");
        match self.during_get.lock().take() {
            Some(DuringGet::ForkDirectory) => {
                append(&mut guard, OWNER.scope, &[LATER], &[(LATER, 11)], false);
            }
            Some(DuringGet::SealL0(id)) => {
                guard.sim_step_compact_l0_to_l1(id).unwrap();
            }
            None => {}
        }
        drop(guard);
        self.gets.lock().push(part.clone());
        self.objects.get(part, dst)
    }
}

struct Store {
    pool: Arc<Mutex<Pool>>,
    root: TempDir,
    projection: TempDir,
    objects: TempDir,
    tier: ColdTier<Observed>,
    gets: Arc<Mutex<Vec<ArchivedPart>>>,
    during_get: Arc<Mutex<Option<DuringGet>>>,
    receipts: BTreeMap<u64, ArchivedPart>,
    history: EntityHistory,
}

impl Store {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let mut pool = open(&root, None);
        append(
            &mut pool,
            OWNER.scope,
            &[SHARED, SIMILAR, DIFFERENT_POD, DIFFERENT_UID, CPU0, CPU1],
            &[
                (SHARED, 9),
                (SHARED, 10),
                (SHARED, 19),
                (SHARED, 20),
                (SHARED, 29),
                (SHARED, 30),
                (SIMILAR, 11),
                (DIFFERENT_POD, 12),
                (DIFFERENT_UID, 15),
                (CPU0, 16),
                (CPU1, 16),
            ],
            true,
        );
        seal(&mut pool);
        // The late insert and overwrite belong to OLD despite arriving
        // after the shared series has already produced NEW's samples.
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 14), (SHARED, 19)],
            true,
        );
        seal(&mut pool);
        append(&mut pool, OWNER.scope, &[], &[(SHARED, 27)], true);
        seal(&mut pool);
        append(&mut pool, OTHER, &[FOREIGN], &[(FOREIGN, 17)], true);
        seal(&mut pool);
        Self::archive(root, pool)
    }

    fn archive(root: TempDir, pool: Pool) -> Self {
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
        let pool = Arc::new(Mutex::new(pool));
        let gets = Arc::new(Mutex::new(Vec::new()));
        let during_get = Arc::new(Mutex::new(None));
        let reader = Observed {
            objects: dir,
            pool: Arc::downgrade(&pool),
            gets: gets.clone(),
            during_get: during_get.clone(),
        };
        Self {
            pool,
            root,
            projection: tempdir().unwrap(),
            objects,
            tier: ColdTier::start(reader, LIMITS.max_part_bytes, 0).unwrap(),
            gets,
            during_get,
            receipts,
            history: EntityHistory::build(OWNER, &[NEW, OLD], BUILD.max_entity_bytes).unwrap(),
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
                watermark: ReadWatermark::new(EPOCH, seq),
                range: TimeRange::inclusive(9, 30).unwrap(),
            },
        }
    }

    fn source(&self) -> ColdWindowSource<'_, Observed> {
        ColdWindowSource {
            local_root: self.projection.path(),
            receipts: &self.receipts,
            tier: &self.tier,
        }
    }

    fn prepare(&self, request: ColdPodRequest<'static>) -> Result<ColdPodRead<'_>, ColdPodError> {
        ColdPodRead::prepare(&self.pool, &self.history, request, BUILD)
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

    fn remove_object(&self, seq: u64) {
        let receipt = &self.receipts[&self.part(seq)];
        fs::remove_file(self.objects.path().join(receipt.object_name())).unwrap();
    }
}

#[test]
fn uid_windows_match_local_committed_reads_and_full_l1_point_for_point() {
    let store = Store::new();
    let catalog = store.pool.lock().l1_parts(TABLET).unwrap();
    assert_eq!(store.pool.lock().maintenance_backlog().0, 0);
    assert!(store.pool.lock().l0_parts(TABLET).unwrap().is_empty());
    for (path, expected) in [(OLD, [10, 14, 19]), (NEW, [20, 27, 29])] {
        let request = store.request(path.pod_uid);
        let window = request.window;
        let range = TimeRange::half_open(path.from_ms, path.until_ms.unwrap()).unwrap();
        // Ordinary local reader, full catalog, independent half-open filter.
        let mut local =
            L1WindowReader::new(store.root.path(), &store.tier, &catalog, window, LIMITS)
                .unwrap()
                .query_window(window)
                .unwrap();
        let mut points = local.samples.series_samples.remove(&SHARED).unwrap();
        points.retain(|p| (path.from_ms..path.until_ms.unwrap()).contains(&p.timestamp_ms));
        assert_eq!(
            points.iter().map(|p| p.timestamp_ms).collect::<Vec<_>>(),
            expected
        );
        if path == OLD {
            assert_eq!(points[2].origin.tablet_seq, 2);
            assert_eq!(points[2].value, SampleValue::Float(1219.0));
        }

        let view = store
            .pool
            .lock()
            .open_selected_read_view(TABLET, OWNER.scope, window.watermark, &[window.range])
            .unwrap();
        let query = EntityQuery {
            entity: Entity::Pod(path.pod_uid),
            metric: request.metric,
            labels: &[],
            max_bytes: BUILD.max_entity_bytes,
        };
        let mut confirmed = Vec::new();
        view.visit_entity_series(&store.history, query, |found, def, row| {
            assert_eq!(found, path);
            assert_eq!(def.series_id, SHARED);
            confirmed.push(row);
            Ok(())
        })
        .unwrap();
        assert_eq!(confirmed, points);

        let read = store.prepare(request).unwrap();
        let original = ColdWindowSource {
            local_root: store.root.path(),
            ..store.source()
        };
        let hot = read.read(&store.pool, original, QUERY, LIMITS).unwrap();
        let cold = read
            .read(&store.pool, store.source(), QUERY, LIMITS)
            .unwrap();
        assert_eq!(hot.samples, points);
        assert_eq!(cold.samples, points);
        assert_eq!(cold.placement, path);
        assert_eq!(cold.series_id, SHARED);
        assert_eq!(cold.covered_l1, range);
        assert_eq!(cold.request.window.range, window.range);
        assert_eq!(
            cold.unconfirmed_ranges(),
            [
                Some(TimeRange::inclusive(9, range.min_ts - 1).unwrap()),
                Some(TimeRange::inclusive(range.max_ts + 1, 30).unwrap()),
            ]
        );
        assert_eq!(hot.access.local_parts, 2);
        assert_eq!(cold.access.archived_parts, 2);
        assert_eq!(cold.access.archive_bindings, 2);
    }
}

#[test]
fn new_primary_rejects_the_prior_epoch_and_never_fills_from_a_different_pod() {
    let store = Store::new();
    let mut request = store.request(OLD.pod_uid);
    let old = store.prepare(request).unwrap();
    let seq = store
        .pool
        .lock()
        .promote_to_primary(TABLET, Epoch(2))
        .unwrap();
    assert_eq!(
        old.read(&store.pool, store.source(), QUERY, LIMITS)
            .unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    request.window.watermark = ReadWatermark::new(Epoch(2), seq);
    // A different Pod using the same address has a point at 12.
    request.window.range = TimeRange::inclusive(12, 12).unwrap();
    let plan = store.prepare(request).unwrap();
    let empty = plan
        .read(&store.pool, store.source(), QUERY, LIMITS)
        .unwrap();
    assert!(empty.samples.is_empty());
    assert_eq!(empty.unconfirmed_ranges(), [None, None]);
    request.window.range = TimeRange::inclusive(19, 20).unwrap();
    let plan = store.prepare(request).unwrap();
    let last = plan
        .read(&store.pool, store.source(), QUERY, LIMITS)
        .unwrap();
    assert_eq!(last.samples.len(), 1);
    assert_eq!(last.samples[0].timestamp_ms, 19);
    assert_eq!(
        last.unconfirmed_ranges(),
        [None, Some(TimeRange::inclusive(20, 20).unwrap())]
    );
}

#[test]
fn exact_metric_and_uid_do_not_expand_across_aliases_or_gaps() {
    let store = Store::new();
    let mut request = store.request(OLD.pod_uid);
    request.metric = "requests_total";
    let read = store.prepare(request).unwrap();
    let result = read
        .read(&store.pool, store.source(), QUERY, LIMITS)
        .unwrap();
    assert_eq!(result.series_id, SIMILAR);
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].timestamp_ms, 11);
    store.gets.lock().clear();

    request.metric = "cpu";
    assert_eq!(
        store.prepare(request).unwrap_err(),
        ColdPodError::MultipleSeries
    );
    request.metric = "requests.*";
    assert_eq!(
        store.prepare(request).unwrap_err(),
        ColdPodError::UnknownBinding
    );
    for alias in [OLD.instance, OLD.pod, "absent"] {
        assert_eq!(
            store.prepare(store.request(alias)).unwrap_err(),
            ColdPodError::UnknownBinding
        );
    }
    request = store.request(OLD.pod_uid);
    request.window.range = TimeRange::inclusive(20, 20).unwrap();
    assert_eq!(
        store.prepare(request).unwrap_err(),
        ColdPodError::UnknownBinding
    );

    // Two separated placements of the same UID must not be widened to
    // include a different Pod's samples or silently truncated to one path.
    let again = PodPlacement {
        from_ms: 31,
        until_ms: None,
        ..OLD
    };
    let history = EntityHistory::build(OWNER, &[OLD, NEW, again], BUILD.max_entity_bytes).unwrap();
    request.window.range = TimeRange::inclusive(10, 32).unwrap();
    assert_eq!(
        ColdPodRead::prepare(&store.pool, &history, request, BUILD).unwrap_err(),
        ColdPodError::MultipleIntervals
    );
    assert!(store.gets.lock().is_empty());
}

#[test]
fn no_object_or_unbound_projection_can_supply_a_partial_answer() {
    let store = Store::new();
    let old = store.prepare(store.request(OLD.pod_uid)).unwrap();
    let new = store.prepare(store.request(NEW.pod_uid)).unwrap();
    // NEW's separate part is outside the actual OLD ownership grant.
    store.remove_object(3);
    assert_eq!(
        old.read(&store.pool, store.source(), QUERY, LIMITS)
            .unwrap()
            .samples
            .len(),
        3
    );
    assert!(new
        .read(&store.pool, store.source(), QUERY, LIMITS)
        .is_err());
    store.remove_object(2);
    assert!(old
        .read(&store.pool, store.source(), QUERY, LIMITS)
        .is_err());

    store.gets.lock().clear();
    let part = store.part(1);
    let name = l1_part_filename(part);
    let path = store.root.path().join(&name);
    fs::copy(&path, store.projection.path().join(name)).unwrap();
    let mut receipts = store.receipts.clone();
    receipts.remove(&part);
    let unbound = ColdWindowSource {
        receipts: &receipts,
        ..store.source()
    };
    assert!(matches!(
        old.read(&store.pool, unbound, QUERY, LIMITS),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        )))
    ));
    let local = ColdWindowSource {
        local_root: store.root.path(),
        receipts: &receipts,
        ..store.source()
    };
    assert_eq!(
        old.read(&store.pool, local, QUERY, LIMITS).unwrap_err(),
        ColdPodError::MissingReceipt
    );
    receipts.insert(part, store.receipts[&store.part(2)].clone());
    let wrong = ColdWindowSource {
        receipts: &receipts,
        ..store.source()
    };
    assert!(matches!(
        old.read(&store.pool, wrong, QUERY, LIMITS),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        )))
    ));
    fs::remove_file(path).unwrap();
    assert!(matches!(
        old.read(&store.pool, store.source(), QUERY, LIMITS),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::StorageIo(_))
        )))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn wrong_owner_cut_or_equal_numbered_directory_fails_before_io() {
    let store = Store::new();
    let original = store.request(OLD.pod_uid);
    let mismatch = ColdPodError::Entity(EntityError::ScopeMismatch);
    let mut request = original;
    request.window.scope_id = OTHER;
    assert_eq!(store.prepare(request).unwrap_err(), mismatch);
    request.owner.scope = OTHER;
    assert_eq!(store.prepare(request).unwrap_err(), mismatch);
    request = original;
    request.owner.cluster = Some("west");
    assert_eq!(store.prepare(request).unwrap_err(), mismatch);
    for cut in [
        ReadWatermark::new(EPOCH, TabletSeq(3)),
        ReadWatermark::new(EPOCH, TabletSeq(5)),
        ReadWatermark::new(Epoch(2), TabletSeq(4)),
    ] {
        request = original;
        request.window.watermark = cut;
        assert_eq!(
            store.prepare(request).unwrap_err(),
            ColdPodError::StaleSnapshot
        );
    }
    let plan = store.prepare(original).unwrap();
    let twin = Store::new();
    assert_eq!(
        store.pool.lock().l1_parts(TABLET).unwrap(),
        twin.pool.lock().l1_parts(TABLET).unwrap()
    );
    assert_eq!(
        plan.read(&twin.pool, twin.source(), QUERY, LIMITS)
            .unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    // A new uncommitted definition forks only the directory. The sealed
    // catalog and the committed watermark remain unchanged.
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[LATER],
        &[(LATER, 11)],
        false,
    );
    assert_eq!(
        store.request(OLD.pod_uid).window.watermark,
        original.window.watermark
    );
    assert_eq!(
        plan.read(&store.pool, store.source(), QUERY, LIMITS)
            .unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    request = original;
    request.metric = "later";
    assert_eq!(
        store.prepare(request).unwrap_err(),
        ColdPodError::UnknownBinding
    );
    assert!(store.gets.lock().is_empty() && twin.gets.lock().is_empty());
}

#[test]
fn a_directory_fork_while_get_is_in_flight_discards_the_result() {
    let store = Store::new();
    let read = store.prepare(store.request(OLD.pod_uid)).unwrap();
    *store.during_get.lock() = Some(DuringGet::ForkDirectory);
    assert_eq!(
        read.read(&store.pool, store.source(), QUERY, LIMITS)
            .unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    assert!(!store.gets.lock().is_empty());
}

#[test]
fn staging_and_l0_are_excluded_and_newly_sealed_catalogs_require_a_rebuild() {
    let store = Store::new();
    let previous = store.prepare(store.request(OLD.pod_uid)).unwrap();
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[],
        &[(SHARED, 18)],
        true,
    );
    assert_eq!(
        previous
            .read(&store.pool, store.source(), QUERY, LIMITS)
            .unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    let request = store.request(OLD.pod_uid);
    let short = ColdPodBudget {
        max_staging_rows: 0,
        ..BUILD
    };
    assert_eq!(
        ColdPodRead::prepare(&store.pool, &store.history, request, short).unwrap_err(),
        ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::BuildBudget))
    );
    let staging = store.prepare(request).unwrap();
    let read = |plan: &ColdPodRead<'_>| {
        plan.read(&store.pool, store.source(), QUERY, LIMITS)
            .map(|r| r.samples)
    };
    let points = read(&staging).unwrap();
    assert_eq!(points.len(), 3);
    assert!(points.iter().all(|p| p.timestamp_ms != 18));
    let l0 = store.pool.lock().sim_step_checkpoint_l0().unwrap();
    let pinned = store.prepare(request).unwrap();
    assert_eq!(read(&pinned).unwrap(), points);
    *store.during_get.lock() = Some(DuringGet::SealL0(l0[0].part_id));
    assert_eq!(read(&pinned).unwrap_err(), ColdPodError::StaleSnapshot);
    store.gets.lock().clear();
    assert_eq!(
        read(&pinned).unwrap_err(),
        ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::StaleIndex))
    );
    assert!(store.gets.lock().is_empty());
}

#[test]
fn pending_ownership_window_is_not_an_empty_success() {
    let root = tempdir().unwrap();
    let gap = TimeRange::half_open(10, 20).unwrap();
    let mut pool = open(&root, Some(gap));
    append(&mut pool, OWNER.scope, &[SHARED], &[(SHARED, 29)], true);
    seal(&mut pool);
    let store = Store::archive(root, pool);
    let plan = store.prepare(store.request(OLD.pod_uid)).unwrap();
    assert!(matches!(
        plan.read(&store.pool, store.source(), QUERY, LIMITS),
        Err(ColdPodError::Cold(ColdWindowError::Index(
            ColdIndexError::Storage(ContractError::CoverageGap(_))
        )))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn budgets_fail_closed_at_selection_planning_and_decode() {
    let store = Store::new();
    let request = store.request(OLD.pod_uid);
    let build = |budget| ColdPodRead::prepare(&store.pool, &store.history, request, budget);
    let mut short = BUILD;
    short.max_entity_bytes = 0;
    assert_eq!(
        build(short).unwrap_err(),
        ColdPodError::Entity(EntityError::Budget)
    );
    short = BUILD;
    short.index.max_index_bytes = 0;
    assert_eq!(
        build(short).unwrap_err(),
        ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::BuildBudget))
    );
    let plan = build(BUILD).unwrap();
    let read = |budget, limits| plan.read(&store.pool, store.source(), budget, limits);
    let few = ColdQueryBudget {
        max_candidates: 1,
        ..QUERY
    };
    assert_eq!(
        read(few, LIMITS).unwrap_err(),
        ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::QueryBudget))
    );
    for limits in [
        WindowLimits {
            max_selected_rows: 1,
            ..LIMITS
        },
        WindowLimits {
            max_backfill_bytes: 0,
            ..LIMITS
        },
        WindowLimits {
            max_parts: 1,
            ..LIMITS
        },
    ] {
        assert!(matches!(
            read(QUERY, limits),
            Err(ColdPodError::Cold(ColdWindowError::Read(
                WindowQueryError::Contract(ContractError::InvalidArgument(_))
            )))
        ));
    }
    assert!(store.gets.lock().is_empty());
    let small = WindowLimits {
        max_payload_bytes: 0,
        ..LIMITS
    };
    assert!(matches!(
        read(QUERY, small),
        Err(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::InvalidArgument(_))
        )))
    ));
    assert!(!store.gets.lock().is_empty());
}
