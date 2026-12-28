// SPDX-License-Identifier: Apache-2.0
//! Real committed pins, including intentionally stale and unavailable indexes.
use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityBitmap, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, LabelTerm, NodeWriteBatch, OriginSeq, ReadWatermark,
    ReplicaSeriesDirectory, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole,
    TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange, TimedSample, ValueSelector,
};
use hourwing_tablet_store::store_pool::SelectedReadView;
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::mem::size_of;
use std::sync::Arc;

#[path = "entity_bitmap/paging.rs"]
mod paging;

const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const BUDGET: usize = 1 << 20;
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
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
const NEXT: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-2",
    pod_uid: "uid-2",
    node_uid: "node-2",
    pod: "api-1",
    instance: "10.0.0.2:80",
    from_ms: 20,
    until_ms: Some(30),
    ..OLD
};
const API: Entity<&str> = Entity::Deployment("api");
const WINDOW: TimeRange = TimeRange {
    min_ts: 9,
    max_ts: 30,
};
type Pool = PersistentTabletPool<CrashFs, SimClock>;
type Labels<'a> = Vec<(&'a str, &'a str)>;
type Point<'a> = (PodPlacement<'a>, TimedSample);

fn pool(label_cache_bytes: Option<usize>) -> Pool {
    let mut pool = Pool::open(
        CrashFs::new(),
        "/bitmap",
        Arc::new(SimClock::new(1)),
        TabletPoolConfig {
            label_cache_bytes,
            ..Default::default()
        },
    )
    .unwrap();
    let slots = SlotRange::new(0, 127).unwrap();
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))
    .unwrap();
    pool
}

fn labels(p: PodPlacement<'_>) -> Labels<'_> {
    let mut labels = vec![
        ("__name__", "requests"),
        ("instance", p.instance),
        ("namespace", p.owner.namespace),
        ("pod", p.pod),
        ("status", "200"),
    ];
    if let Some(cluster) = p.owner.cluster {
        labels.push(("cluster", cluster));
    }
    labels
}

fn canonical(labels: Labels<'_>) -> Vec<CanonicalLabel> {
    let mut labels: Vec<_> = labels
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    labels.sort_unstable();
    labels
}

fn write(
    pool: &mut Pool,
    scope: ScopeId,
    series: Vec<(u16, Labels<'_>)>,
    commit: bool,
) -> Vec<SeriesId> {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let mut defs = Vec::new();
    let mut samples = Vec::new();
    let mut ids = Vec::new();
    for (slot, pairs) in series {
        let (def, fresh) = pool
            .allocate_series(
                TABLET,
                scope,
                SlotId(slot),
                canonical(pairs),
                OriginSeq::ZERO,
            )
            .unwrap();
        assert!(fresh);
        let id = def.series_id;
        ids.push(id);
        defs.push(def);
        for ts in [9, 10, 19, 20, 21, 22, 23, 29, 30] {
            samples.push((id, ts, SampleValue::Float(ts as f64)));
        }
        // A later occurrence wins at the last millisecond of OLD.
        samples.push((id, 19, SampleValue::Float(-19.0)));
    }
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples,
            exemplars: vec![],
        }],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
    if commit {
        pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq))
            .unwrap();
    }
    ids
}

fn pin(pool: &Pool, scope: ScopeId, seq: u64, window: TimeRange) -> SelectedReadView<CrashFs> {
    pool.open_selected_read_view(
        TABLET,
        scope,
        ReadWatermark::new(EPOCH, TabletSeq(seq)),
        &[window],
    )
    .unwrap()
}

fn current(pool: &Pool) -> SelectedReadView<CrashFs> {
    pin(pool, OWNER.scope, u64::MAX, WINDOW)
}

fn query(entity: Entity<&str>) -> EntityQuery<'_> {
    EntityQuery {
        entity,
        metric: "requests",
        labels: &[("status", "200")],
        max_bytes: BUDGET,
    }
}

fn read<'a>(
    view: SelectedReadView<CrashFs>,
    bitmap: &EntityBitmap<'a>,
    query: EntityQuery<'_>,
) -> Result<Vec<Point<'a>>, EntityError> {
    let mut rows = Vec::new();
    view.visit_entity_bitmap(bitmap, query, |path, def, row| {
        assert_eq!(def.scope_id, path.owner.scope);
        assert_eq!(def.series_id, row.series_id);
        rows.push((path, row));
        Ok(())
    })?;
    Ok(rows)
}

// The ordinary read uses only IDs assigned by the primary and explicit
// half-open ownership intervals. Compare complete samples, including origins.
fn compare<'a>(
    pool: &Pool,
    history: &'a EntityHistory,
    bitmap: &EntityBitmap<'a>,
    filter: EntityQuery<'_>,
    expected: &[(SeriesId, PodPlacement<'a>)],
) {
    let (fence, _, directory, _) = pool.primary_resolve_snapshot(TABLET).unwrap();
    let cut = ReadWatermark::new(EPOCH, fence.committed_seq);
    paging::assert_pages(bitmap, &directory, cut, WINDOW, filter);
    let mut ordinary = Vec::new();
    current(pool)
        .visit_series(
            &[WINDOW],
            |_, windows| windows.push(WINDOW),
            |e| e,
            |def, rows| {
                for row in rows {
                    let ts = row.timestamp_ms;
                    if let Some((_, path)) = expected.iter().find(|(id, p)| {
                        *id == def.series_id
                            && ts >= p.from_ms
                            && p.until_ms.is_none_or(|end| ts < end)
                    }) {
                        ordinary.push((*path, row));
                    }
                }
                Ok(())
            },
        )
        .unwrap();
    let mut prior = Vec::new();
    current(pool)
        .visit_entity_series(history, filter, |path, _, row| {
            prior.push((path, row));
            Ok(())
        })
        .unwrap();
    let actual = read(current(pool), bitmap, filter).unwrap();
    assert!(!ordinary.is_empty());
    assert_eq!(actual, ordinary);
    assert_eq!(actual, prior);
}

#[test]
fn one_bitmap_serves_distinct_metrics_and_label_sets_across_committed_tiers() {
    let mut pool = pool(None);
    let mut error = labels(OLD);
    error[4] = ("status", "500");
    let mut other_metric = labels(NEXT);
    other_metric[0] = ("__name__", "queue_depth");
    let mut conflicting_uid = labels(OLD);
    conflicting_uid.extend([("uid", OLD.pod_uid), ("pod_uid", NEXT.pod_uid)]);
    let west = EntityScope {
        cluster: Some("west"),
        ..OWNER
    };
    let test = EntityScope {
        namespace: "test",
        ..OWNER
    };
    let unlabelled = EntityScope {
        cluster: None,
        ..OWNER
    };
    let ids = write(
        &mut pool,
        OWNER.scope,
        vec![
            (1, labels(OLD)),
            (126, labels(NEXT)),
            (1, error),
            (126, other_metric),
            (1, conflicting_uid),
            (1, labels(PodPlacement { owner: west, ..OLD })),
            (1, labels(PodPlacement { owner: test, ..OLD })),
            (
                1,
                labels(PodPlacement {
                    owner: unlabelled,
                    ..OLD
                }),
            ),
            (
                1,
                labels(PodPlacement {
                    instance: NEXT.instance,
                    ..OLD
                }),
            ),
        ],
        true,
    );
    let foreign = write(&mut pool, ScopeId(3), vec![(1, labels(OLD))], true)[0];
    assert_eq!(ids[0].local(), ids[1].local());
    assert_ne!(ids[0], ids[1]);
    let history = EntityHistory::build(OWNER, &[NEXT, OLD], BUDGET).unwrap();
    let check = |pool: &Pool| {
        let bitmap = current(pool).entity_bitmap(&history, API, BUDGET).unwrap();
        assert_eq!(
            bitmap.ids().collect::<Vec<_>>(),
            [ids[0], ids[2], ids[1], ids[3]]
        );
        assert!(!bitmap.contains(foreign));
        assert!(!bitmap.contains(SeriesId(ids[0].local())));
        for &id in &ids[4..] {
            assert!(!bitmap.contains(id));
        }
        compare(
            pool,
            &history,
            &bitmap,
            query(API),
            &[(ids[0], OLD), (ids[1], NEXT)],
        );
        let failed = EntityQuery {
            labels: &[("status", "500")],
            ..query(API)
        };
        compare(pool, &history, &bitmap, failed, &[(ids[2], OLD)]);
        let depth = EntityQuery {
            metric: "queue_depth",
            ..query(API)
        };
        compare(pool, &history, &bitmap, depth, &[(ids[3], NEXT)]);
    };
    check(&pool);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    check(&pool);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    check(&pool);
    for (owner, id) in [(west, ids[5]), (test, ids[6]), (unlabelled, ids[7])] {
        let path = PodPlacement { owner, ..OLD };
        let history = EntityHistory::build(owner, &[path], BUDGET).unwrap();
        let bitmap = current(&pool).entity_bitmap(&history, API, BUDGET).unwrap();
        compare(&pool, &history, &bitmap, query(API), &[(id, path)]);
    }
}

#[test]
fn reused_aliases_keep_disjoint_segments_and_exact_uid_boundaries() {
    let replacement = PodPlacement {
        pod_uid: "uid-3",
        replica_set_uid: "rs-3",
        node_uid: "node-3",
        from_ms: 20,
        until_ms: Some(22),
        ..OLD
    };
    let other = PodPlacement {
        deployment_uid: "other",
        instance: OLD.instance,
        from_ms: 23,
        until_ms: None,
        ..NEXT
    };
    let history = EntityHistory::build(OWNER, &[other, OLD, replacement], BUDGET).unwrap();
    let mut endpoint = labels(OLD);
    endpoint.retain(|(key, _)| *key != "pod");
    let mut with_uid = labels(OLD);
    with_uid.push(("uid", OLD.pod_uid));
    let mut pod_only = labels(OLD);
    pod_only.retain(|(key, _)| *key != "instance");
    let mut pool = pool(None);
    let ids = write(
        &mut pool,
        OWNER.scope,
        vec![
            (1, labels(OLD)),
            (1, endpoint),
            (1, with_uid),
            (1, labels(other)),
            (1, pod_only),
        ],
        true,
    );
    let addr = Entity::Instance(OLD.instance);
    let bitmap = current(&pool)
        .entity_bitmap(&history, addr, BUDGET)
        .unwrap();
    compare(
        &pool,
        &history,
        &bitmap,
        query(addr),
        &[
            (ids[0], OLD),
            (ids[0], replacement),
            (ids[1], OLD),
            (ids[1], replacement),
            (ids[1], other),
            (ids[2], OLD),
            (ids[3], other),
        ],
    );
    assert!(!bitmap.contains(ids[4]));
    let clipped = TimeRange::inclusive(19, 23).unwrap();
    let view = pin(&pool, OWNER.scope, 1, clipped);
    let index = view.entity_bitmap(&history, addr, BUDGET).unwrap();
    assert_eq!(
        index.windows(ids[1]).collect::<Vec<_>>(),
        [
            TimeRange::inclusive(19, 19).unwrap(),
            TimeRange::inclusive(20, 21).unwrap(),
            TimeRange::inclusive(23, 23).unwrap(),
        ]
    );
    for (ts, path) in [
        (18, None),
        (19, Some(OLD)),
        (20, Some(replacement)),
        (22, None),
        (23, Some(other)),
        (24, None),
    ] {
        assert_eq!(index.placement_at(ids[1], ts), path);
    }
    let directory = pool.primary_resolve_snapshot(TABLET).unwrap().2;
    let cut = ReadWatermark::new(EPOCH, TabletSeq::FIRST);
    paging::assert_pages(&index, &directory, cut, clipped, query(addr));
    let points = read(view, &index, query(addr)).unwrap();
    assert!(points.iter().all(|(_, row)| row.timestamp_ms != 22));
    assert!(points
        .iter()
        .any(|(p, row)| *p == OLD && row.value == SampleValue::Float(-19.0)));
    for key in [API, Entity::PodName(OLD.pod)] {
        let bitmap = current(&pool).entity_bitmap(&history, key, BUDGET).unwrap();
        compare(
            &pool,
            &history,
            &bitmap,
            query(key),
            &[
                (ids[0], OLD),
                (ids[0], replacement),
                (ids[2], OLD),
                (ids[4], OLD),
                (ids[4], replacement),
            ],
        );
    }
    for key in [
        Entity::Pod(replacement.pod_uid),
        Entity::ReplicaSet(replacement.replica_set_uid),
        Entity::Node(replacement.node_uid),
    ] {
        let bitmap = current(&pool).entity_bitmap(&history, key, BUDGET).unwrap();
        compare(
            &pool,
            &history,
            &bitmap,
            query(key),
            &[(ids[0], replacement), (ids[4], replacement)],
        );
    }
    let conflict = PodPlacement {
        from_ms: 19,
        ..replacement
    };
    assert!(matches!(
        EntityHistory::build(OWNER, &[OLD, conflict], BUDGET),
        Err(EntityError::AmbiguousHistory)
    ));
}

fn rejects(
    view: SelectedReadView<CrashFs>,
    bitmap: &EntityBitmap<'_>,
    filter: EntityQuery<'_>,
    error: EntityError,
) {
    let result = view.visit_entity_bitmap(bitmap, filter, |_, _, _| panic!("emitted a prefix"));
    assert_eq!(result, Err(error));
}

#[test]
fn stale_pins_and_cross_scope_reuse_fail_before_reading() {
    let history = EntityHistory::build(OWNER, &[NEXT, OLD], BUDGET).unwrap();
    let mut first = pool(None);
    let old = write(&mut first, OWNER.scope, vec![(1, labels(OLD))], true)[0];
    let original = current(&first);
    let bitmap = original.entity_bitmap(&history, API, BUDGET).unwrap();
    // The ownership interval covers 11, but the committed series has no
    // sample there. A candidate bit alone must never synthesize a point.
    let quiet = pin(
        &first,
        OWNER.scope,
        1,
        TimeRange::inclusive(11, 11).unwrap(),
    );
    let quiet_bitmap = quiet.entity_bitmap(&history, API, BUDGET).unwrap();
    assert!(quiet_bitmap.contains(old));
    assert!(read(quiet, &quiet_bitmap, query(API)).unwrap().is_empty());
    let foreign = pin(&first, ScopeId(3), 1, WINDOW);
    assert!(matches!(
        foreign.entity_bitmap(&history, API, BUDGET),
        Err(EntityError::ScopeMismatch)
    ));
    rejects(foreign, &bitmap, query(API), EntityError::ScopeMismatch);
    for bad in [
        query(Entity::Pod(OLD.pod_uid)),
        EntityQuery {
            metric: "",
            ..query(API)
        },
        EntityQuery {
            labels: &[("status", "")],
            ..query(API)
        },
    ] {
        rejects(current(&first), &bitmap, bad, EntityError::InvalidInput);
    }
    let instant = TimeRange::inclusive(19, 19).unwrap();
    rejects(
        pin(&first, OWNER.scope, 1, instant),
        &bitmap,
        query(API),
        EntityError::InvalidInput,
    );
    for windows in [&[][..], &[WINDOW, instant][..]] {
        let view = first
            .open_selected_read_view(
                TABLET,
                OWNER.scope,
                ReadWatermark::new(EPOCH, TabletSeq::FIRST),
                windows,
            )
            .unwrap();
        assert!(matches!(
            view.entity_bitmap(&history, API, BUDGET),
            Err(EntityError::InvalidInput)
        ));
        rejects(view, &bitmap, query(API), EntityError::InvalidInput);
    }
    let changed_epoch = first
        .open_selected_read_view(
            TABLET,
            OWNER.scope,
            ReadWatermark::new(Epoch(2), TabletSeq::FIRST),
            &[WINDOW],
        )
        .unwrap();
    rejects(
        changed_epoch,
        &bitmap,
        query(API),
        EntityError::InvalidInput,
    );

    // Same IDs, labels, watermark and time range in an independent pool.
    let mut second = pool(None);
    assert_eq!(
        write(&mut second, OWNER.scope, vec![(1, labels(OLD))], true)[0],
        old
    );
    rejects(
        current(&second),
        &bitmap,
        query(API),
        EntityError::InvalidInput,
    );

    // The new definition is durable but uncommitted. The effective cut is
    // still 1 despite requesting u64::MAX, and the directory has forked.
    let next = write(&mut first, OWNER.scope, vec![(1, labels(NEXT))], false)[0];
    rejects(
        current(&first),
        &bitmap,
        query(API),
        EntityError::InvalidInput,
    );
    let before = current(&first);
    let at_one = before.entity_bitmap(&history, API, BUDGET).unwrap();
    assert_eq!(at_one.ids().collect::<Vec<_>>(), [old]);
    assert!(!at_one.contains(next));
    let expected = read(original, &bitmap, query(API)).unwrap();
    assert!(!expected.is_empty());
    assert_eq!(
        read(pin(&first, OWNER.scope, 1, WINDOW), &at_one, query(API)).unwrap(),
        expected
    );
    first
        .advance_committed_seq(TABLET, EPOCH, TabletSeq(2))
        .unwrap();
    rejects(
        current(&first),
        &at_one,
        query(API),
        EntityError::InvalidInput,
    );
    assert_eq!(read(before, &at_one, query(API)).unwrap(), expected);
    let fresh = current(&first)
        .entity_bitmap(&history, API, BUDGET)
        .unwrap();
    compare(
        &first,
        &history,
        &fresh,
        query(API),
        &[(old, OLD), (next, NEXT)],
    );
}

#[test]
fn transient_and_retained_budgets_include_every_same_id_window() {
    let mut pool = pool(None);
    let id = write(&mut pool, OWNER.scope, vec![(1, labels(OLD))], true)[0];
    let window = TimeRange::inclusive(0, 299).unwrap();
    let view = || pin(&pool, OWNER.scope, 1, window);
    let records: Vec<_> = (0..300)
        .map(|ts| PodPlacement {
            from_ms: ts,
            until_ms: Some(ts + 1),
            ..OLD
        })
        .collect();
    let history = EntityHistory::build(OWNER, &records, BUDGET).unwrap();
    for allowance in [0, 4096] {
        assert!(matches!(
            view().entity_bitmap(&history, API, allowance),
            Err(EntityError::Budget)
        ));
    }
    let bitmap = view().entity_bitmap(&history, API, BUDGET).unwrap();
    assert_eq!(bitmap.ids().collect::<Vec<_>>(), [id]);
    assert_eq!(bitmap.max_windows(), records.len());
    assert_eq!(bitmap.windows(id).count(), records.len());
    assert_eq!(
        bitmap.read_bytes(),
        bitmap.retained_bytes() + size_of::<SeriesId>() + records.len() * size_of::<TimeRange>()
    );
    let mut filter = query(API);
    filter.max_bytes = bitmap.read_bytes() - 1;
    rejects(view(), &bitmap, filter, EntityError::Budget);
    filter.max_bytes += 1;
    let points = read(view(), &bitmap, filter).unwrap();
    assert_eq!(points.len(), 9);
    for (path, row) in points {
        assert_eq!(path.from_ms, row.timestamp_ms);
        assert_eq!(path.until_ms, Some(row.timestamp_ms + 1));
    }

    // All 300 paths miss. Even a zero-cardinality bitmap must admit the
    // temporary path sort and posting workspace before it can be built.
    let absent: Vec<_> = records
        .iter()
        .map(|&p| PodPlacement { pod: "absent", ..p })
        .collect();
    let misses = EntityHistory::build(OWNER, &absent, BUDGET).unwrap();
    let empty = view().entity_bitmap(&misses, API, BUDGET).unwrap();
    assert_eq!(empty.ids().count(), 0);
    assert!(matches!(
        view().entity_bitmap(&misses, API, empty.retained_bytes()),
        Err(EntityError::Budget)
    ));
    assert!(read(view(), &empty, query(API)).unwrap().is_empty());
}

#[test]
fn missing_posting_fails_closed_but_no_active_path_needs_no_posting() {
    let mut pool = pool(Some(0));
    write(&mut pool, OWNER.scope, vec![(1, labels(OLD))], true);
    assert!(pool
        .tablet_directory_with_gen(TABLET)
        .unwrap()
        .0
        .label_index_demoted());
    let history = EntityHistory::build(OWNER, &[OLD], BUDGET).unwrap();
    let before = pool.label_cache_stats().unwrap().inspected_definitions;
    assert!(matches!(
        current(&pool).entity_bitmap(&history, API, BUDGET),
        Err(EntityError::PostingUnavailable)
    ));
    for (key, window) in [
        (API, TimeRange::inclusive(20, 20).unwrap()),
        (Entity::Deployment("missing"), WINDOW),
    ] {
        let view = pin(&pool, OWNER.scope, 1, window);
        let bitmap = view.entity_bitmap(&history, key, BUDGET).unwrap();
        assert_eq!(bitmap.ids().count(), 0);
        let directory = pool.primary_resolve_snapshot(TABLET).unwrap().2;
        let cut = ReadWatermark::new(EPOCH, TabletSeq::FIRST);
        paging::assert_pages(&bitmap, &directory, cut, window, query(key));
        assert!(read(view, &bitmap, query(key)).unwrap().is_empty());
    }
    assert_eq!(
        pool.label_cache_stats().unwrap().inspected_definitions,
        before
    );
}

#[test]
fn one_hot_alias_lookup_for_many_generations_and_none_on_reuse() {
    let mut pool = pool(Some(2048));
    let padding = "x".repeat(4096);
    let mut pairs = labels(OLD);
    pairs.push(("padding", padding.as_str()));
    let id = write(&mut pool, OWNER.scope, vec![(1, pairs)], true)[0];
    assert!(pool
        .tablet_directory_with_gen(TABLET)
        .unwrap()
        .0
        .label_index_demoted());
    let paths: Vec<_> = (9..=30)
        .map(|ts| PodPlacement {
            from_ms: ts,
            until_ms: Some(ts + 1),
            ..OLD
        })
        .collect();
    let history = EntityHistory::build(OWNER, &paths, BUDGET).unwrap();
    // Only an ordinary label query is allowed to warm the demoted index.
    let view = current(&pool);
    let terms = [vec![LabelTerm::Require {
        name: b"pod",
        values: ValueSelector::Exact(OLD.pod.as_bytes()),
    }]];
    assert_eq!(view.label_candidates(&terms).unwrap(), [id]);
    let warm = pool.label_cache_stats().unwrap();
    let bitmap = view.entity_bitmap(&history, API, BUDGET).unwrap();
    assert_eq!(pool.label_cache_stats().unwrap().hits, warm.hits + 1);
    assert_eq!(bitmap.windows(id).count(), paths.len());
    let first = read(view, &bitmap, query(API)).unwrap();
    assert_eq!(first.len(), 9);
    assert_eq!(read(current(&pool), &bitmap, query(API)).unwrap(), first);
    let after = pool.label_cache_stats().unwrap();
    assert_eq!(after.hits, warm.hits + 1);
    assert_eq!(after.inspected_definitions, warm.inspected_definitions);
}

#[test]
fn sparse_words_preserve_slot_local_high_bits_and_bit_63() {
    let mut directory = ReplicaSeriesDirectory::new(TABLET, SlotRange::ALL);
    let ids = [
        SeriesId::encode(SlotId(0), 1).unwrap(),
        SeriesId::encode(SlotId(0), 63).unwrap(),
        SeriesId::encode(SlotId(0), 64).unwrap(),
        SeriesId::encode(SlotId(0), (1 << 32) + 1).unwrap(),
        SeriesId::encode(SlotId(4095), 1).unwrap(),
        SeriesId::encode(SlotId(4095), SeriesId::MAX_LOCAL_ID).unwrap(),
    ];
    let wm = ReadWatermark::new(EPOCH, TabletSeq::FIRST);
    for id in ids.into_iter().rev() {
        let mut pairs = canonical(labels(OLD));
        pairs.push(CanonicalLabel::new("tag", id.0.to_string()).unwrap());
        let def = SeriesDef::new(
            OWNER.scope,
            id,
            pairs,
            OriginSeq::new(EPOCH, TabletSeq::FIRST, 0),
        )
        .unwrap();
        directory.apply_series_def(def).unwrap();
    }
    let directory = Arc::new(directory);
    let history = EntityHistory::build(OWNER, &[OLD], BUDGET).unwrap();
    let bitmap = history
        .build_bitmap(&directory, OWNER.scope, wm, WINDOW, API, BUDGET)
        .unwrap();
    assert_eq!(bitmap.ids().collect::<Vec<_>>(), ids);
    paging::assert_pages(&bitmap, &directory, wm, WINDOW, query(API));
    assert_eq!(
        bitmap
            .select_ids(&directory, OWNER.scope, wm, WINDOW, query(API))
            .unwrap(),
        ids
    );
    for id in ids {
        assert!(bitmap.contains(id));
        assert_eq!(bitmap.placement_at(id, 10), Some(OLD));
    }
    assert!(!bitmap.contains(SeriesId::encode(SlotId(4095), (1 << 32) + 1).unwrap()));
    assert!(!bitmap.contains(SeriesId(u64::MAX)));
}
