// SPDX-License-Identifier: Apache-2.0
//! Cross-check local fan-in against ordinary committed reads of real tablets.

#[path = "entity_groups_across/metrics.rs"]
mod metrics;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeId,
    NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef,
    SeriesId, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Source = (TabletId, SlotRange, ReadWatermark);

const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const BYTES: usize = 1 << 20;
const DAY: i64 = 86_400_000;
const METRIC: &str = "inflight_requests";
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "deploy-1",
    replica_set_uid: "rs-1",
    pod_uid: "pod-1",
    node_uid: "node-z",
    pod: "checkout-0",
    instance: "endpoint-1",
    from_ms: DAY - 3,
    until_ms: Some(DAY),
};
const NEXT: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-2",
    pod_uid: "pod-2",
    node_uid: "node-a",
    from_ms: DAY,
    until_ms: Some(DAY + 2),
    ..OLD
};
// Same Pod name and endpoint, another Deployment after a gap.
const REBUILT: PodPlacement<'static> = PodPlacement {
    deployment_uid: "deploy-2",
    replica_set_uid: "rs-3",
    pod_uid: "pod-3",
    node_uid: "node-b",
    from_ms: DAY + 3,
    until_ms: None,
    ..OLD
};
const PEER: PodPlacement<'static> = PodPlacement {
    pod_uid: "peer",
    pod: "checkout-1",
    instance: "endpoint-2",
    until_ms: Some(DAY + 2),
    ..OLD
};

const fn source(id: u64, start: u16, epoch: u64, seq: u64) -> Source {
    (
        TabletId(id),
        SlotRange {
            start,
            end_inclusive: start + 127,
        },
        ReadWatermark::new(Epoch(epoch), TabletSeq(seq)),
    )
}

// ID order deliberately differs from slot order.
const A: Source = source(10, 128, 3, 1);
const B: Source = source(20, 0, 7, 1);
const C: Source = source(30, 256, 5, 1);

fn at((id, slots, wm): Source, seq: u64) -> Source {
    (id, slots, ReadWatermark::new(wm.epoch, TabletSeq(seq)))
}

fn range(first: i64, last: i64) -> TimeRange {
    TimeRange::inclusive(first, last).unwrap()
}

fn open(root: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn setup(sources: &[Source]) -> (tempfile::TempDir, Pool) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = open(root.path());
    for &(id, slots, wm) in sources {
        pool.register_tablet(TabletRegistration::standard(
            GROUP,
            id,
            slots,
            wm.epoch,
            TabletRole::Primary,
            CoverageManifest::new_full(GROUP, id, slots, wm.epoch),
        ))
        .unwrap();
    }
    (root, pool)
}

fn define(
    pool: &mut Pool,
    source: Source,
    path: PodPlacement<'_>,
    extra: &[(&str, &str)],
) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", METRIC),
        ("cluster", "east"),
        ("instance", path.instance),
        ("namespace", path.owner.namespace),
        ("pod", path.pod),
        ("status", "200"),
    ]);
    labels.extend(extra.iter().copied());
    let labels = labels
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    let (def, fresh) = pool
        .allocate_series(
            source.0,
            path.owner.scope,
            SlotId(source.1.start),
            labels,
            OriginSeq::ZERO,
        )
        .unwrap();
    assert!(fresh);
    def
}

fn write(
    pool: &mut Pool,
    source: Source,
    defs: Vec<SeriesDef>,
    rows: &[(SeriesId, i64, f64)],
    commit: bool,
) {
    let (id, _, wm) = source;
    let seq = wm.committed_seq;
    let outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: id,
            epoch: wm.epoch,
            scope_id: defs.first().map_or(OWNER.scope, |d| d.scope_id),
            sub_batch_id: SubBatchId((u128::from(id.0) << 64) | u128::from(seq.0)),
            payload_sha256: [seq.0 as u8; 32],
            series_defs: defs,
            samples: rows
                .iter()
                .map(|&(id, ts, v)| (id, ts, SampleValue::Float(v)))
                .collect(),
            exemplars: Vec::new(),
        }],
    });
    assert!(matches!(outcome.results.as_slice(), [Ok(_)]), "{outcome:?}");
    if commit {
        pool.advance_committed_seq(id, wm.epoch, seq).unwrap();
    }
}

fn query(uid: &str) -> EntityQuery<'_> {
    EntityQuery {
        entity: Entity::Deployment(uid),
        metric: METRIC,
        labels: &[("status", "200")],
        max_bytes: BYTES,
    }
}

fn grant() -> BTreeSet<&'static str> {
    BTreeSet::from([OLD.node_uid, NEXT.node_uid, REBUILT.node_uid])
}

#[test]
fn midnight_rollover_and_reuse_match_independent_committed_points() {
    let (root, mut pool) = setup(&[A, B]);
    let history = EntityHistory::build(OWNER, &[NEXT, PEER, REBUILT, OLD], BYTES).unwrap();
    let a = define(&mut pool, A, OLD, &[]);
    let sidecar = define(&mut pool, A, OLD, &[("component", "proxy")]);
    let b = define(&mut pool, B, PEER, &[]);
    let excluded = define(&mut pool, B, PEER, &[("status", "500")]);
    let (x, y, z) = (a.series_id, sidecar.series_id, b.series_id);
    let rows = [
        (x, DAY + 5, 999.0),
        (x, DAY + 4, 11.0),
        (x, DAY + 2, 999.0),
        (x, DAY - 2, 0.0),
        (x, DAY - 1, 800.0),
        (x, DAY, 4.0),
        (x, DAY - 1, 3.0),
        (y, DAY - 1, -2.0),
        (x, DAY + 1, 7.0),
        (x, DAY - 3, 999.0),
        (x, DAY + 3, 100.0),
    ];
    write(&mut pool, A, vec![a, sidecar], &rows, true);
    let rows = [
        (z, DAY + 2, 999.0),
        (z, DAY + 1, 2.0),
        (z, DAY, -1.0),
        (z, DAY - 1, 5.0),
        (excluded.series_id, DAY - 1, 999.0),
    ];
    write(&mut pool, B, vec![b, excluded], &rows, true);
    let a2 = at(A, 2);
    write(&mut pool, a2, vec![], &[(x, DAY, 9.0)], true);
    let window = range(DAY - 2, DAY + 4);

    let check = |pool: &Pool| {
        // Hand-assigned ownership intervals and ordinary committed readers.
        // No entity index or daily splitting in the reference calculation.
        let left = pool.open_read_view(A.0, OWNER.scope, a2.2).unwrap();
        let right = pool.open_read_view(B.0, OWNER.scope, B.2).unwrap();
        let mut truth = BTreeMap::<(i64, &str), (usize, f64)>::new();
        for (reader, id, span, node) in [
            (&left, x, DAY - 3..DAY, "node-z"),
            (&left, y, DAY - 3..DAY, "node-z"),
            (&left, x, DAY..DAY + 2, "node-a"),
            (&right, z, DAY - 3..DAY + 2, "node-z"),
        ] {
            for row in reader.query_series_samples(id, window).unwrap() {
                if span.contains(&row.timestamp_ms) {
                    let SampleValue::Float(value) = row.value else {
                        panic!("expected float");
                    };
                    let g = truth.entry((row.timestamp_ms, node)).or_default();
                    g.0 += 1;
                    g.1 += value;
                }
            }
        }
        let truth: Vec<_> = truth
            .into_iter()
            .map(|((ts, node), (n, sum))| (ts, node, n, sum))
            .collect();
        assert_eq!(
            truth,
            [
                (DAY - 2, "node-z", 1, 0.0),
                (DAY - 1, "node-z", 3, 6.0),
                (DAY, "node-a", 1, 9.0),
                (DAY, "node-z", 1, -1.0),
                (DAY + 1, "node-a", 1, 7.0),
                (DAY + 1, "node-z", 1, 2.0),
            ]
        );

        let read = |sources: &[Source], uid: &'static str| {
            pool.local_entity_window(GROUP, OWNER.scope, window, sources, 4)
                .confirmed_deployment_node_groups_across(
                    &history,
                    query(uid),
                    OWNER,
                    &grant(),
                    8,
                    7,
                )
                .unwrap()
        };
        let result = read(&[B, a2], OLD.deployment_uid);
        assert_eq!(result, read(&[a2, B], OLD.deployment_uid));
        assert_eq!(result.requested_window, window);
        assert_eq!(result.owner, OWNER);
        assert_eq!(result.deployment_uid, OLD.deployment_uid);
        assert_eq!(result.metric, METRIC);
        assert_eq!(result.scope_group, GROUP);
        let reads: Vec<_> = result
            .reads
            .iter()
            .map(|r| ((r.tablet_id, r.slots, r.watermark), r.window))
            .collect();
        let before = range(DAY - 2, DAY - 1);
        let after = range(DAY, DAY + 4);
        assert_eq!(reads, [(a2, before), (B, before), (a2, after), (B, after)]);
        let actual: Vec<_> = result
            .confirmed
            .unwrap()
            .into_iter()
            .map(|g| (g.timestamp_ms, g.node_uid, g.sample_count, g.sum))
            .collect();
        assert_eq!(actual, truth);
        // The older cut still selects the first midnight version on A.
        let earlier = read(&[A, B], OLD.deployment_uid);
        assert_eq!(earlier.reads[2].watermark, A.2);
        let prior = earlier.confirmed.unwrap();
        assert_eq!((prior[2].timestamp_ms, prior[2].sum), (DAY, 4.0));
        // Seven local groups contain eight samples. The last view must fail
        // even though the final result would contain only six distinct keys.
        assert_eq!(
            pool.local_entity_window(GROUP, OWNER.scope, window, &[a2, B], 4)
                .confirmed_deployment_node_groups_across(
                    &history,
                    query(OLD.deployment_uid),
                    OWNER,
                    &grant(),
                    7,
                    7,
                ),
            Err(EntityError::Budget)
        );
        let rebuilt = read(&[a2, B], REBUILT.deployment_uid);
        let points: Vec<_> = rebuilt
            .confirmed
            .unwrap()
            .into_iter()
            .map(|g| (g.timestamp_ms, g.node_uid, g.sample_count, g.sum))
            .collect();
        assert_eq!(
            points,
            [(DAY + 3, "node-b", 1, 100.0), (DAY + 4, "node-b", 1, 11.0)]
        );
    };
    check(&pool);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    check(&pool);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    check(&pool);
    drop(pool);
    check(&open(root.path()));
}

#[test]
fn utc_slices_include_both_ends_and_empty_reads_are_not_zeroes() {
    let (_root, mut pool) = setup(&[A, B]);
    let path = PodPlacement {
        from_ms: i64::MIN,
        until_ms: None,
        ..OLD
    };
    let history = EntityHistory::build(OWNER, &[path], BYTES).unwrap();
    let missing = EntityHistory::build(OWNER, &[], BYTES).unwrap();
    let a = define(&mut pool, A, path, &[]);
    let times = [-DAY - 1, -DAY, -1, 0, DAY - 1, DAY];
    let rows = times.map(|ts| (a.series_id, ts, ts as f64));
    write(&mut pool, A, vec![a], &rows, true);
    let expected = [A, at(B, 0)];
    let window = range(-DAY - 1, DAY);
    let plan = || pool.local_entity_window(GROUP, OWNER.scope, window, &expected, 8);
    let q = query(OLD.deployment_uid);
    let result = plan()
        .confirmed_deployment_node_groups_across(&history, q, OWNER, &grant(), 6, 6)
        .unwrap();
    let points: Vec<_> = result
        .confirmed
        .unwrap()
        .into_iter()
        .map(|g| (g.timestamp_ms, g.sample_count, g.sum))
        .collect();
    assert_eq!(points, times.map(|ts| (ts, 1, ts as f64)));
    assert_eq!(result.reads.len(), 8);
    let days = [
        range(-DAY - 1, -DAY - 1),
        range(-DAY, -1),
        range(0, DAY - 1),
        range(DAY, DAY),
    ];
    for (pair, day) in result.reads.chunks_exact(2).zip(days) {
        assert_eq!((pair[0].window, pair[1].window), (day, day));
        assert!(pair[0].has_confirmed_samples);
        assert!(!pair[1].has_confirmed_samples);
        assert_eq!(pair[1].watermark, at(B, 0).2);
    }
    let empty = plan()
        .confirmed_deployment_node_groups_across(&missing, q, OWNER, &grant(), 1, 1)
        .unwrap();
    assert!(empty.confirmed.is_none());
    assert_eq!(empty.reads.len(), 8);
    assert!(empty.reads.iter().all(|r| !r.has_confirmed_samples));
    for ts in [i64::MIN, i64::MAX] {
        let empty = pool
            .local_entity_window(GROUP, OWNER.scope, range(ts, ts), &[A], 1)
            .confirmed_deployment_node_groups_across(&missing, q, OWNER, &grant(), 1, 1)
            .unwrap();
        assert!(empty.confirmed.is_none());
        assert_eq!(empty.reads[0].window, range(ts, ts));
    }
}

#[test]
fn missing_duplicate_overlapping_or_unavailable_tablets_fail_even_without_history() {
    let overlap = source(40, 192, 9, 0);
    let (_root, mut pool) = setup(&[A, overlap]);
    let a = at(A, 0);
    let replica = at(B, 0);
    pool.register_tablet(TabletRegistration::standard(
        GROUP,
        B.0,
        B.1,
        B.2.epoch,
        TabletRole::Secondary,
        CoverageManifest::new_full(GROUP, B.0, B.1, B.2.epoch),
    ))
    .unwrap();
    let window = range(DAY - 1, DAY);
    let pending = CoverageManifest::new_enrolling_with_backfill(
        GROUP,
        C.0,
        C.1,
        C.2.epoch,
        TabletSeq::FIRST,
        Some(range(DAY, DAY)),
        NodeId(1),
    )
    .unwrap();
    pool.register_tablet(TabletRegistration::standard(
        GROUP,
        C.0,
        C.1,
        C.2.epoch,
        TabletRole::Primary,
        pending,
    ))
    .unwrap();
    let history = EntityHistory::build(OWNER, &[], BYTES).unwrap();
    let fail = |group, sources: &[Source], window| {
        pool.local_entity_window(group, OWNER.scope, window, sources, 8)
            .confirmed_deployment_node_groups_across(
                &history,
                query(OLD.deployment_uid),
                OWNER,
                &grant(),
                4,
                4,
            )
            .unwrap_err()
    };
    let missing = source(50, 384, 2, 0);
    assert_eq!(
        fail(GROUP, &[a, missing], window),
        EntityError::Storage(ContractError::UnknownTablet(missing.0))
    );
    assert_eq!(fail(GROUP, &[a, a], window), EntityError::InvalidInput);
    assert_eq!(
        fail(GROUP, &[a, overlap], window),
        EntityError::InvalidInput
    );
    for bad in [
        (a.0, B.1, a.2),
        source(10, 128, 2, 0),
        source(10, 128, 4, 0),
    ] {
        assert_eq!(fail(GROUP, &[bad], window), EntityError::InvalidInput);
    }
    assert_eq!(fail(GROUP, &[], window), EntityError::InvalidInput);
    assert_eq!(
        fail(
            GROUP,
            &[a],
            TimeRange {
                min_ts: DAY,
                max_ts: DAY - 1
            }
        ),
        EntityError::InvalidInput
    );
    assert_eq!(
        fail(ScopeGroupId(1), &[a], window),
        EntityError::ScopeMismatch
    );
    assert!(matches!(
        fail(GROUP, &[a, replica], window),
        EntityError::Storage(ContractError::RoleMismatch { .. })
    ));
    assert!(matches!(
        fail(GROUP, &[a, C], window),
        EntityError::Storage(ContractError::InvalidArgument(_))
    ));
    assert_eq!(
        fail(GROUP, &[a], range(i64::MIN, i64::MAX)),
        EntityError::Budget
    );
}

#[test]
fn lagging_local_cut_cannot_silently_replace_the_requested_version() {
    let (_root, mut pool) = setup(&[A, B]);
    let history = EntityHistory::build(OWNER, &[OLD, PEER], BYTES).unwrap();
    let window = range(DAY - 1, DAY);
    for (src, path, value, commit) in [(A, OLD, 2.0, true), (B, PEER, 3.0, false)] {
        let def = define(&mut pool, src, path, &[]);
        let id = def.series_id;
        write(&mut pool, src, vec![def], &[(id, DAY - 1, value)], commit);
    }
    let read = |pool: &Pool, sources: &[Source]| {
        pool.local_entity_window(GROUP, OWNER.scope, window, sources, 6)
            .confirmed_deployment_node_groups_across(
                &history,
                query(OLD.deployment_uid),
                OWNER,
                &grant(),
                4,
                4,
            )
    };
    assert!(
        matches!(read(&pool, &[A, B]), Err(EntityError::Storage(ContractError::ReadWatermarkNotReached { tablet_id, .. })) if tablet_id == B.0)
    );
    let older = read(&pool, &[A, at(B, 0)]).unwrap();
    assert_eq!(older.confirmed.as_ref().unwrap()[0].sum, 2.0);
    pool.advance_committed_seq(B.0, B.2.epoch, TabletSeq::FIRST)
        .unwrap();
    assert_eq!(read(&pool, &[A, at(B, 0)]).unwrap(), older);
    let fresh = read(&pool, &[A, B]).unwrap().confirmed.unwrap();
    assert_eq!((fresh[0].sample_count, fresh[0].sum), (2, 5.0));
    assert_eq!(
        read(&pool, &[A, B, at(B, 0)]),
        Err(EntityError::InvalidInput)
    );
    pool.fence_tablet(A.0, Epoch(4)).unwrap();
    assert!(matches!(
        read(&pool, &[A, B]),
        Err(EntityError::Storage(ContractError::RoleMismatch { .. }))
    ));
}

#[test]
fn a_late_unauthorized_or_contradictory_path_cancels_the_entire_read() {
    let (_root, mut pool) = setup(&[A, B]);
    let history = EntityHistory::build(OWNER, &[NEXT, OLD], BYTES).unwrap();
    let a = define(&mut pool, A, OLD, &[]);
    let b = define(&mut pool, B, NEXT, &[("node_uid", OLD.node_uid)]);
    let (x, y) = (a.series_id, b.series_id);
    write(&mut pool, A, vec![a], &[(x, DAY - 1, 1.0)], true);
    write(&mut pool, B, vec![b], &[(y, DAY, 2.0)], true);
    let expected = [A, B];
    let plan = || pool.local_entity_window(GROUP, OWNER.scope, range(DAY - 1, DAY), &expected, 4);
    let q = query(OLD.deployment_uid);
    let foreign = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let other_history = EntityHistory::build(foreign, &[], BYTES).unwrap();
    let restricted = BTreeSet::from([OLD.node_uid]);
    let allowed = grant();
    for (source, owner, nodes) in [
        (&history, OWNER, &restricted),
        (&history, foreign, &allowed),
        (
            &history,
            EntityScope {
                namespace: "staging",
                ..OWNER
            },
            &allowed,
        ),
        (
            &history,
            EntityScope {
                cluster: None,
                ..OWNER
            },
            &allowed,
        ),
        (&other_history, OWNER, &allowed),
    ] {
        assert_eq!(
            plan().confirmed_deployment_node_groups_across(source, q, owner, nodes, 8, 8),
            Err(EntityError::ScopeMismatch)
        );
    }
    assert_eq!(
        plan().confirmed_deployment_node_groups_across(&history, q, OWNER, &grant(), 8, 8),
        Err(EntityError::AmbiguousHistory)
    );
}

#[test]
fn foreign_aliases_stay_hidden_and_conflicting_selectors_fail_even_on_empty_reads() {
    let (_root, mut pool) = setup(&[A]);
    let path = PodPlacement {
        owner: EntityScope {
            scope: ScopeId(4),
            ..OWNER
        },
        ..OLD
    };
    let def = define(&mut pool, A, path, &[]);
    let id = def.series_id;
    write(&mut pool, A, vec![def], &[(id, DAY - 1, 42.0)], true);
    let history = EntityHistory::build(OWNER, &[OLD], BYTES).unwrap();
    let read = |pool: &Pool, labels: &'static [(&'static str, &'static str)], views| {
        let q = EntityQuery {
            labels,
            ..query(OLD.deployment_uid)
        };
        pool.local_entity_window(GROUP, OWNER.scope, range(DAY - 1, DAY), &[A], views)
            .confirmed_deployment_node_groups_across(&history, q, OWNER, &grant(), 2, 2)
    };
    assert!(read(&pool, &[], 2).unwrap().confirmed.is_none());
    assert_eq!(read(&pool, &[], 1), Err(EntityError::Budget));
    for label in [
        &[("node_uid", "ungranted")],
        &[("namespace", "staging")],
        &[("cluster", "west")],
    ] {
        assert_eq!(read(&pool, label, 2), Err(EntityError::ScopeMismatch));
    }
    assert_eq!(
        read(&pool, &[("deployment_uid", "other")], 2),
        Err(EntityError::InvalidInput)
    );
    assert_eq!(
        read(&pool, &[("uid", "old"), ("pod_uid", "new")], 2),
        Err(EntityError::InvalidInput)
    );
    assert_eq!(
        read(&pool, &[("status", "200"), ("status", "500")], 2),
        Err(EntityError::InvalidInput)
    );
    pool.poison_on_wal_error();
    assert!(matches!(
        read(&pool, &[], 2),
        Err(EntityError::Storage(ContractError::StorageIo(_)))
    ));
}

#[test]
fn deterministic_tablet_order_and_cumulative_limits_include_collapsed_groups() {
    let (_root, mut pool) = setup(&[A, B, C]);
    let history = EntityHistory::build(OWNER, &[OLD, PEER], BYTES).unwrap();
    for (src, path, lane, value) in [
        (A, OLD, "a", 1e16),
        (B, PEER, "b", -1e16),
        (C, OLD, "c", 1.0),
    ] {
        let def = define(&mut pool, src, path, &[("lane", lane)]);
        let id = def.series_id;
        write(
            &mut pool,
            src,
            vec![def],
            &[(id, DAY - 1, value), (id, DAY - 2, f64::MAX)],
            true,
        );
    }
    let q = query(OLD.deployment_uid);
    let tick = range(DAY - 1, DAY - 1);
    let read = |sources: &[Source], window, bytes, views, samples, groups| {
        pool.local_entity_window(GROUP, OWNER.scope, window, sources, views)
            .confirmed_deployment_node_groups_across(
                &history,
                EntityQuery {
                    max_bytes: bytes,
                    ..q
                },
                OWNER,
                &grant(),
                samples,
                groups,
            )
    };
    let sources = [C, B, A];
    let result = read(&sources, tick, BYTES, 3, 3, 3).unwrap();
    assert_eq!(result, read(&[B, A, C], tick, BYTES, 3, 3, 3).unwrap());
    let merged = result.confirmed.unwrap();
    assert_eq!(merged.len(), 1);
    assert_eq!((merged[0].sample_count, merged[0].sum), (3, 1.0));
    assert_eq!(
        read(&sources, range(DAY - 2, DAY - 1), BYTES, 3, 6, 6),
        Err(EntityError::InvalidInput)
    );
    // Enough for a local read alone, not three reads plus intermediate storage.
    read(&[A], tick, 2048, 1, 3, 3).unwrap();
    for (bytes, views, samples, groups) in [
        (BYTES, 2, 3, 3),
        (BYTES, 3, 2, 3),
        (BYTES, 3, 3, 2),
        (BYTES, 3, 0, 3),
        (BYTES, 3, 3, 0),
        (2048, 3, 3, 3),
        (0, 3, 3, 3),
        (usize::MAX, 3, usize::MAX, usize::MAX),
    ] {
        assert_eq!(
            read(&sources, tick, bytes, views, samples, groups),
            Err(EntityError::Budget)
        );
    }
}
