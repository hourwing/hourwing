// SPDX-License-Identifier: Apache-2.0
//! Historical node grouping on the persistent, primary-assigned storage path.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, Histogram, HistogramCounts,
    NodeWriteBatch, OriginSeq, ReadWatermark, ResetHint, SampleValue, ScopeGroupId, ScopeId,
    SeriesDef, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::store_pool::SelectedReadView;
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const BYTES: usize = 1 << 20;
const METRIC: &str = "inflight_requests";
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: None,
    namespace: "prod",
};
const FOREIGN: EntityScope<'static> = EntityScope {
    scope: ScopeId(3),
    ..OWNER
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "checkout",
    replica_set_uid: "rs-148",
    pod_uid: "pod-148",
    node_uid: "node-z",
    pod: "checkout-77-aa",
    instance: "10.24.0.1:8080",
    from_ms: 10,
    until_ms: Some(20),
};
const PEER: PodPlacement<'static> = PodPlacement {
    pod_uid: "pod-148-peer",
    pod: "checkout-77-bb",
    instance: "10.24.0.2:8080",
    until_ms: Some(21),
    ..OLD
};
// Same physical series (including both aliases) through two UID changes.
const NEXT: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-149",
    pod_uid: "pod-149",
    node_uid: "node-a",
    from_ms: 20,
    until_ms: Some(30),
    ..OLD
};
const REBUILT: PodPlacement<'static> = PodPlacement {
    deployment_uid: "checkout-recreated",
    replica_set_uid: "rs-150",
    pod_uid: "pod-150",
    node_uid: "node-b",
    from_ms: 30,
    until_ms: None,
    ..OLD
};

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Sample = (SeriesId, i64, SampleValue);

fn open(root: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn setup() -> (tempfile::TempDir, Pool) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = open(root.path());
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
    (root, pool)
}

fn define(pool: &mut Pool, path: PodPlacement<'_>, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", METRIC),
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
    let (def, new) = pool
        .allocate_series(TABLET, path.owner.scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(new);
    def
}

fn point(id: SeriesId, ts: i64, value: f64) -> Sample {
    (id, ts, SampleValue::Float(value))
}

fn write(pool: &mut Pool, defs: Vec<SeriesDef>, samples: Vec<Sample>, commit: bool) {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: EPOCH,
            scope_id: defs[0].scope_id,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples,
            exemplars: Vec::new(),
        }],
    });
    assert!(matches!(outcome.results.as_slice(), [Ok(_)]), "{outcome:?}");
    if commit {
        pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq))
            .unwrap();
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

fn watermark(seq: u64) -> ReadWatermark {
    ReadWatermark::new(EPOCH, TabletSeq(seq))
}

fn view(pool: &Pool, seq: u64, window: TimeRange) -> SelectedReadView<RealFs> {
    pool.open_selected_read_view(TABLET, OWNER.scope, watermark(seq), &[window])
        .unwrap()
}

fn groups<'a>(
    view: SelectedReadView<RealFs>,
    history: &'a EntityHistory,
    uid: &'a str,
    window: TimeRange,
    committed: u64,
) -> Vec<(i64, &'a str, usize, f64)> {
    let result = view
        .confirmed_deployment_node_groups(history, query(uid), OWNER, &grant(), 64, 32)
        .unwrap()
        .expect("confirmed contributions");
    assert_eq!(result.owner, OWNER);
    assert_eq!(result.deployment_uid, uid);
    assert_eq!(result.metric, METRIC);
    assert_eq!(result.requested_window, window);
    assert_eq!(result.watermark, watermark(committed));
    result
        .groups
        .into_iter()
        .map(|g| (g.timestamp_ms, g.node_uid, g.sample_count, g.sum))
        .collect()
}

#[test]
fn generations_match_independent_points_on_disk_and_after_reopen() {
    let (root, mut pool) = setup();
    let canary = PodPlacement {
        deployment_uid: "checkout-canary",
        replica_set_uid: "rs-canary",
        pod_uid: "pod-canary",
        pod: "checkout-canary-77-aa",
        instance: "10.24.0.3:8080",
        ..OLD
    };
    let worker = PodPlacement {
        deployment_uid: "checkout-worker",
        replica_set_uid: "rs-worker",
        pod_uid: "pod-worker",
        pod: "checkout-worker-77-aa",
        instance: "10.24.0.4:8080",
        ..OLD
    };
    let history =
        EntityHistory::build(OWNER, &[NEXT, canary, REBUILT, PEER, worker, OLD], BYTES).unwrap();
    let a = define(&mut pool, OLD, &[("node", "untrusted-display-name")]);
    let b = define(
        &mut pool,
        PEER,
        &[
            ("deployment_uid", PEER.deployment_uid),
            ("replica_set_uid", PEER.replica_set_uid),
            ("pod_uid", PEER.pod_uid),
            ("node_uid", PEER.node_uid),
        ],
    );
    let (reused, peer) = (a.series_id, b.series_id);
    let mut defs = vec![a, b];
    let mut points = vec![
        point(reused, 9, 900.0),
        point(reused, 10, 0.0),
        point(reused, 19, 999.0),
        point(reused, 19, 3.0),
        point(reused, 20, 7.0),
        point(reused, 29, 9.0),
        point(reused, 30, 100.0),
        point(peer, 19, 5.0),
        point(peer, 20, -1.0),
        point(peer, 21, 900.0),
    ];
    for excluded in [
        define(&mut pool, canary, &[]),
        define(&mut pool, worker, &[]),
        define(&mut pool, OLD, &[("status", "500")]),
        define(&mut pool, OLD, &[("__name__", "target_info")]),
        define(&mut pool, OLD, &[("namespace", "staging")]),
        define(&mut pool, OLD, &[("cluster", "other")]),
        define(&mut pool, OLD, &[("instance", PEER.instance)]),
        define(&mut pool, OLD, &[("pod_uid", NEXT.pod_uid)]),
    ] {
        points.push(point(excluded.series_id, 19, 500.0));
        defs.push(excluded);
    }
    write(&mut pool, defs, points, true);
    let foreign = PodPlacement {
        owner: FOREIGN,
        ..OLD
    };
    let other = define(&mut pool, foreign, &[("node", "untrusted-display-name")]);
    let other_point = point(other.series_id, 19, 500.0);
    write(&mut pool, vec![other], vec![other_point], true);

    let window = TimeRange::inclusive(9, 30).unwrap();
    let check = |pool: &Pool| {
        // Independent full committed reader and hand-assigned ID/time spans.
        // Neither entity posting resolution nor placement_at is used here.
        let raw = pool
            .open_read_view(TABLET, OWNER.scope, watermark(2))
            .unwrap();
        let mut truth = BTreeMap::<(i64, &str), (usize, f64)>::new();
        for (id, span, node) in [
            (reused, 10..20, "node-z"),
            (reused, 20..30, "node-a"),
            (peer, 10..21, "node-z"),
        ] {
            for row in raw.query_series_samples(id, window).unwrap() {
                if span.contains(&row.timestamp_ms) {
                    let SampleValue::Float(value) = row.value else {
                        panic!("expected float");
                    };
                    let group = truth.entry((row.timestamp_ms, node)).or_insert((0, 0.0));
                    group.0 += 1;
                    group.1 += value;
                }
            }
        }
        let truth: Vec<_> = truth
            .into_iter()
            .map(|((ts, node), (count, sum))| (ts, node, count, sum))
            .collect();
        assert_eq!(
            truth,
            [
                (10, "node-z", 1, 0.0),
                (19, "node-z", 2, 8.0),
                (20, "node-a", 1, 7.0),
                (20, "node-z", 1, -1.0),
                (29, "node-a", 1, 9.0),
            ]
        );
        let read = |uid, range| groups(view(pool, 2, range), &history, uid, range, 2);
        assert_eq!(read(OLD.deployment_uid, window), truth);
        assert_eq!(
            read(REBUILT.deployment_uid, window),
            [(30, "node-b", 1, 100.0)]
        );
        let instant = TimeRange::inclusive(20, 20).unwrap();
        assert_eq!(read(OLD.deployment_uid, instant), &truth[2..4]);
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
fn pinned_watermark_excludes_pending_overwrites_and_new_definitions() {
    let (_root, mut pool) = setup();
    let history = EntityHistory::build(OWNER, &[OLD, PEER], BYTES).unwrap();
    let old = define(&mut pool, OLD, &[]);
    let id = old.series_id;
    write(&mut pool, vec![old], vec![point(id, 19, 2.0)], true);
    let peer = define(&mut pool, PEER, &[]);
    let pending = vec![point(id, 19, 4.0), point(peer.series_id, 19, 3.0)];
    write(&mut pool, vec![peer], pending, false);
    let window = TimeRange::inclusive(19, 19).unwrap();
    let pinned = view(&pool, 2, window);
    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(2))
        .unwrap();
    for old_view in [pinned, view(&pool, 1, window)] {
        assert_eq!(
            groups(old_view, &history, OLD.deployment_uid, window, 1),
            [(19, "node-z", 1, 2.0)]
        );
    }
    let latest = view(&pool, 2, window);
    assert_eq!(
        groups(latest, &history, OLD.deployment_uid, window, 2),
        [(19, "node-z", 2, 7.0)]
    );
}

#[test]
fn gaps_and_empty_windows_never_create_zeroes_or_extend_a_placement() {
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OLD, &[]);
    let id = def.series_id;
    let points = vec![point(id, 19, 0.0), point(id, 20, 8.0), point(id, 21, 2.0)];
    write(&mut pool, vec![def], points, true);
    let delayed = PodPlacement {
        from_ms: 21,
        ..NEXT
    };
    let history = EntityHistory::build(OWNER, &[OLD, delayed], BYTES).unwrap();
    let window = TimeRange::inclusive(19, 21).unwrap();
    let uid = OLD.deployment_uid;
    assert_eq!(
        groups(view(&pool, 1, window), &history, uid, window, 1),
        [(19, "node-z", 1, 0.0), (21, "node-a", 1, 2.0)]
    );
    let missing = EntityHistory::build(OWNER, &[], BYTES).unwrap();
    for (source, uid, range) in [
        (&history, uid, TimeRange::inclusive(20, 20).unwrap()),
        (&history, uid, TimeRange::inclusive(10, 18).unwrap()),
        (&missing, uid, window),
        (&history, "check", window),
    ] {
        assert!(view(&pool, 1, range)
            .confirmed_deployment_node_groups(source, query(uid), OWNER, &grant(), 8, 8)
            .unwrap()
            .is_none());
    }
}

#[test]
fn owner_node_and_query_must_be_authorized_for_the_entire_read() {
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OLD, &[]);
    let id = def.series_id;
    let points = vec![point(id, 19, 1.0), point(id, 20, 2.0)];
    write(&mut pool, vec![def], points, true);
    let history = EntityHistory::build(OWNER, &[OLD, NEXT], BYTES).unwrap();
    let q = query(OLD.deployment_uid);
    let window = TimeRange::inclusive(19, 20).unwrap();
    let read = || view(&pool, 1, window);
    // The first point is authorized. No prefix can escape on the second.
    for restricted in [BTreeSet::from([OLD.node_uid]), BTreeSet::new()] {
        assert_eq!(
            read().confirmed_deployment_node_groups(&history, q, OWNER, &restricted, 2, 2),
            Err(EntityError::ScopeMismatch)
        );
    }
    for owner in [
        FOREIGN,
        EntityScope {
            namespace: "test",
            ..OWNER
        },
        EntityScope {
            cluster: Some("other"),
            ..OWNER
        },
    ] {
        assert_eq!(
            read().confirmed_deployment_node_groups(&history, q, owner, &grant(), 2, 2),
            Err(EntityError::ScopeMismatch)
        );
    }
    let foreign = EntityHistory::build(FOREIGN, &[], BYTES).unwrap();
    assert_eq!(
        read().confirmed_deployment_node_groups(&foreign, q, OWNER, &grant(), 2, 2),
        Err(EntityError::ScopeMismatch)
    );
    for invalid in [
        query(""),
        EntityQuery {
            entity: Entity::Node(OLD.node_uid),
            ..q
        },
        EntityQuery { metric: "", ..q },
    ] {
        assert_eq!(
            read().confirmed_deployment_node_groups(&history, invalid, OWNER, &grant(), 2, 2),
            Err(EntityError::InvalidInput)
        );
    }
    for windows in [&[][..], &[window, window]] {
        let view = pool
            .open_selected_read_view(TABLET, OWNER.scope, watermark(1), windows)
            .unwrap();
        assert_eq!(
            view.confirmed_deployment_node_groups(&history, q, OWNER, &grant(), 2, 2),
            Err(EntityError::InvalidInput)
        );
    }
}

#[test]
fn contradictory_uids_cannot_redirect_groups() {
    let (_root, mut pool) = setup();
    let history = EntityHistory::build(OWNER, &[OLD], BYTES).unwrap();
    let mut defs = Vec::new();
    let mut samples = Vec::new();
    for (ts, label) in [
        (10, ("node_uid", NEXT.node_uid)),
        (11, ("deployment_uid", REBUILT.deployment_uid)),
        (12, ("replicaset_uid", NEXT.replica_set_uid)),
        (13, ("replica_set_uid", NEXT.replica_set_uid)),
    ] {
        let def = define(&mut pool, OLD, &[label]);
        samples.push(point(def.series_id, ts, 1.0));
        defs.push(def);
    }
    write(&mut pool, defs, samples, true);
    for ts in 10..=13 {
        let read = view(&pool, 1, TimeRange::inclusive(ts, ts).unwrap());
        let q = query(OLD.deployment_uid);
        assert_eq!(
            read.confirmed_deployment_node_groups(&history, q, OWNER, &grant(), 4, 4),
            Err(EntityError::AmbiguousHistory)
        );
    }
}

#[test]
fn sample_group_and_shared_byte_limits_fail_without_a_prefix() {
    let (_root, mut pool) = setup();
    let history = EntityHistory::build(OWNER, &[OLD, PEER], BYTES).unwrap();
    let a = define(&mut pool, OLD, &[]);
    let b = define(&mut pool, PEER, &[]);
    let rows = vec![
        point(a.series_id, 10, 1.0),
        point(a.series_id, 11, 2.0),
        point(b.series_id, 10, 3.0),
    ];
    write(&mut pool, vec![a, b], rows, true);
    let window = TimeRange::inclusive(10, 11).unwrap();
    let q = query(OLD.deployment_uid);
    let read = |max_bytes, samples, groups| {
        let q = EntityQuery { max_bytes, ..q };
        let snapshot = view(&pool, 1, window);
        snapshot.confirmed_deployment_node_groups(&history, q, OWNER, &grant(), samples, groups)
    };
    let result = read(BYTES, 3, 2).unwrap().unwrap();
    assert_eq!(result.groups.len(), 2);
    assert_eq!(result.groups[0].sample_count, 2);
    // Enough for selection alone, or exactly 64 groups alone.
    let buffer = 64 * std::mem::size_of_val(&result.groups[0]);
    let selection = EntityQuery {
        max_bytes: buffer,
        ..q
    };
    let mut visited = 0;
    view(&pool, 1, window)
        .visit_entity_series(&history, selection, |_, _, _| {
            visited += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(visited, 3);
    for (bytes, samples, groups) in [
        (BYTES, 2, 2),
        (BYTES, 3, 1),
        (BYTES, 0, 2),
        (BYTES, 3, 0),
        (BYTES, usize::MAX, usize::MAX),
        (buffer - 1, 64, 64),
        (buffer, 64, 64),
    ] {
        assert_eq!(read(bytes, samples, groups), Err(EntityError::Budget));
    }
}

#[test]
fn unsupported_samples_and_nonfinite_sums_fail_the_entire_read() {
    let (_root, mut pool) = setup();
    let history = EntityHistory::build(OWNER, &[OLD, PEER], BYTES).unwrap();
    let a = define(&mut pool, OLD, &[]);
    let b = define(&mut pool, PEER, &[]);
    let histogram = SampleValue::Histogram(Arc::new(Histogram {
        schema: 0,
        zero_threshold: 0.001,
        sum: 0.0,
        reset_hint: ResetHint::No,
        positive_spans: Vec::new(),
        negative_spans: Vec::new(),
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count: 1,
            zero_count: 1,
            positive_deltas: Vec::new(),
            negative_deltas: Vec::new(),
        },
    }));
    let rows = vec![
        point(a.series_id, 10, 1.0),
        point(a.series_id, 11, f64::NAN),
        point(a.series_id, 12, f64::INFINITY),
        point(a.series_id, 13, f64::from_bits(0x7ff0_0000_0000_0002)),
        (a.series_id, 14, histogram),
        point(a.series_id, 15, f64::MAX),
        point(b.series_id, 15, f64::MAX),
    ];
    write(&mut pool, vec![a, b], rows, true);
    for start in 10..=15 {
        let window = TimeRange::inclusive(start, start.max(11)).unwrap();
        let read = view(&pool, 1, window);
        let q = query(OLD.deployment_uid);
        assert_eq!(
            read.confirmed_deployment_node_groups(&history, q, OWNER, &grant(), 8, 8),
            Err(EntityError::InvalidInput)
        );
    }
}
