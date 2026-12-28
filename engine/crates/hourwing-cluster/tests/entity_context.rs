// SPDX-License-Identifier: Apache-2.0
//! Offline context queries against the ordinary committed tablet reader.

#![forbid(unsafe_code)]

#[path = "entity_context/deployment.rs"]
mod deployment;

use hourwing_cluster::entity_context::{
    ContextBudget, ContextError, ContextGraph, ContextQuery, Coverage, CoverageKind, Direction,
    EntityContext, Limit, Mode, Observation, ObservedPath, Relation,
};
use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::series::entity::{Entity, EntityHistory, EntityScope, PodPlacement};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::sync::Arc;
use std::time::Duration;

type Pool = PersistentTabletPool<CrashFs, SimClock>;
const TABLET: TabletId = TabletId(1);
const METRIC: &str = "http_requests_total";
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    // The same UID text in two different kinds must not collapse a hop.
    deployment_uid: "shared",
    replica_set_uid: "shared",
    pod_uid: "old",
    node_uid: "node-a",
    pod: "checkout-pod",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
const NEW: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-b",
    pod_uid: "new",
    node_uid: "node-b",
    from_ms: 30,
    until_ms: Some(40),
    ..OLD
};
const NODES: &[&str] = &["node-a", "node-b"];

fn range(start: i64, end: i64) -> TimeRange {
    TimeRange::half_open(start, end).unwrap()
}

fn request(anchor: Entity<&str>) -> ContextQuery<'_> {
    ContextQuery {
        tablet: TABLET,
        anchor,
        metric: METRIC,
        window: range(10, 20),
        direction: Direction::Both,
        mode: Mode::Complete,
        budget: ContextBudget::default(),
    }
}

fn history(paths: &[PodPlacement<'_>]) -> EntityHistory {
    EntityHistory::build(OWNER, paths, 1 << 20).unwrap()
}

fn submit(
    pool: &mut Pool,
    scope_id: ScopeId,
    seq: u8,
    series_defs: Vec<SeriesDef>,
    samples: Vec<(SeriesId, i64, SampleValue)>,
) {
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq; 32],
            series_defs,
            samples,
            exemplars: vec![],
        }],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
}

// A physical series may lack a UID label and span several Pod generations.
type Source<'a> = (PodPlacement<'a>, Option<&'a str>, &'a [i64]);

fn store(sources: &[Source<'_>]) -> (Pool, Vec<SeriesId>) {
    let mut pool = Pool::open(
        CrashFs::new(),
        "/entity-context",
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let slots = SlotRange::new(0, 127).unwrap();
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        Epoch::FIRST,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, Epoch::FIRST),
    ))
    .unwrap();
    let mut ids = Vec::new();
    let mut defs = Vec::new();
    let mut samples = Vec::new();
    for (i, &(p, uid, points)) in sources.iter().enumerate() {
        let mut labels = vec![
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("cluster", p.owner.cluster.unwrap()).unwrap(),
            CanonicalLabel::new("instance", p.instance).unwrap(),
            CanonicalLabel::new("namespace", p.owner.namespace).unwrap(),
            CanonicalLabel::new("pod", p.pod).unwrap(),
        ];
        if let Some(value) = uid {
            labels.push(CanonicalLabel::new("pod_uid", value).unwrap());
        }
        labels.push(CanonicalLabel::new("token", format!("private-{i}")).unwrap());
        let (def, fresh) = pool
            .allocate_series(TABLET, p.owner.scope, SlotId(1), labels, OriginSeq::ZERO)
            .unwrap();
        assert!(fresh);
        let id = def.series_id;
        ids.push(id);
        defs.push(def);
        samples.extend(points.iter().map(|&ts| (id, ts, SampleValue::Float(1.0))));
    }
    submit(&mut pool, sources[0].0.owner.scope, 1, defs, samples);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq::FIRST)
        .unwrap();
    (pool, ids)
}

type Link<'a> = (Entity<&'a str>, Relation, Entity<&'a str>);

fn links<'a>(graph: &ContextGraph<'a>, path: &ObservedPath) -> Vec<Link<'a>> {
    path.edges
        .iter()
        .flatten()
        .map(|&i| {
            let edge = graph.edges[i];
            assert_eq!(edge.valid, path.valid);
            assert!(
                (edge.valid.min_ts..=edge.valid.max_ts).contains(&path.observation.timestamp_ms)
            );
            (
                graph.entities[edge.from].identity,
                edge.relation,
                graph.entities[edge.to].identity,
            )
        })
        .collect()
}

fn expected(p: PodPlacement<'_>) -> [Link<'_>; 3] {
    let rs = Entity::ReplicaSet(p.replica_set_uid);
    let pod = Entity::Pod(p.pod_uid);
    [
        (rs, Relation::OwnedBy, Entity::Deployment(p.deployment_uid)),
        (pod, Relation::OwnedBy, rs),
        (pod, Relation::RunsOn, Entity::Node(p.node_uid)),
    ]
}

fn coverage(window: TimeRange, kind: CoverageKind) -> Coverage {
    Coverage { window, kind }
}

#[test]
fn committed_paths_keep_generations_and_gaps_separate_on_one_reused_series() {
    let history = history(&[NEW, OLD]);
    let context = EntityContext::register(OWNER, &history, NODES).unwrap();
    let (pool, ids) = store(&[(OLD, None, &[9, 10, 12, 19, 20, 24, 29, 30, 34, 35, 40])]);
    let mut q = request(Entity::Deployment("shared"));
    q.window = range(12, 35);
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );
    q.mode = Mode::Explore;
    let two = context.query(OWNER, &pool, q).unwrap();
    assert!(two.truncated());
    assert_eq!(two.truncation_reason(), Some(ContextError::MissingIdentity));
    assert_eq!(two.entities.len(), 5);
    assert_eq!(two.edges.len(), 4);
    assert!(two.entities.iter().all(|e| e.hops <= 2));
    assert_eq!(links(&two, &two.paths[0]), expected(OLD)[..2]);
    assert_eq!(links(&two, &two.paths[1]), expected(NEW)[..2]);

    q.budget.max_hops = 3;
    let graph = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(graph.owner, OWNER);
    assert_eq!(graph.tablet, TABLET);
    assert_eq!(
        graph.watermark,
        ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
    );
    assert_eq!(graph.entities.len(), 7);
    assert_eq!(graph.edges.len(), 6);
    assert_eq!(graph.paths.len(), 2);
    for (path, p, valid) in [
        (&graph.paths[0], OLD, range(12, 20)),
        (&graph.paths[1], NEW, range(30, 35)),
    ] {
        assert_eq!(path.valid, valid);
        assert_eq!(
            path.observation,
            Observation {
                timestamp_ms: valid.min_ts,
                series_id: ids[0],
            }
        );
        assert_eq!(links(&graph, path), expected(p));
    }
    assert_eq!(
        graph.resolution_coverage,
        [
            coverage(range(12, 20), CoverageKind::Witnessed),
            coverage(range(20, 30), CoverageKind::MissingIdentity),
            coverage(range(30, 35), CoverageKind::Witnessed),
        ]
    );
    for private in [OLD.pod, OLD.instance, "private-"] {
        assert!(!format!("{graph:?}").contains(private));
    }

    q.anchor = Entity::Pod(OLD.pod_uid);
    let old = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(old.paths.len(), 1);
    assert_eq!(links(&old, &old.paths[0]), expected(OLD));
    assert_eq!(
        old.resolution_coverage[1],
        coverage(range(20, 35), CoverageKind::MissingIdentity)
    );
}

#[test]
fn changing_owner_and_node_at_one_boundary_cannot_create_a_mixed_path() {
    let moved = PodPlacement {
        deployment_uid: "later",
        node_uid: NEW.node_uid,
        from_ms: 20,
        until_ms: Some(30),
        ..OLD
    };
    let history = history(&[moved, OLD]);
    let context = EntityContext::register(OWNER, &history, NODES).unwrap();
    let (pool, _) = store(&[(OLD, None, &[19, 20])]);
    let mut q = request(Entity::ReplicaSet("shared"));
    q.window = range(19, 21);
    let graph = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(graph.paths.len(), 2);
    assert_eq!(graph.paths[0].valid, range(19, 20));
    assert_eq!(graph.paths[1].valid, range(20, 21));
    assert_eq!(links(&graph, &graph.paths[0]), expected(OLD));
    assert_eq!(links(&graph, &graph.paths[1]), expected(moved));
    assert_eq!(
        graph.resolution_coverage,
        [coverage(q.window, CoverageKind::Witnessed)]
    );

    q.anchor = Entity::Pod(OLD.pod_uid);
    q.direction = Direction::Upstream;
    let up = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(links(&up, &up.paths[1]), expected(moved)[..2]);
    q.direction = Direction::Downstream;
    let down = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(links(&down, &down.paths[0]), expected(OLD)[2..]);

    q.anchor = Entity::Node(moved.node_uid);
    q.direction = Direction::Upstream;
    q.budget.max_hops = 4;
    q.mode = Mode::Explore;
    let node = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(node.entities[0].identity, q.anchor);
    assert_eq!(node.paths.len(), 1);
    assert_eq!(node.paths[0].valid, range(20, 21));
    assert_eq!(links(&node, &node.paths[0]), expected(moved));
    assert_eq!(
        node.resolution_coverage[0],
        coverage(range(19, 20), CoverageKind::MissingIdentity)
    );
}

#[test]
fn authorization_is_bound_to_the_issuer_and_node_access_is_explicit() {
    let history = history(&[OLD, NEW]);
    let context = EntityContext::register(OWNER, &history, &["node-a"]).unwrap();
    let (pool, _) = store(&[(OLD, None, &[12, 30])]);
    let mut q = request(Entity::Pod(NEW.pod_uid));
    q.window = range(30, 40);
    assert_eq!(
        EntityContext::default().query(OWNER, &pool, q),
        Err(ContextError::Disabled)
    );
    let visible = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(links(&visible, &visible.paths[0]), expected(NEW)[..2]);
    assert!(!format!("{visible:?}").contains(NEW.node_uid));
    let hidden = EntityContext::register(OWNER, &history, &[]).unwrap();
    let old = hidden
        .query(OWNER, &pool, request(Entity::Pod(OLD.pod_uid)))
        .unwrap();
    assert_eq!(old.paths[0].edges[2], None);

    q.tablet = TabletId(999);
    for node in [NEW.node_uid, "nonexistent"] {
        q.anchor = Entity::Node(node);
        assert_eq!(context.query(OWNER, &pool, q), Err(ContextError::Forbidden));
    }
    q.anchor = Entity::Node(OLD.node_uid);
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::Unavailable)
    );
    for other in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "test",
            ..OWNER
        },
    ] {
        assert_eq!(context.query(other, &pool, q), Err(ContextError::Forbidden));
        let path = PodPlacement {
            owner: other,
            ..OLD
        };
        let wrong = EntityHistory::build(other, &[path], 1 << 20).unwrap();
        let mixed = EntityContext::register(OWNER, &wrong, NODES).unwrap();
        let (foreign, _) = store(&[(path, None, &[12])]);
        let req = request(Entity::Deployment(OLD.deployment_uid));
        assert_eq!(
            mixed.query(OWNER, &foreign, req),
            Err(ContextError::Forbidden)
        );
        assert_eq!(
            context.query(OWNER, &foreign, req),
            Err(ContextError::MissingIdentity)
        );
    }
    for owner in [
        EntityScope {
            scope: ScopeId::PLATFORM,
            ..OWNER
        },
        EntityScope {
            cluster: None,
            ..OWNER
        },
        EntityScope {
            namespace: "*",
            ..OWNER
        },
    ] {
        assert!(matches!(
            EntityContext::register(owner, &history, NODES),
            Err(ContextError::InvalidInput)
        ));
    }
    assert!(matches!(
        EntityContext::register(OWNER, &history, &["*"]),
        Err(ContextError::InvalidInput)
    ));
}

#[test]
fn names_addresses_and_conflicting_uid_labels_cannot_replace_uid_proof() {
    let history = history(&[OLD]);
    let context = EntityContext::register(OWNER, &history, NODES).unwrap();
    let (pool, _) = store(&[(OLD, Some(NEW.pod_uid), &[12])]);
    for alias in [
        Entity::PodName(OLD.pod),
        Entity::Instance(OLD.instance),
        Entity::Pod("*"),
    ] {
        assert_eq!(
            context.query(OWNER, &pool, request(alias)),
            Err(ContextError::InvalidInput)
        );
    }
    let mut q = request(Entity::Pod(OLD.pod_uid));
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );
    q.mode = Mode::Explore;
    let graph = context.query(OWNER, &pool, q).unwrap();
    assert!(graph.paths.is_empty() && graph.entities.is_empty() && graph.edges.is_empty());
    assert_eq!(
        graph.resolution_coverage,
        [coverage(q.window, CoverageKind::MissingIdentity)]
    );

    let (pool, _) = store(&[(OLD, None, &[12])]);
    q.mode = Mode::Complete;
    q.anchor = Entity::Pod(OLD.pod);
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );
    q.anchor = Entity::Pod(OLD.pod_uid);
    q.metric = "another_metric";
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );
}

#[test]
fn a_committed_stale_marker_hides_the_point_until_the_overwrite_commits() {
    let history = history(&[OLD]);
    let context = EntityContext::register(OWNER, &history, NODES).unwrap();
    let (mut pool, ids) = store(&[(OLD, None, &[12])]);
    let q = request(Entity::Pod(OLD.pod_uid));
    let stale = SampleValue::Float(f64::from_bits(hourwing_promql::STALE_NAN));
    submit(&mut pool, OWNER.scope, 2, vec![], vec![(ids[0], 12, stale)]);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    submit(
        &mut pool,
        OWNER.scope,
        3,
        vec![],
        vec![(ids[0], 12, SampleValue::Float(2.0))],
    );
    let before = context.query(OWNER, &pool, q).unwrap();
    assert!(!before.truncated());
    assert_eq!(before.truncation_reason(), None);
    assert_eq!(before.watermark.committed_seq, TabletSeq(2));
    assert!(before.paths.is_empty() && before.entities.is_empty() && before.edges.is_empty());
    assert_eq!(
        before.resolution_coverage,
        [coverage(q.window, CoverageKind::NoObservation)]
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(3))
        .unwrap();
    let after = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(after.watermark.committed_seq, TabletSeq(3));
    assert_eq!(links(&after, &after.paths[0]), expected(OLD));
    assert_eq!(after.paths[0].observation.timestamp_ms, 12);
}

#[test]
fn overlapping_placements_have_union_coverage_but_only_observed_paths() {
    let long = PodPlacement {
        until_ms: None,
        ..OLD
    };
    let short = PodPlacement {
        pod_uid: "sibling",
        pod: "checkout-sibling",
        instance: "192.0.2.9:8080",
        from_ms: 15,
        until_ms: Some(25),
        ..OLD
    };
    let history = history(&[short, long]);
    let context = EntityContext::register(OWNER, &history, NODES).unwrap();
    let (pool, ids) = store(&[
        (long, None, &[35]),
        (short, None, &[19, 20]),
        (short, None, &[16, 19]),
    ]);
    let mut q = request(Entity::Deployment(OLD.deployment_uid));
    q.window = range(5, 30);
    q.mode = Mode::Explore;
    q.budget.max_hops = 3;
    let graph = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(
        graph.resolution_coverage,
        [
            coverage(range(5, 10), CoverageKind::MissingIdentity),
            coverage(range(10, 15), CoverageKind::NoObservation),
            coverage(range(15, 25), CoverageKind::Witnessed),
            coverage(range(25, 30), CoverageKind::NoObservation),
        ]
    );
    assert_eq!(graph.paths.len(), 1);
    assert_eq!(links(&graph, &graph.paths[0]), expected(short));
    assert_eq!(
        graph.paths[0].observation,
        Observation {
            timestamp_ms: 16,
            series_id: ids[2]
        }
    );
    q.window = TimeRange::inclusive(i64::MAX, i64::MAX).unwrap();
    q.mode = Mode::Complete;
    let tail = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(
        tail.resolution_coverage,
        [coverage(q.window, CoverageKind::NoObservation)]
    );
}

#[test]
fn zero_hops_returns_only_the_anchor_and_batched_input_is_still_bounded() {
    let version = PodPlacement {
        until_ms: None,
        ..OLD
    };
    let history = history(&[version]);
    let context = EntityContext::register(OWNER, &history, NODES).unwrap();
    let points: Vec<i64> = (10..110).collect();
    let (pool, _) = store(&[(version, None, &points)]);
    let mut q = request(Entity::ReplicaSet(OLD.replica_set_uid));
    q.window = range(10, 110);
    q.budget = ContextBudget {
        max_hops: 0,
        max_entities: 1,
        max_edges: 0,
        max_fanout: 0,
        max_samples: points.len(),
        ..ContextBudget::default()
    };
    let graph = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(graph.entities.len(), 1);
    assert_eq!(graph.entities[0].identity, q.anchor);
    assert!(graph.edges.is_empty());
    assert_eq!(graph.paths[0].edges, [None; 3]);
    assert_eq!(graph.paths[0].observation.timestamp_ms, 10);

    // Enough for a tiny directory selection, too little for the delivered batch.
    q.mode = Mode::Explore;
    q.budget.max_input_bytes = 4096;
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::Budget(Limit::InputBytes))
    );
    q.budget.max_input_bytes = ContextBudget::MAX.max_input_bytes;
    q.budget.max_output_bytes = std::mem::size_of::<ContextGraph<'_>>() + 64;
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::Budget(Limit::OutputBytes))
    );
}

#[test]
fn shared_hops_are_deduplicated_and_budget_errors_never_return_a_prefix() {
    let sibling = PodPlacement {
        pod_uid: "sibling",
        pod: "checkout-sibling",
        instance: "192.0.2.9:8080",
        ..OLD
    };
    let history = history(&[sibling, OLD]);
    let context = EntityContext::register(OWNER, &history, NODES).unwrap();
    let (pool, _) = store(&[(sibling, None, &[12]), (OLD, None, &[11, 13])]);
    let mut q = request(Entity::Deployment(OLD.deployment_uid));
    let exact = ContextBudget {
        max_hops: 3,
        max_entities: 5,
        max_edges: 5,
        max_fanout: 2,
        max_samples: 3,
        ..ContextBudget::default()
    };
    q.budget = exact;
    let graph = context.query(OWNER, &pool, q).unwrap();
    assert_eq!(graph.entities.len(), 5);
    assert_eq!(graph.edges.len(), 5);
    assert_eq!(graph.paths.len(), 2);
    assert_eq!(graph.paths[0].edges[0], graph.paths[1].edges[0]);
    for (limit, budget) in [
        (
            Limit::Hops,
            ContextBudget {
                max_hops: 5,
                ..exact
            },
        ),
        (
            Limit::Entities,
            ContextBudget {
                max_entities: 4,
                ..exact
            },
        ),
        (
            Limit::Edges,
            ContextBudget {
                max_edges: 4,
                ..exact
            },
        ),
        (
            Limit::Fanout,
            ContextBudget {
                max_fanout: 1,
                ..exact
            },
        ),
        (
            Limit::Samples,
            ContextBudget {
                max_samples: 2,
                ..exact
            },
        ),
        (
            Limit::InputBytes,
            ContextBudget {
                max_input_bytes: 64,
                ..exact
            },
        ),
        (
            Limit::OutputBytes,
            ContextBudget {
                max_output_bytes: 1,
                ..exact
            },
        ),
        (
            Limit::Timeout,
            ContextBudget {
                timeout: Duration::ZERO,
                ..exact
            },
        ),
    ] {
        q.budget = budget;
        assert_eq!(
            context.query(OWNER, &pool, q),
            Err(ContextError::Budget(limit))
        );
    }
    q.budget = exact;
    q.window = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    assert_eq!(
        context.query(OWNER, &pool, q),
        Err(ContextError::Budget(Limit::Window))
    );
}
