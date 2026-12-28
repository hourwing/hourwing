// SPDX-License-Identifier: Apache-2.0
//! Independent oracle: ordinary committed reads of two real local primaries.

#[path = "deployment/watch.rs"]
mod watch;

use super::{expected, range, ContextBudget, ContextError, Limit, METRIC, NEW, NODES, OLD, OWNER};
use hourwing_cluster::entity_context::deployment::{
    DeploymentContext, DeploymentGrant, DeploymentGraph, DeploymentQuery,
};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{EntityScope, PodPlacement};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, Histogram, HistogramCounts,
    NodeWriteBatch, OriginSeq, ReadWatermark, ResetHint, SampleValue, ScopeGroupId, ScopeId,
    SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Route = (TabletId, SlotRange, ReadWatermark);
const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const DAY: i64 = 86_400_000;
const LATENCY: &str = "request_seconds";
const ABSENT: &str = "z_absent";
const PAGE: usize = 24;
const A: Route = (
    TabletId(10),
    SlotRange {
        start: 128,
        end_inclusive: 255,
    },
    ReadWatermark::new(Epoch(3), TabletSeq(2)),
);
const B: Route = (
    TabletId(20),
    SlotRange {
        start: 0,
        end_inclusive: 127,
    },
    ReadWatermark::new(Epoch(7), TabletSeq(1)),
);
const EARLY: PodPlacement<'static> = PodPlacement {
    from_ms: DAY - 10,
    until_ms: Some(DAY + 1),
    ..OLD
};
const LATE: PodPlacement<'static> = PodPlacement {
    from_ms: DAY + 1,
    until_ms: Some(DAY + 3),
    ..NEW
};
const PEER: PodPlacement<'static> = PodPlacement {
    pod_uid: "peer",
    pod: "checkout-peer",
    instance: "192.0.2.9:8080",
    until_ms: LATE.until_ms,
    ..EARLY
};
const REBUILT: PodPlacement<'static> = PodPlacement {
    deployment_uid: "shared-next",
    replica_set_uid: "rs-c",
    pod_uid: "other",
    node_uid: "other-node",
    from_ms: DAY + 4,
    until_ms: None,
    ..EARLY
};
const BATCHES: &[&[PodPlacement<'static>]] = &[&[LATE, PEER], &[REBUILT, EARLY]];

fn grant<'a>(nodes: &'a BTreeSet<&'a str>, metrics: &'a BTreeSet<&'a str>) -> DeploymentGrant<'a> {
    DeploymentGrant {
        owner: OWNER,
        scope_group: GROUP,
        deployment_uid: EARLY.deployment_uid,
        window: range(0, DAY * 2),
        routes: &[B, A],
        allowed_nodes: nodes,
        allowed_metrics: metrics,
    }
}

fn request() -> DeploymentQuery<'static> {
    DeploymentQuery {
        deployment_uid: EARLY.deployment_uid,
        metrics: &[LATENCY, METRIC],
        window: range(DAY - 2, DAY + 5),
        budget: ContextBudget {
            max_hops: 3,
            ..ContextBudget::default()
        },
    }
}

fn define(pool: &mut Pool, route: Route, path: PodPlacement<'_>, bad_node: bool) -> SeriesDef {
    let metric = if route == A { METRIC } else { LATENCY };
    let mut labels = vec![
        CanonicalLabel::new("__name__", metric).unwrap(),
        CanonicalLabel::new("cluster", OWNER.cluster.unwrap()).unwrap(),
        CanonicalLabel::new("instance", path.instance).unwrap(),
        CanonicalLabel::new("namespace", OWNER.namespace).unwrap(),
    ];
    if bad_node {
        labels.push(CanonicalLabel::new("node_uid", EARLY.node_uid).unwrap());
    }
    labels.push(CanonicalLabel::new("pod", path.pod).unwrap());
    let (def, fresh) = pool
        .allocate_series(
            route.0,
            OWNER.scope,
            SlotId(route.1.start),
            labels,
            OriginSeq::ZERO,
        )
        .unwrap();
    assert!(fresh);
    def
}

fn write(
    pool: &mut Pool,
    (tablet_id, _, cut): Route,
    seq: u64,
    defs: Vec<SeriesDef>,
    samples: Vec<(SeriesId, i64, SampleValue)>,
) {
    let starts = vec![DAY - 5; samples.len()];
    let batch = TabletWriteSubBatch {
        tablet_id,
        epoch: cut.epoch,
        scope_id: OWNER.scope,
        sub_batch_id: SubBatchId((u128::from(tablet_id.0) << 64) | u128::from(seq)),
        payload_sha256: [seq as u8; 32],
        series_defs: defs,
        samples,
        exemplars: vec![],
    };
    let result = pool.submit_node_write_batch_with_starts(
        NodeWriteBatch {
            sub_batches: vec![batch],
        },
        &[starts],
    );
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
    if seq <= cut.committed_seq.0 {
        pool.advance_committed_seq(tablet_id, cut.epoch, TabletSeq(seq))
            .unwrap();
    }
}

fn fixture(conflict: bool) -> (tempfile::TempDir, Pool, SeriesId, SeriesId) {
    fixture_with_latency(if conflict { EARLY } else { PEER }, conflict)
}

fn fixture_with_latency(
    target: PodPlacement<'_>,
    conflict: bool,
) -> (tempfile::TempDir, Pool, SeriesId, SeriesId) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    for (id, slots, wm) in [A, B] {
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
    let a = define(&mut pool, A, EARLY, false);
    let x = a.series_id;
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let values = [
        (DAY - 3, 99.0), // Outside the request.
        (DAY - 2, 1.0),
        (DAY - 1, f64::NAN), // Ordinary NaN is not a staleness marker.
        (DAY, 2.0),
        (DAY + 1, stale),
        (DAY + 2, 0.0),
        (DAY + 3, 99.0), // No placement.
        (DAY + 4, 99.0), // Same socket, another Deployment.
    ];
    write(
        &mut pool,
        A,
        1,
        vec![a],
        values
            .into_iter()
            .map(|(t, v)| (x, t, SampleValue::Float(v)))
            .collect(),
    );
    write(
        &mut pool,
        A,
        2,
        vec![],
        vec![(x, DAY, SampleValue::Float(9.0))],
    );
    let b = define(&mut pool, B, target, conflict);
    let y = b.series_id;
    let marker = SampleValue::Histogram(Arc::new(Histogram {
        schema: 0,
        zero_threshold: 0.0,
        sum: stale,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 0,
            zero_count: 0,
            positive_deltas: vec![],
            negative_deltas: vec![],
        },
    }));
    write(
        &mut pool,
        B,
        1,
        vec![b],
        vec![
            (y, DAY - 1, marker),
            (y, DAY + 1, SampleValue::Float(3.0)),
            (y, DAY + 1, SampleValue::Float(4.0)),
            (y, DAY + 2, SampleValue::Float(5.0)),
        ],
    );
    // Durable but uncommitted overwrite must not hide the last witness.
    write(
        &mut pool,
        B,
        2,
        vec![],
        vec![(y, DAY + 2, SampleValue::Float(stale))],
    );
    (root, pool, x, y)
}

#[test]
fn every_three_hop_witness_matches_an_ordinary_committed_winner() {
    let (_root, pool, x, y) = fixture(false);
    assert_eq!(x.local(), y.local());
    assert_ne!(x.slot(), y.slot());
    let nodes = BTreeSet::from([EARLY.node_uid, LATE.node_uid]);
    let metrics = BTreeSet::from([METRIC, LATENCY]);
    let q = request();
    let graph = {
        let context =
            DeploymentContext::register(&pool, grant(&nodes, &metrics), BATCHES, PAGE).unwrap();
        let names = [LATENCY.to_string(), METRIC.to_string()];
        context
            .query(
                OWNER,
                DeploymentQuery {
                    metrics: &[&names[0], &names[1]],
                    ..q
                },
            )
            .unwrap()
    }; // Neither the temporary paged reader nor the request backs this graph.
    assert_eq!(graph.owner, OWNER);
    assert_eq!(graph.scope_group, GROUP);
    assert_eq!(graph.deployment_uid, EARLY.deployment_uid);
    assert_eq!(graph.window, q.window);
    assert_eq!(graph.history_gaps, [range(DAY + 3, DAY + 5)]);
    assert_eq!(graph.entities.len(), 8);
    assert_eq!(graph.edges.len(), 12);
    assert_scans(&graph, &[3, 4]);
    let before = range(DAY - 2, DAY);
    assert_winners(&pool, [x, y], &graph, 6, |id, t| {
        if t >= DAY + 3 {
            return None;
        }
        Some(if id == y {
            (PEER, range(DAY, DAY + 3))
        } else if t < DAY {
            (EARLY, before)
        } else if t == DAY {
            (EARLY, range(DAY, DAY + 1))
        } else {
            (LATE, range(DAY + 1, DAY + 3))
        })
    });
}

fn assert_scans(graph: &DeploymentGraph<'_>, stale: &[usize]) {
    assert_eq!(graph.scans.len(), 8);
    let before = range(DAY - 2, DAY);
    let after = range(DAY, DAY + 5);
    for (i, scan) in graph.scans.iter().enumerate() {
        let route = if i % 4 < 2 { A } else { B };
        assert_eq!((scan.tablet_id, scan.slots, scan.watermark), route);
        assert_eq!(scan.window, if i < 4 { before } else { after });
        assert_eq!(scan.metric, [METRIC, LATENCY][i % 2]);
        assert_eq!(scan.empty_read(), matches!(i, 1 | 2 | 5 | 6));
        assert_eq!(scan.stale_samples, usize::from(stale.contains(&i)));
    }
}

fn assert_winners(
    pool: &Pool,
    [x, y]: [SeriesId; 2],
    graph: &DeploymentGraph<'_>,
    count: usize,
    at: impl Fn(SeriesId, i64) -> Option<(PodPlacement<'static>, TimeRange)>,
) {
    let mut winners = Vec::new();
    for (route, id, metric) in [(A, x, METRIC), (B, y, LATENCY)] {
        let view = pool.open_read_view(route.0, OWNER.scope, route.2).unwrap();
        for row in view.query_series_samples(id, graph.window).unwrap() {
            let t = row.timestamp_ms;
            if id == y && t == DAY - 1 {
                assert!(matches!(row.value, SampleValue::Histogram(h) if h.is_stale()));
                continue;
            }
            if id == x && t == DAY + 1 {
                assert!(
                    matches!(row.value, SampleValue::Float(v) if v.to_bits() == hourwing_promql::STALE_NAN)
                );
                continue;
            }
            if id == x && t == DAY {
                assert_eq!(row.origin.tablet_seq, 2);
            }
            if let Some((version, valid)) = at(id, t) {
                winners.push((route, metric, version, valid, row));
            }
        }
    }
    winners.sort_unstable_by_key(|(route, _, _, _, row)| {
        (
            row.timestamp_ms >= DAY,
            route.0,
            row.series_id,
            row.timestamp_ms,
        )
    });
    let observed: Vec<_> = graph
        .scans
        .iter()
        .flat_map(|scan| scan.paths.iter().map(move |point| (scan, point)))
        .collect();
    assert_eq!(winners.len(), count);
    assert_eq!(observed.len(), winners.len());
    for ((scan, point), (route, metric, version, valid, row)) in observed.into_iter().zip(winners) {
        assert_eq!(
            (scan.tablet_id, scan.watermark, scan.metric),
            (route.0, route.2, metric)
        );
        assert_eq!(point.origin, row.origin);
        assert_eq!(point.start_timestamp_ms, row.start_timestamp_ms);
        assert_eq!(point.path.observation.timestamp_ms, row.timestamp_ms);
        assert_eq!(point.path.observation.series_id, row.series_id);
        assert_eq!(point.path.valid, valid);
        let links = point.path.edges.map(|index| {
            let edge = graph.edges[index.unwrap()];
            assert_eq!(edge.valid, valid);
            (
                graph.entities[edge.from].identity,
                edge.relation,
                graph.entities[edge.to].identity,
            )
        });
        assert_eq!(links, expected(version));
    }
}

#[test]
fn empty_scans_stale_markers_and_missing_history_are_independent() {
    let (_root, pool, _, _) = fixture(false);
    let nodes = NODES.iter().copied().collect();
    let metrics = BTreeSet::from([ABSENT, METRIC, LATENCY]);
    let policy = grant(&nodes, &metrics);
    let context = DeploymentContext::register(&pool, policy, BATCHES, PAGE).unwrap();
    let mut q = request();
    q.metrics = &[ABSENT];
    q.window = range(DAY - 2, DAY + 3);
    let empty = context.query(OWNER, q).unwrap();
    assert_eq!(empty.scans.len(), 4);
    assert!(empty.scans.iter().all(|s| s.empty_read()));
    assert!(empty.entities.is_empty() && empty.edges.is_empty());
    assert!(empty.history_gaps.is_empty());

    q.metrics = &[METRIC, LATENCY];
    let missing = DeploymentContext::register(&pool, policy, &[], PAGE)
        .unwrap()
        .query(OWNER, q)
        .unwrap();
    assert_eq!(missing.history_gaps, [q.window]);
    assert!(missing.scans.iter().all(|s| s.empty_read()));
    assert!(missing.entities.is_empty() && missing.edges.is_empty());

    for (metric, t) in [(METRIC, DAY + 1), (LATENCY, DAY - 1)] {
        let stale = context
            .query(
                OWNER,
                DeploymentQuery {
                    metrics: &[metric],
                    window: range(t, t + 1),
                    ..q
                },
            )
            .unwrap();
        assert!(stale.history_gaps.is_empty());
        assert_eq!(
            stale.scans.iter().map(|s| s.stale_samples).sum::<usize>(),
            1
        );
        assert!(stale.scans.iter().all(|s| s.paths.is_empty()));
        assert!(stale.entities.is_empty() && stale.edges.is_empty());
    }
}

#[test]
fn only_the_host_can_grant_scope_deployment_metrics_nodes_and_routes() {
    let (_root, pool, _, _) = fixture(false);
    let nodes = NODES.iter().copied().collect();
    let metrics = BTreeSet::from([METRIC, LATENCY]);
    let policy = grant(&nodes, &metrics);
    let q = request();
    let disabled = DeploymentContext::<RealFs, SimClock>::default();
    assert_eq!(disabled.query(OWNER, q), Err(ContextError::Disabled));
    let context = DeploymentContext::register(&pool, policy, BATCHES, PAGE).unwrap();
    for caller in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            namespace: "elsewhere",
            ..OWNER
        },
        EntityScope {
            cluster: None,
            ..OWNER
        },
    ] {
        assert_eq!(context.query(caller, q), Err(ContextError::Forbidden));
    }
    for denied in [
        DeploymentQuery {
            deployment_uid: "share",
            ..q
        },
        DeploymentQuery {
            deployment_uid: REBUILT.deployment_uid,
            ..q
        },
        DeploymentQuery {
            metrics: &[METRIC, ABSENT],
            ..q
        },
        DeploymentQuery {
            window: range(-1, 1),
            ..q
        },
    ] {
        assert_eq!(context.query(OWNER, denied), Err(ContextError::Forbidden));
    }
    let restricted = BTreeSet::from([EARLY.node_uid]);
    let restricted = DeploymentContext::register(
        &pool,
        DeploymentGrant {
            allowed_nodes: &restricted,
            ..policy
        },
        BATCHES,
        PAGE,
    )
    .unwrap();
    // No points on the denied node for LATENCY, but its overlapping
    // placement still requires an explicit grant.
    let latency = DeploymentQuery {
        metrics: &[LATENCY],
        ..q
    };
    assert_eq!(
        restricted.query(OWNER, latency),
        Err(ContextError::Forbidden)
    );
    assert!(restricted
        .query(
            OWNER,
            DeploymentQuery {
                window: range(DAY - 1, DAY + 1),
                ..latency
            }
        )
        .is_ok());

    let old = (A.0, A.1, ReadWatermark::new(A.2.epoch, TabletSeq::FIRST));
    for routes in [[B, old], [A, A]] {
        let bad = DeploymentContext::register(
            &pool,
            DeploymentGrant {
                routes: &routes,
                ..policy
            },
            BATCHES,
            PAGE,
        )
        .unwrap();
        assert_eq!(bad.query(OWNER, q), Err(ContextError::InvalidInput));
    }
}

#[test]
fn conflicting_last_metric_on_last_tablet_cannot_return_a_prefix() {
    let (_root, pool, _, _) = fixture(true);
    let nodes = NODES.iter().copied().collect();
    let metrics = BTreeSet::from([METRIC, LATENCY]);
    let policy = grant(&nodes, &metrics);
    let context = DeploymentContext::register(&pool, policy, BATCHES, PAGE).unwrap();
    let q = request();
    let good = context
        .query(
            OWNER,
            DeploymentQuery {
                metrics: &[METRIC],
                ..q
            },
        )
        .unwrap();
    assert!(!good.edges.is_empty());
    let early = DeploymentQuery {
        window: range(DAY - 2, DAY + 1),
        ..q
    };
    assert!(context.query(OWNER, early).is_ok());
    assert_eq!(
        context.query(OWNER, q),
        Err(ContextError::ConflictingHistory)
    );

    let overlap = PodPlacement {
        from_ms: DAY,
        ..LATE
    };
    let batches: &[&[PodPlacement<'_>]] = &[&[EARLY], &[overlap]];
    let ambiguous = DeploymentContext::register(&pool, policy, batches, PAGE)
        .unwrap()
        .query(OWNER, q);
    assert_eq!(ambiguous, Err(ContextError::ConflictingHistory));
}

#[test]
fn budgets_cover_all_days_tablets_metrics_and_stale_points() {
    let (_root, pool, _, _) = fixture(false);
    let nodes = NODES.iter().copied().collect();
    let metrics = BTreeSet::from([METRIC, LATENCY]);
    let context =
        DeploymentContext::register(&pool, grant(&nodes, &metrics), BATCHES, PAGE).unwrap();
    let q = request();
    let exact = ContextBudget {
        max_entities: 8,
        max_edges: 12,
        max_fanout: 3,
        max_samples: 8,
        ..q.budget
    };
    let run = |budget| context.query(OWNER, DeploymentQuery { budget, ..q });
    let full = run(exact).unwrap();
    // Even the live records alone (without strings or spare capacity) must
    // fit in one output allowance shared by every receipt and witness.
    use std::mem::size_of_val;
    let records = size_of_val(&full)
        + size_of_val(full.entities.as_slice())
        + size_of_val(full.edges.as_slice())
        + size_of_val(full.scans.as_slice())
        + full
            .scans
            .iter()
            .map(|s| size_of_val(s.paths.as_slice()))
            .sum::<usize>();
    for (limit, budget) in [
        (Limit::Hops, ContextBudget::default()),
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
                max_entities: 7,
                ..exact
            },
        ),
        (
            Limit::Edges,
            ContextBudget {
                max_edges: 11,
                ..exact
            },
        ),
        (
            Limit::Fanout,
            ContextBudget {
                max_fanout: 2,
                ..exact
            },
        ),
        (
            Limit::Samples,
            ContextBudget {
                max_samples: 0,
                ..exact
            },
        ),
        (
            Limit::InputBytes,
            ContextBudget {
                max_input_bytes: 1,
                ..exact
            },
        ),
        (
            Limit::OutputBytes,
            ContextBudget {
                max_output_bytes: records - 1,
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
        assert_eq!(run(budget), Err(ContextError::Budget(limit)));
    }
    // Six live winners plus two stale winners. Either metric alone fits.
    let short = ContextBudget {
        max_samples: 7,
        ..exact
    };
    for metric in [METRIC, LATENCY] {
        assert!(context
            .query(
                OWNER,
                DeploymentQuery {
                    metrics: &[metric],
                    budget: short,
                    ..q
                }
            )
            .is_ok());
    }
    assert!(matches!(run(short), Err(ContextError::Budget(_))));
    assert_eq!(
        context.query(
            OWNER,
            DeploymentQuery {
                window: range(0, DAY + 1),
                ..q
            }
        ),
        Err(ContextError::Budget(Limit::Window))
    );
}
