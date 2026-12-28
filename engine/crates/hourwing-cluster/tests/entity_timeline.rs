// SPDX-License-Identifier: Apache-2.0
//! Real dual-index Kubernetes import and committed tablet reads, offline.

#![forbid(unsafe_code)]

#[path = "../examples/kube_entity_history/import.rs"]
mod import;

use hourwing_cluster::entity_context::timeline::{
    Change, EntityTimeline, Evidence, Interval, Phase, Reading, TimelineAnchor, TimelineGrant,
    TimelineQuery, MAX_CALLS,
};
use hourwing_cluster::entity_context::{
    ContextBudget, ContextError, ContextQuery, Coverage, CoverageKind, Direction, EntityContext,
    Limit, Mode, Observation,
};
use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::entity_events::{ChangeKind, PodHistory};
use hourwing_tablet_contract::series::entity::{Entity, EntityHistory, EntityScope};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

type Pool = PersistentTabletPool<CrashFs, SimClock>;
const TABLET: TabletId = TabletId(1);
const METRIC: &str = "http_requests_total";
const POD: &str = "checkout-pod";
const IP: &str = "192.0.2.8:8080";
const PODS: &[&str] = &["pod-a", "pod-b"];
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const GRANT: TimelineGrant<'static> = TimelineGrant {
    owner: OWNER,
    tablet: TABLET,
    metric: METRIC,
    window: TimeRange {
        min_ts: 0,
        max_ts: 90_000_000,
    },
    allowed_pods: PODS,
    allowed_nodes: &["node-a", "node-b"],
};
const SHOTS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const BYTES: usize = 1 << 20;

fn range(start: i64, end: i64) -> TimeRange {
    TimeRange::half_open(start, end).unwrap()
}

fn request(start: i64, end: i64) -> TimelineQuery<'static> {
    TimelineQuery {
        anchor: TimelineAnchor::Deployment("deployment-a"),
        window: range(start, end),
        mode: Mode::Explore,
        budget: ContextBudget::default(),
        max_calls: MAX_CALLS,
    }
}

fn load(shots: &[Value]) -> (EntityHistory, PodHistory) {
    let data = serde_json::to_vec(shots).unwrap();
    let (paths, history) = import::import_history(OWNER, &data, BYTES, Some(BYTES)).unwrap();
    (paths, history.unwrap())
}

// Keep the Deployment UID across the rollout. The example's empty capture,
// replaced ReplicaSet, Pod, Node and reused name/socket stay intact.
fn rollout() -> Vec<Value> {
    let mut shots: Vec<Value> = serde_json::from_slice(SHOTS).unwrap();
    for shot in &mut shots[..2] {
        shot["objects"][0]["status"]["phase"] = json!("Running");
    }
    for shot in &mut shots[3..] {
        shot["objects"][0]["status"]["phase"] = json!("Pending");
        shot["objects"][1]["metadata"]["ownerReferences"][0]["uid"] = json!("deployment-a");
        shot["objects"][2]["metadata"]["uid"] = json!("deployment-a");
    }
    shots
}

fn submit(
    pool: &mut Pool,
    seq: u8,
    series_defs: Vec<SeriesDef>,
    samples: Vec<(SeriesId, i64, SampleValue)>,
) {
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq; 32],
            series_defs,
            samples,
            exemplars: vec![],
        }],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
}

type Scrape<'a> = (&'a str, &'a str, &'a [(&'a str, &'a str)], &'a [i64]);

fn store(scrapes: &[Scrape<'_>]) -> (Pool, Vec<SeriesId>) {
    let mut pool = Pool::open(
        CrashFs::new(),
        "/entity-timeline",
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
    for &(name, instance, extra, times) in scrapes {
        let mut labels = vec![
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("cluster", "east").unwrap(),
            CanonicalLabel::new("instance", instance).unwrap(),
            CanonicalLabel::new("namespace", "prod").unwrap(),
            CanonicalLabel::new("pod", name).unwrap(),
        ];
        for &(key, value) in extra {
            labels.push(CanonicalLabel::new(key, value).unwrap());
        }
        let (def, fresh) = pool
            .allocate_series(TABLET, OWNER.scope, SlotId(1), labels, OriginSeq::ZERO)
            .unwrap();
        assert!(fresh);
        let id = def.series_id;
        ids.push(id);
        defs.push(def);
        samples.extend(times.iter().map(|&t| (id, t, SampleValue::Float(1.0))));
    }
    submit(&mut pool, 1, defs, samples);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq::FIRST)
        .unwrap();
    (pool, ids)
}

fn interval(start: i64, end: i64, evidence: Evidence<'_>) -> Interval<'_> {
    Interval {
        window: range(start, end),
        evidence,
    }
}

#[test]
fn rollout_uses_one_real_watermark_and_never_bridges_an_empty_snapshot() {
    let (paths, history) = load(&rollout());
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    // A single UID-less physical series spans both generations and the gap.
    let (mut pool, ids) = store(&[(POD, IP, &[], &[12, 19, 20, 25, 29, 40])]);
    let id = ids[0];
    submit(
        &mut pool,
        2,
        vec![],
        vec![(id, 30, SampleValue::Float(2.0))],
    );
    let mut q = request(11, 40);
    let first = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(
        first.watermark,
        ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
    );
    assert_eq!(
        first.truncation_reason(),
        Some(ContextError::MissingIdentity)
    );
    assert_eq!(first.pods.len(), 2);
    let (old, new) = (&first.pods[0], &first.pods[1]);
    assert_eq!((old.pod_uid, new.pod_uid), ("pod-a", "pod-b"));
    assert_eq!(
        old.intervals,
        [
            interval(
                11,
                20,
                Evidence::Witnessed {
                    point: Observation {
                        timestamp_ms: 12,
                        series_id: id
                    },
                    phase: Some(Phase::Running),
                    deployment_uid: Some("deployment-a"),
                    replica_set_uid: Some("rs-a"),
                    node_uid: None,
                }
            ),
            interval(20, 40, Evidence::UnknownAttributes),
        ]
    );
    assert_eq!(
        new.intervals,
        [
            interval(11, 30, Evidence::UnknownAttributes),
            interval(30, 40, Evidence::NoSample),
        ]
    );
    assert_eq!(old.changes, new.changes);
    assert_eq!(old.changes.len(), 2);
    for (change, kind) in old
        .changes
        .iter()
        .zip([ChangeKind::PodNameReused, ChangeKind::InstanceReused])
    {
        assert_eq!(
            *change,
            Change {
                kind,
                before: Reading {
                    bounds: range(20, 22),
                    pod_uid: "pod-a",
                    phase: Some(Phase::Running),
                },
                after: Reading {
                    bounds: range(29, 31),
                    pod_uid: "pod-b",
                    phase: Some(Phase::Pending),
                },
                skipped_snapshots: true,
            }
        );
    }
    for secret in [IP, POD, "node-a", "node-b", "p-a", "p-b"] {
        assert!(!format!("{first:?}").contains(secret));
    }
    q.mode = Mode::Complete;
    assert_eq!(
        reader.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    q.mode = Mode::Explore;
    q.window = range(30, 31);
    q.budget.max_hops = 3;
    let last = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(last.watermark.committed_seq, TabletSeq(2));
    assert_eq!(
        last.pods[0].intervals,
        [interval(30, 31, Evidence::UnknownAttributes)]
    );
    assert_eq!(
        last.pods[1].intervals,
        [interval(
            30,
            31,
            Evidence::Witnessed {
                point: Observation {
                    timestamp_ms: 30,
                    series_id: id
                },
                phase: Some(Phase::Pending),
                deployment_uid: Some("deployment-a"),
                replica_set_uid: Some("rs-b"),
                node_uid: Some("node-b"),
            }
        )]
    );
}

#[test]
fn an_observed_phase_change_at_the_sample_millisecond_needs_a_right_witness() {
    let source = rollout().remove(0);
    let mut shots: Vec<_> = [
        (9, "z", "Pending"),
        (20, "z", "Pending"),
        (29, "a", "Running"),
        (40, "a", "Running"),
    ]
    .into_iter()
    .map(|(start, version, phase)| {
        let mut shot = source.clone();
        shot["requested_ms"] = json!(start);
        shot["received_ms"] = json!(start + 1);
        shot["objects"][0]["metadata"]["resourceVersion"] = json!(version);
        shot["objects"][0]["status"]["phase"] = json!(phase);
        shot
    })
    .collect();
    let (pool, ids) = store(&[(POD, IP, &[], &[19, 20, 21, 29, 30, 31, 40])]);
    let mut q = request(19, 32);
    q.anchor = TimelineAnchor::Pods(&["pod-a"]);
    q.budget.max_hops = 0;
    let (paths, history) = load(&shots);
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let answer = reader.query(OWNER, &pool, q).unwrap();
    let pod = &answer.pods[0];
    let witnessed = |timestamp_ms, phase| Evidence::Witnessed {
        point: Observation {
            timestamp_ms,
            series_id: ids[0],
        },
        phase: Some(phase),
        deployment_uid: None,
        replica_set_uid: None,
        node_uid: None,
    };
    assert_eq!(
        pod.intervals,
        [
            interval(19, 20, witnessed(19, Phase::Pending)),
            interval(20, 30, Evidence::UnknownAttributes),
            interval(30, 32, witnessed(30, Phase::Running)),
        ]
    );
    assert_eq!(pod.changes.len(), 1);
    let change = pod.changes[0];
    assert_eq!(change.kind, ChangeKind::Attributes);
    assert_eq!(change.before.bounds, range(20, 22));
    assert_eq!(change.after.bounds, range(29, 31));
    assert_eq!(change.before.phase, Some(Phase::Pending));
    assert_eq!(change.after.phase, Some(Phase::Running));
    for hidden in ["node-a", "deployment-a", "rs-a", POD, IP] {
        assert!(!format!("{pod:?}").contains(hidden));
    }

    // The exact same read difference is still evidence after removing the
    // right confirmation. Even a committed point at 30 is now unassignable.
    shots.pop();
    let (paths, history) = load(&shots);
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    q.window = range(30, 31);
    let unresolved = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(unresolved.pods[0].changes, [change]);
    assert_eq!(
        unresolved.pods[0].intervals,
        [interval(30, 31, Evidence::UnknownAttributes)]
    );
}

fn concurrent() -> (EntityHistory, PodHistory) {
    let mut shots = rollout();
    shots.truncate(2);
    for shot in &mut shots {
        let mut peer = shot["objects"][0].clone();
        let mut binding = shot["confirmed_bindings"][0].clone();
        for item in [&mut peer, &mut binding] {
            item["metadata"]["name"] = json!("peer");
            item["metadata"]["uid"] = json!("pod-b");
        }
        peer["status"]["podIP"] = json!("192.0.2.9");
        peer["status"]["phase"] = json!("Pending");
        shot["objects"].as_array_mut().unwrap().push(peer);
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
    }
    load(&shots)
}

#[test]
fn a_fully_witnessed_deployment_cannot_mask_an_empty_or_conflicting_sibling() {
    let (paths, history) = concurrent();
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let (pool, _) = store(&[
        (POD, IP, &[], &[14]),
        ("peer", "192.0.2.9:8080", &[], &[21]),
    ]);
    let mut q = request(10, 20);
    q.mode = Mode::Complete;
    let union = EntityContext::register(OWNER, &paths, &[])
        .unwrap()
        .query(
            OWNER,
            &pool,
            ContextQuery {
                anchor: Entity::Deployment("deployment-a"),
                tablet: TABLET,
                metric: METRIC,
                window: q.window,
                direction: Direction::Downstream,
                mode: Mode::Complete,
                budget: q.budget,
            },
        )
        .unwrap();
    assert_eq!(
        union.resolution_coverage,
        [Coverage {
            window: q.window,
            kind: CoverageKind::Witnessed,
        }]
    );
    let actual = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(actual.truncation_reason(), None);
    assert!(matches!(
        actual.pods[0].intervals[0].evidence,
        Evidence::Witnessed { .. }
    ));
    assert_eq!(
        actual.pods[1].intervals,
        [interval(10, 20, Evidence::NoSample)]
    );

    // Both exact UID labels must agree even when all other labels match.
    let (pool, _) = store(&[
        (POD, IP, &[], &[14]),
        (
            "peer",
            "192.0.2.9:8080",
            &[("pod_uid", "pod-b"), ("uid", "pod-a")],
            &[14],
        ),
    ]);
    assert_eq!(
        reader.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );
    q.mode = Mode::Explore;
    let partial = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(
        partial.pods[1].intervals,
        [interval(10, 20, Evidence::NoSeries)]
    );
    assert!(partial.pods[1].truncated());
}

#[test]
fn original_capture_cannot_reassign_a_retired_uid_or_invent_an_absent_phase() {
    let (paths, history) = import::import_history(OWNER, SHOTS, BYTES, Some(BYTES)).unwrap();
    let history = history.unwrap();
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let (pool, _) = store(&[(POD, IP, &[("pod_uid", "pod-a")], &[19, 30])]);
    let mut q = request(19, 31);
    q.anchor = TimelineAnchor::Pods(PODS);
    let answer = reader.query(OWNER, &pool, q).unwrap();
    assert!(matches!(
        answer.pods[0].intervals[0].evidence,
        Evidence::Witnessed { phase: None, .. }
    ));
    assert!(answer.pods[0].truncated());
    assert_eq!(
        answer.pods[1].intervals,
        [
            interval(19, 30, Evidence::UnknownAttributes),
            interval(30, 31, Evidence::NoSeries),
        ]
    );
    assert_eq!(answer.pods[0].changes.len(), 2);
    q.anchor = TimelineAnchor::Deployment("deployment-a");
    let filtered = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(
        filtered.pods[1].intervals,
        [interval(19, 31, Evidence::UnknownAttributes)]
    );
    assert!(filtered.pods.iter().all(|p| p.changes.is_empty()));

    // A different placement index cannot certify the same UID at different times.
    let mut shots = rollout();
    shots[0]["received_ms"] = json!(11);
    let other =
        import::import_snapshots(OWNER, &serde_json::to_vec(&shots).unwrap(), BYTES).unwrap();
    let mismatched = EntityTimeline::register(GRANT, &other, &history).unwrap();
    q.window = range(10, 20);
    assert_eq!(
        mismatched.query(OWNER, &pool, q),
        Err(ContextError::ConflictingHistory)
    );
}

#[test]
fn scope_roster_and_hops_apply_to_all_projected_evidence() {
    let (paths, history) = load(&rollout());
    let grant = TimelineGrant {
        allowed_nodes: &["node-a"],
        ..GRANT
    };
    let reader = EntityTimeline::register(grant, &paths, &history).unwrap();
    let (pool, _) = store(&[(POD, IP, &[], &[12, 30])]);
    let mut q = request(10, 40);
    assert_eq!(
        EntityTimeline::default().query(OWNER, &pool, q),
        Err(ContextError::Disabled)
    );
    for caller in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "staging",
            ..OWNER
        },
    ] {
        assert_eq!(reader.query(caller, &pool, q), Err(ContextError::Forbidden));
        let other = PodHistory::build(caller, &[], BYTES).unwrap();
        let mixed = EntityTimeline::register(grant, &paths, &other).unwrap();
        assert_eq!(mixed.query(OWNER, &pool, q), Err(ContextError::Forbidden));
    }
    assert_eq!(
        reader.query(OWNER, &pool, request(-1, 40)),
        Err(ContextError::Forbidden)
    );
    q.budget.max_hops = 1;
    assert_eq!(
        reader.query(OWNER, &pool, q),
        Err(ContextError::Budget(Limit::Hops))
    );
    q.budget.max_hops = 3;
    let full = reader.query(OWNER, &pool, q).unwrap();
    assert!(matches!(
        full.pods[0].intervals[0].evidence,
        Evidence::Witnessed {
            node_uid: Some("node-a"),
            ..
        }
    ));
    for hidden in ["node-b", POD, IP, "n-b", "p-b"] {
        assert!(!format!("{full:?}").contains(hidden));
    }
    let limited = EntityTimeline::register(
        TimelineGrant {
            allowed_pods: &["pod-b"],
            allowed_nodes: &[],
            ..grant
        },
        &paths,
        &history,
    )
    .unwrap();
    let only = limited.query(OWNER, &pool, q).unwrap();
    assert_eq!(only.pods.len(), 1);
    assert!(only.pods[0].changes.is_empty());
    for hidden in ["pod-a", "node-a", "node-b", POD, IP] {
        assert!(!format!("{only:?}").contains(hidden));
    }
    q.anchor = TimelineAnchor::Pods(PODS);
    assert_eq!(limited.query(OWNER, &pool, q), Err(ContextError::Forbidden));
    q.anchor = TimelineAnchor::Pods(&[POD]);
    assert_eq!(reader.query(OWNER, &pool, q), Err(ContextError::Forbidden));
    q.anchor = TimelineAnchor::Pods(&["pod-b", "pod-b"]);
    assert_eq!(
        reader.query(OWNER, &pool, q),
        Err(ContextError::InvalidInput)
    );
    q.anchor = TimelineAnchor::Pods(&["pod-b"]);
    assert!(reader.query(OWNER, &pool, q).unwrap().pods[0]
        .changes
        .is_empty());
}

#[test]
fn an_exact_metric_and_grant_window_bound_even_the_earlier_side_of_a_change() {
    let mut shots = rollout();
    for shot in &mut shots[3..] {
        // The importer accepts a status string. Never echo arbitrary text.
        shot["objects"][0]["status"]["phase"] = json!("node-b");
    }
    let (paths, history) = load(&shots);
    let (pool, _) = store(&[(POD, IP, &[], &[30])]);
    let grant = TimelineGrant {
        allowed_nodes: &[],
        window: range(29, 40),
        ..GRANT
    };
    let reader = EntityTimeline::register(grant, &paths, &history).unwrap();
    let mut q = request(30, 31);
    q.anchor = TimelineAnchor::Pods(PODS);
    let answer = reader.query(OWNER, &pool, q).unwrap();
    assert!(answer.pods.iter().all(|p| p.changes.is_empty()));
    assert!(!format!("{answer:?}").contains("node-b"));
    assert!(matches!(
        answer.pods[1].intervals[0].evidence,
        Evidence::Witnessed { phase: None, .. }
    ));
    assert!(answer.pods[1].truncated());

    let other = EntityTimeline::register(
        TimelineGrant {
            metric: "another_metric",
            ..grant
        },
        &paths,
        &history,
    )
    .unwrap();
    q.anchor = TimelineAnchor::Pods(&["pod-b"]);
    let miss = other.query(OWNER, &pool, q).unwrap();
    assert_eq!(
        miss.pods[0].intervals,
        [interval(30, 31, Evidence::NoSeries)]
    );
}

#[test]
fn stale_points_and_a_hidden_node_change_cannot_become_evidence() {
    let mut shots = rollout();
    // Only the node changes across this pair of reads. Use the same Pod,
    // phase and aliases on both sides, with no node authorization.
    for i in 0..2 {
        let mut shot = shots[i].clone();
        shot["requested_ms"] = shots[i + 3]["requested_ms"].clone();
        shot["received_ms"] = shots[i + 3]["received_ms"].clone();
        shot["objects"][3] = shots[i + 3]["objects"][3].clone();
        shot["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
        shots[i + 3] = shot;
    }
    let (paths, history) = load(&shots);
    let reader = EntityTimeline::register(
        TimelineGrant {
            allowed_nodes: &[],
            allowed_pods: &["pod-a"],
            ..GRANT
        },
        &paths,
        &history,
    )
    .unwrap();
    let (mut pool, ids) = store(&[(POD, IP, &[], &[12, 30])]);
    let stale = SampleValue::Float(f64::from_bits(hourwing_promql::STALE_NAN));
    submit(&mut pool, 2, vec![], vec![(ids[0], 30, stale)]);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let mut q = request(10, 40);
    q.budget.max_hops = 3;
    let answer = reader.query(OWNER, &pool, q).unwrap();
    let pod = &answer.pods[0];
    assert!(pod.changes.is_empty());
    assert_eq!(pod.intervals[2], interval(30, 40, Evidence::NoSample));
    assert!(!format!("{pod:?}").contains("node-"));
}

#[test]
fn shared_limits_reject_the_whole_read_instead_of_a_successful_prefix() {
    let (paths, history) = concurrent();
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let (pool, _) = store(&[
        (POD, IP, &[], &[12, 15]),
        ("peer", "192.0.2.9:8080", &[], &[13, 16]),
    ]);
    let mut q = request(10, 20);
    q.max_calls = 10;
    q.budget.max_samples = 4;
    assert_eq!(reader.query(OWNER, &pool, q).unwrap().pods.len(), 2);
    q.max_calls = 9;
    assert_eq!(
        reader.query(OWNER, &pool, q),
        Err(ContextError::Budget(Limit::Fanout))
    );
    q.max_calls = usize::MAX;
    let baseline = q.budget;
    for (expected, budget) in [
        (
            Limit::Entities,
            ContextBudget {
                max_entities: 5,
                ..baseline
            },
        ),
        (
            Limit::Edges,
            ContextBudget {
                max_edges: 3,
                ..baseline
            },
        ),
        (
            Limit::Fanout,
            ContextBudget {
                max_fanout: 1,
                ..baseline
            },
        ),
        (
            Limit::Samples,
            ContextBudget {
                max_samples: 2,
                ..baseline
            },
        ),
        (
            Limit::InputBytes,
            ContextBudget {
                max_input_bytes: 64,
                ..baseline
            },
        ),
        (
            Limit::OutputBytes,
            ContextBudget {
                max_output_bytes: 1,
                ..baseline
            },
        ),
        (
            Limit::Timeout,
            ContextBudget {
                timeout: Duration::ZERO,
                ..baseline
            },
        ),
    ] {
        q.budget = budget;
        assert_eq!(
            reader.query(OWNER, &pool, q),
            Err(ContextError::Budget(expected))
        );
    }
    assert_eq!(
        reader.query(OWNER, &pool, request(0, 86_400_001)),
        Err(ContextError::Budget(Limit::Window))
    );
    let over = ["pod-a"; 101];
    let huge = TimelineQuery {
        anchor: TimelineAnchor::Pods(&over),
        ..request(10, 20)
    };
    assert_eq!(
        reader.query(OWNER, &pool, huge),
        Err(ContextError::Budget(Limit::Fanout))
    );
}
