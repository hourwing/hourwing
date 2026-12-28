// SPDX-License-Identifier: Apache-2.0
//! Two real, offline Kubernetes imports over a single committed tablet.

#![forbid(unsafe_code)]

#[path = "../examples/kube_entity_history/import.rs"]
mod import;

use hourwing_cluster::entity_context::timeline::revision::{
    CaptureClock, Comparison, ComparisonRow, Effect, HistoryRevision, LocalEvidence, RevisionError,
    TimelineRevisions, Version, Witness,
};
use hourwing_cluster::entity_context::timeline::{
    Phase, TimelineAnchor, TimelineGrant, TimelineQuery, MAX_CALLS,
};
use hourwing_cluster::entity_context::{ContextBudget, ContextError, Limit, Mode, Observation};
use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{EntityHistory, EntityScope};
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
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const TABLET: TabletId = TabletId(1);
const METRIC: &str = "http_requests_total";
const IP: &str = "192.0.2.8:8080";
const PIN: ReadWatermark = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
const GRANT: TimelineGrant<'static> = TimelineGrant {
    owner: OWNER,
    tablet: TABLET,
    metric: METRIC,
    window: TimeRange {
        min_ts: 0,
        max_ts: 90_000_000,
    },
    allowed_pods: &["pod-a", "pod-b"],
    allowed_nodes: &["node-a", "node-b"],
};
const BYTES: usize = 1 << 20;
const SHOTS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");

fn range(start: i64, end: i64) -> TimeRange {
    TimeRange::half_open(start, end).unwrap()
}

fn query(start: i64, end: i64) -> TimelineQuery<'static> {
    TimelineQuery {
        anchor: TimelineAnchor::Pods(&["pod-a"]),
        window: range(start, end),
        mode: Mode::Explore,
        budget: ContextBudget::default(),
        max_calls: MAX_CALLS,
    }
}

// Each pair certifies ten milliseconds. Distinct opaque versions leave
// uncertain time between pairs, even when their visible attributes agree.
fn frames(starts: &[i64]) -> Vec<Value> {
    let base = serde_json::from_slice::<Vec<Value>>(SHOTS)
        .unwrap()
        .remove(0);
    let mut frames = Vec::new();
    for (i, &start) in starts.iter().enumerate() {
        for t in [start, start + 10] {
            let mut shot = base.clone();
            shot["requested_ms"] = json!(t);
            shot["received_ms"] = json!(t);
            shot["objects"][0]["metadata"]["resourceVersion"] = json!(format!("opaque-{i}"));
            shot["objects"][0]["status"]["phase"] = json!("Running");
            frames.push(shot);
        }
    }
    frames
}

struct Capture(EntityHistory, PodHistory);

impl Capture {
    fn load(shots: &[Value]) -> Self {
        let data = serde_json::to_vec(shots).unwrap();
        let (paths, history) = import::import_history(OWNER, &data, BYTES, Some(BYTES)).unwrap();
        Self(paths, history.unwrap())
    }

    fn revision(&self, revision_id: u64) -> HistoryRevision<'_> {
        HistoryRevision {
            owner: OWNER,
            source_id: 7,
            revision_id,
            clock: CaptureClock::SampleMillis,
            placements: &self.0,
            history: &self.1,
        }
    }
}

fn compare<'a>(before: &'a Capture, after: &'a Capture) -> TimelineRevisions<'a> {
    // Correction order comes from the issuer, not numeric ID order.
    TimelineRevisions::register(before.revision(42), after.revision(8)).unwrap()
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

fn store(scrapes: &[(&str, &[i64])]) -> (Pool, Vec<SeriesId>) {
    let mut pool = Pool::open(
        CrashFs::new(),
        "/entity-timeline-revision",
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
    for &(instance, times) in scrapes {
        let labels = vec![
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("cluster", "east").unwrap(),
            CanonicalLabel::new("instance", instance).unwrap(),
            CanonicalLabel::new("namespace", "prod").unwrap(),
            CanonicalLabel::new("pod", "checkout-pod").unwrap(),
        ];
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

fn row<'a>(report: &'a Comparison<'_>, uid: &str, start: i64) -> &'a ComparisonRow<'a> {
    report
        .rows
        .iter()
        .find(|r| r.pod_uid == uid && r.window.min_ts == start)
        .unwrap()
}

fn witness(version: &Version) -> &Witness {
    let LocalEvidence::Witnessed(point) = &version.evidence else {
        panic!("expected witness, got {version:?}");
    };
    point
}

#[test]
fn missing_confirmation_retracts_the_old_point_and_preserves_the_other_windows() {
    let mut shots = frames(&[10, 30, 50, 70]);
    let before = Capture::load(&shots[..7]); // no right witness at 80
    shots.remove(3); // remove confirmation at 40, retain the read at 30
    let after = Capture::load(&shots);
    let reader = compare(&before, &after);
    let (mut pool, ids) = store(&[(IP, &[12, 19, 20, 32, 40, 50, 70, 80])]);
    let id = ids[0];
    submit(
        &mut pool,
        2,
        vec![],
        vec![(id, 30, SampleValue::Float(2.0))],
    );
    let q = query(10, 80);
    let report = reader.query(OWNER, GRANT, &pool, PIN, q).unwrap();
    assert_eq!(report.owner, OWNER);
    assert_eq!(
        (
            report.source_id,
            report.before_revision,
            report.after_revision
        ),
        (7, 42, 8)
    );
    assert_eq!(
        (report.tablet, report.watermark, report.metric),
        (TABLET, PIN, METRIC)
    );
    assert_eq!(report.window, q.window);
    assert_eq!(
        report
            .rows
            .iter()
            .map(|r| (r.window, r.effect()))
            .collect::<Vec<_>>(),
        [
            (range(10, 20), Effect::SameEvidence),
            (range(20, 30), Effect::SameEvidence),
            (range(30, 40), Effect::Withdrawn),
            (range(40, 50), Effect::SameEvidence),
            (range(50, 60), Effect::SameEvidence),
            (range(60, 70), Effect::SameEvidence),
            (range(70, 80), Effect::Added),
        ]
    );
    let removed = &report.rows[2];
    assert!(removed.invalidates_before());
    assert_eq!(removed.before.source_window, range(30, 40));
    assert_eq!(removed.after.source_window, range(20, 50));
    assert_eq!(removed.after.evidence, LocalEvidence::UnknownAttributes);
    assert_eq!(
        witness(&removed.before).point,
        Observation {
            timestamp_ms: 32,
            series_id: id
        }
    );
    assert_eq!(witness(&report.rows[6].after).point.timestamp_ms, 70);
    assert_eq!(
        report
            .rows
            .iter()
            .filter(|r| r.invalidates_before())
            .count(),
        1
    );
    assert_eq!(
        reader.query(
            OWNER,
            GRANT,
            &pool,
            ReadWatermark::new(Epoch(2), TabletSeq::FIRST),
            q
        ),
        Err(RevisionError::WatermarkMismatch)
    );
    // Only the second read is incomplete in this narrow window.
    let strict = TimelineQuery {
        window: range(30, 40),
        mode: Mode::Complete,
        ..q
    };
    assert_eq!(
        reader.query(OWNER, GRANT, &pool, PIN, strict),
        Err(RevisionError::Context(ContextError::MissingIdentity))
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    assert_eq!(
        reader.query(OWNER, GRANT, &pool, PIN, q),
        Err(RevisionError::WatermarkMismatch)
    );
    let next = ReadWatermark::new(Epoch::FIRST, TabletSeq(2));
    let updated = reader.query(OWNER, GRANT, &pool, next, q).unwrap();
    assert_eq!(witness(&updated.rows[2].before).point.timestamp_ms, 30);
    assert_eq!(updated.rows[2].effect(), Effect::Withdrawn);
}

#[test]
fn same_point_reassignment_and_phase_correction_use_only_currently_visible_fields() {
    let mut shots = frames(&[10, 30, 50, 70]);
    let before = Capture::load(&shots);
    for shot in &mut shots[2..4] {
        shot["objects"][3]["metadata"]["uid"] = json!("node-b");
        shot["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
    }
    for shot in &mut shots[4..6] {
        shot["objects"][0]["metadata"]["resourceVersion"] = json!("a");
        shot["objects"][0]["status"]["phase"] = json!("Pending");
    }
    for shot in &mut shots[6..] {
        shot["objects"][0]["metadata"]["resourceVersion"] = json!("z");
        shot["objects"][0]["status"]["phase"] = Value::Null;
    }
    let after = Capture::load(&shots);
    let reader = compare(&before, &after);
    let (pool, _) = store(&[(IP, &[12, 32, 52, 72])]);
    let q = query(10, 80);
    let report = reader.query(OWNER, GRANT, &pool, PIN, q).unwrap();
    assert_eq!(report.rows[0].effect(), Effect::SameEvidence);
    let moved = row(&report, "pod-a", 30);
    assert_eq!(moved.effect(), Effect::Reassigned);
    assert!(moved.invalidates_before());
    assert_eq!(witness(&moved.before).point, witness(&moved.after).point);
    assert_eq!(witness(&moved.before).node_uid.as_deref(), Some("node-a"));
    assert_eq!(witness(&moved.after).node_uid.as_deref(), Some("node-b"));
    let changed = row(&report, "pod-a", 50);
    assert_eq!(changed.effect(), Effect::PhaseChanged);
    assert_eq!(witness(&changed.before).phase, Some(Phase::Running));
    assert_eq!(witness(&changed.after).phase, Some(Phase::Pending));
    let unknown = row(&report, "pod-a", 70);
    assert_eq!(unknown.effect(), Effect::ProjectionChanged);
    assert_eq!(witness(&unknown.after).phase, None);

    let mut grant = TimelineGrant {
        allowed_nodes: &["node-b"],
        ..GRANT
    };
    let limited = reader.query(OWNER, grant, &pool, PIN, q).unwrap();
    let visible = row(&limited, "pod-a", 30);
    assert_eq!(visible.effect(), Effect::ProjectionChanged);
    assert_eq!(witness(&visible.before).node_uid, None);
    assert_eq!(witness(&visible.after).node_uid.as_deref(), Some("node-b"));
    for secret in ["node-a", IP, "checkout-pod", "opaque-"] {
        assert!(!format!("{limited:?}").contains(secret));
    }
    grant.allowed_nodes = &[];
    let hidden = reader.query(OWNER, grant, &pool, PIN, q).unwrap();
    assert_eq!(row(&hidden, "pod-a", 30).effect(), Effect::SameEvidence);
    assert!(!format!("{hidden:?}").contains("node-"));
}

#[test]
fn reused_name_and_socket_do_not_extend_the_retired_uid_or_expand_the_roster() {
    let mut shots = frames(&[10, 30]);
    let before = Capture::load(&shots);
    for shot in &mut shots[2..] {
        shot["objects"][0]["metadata"]["uid"] = json!("pod-b");
        shot["confirmed_bindings"][0]["metadata"]["uid"] = json!("pod-b");
    }
    let after = Capture::load(&shots);
    let reader = compare(&before, &after);
    let (pool, ids) = store(&[(IP, &[12, 20, 29, 30])]);
    let mut q = query(10, 40);
    q.anchor = TimelineAnchor::Deployment("deployment-a");
    let report = reader.query(OWNER, GRANT, &pool, PIN, q).unwrap();
    assert_eq!(report.deployment_uid, Some("deployment-a"));
    let old = row(&report, "pod-a", 30);
    let new = row(&report, "pod-b", 30);
    assert_eq!(old.effect(), Effect::Withdrawn);
    assert_eq!(new.effect(), Effect::Added);
    let point = Observation {
        timestamp_ms: 30,
        series_id: ids[0],
    };
    assert_eq!(witness(&old.before).point, point);
    assert_eq!(witness(&new.after).point, point);
    assert_eq!(new.before.evidence, LocalEvidence::UnknownAttributes);
    assert_eq!(old.after.evidence, LocalEvidence::UnknownAttributes);
    assert_eq!(
        row(&report, "pod-a", 20).after.evidence,
        LocalEvidence::UnknownAttributes
    );

    let grant = TimelineGrant {
        allowed_pods: &["pod-a"],
        ..GRANT
    };
    let limited = reader.query(OWNER, grant, &pool, PIN, q).unwrap();
    assert_eq!(row(&limited, "pod-a", 30).effect(), Effect::Withdrawn);
    assert!(!format!("{limited:?}").contains("pod-b"));
    q.anchor = TimelineAnchor::Pods(&["pod-a", "pod-b"]);
    assert_eq!(
        reader.query(OWNER, grant, &pool, PIN, q),
        Err(RevisionError::Context(ContextError::Forbidden))
    );
}

#[test]
fn splitting_and_merging_never_carries_a_witness_across_the_new_boundary() {
    let mut shots = frames(&[10]);
    shots[1]["requested_ms"] = json!(40);
    shots[1]["received_ms"] = json!(40);
    let whole = Capture::load(&shots);
    let mut middle = shots[0].clone();
    middle["requested_ms"] = json!(20);
    middle["received_ms"] = json!(20);
    shots.insert(1, middle);
    let split = Capture::load(&shots);
    let (pool, _) = store(&[(IP, &[11, 20, 23, 40])]);
    let q = query(10, 40);
    let report = compare(&whole, &split)
        .query(OWNER, GRANT, &pool, PIN, q)
        .unwrap();
    assert_eq!(report.rows.len(), 2);
    let first = &report.rows[0];
    assert_eq!(first.window, range(10, 20));
    assert_eq!(first.effect(), Effect::SameEvidence);
    assert_eq!(witness(&first.before).point.timestamp_ms, 11);
    assert!(first.invalidates_before()); // same point, narrower validity
    let second = &report.rows[1];
    assert_eq!(second.window, range(20, 40));
    assert_eq!(second.before.source_window, range(10, 40));
    assert_eq!(second.before.evidence, LocalEvidence::WitnessElsewhere);
    assert_eq!(witness(&second.after).point.timestamp_ms, 20);
    assert_eq!(second.effect(), Effect::Recheck);
    let reverse = compare(&split, &whole)
        .query(OWNER, GRANT, &pool, PIN, q)
        .unwrap();
    assert_eq!(reverse.rows[1].effect(), Effect::Recheck);
    assert_eq!(
        reverse.rows[1].after.evidence,
        LocalEvidence::WitnessElsewhere
    );
    assert!(reverse.rows[1].invalidates_before());
}

#[test]
fn different_series_at_one_timestamp_do_not_prove_a_move_or_a_range_of_changed_samples() {
    let mut shots = frames(&[10, 30, 50]);
    let before = Capture::load(&shots);
    for (i, shot) in shots.iter_mut().enumerate() {
        let ip = if i < 4 { "192.0.2.9" } else { "192.0.2.10" };
        shot["objects"][0]["status"]["podIP"] = json!(ip);
        shot["objects"][0]["metadata"]["resourceVersion"] = json!(format!("changed-{}", i / 2));
        shot["objects"][3]["metadata"]["uid"] = json!("node-b");
        shot["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
    }
    let after = Capture::load(&shots);
    let (pool, ids) = store(&[(IP, &[12, 32, 52]), ("192.0.2.9:8080", &[12])]);
    let report = compare(&before, &after)
        .query(OWNER, GRANT, &pool, PIN, query(10, 60))
        .unwrap();
    let first = &report.rows[0];
    assert_eq!(witness(&first.before).point.series_id, ids[0]);
    assert_eq!(witness(&first.after).point.series_id, ids[1]);
    assert_eq!(first.effect(), Effect::DifferentPoint);
    assert!(first.invalidates_before());
    let empty = row(&report, "pod-a", 30);
    assert_eq!(empty.after.evidence, LocalEvidence::NoSample);
    assert_eq!(empty.effect(), Effect::Withdrawn);
    let missing = row(&report, "pod-a", 50);
    assert_eq!(missing.after.evidence, LocalEvidence::NoSeries);
    assert_eq!(missing.effect(), Effect::Withdrawn);
    let clipped = compare(&before, &after)
        .query(OWNER, GRANT, &pool, PIN, query(50, 52))
        .unwrap();
    assert_eq!(clipped.rows[0].before.evidence, LocalEvidence::NoSample);
    assert_eq!(clipped.rows[0].effect(), Effect::CoverageChanged);
    assert!(!clipped.rows[0].invalidates_before());
}

#[test]
fn disabled_unverified_mismatched_or_unauthorized_inputs_fail_closed() {
    let mut shots = frames(&[10]);
    let before = Capture::load(&shots);
    let after = Capture::load(&shots);
    let a = before.revision(42);
    let b = after.revision(8);
    let (pool, _) = store(&[(IP, &[12])]);
    let q = query(10, 20);
    assert_eq!(
        TimelineRevisions::default().query(OWNER, GRANT, &pool, PIN, q),
        Err(RevisionError::Context(ContextError::Disabled))
    );
    for wrong in [
        HistoryRevision { source_id: 9, ..b },
        HistoryRevision {
            revision_id: 42,
            ..b
        },
        HistoryRevision {
            revision_id: 0,
            ..b
        },
    ] {
        assert_eq!(
            TimelineRevisions::register(a, wrong).err(),
            Some(RevisionError::ConflictingSource)
        );
    }
    let unverified = HistoryRevision {
        clock: CaptureClock::Unverified,
        ..b
    };
    assert_eq!(
        TimelineRevisions::register(a, unverified).err(),
        Some(RevisionError::UnverifiedClock)
    );
    let blocked = RevisionError::Context(ContextError::Forbidden);
    let reader = compare(&before, &after);
    for owner in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            namespace: "staging",
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
    ] {
        assert_eq!(
            TimelineRevisions::register(a, HistoryRevision { owner, ..b }).err(),
            Some(blocked)
        );
        let grant = TimelineGrant { owner, ..GRANT };
        assert_eq!(reader.query(owner, GRANT, &pool, PIN, q), Err(blocked));
        assert_eq!(reader.query(OWNER, grant, &pool, PIN, q), Err(blocked));
        assert_eq!(reader.query(owner, grant, &pool, PIN, q), Err(blocked));
        let foreign = PodHistory::build(owner, &[], BYTES).unwrap();
        let wrong = TimelineRevisions::register(
            a,
            HistoryRevision {
                history: &foreign,
                ..b
            },
        )
        .unwrap();
        assert_eq!(wrong.query(OWNER, GRANT, &pool, PIN, q), Err(blocked));
    }
    let narrower = TimelineGrant {
        window: range(11, 20),
        ..GRANT
    };
    assert_eq!(reader.query(OWNER, narrower, &pool, PIN, q), Err(blocked));

    // Declaring one source does not override contradictory visible indexes.
    for shot in &mut shots {
        shot["objects"][3]["metadata"]["uid"] = json!("node-b");
        shot["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
    }
    let data = serde_json::to_vec(&shots).unwrap();
    let conflicting = import::import_snapshots(OWNER, &data, BYTES).unwrap();
    let mixed = TimelineRevisions::register(
        a,
        HistoryRevision {
            placements: &conflicting,
            ..b
        },
    )
    .unwrap();
    assert_eq!(
        mixed.query(OWNER, GRANT, &pool, PIN, q),
        Err(RevisionError::Context(ContextError::ConflictingHistory))
    );
}

#[test]
fn a_single_budget_covers_both_reads_and_the_report() {
    let shots = frames(&[10]);
    let before = Capture::load(&shots);
    let after = Capture::load(&shots);
    let reader = compare(&before, &after);
    let (pool, _) = store(&[(IP, &[12])]);
    let mut q = query(10, 20);
    q.mode = Mode::Complete;
    q.max_calls = 10;
    let baseline = ContextBudget {
        max_samples: 2,
        max_entities: 8,
        max_edges: 6,
        max_fanout: 4,
        ..ContextBudget::default()
    };
    q.budget = baseline;
    let report = reader.query(OWNER, GRANT, &pool, PIN, q).unwrap();
    assert_eq!(report.rows[0].effect(), Effect::SameEvidence);
    let denied = |limit| Err(RevisionError::Context(ContextError::Budget(limit)));
    q.max_calls = 9;
    assert_eq!(
        reader.query(OWNER, GRANT, &pool, PIN, q),
        denied(Limit::Fanout)
    );
    q.max_calls = MAX_CALLS;
    for (limit, budget) in [
        (
            Limit::Samples,
            ContextBudget {
                max_samples: 1,
                ..baseline
            },
        ),
        (
            Limit::Entities,
            ContextBudget {
                max_entities: 7,
                ..baseline
            },
        ),
        (
            Limit::Edges,
            ContextBudget {
                max_edges: 5,
                ..baseline
            },
        ),
        (
            Limit::Fanout,
            ContextBudget {
                max_fanout: 3,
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
        (
            Limit::Hops,
            ContextBudget {
                max_hops: 5,
                ..baseline
            },
        ),
    ] {
        q.budget = budget;
        assert_eq!(reader.query(OWNER, GRANT, &pool, PIN, q), denied(limit));
    }
    assert_eq!(
        reader.query(OWNER, GRANT, &pool, PIN, query(0, 86_400_001)),
        denied(Limit::Window)
    );
}

#[test]
fn interleaved_boundaries_cannot_spend_the_readers_output_allowance_again() {
    use hourwing_cluster::entity_context::timeline::EntityTimeline;
    use std::mem::size_of;

    let uid = "x".repeat(253);
    let pods = [uid.as_str()];
    let grant = TimelineGrant {
        allowed_pods: &pods,
        metric: "absent_metric",
        ..GRANT
    };
    let (pool, _) = store(&[(IP, &[12])]);
    let mut base = frames(&[10]).remove(0);
    base["objects"][0]["metadata"]["uid"] = json!(uid.as_str());
    base["confirmed_bindings"][0]["metadata"]["uid"] = json!(uid.as_str());
    let capture = |offset: i64| {
        let mut shots = Vec::new();
        for i in 0..=16 {
            let t = 10 + 10 * i + if i == 0 || i == 16 { 0 } else { offset };
            let mut shot = base.clone();
            shot["requested_ms"] = json!(t);
            shot["received_ms"] = json!(t);
            shots.push(shot);
        }
        Capture::load(&shots)
    };
    let before = capture(0);
    let after = capture(-5);
    let reader = compare(&before, &after);
    let mut q = TimelineQuery {
        anchor: TimelineAnchor::Pods(&pods),
        ..query(10, 170)
    };
    let report = reader.query(OWNER, grant, &pool, PIN, q).unwrap();
    assert_eq!(report.rows.len(), 31);
    // Even without the header and spare slots these rows cannot fit.
    q.budget.max_output_bytes = 2 * (31 * (size_of::<ComparisonRow<'_>>() + uid.len()) - 1);
    let mut side = q;
    side.budget.max_output_bytes /= 4;
    for capture in [&before, &after] {
        let one = EntityTimeline::register(grant, &capture.0, &capture.1).unwrap();
        let timeline = one.query(OWNER, &pool, side).unwrap();
        assert_eq!(timeline.pods[0].intervals.len(), 16);
    }
    assert_eq!(
        reader.query(OWNER, grant, &pool, PIN, q),
        Err(RevisionError::Context(ContextError::Budget(
            Limit::OutputBytes
        )))
    );
}
