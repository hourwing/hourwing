// SPDX-License-Identifier: Apache-2.0
//! One native LIST/WATCH replay, two coextensive indexes, one committed tablet.

#![forbid(unsafe_code)]

#[path = "../examples/kube_entity_watch/import.rs"]
mod import;

use hourwing_cluster::entity_context::timeline::{
    EntityTimeline, Evidence, Interval, Phase, TimelineAnchor, TimelineGrant, TimelineQuery,
    MAX_CALLS,
};
use hourwing_cluster::entity_context::{ContextBudget, ContextError, Mode, Observation};
use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::entity_events::{ChangeKind, PodHistory, PodQuery};
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope,
};
use hourwing_tablet_contract::{
    CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, SampleValue, ScopeGroupId, ScopeId,
    SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use import::{import_watch, import_watch_history, Error, MAX_INPUT_BYTES};
use serde_json::{json, Value};
use std::sync::Arc;

const CAPTURE: &[u8] = include_bytes!("../examples/kube_entity_watch/capture.json");
const DIRECTORY: &[u8] = include_bytes!("../examples/kube_entity_history/directory.json");
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const BYTES: usize = 1 << 20;
const TABLET: TabletId = TabletId(1);
const GRANT: TimelineGrant<'static> = TimelineGrant {
    owner: OWNER,
    tablet: TABLET,
    metric: "http_requests_total",
    window: TimeRange {
        min_ts: 0,
        max_ts: 100,
    },
    allowed_pods: &["pod-a", "pod-b"],
    allowed_nodes: &[],
};
type Pool = PersistentTabletPool<CrashFs, SimClock>;

fn segment() -> Value {
    let mut capture: Vec<Value> = serde_json::from_slice(CAPTURE).unwrap();
    capture.remove(0)
}

fn cut(end: i64) -> Value {
    json!({"continuous": true, "through_ms": end, "observed_ms": end + 1, "events": []})
}

fn load(segments: &[Value]) -> (EntityHistory, PodHistory) {
    let data = serde_json::to_vec(segments).unwrap();
    let (paths, history) = import_watch_history(OWNER, &data, BYTES, Some(BYTES)).unwrap();
    (paths, history.unwrap())
}

fn pod(uid: &str) -> PodQuery<'_> {
    PodQuery {
        owner: OWNER,
        pod_uid: uid,
        max_bytes: BYTES,
    }
}

fn range(start: i64, end: i64) -> TimeRange {
    TimeRange::half_open(start, end).unwrap()
}

fn request(start: i64, end: i64) -> TimelineQuery<'static> {
    TimelineQuery {
        anchor: TimelineAnchor::Pods(&["pod-a"]),
        window: range(start, end),
        mode: Mode::Explore,
        budget: ContextBudget {
            max_hops: 0,
            ..ContextBudget::default()
        },
        max_calls: MAX_CALLS,
    }
}

fn interval(start: i64, end: i64, evidence: Evidence<'_>) -> Interval<'_> {
    Interval {
        window: range(start, end),
        evidence,
    }
}

fn point(series_id: SeriesId, timestamp_ms: i64, phase: Option<Phase>) -> Evidence<'static> {
    Evidence::Witnessed {
        point: Observation {
            timestamp_ms,
            series_id,
        },
        phase,
        deployment_uid: None,
        replica_set_uid: None,
        node_uid: None,
    }
}

fn submit(pool: &mut Pool, seq: u8, id: SeriesId, defs: Vec<SeriesDef>, times: &[i64]) {
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq; 32],
            series_defs: defs,
            samples: times
                .iter()
                .map(|&t| (id, t, SampleValue::Float(1.0)))
                .collect(),
            exemplars: vec![],
        }],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
}

// Register the fixture's actual UID-less labels. Samples for both UIDs and
// all the intervening gaps deliberately occupy one physical series.
fn store(times: &[i64]) -> (Pool, SeriesId) {
    let mut pool = Pool::open(
        CrashFs::new(),
        "/kube-watch-timeline",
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
    let directory: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let template: SeriesDef = serde_json::from_value(directory["series"][0].clone()).unwrap();
    let (def, fresh) = pool
        .allocate_series(
            TABLET,
            OWNER.scope,
            SlotId(1),
            template.canonical_labels,
            OriginSeq::ZERO,
        )
        .unwrap();
    assert!(fresh);
    let id = def.series_id;
    submit(&mut pool, 1, id, vec![def], times);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq::FIRST)
        .unwrap();
    (pool, id)
}

fn transition() -> Value {
    let mut s = segment();
    s["lists"][0]["items"][0]["status"]["phase"] = json!("Pending");
    let mut update = cut(20);
    update["events"] = s["watch"][0]["events"].take();
    s["watch"] = json!([cut(15), update, cut(30)]);
    s
}

#[test]
fn continuous_phase_change_has_two_witnesses_but_no_inferred_mutation_time() {
    let mut s = transition();
    let (paths, history) = load(std::slice::from_ref(&s));
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let (pool, id) = store(&[14, 15, 16, 20, 21, 29, 30]);
    let mut q = request(14, 31);
    let answer = reader.query(OWNER, &pool, q).unwrap();
    let old = &answer.pods[0];
    assert_eq!(
        old.intervals,
        [
            interval(14, 15, point(id, 14, Some(Phase::Pending))),
            interval(15, 21, Evidence::UnknownAttributes),
            interval(21, 30, point(id, 21, Some(Phase::Running))),
            interval(30, 31, Evidence::UnknownAttributes),
        ]
    );
    assert_eq!(old.changes.len(), 1);
    let change = old.changes[0];
    assert_eq!(change.kind, ChangeKind::Attributes);
    assert_eq!(change.before.bounds, range(15, 17));
    assert_eq!(change.after.bounds, range(20, 22));
    assert_eq!(change.before.phase, Some(Phase::Pending));
    assert_eq!(change.after.phase, Some(Phase::Running));
    assert!(!change.skipped_snapshots);

    // Check both projections on the same real directory and watermark.
    // A phase-only update still leaves the legacy placement uninterrupted.
    let (dir, _) = pool.tablet_directory_with_gen(TABLET).unwrap();
    let wm = answer.watermark;
    let query = EntityQuery {
        entity: Entity::Pod("pod-a"),
        metric: GRANT.metric,
        labels: &[],
        max_bytes: BYTES,
    };
    let data = serde_json::to_vec(std::slice::from_ref(&s)).unwrap();
    let legacy = import_watch(OWNER, &data, BYTES).unwrap();
    let original = legacy
        .select(dir, OWNER.scope, wm, None, GRANT.window, query)
        .unwrap();
    assert_eq!(original.windows(id).collect::<Vec<_>>(), [range(10, 30)]);
    let paired = paths
        .select(dir, OWNER.scope, wm, None, GRANT.window, query)
        .unwrap();
    for ts in 9..=31 {
        let version = history.at(pod("pod-a"), ts).unwrap();
        assert_eq!(
            paired.placement_at(id, ts),
            version.and_then(|v| v.placement())
        );
    }
    q.mode = Mode::Complete;
    assert_eq!(
        reader.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );

    // Still a witnessed difference, but without another cut the sample
    // at the receipt millisecond cannot certify the new state.
    s["watch"].as_array_mut().unwrap().pop();
    let (paths, history) = load(&[s]);
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let answer = reader.query(OWNER, &pool, request(21, 22)).unwrap();
    assert_eq!(answer.pods[0].changes, [change]);
    assert_eq!(
        answer.pods[0].intervals,
        [interval(21, 22, Evidence::UnknownAttributes)]
    );
}

#[test]
fn deletion_recreation_and_ip_reuse_keep_the_committed_sample_on_the_new_uid() {
    let (paths, history) = import_watch_history(OWNER, CAPTURE, BYTES, Some(BYTES)).unwrap();
    let history = history.unwrap();
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let (mut pool, id) = store(&[10, 15, 16, 19, 20, 24, 29, 40]);
    submit(&mut pool, 2, id, vec![], &[30]);
    let mut q = request(10, 41);
    q.anchor = TimelineAnchor::Pods(GRANT.allowed_pods);
    let first = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(first.watermark.committed_seq, TabletSeq::FIRST);
    let (old, new) = (&first.pods[0], &first.pods[1]);
    assert_eq!((old.pod_uid, new.pod_uid), ("pod-a", "pod-b"));
    // The label-only z -> a change is transparent to legacy placement
    // queries. It cannot be an equal revision witness for PodHistory.
    assert_eq!(
        old.intervals,
        [
            interval(10, 16, Evidence::UnknownAttributes),
            interval(16, 20, point(id, 16, Some(Phase::Running))),
            interval(20, 41, Evidence::UnknownAttributes),
        ]
    );
    assert_eq!(
        new.intervals,
        [
            interval(10, 30, Evidence::UnknownAttributes),
            interval(30, 40, Evidence::NoSample),
            interval(40, 41, Evidence::UnknownAttributes),
        ]
    );
    assert_eq!(old.changes, new.changes);
    assert_eq!(old.changes.len(), 2);
    assert_eq!(old.changes[0].kind, ChangeKind::PodNameReused);
    assert_eq!(old.changes[1].kind, ChangeKind::InstanceReused);
    for change in &old.changes {
        assert_eq!(change.before.bounds, range(20, 22));
        assert_eq!(change.after.bounds, range(28, 31));
        // Neither the tombstone's Succeeded nor the intermediate Pending
        // in the same batch has a separately timed cut.
        assert_eq!(change.before.phase, Some(Phase::Running));
        assert_eq!(change.after.phase, Some(Phase::Running));
    }
    for (uid, ts) in [("pod-a", 16), ("pod-b", 30)] {
        let v = history.at(pod(uid), ts).unwrap().unwrap();
        assert_eq!((v.pod_uid, v.versions.pod), (uid, "a"));
    }
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let last = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(last.watermark.committed_seq, TabletSeq(2));
    assert_eq!(&last.pods[0], old);
    assert_eq!(
        last.pods[1].intervals[1],
        interval(30, 40, point(id, 30, Some(Phase::Running)))
    );
}

fn relist() -> Value {
    let mut fresh = segment();
    fresh["requested_ms"] = json!(39);
    fresh["observed_ms"] = json!(40);
    fresh["watch"] = json!([cut(50)]);
    fresh
}

#[test]
fn failed_cuts_ignore_later_traffic_until_a_fresh_list_and_binding() {
    let (pool, id) = store(&[14, 15, 20, 21, 29, 30, 39, 40, 49]);
    let mut disconnected = cut(20);
    disconnected["continuous"] = json!(false);
    let mut expired = cut(20);
    expired["events"] = json!([{"type": "ERROR", "object": {
        "apiVersion": "v1", "kind": "Status", "reason": "Expired", "code": 410
    }}]);
    let mut unbounded = segment()["watch"][1].take();
    unbounded.as_object_mut().unwrap().remove("through_ms");
    let mut replay = transition()["watch"][1].take();
    replay["events"][0]["object"]["metadata"]["resourceVersion"] = json!("z");
    for gap in [disconnected, expired, unbounded, replay] {
        let mut first = transition();
        first["watch"][1] = gap;
        // The healthy-looking cut at 30 is still part of the broken stream.
        let mut fresh = relist();
        fresh["lists"][0]["items"][0]["metadata"]["resourceVersion"] = json!("a");
        let mut pair = [first, fresh];
        let (paths, history) = load(&pair);
        let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
        let answer = reader.query(OWNER, &pool, request(10, 50)).unwrap();
        let timeline = &answer.pods[0];
        assert_eq!(
            timeline.intervals,
            [
                interval(10, 15, point(id, 14, Some(Phase::Pending))),
                interval(15, 40, Evidence::UnknownAttributes),
                interval(40, 50, point(id, 40, Some(Phase::Running))),
            ]
        );
        assert_eq!(timeline.changes.len(), 1);
        assert!(timeline.changes[0].skipped_snapshots);
        assert_eq!(timeline.changes[0].after.bounds, range(39, 41));
        assert!(history
            .observations(pod("pod-a"), range(17, 40))
            .unwrap()
            .is_empty());
        pair[1]["confirmed_bindings"] = json!([]);
        let (paths, history) = load(&pair);
        let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
        let answer = reader.query(OWNER, &pool, request(40, 50)).unwrap();
        assert_eq!(
            answer.pods[0].intervals,
            [interval(40, 50, Evidence::UnknownAttributes)]
        );
        assert!(answer.pods[0].changes.is_empty());
    }
}

#[test]
fn a_missing_phase_is_never_filled_from_either_neighbor() {
    let mut s = transition();
    s["watch"][1]["events"][0]["object"]["status"]
        .as_object_mut()
        .unwrap()
        .remove("phase");
    let mut next = relist();
    next["lists"][0]["items"][0]["metadata"]["resourceVersion"] = json!("after");
    let (paths, history) = load(&[s, next]);
    let reader = EntityTimeline::register(GRANT, &paths, &history).unwrap();
    let (pool, id) = store(&[14, 21, 40]);
    let mut q = request(21, 30);
    let answer = reader.query(OWNER, &pool, q).unwrap();
    assert_eq!(
        answer.pods[0].intervals,
        [interval(21, 30, point(id, 21, None))]
    );
    assert!(answer.truncated());
    q.mode = Mode::Complete;
    assert_eq!(
        reader.query(OWNER, &pool, q),
        Err(ContextError::MissingIdentity)
    );
}

#[test]
fn identical_endpoints_do_not_hide_an_intervening_ip_contest_or_revision_change() {
    let mut contender = segment()["watch"][2]["events"][2]["object"].take();
    contender["metadata"]["name"] = json!("other-name");
    let mut node = segment()["lists"][3]["items"][0].take();
    node["apiVersion"] = json!("v1");
    node["kind"] = json!("Node");
    node["metadata"]["resourceVersion"] = json!("another-node-revision");
    let mut away = segment()["watch"][0]["events"][0].take();
    let back = away.clone();
    away["object"]["status"]["phase"] = json!("Pending");
    away["object"]["metadata"]["resourceVersion"] = json!("intermediate");
    for events in [
        json!([
            {"type": "ADDED", "object": contender},
            {"type": "DELETED", "object": contender}
        ]),
        json!([{"type": "MODIFIED", "object": node}]),
        json!([away, back]),
    ] {
        let mut s = segment();
        s["watch"] = json!([cut(15), cut(20), cut(30)]);
        s["watch"][1]["events"] = events;
        let (_, history) = load(&[s]);
        let query = pod("pod-a");
        assert!(history.at(query, 14).unwrap().is_some());
        for ts in [15, 16, 19, 20] {
            assert!(history.at(query, ts).unwrap().is_none());
        }
        assert!(history.at(query, 21).unwrap().is_some());
        assert!(history.changes(query, GRANT.window).unwrap().is_empty());
    }
}

#[test]
fn relist_does_not_extend_a_version_or_permit_conflicting_phase_for_the_same_revision() {
    let mut first = segment();
    first["watch"] = json!([cut(15)]);
    let mut pair = [first, relist()];
    let (_, history) = load(&pair);
    let query = pod("pod-a");
    assert!(history.at(query, 14).unwrap().is_some());
    assert!(history.at(query, 39).unwrap().is_none());
    assert!(history.at(query, 40).unwrap().is_some());
    pair[1]["lists"][0]["items"][0]["status"]["phase"] = json!("Failed");
    let data = serde_json::to_vec(&pair).unwrap();
    assert!(import_watch(OWNER, &data, BYTES).is_ok());
    assert!(matches!(
        import_watch_history(OWNER, &data, BYTES, Some(BYTES)),
        Err(Error::Evidence(_))
    ));
    pair[1]["lists"][0]["items"][0]["status"]["phase"] = json!({"unparsed": true});
    let data = serde_json::to_vec(&pair).unwrap();
    assert!(import_watch(OWNER, &data, BYTES).is_ok());
    assert!(import_watch_history(OWNER, &data, BYTES, None)
        .unwrap()
        .1
        .is_none());
    assert!(matches!(
        import_watch_history(OWNER, &data, BYTES, Some(BYTES)),
        Err(Error::Json { .. })
    ));
}

#[test]
fn foreign_or_over_budget_replays_return_neither_index() {
    let foreign = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    assert!(matches!(
        import_watch_history(foreign, CAPTURE, BYTES, Some(BYTES)),
        Err(Error::Entity(EntityError::ScopeMismatch))
    ));
    for (paths, changes) in [(0, BYTES), (BYTES, 0), (BYTES, 1024)] {
        assert!(matches!(
            import_watch_history(OWNER, CAPTURE, paths, Some(changes)),
            Err(Error::Entity(EntityError::Budget))
        ));
    }
    let oversized = vec![b' '; MAX_INPUT_BYTES + 1];
    assert!(matches!(
        import_watch_history(OWNER, &oversized, BYTES, Some(BYTES)),
        Err(Error::Entity(EntityError::Budget))
    ));
}
