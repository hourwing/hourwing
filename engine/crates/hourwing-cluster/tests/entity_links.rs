// SPDX-License-Identifier: Apache-2.0
//! Offline, end-to-end exercise of Pod metric → log and trace filters.

#![forbid(unsafe_code)]

#[path = "../examples/kube_entity_history/import.rs"]
mod import;

use hourwing_cluster::entity_links::{
    DataLink, DataLinkBinding, DataLinks, LinkBudget, LinkError, LinkPlan, LinkRequest,
    MetricPoint, Severity, Signals,
};
use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::sync::Arc;
use std::time::Duration;

type Pool = PersistentTabletPool<CrashFs, SimClock>;
const A: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const TABLET: TabletId = TabletId(1);
const BYTES: usize = 1 << 20;
const ENDPOINT: &str = "192.0.2.8:8080";
const POD: &str = "checkout-pod";
const METRIC: &str = "http_requests_total";
const LOGS: DataLinkBinding = DataLinkBinding::Logs {
    source_id: 3,
    severity_min: Severity::Warn,
    limit: 50,
};
const TRACES: DataLinkBinding = DataLinkBinding::Traces {
    source_id: 7,
    error_only: true,
    limit: 20,
};

fn snapshots() -> EntityHistory {
    let input = include_bytes!("../examples/kube_entity_history/snapshots.json");
    import::import_snapshots(A, input, BYTES).unwrap()
}

fn range(start: i64, end: i64) -> TimeRange {
    TimeRange::half_open(start, end).unwrap()
}

fn request() -> LinkRequest<'static> {
    LinkRequest {
        tablet: TABLET,
        metric: EntityQuery {
            entity: Entity::Instance(ENDPOINT),
            metric: METRIC,
            labels: &[],
            max_bytes: BYTES,
        },
        window: range(12, 35),
        signals: Signals::Both,
        budget: LinkBudget::MAX,
    }
}

// No UID label. The same physical series spans generations and deletion gaps.
fn store(owner: EntityScope<'_>, pod: Option<&str>, points: &[i64]) -> (Pool, SeriesId) {
    let mut pool = Pool::open(
        CrashFs::new(),
        "/entity-links",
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
    let mut labels = vec![
        CanonicalLabel::new("__name__", METRIC).unwrap(),
        CanonicalLabel::new("cluster", owner.cluster.unwrap()).unwrap(),
        CanonicalLabel::new("instance", ENDPOINT).unwrap(),
        CanonicalLabel::new("namespace", owner.namespace).unwrap(),
    ];
    if let Some(name) = pod {
        labels.push(CanonicalLabel::new("pod", name).unwrap());
    }
    labels.push(CanonicalLabel::new("token", "never-export-this").unwrap());
    let (def, fresh) = pool
        .allocate_series(TABLET, owner.scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(fresh);
    let id = def.series_id;
    let write = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: owner.scope,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs: vec![def],
            samples: points
                .iter()
                .map(|&ts| (id, ts, SampleValue::Float(ts as f64)))
                .collect(),
            exemplars: vec![],
        }],
    });
    assert!(matches!(write.results.as_slice(), [Ok(_)]), "{write:?}");
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq::FIRST)
        .unwrap();
    (pool, id)
}

#[test]
fn confirmed_samples_produce_exact_scoped_filters_across_ip_reuse() {
    let history = snapshots();
    let (pool, id) = store(A, None, &[9, 10, 12, 19, 20, 24, 29, 30, 34, 39, 40]);
    let req = request();
    let mut seen = Vec::new();
    let wm = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
    pool.open_selected_read_view(TABLET, A.scope, wm, &[req.window])
        .unwrap()
        .visit_entity_series(&history, req.metric, |path, def, point| {
            assert_eq!((def.series_id, point.series_id, path.owner), (id, id, A));
            seen.push((point.timestamp_ms, path.pod_uid));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        seen,
        [(12, "pod-a"), (19, "pod-a"), (30, "pod-b"), (34, "pod-b")]
    );

    let links = DataLinks::for_pods(A, &history, &[LOGS, TRACES]).unwrap();
    let plan = links.resolve(A, &pool, req).unwrap();
    let expected = |pod_uid, window, timestamp_ms, binding| DataLink {
        owner: A,
        pod_uid,
        window,
        binding,
        confirmed_by: MetricPoint {
            timestamp_ms,
            series_id: id,
        },
    };
    assert_eq!(
        plan.links,
        [
            expected("pod-a", range(12, 20), 12, LOGS),
            expected("pod-a", range(12, 20), 12, TRACES),
            expected("pod-b", range(30, 35), 30, LOGS),
            expected("pod-b", range(30, 35), 30, TRACES),
        ]
    );
    assert_eq!(plan.unknown, [range(20, 30)]);
    for private in [ENDPOINT, POD, "never-export-this"] {
        assert!(!format!("{plan:?}").contains(private));
    }
    let mut gap = req;
    gap.window = range(20, 30);
    assert_eq!(links.resolve(A, &pool, gap), Err(LinkError::Unknown));
    gap.window = range(13, 19);
    assert_eq!(
        links.resolve(A, &pool, gap),
        Ok(LinkPlan {
            links: vec![],
            unknown: vec![]
        })
    );
}

const OLD: PodPlacement<'static> = PodPlacement {
    owner: A,
    deployment_uid: "deployment-a",
    replica_set_uid: "rs-a",
    pod_uid: "old",
    node_uid: "node-a",
    pod: POD,
    instance: ENDPOINT,
    from_ms: 10,
    until_ms: Some(20),
};

#[test]
fn same_name_replacement_and_adjacent_versions_keep_half_open_boundaries() {
    let next = PodPlacement {
        pod_uid: "new",
        from_ms: 20,
        until_ms: Some(30),
        ..OLD
    };
    let moved = PodPlacement {
        node_uid: "node-b",
        from_ms: 30,
        until_ms: None,
        ..next
    };
    let history = EntityHistory::build(A, &[moved, OLD, next], BYTES).unwrap();
    let links = DataLinks::for_pods(A, &history, &[LOGS]).unwrap();
    let (pool, _) = store(A, Some(POD), &[9, 19, 20, 29, 30, 31]);
    let mut req = request();
    req.metric.entity = Entity::PodName(POD);
    req.signals = Signals::Logs;
    req.window = range(9, 31);
    let plan = links.resolve(A, &pool, req).unwrap();
    let slices: Vec<_> = plan.links.iter().map(|l| (l.pod_uid, l.window)).collect();
    assert_eq!(
        slices,
        [
            ("old", range(10, 20)),
            ("new", range(20, 30)),
            ("new", range(30, 31))
        ]
    );
    assert_eq!(plan.unknown, [range(9, 10)]);
}

#[test]
fn neither_a_stale_marker_nor_an_uncommitted_overwrite_activates_a_link() {
    let history = snapshots();
    let links = DataLinks::for_pods(A, &history, &[TRACES]).unwrap();
    let (mut pool, id) = store(A, Some(POD), &[12]);
    let append = |pool: &mut Pool, seq: u8, value| {
        let write = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TABLET,
                epoch: Epoch::FIRST,
                scope_id: A.scope,
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq; 32],
                series_defs: vec![],
                samples: vec![(id, 30, SampleValue::Float(value))],
                exemplars: vec![],
            }],
        });
        assert!(matches!(write.results.as_slice(), [Ok(_)]), "{write:?}");
    };
    append(&mut pool, 2, f64::from_bits(hourwing_promql::STALE_NAN));
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    append(&mut pool, 3, 1.0);
    let mut req = request();
    req.signals = Signals::Traces;
    req.window = range(30, 41);
    let before = links.resolve(A, &pool, req).unwrap();
    assert!(before.links.is_empty());
    assert_eq!(before.unknown, [range(40, 41)]);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(3))
        .unwrap();
    let after = links.resolve(A, &pool, req).unwrap();
    assert_eq!(after.links.len(), 1);
    assert_eq!(after.links[0].pod_uid, "pod-b");
    assert_eq!(after.links[0].window, range(30, 40));
}

#[test]
fn authorization_precedes_binding_lookup_and_storage_and_is_rechecked_on_history() {
    let history = snapshots();
    let (pool, _) = store(A, Some(POD), &[19, 30]);
    let mut req = request();
    req.tablet = TabletId(99);
    let disabled = DataLinks::default();
    assert_eq!(disabled.resolve(A, &pool, req), Err(LinkError::Disabled));
    let logs = DataLinks::for_pods(A, &history, &[LOGS]).unwrap();
    assert_eq!(logs.resolve(A, &pool, req), Err(LinkError::Unbound));
    req.signals = Signals::Traces;
    assert_eq!(logs.resolve(A, &pool, req), Err(LinkError::Unbound));
    for other in [
        EntityScope {
            scope: ScopeId(3),
            ..A
        },
        EntityScope {
            namespace: "qa",
            ..A
        },
        EntityScope {
            cluster: Some("west"),
            ..A
        },
    ] {
        assert_eq!(logs.resolve(other, &pool, req), Err(LinkError::Forbidden));
        let (foreign, _) = store(other, Some(POD), &[19, 30]);
        let path = PodPlacement {
            owner: other,
            ..OLD
        };
        let wrong = EntityHistory::build(other, &[path], BYTES).unwrap();
        let mixed = DataLinks::for_pods(A, &wrong, &[LOGS, TRACES]).unwrap();
        assert_eq!(
            mixed.resolve(A, &foreign, request()),
            Err(LinkError::Forbidden)
        );
    }
    req.signals = Signals::Logs;
    assert_eq!(logs.resolve(A, &pool, req), Err(LinkError::Unavailable));
}

#[test]
fn selector_syntax_and_ambiguous_bindings_are_rejected() {
    let history = snapshots();
    for cluster in [None, Some("*"), Some("east|west"), Some("${token}")] {
        let owner = EntityScope { cluster, ..A };
        assert!(matches!(
            DataLinks::for_pods(owner, &history, &[LOGS]),
            Err(LinkError::InvalidInput)
        ));
    }
    assert!(matches!(
        DataLinks::for_pods(A, &history, &[LOGS, LOGS]),
        Err(LinkError::InvalidInput)
    ));
    let (pool, _) = store(A, Some(POD), &[19]);
    let bad = PodPlacement {
        pod_uid: "pod-*",
        ..OLD
    };
    let unsafe_history = EntityHistory::build(A, &[bad], BYTES).unwrap();
    let links = DataLinks::for_pods(A, &unsafe_history, &[LOGS, TRACES]).unwrap();
    assert_eq!(
        links.resolve(A, &pool, request()),
        Err(LinkError::InvalidInput)
    );
}

#[test]
fn exhaustion_never_returns_a_prefix_or_drops_a_requested_signal() {
    let history = snapshots();
    let links = DataLinks::for_pods(A, &history, &[LOGS, TRACES]).unwrap();
    let (pool, _) = store(A, Some(POD), &[12, 19, 30, 34]);
    let mut req = request();
    req.budget.max_links = 4;
    req.budget.max_samples = 4;
    assert_eq!(links.resolve(A, &pool, req).unwrap().links.len(), 4);
    let mut too_few = req;
    too_few.budget.max_links = 3;
    let mut too_many = req;
    too_many.budget.max_samples = 3;
    let mut no_memory = req;
    no_memory.metric.max_bytes = 0;
    let mut expired = req;
    expired.budget.timeout = Duration::ZERO;
    let mut too_long = req;
    too_long.window = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    for low in [too_few, too_many, no_memory, expired, too_long] {
        assert_eq!(links.resolve(A, &pool, low), Err(LinkError::Budget));
    }
}
