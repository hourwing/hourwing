// SPDX-License-Identifier: Apache-2.0
//! Offline Pod trace references from the real checkpoint and compacted parts.

#![forbid(unsafe_code)]

#[path = "entity_exemplar_links/tiered.rs"]
mod tiered;

use hourwing_cluster::entity_links::exemplars::{
    ExemplarBudget, ExemplarGrant, ExemplarLink, ExemplarPlan,
};
use hourwing_cluster::entity_links::{
    DataLinkBinding, DataLinks, LinkError, MetricPoint, Severity,
};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{EntityHistory, EntityScope, PodPlacement};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange, WriteExemplar,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::BTreeMap;
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

type Pool = PersistentTabletPool<RealFs, SimClock>;
const TABLET: TabletId = TabletId(1);
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const FOREIGN: EntityScope<'static> = EntityScope {
    scope: ScopeId(3),
    ..OWNER
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "deploy",
    replica_set_uid: "rs",
    pod_uid: "old",
    node_uid: "node-1",
    pod: "checkout-0",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
const NEW: PodPlacement<'static> = PodPlacement {
    pod_uid: "new",
    node_uid: "node-2",
    from_ms: 30,
    until_ms: Some(40),
    ..OLD
};
const METRIC: &str = "http_requests_total";
const TRACE: &str = "0123456789abcdef0123456789abcdef";
const OTHER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SPAN: &str = "0123456789abcdef";
const MAX: ExemplarBudget = ExemplarBudget::MAX;
const TARGET: DataLinkBinding = traces(7, false, 20);

const fn traces(source_id: u32, error_only: bool, limit: u16) -> DataLinkBinding {
    DataLinkBinding::Traces {
        source_id,
        error_only,
        limit,
    }
}

fn history() -> EntityHistory {
    let moved = PodPlacement {
        node_uid: "node-3",
        from_ms: 40,
        until_ms: None,
        ..NEW
    };
    EntityHistory::build(OWNER, &[moved, OLD, NEW], 1 << 20).unwrap()
}

fn range(start: i64, end: i64) -> TimeRange {
    TimeRange::half_open(start, end).unwrap()
}

fn grant(series_id: SeriesId, pod_uid: &str) -> ExemplarGrant<'_> {
    ExemplarGrant {
        owner: OWNER,
        tablet: TABLET,
        series_id,
        pod_uid,
        window: range(0, 100),
    }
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

fn setup() -> (tempfile::TempDir, Pool) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = open(root.path());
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
    (root, pool)
}

fn label(k: &str, v: &str) -> CanonicalLabel {
    CanonicalLabel::new(k, v).unwrap()
}

fn define(pool: &mut Pool, scope: ScopeId, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", METRIC),
        ("cluster", "east"),
        ("instance", OLD.instance),
        ("job", "frontend"),
        ("namespace", OWNER.namespace),
        ("pod", OLD.pod),
        ("token", "never-export"),
    ]);
    labels.extend(extra.iter().copied());
    let labels = labels
        .into_iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| label(k, v))
        .collect();
    let (def, fresh) = pool
        .allocate_series(TABLET, scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(fresh);
    def
}

fn exemplar(id: SeriesId, ts: i64, trace: &str) -> WriteExemplar {
    WriteExemplar {
        series_id: id,
        timestamp_ms: ts,
        value: 1.5,
        labels: vec![label("span_id", SPAN), label("trace_id", trace)],
    }
}

fn write(
    pool: &mut Pool,
    defs: Vec<SeriesDef>,
    samples: &[(SeriesId, i64)],
    exemplars: Vec<WriteExemplar>,
    commit: bool,
) {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: defs.first().map_or(OWNER.scope, |d| d.scope_id),
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: samples
                .iter()
                .map(|&(id, ts)| (id, ts, SampleValue::Float(1.0)))
                .collect(),
            exemplars,
        }],
    });
    assert!(matches!(out.results.as_slice(), [Ok(_)]), "{out:?}");
    if commit {
        pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(seq))
            .unwrap();
    }
}

fn durable(pool: &Pool, id: SeriesId) -> SeriesDef {
    pool.tablet_directory_with_gen(TABLET)
        .unwrap()
        .0
        .get(id)
        .unwrap()
}

#[test]
fn one_series_follows_exemplar_time_across_reuse_gaps_and_reopen() {
    let (root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    let rows = [9, 10, 11, 19, 20, 29, 30, 39, 40, 45, 46]
        .map(|t| exemplar(id, t, if t < 20 { TRACE } else { OTHER }));
    write(
        &mut pool,
        vec![def],
        &[(id, 12), (id, 31)],
        rows.into(),
        true,
    );
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(
        parts[0]
            .section_for_scope(OWNER.scope)
            .unwrap()
            .exemplar_count,
        11
    );
    let series = durable(&pool, id);
    let history = history();
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &series, TARGET).unwrap();
    let check = |pool: &Pool| {
        let window = range(11, 46);
        let old = grant(id, OLD.pod_uid);
        let new = grant(id, NEW.pod_uid);
        let a = bound.read(old, pool, window, MAX).unwrap();
        let b = bound.read(new, pool, window, MAX).unwrap();
        assert_eq!(a.tablet, TABLET);
        assert_eq!(
            a.watermark,
            ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
        );
        assert_eq!(b.watermark, a.watermark);
        let mut seen = Vec::new();
        for reference in a.links.iter().chain(&b.links) {
            let link = reference.link;
            let t = link.confirmed_by.timestamp_ms;
            let (uid, trace) = if t < 20 {
                (OLD.pod_uid, TRACE)
            } else {
                (NEW.pod_uid, OTHER)
            };
            assert_eq!(link.owner, OWNER);
            assert_eq!(link.binding, TARGET);
            assert_eq!(link.pod_uid, uid);
            assert_eq!(
                link.confirmed_by,
                MetricPoint {
                    timestamp_ms: t,
                    series_id: id
                }
            );
            assert_eq!(reference.trace_id.as_ref(), trace);
            assert_eq!(reference.span_id.as_ref(), SPAN);
            assert!(reference.origin.is_visible_at(a.watermark));
            seen.push((t, link.window));
        }
        assert_eq!(a.links.len(), 2);
        assert_eq!(
            seen,
            [
                (11, range(11, 20)),
                (19, range(11, 20)),
                (30, range(30, 40)),
                (39, range(30, 40)),
                (40, range(40, 46)),
                (45, range(40, 46)),
            ]
        );
        for private in [OLD.instance, OLD.pod, "never-export", METRIC, OTHER] {
            assert!(!format!("{a:?}").contains(private));
        }
        assert_eq!(
            bound.read(old, pool, range(20, 30), MAX),
            Err(LinkError::Unknown)
        );
        assert_eq!(
            bound.read(old, pool, range(30, 40), MAX),
            Err(LinkError::Unknown)
        );
        assert!(bound
            .read(old, pool, range(12, 13), MAX)
            .unwrap()
            .links
            .is_empty());
    };
    check(&pool);
    let compacted = pool.sim_step_compact_l0_to_l1(parts[0].part_id).unwrap();
    assert!(!compacted.is_empty());
    drop(pool);
    check(&open(root.path()));
}

#[test]
fn a_checkpoint_is_not_a_commit_and_a_sample_is_not_an_exemplar() {
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    write(&mut pool, vec![def], &[(id, 12)], vec![], true);
    pool.sim_step_checkpoint_l0().unwrap();
    let series = durable(&pool, id);
    let history = history();
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &series, TARGET).unwrap();
    let read = |pool: &Pool| bound.read(grant(id, OLD.pod_uid), pool, range(12, 13), MAX);
    assert!(read(&pool).unwrap().links.is_empty());
    write(&mut pool, vec![], &[], vec![exemplar(id, 12, TRACE)], false);
    // No public bound on staging. The product must not checkpoint for us.
    assert_eq!(read(&pool), Err(LinkError::Unavailable));
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(
        parts[0]
            .section_for_scope(OWNER.scope)
            .unwrap()
            .exemplar_count,
        1
    );
    let before = read(&pool).unwrap();
    assert_eq!(before.watermark.committed_seq, TabletSeq::FIRST);
    assert!(before.links.is_empty());
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = read(&pool).unwrap();
    assert_eq!(after.watermark.committed_seq, TabletSeq(2));
    assert_eq!(after.links.len(), 1);
    assert_eq!(
        after.links[0].origin,
        OriginSeq::new(Epoch::FIRST, TabletSeq(2), 0)
    );
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(read(&pool), Err(LinkError::Unavailable));
}

#[test]
fn endpoint_only_reuse_never_borrows_a_sibling_series_or_tenant() {
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[("pod", "")]);
    let sibling = define(&mut pool, OWNER.scope, &[("pod", ""), ("job", "backend")]);
    let different = define(&mut pool, OWNER.scope, &[("__name__", "another_metric")]);
    let (id, other) = (def.series_id, sibling.series_id);
    let rows = vec![
        exemplar(id, 19, TRACE),
        exemplar(id, 20, OTHER),
        exemplar(id, 30, OTHER),
        exemplar(other, 19, OTHER),
        exemplar(different.series_id, 19, OTHER),
    ];
    write(&mut pool, vec![def, sibling, different], &[], rows, true);
    let foreign = define(&mut pool, FOREIGN.scope, &[("pod", "")]);
    let foreign_id = foreign.series_id;
    write(
        &mut pool,
        vec![foreign],
        &[],
        vec![exemplar(foreign_id, 19, OTHER)],
        true,
    );
    pool.sim_step_checkpoint_l0().unwrap();

    let history = history();
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let series = durable(&pool, id);
    let bound = links.bind_exemplars(TABLET, &series, TARGET).unwrap();
    let auth = grant(id, OLD.pod_uid);
    let window = range(10, 40);
    let budget = ExemplarBudget {
        max_scanned: 5,
        ..MAX
    };
    let old = bound.read(auth, &pool, window, budget).unwrap();
    assert_eq!(old.links.len(), 1);
    assert_eq!(old.links[0].link.confirmed_by.series_id, id);
    assert_eq!(old.links[0].trace_id.as_ref(), TRACE);
    let new = bound
        .read(grant(id, NEW.pod_uid), &pool, window, budget)
        .unwrap();
    assert_eq!(new.links.len(), 1);
    assert_eq!(new.links[0].link.confirmed_by.timestamp_ms, 30);
    assert_eq!(new.links[0].trace_id.as_ref(), OTHER);
    // The same-scope sibling and different metric still cost physical reads.
    assert_eq!(
        bound.read(
            auth,
            &pool,
            window,
            ExemplarBudget {
                max_scanned: 4,
                ..MAX
            }
        ),
        Err(LinkError::Budget)
    );
    for wrong in [
        ExemplarGrant {
            owner: FOREIGN,
            ..auth
        },
        ExemplarGrant {
            owner: EntityScope {
                cluster: Some("west"),
                ..OWNER
            },
            ..auth
        },
        ExemplarGrant {
            owner: EntityScope {
                namespace: "dev",
                ..OWNER
            },
            ..auth
        },
        ExemplarGrant {
            tablet: TabletId(2),
            ..auth
        },
        ExemplarGrant {
            series_id: other,
            ..auth
        },
        ExemplarGrant {
            window: range(11, 40),
            ..auth
        },
    ] {
        assert_eq!(
            bound.read(wrong, &pool, window, MAX),
            Err(LinkError::Forbidden)
        );
    }
    assert_eq!(
        bound.read(grant(id, OLD.pod), &pool, window, MAX),
        Err(LinkError::Unknown)
    );
    assert!(matches!(
        links.bind_exemplars(TABLET, &durable(&pool, foreign_id), TARGET),
        Err(LinkError::Forbidden)
    ));
    // A stale ID with the same metric and a different canonical label set.
    let swapped = SeriesDef {
        series_id: id,
        ..durable(&pool, other)
    };
    let reissued = SeriesDef {
        first_origin: OriginSeq::new(Epoch::FIRST, TabletSeq(2), 0),
        ..series.clone()
    };
    for stale in [&swapped, &reissued] {
        let binding = links.bind_exemplars(TABLET, stale, TARGET).unwrap();
        assert_eq!(
            binding.read(auth, &pool, window, MAX),
            Err(LinkError::Unknown)
        );
    }
}

#[test]
fn explicit_identity_conflicts_and_missing_or_changed_bindings_fail_closed() {
    let (_root, mut pool) = setup();
    let defs = vec![
        define(&mut pool, OWNER.scope, &[("pod_uid", OLD.pod_uid)]),
        define(
            &mut pool,
            OWNER.scope,
            &[("uid", OLD.pod_uid), ("pod_uid", NEW.pod_uid)],
        ),
        define(&mut pool, OWNER.scope, &[("k8s.pod.uid", OLD.pod_uid)]),
        define(&mut pool, OWNER.scope, &[("instance", "192.0.2.9:8080")]),
        define(&mut pool, OWNER.scope, &[("namespace", "dev")]),
        define(&mut pool, OWNER.scope, &[("cluster", "west")]),
    ];
    let ids: Vec<_> = defs.iter().map(|d| d.series_id).collect();
    let rows = ids.iter().map(|&id| exemplar(id, 30, TRACE)).collect();
    write(&mut pool, defs, &[], rows, true);
    pool.sim_step_checkpoint_l0().unwrap();
    let history = history();
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    for &id in &ids {
        let series = durable(&pool, id);
        let bound = links.bind_exemplars(TABLET, &series, TARGET).unwrap();
        assert_eq!(
            bound.read(grant(id, NEW.pod_uid), &pool, range(30, 31), MAX),
            Err(LinkError::Unknown)
        );
    }
    let def = durable(&pool, ids[0]);
    let logs = DataLinkBinding::Logs {
        source_id: 7,
        severity_min: Severity::Error,
        limit: 20,
    };
    let logs_only = DataLinks::for_pods(OWNER, &history, &[logs]).unwrap();
    assert!(matches!(
        DataLinks::default().bind_exemplars(TABLET, &def, TARGET),
        Err(LinkError::Disabled)
    ));
    assert!(matches!(
        logs_only.bind_exemplars(TABLET, &def, TARGET),
        Err(LinkError::Unbound)
    ));
    for changed in [
        logs,
        traces(8, false, 20),
        traces(7, true, 20),
        traces(7, false, 21),
    ] {
        assert!(matches!(
            links.bind_exemplars(TABLET, &def, changed),
            Err(LinkError::Unbound)
        ));
    }
    let errors = traces(7, true, 20);
    let errors_only = DataLinks::for_pods(OWNER, &history, &[errors]).unwrap();
    assert!(matches!(
        errors_only.bind_exemplars(TABLET, &def, errors),
        Err(LinkError::Unknown)
    ));
}

#[test]
fn references_cannot_be_reconstructed_from_labels_or_conflicting_points() {
    let (_root, mut pool) = setup();
    let def = define(
        &mut pool,
        OWNER.scope,
        &[("span_id", SPAN), ("trace_id", TRACE)],
    );
    let id = def.series_id;
    let partial = |t, labels| WriteExemplar {
        labels,
        ..exemplar(id, t, TRACE)
    };
    let rows = vec![
        partial(10, vec![label("trace_id", TRACE)]),
        partial(10, vec![label("span_id", SPAN)]),
        exemplar(id, 11, "00000000000000000000000000000000"),
        exemplar(id, 12, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaax"),
        exemplar(id, 13, "abc"),
        partial(
            14,
            vec![
                label("span_id", "0000000000000000"),
                label("trace_id", TRACE),
            ],
        ),
        partial(15, vec![label("spanId", SPAN), label("traceId", TRACE)]),
        partial(
            16,
            vec![
                label("span_id", SPAN),
                label("traceId", OTHER),
                label("trace_id", TRACE),
            ],
        ),
        exemplar(id, 17, TRACE),
        exemplar(id, 18, TRACE),
        exemplar(id, 18, OTHER),
    ];
    write(&mut pool, vec![def], &[], rows, true);
    pool.sim_step_checkpoint_l0().unwrap();
    let series = durable(&pool, id);
    let history = history();
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &series, TARGET).unwrap();
    let read = |end| bound.read(grant(id, OLD.pod_uid), &pool, range(10, end), MAX);
    assert!(read(17).unwrap().links.is_empty());
    assert_eq!(read(18).unwrap().links.len(), 1);
    assert_eq!(read(19), Err(LinkError::Unknown));
}

#[test]
fn limits_apply_before_filtering_and_never_return_a_prefix() {
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    let rows = vec![
        exemplar(id, 10, TRACE),
        exemplar(id, 11, OTHER),
        exemplar(id, 30, "invalid"),
    ];
    write(&mut pool, vec![def], &[], rows, true);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    let series = durable(&pool, id);
    let history = history();
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &series, TARGET).unwrap();
    let auth = grant(id, OLD.pod_uid);
    let window = range(10, 12);
    let bytes = size_of::<ExemplarPlan<'_>>()
        + 2 * (size_of::<ExemplarLink<'_>>()
            + OWNER.namespace.len()
            + OWNER.cluster.unwrap().len()
            + OLD.pod_uid.len()
            + TRACE.len()
            + SPAN.len());
    let exact = ExemplarBudget {
        max_scanned: 3,
        max_links: 2,
        max_output_bytes: bytes,
        ..MAX
    };
    let check = |pool: &Pool| {
        assert_eq!(
            bound.read(auth, pool, window, exact).unwrap().links.len(),
            2
        );
        for low in [
            ExemplarBudget {
                max_scanned: 2,
                ..exact
            },
            ExemplarBudget {
                max_links: 1,
                ..exact
            },
            ExemplarBudget {
                max_output_bytes: bytes - 1,
                ..exact
            },
            ExemplarBudget {
                timeout: Duration::ZERO,
                ..exact
            },
        ] {
            assert_eq!(bound.read(auth, pool, window, low), Err(LinkError::Budget));
        }
    };
    check(&pool);
    pool.sim_step_compact_l0_to_l1(parts[0].part_id).unwrap();
    check(&pool);

    let all = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    let wide = ExemplarGrant {
        window: all,
        ..auth
    };
    assert_eq!(bound.read(wide, &pool, all, MAX), Err(LinkError::Budget));
    let single = traces(7, false, 1);
    let limited = DataLinks::for_pods(OWNER, &history, &[single]).unwrap();
    let one = limited.bind_exemplars(TABLET, &series, single).unwrap();
    assert_eq!(one.read(auth, &pool, window, MAX), Err(LinkError::Budget));
}
