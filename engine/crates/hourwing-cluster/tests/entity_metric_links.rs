// SPDX-License-Identifier: Apache-2.0
//! Offline Pod DataLink reads through the real tablet files and committed pin.

#![forbid(unsafe_code)]

#[path = "entity_metric_links/container.rs"]
mod container;
#[path = "entity_metric_links/diagnostic.rs"]
mod diagnostic;

use hourwing_cluster::entity_links::metrics::{
    MetricBinding, MetricBudget, MetricLinks, PodGrant, Resource,
};
use hourwing_cluster::entity_links::LinkError;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{EntityHistory, EntityScope, PodPlacement};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::BTreeMap;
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
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "deploy",
    replica_set_uid: "rs-1",
    pod_uid: "uid-old",
    node_uid: "node-a",
    pod: "checkout-0",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
// The name AND endpoint are reused after a deletion gap.
const NEW: PodPlacement<'static> = PodPlacement {
    pod_uid: "uid-new",
    node_uid: "node-b",
    from_ms: 30,
    until_ms: Some(40),
    ..OLD
};
const WORKING: MetricBinding<'static> = MetricBinding {
    resource: Resource::WorkingSetBytes,
    source_id: 17,
    metric: "container_memory_working_set_bytes",
    labels: &[("job", "cadvisor")],
};
const LIMIT: MetricBinding<'static> = MetricBinding {
    resource: Resource::MemoryLimitBytes,
    source_id: 21,
    metric: "kube_pod_container_resource_limits",
    labels: &[("job", "ksm"), ("resource", "memory"), ("unit", "byte")],
};
const RESTARTS: MetricBinding<'static> = MetricBinding {
    resource: Resource::RestartsTotal,
    source_id: 21,
    metric: "kube_pod_container_status_restarts_total",
    labels: &[("job", "ksm")],
};
const BINDINGS: &[MetricBinding<'static>] = &[WORKING, LIMIT, RESTARTS];
const MAX: MetricBudget = MetricBudget::MAX;

fn range(start: i64, end: i64) -> TimeRange {
    TimeRange::half_open(start, end).unwrap()
}

fn grant(uid: &str) -> PodGrant<'_> {
    PodGrant {
        owner: OWNER,
        tablet: TABLET,
        pod_uid: uid,
        container: "app",
        window: range(0, 50),
    }
}

fn history() -> EntityHistory {
    EntityHistory::build(OWNER, &[NEW, OLD], 1 << 20).unwrap()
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

fn define<R>(
    pool: &mut Pool,
    owner: EntityScope<'_>,
    binding: MetricBinding<'_, R>,
    extra: &[(&str, &str)],
) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", binding.metric),
        ("cluster", owner.cluster.unwrap()),
        ("container", "app"),
        ("instance", OLD.instance),
        ("namespace", owner.namespace),
        ("pod", OLD.pod),
        ("token", "never-emit"),
    ]);
    labels.extend(binding.labels.iter().copied());
    labels.extend(extra.iter().copied());
    let labels = labels
        .into_iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    let (def, fresh) = pool
        .allocate_series(TABLET, owner.scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(fresh);
    def
}

fn write(pool: &mut Pool, defs: Vec<SeriesDef>, points: &[(SeriesId, i64, f64)], commit: bool) {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: defs.first().map_or(OWNER.scope, |d| d.scope_id),
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: points
                .iter()
                .map(|&(id, t, v)| (id, t, SampleValue::Float(v)))
                .collect(),
            exemplars: vec![],
        }],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
    if commit {
        pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(seq))
            .unwrap();
    }
}

#[test]
fn committed_resources_follow_uid_at_sample_time_through_checkpoint_and_reopen() {
    let (root, mut pool) = setup();
    let history = history();
    let links = MetricLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    // One UID-less cAdvisor series spans both lifetimes. KSM also supplies
    // explicit UIDs, including late points which contradict the new owner.
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let old = define(
        &mut pool,
        OWNER,
        LIMIT,
        &[("uid", OLD.pod_uid), ("instance", "")],
    );
    let new = define(
        &mut pool,
        OWNER,
        LIMIT,
        &[("pod_uid", NEW.pod_uid), ("instance", "")],
    );
    let counter = define(
        &mut pool,
        OWNER,
        RESTARTS,
        &[("uid", NEW.pod_uid), ("instance", "")],
    );
    let (w, a, b, r) = (
        ws.series_id,
        old.series_id,
        new.series_id,
        counter.series_id,
    );
    write(
        &mut pool,
        vec![ws, old, new, counter],
        &[
            (w, 9, 999.0),
            (w, 10, 0.0),
            (w, 19, 64.0),
            (w, 20, 777.0),
            (w, 29, 888.0),
            (w, 30, 96.0),
            (w, 31, 97.0),
            (w, 40, 666.0),
            (a, 19, 128.0),
            (a, 30, 1024.0),
            (b, 19, 2048.0),
            (b, 30, 256.0),
            (r, 30, 8.0),
            (r, 31, 0.0),
            (r, 32, 1.0),
        ],
        true,
    );

    let check = |pool: &Pool| {
        let window = range(9, 41);
        let first = links.read(grant(OLD.pod_uid), pool, window, MAX).unwrap();
        assert_eq!(first.pod_uid, OLD.pod_uid);
        assert_eq!(first.sources[0].uncovered, [range(9, 10), range(20, 41)]);
        assert_eq!(first.at(WORKING.resource, 10).unwrap()[0].value, 0.0);
        assert_eq!(first.at(LIMIT.resource, 19).unwrap()[0].value, 128.0);
        assert_eq!(first.at(WORKING.resource, 20), Err(LinkError::Unknown));
        assert_eq!(first.at(LIMIT.resource, 30), Err(LinkError::Unknown));
        assert_eq!(first.sources[2].uncovered, [window]);
        assert!(first.at(RESTARTS.resource, 19).unwrap().is_empty());

        let next = links.read(grant(NEW.pod_uid), pool, window, MAX).unwrap();
        assert_eq!(
            (next.owner, next.tablet, next.window),
            (OWNER, TABLET, window)
        );
        assert_eq!((next.pod_uid, next.container), (NEW.pod_uid, "app"));
        assert_eq!(
            next.watermark,
            ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
        );
        assert_eq!(next.sources.len(), BINDINGS.len());
        for (source, expected) in next.sources.iter().zip(BINDINGS) {
            assert_eq!(
                (source.resource, source.metric, source.source_id),
                (expected.resource, expected.metric, expected.source_id)
            );
            assert_eq!(source.uncovered, [range(9, 30), range(40, 41)]);
            for p in &source.samples {
                assert_eq!(p.placement, range(30, 40));
                assert!(p.origin.is_visible_at(next.watermark));
            }
        }
        let rows = |i: usize| {
            next.sources[i]
                .samples
                .iter()
                .map(|p| (p.series_id, p.timestamp_ms, p.value))
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(0), [(w, 30, 96.0), (w, 31, 97.0)]);
        assert_eq!(rows(1), [(b, 30, 256.0)]);
        assert_eq!(rows(2), [(r, 30, 8.0), (r, 31, 0.0), (r, 32, 1.0)]);
        assert!(next.at(LIMIT.resource, 31).unwrap().is_empty());
        assert_eq!(next.at(WORKING.resource, 40), Err(LinkError::Unknown));
        assert_eq!(next.at(WORKING.resource, 41), Err(LinkError::InvalidInput));
        for private in [OLD.instance, OLD.pod, "never-emit", "cadvisor"] {
            assert!(!format!("{next:?}").contains(private));
        }
    };
    check(&pool);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    check(&pool);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    check(&open(root.path()));
}

#[test]
fn exact_filters_do_not_leak_other_containers_tenants_or_unregistered_metrics() {
    let (_root, mut pool) = setup();
    let history = history();
    const CUSTOM: MetricBinding<'static> = MetricBinding {
        metric: "tenant_custom_bytes",
        ..WORKING
    };
    let bindings = [CUSTOM, LIMIT];
    let links = MetricLinks::for_pods(OWNER, &history, &bindings).unwrap();
    let good = define(&mut pool, OWNER, CUSTOM, &[]);
    let id = good.series_id;
    let defs = vec![
        good,
        define(&mut pool, OWNER, WORKING, &[]),
        define(&mut pool, OWNER, CUSTOM, &[("job", "other")]),
        define(&mut pool, OWNER, CUSTOM, &[("container", "sidecar")]),
        define(&mut pool, OWNER, CUSTOM, &[("container", "")]),
        define(&mut pool, OWNER, CUSTOM, &[("namespace", "dev")]),
        define(&mut pool, OWNER, CUSTOM, &[("cluster", "west")]),
        define(&mut pool, OWNER, CUSTOM, &[("pod", "peer")]),
        define(&mut pool, OWNER, CUSTOM, &[("instance", "192.0.2.9:8080")]),
        define(
            &mut pool,
            OWNER,
            CUSTOM,
            &[("uid", OLD.pod_uid), ("pod_uid", NEW.pod_uid)],
        ),
        define(&mut pool, OWNER, LIMIT, &[("resource", "cpu")]),
        define(&mut pool, OWNER, LIMIT, &[("unit", "core")]),
    ];
    let points: Vec<_> = defs
        .iter()
        .enumerate()
        .map(|(i, d)| (d.series_id, 12, i as f64))
        .collect();
    write(&mut pool, defs, &points, true);
    let other = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let foreign = define(&mut pool, other, CUSTOM, &[]);
    let foreign_id = foreign.series_id;
    write(&mut pool, vec![foreign], &[(foreign_id, 12, 1000.0)], true);

    let auth = grant(OLD.pod_uid);
    let window = range(10, 20);
    let budget = MetricBudget {
        max_samples: 1,
        max_series: 1,
        ..MAX
    };
    let result = links.read(auth, &pool, window, budget).unwrap();
    let samples = result.at(CUSTOM.resource, 12).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!((samples[0].series_id, samples[0].value), (id, 0.0));
    assert_eq!(result.sources[1].uncovered, [window]);
    assert!(result.at(LIMIT.resource, 12).unwrap().is_empty());
    assert_eq!(result.at(RESTARTS.resource, 12), Err(LinkError::Unbound));
    for uid in [OLD.pod, "missing", NEW.pod_uid] {
        assert_eq!(
            links.read(grant(uid), &pool, window, MAX),
            Err(LinkError::Unknown)
        );
    }
    let empty = links.read(auth, &pool, range(13, 15), MAX).unwrap();
    assert!(empty.sources[0].uncovered.is_empty());
    assert!(empty.at(CUSTOM.resource, 13).unwrap().is_empty());
    assert_eq!(
        links.read(auth, &pool, range(20, 30), MAX),
        Err(LinkError::Unknown)
    );
}

#[test]
fn stale_winners_and_pending_writes_never_backfill_an_instant() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = MetricLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let w = ws.series_id;
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(&mut pool, vec![ws], &[(w, 10, 16.0), (w, 11, stale)], true);
    let limit = define(&mut pool, OWNER, LIMIT, &[]);
    let l = limit.series_id;
    write(
        &mut pool,
        vec![limit],
        &[(w, 10, stale), (w, 11, 32.0), (l, 11, 0.0)],
        false,
    );

    let auth = grant(OLD.pod_uid);
    let window = range(10, 13);
    let before = links.read(auth, &pool, window, MAX).unwrap();
    assert_eq!(before.watermark.committed_seq, TabletSeq::FIRST);
    assert_eq!(before.at(WORKING.resource, 10).unwrap()[0].value, 16.0);
    assert!(before.at(WORKING.resource, 11).unwrap().is_empty());
    assert!(before.at(LIMIT.resource, 11).unwrap().is_empty());
    let one = MetricBudget {
        max_samples: 1,
        ..MAX
    };
    assert_eq!(links.read(auth, &pool, window, one), Err(LinkError::Budget));

    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = links.read(auth, &pool, window, MAX).unwrap();
    assert_eq!(after.watermark.committed_seq, TabletSeq(2));
    assert!(after.at(WORKING.resource, 10).unwrap().is_empty());
    assert_eq!(after.at(WORKING.resource, 11).unwrap()[0].value, 32.0);
    assert_eq!(after.at(LIMIT.resource, 11).unwrap()[0].value, 0.0);
    assert!(after.at(WORKING.resource, 12).unwrap().is_empty());
}

#[test]
fn independent_scrapes_remain_raw_and_budgets_apply_across_all_sources() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = MetricLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let first = define(&mut pool, OWNER, WORKING, &[("replica", "a")]);
    let second = define(&mut pool, OWNER, WORKING, &[("replica", "b")]);
    let limit = define(&mut pool, OWNER, LIMIT, &[]);
    let (a, b, l) = (first.series_id, second.series_id, limit.series_id);
    write(
        &mut pool,
        vec![first, second, limit],
        &[(a, 12, 1.0), (a, 12, 2.0), (b, 12, 3.0), (l, 12, 4.0)],
        true,
    );
    let auth = grant(OLD.pod_uid);
    let window = range(12, 13);
    let budget = MetricBudget {
        max_series: 3,
        max_samples: 3,
        ..MAX
    };
    let result = links.read(auth, &pool, window, budget).unwrap();
    let rows = result.at(WORKING.resource, 12).unwrap();
    let values: Vec<_> = rows.iter().map(|p| (p.series_id, p.value)).collect();
    assert_eq!(values, [(a, 2.0), (b, 3.0)]);
    assert_eq!(result.at(LIMIT.resource, 12).unwrap()[0].value, 4.0);

    for low in [
        MetricBudget {
            max_series: 2,
            ..MAX
        },
        MetricBudget {
            max_samples: 2,
            ..MAX
        },
        MetricBudget {
            max_bytes: 1,
            ..MAX
        },
        MetricBudget {
            timeout: Duration::ZERO,
            ..MAX
        },
    ] {
        assert_eq!(links.read(auth, &pool, window, low), Err(LinkError::Budget));
    }
    let long = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    let wide = PodGrant {
        window: long,
        ..auth
    };
    assert_eq!(links.read(wide, &pool, long, MAX), Err(LinkError::Budget));
    let invalid = TimeRange {
        min_ts: 12,
        max_ts: 10,
    };
    assert_eq!(
        links.read(auth, &pool, invalid, MAX),
        Err(LinkError::InvalidInput)
    );
}

#[test]
fn caller_time_and_issuer_are_checked_before_binding_or_tablet_lookup() {
    let (_root, mut pool) = setup();
    let history = history();
    let auth = PodGrant {
        tablet: TabletId(99),
        ..grant(OLD.pod_uid)
    };
    let window = range(10, 20);
    let disabled = MetricLinks::default();
    assert_eq!(
        disabled.read(auth, &pool, window, MAX),
        Err(LinkError::Disabled)
    );
    let empty = MetricLinks::for_pods(OWNER, &history, &[]).unwrap();
    assert_eq!(
        empty.read(auth, &pool, window, MAX),
        Err(LinkError::Unbound)
    );
    assert_eq!(
        empty.read(auth, &pool, range(-1, 20), MAX),
        Err(LinkError::Forbidden)
    );
    let links = MetricLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    assert_eq!(
        links.read(auth, &pool, window, MAX),
        Err(LinkError::Unavailable)
    );
    assert_eq!(
        links.read(auth, &pool, range(10, 51), MAX),
        Err(LinkError::Forbidden)
    );
    for other in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            namespace: "qa",
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
    ] {
        let foreign = PodGrant {
            owner: other,
            ..auth
        };
        assert_eq!(
            empty.read(foreign, &pool, window, MAX),
            Err(LinkError::Forbidden)
        );
        let ws = define(&mut pool, other, WORKING, &[]);
        let id = ws.series_id;
        write(&mut pool, vec![ws], &[(id, 12, 500.0)], true);
        let path = PodPlacement {
            owner: other,
            ..OLD
        };
        let wrong = EntityHistory::build(other, &[path], 1 << 20).unwrap();
        let mixed = MetricLinks::for_pods(OWNER, &wrong, BINDINGS).unwrap();
        assert_eq!(
            mixed.read(grant(OLD.pod_uid), &pool, window, MAX),
            Err(LinkError::Forbidden)
        );
    }
}

#[test]
fn reject_ambiguous_registration_and_conflicting_evidence() {
    let history = history();
    for invalid in [
        MetricBinding {
            metric: "rate(foo[1m])",
            ..WORKING
        },
        MetricBinding {
            metric: "*",
            ..WORKING
        },
        MetricBinding {
            labels: &[("job", "a|b")],
            ..WORKING
        },
        MetricBinding {
            labels: &[("job", "one"), ("job", "two")],
            ..WORKING
        },
        MetricBinding {
            labels: &[("container", "sidecar")],
            ..WORKING
        },
        MetricBinding {
            labels: &[("__name__", LIMIT.metric)],
            ..WORKING
        },
    ] {
        assert!(matches!(
            MetricLinks::for_pods(OWNER, &history, &[invalid]),
            Err(LinkError::InvalidInput)
        ));
    }
    for duplicate in [
        WORKING,
        MetricBinding {
            metric: WORKING.metric,
            ..LIMIT
        },
    ] {
        assert!(matches!(
            MetricLinks::for_pods(OWNER, &history, &[WORKING, duplicate]),
            Err(LinkError::InvalidInput)
        ));
    }
    let (_root, mut pool) = setup();
    let links = MetricLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let bad = define(&mut pool, OWNER, LIMIT, &[("node_uid", NEW.node_uid)]);
    let (w, b) = (ws.series_id, bad.series_id);
    write(
        &mut pool,
        vec![ws, bad],
        &[
            (w, 12, 2.0),
            (b, 12, 4.0),
            (w, 13, 1.0),
            (w, 14, f64::INFINITY),
        ],
        true,
    );
    assert_eq!(
        links.read(grant(OLD.pod_uid), &pool, range(10, 13), MAX),
        Err(LinkError::Unknown)
    );
    assert_eq!(
        links.read(grant(OLD.pod_uid), &pool, range(13, 15), MAX),
        Err(LinkError::Unavailable)
    );
}

#[test]
fn a_changed_endpoint_splits_source_coverage_even_when_the_uid_survives() {
    let (_root, mut pool) = setup();
    let moved = PodPlacement {
        instance: "192.0.2.9:8080",
        from_ms: 25,
        until_ms: None,
        ..OLD
    };
    let history = EntityHistory::build(OWNER, &[OLD, moved], 1 << 20).unwrap();
    let links = MetricLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let limit = define(
        &mut pool,
        OWNER,
        LIMIT,
        &[("instance", ""), ("uid", OLD.pod_uid)],
    );
    let (w, l) = (ws.series_id, limit.series_id);
    write(
        &mut pool,
        vec![ws, limit],
        &[
            (w, 19, 16.0),
            (w, 25, 64.0),
            (l, 19, 32.0),
            (l, 21, 64.0),
            (l, 25, 128.0),
        ],
        true,
    );

    let result = links
        .read(grant(OLD.pod_uid), &pool, range(18, 27), MAX)
        .unwrap();
    assert_eq!(result.sources[0].uncovered, [range(20, 27)]);
    assert_eq!(result.sources[1].uncovered, [range(20, 25)]);
    assert_eq!(result.at(LIMIT.resource, 21), Err(LinkError::Unknown));
    assert!(result.at(WORKING.resource, 25).unwrap().is_empty());
    let limit = result.at(LIMIT.resource, 25).unwrap();
    assert_eq!(limit.len(), 1);
    assert_eq!((limit[0].value, limit[0].placement), (128.0, range(25, 27)));
}
