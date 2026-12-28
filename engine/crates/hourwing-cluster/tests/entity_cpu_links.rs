// SPDX-License-Identifier: Apache-2.0
//! Container CPU evidence through the real committed local tablet reader.

#![forbid(unsafe_code)]

use hourwing_cluster::entity_links::metrics::cpu::{
    CpuAmount, CpuBinding, CpuCounter, CpuGap, CpuLinks,
};
use hourwing_cluster::entity_links::metrics::{MetricBudget, PodGrant};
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
const MAX: MetricBudget = MetricBudget::MAX;
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "deploy",
    replica_set_uid: "rs",
    pod_uid: "uid-old",
    node_uid: "node-a",
    pod: "checkout-0",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
const NEW: PodPlacement<'static> = PodPlacement {
    pod_uid: "uid-new",
    node_uid: "node-b",
    from_ms: 30,
    until_ms: Some(40),
    ..OLD
};
const USAGE: CpuBinding<'static> = CpuBinding {
    resource: CpuCounter::UsageSeconds,
    source_id: 17,
    metric: "container_cpu_usage_seconds_total",
    labels: &[("job", "cadvisor"), ("cpu", "total")],
};
const PERIODS: CpuBinding<'static> = CpuBinding {
    resource: CpuCounter::CfsPeriods,
    source_id: 23,
    metric: "container_cpu_cfs_periods_total",
    labels: &[("job", "cadvisor")],
};
const THROTTLED: CpuBinding<'static> = CpuBinding {
    resource: CpuCounter::CfsThrottledPeriods,
    metric: "container_cpu_cfs_throttled_periods_total",
    ..PERIODS
};
const ALL: &[CpuBinding<'static>] = &[USAGE, PERIODS, THROTTLED];

fn range(min: i64, max: i64) -> TimeRange {
    TimeRange::inclusive(min, max).unwrap()
}

fn grant(uid: &str) -> PodGrant<'_> {
    PodGrant {
        owner: OWNER,
        tablet: TABLET,
        pod_uid: uid,
        container: "api",
        window: range(0, 50),
    }
}

fn history() -> EntityHistory {
    EntityHistory::build(OWNER, &[NEW, OLD], 1 << 20).unwrap()
}

fn open(path: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        path,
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

fn define(
    pool: &mut Pool,
    scope: ScopeId,
    binding: CpuBinding<'_>,
    extra: &[(&str, &str)],
) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", binding.metric),
        ("cluster", OWNER.cluster.unwrap()),
        ("namespace", OWNER.namespace),
        ("pod", OLD.pod),
        ("instance", OLD.instance),
        ("container", "api"),
        ("private", "never-export"),
    ]);
    labels.extend(binding.labels.iter().copied());
    labels.extend(extra.iter().copied());
    let labels = labels
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    let (def, fresh) = pool
        .allocate_series(TABLET, scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(fresh);
    def
}

fn write(
    pool: &mut Pool,
    defs: Vec<SeriesDef>,
    points: &[(SeriesId, i64, f64)],
    starts: &[i64],
    commit: bool,
) {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let batch = NodeWriteBatch {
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
    };
    let result = pool.submit_node_write_batch_with_starts(batch, &[starts.to_vec()]);
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
    if commit {
        pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(seq))
            .unwrap();
    }
}

#[test]
fn seconds_periods_and_throttled_periods_keep_units_and_exact_witnesses_after_reopen() {
    let (root, mut pool) = setup();
    let h = history();
    let links = CpuLinks::for_pods(OWNER, &h, ALL).unwrap();
    let usage = define(&mut pool, OWNER.scope, USAGE, &[]);
    let periods = define(&mut pool, OWNER.scope, PERIODS, &[]);
    let throttled = define(&mut pool, OWNER.scope, THROTTLED, &[]);
    let (u, p, t) = (usage.series_id, periods.series_id, throttled.series_id);
    write(
        &mut pool,
        vec![usage, periods, throttled],
        &[
            (u, 10, 0.0),
            (u, 12, 0.75),
            (u, 14, 0.75),
            (p, 10, 50.0),
            (p, 12, 54.0),
            (p, 14, 54.0),
            (t, 10, 0.0),
            (t, 12, 1.0),
            (t, 14, 1.0),
        ],
        &[2; 9],
        true,
    );

    let check = |pool: &Pool| {
        let view = links
            .read(grant(OLD.pod_uid), pool, range(9, 20), MAX)
            .unwrap();
        let raw = view.metrics();
        assert_eq!(
            (raw.owner, raw.tablet, raw.pod_uid, raw.container),
            (OWNER, TABLET, OLD.pod_uid, "api")
        );
        assert_eq!(
            raw.watermark,
            ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
        );
        assert_eq!(raw.sources.len(), 3);
        for (source, binding) in raw.sources.iter().zip(ALL) {
            assert_eq!(
                (source.resource, source.source_id, source.metric),
                (binding.resource, binding.source_id, binding.metric)
            );
            assert_eq!(source.uncovered, [range(9, 9), range(20, 20)]);
            for sample in &source.samples {
                assert_eq!(sample.placement, range(10, 19));
                assert_eq!(sample.value.start_timestamp_ms, 2);
                assert!(sample.origin.is_visible_at(raw.watermark));
            }
        }
        let zero = view.at(USAGE.resource, 10).unwrap()[0];
        assert_eq!(
            (zero.series_id, zero.timestamp_ms, zero.value.amount),
            (u, 10, CpuAmount::Seconds(0.0))
        );
        assert_eq!(
            view.at(PERIODS.resource, 12).unwrap()[0].value.amount,
            CpuAmount::Periods(54)
        );
        let delta = view.between(10, 12).unwrap();
        assert_eq!(delta.interval, range(10, 12));
        assert_eq!(delta.usage_seconds, Ok(0.75));
        assert_eq!(delta.periods, Ok(4));
        assert_eq!(delta.throttled_periods, Ok(1));
        assert_eq!(delta.throttled_fraction, Ok(0.25));
        let flat = view.between(12, 14).unwrap();
        assert_eq!(flat.usage_seconds, Ok(0.0));
        assert_eq!(flat.periods, Ok(0));
        assert_eq!(flat.throttled_fraction, Err(CpuGap::ZeroPeriods));
        assert!(view.at(USAGE.resource, 11).unwrap().is_empty());
        assert_eq!(
            view.between(11, 12).unwrap().usage_seconds,
            Err(CpuGap::Missing)
        );
        assert_eq!(view.at(USAGE.resource, 20), Err(LinkError::Unknown));
        assert_eq!(
            view.between(10, 20).unwrap().usage_seconds,
            Err(CpuGap::Uncovered)
        );
        for (a, b) in [(10, 10), (12, 10), (8, 10), (10, 21)] {
            assert_eq!(view.between(a, b), Err(LinkError::InvalidInput));
        }
        for private in ["never-export", "cadvisor", OLD.instance, OLD.pod] {
            assert!(!format!("{view:?}").contains(private));
        }
    };
    check(&pool);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    check(&open(root.path()));
}

#[test]
fn late_samples_follow_uid_at_observation_and_never_join_rebuilt_containers() {
    let (_root, mut pool) = setup();
    let h = history();
    let links = CpuLinks::for_pods(OWNER, &h, ALL).unwrap();
    let old = define(&mut pool, OWNER.scope, USAGE, &[("id", "old")]);
    let rebuilt = define(&mut pool, OWNER.scope, USAGE, &[("id", "rebuilt")]);
    let explicit = define(&mut pool, OWNER.scope, PERIODS, &[("uid", OLD.pod_uid)]);
    let (a, b, p) = (old.series_id, rebuilt.series_id, explicit.series_id);
    write(
        &mut pool,
        vec![old, rebuilt, explicit],
        &[
            (a, 10, 2.0),
            (b, 15, 4.0),
            (b, 20, 999.0),
            (b, 29, 998.0),
            (b, 30, 1.0),
            (p, 30, 777.0),
        ],
        &[],
        true,
    );
    write(
        &mut pool,
        vec![],
        &[(b, 19, 8.0), (p, 19, 100.0)],
        &[],
        true,
    );
    let window = range(10, 39);
    let old = links.read(grant(OLD.pod_uid), &pool, window, MAX).unwrap();
    assert_eq!(
        old.between(10, 15).unwrap().usage_seconds,
        Err(CpuGap::SeriesChanged)
    );
    assert_eq!(old.between(15, 19).unwrap().usage_seconds, Ok(4.0));
    assert_eq!(
        old.at(PERIODS.resource, 19).unwrap()[0].origin.tablet_seq,
        2
    );
    assert_eq!(old.at(USAGE.resource, 30), Err(LinkError::Unknown));
    assert_eq!(
        old.between(19, 30).unwrap().usage_seconds,
        Err(CpuGap::Uncovered)
    );
    let new = links.read(grant(NEW.pod_uid), &pool, window, MAX).unwrap();
    assert_eq!(new.metrics().sources[0].samples.len(), 1);
    assert_eq!(
        new.at(USAGE.resource, 30).unwrap()[0].value.amount,
        CpuAmount::Seconds(1.0)
    );
    assert!(new.at(PERIODS.resource, 30).unwrap().is_empty());
    assert_eq!(new.metrics().sources[1].uncovered, [window]);
    assert_eq!(new.at(USAGE.resource, 19), Err(LinkError::Unknown));
    assert_eq!(
        links.read(grant(NEW.pod_uid), &pool, range(20, 29), MAX),
        Err(LinkError::Unknown)
    );

    // Removing the old placement from the issuer's history revokes new reads.
    let revised = EntityHistory::build(OWNER, &[NEW], 1 << 20).unwrap();
    let revised_links = CpuLinks::for_pods(OWNER, &revised, ALL).unwrap();
    assert_eq!(
        revised_links.read(grant(OLD.pod_uid), &pool, window, MAX),
        Err(LinkError::Unknown)
    );
}

#[test]
fn late_stale_winner_revokes_only_after_commit_and_blocks_a_bridge_between_good_points() {
    let (_root, mut pool) = setup();
    let h = history();
    let links = CpuLinks::for_pods(OWNER, &h, &[USAGE]).unwrap();
    let usage = define(&mut pool, OWNER.scope, USAGE, &[]);
    let id = usage.series_id;
    write(
        &mut pool,
        vec![usage],
        &[(id, 10, 1.0), (id, 11, 2.0), (id, 12, 3.0)],
        &[],
        true,
    );
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![],
        &[(id, 11, 4.0), (id, 11, stale)],
        &[],
        false,
    );
    let auth = grant(OLD.pod_uid);
    let window = range(10, 13);
    let before = links.read(auth, &pool, window, MAX).unwrap();
    assert_eq!(
        before.at(USAGE.resource, 11).unwrap()[0].value.amount,
        CpuAmount::Seconds(2.0)
    );
    assert_eq!(before.between(10, 12).unwrap().usage_seconds, Ok(2.0));
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = links.read(auth, &pool, window, MAX).unwrap();
    let revoked = after.at(USAGE.resource, 11).unwrap();
    assert_eq!(revoked.len(), 1);
    assert_eq!(revoked[0].origin.tablet_seq, 2);
    assert_eq!(revoked[0].value.amount, CpuAmount::Stale);
    assert!(after.at(USAGE.resource, 13).unwrap().is_empty());
    assert_eq!(
        after.between(10, 11).unwrap().usage_seconds,
        Err(CpuGap::Stale)
    );
    assert_eq!(
        after.between(10, 12).unwrap().usage_seconds,
        Err(CpuGap::Stale)
    );
    assert_eq!(
        after.between(12, 13).unwrap().usage_seconds,
        Err(CpuGap::Missing)
    );
    assert_eq!(after.between(10, 12).unwrap().periods, Err(CpuGap::Unbound));
    assert_eq!(after.at(PERIODS.resource, 11), Err(LinkError::Unbound));
    assert_eq!(
        links.read(
            auth,
            &pool,
            window,
            MetricBudget {
                max_samples: 2,
                ..MAX
            }
        ),
        Err(LinkError::Budget)
    );
    assert_eq!(before.metrics().watermark.committed_seq, TabletSeq::FIRST);
    assert_eq!(before.between(10, 12).unwrap().usage_seconds, Ok(2.0));
}

#[test]
fn decreases_changed_starts_and_invalid_counts_keep_the_observed_values() {
    let (_root, mut pool) = setup();
    let h = history();
    let links = CpuLinks::for_pods(OWNER, &h, ALL).unwrap();
    let usage = define(&mut pool, OWNER.scope, USAGE, &[]);
    let periods = define(&mut pool, OWNER.scope, PERIODS, &[]);
    let (u, p) = (usage.series_id, periods.series_id);
    write(
        &mut pool,
        vec![usage, periods],
        &[
            (u, 10, 3.0),
            (u, 11, 0.0),
            (u, 12, 4.0),
            (u, 13, 5.0),
            (u, 14, -1.0),
            (u, 15, f64::NAN),
            (p, 10, 6.0),
            (p, 11, 2.0),
            (p, 12, 2.5),
            (p, 13, (1_u64 << 53) as f64),
        ],
        &[1, 1, 1, 12, 12, 12, 1, 1, 1, 1],
        true,
    );
    let view = links
        .read(grant(OLD.pod_uid), &pool, range(10, 15), MAX)
        .unwrap();
    let reset = view.between(10, 11).unwrap();
    assert_eq!(reset.usage_seconds, Err(CpuGap::Decreased));
    assert_eq!(reset.periods, Err(CpuGap::Decreased));
    assert_eq!(reset.throttled_fraction, Err(CpuGap::Decreased));
    assert_eq!(
        view.at(USAGE.resource, 11).unwrap()[0].value.amount,
        CpuAmount::Seconds(0.0)
    );
    assert_eq!(
        view.between(10, 12).unwrap().usage_seconds,
        Err(CpuGap::Decreased)
    );
    assert_eq!(
        view.between(12, 13).unwrap().usage_seconds,
        Err(CpuGap::StartChanged)
    );
    assert_eq!(
        view.between(13, 14).unwrap().usage_seconds,
        Err(CpuGap::Invalid)
    );
    assert_eq!(view.between(11, 12).unwrap().periods, Err(CpuGap::Invalid));
    for (kind, ts, v) in [
        (USAGE.resource, 14, -1.0),
        (USAGE.resource, 15, f64::NAN),
        (PERIODS.resource, 12, 2.5),
        (PERIODS.resource, 13, (1_u64 << 53) as f64),
    ] {
        assert_eq!(
            view.at(kind, ts).unwrap()[0].value.amount,
            CpuAmount::InvalidFloat(v.to_bits())
        );
    }
}

#[test]
fn a_ratio_requires_matching_issuer_source_and_all_actual_labels() {
    let (_root, mut pool) = setup();
    let h = history();
    let both = [PERIODS, THROTTLED];
    let links = CpuLinks::for_pods(OWNER, &h, &both).unwrap();
    let periods = define(
        &mut pool,
        OWNER.scope,
        PERIODS,
        &[("cpu", "0"), ("replica", "a")],
    );
    let replica = define(
        &mut pool,
        OWNER.scope,
        THROTTLED,
        &[("cpu", "0"), ("replica", "b")],
    );
    let cpu = define(
        &mut pool,
        OWNER.scope,
        THROTTLED,
        &[("cpu", "1"), ("replica", "a")],
    );
    let extra = define(
        &mut pool,
        OWNER.scope,
        THROTTLED,
        &[("cpu", "0"), ("replica", "a"), ("zone", "x")],
    );
    let matched = define(
        &mut pool,
        OWNER.scope,
        THROTTLED,
        &[("cpu", "0"), ("replica", "a")],
    );
    let p = periods.series_id;
    let mut points = Vec::new();
    for (ts, def) in [(10, &replica), (12, &cpu), (14, &extra), (16, &matched)] {
        points.extend([
            (p, ts, 10.0),
            (p, ts + 1, 14.0),
            (def.series_id, ts, 1.0),
            (def.series_id, ts + 1, 2.0),
        ]);
    }
    write(
        &mut pool,
        vec![periods, replica, cpu, extra, matched],
        &points,
        &[],
        true,
    );
    let auth = grant(OLD.pod_uid);
    for ts in [10, 12, 14, 16] {
        let view = links.read(auth, &pool, range(ts, ts + 1), MAX).unwrap();
        let delta = view.between(ts, ts + 1).unwrap();
        assert_eq!(delta.periods, Ok(4));
        assert_eq!(delta.throttled_periods, Ok(1));
        if ts == 16 {
            assert_eq!(delta.throttled_fraction, Ok(0.25));
        } else {
            assert_eq!(delta.throttled_fraction, Err(CpuGap::IncompatibleSources));
        }
    }
    let split = [
        PERIODS,
        CpuBinding {
            source_id: 42,
            ..THROTTLED
        },
    ];
    let split = CpuLinks::for_pods(OWNER, &h, &split).unwrap();
    let view = split.read(auth, &pool, range(16, 17), MAX).unwrap();
    assert_eq!(
        view.between(16, 17).unwrap().throttled_fraction,
        Err(CpuGap::IncompatibleSources)
    );
}

#[test]
fn separate_replicas_cpus_and_unaligned_or_impossible_periods_are_not_combined() {
    let (_root, mut pool) = setup();
    let h = history();
    let any_cpu = CpuBinding {
        labels: &[("job", "cadvisor")],
        ..USAGE
    };
    let bindings = [any_cpu, PERIODS, THROTTLED];
    let links = CpuLinks::for_pods(OWNER, &h, &bindings).unwrap();
    let first = define(&mut pool, OWNER.scope, USAGE, &[("cpu", "0")]);
    let second = define(&mut pool, OWNER.scope, USAGE, &[("cpu", "1")]);
    let replica = define(
        &mut pool,
        OWNER.scope,
        USAGE,
        &[("cpu", "1"), ("replica", "b")],
    );
    let period = define(&mut pool, OWNER.scope, PERIODS, &[]);
    let throttled = define(&mut pool, OWNER.scope, THROTTLED, &[]);
    let (a, b, c, p, t) = (
        first.series_id,
        second.series_id,
        replica.series_id,
        period.series_id,
        throttled.series_id,
    );
    write(
        &mut pool,
        vec![first, second, replica, period, throttled],
        &[
            (a, 10, 1.0),
            (a, 11, 2.0),
            (b, 11, 5.0),
            (c, 11, 8.0),
            (a, 12, 3.0),
            (p, 10, 10.0),
            (p, 11, 12.0),
            (p, 12, 14.0),
            (p, 13, 15.0),
            (p, 14, 20.0),
            (t, 10, 1.0),
            (t, 12, 2.0),
            (t, 13, 4.0),
            (t, 14, 4.0),
        ],
        &[],
        true,
    );
    let view = links
        .read(grant(OLD.pod_uid), &pool, range(10, 14), MAX)
        .unwrap();
    let ids: Vec<_> = view
        .at(USAGE.resource, 11)
        .unwrap()
        .iter()
        .map(|s| s.series_id)
        .collect();
    assert_eq!(ids, [a, b, c]);
    let delta = view.between(10, 12).unwrap();
    assert_eq!(delta.usage_seconds, Err(CpuGap::Ambiguous));
    assert_eq!(delta.throttled_fraction, Err(CpuGap::UnalignedScrapes));
    assert_eq!(
        view.between(10, 11).unwrap().throttled_fraction,
        Err(CpuGap::Missing)
    );
    assert_eq!(
        view.between(12, 13).unwrap().throttled_fraction,
        Err(CpuGap::InconsistentPeriods)
    );
    // The full difference (2 out of 6) would conceal the impossible 2 of 1.
    assert_eq!(
        view.between(12, 14).unwrap().throttled_fraction,
        Err(CpuGap::InconsistentPeriods)
    );
    assert_eq!(view.between(13, 14).unwrap().throttled_fraction, Ok(0.0));
}

#[test]
fn exact_container_cpu_and_tenant_filters_share_the_existing_read_budget() {
    let (_root, mut pool) = setup();
    let h = history();
    let links = CpuLinks::for_pods(OWNER, &h, ALL).unwrap();
    let defs = vec![
        define(&mut pool, OWNER.scope, USAGE, &[]),
        define(&mut pool, OWNER.scope, PERIODS, &[]),
        define(&mut pool, OWNER.scope, THROTTLED, &[]),
        define(&mut pool, OWNER.scope, USAGE, &[("job", "other")]),
        define(&mut pool, OWNER.scope, USAGE, &[("cpu", "0")]),
        define(&mut pool, OWNER.scope, USAGE, &[("container", "sidecar")]),
        define(&mut pool, OWNER.scope, USAGE, &[("namespace", "other")]),
        define(&mut pool, OWNER.scope, USAGE, &[("uid", NEW.pod_uid)]),
        define(&mut pool, OWNER.scope, USAGE, &[("cluster", "west")]),
    ];
    let good = defs[0].series_id;
    let points: Vec<_> = defs
        .iter()
        .enumerate()
        .map(|(n, d)| (d.series_id, 12, n as f64))
        .collect();
    write(&mut pool, defs, &points, &[], true);
    let other = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let foreign = define(&mut pool, other.scope, USAGE, &[]);
    let foreign_id = foreign.series_id;
    write(
        &mut pool,
        vec![foreign],
        &[(foreign_id, 12, 500.0)],
        &[],
        true,
    );
    let auth = grant(OLD.pod_uid);
    let window = range(10, 19);
    let budget = MetricBudget {
        max_samples: 3,
        max_series: 3,
        ..MAX
    };
    let view = links.read(auth, &pool, window, budget).unwrap();
    let usage = view.at(USAGE.resource, 12).unwrap();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].series_id, good);
    assert_eq!(usage[0].value.amount, CpuAmount::Seconds(0.0));
    assert_eq!(
        links.read(
            PodGrant {
                owner: other,
                ..auth
            },
            &pool,
            window,
            MAX
        ),
        Err(LinkError::Forbidden)
    );
    assert_eq!(
        links.read(auth, &pool, range(-1, 10), MAX),
        Err(LinkError::Forbidden)
    );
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
    let long = range(0, 86_400_000);
    assert_eq!(
        links.read(
            PodGrant {
                window: long,
                ..auth
            },
            &pool,
            long,
            MAX
        ),
        Err(LinkError::Budget)
    );
    assert_eq!(
        CpuLinks::default().read(auth, &pool, window, MAX),
        Err(LinkError::Disabled)
    );
    let empty = CpuLinks::for_pods(OWNER, &h, &[]).unwrap();
    assert_eq!(
        empty.read(auth, &pool, window, MAX),
        Err(LinkError::Unbound)
    );
    for wrong_metric in [
        USAGE.metric,
        PERIODS.metric,
        "container_cpu_cfs_throttled_seconds_total",
    ] {
        let bindings = [CpuBinding {
            metric: wrong_metric,
            ..THROTTLED
        }];
        assert!(matches!(
            CpuLinks::for_pods(OWNER, &h, &bindings),
            Err(LinkError::InvalidInput)
        ));
    }
    for duplicate in [
        USAGE,
        CpuBinding {
            metric: USAGE.metric,
            ..PERIODS
        },
    ] {
        assert!(matches!(
            CpuLinks::for_pods(OWNER, &h, &[USAGE, duplicate]),
            Err(LinkError::InvalidInput)
        ));
    }
    for labels in [
        [("container", "other")],
        [("cpu", "0|1")],
        [("__name__", USAGE.metric)],
    ] {
        assert!(matches!(
            CpuLinks::for_pods(
                OWNER,
                &h,
                &[CpuBinding {
                    labels: &labels,
                    ..USAGE
                }]
            ),
            Err(LinkError::InvalidInput)
        ));
    }
    assert!(matches!(
        CpuLinks::for_pods(OWNER, &h, &[USAGE, PERIODS, THROTTLED, USAGE]),
        Err(LinkError::InvalidInput)
    ));
}

#[test]
fn even_the_same_series_and_uid_cannot_cross_a_path_change() {
    let (_root, mut pool) = setup();
    let moved = PodPlacement {
        from_ms: 20,
        until_ms: None,
        node_uid: "node-b",
        ..OLD
    };
    let h = EntityHistory::build(OWNER, &[OLD, moved], 1 << 20).unwrap();
    let links = CpuLinks::for_pods(OWNER, &h, ALL).unwrap();
    let usage = define(&mut pool, OWNER.scope, USAGE, &[]);
    let u = usage.series_id;
    write(
        &mut pool,
        vec![usage],
        &[(u, 19, 1.0), (u, 20, 2.0)],
        &[],
        true,
    );
    let view = links
        .read(grant(OLD.pod_uid), &pool, range(19, 20), MAX)
        .unwrap();
    assert_eq!(
        view.between(19, 20).unwrap().usage_seconds,
        Err(CpuGap::PlacementChanged)
    );
}
