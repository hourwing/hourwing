// SPDX-License-Identifier: Apache-2.0
//! Joint reads through the same local tablet, issuer and grants as the resource tests.

#[path = "diagnostic/batch.rs"]
mod batch;
#[path = "diagnostic/compare.rs"]
mod compare;

use super::*;
use hourwing_cluster::entity_links::metrics::container::{ContainerAmount, ContainerGap};
use hourwing_cluster::entity_links::metrics::cpu::{CpuAmount, CpuBinding, CpuCounter, CpuGap};
use hourwing_cluster::entity_links::metrics::diagnostic::{
    DiagnosticGap as Gap, DiagnosticLinks, SourceGrant,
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
const CPU: &[CpuBinding<'static>] = &[USAGE, PERIODS, THROTTLED];
const RUNTIME: &str = "containerd://private-id";
const CPU_ID: &[(&str, &str)] = &[("container_id", RUNTIME)];
const WORKING_ID: &[(&str, &str)] = &[("k8s.container.id", RUNTIME)];

fn grants(uid: &'static str) -> [SourceGrant<'static>; 6] {
    [
        (USAGE.source_id, USAGE.metric),
        (PERIODS.source_id, PERIODS.metric),
        (THROTTLED.source_id, THROTTLED.metric),
        (WORKING.source_id, WORKING.metric),
        (LIMIT.source_id, LIMIT.metric),
        (RESTARTS.source_id, RESTARTS.metric),
    ]
    .map(|(source_id, metric)| SourceGrant {
        source_id,
        metric,
        grant: grant(uid),
    })
}

fn seed(pool: &mut Pool, cpu: &[(&str, &str)], working: &[(&str, &str)]) -> [SeriesId; 6] {
    seed_container(pool, "app", cpu, working)
}

fn seed_container(
    pool: &mut Pool,
    name: &str,
    cpu: &[(&str, &str)],
    working: &[(&str, &str)],
) -> [SeriesId; 6] {
    let container = &[("container", name)][..];
    let cpu = [cpu, container].concat();
    let working = [working, container].concat();
    let defs = [
        define(pool, OWNER, USAGE, &cpu),
        define(pool, OWNER, PERIODS, &cpu),
        define(pool, OWNER, THROTTLED, &cpu),
        define(pool, OWNER, WORKING, &working),
        define(pool, OWNER, LIMIT, container),
        define(pool, OWNER, RESTARTS, container),
    ];
    let ids = defs.each_ref().map(|d| d.series_id);
    let [u, p, t, w, l, r] = ids;
    write(
        pool,
        defs.into(),
        &[
            (u, 10, 0.5),
            (u, 12, 1.75),
            (p, 10, 40.0),
            (p, 12, 52.0),
            (t, 10, 2.0),
            (t, 12, 5.0),
            (w, 10, 32.0),
            (w, 12, 72.0),
            (l, 10, 64.0),
            (l, 12, 0.0),
            (r, 10, 3.0),
            (r, 12, 3.0),
        ],
        true,
    );
    ids
}

#[test]
fn one_committed_cut_preserves_zero_limits_and_blocks_cpu_across_a_restart() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let [u, _, _, w, _, r] = seed(&mut pool, CPU_ID, WORKING_ID);
    let mut auth = grants(OLD.pod_uid);
    auth.reverse();
    let window = range(10, 13);
    auth[0].grant.window = window;
    write(
        &mut pool,
        vec![],
        &[(u, 12, 20.0), (w, 12, 8.0), (r, 12, 4.0)],
        false,
    );
    let before = links.read(&auth, &pool, window, MAX).unwrap();
    let first = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
    assert_eq!(before.cpu().watermark, first);
    assert_eq!(before.container().watermark, first);
    assert_eq!(before.cpu().window, window);
    assert_eq!(before.container().window, window);
    let cpu = before.cpu_delta.unwrap();
    assert_eq!(cpu.usage_seconds, Ok(1.25));
    assert_eq!(cpu.periods, Ok(12));
    assert_eq!(cpu.throttled_periods, Ok(3));
    assert_eq!(cpu.throttled_fraction, Ok(0.25));
    assert_eq!(before.restart_delta, Ok(0));
    let [start, end] = before.memory().unwrap();
    assert_eq!((start.timestamp_ms, end.timestamp_ms), (10, 12));
    assert_eq!(start.fraction, Ok(0.5));
    assert_eq!(end.fraction, Err(ContainerGap::ZeroLimit));
    assert_eq!(
        end.limit.unwrap().samples[0].value.amount,
        ContainerAmount::Bytes(0)
    );
    assert_eq!(
        end.working_set.unwrap().samples[0].value.amount,
        ContainerAmount::Bytes(72)
    );
    for private in [RUNTIME, "never-emit", OLD.pod, "cadvisor"] {
        assert!(!format!("{before:?}").contains(private));
    }

    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = links.read(&auth, &pool, window, MAX).unwrap();
    assert_eq!(after.cpu().watermark.committed_seq, TabletSeq(2));
    assert_eq!(after.cpu().watermark, after.container().watermark);
    assert_eq!(after.restart_delta, Ok(1));
    assert_eq!(after.cpu_delta, Err(Gap::Restarted));
    let raw = after.cpu().at(USAGE.resource, 12).unwrap()[0];
    assert_eq!((raw.series_id, raw.origin.tablet_seq), (u, 2));
    assert_eq!(raw.value.amount, CpuAmount::Seconds(20.0));
    assert_eq!(
        after.container().at(WORKING.resource, 12).unwrap()[0]
            .value
            .amount,
        ContainerAmount::Bytes(8)
    );
    assert_eq!(before.cpu_delta.unwrap().usage_seconds, Ok(1.25));
}

#[test]
fn reused_name_address_and_series_do_not_join_two_pod_uids() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let [u, p, t, w, l, r] = seed(&mut pool, CPU_ID, WORKING_ID);
    let old_only = define(&mut pool, OWNER, WORKING, &[("uid", OLD.pod_uid)]);
    let old = old_only.series_id;
    write(
        &mut pool,
        vec![old_only],
        &[
            (u, 30, 10.0),
            (u, 32, 14.0),
            (p, 30, 20.0),
            (p, 32, 25.0),
            (t, 30, 2.0),
            (t, 32, 2.0),
            (w, 30, 8.0),
            (w, 32, 12.0),
            (l, 30, 32.0),
            (l, 32, 32.0),
            (r, 30, 0.0),
            (r, 32, 0.0),
            (old, 30, 999.0),
        ],
        true,
    );
    let old = links
        .read(&grants(OLD.pod_uid), &pool, range(10, 33), MAX)
        .unwrap();
    assert_eq!(old.cpu().at(USAGE.resource, 30), Err(LinkError::Unknown));
    assert_eq!(
        old.container().at(WORKING.resource, 30),
        Err(LinkError::Unknown)
    );
    assert_eq!(old.restart_delta, Err(ContainerGap::Uncovered));
    assert_eq!(old.cpu_delta, Err(Gap::PlacementChanged));
    assert_eq!(
        old.memory().unwrap()[1].fraction,
        Err(ContainerGap::Uncovered)
    );

    let new = links
        .read(&grants(NEW.pod_uid), &pool, range(30, 33), MAX)
        .unwrap();
    assert_eq!(new.cpu().pod_uid, NEW.pod_uid);
    assert_eq!(new.container().pod_uid, NEW.pod_uid);
    assert_eq!(new.cpu_delta.unwrap().usage_seconds, Ok(4.0));
    assert_eq!(new.memory().unwrap()[0].fraction, Ok(0.25));
    assert_eq!(new.container().at(WORKING.resource, 30).unwrap().len(), 1);
}

#[test]
fn exact_identity_is_required_even_with_matching_source_name_and_cgroup_suffix() {
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let auth = grants(OLD.pod_uid);
    let window = range(10, 13);
    let cgroup = &[("id", "/containers/private-id")][..];
    for (cpu, working, gap) in [
        (
            CPU_ID,
            &[("container.id", "private-id")][..],
            Gap::IdentityConflict,
        ),
        (CPU_ID, cgroup, Gap::UnconfirmedIdentity),
        (cgroup, cgroup, Gap::UnconfirmedIdentity),
        (
            &[("container_id", RUNTIME), ("id", "old")][..],
            &[("container_id", RUNTIME), ("id", "new")][..],
            Gap::IdentityConflict,
        ),
    ] {
        let (_root, mut pool) = setup();
        seed(&mut pool, cpu, working);
        let view = links.read(&auth, &pool, window, MAX).unwrap();
        assert_eq!(view.cpu_delta, Err(gap));
        assert_eq!(view.cpu().at(USAGE.resource, 10).unwrap().len(), 1);
        assert_eq!(view.container().at(WORKING.resource, 12).unwrap().len(), 1);
    }
    for conflict in [
        ("k8s.container.name", "sidecar"),
        ("k8s.cluster.name", "west"),
        ("k8s_namespace_name", "other"),
        ("pod_name", "another-pod"),
        ("k8s.node.uid", NEW.node_uid),
    ] {
        let (_root, mut pool) = setup();
        seed(
            &mut pool,
            &[("container_id", RUNTIME), conflict],
            WORKING_ID,
        );
        assert_eq!(
            links.read(&auth, &pool, window, MAX),
            Err(LinkError::Unknown)
        );
    }
}

#[test]
fn intermediate_resets_staleness_and_missing_endpoints_are_not_zero_changes() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let [u, _, _, _, _, r] = seed(&mut pool, CPU_ID, WORKING_ID);
    let auth = grants(OLD.pod_uid);
    let read = |pool: &Pool, end| links.read(&auth, pool, range(10, end), MAX).unwrap();
    write(&mut pool, vec![], &[(u, 11, 0.0)], true);
    assert_eq!(
        read(&pool, 13).cpu_delta,
        Err(Gap::CpuCounter(USAGE.resource, CpuGap::Decreased))
    );
    write(&mut pool, vec![], &[(u, 11, 1.0), (r, 11, 0.0)], true);
    let reset = read(&pool, 13);
    assert_eq!(reset.restart_delta, Err(ContainerGap::Decreased));
    assert_eq!(
        reset.cpu_delta,
        Err(Gap::RestartCounter(ContainerGap::Decreased))
    );
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(&mut pool, vec![], &[(r, 11, stale)], true);
    assert_eq!(
        read(&pool, 13).cpu_delta,
        Err(Gap::RestartCounter(ContainerGap::Stale))
    );
    assert_eq!(read(&pool, 14).restart_delta, Err(ContainerGap::Missing));
    write(&mut pool, vec![], &[(r, 11, 3.0), (r, 13, 3.0)], true);
    let missing = read(&pool, 14);
    assert_eq!(
        missing.cpu_delta.unwrap().usage_seconds,
        Err(CpuGap::Missing)
    );
    assert_eq!(
        missing.memory().unwrap()[1].fraction,
        Err(ContainerGap::Missing)
    );
}

#[test]
fn each_binding_needs_its_own_current_grant_before_either_read() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let window = range(10, 13);
    let auth = grants(OLD.pod_uid);
    seed(&mut pool, CPU_ID, WORKING_ID);
    let previous = links.read(&auth, &pool, window, MAX).unwrap();
    let denied = |grants: &[SourceGrant<'_>]| {
        assert_eq!(
            links.read(grants, &pool, window, MAX),
            Err(LinkError::Forbidden)
        );
    };
    for i in 0..auth.len() {
        let mut revoked = auth;
        revoked.swap(0, i);
        denied(&revoked[1..]);
        revoked[0] = revoked[1];
        denied(&revoked);
        let mut narrowed = auth;
        narrowed[i].grant.window = range(10, 12);
        denied(&narrowed);
        let mut replaced = auth;
        replaced[i].source_id += 1;
        denied(&replaced);
    }
    let subject = grant(OLD.pod_uid);
    for other in [
        PodGrant {
            owner: EntityScope {
                scope: ScopeId(3),
                ..OWNER
            },
            ..subject
        },
        PodGrant {
            owner: EntityScope {
                namespace: "other",
                ..OWNER
            },
            ..subject
        },
        PodGrant {
            owner: EntityScope {
                cluster: Some("west"),
                ..OWNER
            },
            ..subject
        },
        PodGrant {
            tablet: TabletId(2),
            ..subject
        },
        grant(NEW.pod_uid),
        PodGrant {
            container: "sidecar",
            ..subject
        },
    ] {
        let mut mixed = auth;
        mixed[3].grant = other;
        denied(&mixed);
    }
    assert_eq!(previous.restart_delta, Ok(0));
    assert!(matches!(
        DiagnosticLinks::for_pods(OWNER, &history, CPU, &[WORKING, LIMIT]),
        Err(LinkError::Unbound)
    ));
    let collision = [
        CpuBinding {
            metric: WORKING.metric,
            ..USAGE
        },
        PERIODS,
        THROTTLED,
    ];
    assert!(matches!(
        DiagnosticLinks::for_pods(OWNER, &history, &collision, BINDINGS),
        Err(LinkError::InvalidInput)
    ));
}

#[test]
fn one_budget_charges_empty_series_and_stale_samples_across_both_readers() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let auth = grants(OLD.pod_uid);
    let window = range(10, 13);
    let [u, ..] = seed(&mut pool, CPU_ID, WORKING_ID);
    let exact = MetricBudget {
        max_series: 6,
        max_samples: 12,
        ..MAX
    };
    links.read(&auth, &pool, window, exact).unwrap();
    for low in [
        MetricBudget {
            max_series: 5,
            ..MAX
        },
        MetricBudget {
            max_samples: 11,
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
        assert_eq!(
            links.read(&auth, &pool, window, low),
            Err(LinkError::Budget)
        );
    }
    let extra = define(&mut pool, OWNER, USAGE, &[("replica", "b")]);
    let id = extra.series_id;
    write(&mut pool, vec![extra], &[(id, 19, 100.0)], true);
    assert_eq!(
        links.read(&auth, &pool, window, exact),
        Err(LinkError::Budget)
    );
    let seven = MetricBudget {
        max_series: 7,
        ..exact
    };
    links.read(&auth, &pool, window, seven).unwrap();
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(&mut pool, vec![], &[(u, 11, stale)], true);
    assert_eq!(
        links.read(&auth, &pool, window, seven),
        Err(LinkError::Budget)
    );
    let room = MetricBudget {
        max_samples: 13,
        ..seven
    };
    let view = links.read(&auth, &pool, window, room).unwrap();
    assert_eq!(view.cpu_delta.unwrap().usage_seconds, Err(CpuGap::Stale));
    assert_eq!(
        view.cpu().at(USAGE.resource, 11).unwrap()[0].value.amount,
        CpuAmount::Stale
    );
}

#[test]
fn adjacent_placements_do_not_merge_for_continuity_or_for_the_shared_cap() {
    let (_root, mut pool) = setup();
    seed(&mut pool, CPU_ID, WORKING_ID);
    let placements: Vec<_> = (10..181)
        .map(|from_ms| PodPlacement {
            from_ms,
            until_ms: Some(from_ms + 1),
            ..OLD
        })
        .collect();
    let history = EntityHistory::build(OWNER, &placements, 1 << 20).unwrap();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let mut auth = grants(OLD.pod_uid);
    for source in &mut auth {
        source.grant.window = range(10, 181);
    }
    let split = links.read(&auth, &pool, range(10, 13), MAX).unwrap();
    assert_eq!(split.restart_delta, Err(ContainerGap::PlacementChanged));
    assert_eq!(split.cpu_delta, Err(Gap::PlacementChanged));
    // Six selected IDs, each matching 171 placements, exceed the joint
    // 1024 limit even though each separate read would only see 513.
    assert_eq!(
        links.read(&auth, &pool, range(10, 181), MAX),
        Err(LinkError::Budget)
    );
}
