// SPDX-License-Identifier: Apache-2.0
//! Compare a Pod batch to independent diagnoses on the same committed pool.

use super::*;

pub(super) const SIDE: &str = "sidecar";

pub(super) fn named(container: &str) -> [SourceGrant<'_>; 6] {
    grants(OLD.pod_uid).map(|source| SourceGrant {
        grant: PodGrant {
            container,
            ..source.grant
        },
        ..source
    })
}

pub(super) fn seed_pair(pool: &mut Pool) -> [[SeriesId; 6]; 2] {
    let id = &[("container_id", "containerd://sidecar-private")];
    [
        seed(pool, CPU_ID, WORKING_ID),
        seed_container(pool, SIDE, id, id),
    ]
}

#[test]
fn only_the_restarting_container_loses_continuity_at_the_new_committed_cut() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let [[_, _, _, _, _, restart], [usage, _, _, working, limit, _]] = seed_pair(&mut pool);
    let app = named("app");
    let mut side = named(SIDE);
    side.reverse();
    let window = range(10, 13);
    side[0].grant.window = window;
    let groups: [&[SourceGrant<'_>]; 2] = [&side, &app];
    let snapshot = |pool: &Pool, seq| {
        let batch = links.read_batch(&groups, pool, window, MAX).unwrap();
        assert_eq!(batch.len(), groups.len());
        let cut = ReadWatermark::new(Epoch::FIRST, seq);
        for (view, group) in batch.iter().zip(groups) {
            let single = links.read(group, pool, window, MAX).unwrap();
            assert_eq!(view, &single);
            assert_eq!(view.memory(), single.memory());
            assert_eq!(view.cpu().watermark, cut);
            assert_eq!(view.container().watermark, cut);
            assert_eq!(view.cpu().container, group[0].grant.container);
        }
        batch
    };

    // Same Pod name and address, and even the right container name, but
    // explicitly from the other Pod lifetime. It must never join the ratio.
    let wrong = define(
        &mut pool,
        OWNER,
        WORKING,
        &[("container", SIDE), ("uid", NEW.pod_uid)],
    );
    let wrong_id = wrong.series_id;
    write(
        &mut pool,
        vec![wrong],
        &[
            (restart, 12, 4.0),
            (usage, 12, 2.5),
            (working, 12, 32.0),
            (limit, 12, 128.0),
            (wrong_id, 12, 999.0),
        ],
        false,
    );
    let before = snapshot(&pool, TabletSeq(2));
    for view in &before {
        assert_eq!(view.restart_delta, Ok(0));
        assert_eq!(view.cpu_delta.unwrap().usage_seconds, Ok(1.25));
        assert_eq!(
            view.memory().unwrap()[1].fraction,
            Err(ContainerGap::ZeroLimit)
        );
    }

    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(3))
        .unwrap();
    let after = snapshot(&pool, TabletSeq(3));
    let cpu = after[0].cpu_delta.unwrap();
    assert_eq!(cpu.usage_seconds, Ok(2.0));
    assert_eq!(cpu.throttled_fraction, Ok(0.25));
    assert_eq!(after[0].restart_delta, Ok(0));
    assert_eq!(after[0].memory().unwrap()[1].fraction, Ok(0.25));
    assert_eq!(after[1].restart_delta, Ok(1));
    assert_eq!(after[1].cpu_delta, Err(Gap::Restarted));
    assert_eq!(after[1].cpu().at(USAGE.resource, 12).unwrap().len(), 1);
    assert_eq!(before[1].restart_delta, Ok(0));
}

#[test]
fn authorize_every_group_before_reading_and_never_return_a_valid_prefix() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    seed_pair(&mut pool);
    let app = named("app");
    let side = named(SIDE);
    let window = range(10, 13);
    let previous = links
        .read_batch(&[&app, &side], &pool, window, MAX)
        .unwrap();
    let denied = |last: &[SourceGrant<'_>]| {
        assert_eq!(
            links.read_batch(&[&app, last], &pool, window, MAX),
            Err(LinkError::Forbidden)
        );
    };
    for i in 0..side.len() {
        let mut revoked = side;
        revoked.swap(i, 0);
        denied(&revoked[1..]);
        revoked[0] = revoked[1];
        denied(&revoked);
        let mut narrowed = side;
        narrowed[i].grant.window = range(10, 12);
        denied(&narrowed);
    }
    let subject = side[0].grant;
    for foreign in [
        PodGrant {
            owner: EntityScope {
                scope: ScopeId(3),
                ..OWNER
            },
            ..subject
        },
        PodGrant {
            tablet: TabletId(2),
            ..subject
        },
        PodGrant {
            pod_uid: NEW.pod_uid,
            ..subject
        },
    ] {
        denied(&side.map(|source| SourceGrant {
            grant: foreign,
            ..source
        }));
    }
    let missing = named("missing");
    assert_eq!(
        links.read_batch(&[&missing, &side[..5]], &pool, window, MAX),
        Err(LinkError::Forbidden)
    );
    assert_eq!(
        links.read_batch(&[&app, &missing], &pool, window, MAX),
        Err(LinkError::Unknown)
    );
    assert_eq!(
        links.read_batch(&[&app, &side, &app], &pool, window, MAX),
        Err(LinkError::InvalidInput)
    );
    assert_eq!(previous.len(), 2);
}

#[test]
fn shared_limits_include_empty_series_stale_rows_and_both_projections() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let [[_, _, _, working, _, _], _] = seed_pair(&mut pool);
    let extra = define(&mut pool, OWNER, USAGE, &[("replica", "b")]);
    let outside = extra.series_id;
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![extra],
        &[(outside, 19, 100.0), (working, 11, stale)],
        true,
    );
    let window = range(10, 13);
    let app = named("app");
    let side = named(SIDE);
    let exact = MetricBudget {
        max_series: 13,
        max_samples: 25,
        ..MAX
    };
    let single_bytes = MetricBudget {
        max_bytes: 12 * 1024,
        ..exact
    };
    for group in [&app, &side] {
        links.read(group, &pool, window, single_bytes).unwrap();
    }
    for groups in [[&app[..], &side[..]], [&side[..], &app[..]]] {
        links.read_batch(&groups, &pool, window, exact).unwrap();
        for low in [
            MetricBudget {
                max_series: 12,
                ..exact
            },
            MetricBudget {
                max_samples: 24,
                ..exact
            },
            single_bytes,
            MetricBudget {
                timeout: Duration::ZERO,
                ..exact
            },
        ] {
            assert_eq!(
                links.read_batch(&groups, &pool, window, low),
                Err(LinkError::Budget)
            );
        }
    }
}

// Only two selected IDs per container. Missing bindings still require grants.
fn seed_sparse<'a>(pool: &mut Pool, names: impl IntoIterator<Item = &'a str>) {
    let mut defs = Vec::new();
    for name in names {
        let labels = &[("container", name), ("container_id", name)];
        defs.push(define(pool, OWNER, USAGE, labels));
        defs.push(define(pool, OWNER, WORKING, labels));
    }
    let points: Vec<_> = defs.iter().map(|d| (d.series_id, 10, 1.0)).collect();
    write(pool, defs, &points, true);
}

#[test]
fn adjacent_placements_share_one_cap_even_with_sparse_evidence() {
    let (_root, mut pool) = setup();
    seed(&mut pool, CPU_ID, WORKING_ID);
    seed_sparse(&mut pool, [SIDE]);
    let placements: Vec<_> = (10..139)
        .map(|from_ms| PodPlacement {
            from_ms,
            until_ms: Some(from_ms + 1),
            ..OLD
        })
        .collect();
    let history = EntityHistory::build(OWNER, &placements, 1 << 20).unwrap();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let mut app = named("app");
    let mut side = named(SIDE);
    let over = range(10, 139);
    for source in app.iter_mut().chain(&mut side) {
        source.grant.window = over;
    }
    // (6 + 2) IDs x 128 adjacent placements = exactly 1024 matches.
    let batch = links
        .read_batch(&[&app, &side], &pool, range(10, 138), MAX)
        .unwrap();
    assert_eq!(batch[0].cpu_delta, Err(Gap::PlacementChanged));
    assert_eq!(batch[1].restart_delta, Err(ContainerGap::Uncovered));
    for group in [&app, &side] {
        links.read(group, &pool, over, MAX).unwrap();
    }
    assert_eq!(
        links.read_batch(&[&app, &side], &pool, over, MAX),
        Err(LinkError::Budget)
    );
    // The placement containing 73 is shared, even with no sample at 73.
    let compared = links
        .compare_batch(&[&app, &side], &pool, 10, 73, 137, MAX)
        .unwrap();
    assert_eq!(compared[0].before.cpu_delta, Err(Gap::PlacementChanged));
    assert_eq!(
        compared[1].after.restart_delta,
        Err(ContainerGap::Uncovered)
    );
    assert_eq!(
        links.compare_batch(&[&app, &side], &pool, 10, 73, 138, MAX),
        Err(LinkError::Budget)
    );
}

#[test]
fn the_explicit_roster_must_be_nonempty_and_bounded() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let max = DiagnosticLinks::MAX_CONTAINERS;
    let names: Vec<_> = (0..=max).map(|i| format!("c{i}")).collect();
    seed_sparse(&mut pool, names[..max].iter().map(String::as_str));
    let auth: Vec<_> = names.iter().map(|name| named(name)).collect();
    let groups: Vec<_> = auth.iter().map(|group| group.as_slice()).collect();
    let window = range(10, 13);
    assert_eq!(
        links.read_batch(&[], &pool, window, MAX),
        Err(LinkError::InvalidInput)
    );
    let full = links
        .read_batch(&groups[..max], &pool, window, MAX)
        .unwrap();
    assert_eq!(full.len(), max);
    assert_eq!(
        links.read_batch(&groups, &pool, window, MAX),
        Err(LinkError::Budget)
    );
}
