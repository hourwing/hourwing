// SPDX-License-Identifier: Apache-2.0
//! Reuse the parent integration test's real pool, issuer and exact selectors.

use super::*;
use hourwing_cluster::entity_links::metrics::container::{
    ContainerAmount as Amount, ContainerGap as Gap, ContainerLinks,
};

#[test]
fn cross_collector_evidence_follows_the_uid_through_late_arrival_and_reopen() {
    let (root, mut pool) = setup();
    let history = history();
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    // The UID-less series span two owners of both the Pod name and endpoint.
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let counter = define(&mut pool, OWNER, RESTARTS, &[]);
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
    let (w, r, a, b) = (
        ws.series_id,
        counter.series_id,
        old.series_id,
        new.series_id,
    );
    write(
        &mut pool,
        vec![ws, counter, old, new],
        &[
            (w, 20, 999.0),
            (w, 29, 999.0),
            (w, 30, 0.0),
            (a, 30, 1.0),
            (b, 30, 64.0),
            (r, 30, 0.0),
            (r, 31, 2.0),
        ],
        true,
    );
    write(
        &mut pool,
        vec![],
        &[
            (w, 19, 192.0),
            (a, 19, 128.0),
            (b, 19, 1.0),
            (r, 18, 5.0),
            (r, 19, 5.0),
        ],
        true,
    );

    let window = range(9, 41);
    let check = |pool: &Pool| {
        let old = links.read(grant(OLD.pod_uid), pool, window, MAX).unwrap();
        let m = old.metrics();
        assert_eq!((m.owner, m.tablet, m.container), (OWNER, TABLET, "app"));
        assert_eq!(m.watermark, ReadWatermark::new(Epoch::FIRST, TabletSeq(2)));
        assert_eq!(m.sources[0].uncovered, [range(9, 10), range(20, 41)]);
        let at = old.memory_at(19).unwrap();
        assert_eq!((at.timestamp_ms, at.fraction), (19, Ok(1.5)));
        for (rows, binding, id, bytes) in [
            (at.working_set.unwrap(), WORKING, w, 192),
            (at.limit.unwrap(), LIMIT, a, 128),
        ] {
            assert_eq!(
                (rows.metric, rows.source_id),
                (binding.metric, binding.source_id)
            );
            assert!(rows.covered);
            assert_eq!(rows.samples.len(), 1);
            let point = rows.samples[0];
            assert_eq!((point.series_id, point.timestamp_ms), (id, 19));
            assert_eq!(point.placement, range(10, 20));
            assert_eq!(point.value.amount, Amount::Bytes(bytes));
            assert_eq!(point.origin.tablet_seq, 2);
            assert!(point.origin.is_visible_at(m.watermark));
        }
        assert_eq!(old.restarts_between(18, 19).unwrap().observed_delta, Ok(0));
        let gap = old.restarts_between(19, 30).unwrap();
        assert_eq!(gap.observed_delta, Err(Gap::Uncovered));
        assert!(!gap.counter.unwrap().covered);
        assert_eq!(gap.counter.unwrap().samples.len(), 1);
        assert_eq!(old.at(WORKING.resource, 30), Err(LinkError::Unknown));
        assert_eq!(old.memory_at(20).unwrap().fraction, Err(Gap::Uncovered));

        let new = links.read(grant(NEW.pod_uid), pool, window, MAX).unwrap();
        assert_eq!(new.metrics().pod_uid, NEW.pod_uid);
        assert_eq!(new.at(WORKING.resource, 19), Err(LinkError::Unknown));
        assert_eq!(new.metrics().sources[0].samples.len(), 1);
        assert_eq!(new.memory_at(30).unwrap().fraction, Ok(0.0));
        assert_eq!(new.at(LIMIT.resource, 30).unwrap()[0].series_id, b);
        let change = new.restarts_between(30, 31).unwrap();
        assert_eq!(change.interval, range(30, 32));
        assert_eq!(change.observed_delta, Ok(2));
        let counter = change.counter.unwrap();
        assert_eq!(counter.source_id, RESTARTS.source_id);
        assert_eq!(counter.samples[0].value.amount, Amount::Restarts(0));
        assert_eq!(counter.samples[1].series_id, r);
        for private in [OLD.instance, OLD.pod, "never-emit", "cadvisor"] {
            assert!(!format!("{old:?}{new:?}").contains(private));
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
fn pending_and_late_winners_change_neither_a_previous_pin_nor_other_instants() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let limit = define(&mut pool, OWNER, LIMIT, &[]);
    let counter = define(&mut pool, OWNER, RESTARTS, &[]);
    let (w, l, r) = (ws.series_id, limit.series_id, counter.series_id);
    write(
        &mut pool,
        vec![ws, limit, counter],
        &[
            (w, 11, 4.0),
            (l, 11, 8.0),
            (w, 12, 6.0),
            (r, 10, 2.0),
            (r, 11, 3.0),
            (r, 12, 5.0),
        ],
        true,
    );
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![],
        &[(l, 11, stale), (l, 12, 8.0), (r, 11, 4.0), (r, 11, stale)],
        false,
    );
    let auth = grant(OLD.pod_uid);
    let window = range(10, 14);
    let before = links.read(auth, &pool, window, MAX).unwrap();
    assert_eq!(before.memory_at(11).unwrap().fraction, Ok(0.5));
    assert_eq!(before.memory_at(12).unwrap().fraction, Err(Gap::Missing));
    assert_eq!(
        before.restarts_between(10, 12).unwrap().observed_delta,
        Ok(3)
    );

    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = links.read(auth, &pool, window, MAX).unwrap();
    assert_eq!(after.metrics().watermark.committed_seq, TabletSeq(2));
    assert_eq!(after.memory_at(11).unwrap().fraction, Err(Gap::Stale));
    assert_eq!(after.memory_at(12).unwrap().fraction, Ok(0.75));
    let change = after.restarts_between(10, 12).unwrap();
    assert_eq!(change.observed_delta, Err(Gap::Stale));
    let rows = change.counter.unwrap().samples;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1].value.amount, Amount::Stale);
    assert_eq!(rows[1].origin.tablet_seq, 2);
    assert_eq!(before.metrics().watermark.committed_seq, TabletSeq::FIRST);
    assert_eq!(before.memory_at(11).unwrap().fraction, Ok(0.5));
    assert_eq!(
        before.restarts_between(10, 12).unwrap().observed_delta,
        Ok(3)
    );
    let legacy = MetricLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let raw = legacy.read(auth, &pool, window, MAX).unwrap();
    assert!(raw.at(RESTARTS.resource, 11).unwrap().is_empty());
    assert!(raw.at(LIMIT.resource, 11).unwrap().is_empty());
}

#[test]
fn a_pending_limit_series_cannot_fill_a_placement_gap() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let wrong = define(&mut pool, OWNER, LIMIT, &[("uid", NEW.pod_uid)]);
    let (w, bad) = (ws.series_id, wrong.series_id);
    write(
        &mut pool,
        vec![ws, wrong],
        &[(w, 12, 0.0), (bad, 12, 1.0)],
        true,
    );
    let limit = define(&mut pool, OWNER, LIMIT, &[("uid", OLD.pod_uid)]);
    let l = limit.series_id;
    write(&mut pool, vec![limit], &[(l, 12, 32.0)], false);

    let auth = grant(OLD.pod_uid);
    let window = range(12, 13);
    let before = links.read(auth, &pool, window, MAX).unwrap();
    let at = before.memory_at(12).unwrap();
    assert_eq!(at.fraction, Err(Gap::Uncovered));
    assert_eq!(before.metrics().sources[1].uncovered, [window]);
    assert!(at.limit.unwrap().samples.is_empty());
    assert_eq!(
        at.working_set.unwrap().samples[0].value.amount,
        Amount::Bytes(0)
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = links.read(auth, &pool, window, MAX).unwrap();
    assert_eq!(after.memory_at(12).unwrap().fraction, Ok(0.0));
    assert_eq!(after.at(LIMIT.resource, 12).unwrap()[0].series_id, l);
}

#[test]
fn zero_limit_missing_scrapes_and_invalid_values_are_not_zero_usage() {
    let (_root, mut pool) = setup();
    let history = history();
    let ws = define(&mut pool, OWNER, WORKING, &[]);
    let limit = define(&mut pool, OWNER, LIMIT, &[]);
    let (w, l) = (ws.series_id, limit.series_id);
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![ws, limit],
        &[
            (w, 10, 1.0),
            (l, 11, 2.0),
            (w, 12, 1.0),
            (l, 12, 0.0),
            (w, 13, stale),
            (l, 13, 1.0),
            (w, 14, -1.0),
            (l, 14, 1.0),
            (w, 15, 1.0),
            (l, 15, f64::INFINITY),
            (w, 16, f64::NAN),
            (l, 16, 1.0),
            (w, 17, 1.0),
            (l, 17, i64::MAX as f64),
        ],
        true,
    );
    let auth = grant(OLD.pod_uid);
    let window = range(10, 19);
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let view = links.read(auth, &pool, window, MAX).unwrap();
    for (ts, reason) in [
        (10, Gap::Missing),
        (11, Gap::Missing),
        (12, Gap::ZeroLimit),
        (13, Gap::Stale),
        (14, Gap::Invalid),
        (15, Gap::Invalid),
        (16, Gap::Invalid),
        (17, Gap::Invalid),
        (18, Gap::Missing),
    ] {
        assert_eq!(view.memory_at(ts).unwrap().fraction, Err(reason));
    }
    assert_eq!(view.memory_at(19), Err(LinkError::InvalidInput));
    assert!(view
        .memory_at(10)
        .unwrap()
        .limit
        .unwrap()
        .samples
        .is_empty());
    assert_eq!(
        view.at(LIMIT.resource, 12).unwrap()[0].value.amount,
        Amount::Bytes(0)
    );
    assert_eq!(
        view.at(WORKING.resource, 16).unwrap()[0].value.amount,
        Amount::InvalidFloat(f64::NAN.to_bits())
    );
    assert_eq!(
        view.restarts_between(10, 11).unwrap().observed_delta,
        Err(Gap::Uncovered)
    );

    let partial = ContainerLinks::for_pods(OWNER, &history, &[WORKING]).unwrap();
    let view = partial.read(auth, &pool, window, MAX).unwrap();
    let at = view.memory_at(10).unwrap();
    assert_eq!(at.limit, None);
    assert_eq!(at.fraction, Err(Gap::Unbound));
    assert_eq!(
        view.restarts_between(10, 11).unwrap().observed_delta,
        Err(Gap::Unbound)
    );
}

#[test]
fn duplicate_and_staggered_replicas_on_either_side_never_supply_a_fraction() {
    for (many, one) in [(WORKING, LIMIT), (LIMIT, WORKING)] {
        let (_root, mut pool) = setup();
        let history = history();
        let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
        let first = define(&mut pool, OWNER, many, &[("replica", "a")]);
        let second = define(&mut pool, OWNER, many, &[("replica", "b")]);
        let single = define(&mut pool, OWNER, one, &[]);
        let (a, b, c) = (first.series_id, second.series_id, single.series_id);
        let stale = f64::from_bits(hourwing_promql::STALE_NAN);
        write(
            &mut pool,
            vec![first, second, single],
            &[
                (a, 10, 4.0),
                (c, 10, 4.0),
                (b, 11, 4.0),
                (c, 11, 4.0),
                (a, 12, 4.0),
                (b, 12, stale),
                (c, 12, 4.0),
            ],
            true,
        );
        let auth = grant(OLD.pod_uid);
        for end in [12, 13] {
            let view = links.read(auth, &pool, range(10, end), MAX).unwrap();
            for ts in 10..end {
                assert_eq!(view.memory_at(ts).unwrap().fraction, Err(Gap::Ambiguous));
            }
            if end == 13 {
                assert_eq!(view.at(many.resource, 12).unwrap().len(), 2);
            }
        }
    }
}

#[test]
fn conflicting_container_ids_are_not_hidden_by_equal_pod_names_and_times() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let ws = define(&mut pool, OWNER, WORKING, &[("container_id", "old")]);
    let limit = define(&mut pool, OWNER, LIMIT, &[("container.id", "new")]);
    let (w, l) = (ws.series_id, limit.series_id);
    write(
        &mut pool,
        vec![ws, limit],
        &[(w, 10, 3.0), (l, 10, 4.0)],
        true,
    );
    let auth = grant(OLD.pod_uid);
    let view = links.read(auth, &pool, range(10, 11), MAX).unwrap();
    let at = view.memory_at(10).unwrap();
    assert_eq!(at.fraction, Err(Gap::IdentityConflict));
    assert_eq!(at.working_set.unwrap().samples[0].series_id, w);
    assert_eq!(at.limit.unwrap().samples[0].series_id, l);
    for (ts, claim) in (11..).zip([
        ("node_uid", NEW.node_uid),
        ("k8s.node.uid", NEW.node_uid),
        ("k8s_pod_uid", NEW.pod_uid),
        ("k8s.container.name", "sidecar"),
        ("k8s_pod_name", "different"),
        ("unit", "core"),
    ]) {
        let bad = define(&mut pool, OWNER, WORKING, &[claim]);
        let id = bad.series_id;
        write(&mut pool, vec![bad], &[(id, ts, 1.0)], true);
        assert_eq!(
            links.read(auth, &pool, range(ts, ts + 1), MAX),
            Err(LinkError::Unknown)
        );
    }
}

#[test]
fn observed_restart_difference_never_bridges_a_reset_or_changed_start() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let counter = define(&mut pool, OWNER, RESTARTS, &[]);
    let r = counter.series_id;
    // Include a temporarily changed start and a decrease hidden by later growth.
    let points = [
        (10, 2.0, 1),
        (11, 2.0, 1),
        (12, 5.0, 1),
        (13, 1.0, 1),
        (14, 7.0, 1),
        (15, 8.0, 5),
        (16, 9.0, 1),
        (17, 10.0, 0),
        (18, 11.0, 0),
        (19, 12.0, 20),
    ];
    let batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs: vec![counter],
            samples: points
                .iter()
                .map(|&(t, n, _)| (r, t, SampleValue::Float(n)))
                .collect(),
            exemplars: vec![],
        }],
    };
    let starts = points.iter().map(|&(_, _, start)| start).collect();
    let result = pool.submit_node_write_batch_with_starts(batch, &[starts]);
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq::FIRST)
        .unwrap();
    let view = links
        .read(grant(OLD.pod_uid), &pool, range(10, 20), MAX)
        .unwrap();
    let delta = |a, b| view.restarts_between(a, b).unwrap().observed_delta;
    assert_eq!(delta(10, 11), Ok(0));
    assert_eq!(delta(10, 12), Ok(3));
    assert_eq!(delta(10, 14), Err(Gap::Decreased));
    assert_eq!(delta(13, 14), Ok(6));
    assert_eq!(delta(14, 16), Err(Gap::StartChanged));
    assert_eq!(delta(16, 17), Err(Gap::StartChanged));
    assert_eq!(delta(17, 18), Ok(1));
    assert_eq!(delta(18, 19), Err(Gap::Invalid));
    let change = view.restarts_between(14, 16).unwrap();
    let rows = change.counter.unwrap().samples;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1].value.start_timestamp_ms, 5);
    assert_eq!(rows[1].value.amount, Amount::Restarts(8));
    for (a, b) in [(11, 11), (11, 10), (9, 11), (18, 20)] {
        assert_eq!(view.restarts_between(a, b), Err(LinkError::InvalidInput));
    }
}

#[test]
fn unusable_counter_values_retain_original_bits_and_block_the_interval() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let counter = define(&mut pool, OWNER, RESTARTS, &[]);
    let r = counter.series_id;
    let invalid = [-1.0, 1.5, (1_u64 << 53) as f64, f64::NAN, f64::INFINITY];
    let mut points = vec![(r, 11, 0.0), (r, 17, 9.0)];
    points.extend((12..).zip(invalid).map(|(t, v)| (r, t, v)));
    write(&mut pool, vec![counter], &points, true);
    let view = links
        .read(grant(OLD.pod_uid), &pool, range(10, 20), MAX)
        .unwrap();
    for (t, value) in (12..).zip(invalid) {
        let raw = view.at(RESTARTS.resource, t).unwrap();
        assert_eq!(raw[0].value.amount, Amount::InvalidFloat(value.to_bits()));
        assert_eq!(
            view.restarts_between(t, 17).unwrap().observed_delta,
            Err(Gap::Invalid)
        );
    }
    assert_eq!(
        view.restarts_between(11, 17).unwrap().observed_delta,
        Err(Gap::Invalid)
    );
    assert_eq!(
        view.restarts_between(10, 11).unwrap().observed_delta,
        Err(Gap::Missing)
    );
}

#[test]
fn restart_intervals_reject_interleaved_series_duplicates_and_placement_changes() {
    let (_root, mut pool) = setup();
    let moved = PodPlacement {
        from_ms: 20,
        until_ms: None,
        node_uid: NEW.node_uid,
        ..OLD
    };
    let history = EntityHistory::build(OWNER, &[OLD, moved], 1 << 20).unwrap();
    let links = ContainerLinks::for_pods(OWNER, &history, BINDINGS).unwrap();
    let first = define(&mut pool, OWNER, RESTARTS, &[("replica", "one")]);
    let second = define(&mut pool, OWNER, RESTARTS, &[("replica", "two")]);
    let (a, b) = (first.series_id, second.series_id);
    write(
        &mut pool,
        vec![first, second],
        &[
            (a, 10, 1.0),
            (b, 11, 2.0),
            (a, 12, 3.0),
            (a, 14, 4.0),
            (b, 14, 4.0),
            (a, 16, 5.0),
            (a, 19, 6.0),
            (a, 20, 7.0),
        ],
        true,
    );
    let view = links
        .read(grant(OLD.pod_uid), &pool, range(10, 21), MAX)
        .unwrap();
    let delta = |a, b| view.restarts_between(a, b).unwrap().observed_delta;
    assert_eq!(delta(10, 12), Err(Gap::SeriesChanged));
    assert_eq!(delta(12, 16), Err(Gap::Ambiguous));
    assert_eq!(delta(16, 19), Ok(1));
    assert_eq!(delta(19, 20), Err(Gap::PlacementChanged));
}

#[test]
fn only_registered_units_and_exact_meanings_are_accepted() {
    let history = history();
    for binding in [
        MetricBinding {
            resource: WORKING.resource,
            ..LIMIT
        },
        MetricBinding {
            resource: LIMIT.resource,
            ..RESTARTS
        },
        MetricBinding {
            resource: RESTARTS.resource,
            ..WORKING
        },
        MetricBinding {
            labels: &[("resource", "memory")],
            ..LIMIT
        },
        MetricBinding {
            labels: &[("unit", "byte")],
            ..LIMIT
        },
        MetricBinding {
            labels: &[("resource", "cpu"), ("unit", "core")],
            ..LIMIT
        },
        MetricBinding {
            metric: "kube_pod_container_resource_requests",
            ..LIMIT
        },
        MetricBinding {
            metric: "container_memory_usage_bytes",
            ..WORKING
        },
        MetricBinding {
            metric: "tenant_bytes",
            labels: &[("unit", "seconds")],
            ..WORKING
        },
        MetricBinding {
            metric: "tenant_count",
            labels: &[("container", "sidecar")],
            ..RESTARTS
        },
    ] {
        assert!(matches!(
            ContainerLinks::for_pods(OWNER, &history, &[binding]),
            Err(LinkError::InvalidInput)
        ));
    }
    assert!(matches!(
        ContainerLinks::for_pods(OWNER, &history, &[WORKING, WORKING]),
        Err(LinkError::InvalidInput)
    ));
}

#[test]
fn one_grant_and_one_budget_cover_all_three_sources_and_stale_rows() {
    let (_root, mut pool) = setup();
    let history = history();
    const CUSTOM: MetricBinding<'static> = MetricBinding {
        metric: "tenant_container_bytes",
        ..WORKING
    };
    let bindings = [CUSTOM, LIMIT, RESTARTS];
    let links = ContainerLinks::for_pods(OWNER, &history, &bindings).unwrap();
    let ws = define(&mut pool, OWNER, CUSTOM, &[]);
    let limit = define(&mut pool, OWNER, LIMIT, &[]);
    let counter = define(&mut pool, OWNER, RESTARTS, &[]);
    let (w, l, r) = (ws.series_id, limit.series_id, counter.series_id);
    let defs = vec![
        ws,
        limit,
        counter,
        define(&mut pool, OWNER, WORKING, &[]),
        define(&mut pool, OWNER, CUSTOM, &[("container", "sidecar")]),
        define(&mut pool, OWNER, CUSTOM, &[("job", "other")]),
        define(&mut pool, OWNER, LIMIT, &[("unit", "core")]),
        define(
            &mut pool,
            OWNER,
            RESTARTS,
            &[("instance", "192.0.2.9:8080")],
        ),
        define(
            &mut pool,
            OWNER,
            RESTARTS,
            &[("uid", OLD.pod_uid), ("pod_uid", NEW.pod_uid)],
        ),
    ];
    let mut points = vec![
        (w, 10, 1.0),
        (l, 10, 2.0),
        (r, 10, 0.0),
        (r, 11, f64::from_bits(hourwing_promql::STALE_NAN)),
    ];
    points.extend(defs[3..].iter().map(|d| (d.series_id, 10, 777.0)));
    write(&mut pool, defs, &points, true);
    let other = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let foreign = define(&mut pool, other, CUSTOM, &[]);
    let id = foreign.series_id;
    write(&mut pool, vec![foreign], &[(id, 10, 999.0)], true);

    let window = range(10, 12);
    let auth = PodGrant {
        window,
        ..grant(OLD.pod_uid)
    };
    let budget = MetricBudget {
        max_series: 3,
        max_samples: 4,
        ..MAX
    };
    let view = links.read(auth, &pool, window, budget).unwrap();
    assert_eq!(view.memory_at(10).unwrap().fraction, Ok(0.5));
    assert_eq!(
        view.restarts_between(10, 11).unwrap().observed_delta,
        Err(Gap::Stale)
    );
    for low in [
        MetricBudget {
            max_samples: 3,
            ..budget
        },
        MetricBudget {
            max_series: 2,
            ..budget
        },
        MetricBudget {
            max_bytes: 1,
            ..budget
        },
        MetricBudget {
            timeout: Duration::ZERO,
            ..budget
        },
    ] {
        assert_eq!(links.read(auth, &pool, window, low), Err(LinkError::Budget));
    }
    assert_eq!(
        ContainerLinks::default().read(auth, &pool, window, MAX),
        Err(LinkError::Disabled)
    );
    let empty = ContainerLinks::for_pods(OWNER, &history, &[]).unwrap();
    assert_eq!(
        empty.read(auth, &pool, window, MAX),
        Err(LinkError::Unbound)
    );
    assert_eq!(
        links.read(auth, &pool, range(10, 13), MAX),
        Err(LinkError::Forbidden)
    );
    let wrong = PodGrant {
        owner: other,
        ..auth
    };
    assert_eq!(
        links.read(wrong, &pool, window, MAX),
        Err(LinkError::Forbidden)
    );
    assert_eq!(
        links.read(grant(NEW.pod_uid), &pool, window, MAX),
        Err(LinkError::Unknown)
    );
}
