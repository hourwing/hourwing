// SPDX-License-Identifier: Apache-2.0
//! Compare raw winners with committed storage, without using entity selection
//! or the tablet-day planner to compute the expected samples.

use super::*;
use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint, Span};

const PAGE: usize = 24;
const LATENCY: &str = "request_seconds";
const ABSENT: &str = "z_absent";
const NAMES: [&str; 3] = [METRIC, LATENCY, ABSENT];
const V1: PodPlacement<'static> = PodPlacement {
    instance: "10.42.0.7:8080",
    ..OLD
};
const V2: PodPlacement<'static> = PodPlacement {
    instance: V1.instance,
    until_ms: Some(DAY + 1),
    ..NEXT
};
// A second change inside the same tablet day must split the very same ID.
const V3: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-4",
    pod_uid: "pod-4",
    node_uid: V1.node_uid,
    from_ms: DAY + 1,
    until_ms: Some(DAY + 2),
    ..V2
};
const REUSED: PodPlacement<'static> = PodPlacement {
    instance: V1.instance,
    ..REBUILT
};
const CANARY: PodPlacement<'static> = PodPlacement {
    deployment_uid: "deploy-1-canary",
    replica_set_uid: "rs-canary",
    pod_uid: "canary",
    node_uid: "other-node",
    pod: "checkout-0-canary",
    instance: "10.42.0.8:8080",
    ..PEER
};
const BATCHES: &[&[PodPlacement<'static>]] = &[&[V2, CANARY], &[V1, REUSED, PEER, V3]];

fn nodes() -> BTreeSet<&'static str> {
    BTreeSet::from([V1.node_uid, V2.node_uid])
}

#[test]
fn midnight_generations_keep_each_winner_and_receipt_after_reopen() {
    let (root, mut pool) = setup(&[A, B, C]);
    let a = define(&mut pool, A, V1, &[]);
    let latency = define(&mut pool, A, V1, &[("__name__", LATENCY)]);
    let canary = define(&mut pool, A, CANARY, &[]);
    let foreign = define(&mut pool, A, V1, &[("namespace", "other")]);
    let retired = define(&mut pool, A, V1, &[("pod_uid", V1.pod_uid)]);
    let (x, y) = (a.series_id, latency.series_id);
    let rows = [
        (x, DAY - 1, 1.0),
        (x, DAY, 2.0),
        (x, DAY + 1, 0.0),
        (x, DAY + 2, 999.0),
        (x, DAY + 3, 40.0),
        (y, DAY - 1, 99.0),
        (y, DAY - 1, 5.0),
        (y, DAY, 6.0),
        (y, DAY + 1, 7.0),
        (y, DAY + 2, 999.0),
        (y, DAY + 3, 50.0),
        (canary.series_id, DAY, 999.0),
        (foreign.series_id, DAY, 999.0),
        (retired.series_id, DAY, 999.0),
    ];
    write(
        &mut pool,
        A,
        vec![a, latency, canary, foreign, retired],
        &rows,
        true,
    );
    let a2 = at(A, 2);
    write(&mut pool, a2, vec![], &[(x, DAY, 9.0)], true);

    let b = define(&mut pool, B, PEER, &[]);
    let latency = define(&mut pool, B, PEER, &[("__name__", LATENCY)]);
    let (u, v) = (b.series_id, latency.series_id);
    // Local numbers repeat. The high slot bits and the tablet must survive.
    assert_eq!((x.local(), y.local()), (u.local(), v.local()));
    assert_ne!(x.slot(), u.slot());
    let rows = [(u, DAY - 1, 10.0), (u, DAY, 11.0), (v, DAY, 12.0)];
    write(&mut pool, B, vec![b, latency], &rows, true);

    let empty = at(C, 0);
    let sources = [empty, B, a2];
    let window = range(DAY - 1, DAY + 3);
    let check = |pool: &Pool| {
        let mut expected = Vec::new();
        for (src, id, metric) in [
            (a2, x, METRIC),
            (a2, y, LATENCY),
            (B, u, METRIC),
            (B, v, LATENCY),
        ] {
            let view = pool.open_read_view(src.0, OWNER.scope, src.2).unwrap();
            for row in view.query_series_samples(id, window).unwrap() {
                if row.timestamp_ms >= DAY + 2 {
                    continue; // One gap followed by a different deployment.
                }
                let path = if src == B {
                    PEER
                } else if row.timestamp_ms < DAY {
                    V1
                } else if row.timestamp_ms == DAY {
                    V2
                } else {
                    V3
                };
                expected.push((src.0, src.2, metric, path, row));
            }
        }
        expected.sort_unstable_by_key(|(tablet, _, metric, _, row)| {
            (
                row.timestamp_ms >= DAY,
                *tablet,
                *metric,
                row.series_id,
                row.timestamp_ms,
            )
        });
        assert_eq!(expected.len(), 9);

        let local = || pool.local_entity_window(GROUP, OWNER.scope, window, &sources, 6);
        let plan = local()
            .paged_deployment_metrics_across(
                OWNER,
                V1.deployment_uid,
                BATCHES,
                &nodes(),
                PAGE,
                BYTES,
            )
            .unwrap();
        let grants = BTreeSet::from(NAMES);
        let result = plan
            .read(&[ABSENT, LATENCY, METRIC], &grants, 3, 9)
            .unwrap();
        assert_eq!(result.owner, OWNER);
        assert_eq!(result.scope_group, GROUP);
        assert_eq!(result.deployment_uid, V1.deployment_uid);
        assert_eq!(result.requested_window, window);
        assert_eq!(result.metrics, NAMES);
        assert!(result.pages.string_pages > 1);
        assert!(result.pages.text_bytes < result.pages.borrowed_text_bytes);
        assert_eq!(result.points.len(), expected.len());
        for (point, (tablet, watermark, metric, path, winner)) in result.points.iter().zip(expected)
        {
            assert_eq!((point.tablet_id, point.watermark), (tablet, watermark));
            assert_eq!(point.metric, metric);
            assert_eq!(point.placement, path);
            assert_eq!(point.sample, winner);
        }
        assert_eq!(result.points[1].sample.origin.ordinal, 1);
        assert_eq!(result.points[3].sample.origin.tablet_seq, 2);
        assert_eq!(result.points[3].sample.value, SampleValue::Float(9.0));
        assert_eq!(result.points[4].sample.value, SampleValue::Float(0.0));
        assert!(std::ptr::eq(
            result.points[0].placement.instance,
            result.points[3].placement.instance
        ));

        let before = range(DAY - 1, DAY - 1);
        let after = range(DAY, DAY + 3);
        let receipts: Vec<_> = result
            .reads
            .iter()
            .map(|r| {
                (
                    (r.tablet_id, r.slots, r.watermark),
                    r.window,
                    r.has_confirmed_samples,
                )
            })
            .collect();
        assert_eq!(
            receipts,
            [
                (a2, before, true),
                (B, before, true),
                (empty, before, false),
                (a2, after, true),
                (B, after, true),
                (empty, after, false),
            ]
        );
        let lengths = [1, 1, 0, 1, 0, 0, 0, 0, 0, 2, 2, 0, 1, 1, 0, 0, 0, 0];
        assert_eq!(result.scans.len(), lengths.len());
        let mut offset = 0;
        for (i, scan) in result.scans.iter().enumerate() {
            assert_eq!((scan.read_index, scan.metric), (i / 3, NAMES[i % 3]));
            assert_eq!(scan.points, offset..offset + lengths[i]);
            offset += lengths[i];
        }
        assert_eq!(offset, result.points.len());
        let reordered = [a2, B, empty];
        let other = pool
            .local_entity_window(GROUP, OWNER.scope, window, &reordered, 6)
            .paged_deployment_metrics_across(
                OWNER,
                V1.deployment_uid,
                BATCHES,
                &nodes(),
                PAGE,
                BYTES,
            )
            .unwrap();
        assert_eq!(other.read(&NAMES, &grants, 3, 9).unwrap(), result);
        assert_eq!(plan.read(&NAMES, &grants, 3, 8), Err(EntityError::Budget));

        let rebuilt = local()
            .paged_deployment_metrics_across(
                OWNER,
                REUSED.deployment_uid,
                BATCHES,
                &BTreeSet::from([REUSED.node_uid]),
                PAGE,
                BYTES,
            )
            .unwrap();
        let later = rebuilt.read(&NAMES, &grants, 3, 2).unwrap();
        assert_eq!(later.points.len(), 2);
        for (point, metric) in later.points.iter().zip([METRIC, LATENCY]) {
            assert_eq!(point.placement, REUSED);
            assert_eq!((point.metric, point.sample.timestamp_ms), (metric, DAY + 3));
        }
        let prefix = local()
            .paged_deployment_metrics_across(OWNER, "deploy", BATCHES, &nodes(), PAGE, BYTES)
            .unwrap();
        let none = prefix.read(&NAMES, &grants, 3, 1).unwrap();
        assert!(none.points.is_empty());
        assert_eq!((none.reads.len(), none.scans.len()), (6, 18));
        assert!(none.reads.iter().all(|r| !r.has_confirmed_samples));
        assert!(none.scans.iter().all(|s| s.points.is_empty()));
    };
    check(&pool);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    check(&pool);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    check(&pool);
    drop(pool);
    check(&open(root.path()));
}

#[test]
fn routing_and_live_watermarks_are_checked_before_any_results_escape() {
    // Identical full SeriesIds require overlapping slots. Both tablets
    // work alone, but this is not a valid combined routing set.
    let overlap = source(40, A.1.start, 9, 1);
    let (_root, mut pool) = setup(&[A, B, overlap]);
    let mut ids = Vec::new();
    for (src, path, ts) in [(A, V1, DAY - 1), (B, PEER, DAY), (overlap, PEER, DAY - 1)] {
        let def = define(&mut pool, src, path, &[]);
        let id = def.series_id;
        ids.push(id);
        write(&mut pool, src, vec![def], &[(id, ts, 1.0)], true);
    }
    assert_eq!(ids[0], ids[2]);
    write(
        &mut pool,
        at(B, 2),
        vec![],
        &[(ids[1], DAY + 1, 99.0)],
        false,
    );
    let read = |pool: &Pool, group, sources: &[Source], views| {
        let plan = pool
            .local_entity_window(group, OWNER.scope, range(DAY - 1, DAY + 1), sources, views)
            .paged_deployment_metrics_across(
                OWNER,
                V1.deployment_uid,
                BATCHES,
                &nodes(),
                PAGE,
                BYTES,
            )?;
        let result = plan.read(&NAMES, &BTreeSet::from(NAMES), 3, 3)?;
        Ok::<_, EntityError>(result.points.len())
    };
    assert_eq!(read(&pool, GROUP, &[A], 2), Ok(1));
    assert_eq!(read(&pool, GROUP, &[overlap], 2), Ok(1));
    assert_eq!(read(&pool, GROUP, &[A, B], 4), Ok(2));
    assert_eq!(read(&pool, GROUP, &[A, B], 3), Err(EntityError::Budget));
    assert_eq!(
        read(&pool, ScopeGroupId(1), &[A, B], 4),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(
        read(&pool, GROUP, &[A, C], 4),
        Err(EntityError::Storage(ContractError::UnknownTablet(C.0)))
    );
    for sources in [
        [A, overlap],
        [A, A],
        [A, at(B, 0)],
        [A, source(20, 0, 6, 1)],
    ] {
        assert_eq!(
            read(&pool, GROUP, &sources, 4),
            Err(EntityError::InvalidInput)
        );
    }
    assert!(matches!(
        read(&pool, GROUP, &[A, at(B, 2)], 4),
        Err(EntityError::Storage(ContractError::ReadWatermarkNotReached { tablet_id, .. })) if tablet_id == B.0
    ));
    pool.advance_committed_seq(B.0, B.2.epoch, TabletSeq(2))
        .unwrap();
    assert_eq!(
        read(&pool, GROUP, &[A, B], 4),
        Err(EntityError::InvalidInput)
    );
    assert_eq!(read(&pool, GROUP, &[A, at(B, 2)], 4), Ok(3));
    pool.fence_tablet(B.0, Epoch(8)).unwrap();
    assert!(matches!(
        read(&pool, GROUP, &[A, at(B, 2)], 4),
        Err(EntityError::Storage(ContractError::RoleMismatch { .. }))
    ));
    pool.poison_on_wal_error();
    assert!(matches!(
        read(&pool, GROUP, &[A], 2),
        Err(EntityError::Storage(ContractError::StorageIo(_)))
    ));
}

#[test]
fn grants_precede_scans_and_a_conflicting_final_node_aborts_the_batch() {
    let (_root, mut pool) = setup(&[A, B]);
    let a = define(&mut pool, A, V1, &[]);
    let b = define(
        &mut pool,
        B,
        V2,
        &[("__name__", LATENCY), ("node_uid", V1.node_uid)],
    );
    let (x, y) = (a.series_id, b.series_id);
    write(&mut pool, A, vec![a], &[(x, DAY - 1, 1.0)], true);
    write(&mut pool, B, vec![b], &[(y, DAY, 2.0)], true);
    let sources = [A, B];
    let local = || pool.local_entity_window(GROUP, OWNER.scope, range(DAY - 1, DAY), &sources, 4);
    let restricted = BTreeSet::from([V1.node_uid]);
    let both = BTreeSet::from([METRIC, LATENCY]);
    assert!(matches!(
        local().paged_deployment_metrics_across(
            OWNER,
            V1.deployment_uid,
            BATCHES,
            &restricted,
            PAGE,
            BYTES
        ),
        Err(EntityError::ScopeMismatch)
    ));
    // The ungranted node is outside this earlier request.
    let before = pool
        .local_entity_window(GROUP, OWNER.scope, range(DAY - 1, DAY - 1), &sources, 2)
        .paged_deployment_metrics_across(
            OWNER,
            V1.deployment_uid,
            BATCHES,
            &restricted,
            PAGE,
            BYTES,
        )
        .unwrap();
    assert_eq!(
        before.read(&NAMES[..2], &both, 2, 1).unwrap().points.len(),
        1
    );

    for owner in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            cluster: None,
            ..OWNER
        },
        EntityScope {
            namespace: "other",
            ..OWNER
        },
    ] {
        assert!(matches!(
            local().paged_deployment_metrics_across(
                owner,
                V1.deployment_uid,
                BATCHES,
                &nodes(),
                PAGE,
                BYTES
            ),
            Err(EntityError::ScopeMismatch)
        ));
    }
    let overlap = PodPlacement {
        from_ms: DAY - 1,
        ..V2
    };
    assert!(matches!(
        local().paged_deployment_metrics_across(
            OWNER,
            V1.deployment_uid,
            &[&[V1], &[overlap]],
            &nodes(),
            PAGE,
            BYTES
        ),
        Err(EntityError::AmbiguousHistory)
    ));
    assert!(matches!(
        local().paged_deployment_metrics_across(OWNER, "", BATCHES, &nodes(), PAGE, BYTES),
        Err(EntityError::InvalidInput)
    ));
    let plan = local()
        .paged_deployment_metrics_across(OWNER, V1.deployment_uid, BATCHES, &nodes(), PAGE, BYTES)
        .unwrap();
    for bad in [&[][..], &[""], &[METRIC, METRIC]] {
        assert_eq!(plan.read(bad, &both, 2, 2), Err(EntityError::InvalidInput));
    }
    // ABSENT has no series. Its missing grant must win over the late
    // contradictory node label on B, even though it sorts last.
    assert_eq!(
        plan.read(&NAMES, &both, 3, 2),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(plan.read(&[METRIC], &both, 1, 1).unwrap().points.len(), 1);
    assert_eq!(
        plan.read(&NAMES[..2], &both, 2, 2),
        Err(EntityError::AmbiguousHistory)
    );
}

fn commit_values(pool: &mut Pool, src: Source, def: SeriesDef, values: Vec<(i64, SampleValue)>) {
    let (id, _, cut) = src;
    let starts = vec![DAY - 5; values.len()];
    let samples = values
        .into_iter()
        .map(|(ts, value)| (def.series_id, ts, value))
        .collect();
    let batch = TabletWriteSubBatch {
        tablet_id: id,
        epoch: cut.epoch,
        scope_id: OWNER.scope,
        sub_batch_id: SubBatchId(id.0.into()),
        payload_sha256: [1; 32],
        series_defs: vec![def],
        samples,
        exemplars: vec![],
    };
    let outcome = pool.submit_node_write_batch_with_starts(
        NodeWriteBatch {
            sub_batches: vec![batch],
        },
        &[starts],
    );
    assert!(matches!(outcome.results.as_slice(), [Ok(_)]), "{outcome:?}");
    pool.advance_committed_seq(id, cut.epoch, cut.committed_seq)
        .unwrap();
}

#[test]
fn all_days_scans_and_histograms_share_one_budget_and_keep_raw_values() {
    use std::mem::{size_of, size_of_val};

    const STALE: u64 = 0x7ff0_0000_0000_0002;
    let (root, mut pool) = setup(&[A, B]);
    let a = define(&mut pool, A, V1, &[]);
    let b = define(&mut pool, B, V2, &[("__name__", LATENCY)]);
    let span = Span {
        offset: 0,
        length: 1,
    };
    let integer = SampleValue::Histogram(Arc::new(Histogram {
        schema: 0,
        zero_threshold: 0.001,
        sum: 0.0,
        reset_hint: ResetHint::No,
        positive_spans: vec![span],
        negative_spans: vec![span],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 2,
            zero_count: 0,
            positive_deltas: vec![1],
            negative_deltas: vec![1],
        },
    }));
    let custom = SampleValue::Histogram(Arc::new(Histogram {
        schema: -53,
        zero_threshold: 0.0,
        sum: 0.25,
        reset_hint: ResetHint::Gauge,
        positive_spans: vec![span],
        negative_spans: vec![],
        custom_values: vec![1.0, 2.0],
        counts: HistogramCounts::Float {
            count: 0.5,
            zero_count: 0.0,
            positive_counts: vec![0.5],
            negative_counts: vec![],
        },
    }));
    commit_values(
        &mut pool,
        A,
        a,
        vec![(DAY - 1, SampleValue::Float(f64::from_bits(STALE)))],
    );
    commit_values(
        &mut pool,
        B,
        b,
        vec![(DAY, integer.clone()), (DAY + 1, custom.clone())],
    );
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    let pool = open(root.path());

    let window = range(DAY - 1, DAY + 1);
    let sources = [A, B];
    let grants = BTreeSet::from(NAMES);
    let both = &NAMES[..2];
    let plan = pool
        .local_entity_window(GROUP, OWNER.scope, window, &sources, 4)
        .paged_deployment_metrics_across(OWNER, V1.deployment_uid, BATCHES, &nodes(), PAGE, BYTES)
        .unwrap();
    let result = plan.read(both, &grants, 2, 3).unwrap();
    assert_eq!(result.points.len(), 3);
    let SampleValue::Float(marker) = &result.points[0].sample.value else {
        panic!("missing stale float")
    };
    assert_eq!(marker.to_bits(), STALE);
    assert_eq!(result.points[1].sample.value, integer);
    assert_eq!(result.points[2].sample.value, custom);
    for (point, (src, ts)) in result
        .points
        .iter()
        .zip([(A, DAY - 1), (B, DAY), (B, DAY + 1)])
    {
        assert_eq!(point.sample.start_timestamp_ms, DAY - 5);
        assert_eq!(point.sample.timestamp_ms, ts);
        assert_eq!(
            point.sample.origin,
            OriginSeq::new(src.2.epoch, src.2.committed_seq, 0)
        );
    }

    // One physical ID per tablet. The second day needs two ownership
    // windows, including for a scan which contributes no samples.
    let mut extra_scratch = 0;
    let history = EntityHistory::build_paged(OWNER, BATCHES, PAGE, BYTES).unwrap();
    let mut minimum = result.pages.retained_bytes
        + size_of_val(&result)
        + size_of_val(result.metrics.as_slice())
        + METRIC.len()
        + LATENCY.len()
        + size_of_val(result.reads.as_slice())
        + size_of_val(result.scans.as_slice())
        + size_of_val(result.points.as_slice());
    for day in &result.reads {
        let bitmap = pool
            .open_selected_read_view(day.tablet_id, OWNER.scope, day.watermark, &[day.window])
            .unwrap()
            .entity_bitmap(&history, Entity::Deployment(V1.deployment_uid), BYTES)
            .unwrap();
        let windows = if day.window.min_ts < DAY { 1 } else { 2 };
        let scratch = size_of::<SeriesId>() + windows * size_of::<TimeRange>();
        assert_eq!(bitmap.max_windows(), windows);
        assert_eq!(bitmap.read_bytes() - bitmap.retained_bytes(), scratch);
        extra_scratch += scratch;
        minimum += bitmap.retained_bytes() + 2 * scratch;
    }
    // Two Arc payloads, three spans, three bucket counts and two custom bounds.
    minimum +=
        2 * size_of::<([usize; 2], Histogram)>() + 3 * size_of::<Span>() + 5 * size_of::<u64>();
    let total = result.charged_bytes;
    assert!(total >= minimum);
    let extra = plan.read(&NAMES, &grants, 3, 3).unwrap().charged_bytes - total;
    assert_eq!(
        extra,
        size_of::<&str>() + ABSENT.len() + 4 * size_of_val(&result.scans[0]) + extra_scratch
    );

    let read = |routes: &[Source], max_metrics, max_points, bytes| {
        let plan = pool
            .local_entity_window(GROUP, OWNER.scope, window, routes, 4)
            .paged_deployment_metrics_across(
                OWNER,
                V1.deployment_uid,
                BATCHES,
                &nodes(),
                PAGE,
                bytes,
            )?;
        let batch = plan.read(both, &grants, max_metrics, max_points)?;
        Ok::<_, EntityError>(batch.charged_bytes)
    };
    assert_eq!(read(&sources, 2, 3, total), Ok(total));
    // Either tablet fits alone. The last histogram crosses the shared cap.
    for source in sources {
        assert!(read(&[source], 2, 3, total - 1).is_ok());
    }
    for (metrics, points, bytes) in [
        (2, 3, total - 1),
        (1, 3, BYTES),
        (2, 2, BYTES),
        (2, 0, BYTES),
        (2, usize::MAX, BYTES),
        (2, 3, PAGE - 1),
    ] {
        assert_eq!(
            read(&sources, metrics, points, bytes),
            Err(EntityError::Budget)
        );
    }
}
