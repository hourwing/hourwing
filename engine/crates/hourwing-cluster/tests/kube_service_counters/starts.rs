// SPDX-License-Identifier: Apache-2.0
//! Persist actual counter starts in the same sub-batch as the scalar values.

use super::metrics::watch::{self, Capture, Limits};
use super::*;

fn write_starts(
    pool: &mut Pool,
    defs: Vec<SeriesDef>,
    rows: &[Row],
    starts: &[i64],
    commit: bool,
) -> TabletSeq {
    assert_eq!(rows.len(), starts.len());
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: rows
                .iter()
                .map(|&(id, ms, value)| (id, ms, SampleValue::Float(value)))
                .collect(),
            exemplars: vec![],
        }],
    };
    let mut result = pool.submit_node_write_batch_with_starts(batch, &[starts.to_vec()]);
    let seq = result.results.pop().unwrap().unwrap().receipt.tablet_seq;
    if commit {
        pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
            .unwrap();
    }
    seq
}

fn assert_no_change(report: &CounterReport<'_>) {
    let encoded = serde_json::to_string(report).unwrap();
    for field in [
        "request_delta",
        "error_delta",
        "requests_per_second",
        "error_ratio",
    ] {
        assert!(!encoded.contains(field), "{encoded}");
    }
}

const THREE_SCRAPES: Budget = Budget {
    max_endpoints: 1,
    max_queries: 3,
    max_points: 12,
    ..MAX
};

#[test]
fn monotone_counts_require_one_shared_start_or_all_unset() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[]);
    let spec = link(a);
    let rows = samples(a, &[(10, 100.0, 5.0), (12, 110.0, 6.0), (14, 140.0, 7.0)]);
    let query = |pool: &Pool| read(&history, pool, &spec, 10, 15, THREE_SCRAPES).unwrap();
    write(&mut pool, defs, &rows, true);
    let legacy = query(&pool);
    assert_eq!(
        legacy.intervals[0].observation,
        Observation::Sampled(SampledChange {
            first_ms: 10,
            last_ms: 14,
            request_delta: 40,
            error_delta: 2,
            requests_per_second: 10_000.0,
            error_ratio: 0.05,
        })
    );
    // A signed start before membership or exactly at the first observation
    // never adds the initial 100 requests to the observed difference.
    for start in [0, -7, 4, 10] {
        write_starts(&mut pool, vec![], &rows, &[start; 6], true);
        assert_eq!(query(&pool).intervals, legacy.intervals);
    }

    // Starts alternate requests/errors in write order. Values never change.
    let missing = |series_id, timestamp_ms| Gap::MissingStart {
        series_id,
        timestamp_ms,
    };
    for (starts, reason) in [
        (
            [4, 4, 9, 4, 4, 4],
            Gap::StartChanged {
                series_id: a.requests,
                timestamp_ms: 12,
                first_start_ms: 4,
                start_timestamp_ms: 9,
            },
        ),
        (
            [4, 4, 4, 2, 4, 2],
            Gap::StartChanged {
                series_id: a.errors,
                timestamp_ms: 12,
                first_start_ms: 4,
                start_timestamp_ms: 2,
            },
        ),
        (
            [4, 5, 4, 5, 4, 5],
            Gap::StartMismatch {
                requests_start_ms: 4,
                errors_start_ms: 5,
            },
        ),
        ([0, 4, 0, 4, 0, 4], missing(a.requests, 10)),
        ([4, 0, 4, 0, 4, 0], missing(a.errors, 10)),
        ([4, 4, 4, 0, 4, 4], missing(a.errors, 12)),
        ([0, 0, 4, 4, 4, 4], missing(a.requests.min(a.errors), 10)),
        (
            [4, 4, 13, 4, 4, 4],
            Gap::InvalidStart {
                series_id: a.requests,
                timestamp_ms: 12,
                start_timestamp_ms: 13,
            },
        ),
        (
            [4, 11, 4, 11, 4, 11],
            Gap::InvalidStart {
                series_id: a.errors,
                timestamp_ms: 10,
                start_timestamp_ms: 11,
            },
        ),
    ] {
        let seq = write_starts(&mut pool, vec![], &rows, &starts, true);
        let out = query(&pool);
        assert_eq!(out.intervals.len(), 1);
        let interval = &out.intervals[0];
        assert_eq!((interval.from_ms, interval.until_ms), (10, 15));
        assert_eq!(interval.observation, Observation::Gap(reason));
        assert_no_change(&out);
        for &(id, ms, value) in &rows {
            let report = if id == a.requests {
                &out.requests
            } else {
                &out.errors
            };
            let [point] = raw(report, ms, "pod-a") else {
                panic!("expected a single committed winner at {ms}");
            };
            assert_eq!(
                (point.series_id, point.timestamp_ms, point.value),
                (id, ms, value)
            );
            assert_eq!(point.origin, OriginSeq::new(Epoch::FIRST, seq, 0));
        }
    }
}

#[test]
fn late_start_only_correction_follows_the_committed_winner_through_reopen() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[]);
    let spec = link(a);
    let rows = samples(a, &[(10, 10.0, 1.0), (12, 20.0, 2.0), (14, 30.0, 3.0)]);
    let query = |pool: &Pool, budget| read(&history, pool, &spec, 10, 15, budget);
    write_starts(&mut pool, defs, &rows, &[3; 6], true);
    let before = query(&pool, THREE_SCRAPES).unwrap();
    assert!(matches!(
        before.intervals[0].observation,
        Observation::Sampled(_)
    ));
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());

    let correction = [(a.errors, 12, 2.0)];
    let pending = write_starts(&mut pool, vec![], &correction, &[12], false);
    assert_eq!(query(&pool, THREE_SCRAPES).unwrap(), before);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, pending)
        .unwrap();
    let after = query(&pool, THREE_SCRAPES).unwrap();
    assert_eq!(after.requests.watermark.committed_seq, pending);
    assert_eq!(after.errors.watermark, after.requests.watermark);
    assert_eq!(
        after.intervals[0].observation,
        Observation::Gap(Gap::StartChanged {
            series_id: a.errors,
            timestamp_ms: 12,
            first_start_ms: 3,
            start_timestamp_ms: 12,
        })
    );
    assert_no_change(&after);
    let winner = &raw(&after.errors, 12, "pod-a")[0];
    assert_eq!(winner.value, 2.0);
    assert_eq!(winner.origin, OriginSeq::new(Epoch::FIRST, pending, 0));
    for small in [
        Budget {
            max_points: 11,
            ..THREE_SCRAPES
        },
        Budget {
            max_queries: 2,
            ..THREE_SCRAPES
        },
    ] {
        assert_eq!(query(&pool, small), Err(Error::Budget));
    }
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    let mut pool = open(root.path());
    assert_eq!(query(&pool, THREE_SCRAPES).unwrap(), after);
    write_starts(&mut pool, vec![], &correction, &[3], true);
    assert_eq!(
        query(&pool, THREE_SCRAPES).unwrap().intervals,
        before.intervals
    );
}

#[test]
fn shared_start_changes_stay_local_and_do_not_mask_stale_or_source_evidence() {
    let history = rollout();
    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[]);
    let mut spec = link(a);
    spec.period_ms = 1;
    let rows = samples(
        a,
        &[
            (10, 10.0, 1.0),
            (11, 20.0, 2.0),
            (12, 30.0, 3.0),
            (13, 40.0, 4.0),
            (14, 50.0, 5.0),
            (15, 60.0, 6.0),
        ],
    );
    // Both sides agree at every instant, including after reverting at 12.
    let starts = [4, 4, 11, 11, 4, 4, 12, 12, 12, 12, 12, 12];
    write_starts(&mut pool, defs, &rows, &starts, true);
    let out = read(&history, &pool, &spec, 10, 16, MAX).unwrap();
    let [first, next, peer] = out.intervals.as_slice() else {
        panic!("expected A then A+C");
    };
    assert_eq!((first.from_ms, first.until_ms), (10, 13));
    assert!(matches!(
        first.observation,
        Observation::Gap(Gap::StartChanged {
            timestamp_ms: 11,
            first_start_ms: 4,
            start_timestamp_ms: 11,
            ..
        })
    ));
    assert_eq!(
        (next.pod_uid, next.from_ms, next.until_ms),
        ("pod-a", 13, 16)
    );
    assert_eq!(
        next.observation,
        Observation::Sampled(SampledChange {
            first_ms: 13,
            last_ms: 15,
            request_delta: 20,
            error_delta: 2,
            requests_per_second: 10_000.0,
            error_ratio: 0.1,
        })
    );
    assert_eq!(peer.observation, Observation::Gap(Gap::Unregistered));

    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let seq = write_starts(&mut pool, vec![], &[(a.errors, 12, stale)], &[99], true);
    let marked = read(&history, &pool, &spec, 10, 13, MAX).unwrap();
    assert_eq!(
        marked.intervals[0].observation,
        Observation::Gap(Gap::Stale {
            series_id: a.errors,
            timestamp_ms: 12,
            origin: OriginSeq::new(Epoch::FIRST, seq, 0),
        })
    );
    let mut wrong = a;
    wrong.incarnation = ("counter_run", "unknown");
    spec.sources.insert(("service-1", "pod-a"), wrong);
    let mismatch = read(&history, &pool, &spec, 10, 13, MAX).unwrap();
    assert_eq!(
        mismatch.intervals[0].observation,
        Observation::Gap(Gap::SourceMismatch)
    );
}

fn capture(bytes: &[u8]) -> Capture<'static, '_> {
    Capture {
        source: watch::Source {
            owner: OWNER,
            issuer: "local",
        },
        sample_clock: "tablet-clock",
        bytes,
    }
}

#[test]
fn unchanged_uid_source_and_start_cannot_bridge_either_watch_gap() {
    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[("service_uid", "svc-a")], &[]);
    let rows = samples(a, &[(10, 100.0, 2.0), (16, 112.0, 5.0)]);
    write_starts(&mut pool, defs, &rows, &[4; 4], true);
    let spec = CounterLink {
        period_ms: 6,
        phase_ms: 4,
        sources: BTreeMap::from([(("svc-a", "pod-a"), a)]),
        ..link(a)
    };
    let auth = |metric| Grant {
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-a"]))]),
        ..grant(metric)
    };
    let first = |bytes: &[u8]| {
        serde_json::from_slice::<Vec<Value>>(bytes)
            .unwrap()
            .remove(0)
    };
    let mut service = first(include_bytes!(
        "../../examples/kube_service_watch/capture.json"
    ));
    let mut pod = first(include_bytes!(
        "../../examples/kube_entity_watch/capture.json"
    ));
    let cut = |end: i64| {
        json!({
            "continuous": true,
            "through_ms": end,
            "observed_ms": end + 1,
            "events": [],
        })
    };
    let both = |end| json!({"services": cut(end), "endpoint_slices": cut(end)});
    service["watch"] = json!([both(17)]);
    pod["watch"] = json!([cut(17)]);
    for hole in [
        None,
        Some("services"),
        Some("endpoint_slices"),
        Some("pods"),
    ] {
        let mut services = vec![service.clone()];
        let mut pods = vec![pod.clone()];
        if let Some(stream) = hole {
            // Disconnect after covering 10, then relist the very same objects
            // and bindings at 16. The other capture remains uninterrupted.
            let (segments, prefix, lost) = if stream == "pods" {
                let mut lost = cut(13);
                lost["continuous"] = json!(false);
                (&mut pods, cut(11), lost)
            } else {
                let mut lost = both(13);
                lost[stream]["continuous"] = json!(false);
                (&mut services, both(11), lost)
            };
            let mut relist = segments[0].clone();
            relist["requested_ms"] = json!(15);
            relist["observed_ms"] = json!(16);
            segments[0]["watch"] = json!([prefix, lost]);
            segments.push(relist);
        }
        let history = ServiceMetrics::import_watch(
            capture(&serde_json::to_vec(&services).unwrap()),
            capture(&serde_json::to_vec(&pods).unwrap()),
            Limits::MAX,
        )
        .unwrap();
        let out = history
            .read_counters(
                &spec,
                [&auth(REQUESTS), &auth(ERRORS)],
                &pool,
                10,
                17,
                Budget {
                    max_queries: 6,
                    max_points: 8,
                    ..MAX
                },
            )
            .unwrap();
        if hole.is_none() {
            assert_eq!(out.intervals.len(), 1);
            assert_eq!(
                out.intervals[0].observation,
                Observation::Sampled(SampledChange {
                    first_ms: 10,
                    last_ms: 16,
                    request_delta: 12,
                    error_delta: 3,
                    requests_per_second: 2000.0,
                    error_ratio: 0.25,
                })
            );
            continue;
        }
        assert_eq!(out.intervals.len(), 2, "{hole:?}");
        assert_no_change(&out);
        for ms in 11..16 {
            assert_eq!(out.requests.at(ms), Some(&Members::Unknown));
            assert_eq!(out.errors.at(ms), Some(&Members::Unknown));
        }
        for (interval, (ms, total, failed)) in out
            .intervals
            .iter()
            .zip([(10, 100.0, 2.0), (16, 112.0, 5.0)])
        {
            assert_eq!((interval.service_uid, interval.pod_uid), ("svc-a", "pod-a"));
            assert_eq!((interval.from_ms, interval.until_ms), (ms, ms + 1));
            assert_eq!(
                interval.observation,
                Observation::Gap(Gap::InsufficientSamples)
            );
            assert_eq!(raw(&out.requests, ms, "pod-a")[0].value, total);
            assert_eq!(raw(&out.errors, ms, "pod-a")[0].value, failed);
        }
    }
}
