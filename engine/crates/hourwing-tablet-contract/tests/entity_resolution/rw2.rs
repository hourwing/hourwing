// SPDX-License-Identifier: Apache-2.0
//! Original RW2 and OTLP bytes, using the same capture and directory as RW1.

use super::*;
use hourwing_encoding::varint::put_uvarint;
use hourwing_tablet_contract::entity_resolution::Rw2Report;
use hourwing_tablet_contract::series::prom_entity::rw2::Observation;

const LOOKUPS: usize = 65_536;
type Labels<'a> = &'a [(&'a str, &'a str)];
const UID: Labels<'static> = &[("__name__", BINDING.metric), ("pod_uid", OLD.pod_uid)];
const SOCKET: Labels<'static> = &[("__name__", BINDING.metric), ("instance", OLD.instance)];

fn message(out: &mut Vec<u8>, field: u64, body: &[u8]) {
    put_uvarint(out, field << 3 | 2);
    put_len_bytes(out, body);
}

// Packed references into a trailing symbol table, as in tests/prom_entity/rw2.
// Supply __name__ explicitly so malformed and unmapped names can be exercised.
fn request(series: &[(Labels<'_>, &[u8])]) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut symbols = vec![""];
    for &(extra, fields) in series {
        let mut labels = extra.to_vec();
        labels.extend([("cluster", "east"), ("namespace", OWNER.namespace)]);
        labels.sort_unstable();
        let mut refs = Vec::new();
        for (key, value) in labels {
            for text in [key, value] {
                let index = symbols.iter().position(|&s| s == text).unwrap_or_else(|| {
                    symbols.push(text);
                    symbols.len() - 1
                });
                put_uvarint(&mut refs, index as u64);
            }
        }
        let mut body = Vec::new();
        message(&mut body, 1, &refs);
        body.extend_from_slice(fields);
        message(&mut raw, 5, &body);
    }
    for symbol in symbols {
        message(&mut raw, 4, symbol.as_bytes());
    }
    raw
}

fn samples(points: &[(i64, i64)]) -> Vec<u8> {
    let mut fields = Vec::new();
    for &(ms, start) in points {
        let mut body = vec![0x09];
        body.extend(1.0_f64.to_le_bytes());
        body.push(0x10);
        put_uvarint(&mut body, ms as u64);
        body.push(0x18);
        put_uvarint(&mut body, start as u64);
        message(&mut fields, 2, &body);
    }
    fields
}

fn native(points: &[(i64, Option<i64>)]) -> Vec<u8> {
    let histogram = Histogram {
        schema: 0,
        zero_threshold: 0.0,
        sum: 0.0,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 1,
            zero_count: 1,
            positive_deltas: vec![],
            negative_deltas: vec![],
        },
    };
    let mut fields = Vec::new();
    for &(ms, start) in points {
        let mut body = Vec::new();
        histogram::encode_sample(ms, &histogram, &mut body);
        if let Some(start) = start {
            put_uvarint(&mut body, 17 << 3);
            put_uvarint(&mut body, start as u64);
        }
        message(&mut fields, 3, &body);
    }
    fields
}

fn compare_json<'a>(
    registered: &'a MetricResolver<'_>,
    raw: &[u8],
    body: &str,
    pairs: &[DeclaredPair],
) -> Rw2Report<'a> {
    registered
        .compare_rw2(
            authorized(raw),
            authorized(OtlpInput::Json(body.as_bytes())),
            pairs,
            LIMITS,
            LOOKUPS,
        )
        .unwrap()
}

#[test]
fn equal_values_times_and_uids_still_need_an_explicit_pair() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    // The same ExportMetricsServiceRequest as the RW1 test, "up" = 1 at 10 ms.
    let proto = b"\x0a\x72\x0a\x52\
          \x0a\x1a\x0a\x10k8s.cluster.name\x12\x06\x0a\x04east\
          \x0a\x1c\x0a\x12k8s.namespace.name\x12\x06\x0a\x04prod\
          \x0a\x16\x0a\x0bk8s.pod.uid\x12\x07\x0a\x05pod-a\
          \x12\x1c\x12\x1a\x0a\x02up\x2a\x14\x0a\x12\
          \x19\x80\x96\x98\x00\x00\x00\x00\x00\
          \x31\x01\x00\x00\x00\x00\x00\x00\x00";
    let raw = request(&[(UID, &samples(&[(10, 0)]))]);
    let prom = authorized(raw.as_slice());
    let otlp = authorized(OtlpInput::Protobuf(proto));
    let pairs = [pair(0, 0, 0, 0)];
    assert_eq!(
        MetricResolver::default().compare_rw2(prom, otlp, &pairs, LIMITS, LOOKUPS),
        Err(CompareError::Disabled)
    );
    let independent = registered
        .compare_rw2(prom, otlp, &[], LIMITS, LOOKUPS)
        .unwrap();
    assert_eq!(independent.report.prometheus[0].pair, None);
    assert_eq!(independent.report.otlp[0].pair, None);
    assert_eq!(independent.start_timestamp_ms, [0]);
    let result = registered
        .compare_rw2(prom, otlp, &pairs, LIMITS, LOOKUPS)
        .unwrap();
    assert_eq!(outcomes(&result.report), [Outcome::SamePod]);
    assert_eq!(result.report.owner, OWNER);
    assert_eq!(
        result.report.prometheus[0].point,
        independent.report.prometheus[0].point
    );
    assert_eq!(
        result.report.otlp[0].point,
        independent.report.otlp[0].point
    );

    let rw1 = series(&[("pod_uid", OLD.pod_uid)], &[10]);
    let old = authorized(rw1.as_slice());
    assert_eq!(
        registered.compare(old, otlp, &pairs, LIMITS).unwrap(),
        result.report
    );
    assert!(matches!(
        registered.compare_rw2(old, otlp, &pairs, LIMITS, LOOKUPS),
        Err(CompareError::InvalidRemoteWrite(_))
    ));
}

#[test]
fn reused_socket_is_bound_at_observation_time_across_empty_series_and_point_kinds() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let raw = request(&[
        (UID, &[]),
        (SOCKET, &samples(&[(30, 10), (19, -7), (20, 10), (30, 11)])),
        (UID, &[]),
        (SOCKET, &native(&[(30, Some(12)), (19, None)])),
    ]);
    let new = resource(NEW.pod_uid, &[30_000_000; 3])
        .replace(r#""scopeMetrics":["#, r#""scopeMetrics":[{},"#)
        .replace(r#""metrics":["#, r#""metrics":[{"name":"empty"},"#);
    let body = json(&[
        resource(OLD.pod_uid, &[19_000_000, 20_000_000, 19_000_000]),
        new,
    ]);
    let target = |point| DeclaredPair {
        scope_index: 1,
        metric_index: 1,
        ..pair(1, 0, 1, point)
    };
    let pairs = [
        DeclaredPair {
            series_index: 3,
            source: Source::Histogram(0),
            ..target(1)
        },
        pair(1, 2, 0, 1),
        target(0),
        DeclaredPair {
            source: Source::Histogram(1),
            ..pair(3, 0, 0, 0)
        },
        pair(1, 1, 0, 2),
    ];
    let result = compare_json(&registered, &raw, &body, &pairs);
    assert_eq!(result.start_timestamp_ms, [10, -7, 10, 11, 12, 0]);
    let report = result.report;
    assert_eq!((report.prometheus.len(), report.otlp.len()), (6, 6));
    assert_eq!(report.prometheus[3].pair, None);
    assert_eq!(report.otlp[5].pair, None);
    for (index, (pi, oi, path)) in [
        (4, 4, Some(NEW)),
        (2, 1, None),
        (0, 3, Some(NEW)),
        (5, 0, Some(OLD)),
        (1, 2, Some(OLD)),
    ]
    .into_iter()
    .enumerate()
    {
        let (p, o) = (report.prometheus[pi], report.otlp[oi]);
        assert_eq!(
            (p.series_index, p.point.source),
            (pairs[index].series_index, pairs[index].source)
        );
        assert_eq!(
            p.point.timestamp_ms as u64 * 1_000_000,
            o.point.time_unix_nano
        );
        assert_eq!(
            p.point.placement,
            path.map(|v| (Evidence::DirectEndpoint, v))
                .ok_or(Unresolved::HistoryGap)
        );
        assert_eq!(
            o.point.placement,
            path.as_ref().ok_or(otlp::Unresolved::HistoryGap)
        );
        let outcome = if path.is_some() {
            Outcome::SamePod
        } else {
            Outcome::NeitherResolved
        };
        assert_eq!(
            p.pair,
            Some(PairCheck {
                declaration_index: index,
                peer_index: oi,
                outcome
            })
        );
        assert_eq!(
            o.pair,
            Some(PairCheck {
                declaration_index: index,
                peer_index: pi,
                outcome
            })
        );
    }
}

#[test]
fn replay_uses_the_new_capture_and_the_pinned_directory_cut_on_both_kinds() {
    let pending = PodVersion {
        valid_until_ms: None,
        ..read(OLD, 0, false)
    };
    let early = MetricHistory::build(OWNER, &[pending], BYTES).unwrap();
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let changed = PodPlacement {
        pod_uid: "corrected",
        node_uid: "node-c",
        ..OLD
    };
    let corrected = MetricHistory::build(
        OWNER,
        &[read(changed, 0, false), read(changed, 1, true)],
        BYTES,
    )
    .unwrap();
    let dir = directory();
    let before = resolver(&early, &dir);
    let settled = resolver(&history, &dir);
    let revised = resolver(&corrected, &dir);
    let hidden = MetricResolver::register(
        &history,
        BINDING,
        "up",
        &dir,
        ReadWatermark::new(Epoch(1), TabletSeq(6)),
        BYTES,
    )
    .unwrap();
    let raw = request(&[
        (SOCKET, &samples(&[(15, 9)])),
        (SOCKET, &native(&[(15, Some(10))])),
    ]);
    let body = json(&[resource(OLD.pod_uid, &[15_000_000; 2]).replace(
        r#""attributes":["#,
        r#""attributes":[{"key":"k8s.pod.name","value":{"stringValue":"checkout"}},"#,
    )]);
    let pairs = [
        pair(0, 0, 0, 0),
        DeclaredPair {
            source: Source::Histogram(0),
            ..pair(1, 0, 0, 1)
        },
    ];
    let first = compare_json(&before, &raw, &body, &pairs);
    assert_eq!(outcomes(&first.report), [Outcome::NeitherResolved; 2]);
    let valid = compare_json(&settled, &raw, &body, &pairs);
    assert_eq!(outcomes(&valid.report), [Outcome::SamePod; 2]);
    let earlier_cut = compare_json(&hidden, &raw, &body, &pairs);
    assert_eq!(outcomes(&earlier_cut.report), [Outcome::OtlpOnly; 2]);
    let correction = compare_json(&revised, &raw, &body, &pairs);
    assert_eq!(outcomes(&correction.report), [Outcome::UidConflict; 2]);
    assert_eq!(correction.start_timestamp_ms, [9, 10]);
    for i in 0..2 {
        assert_eq!(
            correction.report.prometheus[i].point.placement,
            Ok((Evidence::DirectEndpoint, changed))
        );
        assert_eq!(
            correction.report.otlp[i].point.placement,
            Err(otlp::Unresolved::PodUidConflict)
        );
    }
    assert_eq!(compare_json(&before, &raw, &body, &pairs), first);
    assert_eq!(compare_json(&settled, &raw, &body, &pairs), valid);
}

#[test]
fn only_exact_instants_match_even_one_nanosecond_from_a_boundary() {
    let ms = 1_700_000_000_123_i64;
    let ns = ms as u64 * 1_000_000;
    let path = PodPlacement {
        from_ms: ms - 1,
        until_ms: Some(ms + 1),
        ..OLD
    };
    let history =
        MetricHistory::build(OWNER, &[read(path, 0, false), read(path, 1, true)], BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let raw = request(&[
        (
            UID,
            &samples(&[(ms, 0), (ms, ms - 1), (ms, 0), (i64::MAX, ms)]),
        ),
        (
            UID,
            &native(&[(ms - 1, None), (ms, Some(ms - 1)), (ms, None)]),
        ),
    ]);
    let times = [ns, ns + 1, ns - 1, ns, ns - 1, 0, u64::MAX];
    let body = json(&[resource(OLD.pod_uid, &times)]);
    let pairs: Vec<_> = (0..4)
        .map(|i| pair(0, i, 0, i))
        .chain((0..3).map(|i| DeclaredPair {
            source: Source::Histogram(i),
            ..pair(1, 0, 0, 4 + i)
        }))
        .collect();
    let result = compare_json(&registered, &raw, &body, &pairs);
    assert_eq!(
        outcomes(&result.report),
        [
            Outcome::SamePod,
            Outcome::Submillisecond,
            Outcome::DifferentTime,
            Outcome::DifferentTime,
            Outcome::Submillisecond,
            Outcome::InvalidOtlpTime,
            Outcome::InvalidOtlpTime,
        ]
    );
    for (i, ns) in times.into_iter().enumerate() {
        assert_eq!(result.report.otlp[i].point.time_unix_nano, ns);
    }
    assert_eq!(result.report.prometheus[3].point.timestamp_ms, i64::MAX);
    assert_eq!(result.start_timestamp_ms[3], ms);
    assert_eq!(result.report.otlp[1].point.placement, Ok(&path));
    assert_eq!(result.report.otlp[4].point.placement, Ok(&path));
}

#[test]
fn name_registration_is_independent_of_missing_and_conflicting_evidence() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let point = samples(&[(15, 1)]);
    let raw = request(&[
        (&[("__name__", BINDING.metric)], &point),
        (&[("__name__", "other"), ("pod_uid", OLD.pod_uid)], &point),
        (
            &[
                ("__name__", "other"),
                ("pod_uid", OLD.pod_uid),
                ("uid", OTHER.pod_uid),
            ],
            &point,
        ),
        (
            &[
                ("__name__", BINDING.metric),
                ("pod_uid", OLD.pod_uid),
                ("uid", OTHER.pod_uid),
            ],
            &point,
        ),
        (UID, &samples(&[(15, 1); 3])),
    ]);
    let good = resource(OLD.pod_uid, &[15_000_000]);
    let body = json(&[
        resource(OLD.pod_uid, &[15_000_000; 4]),
        good.replace("k8s.pod.uid", "untrusted"),
        good.replace(r#""name":"up""#, r#""name":"other""#),
        resource(OTHER.pod_uid, &[15_000_000]),
    ]);
    let pairs = [
        pair(0, 0, 0, 0),
        pair(1, 0, 0, 1),
        pair(2, 0, 0, 2),
        pair(3, 0, 0, 3),
        pair(4, 0, 1, 0),
        pair(4, 1, 2, 0),
        pair(4, 2, 3, 0),
    ];
    let report = compare_json(&registered, &raw, &body, &pairs).report;
    assert_eq!(
        outcomes(&report),
        [
            Outcome::OtlpOnly,
            Outcome::UnmappedMetric,
            Outcome::UnmappedMetric,
            Outcome::UidConflict,
            Outcome::PrometheusOnly,
            Outcome::UnmappedMetric,
            Outcome::UidConflict,
        ]
    );
    for (i, reason) in [
        Unresolved::NoTrustedIdentity,
        Unresolved::MetricMismatch,
        Unresolved::PodUidConflict,
        Unresolved::PodUidConflict,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(report.prometheus[i].point.placement, Err(reason));
        assert_eq!(report.prometheus[i].registered_metric, i == 0 || i == 3);
    }
    assert_eq!(
        report.otlp[4].point.placement,
        Err(otlp::Unresolved::MissingPodUid)
    );
    assert!(!report.otlp[5].registered_metric);
    assert_eq!(report.otlp[5].point.placement, Ok(&OLD));
    assert_eq!(report.otlp[6].point.placement, Ok(&OTHER));
}

#[test]
fn unauthorized_inputs_are_rejected_before_decoding_or_budget_checks() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let prom = authorized(&[0xff][..]);
    let otlp = authorized(OtlpInput::Json(b"{"));
    let limits = Limits {
        max_input_bytes: 0,
        max_bytes: 0,
        max_points: 0,
    };
    for owner in [
        EntityScope {
            scope: ScopeId(30),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "dev",
            ..OWNER
        },
    ] {
        for (p, o) in [
            (Authorized { owner, ..prom }, otlp),
            (prom, Authorized { owner, ..otlp }),
        ] {
            assert_eq!(
                registered.compare_rw2(p, o, &[pair(0, 0, 0, 0)], limits, 0),
                Err(CompareError::Entity(EntityError::ScopeMismatch))
            );
        }
    }
}

#[test]
fn no_prefix_escapes_a_bad_declaration_or_trailer() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let fields = samples(&[(15, 1)]);
    let raw = request(&[(UID, &fields), (UID, &[]), (UID, &native(&[(15, None)]))]);
    let body = json(&[resource(OLD.pod_uid, &[15_000_000; 2])]);
    let prom = authorized(raw.as_slice());
    let otlp = authorized(OtlpInput::Json(body.as_bytes()));
    let first = pair(0, 0, 0, 0);
    let second = DeclaredPair {
        source: Source::Histogram(0),
        ..pair(2, 0, 0, 1)
    };
    for bad in [
        first,
        pair(0, 0, 0, 1),
        DeclaredPair {
            point_index: 0,
            ..second
        },
    ] {
        assert_eq!(
            registered.compare_rw2(prom, otlp, &[first, bad], LIMITS, LOOKUPS),
            Err(CompareError::ReusedCoordinate(1))
        );
    }
    for bad in [
        pair(1, 0, 0, 1),
        pair(2, 0, 0, 1),
        DeclaredPair {
            series_index: 0,
            ..second
        },
        DeclaredPair {
            point_index: usize::MAX,
            ..second
        },
        DeclaredPair {
            scope_index: 1,
            ..second
        },
    ] {
        assert_eq!(
            registered.compare_rw2(prom, otlp, &[first, bad], LIMITS, LOOKUPS),
            Err(CompareError::UnknownCoordinate(1))
        );
    }
    let mut tail = raw.clone();
    message(&mut tail, 5, &[0x0a, 2, 1, 2, 0x2a, 2, 0x18, 127]);
    for bad in [
        tail,
        request(&[(UID, &fields), (&[("pod_uid", OLD.pod_uid)], &fields)]),
        request(&[
            (UID, &fields),
            (
                &[("__name__", BINDING.metric), ("__name__", "other")],
                &fields,
            ),
        ]),
    ] {
        assert!(matches!(
            registered.compare_rw2(authorized(bad.as_slice()), otlp, &[first], LIMITS, LOOKUPS),
            Err(CompareError::InvalidRemoteWrite(_))
        ));
    }
    let invalid = format!("{body}!");
    for bad in [
        OtlpInput::Json(invalid.as_bytes()),
        OtlpInput::Protobuf(&[0x0a, 0, 0x0a, 0xff]),
    ] {
        assert_eq!(
            registered.compare_rw2(prom, authorized(bad), &[first], LIMITS, LOOKUPS),
            Err(CompareError::InvalidOtlp)
        );
    }
}

#[test]
fn lookup_and_input_limits_cover_unpaired_rows_on_both_sides() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let raw = request(&[
        (SOCKET, &samples(&[(19, 0)])),
        (SOCKET, &native(&[(30, Some(10))])),
    ]);
    let body = json(&[
        resource(OLD.pod_uid, &[19_000_000]),
        resource(NEW.pod_uid, &[30_000_000]),
    ]);
    let prom = authorized(raw.as_slice());
    let otlp = authorized(OtlpInput::Json(body.as_bytes()));
    let exact = Limits {
        max_input_bytes: raw.len() + body.len(),
        max_points: 4,
        ..LIMITS
    };
    // Each series reserves a UID and two selections, then visits one candidate.
    // Each OTLP point reserves two history probes, including the unpaired one.
    let pairs = [pair(0, 0, 0, 0)];
    let result = registered
        .compare_rw2(prom, otlp, &pairs, exact, 12)
        .unwrap();
    assert_eq!(
        result.report.prometheus[0].pair.unwrap().outcome,
        Outcome::SamePod
    );
    assert_eq!(result.report.prometheus[1].pair, None);
    assert_eq!(result.report.otlp[1].pair, None);
    for (limits, lookups) in [
        (
            Limits {
                max_input_bytes: exact.max_input_bytes - 1,
                ..exact
            },
            12,
        ),
        (
            Limits {
                max_points: 3,
                ..exact
            },
            12,
        ),
        (exact, 11),
        (exact, 3),
    ] {
        assert_eq!(
            registered.compare_rw2(prom, otlp, &pairs, limits, lookups),
            Err(CompareError::Entity(EntityError::Budget))
        );
    }
    let unlimited = Limits {
        max_input_bytes: usize::MAX,
        max_bytes: usize::MAX,
        max_points: usize::MAX,
    };
    for oversized in [
        request(&[(UID, &[][..]); 257]),
        request(&[(UID, &samples(&[(19, 0)]).repeat(8191))]),
        vec![0; (256 << 10) + 1 - body.len()],
    ] {
        assert_eq!(
            registered.compare_rw2(
                authorized(oversized.as_slice()),
                otlp,
                &[],
                unlimited,
                usize::MAX
            ),
            Err(CompareError::Entity(EntityError::Budget))
        );
    }
}

#[test]
fn byte_limit_charges_registration_starts_and_both_temporary_point_vectors() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    // No trusted Prometheus identity, so no transient selection or UID storage.
    let raw = request(&[(&[("__name__", BINDING.metric)], &samples(&[(10, 7)]))]);
    let body = json(&[resource(OLD.pod_uid, &[10_000_000])]);
    let prom = authorized(raw.as_slice());
    let otlp = authorized(OtlpInput::Json(body.as_bytes()));
    let bytes = size_of::<bool>()
        + size_of::<i64>()
        + size_of::<Observation<'_>>()
        + size_of::<PromObservation<'_>>()
        + size_of::<otlp::PointResolution<'_>>()
        + size_of::<OtlpObservation<'_>>();
    let pairs = [pair(0, 0, 0, 0)];
    let mut limits = Limits {
        max_bytes: bytes - 1,
        ..LIMITS
    };
    assert_eq!(
        registered.compare_rw2(prom, otlp, &pairs, limits, LOOKUPS),
        Err(CompareError::Entity(EntityError::Budget))
    );
    limits.max_bytes += 1;
    let result = registered
        .compare_rw2(prom, otlp, &pairs, limits, LOOKUPS)
        .unwrap();
    assert_eq!(outcomes(&result.report), [Outcome::OtlpOnly]);
    assert_eq!(result.start_timestamp_ms, [7]);
}
