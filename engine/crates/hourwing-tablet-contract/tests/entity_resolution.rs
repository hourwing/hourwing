// SPDX-License-Identifier: Apache-2.0
//! Original Remote Write and OTLP frames against one witnessed Pod capture.

use hourwing_encoding::varint::{put_len_bytes, Reader};
use hourwing_remote::{encode_series, histogram, snappy_compress, snappy_decompress, Sample};
use hourwing_tablet_contract::entity_events::{PathVersions, PodAttributes, PodVersion};
use hourwing_tablet_contract::entity_resolution::{
    Authorized, CompareError, DeclaredPair, Limits, MetricHistory, MetricResolver, OtlpInput,
    OtlpObservation, Outcome, PairCheck, PromObservation, Report,
};
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope, PodPlacement};
use hourwing_tablet_contract::series::otlp_entity as otlp;
use hourwing_tablet_contract::series::prom_entity::{Evidence, PromBinding, Source, Unresolved};
use hourwing_tablet_contract::{
    CanonicalLabel, Epoch, Histogram, HistogramCounts, OriginSeq, ReadWatermark,
    ReplicaSeriesDirectory, ResetHint, ScopeId, SeriesDef, SeriesId, SlotId, SlotRange, TabletId,
    TabletSeq, TimeRange,
};
use proptest::prelude::*;
use std::mem::size_of;

#[path = "entity_resolution/rw2.rs"]
mod rw2;

const BYTES: usize = 1 << 20;
const LIMITS: Limits = Limits {
    max_input_bytes: BYTES,
    max_points: 8192,
    max_bytes: BYTES,
};
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(29),
    cluster: Some("east"),
    namespace: "prod",
};
const CUT: ReadWatermark = ReadWatermark::new(Epoch(1), TabletSeq(7));
const BINDING: PromBinding<'static> = PromBinding {
    owner: OWNER,
    metric: "service_up",
    cluster_label: "cluster",
    namespace_label: "namespace",
    pod_uid_labels: &["pod_uid", "uid"],
    pod_name_label: Some("pod"),
    direct_endpoint_label: Some("instance"),
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "deployment-a",
    replica_set_uid: "rs-a",
    pod_uid: "pod-a",
    node_uid: "node-a",
    pod: "checkout",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
const OTHER: PodPlacement<'static> = PodPlacement {
    pod_uid: "pod-x",
    pod: "worker",
    instance: "192.0.2.9:8080",
    ..OLD
};
const NEW: PodPlacement<'static> = PodPlacement {
    pod_uid: "pod-b",
    node_uid: "node-b",
    replica_set_uid: "rs-b",
    from_ms: 30,
    until_ms: Some(40),
    ..OLD
};

fn read(p: PodPlacement<'static>, snapshot: usize, right: bool) -> PodVersion<'static> {
    let start = if right {
        p.until_ms.unwrap()
    } else {
        p.from_ms - 1
    };
    PodVersion {
        owner: p.owner,
        pod_uid: p.pod_uid,
        snapshot,
        read: TimeRange::inclusive(start, start + 1).unwrap(),
        valid_until_ms: if right { None } else { p.until_ms },
        attributes: PodAttributes {
            pod: p.pod,
            instance: p.instance,
            node_uid: p.node_uid,
            replica_set_uid: p.replica_set_uid,
            deployment_uid: p.deployment_uid,
            phase: Some("Running"),
        },
        versions: PathVersions {
            pod: "v1",
            node: "v2",
            replica_set: "v3",
            deployment: "v4",
        },
    }
}

fn capture() -> [PodVersion<'static>; 6] {
    [
        read(OLD, 0, false),
        read(OTHER, 0, false),
        read(OLD, 1, true),
        read(OTHER, 1, true),
        read(NEW, 2, false),
        read(NEW, 3, true),
    ]
}

fn directory() -> ReplicaSeriesDirectory {
    let mut directory = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
    let labels = vec![
        CanonicalLabel::new("__name__", BINDING.metric).unwrap(),
        CanonicalLabel::new("cluster", "east").unwrap(),
        CanonicalLabel::new("instance", OLD.instance).unwrap(),
        CanonicalLabel::new("namespace", "prod").unwrap(),
    ];
    let id = SeriesId::encode(SlotId(1), 1).unwrap();
    let origin = OriginSeq::new(Epoch(1), TabletSeq(7), 0);
    directory
        .apply_series_def(SeriesDef::new(OWNER.scope, id, labels, origin).unwrap())
        .unwrap();
    directory
}

fn resolver<'a>(
    history: &'a MetricHistory<'_>,
    directory: &'a ReplicaSeriesDirectory,
) -> MetricResolver<'a> {
    MetricResolver::register(history, BINDING, "up", directory, CUT, BYTES).unwrap()
}

fn series(labels: &[(&str, &str)], times: &[i64]) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut all = vec![
        ("__name__", BINDING.metric),
        ("cluster", "east"),
        ("namespace", "prod"),
    ];
    all.extend_from_slice(labels);
    let samples: Vec<_> = times
        .iter()
        .map(|&timestamp| Sample {
            timestamp,
            value: 42.0,
        })
        .collect();
    encode_series(&mut raw, &all, &samples);
    raw
}

fn resource(uid: &str, times: &[u64]) -> String {
    let points = times
        .iter()
        .map(|ns| format!(r#"{{"timeUnixNano":"{ns}","asInt":"1"}}"#))
        .collect::<Vec<_>>()
        .join(",");
    r#"{"resource":{"attributes":[
        {"key":"k8s.cluster.name","value":{"stringValue":"east"}},
        {"key":"k8s.namespace.name","value":{"stringValue":"prod"}},
        {"key":"k8s.pod.uid","value":{"stringValue":"UID"}}
    ]},"scopeMetrics":[{"metrics":[{"name":"up","gauge":{"dataPoints":[POINTS]}}]}]}"#
        .replace("UID", uid)
        .replace("POINTS", &points)
}

fn json(resources: &[String]) -> String {
    format!(r#"{{"resourceMetrics":[{}]}}"#, resources.join(","))
}

fn pair(series: usize, sample: usize, resource: usize, point: usize) -> DeclaredPair {
    DeclaredPair {
        series_index: series,
        source: Source::Sample(sample),
        resource_index: resource,
        scope_index: 0,
        metric_index: 0,
        point_index: point,
    }
}

fn authorized<T>(input: T) -> Authorized<'static, T> {
    Authorized {
        owner: OWNER,
        input,
    }
}

fn compare<'a>(
    resolver: &'a MetricResolver<'_>,
    raw: &[u8],
    json: &str,
    pairs: &[DeclaredPair],
) -> Report<'a> {
    resolver
        .compare(
            authorized(raw),
            authorized(OtlpInput::Json(json.as_bytes())),
            pairs,
            LIMITS,
        )
        .unwrap()
}

fn outcomes(report: &Report<'_>) -> Vec<Outcome> {
    report
        .prometheus
        .iter()
        .map(|row| row.pair.unwrap().outcome)
        .collect()
}

#[test]
fn original_frames_require_an_explicit_declaration_even_with_a_single_exact_match() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    // ExportMetricsServiceRequest, east/prod/pod-a, Gauge "up" = 1 at 10 ms.
    let proto = b"\x0a\x72\x0a\x52\
          \x0a\x1a\x0a\x10k8s.cluster.name\x12\x06\x0a\x04east\
          \x0a\x1c\x0a\x12k8s.namespace.name\x12\x06\x0a\x04prod\
          \x0a\x16\x0a\x0bk8s.pod.uid\x12\x07\x0a\x05pod-a\
          \x12\x1c\x12\x1a\x0a\x02up\x2a\x14\x0a\x12\
          \x19\x80\x96\x98\x00\x00\x00\x00\x00\
          \x31\x01\x00\x00\x00\x00\x00\x00\x00";
    let raw = series(&[("pod_uid", OLD.pod_uid), ("job", "unchanged")], &[10]);
    let mut decoded = Vec::new();
    snappy_decompress(&snappy_compress(&raw), BYTES, &mut decoded).unwrap();
    let prom = authorized(decoded.as_slice());
    let otlp = authorized(OtlpInput::Protobuf(proto));
    let single = [pair(0, 0, 0, 0)];
    assert_eq!(
        MetricResolver::default().compare(prom, otlp, &single, LIMITS),
        Err(CompareError::Disabled)
    );
    let unpaired = registered.compare(prom, otlp, &[], LIMITS).unwrap();
    assert_eq!(unpaired.owner, OWNER);
    assert_eq!(unpaired.prometheus[0].pair, None);
    assert_eq!(unpaired.otlp[0].pair, None);
    let report = registered.compare(prom, otlp, &single, LIMITS).unwrap();
    assert_eq!(outcomes(&report), [Outcome::SamePod]);
    assert_eq!(report.prometheus[0].point, unpaired.prometheus[0].point);
    assert_eq!(report.otlp[0].point, unpaired.otlp[0].point);
    assert_eq!(
        report.prometheus[0].point.placement,
        Ok((Evidence::PodUid, OLD))
    );
    assert_eq!(report.otlp[0].point.placement, Ok(&OLD));
    assert_eq!(report.otlp[0].point.time_unix_nano, 10_000_000);
    assert_eq!(report.prometheus[0].point.timestamp_ms, 10);
    assert_eq!(decoded, raw);
}

#[test]
fn a_missing_counterpart_never_creates_a_point_or_hides_a_stale_marker() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[
            ("__name__", BINDING.metric),
            ("cluster", "east"),
            ("namespace", "prod"),
            ("pod_uid", "pod-a"),
        ],
        &[Sample {
            timestamp: 15,
            value: f64::from_bits(histogram::STALE_NAN_BITS),
        }],
    );
    let body = json(&[resource("pod-a", &[15_000_000])]);
    let left = compare(&registered, &raw, "{}", &[]);
    let right = compare(&registered, &[], &body, &[]);
    assert!(left.otlp.is_empty() && right.prometheus.is_empty());
    assert_eq!(left.prometheus[0].pair, None);
    assert_eq!(right.otlp[0].pair, None);
    let report = compare(&registered, &raw, &body, &[pair(0, 0, 0, 0)]);
    assert_eq!(outcomes(&report), [Outcome::OtlpOnly]);
    assert_eq!(report.prometheus[0].point, left.prometheus[0].point);
    assert_eq!(report.otlp[0].point, right.otlp[0].point);
    assert_eq!(
        report.prometheus[0].point.placement,
        Err(Unresolved::StaleMarker)
    );
    assert_eq!(report.otlp[0].point.placement, Ok(&OLD));
}

#[test]
fn late_right_witness_replay_and_withdrawal_never_extend_a_reused_socket() {
    let mut first = read(OLD, 0, false);
    first.valid_until_ms = None;
    let early = MetricHistory::build(OWNER, &[first], BYTES).unwrap();
    let settled = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let before = resolver(&early, &dir);
    let after = resolver(&settled, &dir);
    let raw = series(
        &[("instance", OLD.instance)],
        &[10, 19, 20, 29, 30, 39, 40, 35],
    );
    let old = resource(
        "pod-a",
        &[10_000_000, 19_000_000, 20_000_000, 29_000_000, 35_000_000],
    )
    .replace(
        r#""attributes":["#,
        r#""attributes":[{"key":"k8s.pod.name","value":{"stringValue":"checkout"}},"#,
    );
    let body = json(&[
        old,
        resource("pod-b", &[30_000_000, 39_000_000, 40_000_000]),
    ]);
    let pairs = [
        pair(0, 0, 0, 0),
        pair(0, 1, 0, 1),
        pair(0, 2, 0, 2),
        pair(0, 3, 0, 3),
        pair(0, 4, 1, 0),
        pair(0, 5, 1, 1),
        pair(0, 6, 1, 2),
        pair(0, 7, 0, 4),
    ];
    let initial = compare(&before, &raw, &body, &pairs);
    assert_eq!(outcomes(&initial), [Outcome::NeitherResolved; 8]);
    let report = compare(&after, &raw, &body, &pairs);
    assert_eq!(
        outcomes(&report),
        [
            Outcome::SamePod,
            Outcome::SamePod,
            Outcome::NeitherResolved,
            Outcome::NeitherResolved,
            Outcome::SamePod,
            Outcome::SamePod,
            Outcome::NeitherResolved,
            Outcome::UidConflict,
        ]
    );
    for (index, expected) in [
        Some(OLD),
        Some(OLD),
        None,
        None,
        Some(NEW),
        Some(NEW),
        None,
        Some(NEW),
    ]
    .into_iter()
    .enumerate()
    {
        let p = report.prometheus[index];
        assert_eq!(p.point.source, Source::Sample(index));
        assert_eq!(
            p.point.placement,
            expected
                .map(|path| (Evidence::DirectEndpoint, path))
                .ok_or(Unresolved::HistoryGap)
        );
        let peer = report.otlp[p.pair.unwrap().peer_index];
        assert_eq!(peer.pair.unwrap().peer_index, index);
        if index == 7 {
            assert_eq!(peer.point.placement, Err(otlp::Unresolved::PodUidConflict));
        } else {
            assert_eq!(
                peer.point.placement,
                expected.as_ref().ok_or(otlp::Unresolved::HistoryGap)
            );
        }
    }
    assert_eq!(compare(&before, &raw, &body, &pairs), initial);
}

#[test]
fn distinct_same_ms_points_keep_all_coordinates_and_declaration_order() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let floats = series(&[("pod_uid", "pod-a")], &[15, 15, 15]);
    let mut mixed = Reader::new(&floats[1..]).len_bytes().unwrap().to_vec();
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
    let mut sample = Vec::new();
    histogram::encode_sample(15, &histogram, &mut sample);
    mixed.push(0x22);
    put_len_bytes(&mut mixed, &sample);
    let mut raw = vec![0x0a, 0, 0x0a]; // empty series at index 0
    put_len_bytes(&mut raw, &mixed);
    raw.extend(series(&[("pod_uid", "pod-x")], &[15]));

    let a = resource("pod-a", &[15_000_000; 4])
        .replace(r#""scopeMetrics":["#, r#""scopeMetrics":[{},"#)
        .replace(r#""metrics":["#, r#""metrics":[{"name":"empty"},"#);
    let body = json(&[resource("pod-x", &[15_000_000]), a]);
    let target = |sample, point| DeclaredPair {
        scope_index: 1,
        metric_index: 1,
        ..pair(1, sample, 1, point)
    };
    // Cross two live UIDs and reverse duplicate timestamps deliberately.
    let pairs = [
        DeclaredPair {
            source: Source::Histogram(0),
            ..target(0, 2)
        },
        target(1, 0),
        pair(1, 0, 0, 0),
        DeclaredPair {
            series_index: 2,
            ..target(0, 1)
        },
    ];
    let report = compare(&registered, &raw, &body, &pairs);
    assert_eq!((report.prometheus.len(), report.otlp.len()), (5, 5));
    assert_eq!(report.prometheus[2].pair, None);
    assert_eq!(report.otlp[4].pair, None);
    for (index, (pi, oi, outcome)) in [
        (3, 3, Outcome::SamePod),
        (1, 1, Outcome::SamePod),
        (0, 0, Outcome::UidConflict),
        (4, 2, Outcome::UidConflict),
    ]
    .into_iter()
    .enumerate()
    {
        let (prom, otlp) = (report.prometheus[pi], report.otlp[oi]);
        assert_eq!(
            prom.pair,
            Some(PairCheck {
                declaration_index: index,
                peer_index: oi,
                outcome
            })
        );
        assert_eq!(
            otlp.pair,
            Some(PairCheck {
                declaration_index: index,
                peer_index: pi,
                outcome
            })
        );
        assert_eq!(
            pairs[index],
            DeclaredPair {
                series_index: prom.series_index,
                source: prom.point.source,
                resource_index: otlp.point.resource_index,
                scope_index: otlp.point.scope_index,
                metric_index: otlp.point.metric_index,
                point_index: otlp.point.point_index,
            }
        );
    }
    assert_eq!(report.otlp[0].point.placement, Ok(&OTHER));
    assert_eq!(
        report.prometheus[0].point.placement,
        Ok((Evidence::PodUid, OLD))
    );
}

#[test]
fn missing_evidence_and_wire_claims_preserve_each_resolvers_reason() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let a = series(&[("pod_uid", "pod-a")], &[15]);
    let mut raw = series(&[("pod_uid", "pod-a")], &[15; 4]);
    raw.extend(series(&[("job", "unknown")], &[15]));
    raw.extend(series(&[("uid", "pod-x"), ("pod_uid", "pod-a")], &[15]));
    for (name, cluster) in [("service_up", "west"), ("other", "east")] {
        encode_series(
            &mut raw,
            &[
                ("__name__", name),
                ("cluster", cluster),
                ("namespace", "prod"),
                ("pod_uid", "pod-a"),
            ],
            &[Sample {
                timestamp: 15,
                value: 1.0,
            }],
        );
    }
    raw.extend(a);
    let good = resource("pod-a", &[15_000_000]);
    let body = json(&[
        resource("unknown", &[15_000_000]),
        good.replace("k8s.pod.uid", "untrusted"),
        good.replace("prod", "demo"),
        good.replace(r#""name":"up""#, r#""name":"service_up""#),
        resource("pod-a", &[15_000_000; 4]),
        good.replace(r#""asInt":"1""#, r#""asInt":"1","flags":1"#),
    ]);
    let pairs = [
        pair(0, 0, 0, 0),
        pair(0, 1, 1, 0),
        pair(0, 2, 2, 0),
        pair(0, 3, 3, 0),
        pair(1, 0, 4, 0),
        pair(2, 0, 4, 1),
        pair(3, 0, 4, 2),
        pair(4, 0, 4, 3),
        pair(5, 0, 5, 0),
    ];
    let report = compare(&registered, &raw, &body, &pairs);
    assert_eq!(
        outcomes(&report),
        [
            Outcome::PrometheusOnly,
            Outcome::PrometheusOnly,
            Outcome::PrometheusOnly,
            Outcome::UnmappedMetric,
            Outcome::OtlpOnly,
            Outcome::UidConflict,
            Outcome::OtlpOnly,
            Outcome::UnmappedMetric,
            Outcome::PrometheusOnly,
        ]
    );
    for (i, reason) in [
        (0, otlp::Unresolved::HistoryGap),
        (1, otlp::Unresolved::MissingPodUid),
        (2, otlp::Unresolved::IssuerMismatch),
        (8, otlp::Unresolved::NoRecordedValue),
    ] {
        assert_eq!(report.otlp[i].point.placement, Err(reason));
        assert_eq!(
            report.prometheus[i].point.placement,
            Ok((Evidence::PodUid, OLD))
        );
    }
    for (i, reason) in [
        (4, Unresolved::NoTrustedIdentity),
        (5, Unresolved::PodUidConflict),
        (6, Unresolved::IssuerMismatch),
        (7, Unresolved::MetricMismatch),
    ] {
        assert_eq!(report.prometheus[i].point.placement, Err(reason));
        assert_eq!(report.otlp[i].point.placement, Ok(&OLD));
    }
    assert!(!report.otlp[3].registered_metric);
    assert!(!report.prometheus[7].registered_metric);
}

#[test]
fn exact_nanos_at_large_timestamps_never_round_or_wrap() {
    let cut = 1_700_000_000_123_i64;
    let path = PodPlacement {
        from_ms: cut - 1,
        until_ms: Some(cut + 1),
        ..OLD
    };
    let history =
        MetricHistory::build(OWNER, &[read(path, 0, false), read(path, 1, true)], BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let ns = cut as u64 * 1_000_000;
    let times = [cut, cut - 1, cut, cut, i64::MAX, 0, -1];
    let nanos = [ns, ns - 1, ns + 1, ns + 1_000_000, ns, 0, u64::MAX];
    let raw = series(&[("pod_uid", "pod-a")], &times);
    let body = json(&[resource("pod-a", &nanos)]);
    let pairs: Vec<_> = (0..times.len()).map(|i| pair(0, i, 0, i)).collect();
    let report = compare(&registered, &raw, &body, &pairs);
    assert_eq!(
        outcomes(&report),
        [
            Outcome::SamePod,
            Outcome::Submillisecond,
            Outcome::Submillisecond,
            Outcome::DifferentTime,
            Outcome::DifferentTime,
            Outcome::InvalidOtlpTime,
            Outcome::InvalidOtlpTime,
        ]
    );
    for (i, ms) in times.into_iter().enumerate() {
        assert_eq!(report.prometheus[i].point.timestamp_ms, ms);
        assert_eq!(report.otlp[i].point.time_unix_nano, nanos[i]);
    }
    assert_eq!(report.otlp[1].point.placement, Ok(&path));
    assert_eq!(
        report.otlp[3].point.placement,
        Err(otlp::Unresolved::HistoryGap)
    );
    assert_eq!(
        report.otlp[5].point.placement,
        Err(otlp::Unresolved::MissingTime)
    );
    assert_eq!(
        report.otlp[6].point.placement,
        Err(otlp::Unresolved::TimeOutOfRange)
    );
}

#[test]
fn both_authenticated_issuers_and_the_capture_must_match_before_decoding() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let prom = authorized(&[0xff][..]);
    let otlp = authorized(OtlpInput::Json(b"invalid"));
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
                registered.compare(p, o, &[], LIMITS),
                Err(CompareError::Entity(EntityError::ScopeMismatch))
            );
        }
        let binding = PromBinding { owner, ..BINDING };
        assert!(matches!(
            MetricResolver::register(&history, binding, "up", &dir, CUT, BYTES),
            Err(EntityError::ScopeMismatch)
        ));
        let mut mixed = capture();
        mixed[5].owner = owner;
        assert!(matches!(
            MetricHistory::build(OWNER, &mixed, BYTES),
            Err(EntityError::ScopeMismatch)
        ));
    }
    assert!(matches!(
        MetricHistory::build(OWNER, &[read(OLD, 0, false)], BYTES),
        Err(EntityError::InvalidInput)
    ));
    assert!(matches!(
        MetricResolver::register(&history, BINDING, "", &dir, CUT, BYTES),
        Err(EntityError::InvalidInput)
    ));
    assert!(matches!(
        MetricResolver::register(
            &history,
            PromBinding {
                metric: "",
                ..BINDING
            },
            "up",
            &dir,
            CUT,
            BYTES
        ),
        Err(EntityError::InvalidInput)
    ));
}

#[test]
fn no_partial_answer_on_a_reused_or_missing_coordinate_or_bad_trailer() {
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    let registered = resolver(&history, &dir);
    let mut raw = series(&[("pod_uid", "pod-a")], &[15; 2]);
    let body = json(&[resource("pod-a", &[15_000_000; 2])]);
    let otlp = authorized(OtlpInput::Json(body.as_bytes()));
    let first = pair(0, 0, 0, 0);
    for bad in [first, pair(0, 0, 0, 1), pair(0, 1, 0, 0)] {
        assert_eq!(
            registered.compare(authorized(raw.as_slice()), otlp, &[first, bad], LIMITS),
            Err(CompareError::ReusedCoordinate(1))
        );
    }
    for bad in [
        pair(1, 1, 0, 1),
        pair(0, 1, 0, usize::MAX),
        DeclaredPair {
            source: Source::Histogram(0),
            ..pair(0, 1, 0, 1)
        },
        DeclaredPair {
            metric_index: 1,
            ..pair(0, 1, 0, 1)
        },
    ] {
        assert_eq!(
            registered.compare(authorized(raw.as_slice()), otlp, &[first, bad], LIMITS),
            Err(CompareError::UnknownCoordinate(1))
        );
    }
    for invalid in [OtlpInput::Json(b"{"), OtlpInput::Protobuf(&[0x0a, 0xff])] {
        assert_eq!(
            registered.compare(
                authorized(raw.as_slice()),
                authorized(invalid),
                &[first],
                LIMITS
            ),
            Err(CompareError::InvalidOtlp)
        );
    }
    raw.extend_from_slice(&[0x0a, 0x80]);
    assert!(matches!(
        registered.compare(authorized(raw.as_slice()), otlp, &[first], LIMITS),
        Err(CompareError::InvalidRemoteWrite(_))
    ));
}

#[test]
fn budgets_include_unpaired_points_empty_series_scratch_and_both_answers() {
    assert!(matches!(
        MetricHistory::build(OWNER, &capture(), 0),
        Err(EntityError::Budget)
    ));
    let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
    let dir = directory();
    assert!(matches!(
        MetricResolver::register(&history, BINDING, "up", &dir, CUT, 0),
        Err(EntityError::Budget)
    ));
    let registered = resolver(&history, &dir);
    let raw = series(&[("pod_uid", "pod-a")], &[15]);
    let body = json(&[resource("pod-a", &[15_000_000; 64])]);
    let otlp = authorized(OtlpInput::Json(body.as_bytes()));
    let limits = Limits {
        max_input_bytes: raw.len() + body.len(),
        max_points: 65,
        ..LIMITS
    };
    assert_eq!(
        registered
            .compare(authorized(raw.as_slice()), otlp, &[], limits)
            .unwrap()
            .otlp
            .len(),
        64
    );
    let bytes = size_of::<PromObservation<'_>>()
        + 64 * (size_of::<OtlpObservation<'_>>() + size_of::<otlp::PointResolution<'_>>());
    for insufficient in [
        Limits {
            max_input_bytes: limits.max_input_bytes - 1,
            ..limits
        },
        Limits {
            max_points: 64,
            ..limits
        },
        Limits {
            max_points: 1,
            ..limits
        },
        Limits {
            max_bytes: bytes - 1,
            ..limits
        },
        Limits {
            max_bytes: size_of::<PromObservation<'_>>(),
            ..limits
        },
    ] {
        assert_eq!(
            registered.compare(authorized(raw.as_slice()), otlp, &[], insufficient),
            Err(CompareError::Entity(EntityError::Budget))
        );
    }
    for large in [[0x0a, 0].repeat(257), vec![0xff; (256 << 10) + 1]] {
        assert_eq!(
            registered.compare(authorized(large.as_slice()), otlp, &[], LIMITS),
            Err(CompareError::Entity(EntityError::Budget))
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn independently_ordered_points_compare_only_the_declared_exact_instants(
        samples in prop::collection::vec((8i64..42, prop_oneof![Just(0u64), 1u64..1_000_000]), 1..32)
    ) {
        let history = MetricHistory::build(OWNER, &capture(), BYTES).unwrap();
        let dir = directory();
        let registered = resolver(&history, &dir);
        let times: Vec<_> = samples.iter().map(|&(ms,_)| ms).collect();
        let nanos: Vec<_> = samples.iter().rev().map(|&(ms,rem)| ms as u64 * 1_000_000 + rem).collect();
        let raw = series(&[("pod_uid", "pod-a")], &times);
        let body = json(&[resource("pod-a", &nanos)]);
        let pairs: Vec<_> = (0..times.len()).map(|i| pair(0,i,0,times.len()-1-i)).collect();
        let report = compare(&registered,&raw,&body,&pairs);
        for (i, &(ms, rem)) in samples.iter().enumerate() {
            let matched = report.prometheus[i].pair.unwrap();
            prop_assert_eq!(matched.peer_index, samples.len()-1-i);
            let expected = if rem != 0 {
                Outcome::Submillisecond
            } else if (10..20).contains(&ms) {
                Outcome::SamePod
            } else {
                Outcome::NeitherResolved
            };
            prop_assert_eq!(matched.outcome, expected);
        }
    }
}
