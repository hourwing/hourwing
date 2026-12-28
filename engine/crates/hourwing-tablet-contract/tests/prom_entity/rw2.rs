// SPDX-License-Identifier: Apache-2.0
//! Decompressed RW2 requests against the RW1 fixture's pinned directory and histories.

use super::*;
use hourwing_encoding::varint::put_uvarint;
use hourwing_remote::v2::visit_series_and_metadata;
use hourwing_tablet_contract::series::prom_entity::rw2::{Limits, Observation};

const LIMITS: Limits = Limits {
    max_input_bytes: BYTES,
    max_points: 8192,
    max_lookups: 65_536,
    max_bytes: BYTES,
};
type Labels<'a> = &'a [(&'a str, &'a str)];
const NAME: Labels<'static> = &[("pod", OLD.pod)];
const SOCKET: Labels<'static> = &[("instance", OLD.instance)];
const UID: Labels<'static> = &[("pod_uid", OLD.pod_uid)];

fn message(out: &mut Vec<u8>, field: u64, body: &[u8]) {
    put_uvarint(out, field << 3 | 2);
    put_len_bytes(out, body);
}

// Place all symbols after the series that use them. References are packed
// and shared between the series, including values repeated across labels.
fn request(series: &[(Labels<'_>, &[u8])]) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut symbols = vec![""];
    for &(extra, fields) in series {
        let mut labels = extra.to_vec();
        for (key, value) in [
            ("__name__", BINDING.metric),
            ("cluster", "east"),
            ("namespace", OWNER.namespace),
        ] {
            if !labels.iter().any(|&(name, _)| name == key) {
                labels.push((key, value));
            }
        }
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

fn native(fields: &mut Vec<u8>, ms: i64, start: Option<i64>, sum: f64) {
    let histogram = Histogram {
        schema: 0,
        zero_threshold: 0.0,
        sum,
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
    let mut body = Vec::new();
    histogram::encode_sample(ms, &histogram, &mut body);
    if let Some(start) = start {
        put_uvarint(&mut body, 17 << 3);
        put_uvarint(&mut body, start as u64);
    }
    message(fields, 3, &body);
}

#[test]
fn only_the_observation_time_selects_the_rebuilt_name_or_reused_socket() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(DIRECT);
    let mut floats = samples(&[(30, 10), (19, -11), (20, 10), (30, 0), (40, 31)]);
    let stale = f64::from_bits(histogram::STALE_NAN_BITS);
    let mut marker = vec![0x09];
    marker.extend(stale.to_le_bytes());
    marker.extend([0x10, 15, 0x18, 10]);
    message(&mut floats, 2, &marker);
    let mut hist = Vec::new();
    native(&mut hist, 30, Some(10), 0.0);
    native(&mut hist, 10, Some(-7), 0.0);
    native(&mut hist, 29, Some(19), 0.0);
    native(&mut hist, 39, None, 0.0);
    native(&mut hist, 31, Some(11), stale);

    let mut side_data = Vec::new();
    message(&mut side_data, 4, &[0x0a, 2, 1, 2, 0x18, 15]); // Exemplar
    message(&mut side_data, 5, &[0x08, 1, 0x18, 2]); // Metadata with a help ref
    let raw = request(&[
        (NAME, &floats),
        (UID, &side_data),
        (SOCKET, &[]),
        (SOCKET, &hist),
    ]);
    let rows = resolver.resolve_rw2_request(OWNER, &raw, LIMITS).unwrap();
    let gap = Err(Unresolved::HistoryGap);
    let stale = Err(Unresolved::StaleMarker);
    let rebuilt = Ok((Evidence::PodName, REBUILT));
    let reused = Ok((Evidence::DirectEndpoint, REUSED));
    let original = Ok((Evidence::DirectEndpoint, OLD));
    let expected = [
        (0, Source::Sample(0), 30, 10, rebuilt),
        (0, Source::Sample(1), 19, -11, Ok((Evidence::PodName, OLD))),
        (0, Source::Sample(2), 20, 10, gap),
        (0, Source::Sample(3), 30, 0, rebuilt),
        (0, Source::Sample(4), 40, 31, gap),
        (0, Source::Sample(5), 15, 10, stale),
        (3, Source::Histogram(0), 30, 10, reused),
        (3, Source::Histogram(1), 10, -7, original),
        (3, Source::Histogram(2), 29, 19, gap),
        (3, Source::Histogram(3), 39, 0, reused),
        (3, Source::Histogram(4), 31, 11, stale),
    ];
    assert_eq!(rows.len(), expected.len());
    for (row, (series_index, source, timestamp_ms, start_timestamp_ms, placement)) in
        rows.iter().zip(expected)
    {
        assert_eq!(
            *row,
            Observation {
                series_index,
                start_timestamp_ms,
                point: PointResolution {
                    source,
                    timestamp_ms,
                    placement,
                },
            }
        );
    }
}

#[test]
fn rw1_still_refuses_decoded_rw2_starts_even_when_unset() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(DIRECT);
    let mut hist = Vec::new();
    native(&mut hist, 12, Some(10), 0.0);
    let raw = request(&[(UID, &samples(&[(12, 0)])), (NAME, &hist)]);
    let mut starts = Vec::new();
    visit_series_and_metadata(
        &raw,
        &mut SeriesBuf::default(),
        |series| {
            assert_eq!(
                resolver.resolve_series(OWNER, series, BYTES),
                Err(EntityError::InvalidInput)
            );
            starts.extend_from_slice(&series.start_timestamps);
            Ok(())
        },
        None,
    )
    .unwrap();
    assert_eq!(starts, [0, 10]);
    let mut rw1 = Vec::new();
    append(&mut rw1, UID, &[12]);
    assert_eq!(
        resolver.resolve_rw2_request(OWNER, &rw1, LIMITS),
        Err(EntityError::InvalidInput)
    );
    assert_eq!(
        resolve(&resolver, UID, &[12]),
        [Ok((Evidence::PodUid, OLD))]
    );
}

#[test]
fn wire_claims_cannot_change_the_binding_or_revive_a_superseded_uid() {
    let fixture = Fixture::new();
    let fields = samples(&[(30, 12)]);
    let raw = request(&[
        (&[("pod", OLD.pod), ("uid", OLD.pod_uid)], &fields),
        (&[("pod_uid", "new"), ("uid", "old")], &fields),
        (&[("pod", OLD.pod), ("instance", OLD.instance)], &fields),
        (&[("pod", OLD.pod), ("k8s_pod_uid", "new")], &fields),
        (&[("pod", OLD.pod), ("cluster", "west")], &fields),
        (&[("uid", "new"), ("namespace", "other")], &fields),
        (&[("uid", "new"), ("__name__", "load_total")], &fields),
        (&[("uid", "new"), ("tenant", "29")], &fields),
    ]);
    let resolver = fixture.resolver(DIRECT);
    let rows = resolver.resolve_rw2_request(OWNER, &raw, LIMITS).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.point.placement).collect::<Vec<_>>(),
        [
            Err(Unresolved::PodUidConflict),
            Err(Unresolved::PodUidConflict),
            Err(Unresolved::EndpointConflict),
            Err(Unresolved::UnregisteredUid),
            Err(Unresolved::IssuerMismatch),
            Err(Unresolved::IssuerMismatch),
            Err(Unresolved::MetricMismatch),
            Ok((Evidence::PodUid, REBUILT)),
        ]
    );
    for caller in [
        EntityScope {
            scope: ScopeId(30),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "other",
            ..OWNER
        },
    ] {
        assert_eq!(
            resolver.resolve_rw2_request(caller, &raw, LIMITS),
            Err(EntityError::ScopeMismatch)
        );
        let denied = Limits {
            max_input_bytes: 0,
            ..LIMITS
        };
        assert_eq!(
            resolver.resolve_rw2_request(caller, &[0xff], denied),
            Err(EntityError::ScopeMismatch)
        );
    }
}

#[test]
fn replay_needs_a_witness_for_the_same_uid_and_path_at_the_original_time() {
    let fixture = Fixture::new();
    let pending = PodVersion {
        valid_until_ms: None,
        ..observation(OLD, 0, false)
    };
    let versions = PodHistory::build(OWNER, &[pending], BYTES).unwrap();
    // Even a live posting and matching alias cannot supply the missing witness.
    let early =
        PromEntityResolver::register(DIRECT, &versions, &fixture.history, &fixture.directory, CUT)
            .unwrap();
    let mut hist = Vec::new();
    native(&mut hist, 19, Some(9), 0.0);
    native(&mut hist, 20, Some(10), 0.0);
    let raw = request(&[(UID, &samples(&[(10, 9)])), (NAME, &hist)]);
    let before = early.resolve_rw2_request(OWNER, &raw, LIMITS).unwrap();
    assert_eq!(before.len(), 3);
    assert!(before
        .iter()
        .all(|r| r.point.placement == Err(Unresolved::HistoryGap)));
    let mut expected = before.clone();
    expected[0].point.placement = Ok((Evidence::PodUid, OLD));
    expected[1].point.placement = Ok((Evidence::PodName, OLD));
    assert_eq!(
        fixture
            .resolver(DIRECT)
            .resolve_rw2_request(OWNER, &raw, LIMITS)
            .unwrap(),
        expected
    );
    assert_eq!(
        early.resolve_rw2_request(OWNER, &raw, LIMITS).unwrap(),
        before
    );

    let conflicting = EntityHistory::build(
        OWNER,
        &[PodPlacement {
            node_uid: "elsewhere",
            ..OLD
        }],
        BYTES,
    )
    .unwrap();
    let mixed = PromEntityResolver::register(
        DIRECT,
        &fixture.versions,
        &conflicting,
        &fixture.directory,
        CUT,
    )
    .unwrap();
    let rows = mixed.resolve_rw2_request(OWNER, &raw, LIMITS).unwrap();
    assert_eq!(rows[1].point.placement, Err(Unresolved::HistoryConflict));
}

#[test]
fn invalid_tail_is_checked_before_resolving_a_valid_prefix() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(DIRECT);
    let fields = samples(&[(19, 10)]);
    let valid = request(&[(NAME, &fields)]);
    let rows = resolver.resolve_rw2_request(OWNER, &valid, LIMITS).unwrap();
    assert_eq!(rows[0].point.placement, Ok((Evidence::PodName, OLD)));
    let mut mixed = fields.clone();
    native(&mut mixed, 19, Some(10), 0.0);
    let mut requests = vec![request(&[(NAME, &fields), (SOCKET, &mixed)])];
    for tail in [
        &[0x0a, 2, 1, 127][..],                     // Bad label reference
        &[0x0a, 2, 1, 2, 0x2a, 2, 0x18, 127],       // Bad metadata reference
        &[0x0a, 2, 1, 2, 0x22, 4, 0x0a, 2, 1, 127], // Bad exemplar reference
        &[0x0a, 2, 1, 2, 0x12, 2, 0x1a, 0],         // Bad sample start wire type
    ] {
        let mut raw = valid.clone();
        message(&mut raw, 5, tail);
        requests.push(raw);
    }
    let mut duplicate = valid.clone();
    message(&mut duplicate, 4, b"load");
    requests.push(duplicate);
    for raw in requests {
        for max_bytes in [BYTES, 0] {
            // Even a zero output allowance cannot mask a malformed tail.
            let limits = Limits {
                max_bytes,
                ..LIMITS
            };
            assert_eq!(
                resolver.resolve_rw2_request(OWNER, &raw, limits),
                Err(EntityError::InvalidInput)
            );
        }
    }
}

#[test]
fn one_budget_covers_floats_histograms_and_candidate_probes_across_series() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(DIRECT);
    let mut hist = Vec::new();
    native(&mut hist, 30, Some(10), 0.0);
    let raw = request(&[(NAME, &samples(&[(19, 10)])), (SOCKET, &hist)]);
    let exact = Limits {
        max_input_bytes: raw.len(),
        max_points: 2,
        // Two UID reads, four reserved selections, then one ID per series.
        max_lookups: 8,
        ..LIMITS
    };
    let rows = resolver.resolve_rw2_request(OWNER, &raw, exact).unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r.point.placement.is_ok()));
    for limit in [
        Limits {
            max_input_bytes: raw.len() - 1,
            ..exact
        },
        Limits {
            max_points: 1,
            ..exact
        },
        Limits {
            max_lookups: 5,
            ..exact
        },
        Limits {
            max_lookups: 7,
            ..exact
        },
        Limits {
            max_bytes: 2 * size_of::<Observation<'_>>(),
            ..exact
        },
    ] {
        assert_eq!(
            resolver.resolve_rw2_request(OWNER, &raw, limit),
            Err(EntityError::Budget)
        );
    }
    // No lookup is needed for stale rows. The exact capacity must still
    // include both coordinates, both starts and both unresolved results.
    let mut stale = Vec::new();
    let marker = f64::from_bits(histogram::STALE_NAN_BITS);
    native(&mut stale, 10, None, marker);
    let raw = request(&[(UID, &stale), (NAME, &stale)]);
    let mut limits = Limits {
        max_bytes: 2 * size_of::<Observation<'_>>() - 1,
        ..LIMITS
    };
    assert_eq!(
        resolver.resolve_rw2_request(OWNER, &raw, limits),
        Err(EntityError::Budget)
    );
    limits.max_bytes += 1;
    let rows = resolver.resolve_rw2_request(OWNER, &raw, limits).unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .all(|r| r.point.placement == Err(Unresolved::StaleMarker)));
}

#[test]
fn caller_cannot_lift_input_series_expansion_or_point_caps() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(DIRECT);
    let limits = Limits {
        max_points: usize::MAX,
        max_bytes: 8 * BYTES,
        ..LIMITS
    };
    let empty = (NAME, &[][..]);
    for raw in [request(&[]), request(&[empty; 256])] {
        assert!(resolver
            .resolve_rw2_request(OWNER, &raw, limits)
            .unwrap()
            .is_empty());
    }
    let repeated = "x".repeat(60 << 10);
    let labels: Labels<'_> = &[("uid", "old"), ("extra", &repeated)];
    let fields = samples(&[(10, 0)]);
    let large = (labels, fields.as_slice());
    let left = fields.repeat(4096);
    let right = fields.repeat(4097);
    for raw in [
        vec![0; (256 << 10) + 1],
        request(&[empty; 257]),
        request(&[large; 5]),
        request(&[(UID, &left), (UID, &right)]),
    ] {
        assert_eq!(
            resolver.resolve_rw2_request(OWNER, &raw, limits),
            Err(EntityError::Budget)
        );
    }
}
