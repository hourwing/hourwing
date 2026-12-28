// SPDX-License-Identifier: Apache-2.0
//! Real Remote Write 1.0 frames, read-only resolution and replay after a late witness.

use hourwing_encoding::varint::{put_len_bytes, Reader};
use hourwing_remote::{
    encode_series, for_each_series, histogram, snappy_compress, snappy_decompress, Sample,
    SeriesBuf,
};
use hourwing_tablet_contract::entity_events::{
    PathVersions, PodAttributes, PodHistory, PodVersion,
};
use hourwing_tablet_contract::series::entity::{
    EntityError, EntityHistory, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::series::prom_entity::{
    Evidence, PointResolution, PromBinding, PromEntityResolver, Source, Unresolved,
};
use hourwing_tablet_contract::{
    CanonicalLabel, Epoch, Histogram, HistogramCounts, OriginSeq, ReadWatermark,
    ReplicaSeriesDirectory, ResetHint, ScopeId, SeriesDef, SeriesId, SlotId, SlotRange, TabletId,
    TabletSeq, TimeRange,
};
use proptest::prelude::*;
use std::mem::size_of;

#[path = "prom_entity/rw2.rs"]
mod rw2;

const BYTES: usize = 1 << 20;
const CUT: ReadWatermark = ReadWatermark::new(Epoch(1), TabletSeq(7));
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(29),
    cluster: Some("east"),
    namespace: "prod",
};
const BINDING: PromBinding<'static> = PromBinding {
    owner: OWNER,
    metric: "load",
    cluster_label: "cluster",
    namespace_label: "namespace",
    pod_uid_labels: &["pod_uid", "uid"],
    pod_name_label: Some("pod"),
    direct_endpoint_label: None,
};
const DIRECT: PromBinding<'static> = PromBinding {
    direct_endpoint_label: Some("instance"),
    ..BINDING
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "deploy-1",
    replica_set_uid: "rs-1",
    pod_uid: "old",
    node_uid: "node-a",
    pod: "checkout",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
// The name and IP go to *different* Pods after an unwitnessed gap.
const REBUILT: PodPlacement<'static> = PodPlacement {
    replica_set_uid: "rs-2",
    pod_uid: "new",
    node_uid: "node-b",
    instance: "192.0.2.9:8080",
    from_ms: 30,
    until_ms: Some(40),
    ..OLD
};
const REUSED: PodPlacement<'static> = PodPlacement {
    deployment_uid: "deploy-2",
    replica_set_uid: "rs-3",
    pod_uid: "worker",
    pod: "worker-0",
    instance: OLD.instance,
    ..REBUILT
};

fn observation(p: PodPlacement<'static>, snapshot: usize, right: bool) -> PodVersion<'static> {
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

struct Fixture {
    history: EntityHistory,
    versions: PodHistory,
    directory: ReplicaSeriesDirectory,
}

impl Fixture {
    fn new() -> Self {
        let rows = [
            observation(OLD, 0, false),
            observation(OLD, 1, true),
            observation(REBUILT, 2, false),
            observation(REUSED, 2, false),
            observation(REBUILT, 3, true),
            observation(REUSED, 3, true),
        ];
        let paths: Vec<_> = rows
            .iter()
            .copied()
            .filter_map(PodVersion::placement)
            .collect();
        let mut directory =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        for (i, (key, value)) in [
            ("pod", OLD.pod),
            ("pod", REUSED.pod),
            ("instance", OLD.instance),
            ("instance", REBUILT.instance),
        ]
        .into_iter()
        .enumerate()
        {
            let mut labels = vec![
                CanonicalLabel::new("__name__", BINDING.metric).unwrap(),
                CanonicalLabel::new("namespace", OWNER.namespace).unwrap(),
                CanonicalLabel::new("cluster", OWNER.cluster.unwrap()).unwrap(),
                CanonicalLabel::new(key, value).unwrap(),
            ];
            labels.sort_unstable();
            let id = SeriesId::encode(SlotId(1), (i + 1) as u64).unwrap();
            let origin = OriginSeq::new(Epoch(1), TabletSeq(7), i as u32);
            directory
                .apply_series_def(SeriesDef::new(OWNER.scope, id, labels, origin).unwrap())
                .unwrap();
        }
        Self {
            history: EntityHistory::build(OWNER, &paths, BYTES).unwrap(),
            versions: PodHistory::build(OWNER, &rows, BYTES).unwrap(),
            directory,
        }
    }

    fn resolver(&self, binding: PromBinding<'static>) -> PromEntityResolver<'_> {
        PromEntityResolver::register(binding, &self.versions, &self.history, &self.directory, CUT)
            .unwrap()
    }
}

fn append(raw: &mut Vec<u8>, labels: &[(&str, &str)], times: &[i64]) {
    let mut all = vec![
        ("__name__", "load"),
        ("cluster", "east"),
        ("namespace", "prod"),
    ];
    all.extend_from_slice(labels);
    let samples: Vec<_> = times
        .iter()
        .enumerate()
        .map(|(i, &timestamp)| Sample {
            timestamp,
            value: i as f64,
        })
        .collect();
    encode_series(raw, &all, &samples);
}

fn replay<'a>(
    resolver: &PromEntityResolver<'a>,
    caller: EntityScope<'_>,
    raw: &[u8],
    bytes: usize,
) -> Result<Vec<Vec<PointResolution<'a>>>, EntityError> {
    let mut decoded = Vec::new();
    snappy_decompress(&snappy_compress(raw), BYTES, &mut decoded).unwrap();
    let mut series = Vec::new();
    for_each_series(&decoded, &mut SeriesBuf::default(), |buf| {
        let before = buf.labels.clone();
        let values: Vec<_> = buf
            .samples
            .iter()
            .map(|s| (s.timestamp, s.value.to_bits()))
            .collect();
        series.push(resolver.resolve_series(caller, buf, bytes));
        assert_eq!(buf.labels, before);
        assert!(buf
            .samples
            .iter()
            .map(|s| (s.timestamp, s.value.to_bits()))
            .eq(values));
        Ok(())
    })
    .unwrap();
    assert_eq!(decoded, raw);
    series.into_iter().collect()
}

fn resolve<'a>(
    resolver: &PromEntityResolver<'a>,
    labels: &[(&str, &str)],
    times: &[i64],
) -> Vec<Result<(Evidence, PodPlacement<'a>), Unresolved>> {
    let mut body = Vec::new();
    append(&mut body, labels, times);
    replay(resolver, OWNER, &body, BYTES)
        .unwrap()
        .remove(0)
        .into_iter()
        .map(|p| p.placement)
        .collect()
}

#[test]
fn names_and_sockets_diverge_after_recreation_without_filling_the_gap() {
    let fixture = Fixture::new();
    let mut request = Vec::new();
    let times = [39, 9, 10, 19, 20, 21, 29, 30, 40, 41, 10];
    append(&mut request, &[("pod", OLD.pod), ("job", "stable")], &times);
    append(&mut request, &[("instance", OLD.instance)], &times);
    append(&mut request, &[("pod_uid", OLD.pod_uid)], &times);
    let rows = replay(&fixture.resolver(DIRECT), OWNER, &request, BYTES).unwrap();
    assert_eq!(rows.len(), 3);
    for (series, evidence, later) in [
        (&rows[0], Evidence::PodName, Some(REBUILT)),
        (&rows[1], Evidence::DirectEndpoint, Some(REUSED)),
        (&rows[2], Evidence::PodUid, None),
    ] {
        assert_eq!(series.len(), times.len());
        for (i, &ms) in times.iter().enumerate() {
            let path = match ms {
                10..=19 => Some(OLD),
                30..=39 => later,
                _ => None,
            };
            assert_eq!(
                series[i],
                PointResolution {
                    source: Source::Sample(i),
                    timestamp_ms: ms,
                    placement: path.map(|p| (evidence, p)).ok_or(Unresolved::HistoryGap),
                }
            );
        }
    }
}

#[test]
fn all_registered_claims_must_agree_even_when_a_weaker_key_is_live() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(DIRECT);
    let labels = [
        ("pod_uid", "old"),
        ("uid", "old"),
        ("pod", OLD.pod),
        ("instance", OLD.instance),
    ];
    assert_eq!(
        resolve(&resolver, &labels, &[35, 15, 25]),
        [
            Err(Unresolved::PodUidConflict),
            Ok((Evidence::PodUid, OLD)),
            Err(Unresolved::HistoryGap),
        ]
    );
    assert_eq!(
        resolve(
            &resolver,
            &[("uid", "absent"), ("instance", OLD.instance)],
            &[35]
        ),
        [Err(Unresolved::PodUidConflict)]
    );
    assert_eq!(
        resolve(
            &resolver,
            &[("uid", "old"), ("pod_uid", "new"), ("pod", OLD.pod)],
            &[15, 35]
        ),
        [Err(Unresolved::PodUidConflict); 2]
    );
    assert_eq!(
        resolve(
            &resolver,
            &[("pod", OLD.pod), ("instance", OLD.instance)],
            &[15, 35]
        ),
        [
            Ok((Evidence::PodName, OLD)),
            Err(Unresolved::EndpointConflict)
        ]
    );
    assert_eq!(
        resolve(&resolver, &[("uid", "worker"), ("pod", OLD.pod)], &[35]),
        [Err(Unresolved::PodNameConflict)]
    );
    assert_eq!(
        resolve(
            &resolver,
            &[("uid", "new"), ("instance", OLD.instance)],
            &[35]
        ),
        [Err(Unresolved::EndpointConflict)]
    );
    assert_eq!(
        resolve(
            &resolver,
            &[("pod", "missing"), ("instance", OLD.instance)],
            &[15]
        ),
        [Err(Unresolved::PodNameConflict)]
    );
}

#[test]
fn only_registered_labels_can_authorize_a_match() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(BINDING);
    assert_eq!(
        resolve(
            &resolver,
            &[("instance", OLD.instance), ("tenant", "29")],
            &[12]
        ),
        [Err(Unresolved::NoTrustedIdentity)]
    );
    assert_eq!(
        resolve(
            &resolver,
            &[("instance", "exporter:9090"), ("pod", OLD.pod)],
            &[12]
        ),
        [Ok((Evidence::PodName, OLD))]
    );
    let custom = fixture.resolver(PromBinding {
        pod_uid_labels: &["trusted_uid"],
        pod_name_label: Some("exported_pod"),
        direct_endpoint_label: Some("target_socket"),
        ..BINDING
    });
    assert_eq!(
        resolve(&custom, &[("exported_pod", OLD.pod)], &[12]),
        [Ok((Evidence::PodName, OLD))]
    );
    assert_eq!(
        resolve(&custom, &[("target_socket", OLD.instance)], &[35]),
        [Ok((Evidence::DirectEndpoint, REUSED))]
    );
    assert_eq!(
        resolve(
            &custom,
            &[("pod_uid", "other"), ("exported_pod", OLD.pod)],
            &[15]
        ),
        [Err(Unresolved::UnregisteredUid)]
    );
    assert_eq!(
        resolve(&custom, &[("target_socket", "exporter:9090")], &[15]),
        [Err(Unresolved::InvalidLabel)]
    );
    assert_eq!(
        resolve(&custom, &[("target_socket", "192.0.2.8:9090")], &[15]),
        [Err(Unresolved::HistoryGap)]
    );
    assert_eq!(
        resolve(
            &custom,
            &[("trusted_uid", ""), ("exported_pod", OLD.pod)],
            &[15]
        ),
        [Err(Unresolved::InvalidLabel)]
    );
    assert_eq!(
        resolve(
            &custom,
            &[("trusted_uid", "old"), ("trusted_uid", "old")],
            &[15]
        ),
        [Err(Unresolved::DuplicateLabel)]
    );
}

#[test]
fn metric_issuer_and_route_are_independent_of_the_wire() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(BINDING);
    let mut raw = Vec::new();
    for (metric, cluster, namespace) in [
        ("load", "east", "other"),
        ("load", "west", "prod"),
        ("load_total", "east", "prod"),
    ] {
        encode_series(
            &mut raw,
            &[
                ("__name__", metric),
                ("cluster", cluster),
                ("namespace", namespace),
                ("pod_uid", "old"),
            ],
            &[Sample {
                timestamp: 12,
                value: 1.0,
            }],
        );
    }
    encode_series(
        &mut raw,
        &[
            ("__name__", "load"),
            ("namespace", "prod"),
            ("pod_uid", "old"),
        ],
        &[Sample {
            timestamp: 12,
            value: 1.0,
        }],
    );
    let rows = replay(&resolver, OWNER, &raw, BYTES).unwrap();
    assert_eq!(
        rows.iter().map(|r| r[0].placement).collect::<Vec<_>>(),
        [
            Err(Unresolved::IssuerMismatch),
            Err(Unresolved::IssuerMismatch),
            Err(Unresolved::MetricMismatch),
            Err(Unresolved::MissingIssuer),
        ]
    );

    let mut valid = Vec::new();
    append(&mut valid, &[("pod_uid", "old"), ("tenant", "29")], &[15]);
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
            replay(&resolver, caller, &valid, BYTES),
            Err(EntityError::ScopeMismatch)
        );
    }
}

#[test]
fn issuer_mapping_is_exact_and_bad_wire_values_cannot_hide_a_uid() {
    let fixture = Fixture::new();
    let resolver = fixture.resolver(PromBinding {
        cluster_label: "source_cluster",
        namespace_label: "source_namespace",
        ..DIRECT
    });
    let sample = [Sample {
        timestamp: 12,
        value: 1.0,
    }];
    let mut raw = Vec::new();
    let mut labels: Vec<(&[u8], &[u8])> = vec![
        (b"__name__", b"load"),
        (b"source_cluster", b"east"),
        (b"source_namespace", b"prod"),
        (b"pod", b"checkout"),
    ];
    encode_series(&mut raw, &labels, &sample);
    labels.push((b"pod_uid", &[0xff]));
    encode_series(&mut raw, &labels, &sample);
    append(&mut raw, &[("pod", OLD.pod)], &[12]);
    let rows = replay(&resolver, OWNER, &raw, BYTES).unwrap();
    assert_eq!(rows[0][0].placement, Ok((Evidence::PodName, OLD)));
    assert_eq!(rows[1][0].placement, Err(Unresolved::InvalidLabel));
    assert_eq!(rows[2][0].placement, Err(Unresolved::MissingIssuer));
}

#[test]
fn unpaired_observations_never_extend_a_placement_and_late_replay_is_local() {
    let fixture = Fixture::new();
    let pending = PodVersion {
        valid_until_ms: None,
        ..observation(OLD, 0, false)
    };
    let versions = PodHistory::build(OWNER, &[pending], BYTES).unwrap();
    let history = EntityHistory::build(OWNER, &[], BYTES).unwrap();
    let early =
        PromEntityResolver::register(DIRECT, &versions, &history, &fixture.directory, CUT).unwrap();
    let mut request = Vec::new();
    append(&mut request, &[("uid", "old")], &[21, 19, 10, 20]);
    append(&mut request, &[("pod", OLD.pod)], &[21, 19, 10, 20]);
    let before = replay(&early, OWNER, &request, BYTES).unwrap();
    assert!(before
        .iter()
        .flatten()
        .all(|p| p.placement == Err(Unresolved::HistoryGap)));
    let after = replay(&fixture.resolver(DIRECT), OWNER, &request, BYTES).unwrap();
    for (series, evidence) in [
        (&after[0], Evidence::PodUid),
        (&after[1], Evidence::PodName),
    ] {
        assert_eq!(
            series.iter().map(|r| r.placement).collect::<Vec<_>>(),
            [
                Err(Unresolved::HistoryGap),
                Ok((evidence, OLD)),
                Ok((evidence, OLD)),
                Err(Unresolved::HistoryGap)
            ]
        );
    }
    assert_eq!(replay(&early, OWNER, &request, BYTES).unwrap(), before);

    // A directory hit alone cannot supply the missing UID witness.
    let mixed =
        PromEntityResolver::register(DIRECT, &versions, &fixture.history, &fixture.directory, CUT)
            .unwrap();
    assert_eq!(
        resolve(&mixed, &[("instance", OLD.instance)], &[12]),
        [Err(Unresolved::HistoryGap)]
    );
}

#[test]
fn overlapping_keys_and_inconsistent_captures_do_not_pick_a_winner() {
    for overlap in [
        PodPlacement {
            pod_uid: OLD.pod_uid,
            pod: "other",
            instance: REBUILT.instance,
            ..OLD
        },
        PodPlacement {
            pod_uid: "other",
            instance: REBUILT.instance,
            ..OLD
        },
        PodPlacement {
            pod_uid: "other",
            pod: "other",
            ..OLD
        },
    ] {
        assert!(matches!(
            EntityHistory::build(OWNER, &[OLD, overlap], BYTES),
            Err(EntityError::AmbiguousHistory)
        ));
    }
    let fixture = Fixture::new();
    let different = EntityHistory::build(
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
        &different,
        &fixture.directory,
        CUT,
    )
    .unwrap();
    assert_eq!(
        resolve(&mixed, &[("pod", OLD.pod)], &[15]),
        [Err(Unresolved::HistoryConflict)]
    );
}

#[test]
fn invalid_registrations_and_short_budgets_fail_closed() {
    let fixture = Fixture::new();
    for binding in [
        PromBinding {
            owner: EntityScope {
                scope: ScopeId::DEFAULT,
                ..OWNER
            },
            ..DIRECT
        },
        PromBinding {
            owner: EntityScope {
                cluster: None,
                ..OWNER
            },
            ..DIRECT
        },
        PromBinding {
            owner: EntityScope {
                namespace: "",
                ..OWNER
            },
            ..DIRECT
        },
        PromBinding {
            metric: "",
            ..DIRECT
        },
        PromBinding {
            pod_uid_labels: &["uid", "uid"],
            ..DIRECT
        },
        PromBinding {
            pod_name_label: Some("__name__"),
            ..DIRECT
        },
        PromBinding {
            pod_name_label: Some("namespace"),
            ..DIRECT
        },
        PromBinding {
            direct_endpoint_label: Some("pod_uid"),
            ..DIRECT
        },
        PromBinding {
            pod_uid_labels: &[],
            pod_name_label: None,
            ..BINDING
        },
    ] {
        assert!(matches!(
            PromEntityResolver::register(
                binding,
                &fixture.versions,
                &fixture.history,
                &fixture.directory,
                CUT
            ),
            Err(EntityError::InvalidInput)
        ));
    }
    let resolver = fixture.resolver(DIRECT);
    let mut raw = Vec::new();
    append(&mut raw, &[("pod", OLD.pod)], &[10, 30]);
    let rows = 2 * size_of::<PointResolution<'_>>();
    for bytes in [0, rows - 1, rows, rows + 3] {
        assert_eq!(
            replay(&resolver, OWNER, &raw, bytes),
            Err(EntityError::Budget)
        );
    }
    let early_cut = PromEntityResolver::register(
        DIRECT,
        &fixture.versions,
        &fixture.history,
        &fixture.directory,
        ReadWatermark::new(Epoch(1), TabletSeq(6)),
    )
    .unwrap();
    assert_eq!(
        resolve(&early_cut, &[("pod", OLD.pod)], &[12]),
        [Err(Unresolved::HistoryGap)]
    );
    assert_eq!(
        resolve(&early_cut, &[("pod_uid", OLD.pod_uid)], &[12]),
        [Ok((Evidence::PodUid, OLD))]
    );

    raw.clear();
    append(&mut raw, &[("uid", "old")], &[10; 8193]);
    assert_eq!(
        replay(&resolver, OWNER, &raw, 8 * BYTES),
        Err(EntityError::Budget)
    );
    raw.clear();
    append(
        &mut raw,
        &[("uid", "old"), ("extra", &"x".repeat(65_536))],
        &[10],
    );
    assert_eq!(
        replay(&resolver, OWNER, &raw, BYTES),
        Err(EntityError::Budget)
    );
}

#[test]
fn stale_markers_and_native_histograms_keep_their_own_coordinates() {
    let fixture = Fixture::new();
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[
            ("__name__", "load"),
            ("cluster", "east"),
            ("namespace", "prod"),
            ("pod", OLD.pod),
        ],
        &[Sample {
            timestamp: 10,
            value: f64::from_bits(histogram::STALE_NAN_BITS),
        }],
    );
    let mut series = Reader::new(&raw[1..]).len_bytes().unwrap().to_vec();
    let mut h = Histogram {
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
    for ms in [30, 15] {
        let mut sample = Vec::new();
        histogram::encode_sample(ms, &h, &mut sample);
        series.push(0x22); // TimeSeries.histograms
        put_len_bytes(&mut series, &sample);
        h.sum = f64::from_bits(histogram::STALE_NAN_BITS);
    }
    raw.truncate(1);
    put_len_bytes(&mut raw, &series);
    let rows = replay(&fixture.resolver(DIRECT), OWNER, &raw, BYTES).unwrap();
    assert_eq!(
        rows[0],
        [
            PointResolution {
                source: Source::Sample(0),
                timestamp_ms: 10,
                placement: Err(Unresolved::StaleMarker)
            },
            PointResolution {
                source: Source::Histogram(0),
                timestamp_ms: 30,
                placement: Ok((Evidence::PodName, REBUILT))
            },
            PointResolution {
                source: Source::Histogram(1),
                timestamp_ms: 15,
                placement: Err(Unresolved::StaleMarker)
            },
        ]
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn arbitrary_order_and_duplicate_times_obey_only_the_witnessed_intervals(
        times in prop::collection::vec(-5i64..52, 0..64),
        use_name in any::<bool>(),
    ) {
        let fixture = Fixture::new();
        let (key, later, evidence) = if use_name {
            (("pod", OLD.pod), REBUILT, Evidence::PodName)
        } else {
            (("instance", OLD.instance), REUSED, Evidence::DirectEndpoint)
        };
        let rows = resolve(&fixture.resolver(DIRECT), &[key], &times);
        prop_assert_eq!(rows.len(), times.len());
        for (row, ts) in rows.into_iter().zip(times) {
            let expected = match ts {
                10..=19 => Ok((evidence, OLD)),
                30..=39 => Ok((evidence, later)),
                _ => Err(Unresolved::HistoryGap),
            };
            prop_assert_eq!(row, expected);
        }
    }
}
