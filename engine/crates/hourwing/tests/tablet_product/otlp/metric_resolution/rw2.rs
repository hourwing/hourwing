// SPDX-License-Identifier: Apache-2.0
//! M3 Remote Write 2.0 write receipt, `start_timestamp` readback, and cross-generation Pod
//! attribution across full on-disk restart (item 204; `HOURWING-PLAN.md` §2.1 and §6
//! 2026-12-26 exception).
//!
//! Scope and boundaries:
//! - Uses one real three-process RF=2 cluster (`start_nodes`) and one full same-disk restart.
//! - Keeps server-side write confirmation and persisted readback strictly separate from
//!   client-side offline entity attribution:
//!   1. Write confirmation requires `HTTP 204` on `/api/v1/write` with
//!      `application/x-protobuf;proto=io.prometheus.write.v2.Request` and exact
//!      `X-Prometheus-Remote-Write-Samples-Written`, `Histograms-Written`, and
//!      `Exemplars-Written` response headers. Rejected (HTTP 400/415), quorum-unavailable
//!      (HTTP 503/504 or timeout), and stopped-node writes are never added to the ledger.
//!   2. Raw unaggregated `/api/v1/export` verifies every persisted millisecond sample time and
//!      float value against the original RW2 request, while per-sample
//!      `start_timestamp(<exact selector>)` queries verify persisted start timestamps in seconds
//!      alongside the `X-Prometheus-Use-Start-Timestamps: false` toggle control and offset
//!      `timestamp(<exact selector>)` checks (evaluation time is never treated as raw sample
//!      time).
//!   3. Client-side offline attribution calls `PromEntityResolver::resolve_rw2_request` on the
//!      exact decompressed RW2 protobuf bytes sent in the confirmed write, using a client-side
//!      `ReplicaSeriesDirectory` projected exclusively from canonical labels returned by real
//!      `/api/v1/export` (with synthetic client-local `SeriesId`, `TabletId`, and
//!      `ReadWatermark`, never server values) and one client-supplied authorized `PodVersion`
//!      history.
//! - Read-only offline attribution applies ONLY to each sample's observation instant
//!   (`timestamp_ms`). `start_timestamp_ms` is decoded verbatim and never serves as identity
//!   evidence: a start timestamp during an old Pod's interval cannot pull a new Pod's observation
//!   back to the old Pod, nor can unwitnessed gaps, stale old UIDs, or unconfirmed writes
//!   backfill attribution.
//! - Local single-host offline analysis only: proves neither accumulation-interval ownership,
//!   server-side entity association (native entity endpoints probed as `404`), performance, nor
//!   the formal `EC-G1` gate.

use super::*;
use hourwing_remote::{v2::visit_series_and_metadata, SeriesBuf};
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::EntityHistory;
use hourwing_tablet_contract::series::prom_entity::rw2::{Limits as Rw2Limits, Observation};
use hourwing_tablet_contract::series::prom_entity::{PointResolution, PromEntityResolver};

#[path = "rw2/paired.rs"]
mod paired;

const RW2_METRIC: &str = "m3_rw2_checkout_requests_total";
const RW2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";

const RW2_LIMITS: Rw2Limits = Rw2Limits {
    max_input_bytes: 256 << 10,
    max_points: 8192,
    max_lookups: 65_536,
    max_bytes: ENTITY_BUDGET,
};

// Confirmed RW2 start timestamps and observation timestamps relative to TIME_MS.
// Witnessed placement intervals from parent:
//   OLD Pod A: [TIME_MS + 10_000, TIME_MS + 20_000)
//   GAP:       [TIME_MS + 20_000, TIME_MS + 30_000)
//   NEW Pod B: [TIME_MS + 30_000, TIME_MS + 40_000)
const T_OLD_START_TS: i64 = TIME_MS + 10_250;
const T_NEW_START_TS: i64 = TIME_MS + 30_750;

const T_OLD_OBS: i64 = TIME_MS + 12_345;
const T_GAP_OBS: i64 = TIME_MS + 25_123;
const T_NEW_CROSS_GEN_OBS: i64 = TIME_MS + 32_345;
const T_STALE_OLD_UID_IN_NEW_OBS: i64 = TIME_MS + 35_432;
const T_NEW_UNSET_START_OBS: i64 = TIME_MS + 36_500;
const T_NEW_OWN_START_OBS: i64 = TIME_MS + 37_890;

// Strictly smaller than every inter-sample spacing (>= 4_155 ms) so querying at `ts + offset`
// selects the same sample while keeping evaluation time distinct from the raw sample timestamp.
const EVAL_OFFSET_MS: i64 = 250;

// Negative / unconfirmed and cross-tenant decoy sentinels.
const T_UNCONFIRMED_START_TS: i64 = TIME_MS + 11_500;
const T_UNCONFIRMED_RW2_BAD: i64 = TIME_MS + 14_300;
const T_UNCONFIRMED_RW2_ENC: i64 = TIME_MS + 14_400;
const T_UNCONFIRMED_RW2_UNAVAIL: i64 = TIME_MS + 14_500;
const T_UNCONFIRMED_RW2_DOWN: i64 = TIME_MS + 14_700;
const T_TENANT_B_START_TS: i64 = TIME_MS + 11_750;

const VAL_UNCONFIRMED_RW2_BAD: f64 = 7_701.0;
const VAL_UNCONFIRMED_RW2_ENC: f64 = 7_702.0;
const VAL_UNCONFIRMED_RW2_UNAVAIL: f64 = 7_703.0;
const VAL_UNCONFIRMED_RW2_DOWN: f64 = 7_704.0;
const VAL_TENANT_B_RW2: f64 = 9_301.0;

#[derive(Clone, Copy)]
struct Rw2SampleSpec {
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    value: f64,
}

#[derive(Clone, Copy)]
struct Rw2SeriesSpec {
    labels: &'static [(&'static str, &'static str)],
    samples: &'static [Rw2SampleSpec],
}

struct Rw2HttpReply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OwnedRw2Row {
    series_index: usize,
    source: Source,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    placement: Result<(Evidence, String, String, String), prom::Unresolved>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Rw2AttributionSnapshot {
    direct_endpoint: Vec<OwnedRw2Row>,
    explicit_uid_only: Vec<OwnedRw2Row>,
}

fn rw2_series_specs() -> [Rw2SeriesSpec; 3] {
    [
        // Series 0: reused direct endpoint only (no pod_uid). Carries observations in OLD,
        // unwitnessed GAP, and NEW intervals—including a NEW-interval observation whose
        // start_timestamp lies inside the OLD Pod's interval and a NEW-interval observation
        // with an unset (0) start_timestamp.
        Rw2SeriesSpec {
            labels: &[
                ("__name__", RW2_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("stream", "reused_endpoint_only"),
            ],
            samples: &[
                Rw2SampleSpec {
                    timestamp_ms: T_OLD_OBS,
                    start_timestamp_ms: T_OLD_START_TS,
                    value: 11.0,
                },
                Rw2SampleSpec {
                    timestamp_ms: T_GAP_OBS,
                    start_timestamp_ms: T_OLD_START_TS,
                    value: 12.0,
                },
                Rw2SampleSpec {
                    timestamp_ms: T_NEW_CROSS_GEN_OBS,
                    start_timestamp_ms: T_OLD_START_TS,
                    value: 13.0,
                },
                Rw2SampleSpec {
                    timestamp_ms: T_NEW_UNSET_START_OBS,
                    start_timestamp_ms: 0,
                    value: 14.0,
                },
            ],
        },
        // Series 1: explicit OLD pod_uid on the reused endpoint across OLD, unwitnessed GAP,
        // and stale OLD UID during NEW Pod's interval (all carrying OLD start_timestamp).
        Rw2SeriesSpec {
            labels: &[
                ("__name__", RW2_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_OLD),
                ("stream", "explicit_old_uid"),
            ],
            samples: &[
                Rw2SampleSpec {
                    timestamp_ms: T_OLD_OBS,
                    start_timestamp_ms: T_OLD_START_TS,
                    value: 21.0,
                },
                Rw2SampleSpec {
                    timestamp_ms: T_GAP_OBS,
                    start_timestamp_ms: T_OLD_START_TS,
                    value: 22.0,
                },
                Rw2SampleSpec {
                    timestamp_ms: T_STALE_OLD_UID_IN_NEW_OBS,
                    start_timestamp_ms: T_OLD_START_TS,
                    value: 23.0,
                },
            ],
        },
        // Series 2: explicit NEW pod_uid on the reused endpoint with first an OLD-interval
        // start_timestamp and then a NEW-interval start_timestamp on the same series.
        Rw2SeriesSpec {
            labels: &[
                ("__name__", RW2_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_NEW),
                ("stream", "explicit_new_uid"),
            ],
            samples: &[
                Rw2SampleSpec {
                    timestamp_ms: T_NEW_CROSS_GEN_OBS,
                    start_timestamp_ms: T_OLD_START_TS,
                    value: 31.0,
                },
                Rw2SampleSpec {
                    timestamp_ms: T_NEW_OWN_START_OBS,
                    start_timestamp_ms: T_NEW_START_TS,
                    value: 32.0,
                },
            ],
        },
    ]
}

fn encode_rw2_scalar_request(series: &[Rw2SeriesSpec], allow_invalid_labels: bool) -> Vec<u8> {
    let mut symbols: Vec<&'static str> = vec![""];
    let mut intern = |text: &'static str| -> u64 {
        if let Some(idx) = symbols.iter().position(|&existing| existing == text) {
            return idx as u64;
        }
        let idx = symbols.len();
        symbols.push(text);
        idx as u64
    };

    let mut series_payloads = Vec::with_capacity(series.len());
    for spec in series {
        if !allow_invalid_labels {
            assert!(
                spec.labels.iter().any(|&(k, _)| k == "__name__"),
                "RW2 series missing __name__"
            );
            for pair in spec.labels.windows(2) {
                assert!(
                    pair[0].0 < pair[1].0,
                    "RW2 labels must be unique and strictly sorted: {:?} >= {:?}",
                    pair[0].0,
                    pair[1].0
                );
            }
        }
        let mut label_refs = Vec::new();
        for &(name, value) in spec.labels {
            varint(&mut label_refs, intern(name));
            varint(&mut label_refs, intern(value));
        }

        let mut ts_buf = Vec::new();
        field(&mut ts_buf, 1, &label_refs);
        for sample in spec.samples {
            let mut sample_buf = Vec::with_capacity(28);
            sample_buf.push(0x09); // Sample.value (field 1, fixed64)
            sample_buf.extend_from_slice(&sample.value.to_le_bytes());
            sample_buf.push(0x10); // Sample.timestamp (field 2, int64)
            varint(&mut sample_buf, sample.timestamp_ms as u64);
            if sample.start_timestamp_ms != 0 {
                sample_buf.push(0x18); // Sample.start_timestamp (field 3, int64)
                varint(&mut sample_buf, sample.start_timestamp_ms as u64);
            }
            field(&mut ts_buf, 2, &sample_buf);
        }
        series_payloads.push(ts_buf);
    }

    let mut raw = Vec::new();
    for symbol in symbols {
        field(&mut raw, 4, symbol.as_bytes());
    }
    for payload in &series_payloads {
        field(&mut raw, 5, payload);
    }
    raw
}

fn build_confirmed_rw2_payload() -> (Vec<u8>, SeriesLedger, usize) {
    let specs = rw2_series_specs();
    let raw = encode_rw2_scalar_request(&specs, false);

    // Self-check the uncompressed RW2 request against the crate's real RW2 decoder before sending.
    let mut decoded_series = 0usize;
    let mut decoded_samples = 0usize;
    let mut scratch = SeriesBuf::default();
    visit_series_and_metadata(
        &raw,
        &mut scratch,
        |series| {
            let spec = &specs[decoded_series];
            let decoded_labels: Vec<(&str, &str)> = series
                .labels
                .iter()
                .map(|l| {
                    (
                        std::str::from_utf8(l.name).unwrap(),
                        std::str::from_utf8(l.value).unwrap(),
                    )
                })
                .collect();
            assert_eq!(decoded_labels.as_slice(), spec.labels);
            assert!(series.histograms.is_empty());
            assert!(series.exemplars.is_empty());
            assert_eq!(series.samples.len(), spec.samples.len());
            assert_eq!(series.start_timestamps.len(), spec.samples.len());
            for ((sample, &start_ts), expected) in series
                .samples
                .iter()
                .zip(&series.start_timestamps)
                .zip(spec.samples)
            {
                assert_eq!(sample.timestamp, expected.timestamp_ms);
                assert_eq!(sample.value.to_bits(), expected.value.to_bits());
                assert_eq!(start_ts, expected.start_timestamp_ms);
            }
            decoded_samples += series.samples.len();
            decoded_series += 1;
            Ok(())
        },
        None,
    )
    .expect("confirmed RW2 payload must decode cleanly");
    assert_eq!(decoded_series, specs.len());

    let mut expected = SeriesLedger::new();
    for spec in &specs {
        let points = expected.entry(label_map(spec.labels)).or_default();
        for sample in spec.samples {
            assert!(
                points
                    .insert(
                        sample.timestamp_ms,
                        ExportValue::Float(sample.value.to_bits()),
                    )
                    .is_none(),
                "duplicate RW2 timestamp {}",
                sample.timestamp_ms
            );
        }
    }
    (raw, expected, decoded_samples)
}

fn post_rw2_http(
    node: &Node,
    path: &str,
    content_encoding: &str,
    body: &[u8],
) -> std::io::Result<Rw2HttpReply> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: {content_encoding}\r\nContent-Type: {RW2_CONTENT_TYPE}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;

    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    let sep = loop {
        if let Some(pos) = out.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("incomplete HTTP headers ({} bytes)", out.len()),
                ));
            }
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    };

    let head = std::str::from_utf8(&out[..sep]).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "non-UTF-8 HTTP headers")
    })?;
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("malformed status line: {head:?}"),
            )
        })?;

    let mut headers = BTreeMap::new();
    let mut content_length: Option<usize> = None;
    for line in head.lines().skip(1) {
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim().to_ascii_lowercase();
        let value = val.trim().to_owned();
        if key == "content-length" {
            content_length = Some(value.parse::<usize>().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid Content-Length {value:?}"),
                )
            })?);
        }
        headers.insert(key, value);
    }

    let body_start = sep + 4;
    if status == 204 || status == 304 || content_length == Some(0) {
        return Ok(Rw2HttpReply {
            status,
            headers,
            body: Vec::new(),
        });
    }
    if let Some(expected_len) = content_length {
        let target_len = body_start.checked_add(expected_len).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "Content-Length overflow")
        })?;
        while out.len() < target_len {
            match stream.read(&mut chunk) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "truncated HTTP body (status={status}, received={}, expected={expected_len})",
                            out.len() - body_start
                        ),
                    ));
                }
                Ok(n) => out.extend_from_slice(&chunk[..n]),
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        return Ok(Rw2HttpReply {
            status,
            headers,
            body: out[body_start..target_len].to_vec(),
        });
    }

    loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Ok(Rw2HttpReply {
                    status,
                    headers,
                    body: out[body_start..].to_vec(),
                });
            }
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

fn assert_rw2_written_headers(
    label: &str,
    headers: &BTreeMap<String, String>,
    samples: usize,
    histograms: usize,
    exemplars: usize,
) {
    let parse_header = |name: &str| -> usize {
        headers
            .get(name)
            .unwrap_or_else(|| panic!("{label}: missing RW2 receipt header {name}: {headers:?}"))
            .parse::<usize>()
            .unwrap_or_else(|e| panic!("{label}: invalid {name} value: {e}"))
    };
    assert_eq!(
        parse_header("x-prometheus-remote-write-samples-written"),
        samples,
        "{label}: Samples-Written mismatch"
    );
    assert_eq!(
        parse_header("x-prometheus-remote-write-histograms-written"),
        histograms,
        "{label}: Histograms-Written mismatch"
    );
    assert_eq!(
        parse_header("x-prometheus-remote-write-exemplars-written"),
        exemplars,
        "{label}: Exemplars-Written mismatch"
    );
}

fn confirm_rw2_write(node: &Node, route: &str, raw_proto: &[u8], expected_samples: usize) {
    let compressed = snappy_compress(raw_proto);
    let path = format!("{route}/api/v1/write");
    let label = format!("confirm RW2 write {path} via node {}", node.id);
    let reply = eventually(&label, || {
        match post_rw2_http(node, &path, "snappy", &compressed) {
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
            Ok(reply) if reply.status == 503 => None,
            Ok(reply) => Some(reply),
            Err(err) => panic!("{label}: transport error: {err}"),
        }
    });
    assert_eq!(
        reply.status,
        204,
        "{label}: expected HTTP 204, got {}: {}",
        reply.status,
        String::from_utf8_lossy(&reply.body)
    );
    assert_rw2_written_headers(&label, &reply.headers, expected_samples, 0, 0);
}

fn send_rejected_rw2_writes(node: &Node, route: &str) -> Vec<u8> {
    let path = format!("{route}/api/v1/write");

    // 1. HTTP 400: a valid sentinel series followed by a duplicate-label series must be rejected
    //    atomically with 0/0/0 written receipt headers and zero persisted samples.
    let bad_rw2_raw = encode_rw2_scalar_request(
        &[
            Rw2SeriesSpec {
                labels: &[
                    ("__name__", RW2_METRIC),
                    ("cluster", CLUSTER),
                    ("instance", IP_REUSED_ENDPOINT),
                    ("namespace", NAMESPACE),
                    ("pod_uid", POD_UID_OLD),
                    ("stream", "explicit_old_uid"),
                ],
                samples: &[Rw2SampleSpec {
                    timestamp_ms: T_UNCONFIRMED_RW2_BAD,
                    start_timestamp_ms: T_UNCONFIRMED_START_TS,
                    value: VAL_UNCONFIRMED_RW2_BAD,
                }],
            },
            Rw2SeriesSpec {
                labels: &[
                    ("__name__", RW2_METRIC),
                    ("cluster", CLUSTER),
                    ("instance", IP_REUSED_ENDPOINT),
                    ("namespace", NAMESPACE),
                    ("pod_uid", POD_UID_OLD),
                    ("pod_uid", POD_UID_OLD),
                    ("stream", "unconfirmed_only"),
                ],
                samples: &[Rw2SampleSpec {
                    timestamp_ms: T_UNCONFIRMED_RW2_BAD,
                    start_timestamp_ms: T_UNCONFIRMED_START_TS,
                    value: VAL_UNCONFIRMED_RW2_BAD,
                }],
            },
        ],
        true,
    );
    let bad_compressed = snappy_compress(&bad_rw2_raw);
    let bad_reply = eventually("rejected malformed RW2 write", || {
        match post_rw2_http(node, &path, "snappy", &bad_compressed) {
            Ok(reply) if reply.status == 503 => None,
            Ok(reply) => Some(reply),
            Err(err) => panic!("rejected malformed RW2 write transport error: {err}"),
        }
    });
    assert_eq!(
        bad_reply.status,
        400,
        "malformed RW2 write must return HTTP 400: {}",
        String::from_utf8_lossy(&bad_reply.body)
    );
    assert_rw2_written_headers("rejected HTTP 400 RW2", &bad_reply.headers, 0, 0, 0);

    // 2. HTTP 415: unsupported Content-Encoding must never be confirmed or persisted.
    let enc_raw = encode_rw2_scalar_request(
        &[Rw2SeriesSpec {
            labels: &[
                ("__name__", RW2_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_OLD),
                ("stream", "unconfirmed_only"),
            ],
            samples: &[Rw2SampleSpec {
                timestamp_ms: T_UNCONFIRMED_RW2_ENC,
                start_timestamp_ms: T_UNCONFIRMED_START_TS,
                value: VAL_UNCONFIRMED_RW2_ENC,
            }],
        }],
        false,
    );
    let enc_reply = post_rw2_http(node, &path, "br", &snappy_compress(&enc_raw))
        .expect("HTTP 415 unsupported encoding reply");
    assert_eq!(
        enc_reply.status,
        415,
        "unsupported RW2 Content-Encoding must return HTTP 415: {}",
        String::from_utf8_lossy(&enc_reply.body)
    );

    bad_rw2_raw
}

fn send_unavailable_unconfirmed_rw2_write(node: &Node, route: &str) {
    let raw = encode_rw2_scalar_request(
        &[Rw2SeriesSpec {
            labels: &[
                ("__name__", RW2_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_OLD),
                ("stream", "explicit_old_uid"),
            ],
            samples: &[Rw2SampleSpec {
                timestamp_ms: T_UNCONFIRMED_RW2_UNAVAIL,
                start_timestamp_ms: T_UNCONFIRMED_START_TS,
                value: VAL_UNCONFIRMED_RW2_UNAVAIL,
            }],
        }],
        false,
    );
    let reply = post_rw2_http(
        node,
        &format!("{route}/api/v1/write"),
        "snappy",
        &snappy_compress(&raw),
    );
    if let Ok(reply) = reply {
        assert!(
            matches!(reply.status, 503 | 504),
            "lone survivor must refuse RF=2 RW2 write, got HTTP {}: {}",
            reply.status,
            String::from_utf8_lossy(&reply.body)
        );
    }
}

fn format_wire_seconds(ms: i64) -> String {
    let sign = if ms < 0 { "-" } else { "" };
    let abs = ms.unsigned_abs();
    let secs = abs / 1000;
    let frac = abs % 1000;
    match frac {
        0 => format!("{sign}{secs}"),
        n if n % 100 == 0 => format!("{sign}{secs}.{}", n / 100),
        n if n % 10 == 0 => format!("{sign}{secs}.{:02}", n / 10),
        n => format!("{sign}{secs}.{n:03}"),
    }
}

fn exact_selector(labels: &[(&str, &str)]) -> String {
    let metric = labels
        .iter()
        .find_map(|&(k, v)| (k == "__name__").then_some(v))
        .expect("selector __name__");
    let matchers: Vec<String> = labels
        .iter()
        .filter(|&&(k, _)| k != "__name__")
        .map(|&(k, v)| format!(r#"{k}="{v}""#))
        .collect();
    format!("{metric}{{{}}}", matchers.join(","))
}

fn dropped_name_metric_json(labels: &[(&str, &str)]) -> Value {
    let mut obj = serde_json::Map::new();
    for &(k, v) in labels {
        if k != "__name__" {
            obj.insert(k.to_owned(), Value::String(v.to_owned()));
        }
    }
    Value::Object(obj)
}

fn query_instant_vector(
    node: &Node,
    route: &str,
    expression: &str,
    eval_time_ms: i64,
    start_ts_header: Option<&str>,
) -> Vec<Value> {
    let time_param = format_wire_seconds(eval_time_ms);
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", expression)
        .append_pair("time", &time_param)
        .finish();
    let path = format!("{route}/api/v1/query?{query}");
    let label = format!(
        "PromQL instant query {expression} at {time_param}s (header={start_ts_header:?}) on node {}",
        node.id
    );
    let (status, _, body) = until_served(&label, || match start_ts_header {
        Some(value) => send(
            node,
            "GET",
            &path,
            &[("X-Prometheus-Use-Start-Timestamps", value)],
            &[],
        ),
        None => send(node, "GET", &path, &[], &[]),
    });
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let doc: Value = serde_json::from_slice(&body).expect("PromQL JSON response");
    assert_eq!(doc["status"], "success", "{label}: {doc}");
    assert_eq!(doc["data"]["resultType"], "vector", "{label}: {doc}");
    doc["data"]["result"]
        .as_array()
        .expect("vector result array")
        .clone()
}

fn assert_single_seconds_sample(
    label: &str,
    rows: &[Value],
    expected_metric: &Value,
    expected_eval_ms: i64,
    expected_value_ms: i64,
) {
    assert_eq!(rows.len(), 1, "{label}: expected 1 row, got {rows:?}");
    let row = &rows[0];
    assert_eq!(&row["metric"], expected_metric, "{label}: metric mismatch");
    let eval_sec = row["value"][0]
        .as_f64()
        .unwrap_or_else(|| panic!("{label}: missing numeric eval time in {row}"));
    assert_eq!(
        eval_sec.to_bits(),
        (expected_eval_ms as f64 / 1000.0).to_bits(),
        "{label}: evaluation time mismatch in {row}"
    );
    let val_str = row["value"][1]
        .as_str()
        .unwrap_or_else(|| panic!("{label}: missing string sample value in {row}"));
    assert_eq!(
        val_str,
        format_wire_seconds(expected_value_ms),
        "{label}: returned seconds mismatch in {row}"
    );
    let parsed: f64 = val_str
        .parse()
        .unwrap_or_else(|e| panic!("{label}: unparseable seconds {val_str:?}: {e}"));
    assert_eq!(
        parsed.to_bits(),
        (expected_value_ms as f64 / 1000.0).to_bits(),
        "{label}: parsed seconds f64 mismatch in {row}"
    );
}

fn verify_start_timestamp_queries(stage: &str, nodes: &[Node], specs: &[Rw2SeriesSpec]) {
    let tenant_b_labels = [
        ("__name__", RW2_METRIC),
        ("cluster", CLUSTER),
        ("instance", IP_REUSED_ENDPOINT),
        ("namespace", NAMESPACE),
        ("pod_uid", POD_UID_OLD),
        ("stream", "explicit_old_uid"),
    ];
    let tenant_b_selector = exact_selector(&tenant_b_labels);
    let tenant_b_metric = dropped_name_metric_json(&tenant_b_labels);

    for node in nodes {
        // Invalid X-Prometheus-Use-Start-Timestamps header must return HTTP 400 (http_server.rs).
        let probe_expr = format!("start_timestamp({})", exact_selector(specs[0].labels));
        let bad_query = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", &probe_expr)
            .append_pair("time", &format_wire_seconds(T_OLD_OBS))
            .finish();
        let bad_path = format!("{TENANT_A_ROUTE}/api/v1/query?{bad_query}");
        let (bad_status, _, bad_body) = until_served("invalid start-timestamps header", || {
            send(
                node,
                "GET",
                &bad_path,
                &[("X-Prometheus-Use-Start-Timestamps", "maybe")],
                &[],
            )
        });
        assert_eq!(
            bad_status,
            400,
            "{stage} node {}: invalid X-Prometheus-Use-Start-Timestamps must return 400: {}",
            node.id,
            String::from_utf8_lossy(&bad_body)
        );
        let bad_doc: Value = serde_json::from_slice(&bad_body).expect("400 error JSON");
        assert_eq!(bad_doc["errorType"], "bad_data", "{stage}: {bad_doc}");
        assert!(
            bad_doc["error"]
                .as_str()
                .unwrap_or_default()
                .contains("X-Prometheus-Use-Start-Timestamps"),
            "{stage}: {bad_doc}"
        );

        for (series_idx, spec) in specs.iter().enumerate() {
            let selector = exact_selector(spec.labels);
            let expected_metric = dropped_name_metric_json(spec.labels);
            let start_expr = format!("start_timestamp({selector})");
            let ts_expr = format!("timestamp({selector})");

            for (sample_idx, sample) in spec.samples.iter().enumerate() {
                let tag = format!(
                    "{stage} node={} series={series_idx} sample={sample_idx} ts={}",
                    node.id, sample.timestamp_ms
                );

                // Default (header omitted) and explicit `true` must return actual start_timestamp
                // in seconds (including "0" for unset start_timestamp).
                for header in [None, Some("true")] {
                    let rows = query_instant_vector(
                        node,
                        TENANT_A_ROUTE,
                        &start_expr,
                        sample.timestamp_ms,
                        header,
                    );
                    assert_single_seconds_sample(
                        &format!("{tag} start_timestamp(header={header:?})"),
                        &rows,
                        &expected_metric,
                        sample.timestamp_ms,
                        sample.start_timestamp_ms,
                    );
                }

                // Disabled toggle (`X-Prometheus-Use-Start-Timestamps: false`) must suppress
                // `start_timestamp(...)` completely while keeping `timestamp(...)` working.
                let disabled_rows = query_instant_vector(
                    node,
                    TENANT_A_ROUTE,
                    &start_expr,
                    sample.timestamp_ms,
                    Some("false"),
                );
                assert!(
                    disabled_rows.is_empty(),
                    "{tag}: X-Prometheus-Use-Start-Timestamps: false must return empty vector, got {disabled_rows:?}"
                );

                // Query at an offset evaluation time (`ts + EVAL_OFFSET_MS`, still strictly before
                // the next sample) to prove evaluation time (`value[0]`) is distinct from the
                // sample's original observation timestamp (`timestamp(...)` -> `value[1]`) and
                // does not shift `start_timestamp(...)`.
                let shifted_eval_ms = sample.timestamp_ms + EVAL_OFFSET_MS;
                let shifted_ts_rows = query_instant_vector(
                    node,
                    TENANT_A_ROUTE,
                    &ts_expr,
                    shifted_eval_ms,
                    Some("false"),
                );
                assert_single_seconds_sample(
                    &format!("{tag} shifted timestamp(false)"),
                    &shifted_ts_rows,
                    &expected_metric,
                    shifted_eval_ms,
                    sample.timestamp_ms,
                );
                assert_ne!(
                    shifted_ts_rows[0]["value"][0].as_f64().unwrap(),
                    shifted_ts_rows[0]["value"][1]
                        .as_str()
                        .unwrap()
                        .parse::<f64>()
                        .unwrap(),
                    "{tag}: evaluation time must remain distinct from raw sample time"
                );

                let shifted_start_rows =
                    query_instant_vector(node, TENANT_A_ROUTE, &start_expr, shifted_eval_ms, None);
                assert_single_seconds_sample(
                    &format!("{tag} shifted start_timestamp"),
                    &shifted_start_rows,
                    &expected_metric,
                    shifted_eval_ms,
                    sample.start_timestamp_ms,
                );
            }
        }

        // Unconfirmed writes must never alter start_timestamp or timestamp on existing series
        // nor create unconfirmed-only series.
        let old_uid_selector = exact_selector(specs[1].labels);
        let old_uid_metric = dropped_name_metric_json(specs[1].labels);
        let probe_start = query_instant_vector(
            node,
            TENANT_A_ROUTE,
            &format!("start_timestamp({old_uid_selector})"),
            T_UNCONFIRMED_RW2_BAD,
            None,
        );
        assert_single_seconds_sample(
            &format!("{stage} node={} unconfirmed start probe", node.id),
            &probe_start,
            &old_uid_metric,
            T_UNCONFIRMED_RW2_BAD,
            T_OLD_START_TS,
        );
        let probe_ts = query_instant_vector(
            node,
            TENANT_A_ROUTE,
            &format!("timestamp({old_uid_selector})"),
            T_UNCONFIRMED_RW2_BAD,
            None,
        );
        assert_single_seconds_sample(
            &format!("{stage} node={} unconfirmed ts probe", node.id),
            &probe_ts,
            &old_uid_metric,
            T_UNCONFIRMED_RW2_BAD,
            T_OLD_OBS,
        );
        let unconfirmed_only = query_instant_vector(
            node,
            TENANT_A_ROUTE,
            &format!(r#"start_timestamp({RW2_METRIC}{{stream="unconfirmed_only"}})"#),
            T_UNCONFIRMED_RW2_ENC,
            None,
        );
        assert!(
            unconfirmed_only.is_empty(),
            "{stage} node {}: unconfirmed-only series must not exist: {unconfirmed_only:?}",
            node.id
        );

        // Tenant B keeps its own distinct start_timestamp isolated from Tenant A.
        let b_start = query_instant_vector(
            node,
            TENANT_B_ROUTE,
            &format!("start_timestamp({tenant_b_selector})"),
            T_OLD_OBS,
            None,
        );
        assert_single_seconds_sample(
            &format!("{stage} node={} tenant B start_timestamp", node.id),
            &b_start,
            &tenant_b_metric,
            T_OLD_OBS,
            T_TENANT_B_START_TS,
        );
    }
}

fn snapshot_observations(rows: &[Observation<'_>]) -> Vec<OwnedRw2Row> {
    rows.iter()
        .map(|row| OwnedRw2Row {
            series_index: row.series_index,
            source: row.point.source,
            timestamp_ms: row.point.timestamp_ms,
            start_timestamp_ms: row.start_timestamp_ms,
            placement: row.point.placement.map(|(evidence, p)| {
                (
                    evidence,
                    p.pod_uid.to_owned(),
                    p.node_uid.to_owned(),
                    p.instance.to_owned(),
                )
            }),
        })
        .collect()
}

fn verify_rw2_attribution_replay(
    stage: &str,
    owner_a: EntityScope<'static>,
    owner_b: EntityScope<'static>,
    exported_rw2: &SeriesLedger,
    raw_rw2: &[u8],
    bad_rw2_raw: &[u8],
) -> Rw2AttributionSnapshot {
    // Client-side ReplicaSeriesDirectory view built exclusively from canonical labels returned by
    // real `/api/v1/export`; synthetic local SeriesId/TabletId/ReadWatermark are never server truth.
    let client_directory = build_client_export_directory_view(owner_a.scope, exported_rw2);
    let versions = authorized_pod_versions(owner_a);
    let pod_history = PodHistory::build(owner_a, &versions, ENTITY_BUDGET).unwrap();
    let placements: Vec<_> = versions
        .iter()
        .copied()
        .filter_map(PodVersion::placement)
        .collect();
    let entity_history = EntityHistory::build(owner_a, &placements, ENTITY_BUDGET).unwrap();

    let direct_endpoint_binding = PromBinding {
        owner: owner_a,
        metric: RW2_METRIC,
        cluster_label: "cluster",
        namespace_label: "namespace",
        pod_uid_labels: &["pod_uid"],
        pod_name_label: None,
        direct_endpoint_label: Some("instance"),
    };
    let explicit_uid_only_binding = PromBinding {
        direct_endpoint_label: None,
        ..direct_endpoint_binding
    };

    // 1. Pre-witnessed history (no right-witnessed interval) must yield zero Pod attributions
    //    even with confirmed RW2 samples, start timestamps, and live export directory postings.
    let mut early_row = versions[0];
    early_row.valid_until_ms = None;
    let early_versions = PodHistory::build(owner_a, &[early_row], ENTITY_BUDGET).unwrap();
    let early_entities = EntityHistory::build(owner_a, &[], ENTITY_BUDGET).unwrap();
    let early_resolver = PromEntityResolver::register(
        direct_endpoint_binding,
        &early_versions,
        &early_entities,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
    )
    .unwrap();
    let early_rows = early_resolver
        .resolve_rw2_request(owner_a, raw_rw2, RW2_LIMITS)
        .unwrap();
    assert_eq!(early_rows.len(), 9, "{stage}: early row count");
    assert!(
        early_rows
            .iter()
            .all(|row| row.point.placement == Err(prom::Unresolved::HistoryGap)),
        "{stage}: unwitnessed history must never attribute any RW2 observation: {early_rows:?}"
    );

    // 2. Settled history with direct-endpoint + explicit-UID binding.
    let direct_resolver = PromEntityResolver::register(
        direct_endpoint_binding,
        &pod_history,
        &entity_history,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
    )
    .unwrap();

    // Cross-tenant call and malformed unconfirmed RW2 payload must be rejected outright.
    assert_eq!(
        direct_resolver.resolve_rw2_request(owner_b, raw_rw2, RW2_LIMITS),
        Err(EntityError::ScopeMismatch),
        "{stage}: cross-tenant resolve_rw2_request must fail"
    );
    assert_eq!(
        direct_resolver.resolve_rw2_request(owner_a, bad_rw2_raw, RW2_LIMITS),
        Err(EntityError::InvalidInput),
        "{stage}: malformed rejected RW2 payload must fail without partial prefix"
    );

    // RW1 `resolve_series` continues to reject decoded RW2 series that populate `start_timestamps`.
    visit_series_and_metadata(
        raw_rw2,
        &mut SeriesBuf::default(),
        |series| {
            assert_eq!(
                direct_resolver.resolve_series(owner_a, series, ENTITY_BUDGET),
                Err(EntityError::InvalidInput),
                "{stage}: RW1 resolve_series must reject RW2 start_timestamps"
            );
            Ok(())
        },
        None,
    )
    .unwrap();

    let (old_pod, _, new_pod) = expected_placements(owner_a);
    let direct_rows = direct_resolver
        .resolve_rw2_request(owner_a, raw_rw2, RW2_LIMITS)
        .unwrap();
    let expected_direct = [
        // Series 0: reused direct endpoint only.
        Observation {
            series_index: 0,
            start_timestamp_ms: T_OLD_START_TS,
            point: PointResolution {
                source: Source::Sample(0),
                timestamp_ms: T_OLD_OBS,
                placement: Ok((Evidence::DirectEndpoint, old_pod)),
            },
        },
        Observation {
            series_index: 0,
            start_timestamp_ms: T_OLD_START_TS,
            point: PointResolution {
                source: Source::Sample(1),
                timestamp_ms: T_GAP_OBS,
                placement: Err(prom::Unresolved::HistoryGap),
            },
        },
        // Key boundary: start_timestamp in OLD interval, observation timestamp in NEW interval.
        // Attribution MUST resolve to NEW Pod B, never OLD Pod A.
        Observation {
            series_index: 0,
            start_timestamp_ms: T_OLD_START_TS,
            point: PointResolution {
                source: Source::Sample(2),
                timestamp_ms: T_NEW_CROSS_GEN_OBS,
                placement: Ok((Evidence::DirectEndpoint, new_pod)),
            },
        },
        Observation {
            series_index: 0,
            start_timestamp_ms: 0,
            point: PointResolution {
                source: Source::Sample(3),
                timestamp_ms: T_NEW_UNSET_START_OBS,
                placement: Ok((Evidence::DirectEndpoint, new_pod)),
            },
        },
        // Series 1: explicit OLD pod_uid on reused endpoint.
        Observation {
            series_index: 1,
            start_timestamp_ms: T_OLD_START_TS,
            point: PointResolution {
                source: Source::Sample(0),
                timestamp_ms: T_OLD_OBS,
                placement: Ok((Evidence::PodUid, old_pod)),
            },
        },
        Observation {
            series_index: 1,
            start_timestamp_ms: T_OLD_START_TS,
            point: PointResolution {
                source: Source::Sample(1),
                timestamp_ms: T_GAP_OBS,
                placement: Err(prom::Unresolved::HistoryGap),
            },
        },
        // Stale OLD pod_uid with OLD start_timestamp during NEW Pod's interval must conflict
        // against the live reused endpoint owner, never reviving OLD Pod or attaching to NEW Pod.
        Observation {
            series_index: 1,
            start_timestamp_ms: T_OLD_START_TS,
            point: PointResolution {
                source: Source::Sample(2),
                timestamp_ms: T_STALE_OLD_UID_IN_NEW_OBS,
                placement: Err(prom::Unresolved::PodUidConflict),
            },
        },
        // Series 2: explicit NEW pod_uid on reused endpoint (OLD start_timestamp, then NEW start).
        Observation {
            series_index: 2,
            start_timestamp_ms: T_OLD_START_TS,
            point: PointResolution {
                source: Source::Sample(0),
                timestamp_ms: T_NEW_CROSS_GEN_OBS,
                placement: Ok((Evidence::PodUid, new_pod)),
            },
        },
        Observation {
            series_index: 2,
            start_timestamp_ms: T_NEW_START_TS,
            point: PointResolution {
                source: Source::Sample(1),
                timestamp_ms: T_NEW_OWN_START_OBS,
                placement: Ok((Evidence::PodUid, new_pod)),
            },
        },
    ];
    assert_eq!(
        direct_rows.as_slice(),
        expected_direct.as_slice(),
        "{stage}: direct-endpoint RW2 attribution mismatch"
    );

    // 3. Explicit-UID-only binding on the same confirmed RW2 request: reused endpoint without
    //    `pod_uid` stays `NoTrustedIdentity`, while explicit NEW/OLD UIDs retain exact semantics.
    let uid_only_resolver = PromEntityResolver::register(
        explicit_uid_only_binding,
        &pod_history,
        &entity_history,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
    )
    .unwrap();
    let uid_only_rows = uid_only_resolver
        .resolve_rw2_request(owner_a, raw_rw2, RW2_LIMITS)
        .unwrap();
    let expected_uid_only = [
        Err(prom::Unresolved::NoTrustedIdentity),
        Err(prom::Unresolved::NoTrustedIdentity),
        Err(prom::Unresolved::NoTrustedIdentity),
        Err(prom::Unresolved::NoTrustedIdentity),
        Ok((Evidence::PodUid, old_pod)),
        Err(prom::Unresolved::HistoryGap),
        Err(prom::Unresolved::HistoryGap),
        Ok((Evidence::PodUid, new_pod)),
        Ok((Evidence::PodUid, new_pod)),
    ];
    assert_eq!(uid_only_rows.len(), expected_uid_only.len(), "{stage}");
    for (idx, (row, expected_placement)) in uid_only_rows.iter().zip(expected_uid_only).enumerate()
    {
        assert_eq!(
            row.series_index, expected_direct[idx].series_index,
            "{stage} uid-only[{idx}]"
        );
        assert_eq!(
            row.start_timestamp_ms, expected_direct[idx].start_timestamp_ms,
            "{stage} uid-only[{idx}]"
        );
        assert_eq!(
            row.point.source, expected_direct[idx].point.source,
            "{stage} uid-only[{idx}]"
        );
        assert_eq!(
            row.point.timestamp_ms, expected_direct[idx].point.timestamp_ms,
            "{stage} uid-only[{idx}]"
        );
        assert_eq!(
            row.point.placement, expected_placement,
            "{stage} uid-only[{idx}]"
        );
    }

    Rw2AttributionSnapshot {
        direct_endpoint: snapshot_observations(&direct_rows),
        explicit_uid_only: snapshot_observations(&uid_only_rows),
    }
}

#[test]
fn tablet_product_rw2_write_receipts_and_start_timestamps_survive_restart() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _tls, config) =
        start_nodes(temp.path(), json!({"cluster": "m3-rw2-metric-resolution"}));
    wait_for_ready_ingresses(&nodes);
    wait_for_leader_and_catalog(&nodes, "initial three-node RF=2 cluster ready for RW2");

    let (status_code, _, status_body) = until_served("cluster status", || {
        send(&nodes[0], "GET", "/api/v1/status/cluster", &[], &[])
    });
    assert_eq!(status_code, 200);
    let cluster_status: Value = serde_json::from_slice(&status_body).unwrap();
    assert_eq!(cluster_status["data"]["replication_factor"], 2);
    assert_eq!(cluster_status["data"]["raft"]["members"], json!([1, 2, 3]));

    register_route_with_retry(&nodes[0], TENANT_A_ROUTE);
    register_route_with_retry(&nodes[1], TENANT_B_ROUTE);
    let scope_a = resolve_scope_id(&nodes, TENANT_A_KEY);
    let scope_b = resolve_scope_id(&nodes, TENANT_B_KEY);
    assert_ne!(scope_a, scope_b);
    assert!(!scope_a.is_reserved() && !scope_b.is_reserved());

    // Offline attribution does not imply a server-side native entity endpoint.
    for path in [
        format!("{TENANT_A_ROUTE}/api/v1/entity/history"),
        format!("{TENANT_A_ROUTE}/api/v1/entity/resolve"),
    ] {
        let (code, _, _) = send(&nodes[0], "GET", &path, &[], &[]).unwrap();
        assert_eq!(code, 404, "native entity endpoint must be absent: {path}");
    }

    let specs = rw2_series_specs();
    let (raw_rw2, expected_rw2, expected_samples) = build_confirmed_rw2_payload();
    assert_eq!(expected_samples, 9);

    // Confirm ONE small scalar RW2 request on Tenant A with exact HTTP 204 and 9/0/0 receipts.
    confirm_rw2_write(&nodes[0], TENANT_A_ROUTE, &raw_rw2, expected_samples);

    // Confirm an isolated Tenant B RW2 decoy with matching labels/timestamp but distinct value
    // and start_timestamp.
    let tenant_b_rw2 = encode_rw2_scalar_request(
        &[Rw2SeriesSpec {
            labels: &[
                ("__name__", RW2_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_OLD),
                ("stream", "explicit_old_uid"),
            ],
            samples: &[Rw2SampleSpec {
                timestamp_ms: T_OLD_OBS,
                start_timestamp_ms: T_TENANT_B_START_TS,
                value: VAL_TENANT_B_RW2,
            }],
        }],
        false,
    );
    confirm_rw2_write(&nodes[2], TENANT_B_ROUTE, &tenant_b_rw2, 1);

    // Negative rejected RW2 writes (HTTP 400 with 0/0/0 receipts and HTTP 415) never enter the
    // confirmed ledger or attribution corpus.
    let bad_rw2_raw = send_rejected_rw2_writes(&nodes[1], TENANT_A_ROUTE);
    let paired_fixture = paired::prepare_and_write(&nodes);

    let forbidden_samples = [
        (T_UNCONFIRMED_RW2_BAD, VAL_UNCONFIRMED_RW2_BAD),
        (T_UNCONFIRMED_RW2_ENC, VAL_UNCONFIRMED_RW2_ENC),
        (T_UNCONFIRMED_RW2_UNAVAIL, VAL_UNCONFIRMED_RW2_UNAVAIL),
        (T_UNCONFIRMED_RW2_DOWN, VAL_UNCONFIRMED_RW2_DOWN),
        (T_OLD_OBS, VAL_TENANT_B_RW2),
    ];

    let check_all_exports = |stage: &str, nodes: &[Node]| -> SeriesLedger {
        let mut ref_rw2: Option<SeriesLedger> = None;
        for node in nodes {
            let rw2_exp = export_raw_series(node, TENANT_A_ROUTE, RW2_METRIC);
            assert_ledger_matches(stage, RW2_METRIC, &rw2_exp, &expected_rw2);
            assert_unconfirmed_absent(stage, &rw2_exp, &forbidden_samples);

            let b_rw2 = export_raw_series(node, TENANT_B_ROUTE, RW2_METRIC);
            assert_eq!(b_rw2.len(), 1, "{stage}: tenant B RW2 series count");
            assert_eq!(
                b_rw2.values().next().unwrap().get(&T_OLD_OBS),
                Some(&ExportValue::Float(VAL_TENANT_B_RW2.to_bits())),
                "{stage}: tenant B RW2 value"
            );

            if let Some(prev) = &ref_rw2 {
                assert_eq!(&rw2_exp, prev, "{stage}: node {} RW2 export drift", node.id);
            } else {
                ref_rw2 = Some(rw2_exp);
            }
        }
        ref_rw2.unwrap()
    };

    let owner_a = EntityScope {
        scope: scope_a,
        cluster: Some(CLUSTER),
        namespace: NAMESPACE,
    };
    let owner_b = EntityScope {
        scope: scope_b,
        cluster: Some(CLUSTER),
        namespace: NAMESPACE,
    };

    // Pre-restart: raw /api/v1/export parity, per-sample start_timestamp queries (with disabled
    // toggle and offset timestamp controls), and offline PromEntityResolver::resolve_rw2_request.
    let pre_rw2_export = check_all_exports("pre-restart", &nodes);
    verify_start_timestamp_queries("pre-restart", &nodes, &specs);
    let pre_snapshot = verify_rw2_attribution_replay(
        "pre-restart",
        owner_a,
        owner_b,
        &pre_rw2_export,
        &raw_rw2,
        &bad_rw2_raw,
    );
    let pre_paired_exports = paired::check_all_exports("pre-restart", &nodes, &paired_fixture);
    let pre_paired_snapshot = paired::verify_compare_rw2_replay(
        "pre-restart",
        owner_a,
        owner_b,
        &pre_rw2_export,
        &raw_rw2,
        &tenant_b_rw2,
        &bad_rw2_raw,
        &paired_fixture,
    );

    // Full same-disk restart: prove quorum-unavailable RW2 write (1/3 alive) and stopped-node RW2
    // write (0/3 alive) fail unconfirmed before restarting all three nodes on their preserved disks.
    nodes[1].kill();
    nodes[2].kill();
    send_unavailable_unconfirmed_rw2_write(&nodes[0], TENANT_A_ROUTE);
    paired::send_unavailable_unconfirmed_otlp_write(&nodes[0], TENANT_A_ROUTE);
    nodes[0].kill();

    let down_rw2 = encode_rw2_scalar_request(
        &[Rw2SeriesSpec {
            labels: &[
                ("__name__", RW2_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_OLD),
                ("stream", "explicit_old_uid"),
            ],
            samples: &[Rw2SampleSpec {
                timestamp_ms: T_UNCONFIRMED_RW2_DOWN,
                start_timestamp_ms: T_UNCONFIRMED_START_TS,
                value: VAL_UNCONFIRMED_RW2_DOWN,
            }],
        }],
        false,
    );
    assert!(
        post_rw2_http(
            &nodes[0],
            &format!("{TENANT_A_ROUTE}/api/v1/write"),
            "snappy",
            &snappy_compress(&down_rw2),
        )
        .is_err(),
        "RW2 write to stopped node must fail unconfirmed"
    );
    paired::assert_stopped_node_otlp_write_fails(&nodes[0], TENANT_A_ROUTE);

    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);
    wait_for_leader_and_catalog(&nodes, "post-restart three-node RF=2 cluster ready for RW2");
    wait_for_dual_coverage(
        &nodes[0],
        "post-restart dual coverage across all tablets for RW2",
    );

    // Post-restart: raw /api/v1/export parity, persisted start_timestamp queries across all three
    // nodes, and identical offline PromEntityResolver::resolve_rw2_request attribution replay.
    let post_rw2_export = check_all_exports("post-restart", &nodes);
    assert_eq!(
        post_rw2_export, pre_rw2_export,
        "RW2 raw export changed across same-disk restart"
    );
    verify_start_timestamp_queries("post-restart", &nodes, &specs);
    let post_snapshot = verify_rw2_attribution_replay(
        "post-restart",
        owner_a,
        owner_b,
        &post_rw2_export,
        &raw_rw2,
        &bad_rw2_raw,
    );
    assert_eq!(
        post_snapshot, pre_snapshot,
        "RW2 offline attribution changed across same-disk restart"
    );
    let post_paired_exports = paired::check_all_exports("post-restart", &nodes, &paired_fixture);
    assert_eq!(
        post_paired_exports, pre_paired_exports,
        "paired OTLP raw exports changed across same-disk restart"
    );
    let post_paired_snapshot = paired::verify_compare_rw2_replay(
        "post-restart",
        owner_a,
        owner_b,
        &post_rw2_export,
        &raw_rw2,
        &tenant_b_rw2,
        &bad_rw2_raw,
        &paired_fixture,
    );
    assert_eq!(
        post_paired_snapshot, pre_paired_snapshot,
        "compare_rw2 offline attribution changed across same-disk restart"
    );
}
