// SPDX-License-Identifier: Apache-2.0
//! Native histogram compatibility regression across a three-process RF=2 rolling upgrade,
//! pre-raise rollback, `cluster_version` 1 -> 2 raise, post-raise disk version refusal, and
//! full-cluster same-disk cold restart (v1.0 formal compatibility strategy, item 190).
//!
//! Coverage beyond float samples and classic `_bucket` series:
//! - Exponential integer-count native histograms (`schema = 0`, RW1): negative buckets, explicit
//!   zero bucket (`zero_threshold > 0`, `zero_count > 0`), and multi-span positive buckets with a
//!   span gap and negative delta step. Includes both a continuously appended series across all six
//!   lifecycle waves and distinct phase-tagged series per wave.
//! - Exponential float-count native histograms (`schema = 0`, `HistogramCounts::Float`, RW1):
//!   exact fractional counts across negative, zero, and multi-span positive buckets, continuously
//!   appended across all six waves.
//! - Custom-bucket native histograms (`schema = -53`, RW2): custom boundaries with `[-Inf, b0]`
//!   (`boundary_kind = 3`), `(b_i, b_{i+1}]`, span gap, and `(b_last, +Inf]`, continuously
//!   appended across all six waves alongside per-wave phase series, asserting exact RW2 receipt
//!   headers (`X-Prometheus-Remote-Write-Histograms-Written`, `Samples-Written = 0`,
//!   `Exemplars-Written = 0`).
//! - Confirmed-ledger verification across all three ingresses at every stage:
//!   1. Unaggregated PromQL raw matrix (`GET /api/v1/query?query=<metric>[5m]&time=<eval>`),
//!      asserting exact series labels, exact sub-second raw sample timestamps (distinct from the
//!      PromQL evaluation time), exact bucket boundaries/inclusivity codes/counts, total count,
//!      sum, no `"values"` float downgrade, and no `"warnings"`.
//!   2. Unaggregated PromQL instant vector (`GET /api/v1/query?query=<metric>&time=<eval>`) paired
//!      with `timestamp(<metric>)` raw-timestamp corroboration (explicitly verifying that PromQL's
//!      instant evaluation timestamp differs from the stored raw sample timestamp).
//!   3. Raw Prometheus Remote Read (`POST /api/v1/read`), decoding the protobuf `ReadResponse`
//!      with `hourwing_remote::for_each_series` and asserting bit-exact `Histogram` equality
//!      (schema, zero threshold, spans, deltas/float counts, custom values, reset hint, sum) and
//!      exact raw `i64` millisecond timestamps with zero float samples.
//! - Rejection, omission, and warning guards: rejected RW1 custom-bucket writes (HTTP 400) and
//!   rejected RW2 mismatched-count writes (HTTP 400 with `Histograms-Written: 0`) are never
//!   recorded in the confirmed ledger and remain absent across all ingresses before and after
//!   same-disk cold restart; any non-204 write, receipt mismatch, missing series/point, or PromQL
//!   warning fails the test rather than counting as success.
//!
//! Single-binary simulation boundary:
//! Every process in this test executes the same compiled debug binary, using
//! `HOURWING_TEST_VERSIONS` (`peer=1..=2,cluster=1..=2`) to override only `peer_protocol()` and
//! `cluster_versions()` ranges (ignored by release builds). This verifies real three-process RF=2
//! replication, peer version negotiation, `PRESENCE` build gating, pre-raise rollback,
//! `cluster_version` raise, post-raise disk refusal, HTTP RW1/RW2 ingestion, PromQL/Remote Read
//! fidelity, and full-cluster same-disk cold restart. It is NOT evidence of cross-release binary
//! pair compatibility (e.g. a released `v0.1.0` binary paired with a future `v0.2.0` binary) or
//! multi-host / cross-machine deployment.

use super::*;
use hourwing_remote::histogram::{
    encode_sample, Histogram, HistogramCounts, ResetHint, Span, CUSTOM_BUCKETS_SCHEMA,
};
use hourwing_remote::read::{decode_request as decode_remote_read_request, SamplesResponse};
use hourwing_remote::{for_each_series, snappy_decompress, v2, SampleValue, SeriesBuf};

const TABLETS: u16 = 16;
const ROUTE_NAME: &str = "native-hist";
const ROUTE: &str = "/r/native-hist";

pub(crate) const EXP_INT_METRIC: &str = "hw_upgrade_native_exp_int_seconds";
pub(crate) const EXP_FLOAT_METRIC: &str = "hw_upgrade_native_exp_float_seconds";
pub(crate) const CUSTOM_RW2_METRIC: &str = "hw_upgrade_native_custom_rw2_seconds";
pub(crate) const REJECTED_RW1_CUSTOM_METRIC: &str = "hw_upgrade_native_rejected_rw1_custom_seconds";
pub(crate) const REJECTED_RW2_INVALID_METRIC: &str =
    "hw_upgrade_native_rejected_rw2_invalid_seconds";

const DISK_VERSION_REFUSAL: &str =
    "raft-state.json is at cluster version 2, and this build runs cluster versions 1";
const RW1_CONTENT_TYPE: &str = "application/x-protobuf";
const RW2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";

pub(crate) type LabelSet = BTreeMap<String, String>;
type LabelSlice<'a> = &'a [(&'a str, &'a str)];
type HistogramEntry<'a> = (LabelSlice<'a>, i64, Histogram);
type HistogramRefEntry<'a> = (LabelSlice<'a>, i64, &'a Histogram);

#[derive(Clone, Default)]
pub(crate) struct ConfirmedLedger {
    metrics: BTreeMap<String, BTreeMap<LabelSet, Vec<(i64, Histogram)>>>,
}

impl ConfirmedLedger {
    fn record(&mut self, labels: &[(&str, &str)], timestamp_ms: i64, histogram: Histogram) {
        histogram
            .validate()
            .expect("confirmed ledger only records valid native histograms");
        let label_set: LabelSet = labels
            .iter()
            .map(|&(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let metric = label_set
            .get("__name__")
            .expect("series must include __name__")
            .clone();
        let points = self
            .metrics
            .entry(metric)
            .or_default()
            .entry(label_set)
            .or_default();
        if let Some(&(prev_ts, _)) = points.last() {
            assert!(
                timestamp_ms > prev_ts,
                "confirmed ledger timestamps must strictly advance ({prev_ts} -> {timestamp_ms})"
            );
        }
        points.push((timestamp_ms, histogram));
    }

    pub(crate) fn metric_series(&self, metric: &str) -> &BTreeMap<LabelSet, Vec<(i64, Histogram)>> {
        self.metrics
            .get(metric)
            .unwrap_or_else(|| panic!("metric {metric} missing from confirmed ledger"))
    }

    pub(crate) fn min_timestamp_ms(&self) -> i64 {
        self.metrics
            .values()
            .flat_map(|series| series.values())
            .flat_map(|points| points.iter().map(|&(ts, _)| ts))
            .min()
            .expect("confirmed ledger must be non-empty")
    }

    pub(crate) fn max_timestamp_ms(&self) -> i64 {
        self.metrics
            .values()
            .flat_map(|series| series.values())
            .flat_map(|points| points.iter().map(|&(ts, _)| ts))
            .max()
            .expect("confirmed ledger must be non-empty")
    }
}

struct HttpReply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl HttpReply {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    fn header_usize(&self, name: &str, label: &str) -> usize {
        let raw = self.header(name).unwrap_or_else(|| {
            panic!(
                "{label}: missing header {name:?} in status={} headers={:?}",
                self.status, self.headers
            )
        });
        raw.parse::<usize>()
            .unwrap_or_else(|e| panic!("{label}: invalid usize header {name:?}={raw:?}: {e}"))
    }
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> u64 {
    let mut out = 0u64;
    let mut shift = 0u32;
    loop {
        assert!(*pos < bytes.len(), "truncated varint at offset {}", *pos);
        let byte = bytes[*pos];
        *pos += 1;
        out |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return out;
        }
        shift += 7;
        assert!(shift <= 63, "varint overflow");
    }
}

fn push_len_field(out: &mut Vec<u8>, field: u64, payload: &[u8]) {
    put_varint(out, (field << 3) | 2);
    put_varint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

fn http_post_snappy(
    node: &Node,
    path: &str,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<HttpReply> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    stream.flush()?;

    let mut raw = Vec::new();
    let mut chunk = [0u8; 8192];
    let sep = loop {
        if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("incomplete HTTP headers ({} bytes received)", raw.len()),
                ));
            }
            Ok(n) => raw.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    };

    let header_text = std::str::from_utf8(&raw[..sep])
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let mut lines = header_text.lines();
    let status: u16 = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid HTTP status line in {header_text:?}"),
            )
        })?;
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((key, value)) = line.split_once(':') {
            headers.insert(key.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }

    let mut body_bytes = raw[sep + 4..].to_vec();
    if status == 204 || status == 304 || (100..200).contains(&status) {
        body_bytes.clear();
    } else if let Some(cl_raw) = headers.get("content-length") {
        let expected_len: usize = cl_raw
            .parse()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        while body_bytes.len() < expected_len {
            match stream.read(&mut chunk) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "truncated HTTP body: got {} of {expected_len} bytes",
                            body_bytes.len()
                        ),
                    ));
                }
                Ok(n) => body_bytes.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        body_bytes.truncate(expected_len);
    } else {
        loop {
            match stream.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => body_bytes.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    Ok(HttpReply {
        status,
        headers,
        body: body_bytes,
    })
}

/// Encodes an RW1 `WriteRequest` carrying native histograms via `hourwing_remote`'s existing
/// `SamplesResponse::push_mixed_series` encoder (whose inner `QueryResult` body is wire-identical
/// to `WriteRequest`), self-checking with `for_each_series` before Snappy compression.
fn encode_rw1_histograms(entries: &[HistogramRefEntry<'_>]) -> Vec<u8> {
    let mut response = SamplesResponse::new(usize::MAX);
    for &(labels, timestamp_ms, histogram) in entries {
        let label_bytes: Vec<(&[u8], &[u8])> = labels
            .iter()
            .map(|&(k, v)| (k.as_bytes(), v.as_bytes()))
            .collect();
        response
            .push_mixed_series(
                &label_bytes,
                &[timestamp_ms],
                &[SampleValue::Histogram(Arc::new(histogram.clone()))],
            )
            .expect("encode RW1 native histogram series");
    }
    response.finish_result().expect("finish RW1 series buffer");
    let wrapped = response.into_bytes();
    let mut pos = 0usize;
    assert_eq!(wrapped.get(pos), Some(&0x0a));
    pos += 1;
    let body_len = read_varint(&wrapped, &mut pos) as usize;
    assert_eq!(pos + body_len, wrapped.len());
    let raw = &wrapped[pos..];

    let mut decoded_histograms = 0usize;
    let mut scratch = SeriesBuf::default();
    for_each_series(raw, &mut scratch, |series| {
        assert!(series.samples.is_empty());
        decoded_histograms += series.histograms.len();
        Ok(())
    })
    .expect("self-check RW1 native histogram payload");
    assert_eq!(decoded_histograms, entries.len());
    snappy_compress(raw)
}

/// Encodes a Prometheus Remote Write 2.0 RC5 `Request` carrying native histograms via
/// `hourwing_remote::histogram::encode_sample`, optionally self-checking with `v2::visit_series_and_metadata`.
fn encode_rw2_histograms(entries: &[HistogramRefEntry<'_>], self_check: bool) -> Vec<u8> {
    let mut symbols: Vec<String> = vec![String::new()];
    let mut symbol_index: BTreeMap<String, u32> = BTreeMap::new();
    symbol_index.insert(String::new(), 0);
    let mut intern = |text: &str| -> u32 {
        if let Some(&idx) = symbol_index.get(text) {
            return idx;
        }
        let idx = u32::try_from(symbols.len()).expect("RW2 symbol table fits u32");
        symbols.push(text.to_owned());
        symbol_index.insert(text.to_owned(), idx);
        idx
    };

    let mut encoded_series = Vec::with_capacity(entries.len());
    for &(labels, timestamp_ms, histogram) in entries {
        let mut sorted: Vec<(&str, &str)> = labels.to_vec();
        sorted.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        let mut packed_refs = Vec::new();
        for (k, v) in sorted {
            put_varint(&mut packed_refs, u64::from(intern(k)));
            put_varint(&mut packed_refs, u64::from(intern(v)));
        }
        let mut hist_body = Vec::new();
        encode_sample(timestamp_ms, histogram, &mut hist_body);

        let mut ts_msg = Vec::new();
        push_len_field(&mut ts_msg, 1, &packed_refs);
        push_len_field(&mut ts_msg, 3, &hist_body);
        encoded_series.push(ts_msg);
    }

    let mut raw = Vec::new();
    for sym in &symbols {
        push_len_field(&mut raw, 4, sym.as_bytes());
    }
    for ts_msg in &encoded_series {
        push_len_field(&mut raw, 5, ts_msg);
    }
    if self_check {
        let mut decoded_histograms = 0usize;
        let mut scratch = SeriesBuf::default();
        v2::visit_series_and_metadata(
            &raw,
            &mut scratch,
            |series| {
                assert!(series.samples.is_empty());
                decoded_histograms += series.histograms.len();
                Ok(())
            },
            None,
        )
        .expect("self-check RW2 native histogram payload");
        assert_eq!(decoded_histograms, entries.len());
    }
    snappy_compress(&raw)
}

fn encode_remote_read_request(metric: &str, start_ms: i64, end_ms: i64) -> Vec<u8> {
    let mut matcher = Vec::new();
    push_len_field(&mut matcher, 2, b"__name__");
    push_len_field(&mut matcher, 3, metric.as_bytes());

    let mut query_msg = Vec::new();
    put_varint(&mut query_msg, 1 << 3);
    put_varint(&mut query_msg, start_ms as u64);
    put_varint(&mut query_msg, 2 << 3);
    put_varint(&mut query_msg, end_ms as u64);
    push_len_field(&mut query_msg, 3, &matcher);

    let mut raw = Vec::new();
    push_len_field(&mut raw, 1, &query_msg);
    // Explicitly negotiate SAMPLES (0).
    put_varint(&mut raw, 2 << 3);
    put_varint(&mut raw, 0);

    let decoded = decode_remote_read_request(&raw).expect("self-check remote read request");
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].start_ms, start_ms);
    assert_eq!(decoded[0].end_ms, end_ms);
    snappy_compress(&raw)
}

fn decode_remote_read_histograms(
    compressed: &[u8],
    label: &str,
) -> BTreeMap<LabelSet, Vec<(i64, Histogram)>> {
    let mut raw = Vec::new();
    snappy_decompress(compressed, 4 << 20, &mut raw)
        .unwrap_or_else(|e| panic!("{label}: decompress remote read response: {e}"));
    let mut pos = 0usize;
    assert_eq!(
        raw.get(pos),
        Some(&0x0a),
        "{label}: expected QueryResult field 1 in ReadResponse"
    );
    pos += 1;
    let result_len = read_varint(&raw, &mut pos) as usize;
    assert_eq!(
        pos + result_len,
        raw.len(),
        "{label}: expected exactly one QueryResult in ReadResponse"
    );
    let query_result = &raw[pos..pos + result_len];

    let mut out = BTreeMap::new();
    let mut scratch = SeriesBuf::default();
    for_each_series(query_result, &mut scratch, |series| {
        assert!(
            series.samples.is_empty(),
            "{label}: unexpected float samples in native histogram remote read"
        );
        let labels: LabelSet = series
            .labels
            .iter()
            .map(|lbl| {
                (
                    std::str::from_utf8(lbl.name).unwrap().to_owned(),
                    std::str::from_utf8(lbl.value).unwrap().to_owned(),
                )
            })
            .collect();
        let prev = out.insert(labels, series.histograms.clone());
        assert!(prev.is_none(), "{label}: duplicate series in remote read");
        Ok(())
    })
    .unwrap_or_else(|e| panic!("{label}: decode QueryResult series: {e}"));
    out
}

pub(crate) fn ensure_route(node: &Node, route: &str) {
    let label = format!("register route {route} on node {}", node.id);
    eventually(&label, || match push(node, route, &[]) {
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok((503, _)) => None,
        Ok((status, body)) => {
            assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
            Some(())
        }
        Err(e) => panic!("{label}: transport error: {e}"),
    });
}

fn write_rw1_confirmed(
    node: &Node,
    route: &str,
    entries: &[HistogramEntry<'_>],
    ledger: &mut ConfirmedLedger,
    label: &str,
) {
    let refs: Vec<HistogramRefEntry<'_>> = entries
        .iter()
        .map(|(labels, ts, hist)| (*labels, *ts, hist))
        .collect();
    let body = encode_rw1_histograms(&refs);
    let path = format!("{route}/api/v1/write");
    eventually(label, || {
        match http_post_snappy(node, &path, RW1_CONTENT_TYPE, &body) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
            Ok(reply) if reply.status == 503 => None,
            Ok(reply) => {
                assert_eq!(
                    reply.status,
                    204,
                    "{label}: expected HTTP 204, got {} body={}",
                    reply.status,
                    String::from_utf8_lossy(&reply.body)
                );
                assert!(
                    reply.body.is_empty(),
                    "{label}: unexpected non-empty 204 body"
                );
                assert!(
                    reply.header("warning").is_none(),
                    "{label}: warning header must not count as clean success: {:?}",
                    reply.headers
                );
                Some(())
            }
            Err(e) => panic!("{label}: RW1 write transport error: {e}"),
        }
    });
    for (labels, ts, hist) in entries {
        ledger.record(labels, *ts, hist.clone());
    }
}

fn write_rw2_confirmed(
    node: &Node,
    route: &str,
    entries: &[HistogramEntry<'_>],
    ledger: &mut ConfirmedLedger,
    label: &str,
) {
    let refs: Vec<HistogramRefEntry<'_>> = entries
        .iter()
        .map(|(labels, ts, hist)| (*labels, *ts, hist))
        .collect();
    let body = encode_rw2_histograms(&refs, true);
    let path = format!("{route}/api/v1/write");
    eventually(label, || {
        match http_post_snappy(node, &path, RW2_CONTENT_TYPE, &body) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
            Ok(reply) if reply.status == 503 => None,
            Ok(reply) => {
                assert_eq!(
                    reply.status,
                    204,
                    "{label}: expected HTTP 204, got {} body={}",
                    reply.status,
                    String::from_utf8_lossy(&reply.body)
                );
                assert!(
                    reply.body.is_empty(),
                    "{label}: unexpected non-empty 204 body"
                );
                assert!(
                    reply.header("warning").is_none(),
                    "{label}: warning header must not count as clean success: {:?}",
                    reply.headers
                );
                assert_eq!(
                    reply.header_usize("x-prometheus-remote-write-histograms-written", label),
                    entries.len(),
                    "{label}: RW2 Histograms-Written receipt mismatch"
                );
                assert_eq!(
                    reply.header_usize("x-prometheus-remote-write-samples-written", label),
                    0,
                    "{label}: RW2 Samples-Written receipt must be 0"
                );
                assert_eq!(
                    reply.header_usize("x-prometheus-remote-write-exemplars-written", label),
                    0,
                    "{label}: RW2 Exemplars-Written receipt must be 0"
                );
                Some(())
            }
            Err(e) => panic!("{label}: RW2 write transport error: {e}"),
        }
    });
    for (labels, ts, hist) in entries {
        ledger.record(labels, *ts, hist.clone());
    }
}

pub(crate) fn assert_rejected_rw1_custom(node: &Node, route: &str, timestamp_ms: i64, label: &str) {
    let hist = custom_rw2_histogram(0, 0);
    let labels = [
        ("__name__", REJECTED_RW1_CUSTOM_METRIC),
        ("kind", "rejected"),
        ("reason", "rw1_custom"),
    ];
    let body = encode_rw1_histograms(&[(&labels, timestamp_ms, &hist)]);
    let path = format!("{route}/api/v1/write");
    let reply = eventually(label, || {
        match http_post_snappy(node, &path, RW1_CONTENT_TYPE, &body) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
            Ok(reply) if reply.status == 503 => None,
            Ok(reply) => Some(reply),
            Err(e) => panic!("{label}: transport error: {e}"),
        }
    });
    let text = String::from_utf8_lossy(&reply.body);
    assert_eq!(reply.status, 400, "{label}: expected HTTP 400, got: {text}");
    assert!(
        text.contains("custom native buckets require remote write 2.0"),
        "{label}: unexpected rejection body: {text}"
    );
}

pub(crate) fn assert_rejected_rw2_invalid_counts(
    node: &Node,
    route: &str,
    timestamp_ms: i64,
    label: &str,
) {
    let invalid = Histogram {
        schema: 0,
        zero_threshold: 0.25,
        sum: 4.5,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        negative_spans: Vec::new(),
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count: 99,
            zero_count: 0,
            positive_deltas: vec![3],
            negative_deltas: Vec::new(),
        },
    };
    assert!(
        invalid.validate().is_err(),
        "invalid fixture must fail local validation"
    );
    let labels = [
        ("__name__", REJECTED_RW2_INVALID_METRIC),
        ("kind", "rejected"),
        ("reason", "rw2_count_mismatch"),
    ];
    let body = encode_rw2_histograms(&[(&labels, timestamp_ms, &invalid)], false);
    let path = format!("{route}/api/v1/write");
    let reply = eventually(label, || {
        match http_post_snappy(node, &path, RW2_CONTENT_TYPE, &body) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
            Ok(reply) if reply.status == 503 => None,
            Ok(reply) => Some(reply),
            Err(e) => panic!("{label}: transport error: {e}"),
        }
    });
    let text = String::from_utf8_lossy(&reply.body);
    assert_eq!(reply.status, 400, "{label}: expected HTTP 400, got: {text}");
    assert!(
        text.contains("histogram count disagrees with its buckets"),
        "{label}: unexpected rejection body: {text}"
    );
    assert_eq!(
        reply.header_usize("x-prometheus-remote-write-histograms-written", label),
        0,
        "{label}: rejected RW2 write must report 0 histograms written"
    );
    assert_eq!(
        reply.header_usize("x-prometheus-remote-write-samples-written", label),
        0,
        "{label}: rejected RW2 write must report 0 samples written"
    );
    assert_eq!(
        reply.header_usize("x-prometheus-remote-write-exemplars-written", label),
        0,
        "{label}: rejected RW2 write must report 0 exemplars written"
    );
}

/// Exponential integer-count native histogram (`schema = 0`) with exact power-of-two bounds,
/// negative bucket, zero bucket, and multi-span positive buckets with gap and negative delta.
fn exp_int_histogram(wave: u64, variant: u64) -> Histogram {
    if variant == 0 {
        let neg = 1 + wave;
        let zero = 2 + wave;
        let b0 = 3 + wave;
        let b1 = 5 + 2 * wave;
        let b3 = 1 + wave;
        let count = neg + zero + b0 + b1 + b3;
        let sum = (b0 as f64) * 0.75 + (b1 as f64) * 1.5 + (b3 as f64) * 6.0 - (neg as f64) * 0.75;
        Histogram {
            schema: 0,
            zero_threshold: 0.25,
            sum,
            reset_hint: if wave == 0 {
                ResetHint::Yes
            } else {
                ResetHint::No
            },
            positive_spans: vec![
                Span {
                    offset: 0,
                    length: 2,
                },
                Span {
                    offset: 1,
                    length: 1,
                },
            ],
            negative_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            custom_values: Vec::new(),
            counts: HistogramCounts::Integer {
                count,
                zero_count: zero,
                positive_deltas: vec![b0 as i64, b1 as i64 - b0 as i64, b3 as i64 - b1 as i64],
                negative_deltas: vec![neg as i64],
            },
        }
    } else {
        let zero = 1 + wave;
        let b1 = 2 + wave;
        let b2 = 4 + wave;
        let b4 = 1 + 2 * wave;
        let count = zero + b1 + b2 + b4;
        let sum = (b1 as f64) * 1.5 + (b2 as f64) * 3.0 + (b4 as f64) * 12.0;
        Histogram {
            schema: 0,
            zero_threshold: 0.5,
            sum,
            reset_hint: ResetHint::Gauge,
            positive_spans: vec![
                Span {
                    offset: 1,
                    length: 2,
                },
                Span {
                    offset: 1,
                    length: 1,
                },
            ],
            negative_spans: Vec::new(),
            custom_values: Vec::new(),
            counts: HistogramCounts::Integer {
                count,
                zero_count: zero,
                positive_deltas: vec![b1 as i64, b2 as i64 - b1 as i64, b4 as i64 - b2 as i64],
                negative_deltas: Vec::new(),
            },
        }
    }
}

/// Exponential float-count native histogram (`schema = 0`, `HistogramCounts::Float`) using exact
/// binary-fraction counts so IEEE 754 representation and decimal JSON serialization are exact.
fn exp_float_histogram(wave: u64) -> Histogram {
    let w = wave as f64;
    let neg = 0.25 * (w + 1.0);
    let zero = 0.5 * (w + 1.0);
    let p0 = 1.25 + 0.5 * w;
    let p1 = 2.5 + 0.75 * w;
    let p3 = 0.75 + 0.25 * w;
    let count = neg + zero + p0 + p1 + p3;
    let sum = p0 * 0.75 + p1 * 1.5 + p3 * 6.0 - neg * 0.75;
    Histogram {
        schema: 0,
        zero_threshold: 0.25,
        sum,
        reset_hint: ResetHint::Gauge,
        positive_spans: vec![
            Span {
                offset: 0,
                length: 2,
            },
            Span {
                offset: 1,
                length: 1,
            },
        ],
        negative_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        custom_values: Vec::new(),
        counts: HistogramCounts::Float {
            count,
            zero_count: zero,
            positive_counts: vec![p0, p1, p3],
            negative_counts: vec![neg],
        },
    }
}

/// Custom-bucket native histogram (`schema = -53`, RW2) with explicit custom bounds, inclusive
/// lower-tail bucket `[-Inf, b0]` (`kind = 3`), span gap, and upper-tail bucket `(b_last, +Inf]`.
fn custom_rw2_histogram(wave: u64, variant: u64) -> Histogram {
    if variant == 0 {
        let b0 = 2 + wave;
        let b1 = 6 + wave;
        let b3 = 1 + wave;
        let count = b0 + b1 + b3;
        let sum = (b0 as f64) * 0.25 + (b1 as f64) * 1.25 + (b3 as f64) * 12.5;
        Histogram {
            schema: CUSTOM_BUCKETS_SCHEMA,
            zero_threshold: 0.0,
            sum,
            reset_hint: if wave == 0 {
                ResetHint::Yes
            } else {
                ResetHint::No
            },
            positive_spans: vec![
                Span {
                    offset: 0,
                    length: 2,
                },
                Span {
                    offset: 1,
                    length: 1,
                },
            ],
            negative_spans: Vec::new(),
            custom_values: vec![0.5, 2.0, 10.0],
            counts: HistogramCounts::Integer {
                count,
                zero_count: 0,
                positive_deltas: vec![b0 as i64, b1 as i64 - b0 as i64, b3 as i64 - b1 as i64],
                negative_deltas: Vec::new(),
            },
        }
    } else {
        let b1 = 3 + wave;
        let b2 = 5 + 2 * wave;
        let b4 = 2 + wave;
        let count = b1 + b2 + b4;
        let sum = (b1 as f64) * 0.5 + (b2 as f64) * 2.5 + (b4 as f64) * 20.0;
        Histogram {
            schema: CUSTOM_BUCKETS_SCHEMA,
            zero_threshold: 0.0,
            sum,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![
                Span {
                    offset: 1,
                    length: 2,
                },
                Span {
                    offset: 1,
                    length: 1,
                },
            ],
            negative_spans: Vec::new(),
            custom_values: vec![0.25, 1.0, 4.0, 16.0],
            counts: HistogramCounts::Integer {
                count,
                zero_count: 0,
                positive_deltas: vec![b1 as i64, b2 as i64 - b1 as i64, b4 as i64 - b2 as i64],
                negative_deltas: Vec::new(),
            },
        }
    }
}

fn expected_json_buckets(hist: &Histogram) -> Vec<(i64, f64, f64, f64)> {
    hist.buckets()
        .into_iter()
        .filter(|bucket| {
            !bucket.lower_inclusive
                || !bucket.upper_inclusive
                || hist.uses_custom_buckets()
                || bucket.count > 0.0
        })
        .map(|bucket| {
            let kind = match (bucket.lower_inclusive, bucket.upper_inclusive) {
                (false, true) => 0,
                (true, false) => 1,
                (false, false) => 2,
                (true, true) => 3,
            };
            (kind, bucket.lower, bucket.upper, bucket.count)
        })
        .collect()
}

fn parse_prom_number(raw: &str, ctx: &str) -> f64 {
    match raw {
        "+Inf" | "Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        "NaN" => f64::NAN,
        other => other
            .parse::<f64>()
            .unwrap_or_else(|e| panic!("{ctx}: invalid PromQL number {other:?}: {e}")),
    }
}

fn assert_json_histogram_matches(got: &Value, expected: &Histogram, ctx: &str) {
    let obj = got
        .as_object()
        .unwrap_or_else(|| panic!("{ctx}: expected histogram JSON object, got {got}"));
    let expected_buckets = expected_json_buckets(expected);
    assert!(
        !expected_buckets.is_empty(),
        "{ctx}: test fixtures must carry non-empty native buckets"
    );
    assert_eq!(
        obj.len(),
        3,
        "{ctx}: expected exact keys (count, sum, buckets), got {obj:?}"
    );
    let got_count = parse_prom_number(
        obj.get("count")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("{ctx}: missing count string in {got}")),
        ctx,
    );
    let got_sum = parse_prom_number(
        obj.get("sum")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("{ctx}: missing sum string in {got}")),
        ctx,
    );
    assert_eq!(
        got_count.to_bits(),
        expected.count().to_bits(),
        "{ctx}: histogram count mismatch in {got}"
    );
    assert_eq!(
        got_sum.to_bits(),
        expected.sum.to_bits(),
        "{ctx}: histogram sum mismatch in {got}"
    );

    let got_buckets = obj
        .get("buckets")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("{ctx}: missing buckets array in {got}"));
    assert_eq!(
        got_buckets.len(),
        expected_buckets.len(),
        "{ctx}: bucket count mismatch: got={got_buckets:?} expected={expected_buckets:?}"
    );
    for (idx, (bucket_val, &(exp_kind, exp_lower, exp_upper, exp_count))) in
        got_buckets.iter().zip(&expected_buckets).enumerate()
    {
        let arr = bucket_val
            .as_array()
            .unwrap_or_else(|| panic!("{ctx}: bucket[{idx}] is not an array: {bucket_val}"));
        assert_eq!(
            arr.len(),
            4,
            "{ctx}: bucket[{idx}] must have 4 elements: {bucket_val}"
        );
        let got_kind = arr[0]
            .as_i64()
            .unwrap_or_else(|| panic!("{ctx}: bucket[{idx}] kind not i64: {bucket_val}"));
        let got_lower = parse_prom_number(
            arr[1]
                .as_str()
                .unwrap_or_else(|| panic!("{ctx}: bucket[{idx}] lower not str: {bucket_val}")),
            ctx,
        );
        let got_upper = parse_prom_number(
            arr[2]
                .as_str()
                .unwrap_or_else(|| panic!("{ctx}: bucket[{idx}] upper not str: {bucket_val}")),
            ctx,
        );
        let got_bcount = parse_prom_number(
            arr[3]
                .as_str()
                .unwrap_or_else(|| panic!("{ctx}: bucket[{idx}] count not str: {bucket_val}")),
            ctx,
        );
        assert_eq!(
            got_kind, exp_kind,
            "{ctx}: bucket[{idx}] boundary kind mismatch: {bucket_val}"
        );
        assert_eq!(
            got_lower.to_bits(),
            exp_lower.to_bits(),
            "{ctx}: bucket[{idx}] lower bound mismatch: {bucket_val}"
        );
        assert_eq!(
            got_upper.to_bits(),
            exp_upper.to_bits(),
            "{ctx}: bucket[{idx}] upper bound mismatch: {bucket_val}"
        );
        assert_eq!(
            got_bcount.to_bits(),
            exp_count.to_bits(),
            "{ctx}: bucket[{idx}] count mismatch: {bucket_val}"
        );
    }
}

fn parse_label_map(metric_obj: &Value, ctx: &str) -> LabelSet {
    metric_obj
        .as_object()
        .unwrap_or_else(|| panic!("{ctx}: metric labels not JSON object: {metric_obj}"))
        .iter()
        .map(|(k, v)| {
            (
                k.clone(),
                v.as_str()
                    .unwrap_or_else(|| panic!("{ctx}: label {k:?} value not string: {v}"))
                    .to_owned(),
            )
        })
        .collect()
}

fn promql_query_json(
    node: &Node,
    route: &str,
    expression: &str,
    eval_sec: i64,
    label: &str,
) -> Value {
    let reply = eventually(label, || match query(node, route, expression, eval_sec) {
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Ok((503, _)) => None,
        Ok(pair) => Some(pair),
        Err(e) => panic!("{label}: PromQL query transport error: {e}"),
    });
    assert_eq!(
        reply.0,
        200,
        "{label}: expected HTTP 200, got {} body={}",
        reply.0,
        String::from_utf8_lossy(&reply.1)
    );
    let parsed: Value = serde_json::from_slice(&reply.1).unwrap_or_else(|e| {
        panic!(
            "{label}: invalid PromQL JSON ({e}): {}",
            String::from_utf8_lossy(&reply.1)
        )
    });
    assert_eq!(parsed["status"], "success", "{label}: {parsed}");
    assert!(
        parsed.get("warnings").is_none(),
        "{label}: PromQL warnings must not be treated as clean success: {parsed}"
    );
    assert!(
        parsed.get("error").is_none(),
        "{label}: unexpected PromQL error field: {parsed}"
    );
    parsed
}

pub(crate) fn remote_read_histograms(
    node: &Node,
    route: &str,
    metric: &str,
    start_ms: i64,
    end_ms: i64,
    label: &str,
) -> BTreeMap<LabelSet, Vec<(i64, Histogram)>> {
    let req_body = encode_remote_read_request(metric, start_ms, end_ms);
    let path = format!("{route}/api/v1/read");
    let reply = eventually(label, || {
        match http_post_snappy(node, &path, RW1_CONTENT_TYPE, &req_body) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
            Ok(reply) if reply.status == 503 => None,
            Ok(reply) => Some(reply),
            Err(e) => panic!("{label}: remote read transport error: {e}"),
        }
    });
    assert_eq!(
        reply.status,
        200,
        "{label}: expected HTTP 200, got {} body={}",
        reply.status,
        String::from_utf8_lossy(&reply.body)
    );
    assert_eq!(
        reply.header("x-prometheus-remote-read-version"),
        Some("0.1.0"),
        "{label}: missing remote read version header: {:?}",
        reply.headers
    );
    decode_remote_read_histograms(&reply.body, label)
}

fn verify_metric_on_ingress(
    node: &Node,
    route: &str,
    metric: &str,
    ledger: &ConfirmedLedger,
    stage: &str,
) {
    let expected_series = ledger.metric_series(metric);
    let min_ts_ms = ledger.min_timestamp_ms();
    let max_ts_ms = ledger.max_timestamp_ms();
    // Both evaluation timestamps are intentionally distinct from every raw sample timestamp
    // (which end in .25/.5/.75 seconds) while staying well inside the 5m range / lookback window.
    let matrix_eval_sec = max_ts_ms / 1000 + 20;
    let vector_eval_sec = max_ts_ms / 1000 + 4;

    // 1. Unaggregated PromQL raw matrix selector (`<metric>[5m]`): returns raw sample timestamps
    //    and exact native histogram buckets, count, and sum for every confirmed wave.
    let matrix_label = format!("{stage} node={} raw-matrix({metric})", node.id);
    let matrix_expr = format!("{metric}[5m]");
    let matrix_resp = promql_query_json(node, route, &matrix_expr, matrix_eval_sec, &matrix_label);
    assert_eq!(
        matrix_resp["data"]["resultType"], "matrix",
        "{matrix_label}: {matrix_resp}"
    );
    let matrix_rows = matrix_resp["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{matrix_label}: missing result array: {matrix_resp}"));
    let mut seen_matrix: BTreeSet<LabelSet> = BTreeSet::new();
    for row in matrix_rows {
        let labels = parse_label_map(&row["metric"], &matrix_label);
        assert!(
            seen_matrix.insert(labels.clone()),
            "{matrix_label}: duplicate series {labels:?}"
        );
        assert!(
            row.get("values").is_none(),
            "{matrix_label}: native histogram series must not degrade to float values: {row}"
        );
        let expected_points = expected_series
            .get(&labels)
            .unwrap_or_else(|| panic!("{matrix_label}: unexpected unconfirmed series {labels:?}"));
        let got_points = row["histograms"]
            .as_array()
            .unwrap_or_else(|| panic!("{matrix_label}: missing histograms array in {row}"));
        assert_eq!(
            got_points.len(),
            expected_points.len(),
            "{matrix_label}: point count mismatch for {labels:?}: got={got_points:?}"
        );
        for (idx, (point, (expected_ts_ms, expected_hist))) in
            got_points.iter().zip(expected_points).enumerate()
        {
            let tuple = point
                .as_array()
                .unwrap_or_else(|| panic!("{matrix_label}: point[{idx}] not tuple: {point}"));
            assert_eq!(tuple.len(), 2, "{matrix_label}: point[{idx}] len != 2");
            let got_ts_sec = tuple[0]
                .as_f64()
                .unwrap_or_else(|| panic!("{matrix_label}: point[{idx}] ts not f64: {point}"));
            let expected_ts_sec = *expected_ts_ms as f64 / 1000.0;
            assert_eq!(
                got_ts_sec.to_bits(),
                expected_ts_sec.to_bits(),
                "{matrix_label}: point[{idx}] raw timestamp mismatch for {labels:?}: got={got_ts_sec} expected={expected_ts_sec}"
            );
            assert_ne!(
                got_ts_sec, matrix_eval_sec as f64,
                "{matrix_label}: raw matrix must return sample timestamp, not eval timestamp"
            );
            assert_json_histogram_matches(
                &tuple[1],
                expected_hist,
                &format!("{matrix_label} series={labels:?} point[{idx}]"),
            );
        }
    }
    assert_eq!(
        seen_matrix.len(),
        expected_series.len(),
        "{matrix_label}: missing series from raw matrix (seen={} expected={})",
        seen_matrix.len(),
        expected_series.len()
    );

    // 2. Unaggregated PromQL instant vector (`<metric>`) + `timestamp(<metric>)` raw-time proof:
    //    verifies that the instant vector carries the PromQL evaluation timestamp while matching
    //    the latest confirmed native buckets/count/sum, and `timestamp(<metric>)` corroborates the
    //    distinct raw sample timestamp of every series.
    let vector_label = format!("{stage} node={} instant-vector({metric})", node.id);
    let vector_resp = promql_query_json(node, route, metric, vector_eval_sec, &vector_label);
    assert_eq!(
        vector_resp["data"]["resultType"], "vector",
        "{vector_label}: {vector_resp}"
    );
    let vector_rows = vector_resp["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{vector_label}: missing result array: {vector_resp}"));
    let mut seen_vector: BTreeSet<LabelSet> = BTreeSet::new();
    for row in vector_rows {
        let labels = parse_label_map(&row["metric"], &vector_label);
        assert!(
            seen_vector.insert(labels.clone()),
            "{vector_label}: duplicate series {labels:?}"
        );
        assert!(
            row.get("value").is_none(),
            "{vector_label}: native histogram vector must not emit float value: {row}"
        );
        let expected_points = expected_series
            .get(&labels)
            .unwrap_or_else(|| panic!("{vector_label}: unexpected unconfirmed series {labels:?}"));
        let &(latest_ts_ms, ref latest_hist) = expected_points.last().unwrap();
        let tuple = row["histogram"]
            .as_array()
            .unwrap_or_else(|| panic!("{vector_label}: missing histogram tuple in {row}"));
        assert_eq!(tuple.len(), 2, "{vector_label}: histogram tuple len != 2");
        assert_eq!(
            tuple[0].as_i64(),
            Some(vector_eval_sec),
            "{vector_label}: instant vector timestamp should be eval time {vector_eval_sec}, got {}",
            tuple[0]
        );
        assert_ne!(
            vector_eval_sec as f64,
            latest_ts_ms as f64 / 1000.0,
            "{vector_label}: test eval time must differ from raw sample time"
        );
        assert_json_histogram_matches(
            &tuple[1],
            latest_hist,
            &format!("{vector_label} series={labels:?}"),
        );
    }
    assert_eq!(
        seen_vector.len(),
        expected_series.len(),
        "{vector_label}: missing series from instant vector"
    );

    let ts_label = format!("{stage} node={} timestamp({metric})", node.id);
    let ts_expr = format!("timestamp({metric})");
    let ts_resp = promql_query_json(node, route, &ts_expr, vector_eval_sec, &ts_label);
    assert_eq!(
        ts_resp["data"]["resultType"], "vector",
        "{ts_label}: {ts_resp}"
    );
    let expected_ts_by_stripped: BTreeMap<LabelSet, i64> = expected_series
        .iter()
        .map(|(labels, points)| {
            let mut stripped = labels.clone();
            stripped.remove("__name__");
            (stripped, points.last().unwrap().0)
        })
        .collect();
    assert_eq!(
        expected_ts_by_stripped.len(),
        expected_series.len(),
        "{ts_label}: non-__name__ labels must uniquely identify every series"
    );
    let ts_rows = ts_resp["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{ts_label}: missing result array: {ts_resp}"));
    let mut seen_ts: BTreeSet<LabelSet> = BTreeSet::new();
    for row in ts_rows {
        let stripped = parse_label_map(&row["metric"], &ts_label);
        assert!(
            !stripped.contains_key("__name__"),
            "{ts_label}: timestamp() must drop __name__: {row}"
        );
        assert!(
            seen_ts.insert(stripped.clone()),
            "{ts_label}: duplicate series {stripped:?}"
        );
        let expected_ts_ms = *expected_ts_by_stripped
            .get(&stripped)
            .unwrap_or_else(|| panic!("{ts_label}: unexpected series {stripped:?}"));
        let tuple = row["value"]
            .as_array()
            .unwrap_or_else(|| panic!("{ts_label}: missing value tuple in {row}"));
        assert_eq!(tuple.len(), 2, "{ts_label}: value tuple len != 2");
        assert_eq!(tuple[0].as_i64(), Some(vector_eval_sec));
        let got_raw_sec = parse_prom_number(
            tuple[1]
                .as_str()
                .unwrap_or_else(|| panic!("{ts_label}: raw timestamp value not string: {row}")),
            &ts_label,
        );
        let expected_raw_sec = expected_ts_ms as f64 / 1000.0;
        assert_eq!(
            got_raw_sec.to_bits(),
            expected_raw_sec.to_bits(),
            "{ts_label}: raw timestamp mismatch for {stripped:?}: got={got_raw_sec} expected={expected_raw_sec}"
        );
        assert_ne!(got_raw_sec, vector_eval_sec as f64);
    }
    assert_eq!(
        seen_ts.len(),
        expected_ts_by_stripped.len(),
        "{ts_label}: missing series from timestamp() corroboration"
    );

    // 3. Raw Prometheus Remote Read (`POST /api/v1/read`): corroborates exact `i64` millisecond
    //    timestamps and bit-exact `Histogram` structs (schema, zero_threshold, spans, deltas/float
    //    counts, custom_values, reset_hint, sum) directly from storage/peer wire replication.
    let rr_label = format!("{stage} node={} remote-read({metric})", node.id);
    let got_rr = remote_read_histograms(
        node,
        route,
        metric,
        min_ts_ms - 1_000,
        max_ts_ms + 1_000,
        &rr_label,
    );
    assert_eq!(
        got_rr, *expected_series,
        "{rr_label}: Remote Read native histograms diverged from confirmed ledger"
    );
}

fn assert_rejected_absent_on_ingress(
    node: &Node,
    route: &str,
    rejected_metric: &str,
    ledger: &ConfirmedLedger,
    stage: &str,
) {
    let min_ts_ms = ledger.min_timestamp_ms();
    let max_ts_ms = ledger.max_timestamp_ms();
    let eval_sec = max_ts_ms / 1000 + 20;

    let matrix_label = format!("{stage} node={} absent-matrix({rejected_metric})", node.id);
    let matrix_expr = format!("{rejected_metric}[5m]");
    let resp = promql_query_json(node, route, &matrix_expr, eval_sec, &matrix_label);
    assert_eq!(resp["data"]["resultType"], "matrix", "{matrix_label}");
    assert_eq!(
        resp["data"]["result"].as_array().unwrap().len(),
        0,
        "{matrix_label}: rejected native histogram leaked into PromQL: {resp}"
    );

    let rr_label = format!(
        "{stage} node={} absent-remote-read({rejected_metric})",
        node.id
    );
    let got_rr = remote_read_histograms(
        node,
        route,
        rejected_metric,
        min_ts_ms - 1_000,
        max_ts_ms + 60_000,
        &rr_label,
    );
    assert!(
        got_rr.is_empty(),
        "{rr_label}: rejected native histogram leaked into Remote Read: {got_rr:?}"
    );
}

pub(crate) fn verify_ledger_across_all_ingresses(
    nodes: &[Node],
    route: &str,
    ledger: &ConfirmedLedger,
    stage: &str,
) {
    for node in nodes {
        for metric in [EXP_INT_METRIC, EXP_FLOAT_METRIC, CUSTOM_RW2_METRIC] {
            verify_metric_on_ingress(node, route, metric, ledger, stage);
        }
        for rejected in [REJECTED_RW1_CUSTOM_METRIC, REJECTED_RW2_INVALID_METRIC] {
            assert_rejected_absent_on_ingress(node, route, rejected, ledger, stage);
        }
    }
}

/// Polls until all three voters agree on a leader, remain at `cluster_version == 1`, and the
/// leader's `PRESENCE` table reports `expected_max` for nodes 1..=3 (zero fixed sleeps).
fn wait_for_builds_held_at_v1(nodes: &[Node], expected_max: [u64; 3], label: &str) {
    eventually(label, || {
        let states: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        if !(1..=nodes.len() as u64).contains(&leader) {
            return None;
        }
        for (node, state) in nodes.iter().zip(&states) {
            let applied = state["raft"]["cluster_version"].as_u64()?;
            assert_eq!(
                applied, 1,
                "{label}: premature cluster_version raise to {applied} on node {}",
                node.id
            );
            if state["raft"]["leader"].as_u64() != Some(leader) {
                return None;
            }
        }
        let builds = &states[leader as usize - 1]["raft"]["builds"];
        let matches = (1..=3usize).all(|id| {
            builds[id.to_string()]["build"]["cluster_versions"]
                == json!({"min": 1, "max": expected_max[id - 1]})
        });
        matches.then_some(())
    });
    assert_eq!(applied_versions(nodes).unwrap(), [1, 1, 1]);
}

pub(crate) fn write_native_wave(
    rw1_ingress: &Node,
    rw2_ingress: &Node,
    route: &str,
    wave: u64,
    phase: &str,
    timestamp_ms: i64,
    ledger: &mut ConfirmedLedger,
) {
    let exp_cont_labels = [
        ("__name__", EXP_INT_METRIC),
        ("kind", "continuous"),
        ("stream", "exp_int"),
        ("tenant_tag", "alpha"),
    ];
    let exp_phase_labels = [
        ("__name__", EXP_INT_METRIC),
        ("kind", "phase_only"),
        ("phase", phase),
        ("stream", "exp_int"),
    ];
    let float_cont_labels = [
        ("__name__", EXP_FLOAT_METRIC),
        ("kind", "continuous"),
        ("stream", "exp_float"),
        ("tenant_tag", "beta"),
    ];
    let rw1_entries = [
        (
            &exp_cont_labels[..],
            timestamp_ms,
            exp_int_histogram(wave, 0),
        ),
        (
            &exp_phase_labels[..],
            timestamp_ms,
            exp_int_histogram(wave, 1),
        ),
        (
            &float_cont_labels[..],
            timestamp_ms,
            exp_float_histogram(wave),
        ),
    ];
    write_rw1_confirmed(
        rw1_ingress,
        route,
        &rw1_entries,
        ledger,
        &format!(
            "wave-{wave} ({phase}) RW1 native histograms via node {}",
            rw1_ingress.id
        ),
    );

    let custom_cont_labels = [
        ("__name__", CUSTOM_RW2_METRIC),
        ("kind", "continuous"),
        ("stream", "custom_rw2"),
        ("tenant_tag", "gamma"),
    ];
    let custom_phase_labels = [
        ("__name__", CUSTOM_RW2_METRIC),
        ("kind", "phase_only"),
        ("phase", phase),
        ("stream", "custom_rw2"),
    ];
    let rw2_entries = [
        (
            &custom_cont_labels[..],
            timestamp_ms,
            custom_rw2_histogram(wave, 0),
        ),
        (
            &custom_phase_labels[..],
            timestamp_ms,
            custom_rw2_histogram(wave, 1),
        ),
    ];
    write_rw2_confirmed(
        rw2_ingress,
        route,
        &rw2_entries,
        ledger,
        &format!(
            "wave-{wave} ({phase}) RW2 custom native histograms via node {}",
            rw2_ingress.id
        ),
    );
}

#[test]
fn tablet_product_native_histograms_survive_rolling_upgrade_rollback_and_cold_restart() {
    // Anchor concrete expected native bucket boundaries for wave 0 before running processes,
    // ensuring our JSON matcher verifies exact boundary inclusivity codes, bounds, and counts.
    assert_eq!(
        expected_json_buckets(&exp_int_histogram(0, 0)),
        vec![
            (1, -1.0, -0.5, 1.0),
            (3, -0.25, 0.25, 2.0),
            (0, 0.5, 1.0, 3.0),
            (0, 1.0, 2.0, 5.0),
            (0, 4.0, 8.0, 1.0),
        ]
    );
    assert_eq!(
        expected_json_buckets(&custom_rw2_histogram(0, 0)),
        vec![
            (3, f64::NEG_INFINITY, 0.5, 2.0),
            (0, 0.5, 2.0, 6.0),
            (0, 10.0, f64::INFINITY, 1.0),
        ]
    );

    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = start_storage_cluster(
        temp.path(),
        json!({
            "cluster": "native-hist-upgrade",
            "route_key_shared_k": {(ROUTE_NAME): 32}
        }),
        3,
        TABLETS,
    );
    ready(&nodes);
    assert_eq!(
        eventually("initial cluster versions [1, 1, 1]", || {
            applied_versions(&nodes)
        }),
        [1, 1, 1]
    );
    wait_for_dual_coverage(&nodes[0], "initial RF=2 coverage");
    ensure_route(&nodes[0], ROUTE);

    let mut ledger = ConfirmedLedger::default();

    // Stage 0: Pre-upgrade (all three nodes on v1, cluster_version = 1).
    write_native_wave(
        &nodes[0],
        &nodes[1],
        ROUTE,
        0,
        "pre_upgrade",
        TIME_MS + 1_250,
        &mut ledger,
    );
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage0-pre-upgrade");

    // Stage 1: Mixed-version first step (node 1 upgraded to NEXT, nodes 2 and 3 still on v1).
    stop(&mut nodes[0]);
    start_release(&mut nodes[0], &config, Some(NEXT));
    ready(&nodes);
    wait_for_builds_held_at_v1(&nodes, [2, 1, 1], "mixed-first [2, 1, 1] held at v1");

    write_native_wave(
        &nodes[0],
        &nodes[1],
        ROUTE,
        1,
        "mixed_first",
        TIME_MS + 16_500,
        &mut ledger,
    );
    assert_rejected_rw1_custom(
        &nodes[0],
        ROUTE,
        TIME_MS + 17_250,
        "stage1 rejected RW1 custom-bucket write via NEXT node 1",
    );
    assert_eq!(applied_versions(&nodes).unwrap(), [1, 1, 1]);
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage1-mixed-first");

    // Stage 2: Pre-raise rollback (node 1 rolled back from NEXT to v1 while cluster_version = 1).
    stop(&mut nodes[0]);
    start_release(&mut nodes[0], &config, None);
    ready(&nodes);
    wait_for_builds_held_at_v1(&nodes, [1, 1, 1], "rollback [1, 1, 1] held at v1");
    verify_ledger_across_all_ingresses(
        &nodes,
        ROUTE,
        &ledger,
        "stage2-after-rollback-before-write",
    );

    write_native_wave(
        &nodes[2],
        &nodes[0],
        ROUTE,
        2,
        "after_rollback",
        TIME_MS + 31_750,
        &mut ledger,
    );
    assert_rejected_rw2_invalid_counts(
        &nodes[0],
        ROUTE,
        TIME_MS + 32_500,
        "stage2 rejected RW2 invalid-count write via rolled-back v1 node 1",
    );
    assert_eq!(applied_versions(&nodes).unwrap(), [1, 1, 1]);
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage2-after-rollback-write");

    // Stage 3: Re-advance mixed upgrade (nodes 1 and 2 on NEXT, node 3 still holding v1).
    for index in 0..2 {
        stop(&mut nodes[index]);
        start_release(&mut nodes[index], &config, Some(NEXT));
        ready(&nodes);
    }
    wait_for_builds_held_at_v1(&nodes, [2, 2, 1], "mixed-second [2, 2, 1] held at v1");

    write_native_wave(
        &nodes[2],
        &nodes[1],
        ROUTE,
        3,
        "mixed_second",
        TIME_MS + 47_250,
        &mut ledger,
    );
    assert_eq!(applied_versions(&nodes).unwrap(), [1, 1, 1]);
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage3-mixed-second");

    // Stage 4: Final node upgrade raises cluster_version to 2 everywhere.
    stop(&mut nodes[2]);
    start_release(&mut nodes[2], &config, Some(NEXT));
    ready(&nodes);
    eventually("cluster version 2 everywhere", || {
        (applied_versions(&nodes)? == [2, 2, 2]).then_some(())
    });
    wait_for_next_dual_coverage(&nodes[0], "RF=2 dual coverage after cluster_version raise");
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage4-post-raise-before-write");

    write_native_wave(
        &nodes[1],
        &nodes[2],
        ROUTE,
        4,
        "post_raise",
        TIME_MS + 62_500,
        &mut ledger,
    );
    assert_rejected_rw1_custom(
        &nodes[2],
        ROUTE,
        TIME_MS + 63_250,
        "stage4 rejected RW1 custom-bucket write at cluster_version 2",
    );
    assert_rejected_rw2_invalid_counts(
        &nodes[1],
        ROUTE,
        TIME_MS + 63_750,
        "stage4 rejected RW2 invalid-count write at cluster_version 2",
    );
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage4-post-raise-write");

    // Post-raise rollback boundary: starting v1 on a raised cluster_version=2 disk must exit
    // non-zero naming the version mismatch, leaving the disk intact when restarted on NEXT.
    stop(&mut nodes[1]);
    start_release(&mut nodes[1], &config, None);
    let refusal_exit = nodes[1].child.take().unwrap().wait().unwrap();
    assert!(
        !refusal_exit.success(),
        "v1 must refuse to start on a cluster_version=2 disk"
    );
    let restart_log = fs::read_to_string(nodes[1].dir.join("restart.log")).unwrap();
    assert!(
        restart_log.contains(DISK_VERSION_REFUSAL),
        "expected disk version refusal in restart.log:\n{restart_log}"
    );
    start_release(&mut nodes[1], &config, Some(NEXT));
    ready(&nodes);
    wait_for_next_dual_coverage(&nodes[0], "RF=2 dual coverage before full cold restart");

    // Stage 5: Full-cluster same-disk cold restart (stop followers first, then leader, verify all
    // processes are down, then cold-start all three on their preserved disks at NEXT).
    let pre_stop_leader = eventually("leader before full cold restart", || {
        nodes[0].status().ok()?["raft"]["leader"].as_u64()
    });
    let pre_stop_pids: BTreeMap<u64, u64> = nodes
        .iter()
        .map(|node| {
            let pid = node.status().unwrap()["storage"]["pid"].as_u64().unwrap();
            (node.id, pid)
        })
        .collect();
    let mut stop_order: Vec<usize> = (0..nodes.len())
        .filter(|&i| nodes[i].id != pre_stop_leader)
        .collect();
    stop_order.push((pre_stop_leader - 1) as usize);
    for idx in stop_order {
        stop(&mut nodes[idx]);
    }
    for node in &nodes {
        assert!(
            node.child.is_none(),
            "node {} child handle must be cleared after planned stop",
            node.id
        );
        assert!(
            node.status().is_err(),
            "stopped node {} must be unreachable before cold restart",
            node.id
        );
    }

    for node in &mut nodes {
        start_release(node, &config, Some(NEXT));
    }
    ready(&nodes);
    eventually(
        "cluster version 2 everywhere after full cold restart",
        || (applied_versions(&nodes)? == [2, 2, 2]).then_some(()),
    );
    wait_for_next_dual_coverage(&nodes[0], "RF=2 dual coverage after full cold restart");
    for node in &nodes {
        let restarted_pid = node.status().unwrap()["storage"]["pid"].as_u64().unwrap();
        assert_ne!(
            restarted_pid, pre_stop_pids[&node.id],
            "cold-restarted node {} must run as a fresh OS process",
            node.id
        );
    }
    verify_ledger_across_all_ingresses(
        &nodes,
        ROUTE,
        &ledger,
        "stage5-after-cold-restart-before-write",
    );

    // Final write after full same-disk cold restart proves the recovered cluster stays writable
    // and consistent for both RW1 and RW2 native histograms across all six waves.
    write_native_wave(
        &nodes[2],
        &nodes[0],
        ROUTE,
        5,
        "post_cold_restart",
        TIME_MS + 77_750,
        &mut ledger,
    );
    verify_ledger_across_all_ingresses(&nodes, ROUTE, &ledger, "stage5-after-cold-restart-write");

    // Confirm the continuously appended series accumulated all 6 distinct waves per metric.
    for metric in [EXP_INT_METRIC, EXP_FLOAT_METRIC, CUSTOM_RW2_METRIC] {
        let continuous_points = ledger
            .metric_series(metric)
            .iter()
            .find(|(labels, _)| labels.get("kind").map(String::as_str) == Some("continuous"))
            .unwrap_or_else(|| panic!("missing continuous series for {metric}"))
            .1;
        assert_eq!(
            continuous_points.len(),
            6,
            "continuous series for {metric} must span all 6 lifecycle waves"
        );
    }
}
