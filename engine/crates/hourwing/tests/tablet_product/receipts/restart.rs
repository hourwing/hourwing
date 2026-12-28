// SPDX-License-Identifier: Apache-2.0
//! Item-by-item post-restart reconciliation of partially accepted Remote Write 2.0
//! float samples, native histograms, and exemplars after an HTTP 429 quota rejection
//! (`HOURWING-PLAN.md` §2.1 `v1.0` `M1-G7` confirmed-write recovery & formal compatibility
//! policy, item 225).
//!
//! Scope and verification boundaries:
//! - Runs a local three-process RF=2 cluster (`start_nodes`) and performs a full three-node
//!   same-disk restart (`kill()` + `start(&config, false)`). Local same-disk restart does NOT
//!   substitute for true power-loss or multi-host testing and does NOT claim a formal `M1-G7`
//!   gate pass.
//! - Distinguishes the three `X-Prometheus-Remote-Write-*-Written` HTTP 429 receipt totals from
//!   the exact persisted record set: the headers only report accepted counts and never identify
//!   which series IDs succeeded. This test never infers accepted IDs from header counts or fixed
//!   shard order; instead, it sends the mixed RW2 batch **once** (no pre-restart resend masking
//!   loss), constructs the exact pre-restart ledger from cross-ingress-consistent raw readback
//!   validated as a strict subset of the 64-series input batch, verifies RF=2 dual-replica
//!   watermarks on every touched tablet, and after full same-disk restart verifies exact set
//!   equality across all three ingresses.
//! - Raw Remote Read (`POST /r/limited/api/v1/read`, `SAMPLES`) verifies bit-exact `f64` values,
//!   exact `i64` millisecond timestamps, and complete `hourwing_remote::Histogram` models
//!   (schema, `zero_threshold`, `sum`, `reset_hint`, positive/negative spans, counts, and
//!   resolved buckets). PromQL raw range matrix (`temperature[60s]`, `request_duration[60s]`)
//!   and `/api/v1/query_exemplars` independently corroborate millisecond original timestamps,
//!   values, explicit bucket arrays, and exemplar labels/values with zero warnings.

use super::*;
use hourwing_remote::{for_each_series, histogram::Span, snappy_decompress, SeriesBuf};

#[path = "restart/restore.rs"]
mod restore;

type LabelMap = BTreeMap<String, String>;
type RemoteSeriesPoints = (Vec<Sample>, Vec<(i64, Histogram)>);
type RemoteSeriesMap = BTreeMap<LabelMap, RemoteSeriesPoints>;

const LIMITED_ROUTE: &str = "/r/limited";
const OTHER_ROUTE: &str = "/r/other";
const CONTROL_METRIC: &str = "control_probe";
const CONTROL_ID: &str = "ctrl";
const CONTROL_VALUE: f64 = 19.5;
const TOTAL_SERIES: u8 = 64;
const HALF_SERIES: usize = 32;

#[derive(Clone, Copy)]
enum MatcherKind {
    Eq = 0,
    Re = 2,
}

#[derive(Clone, Copy)]
struct ReadWindow {
    start_ms: i64,
    end_ms: i64,
    start_sec: i64,
    end_sec: i64,
    eval_sec: i64,
    control_ts_ms: i64,
}

struct ExpectedFloat {
    timestamp_ms: i64,
    value: f64,
}

struct ExpectedHistogram {
    timestamp_ms: i64,
    histogram: Histogram,
}

struct ExpectedExemplar {
    labels: LabelMap,
    timestamp_ms: i64,
    value: f64,
}

struct InputBatch {
    floats: BTreeMap<LabelMap, ExpectedFloat>,
    histograms: BTreeMap<LabelMap, ExpectedHistogram>,
    float_exemplars: BTreeMap<LabelMap, ExpectedExemplar>,
    histogram_exemplars: BTreeMap<LabelMap, ExpectedExemplar>,
}

#[derive(Debug, PartialEq, Eq)]
struct ObservedFloat {
    timestamp_ms: i64,
    value_bits: u64,
}

#[derive(Debug, PartialEq)]
struct ObservedHistogram {
    timestamp_ms: i64,
    histogram: Histogram,
}

#[derive(Debug, PartialEq, Eq)]
struct ObservedBucket {
    boundaries: u64,
    lower_bits: u64,
    upper_bits: u64,
    count_bits: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct ObservedMatrixHistogram {
    timestamp_ms: i64,
    count_bits: u64,
    sum_bits: u64,
    buckets: Vec<ObservedBucket>,
}

#[derive(Debug, PartialEq, Eq)]
struct ObservedExemplar {
    labels: LabelMap,
    timestamp_ms: i64,
    value_bits: u64,
}

#[derive(Debug, PartialEq)]
struct IngressLedger {
    remote_floats: BTreeMap<LabelMap, ObservedFloat>,
    remote_histograms: BTreeMap<LabelMap, ObservedHistogram>,
    matrix_floats: BTreeMap<LabelMap, ObservedFloat>,
    matrix_histograms: BTreeMap<LabelMap, ObservedMatrixHistogram>,
    float_exemplars: BTreeMap<LabelMap, ObservedExemplar>,
    histogram_exemplars: BTreeMap<LabelMap, ObservedExemplar>,
}

fn sample_timestamp(base_ms: i64, index: u8) -> i64 {
    base_ms + i64::from(index) * 17 + 123
}

fn sample_value(index: u8) -> f64 {
    f64::from(index + 1) + 0.25
}

fn exemplar_timestamp(base_ms: i64, index: u8) -> i64 {
    sample_timestamp(base_ms, index) + 5
}

fn exemplar_value(index: u8) -> f64 {
    f64::from(index + 1) * 0.5 + 0.125
}

/// Builds a distinct, valid native histogram per odd series with non-empty negative, zero,
/// and multi-span positive buckets whose schema-0 bounds are exact dyadic floats.
fn histogram_for(index: u8) -> Histogram {
    let k = u64::from(index) + 1;
    // Positive buckets at indices 1, 2, 5 => counts (k+1), (k+3), (k+2); sum = 3k + 6.
    // Negative bucket at index 1 => count 2. Zero bucket => count k. Total = 4k + 8.
    let histogram = Histogram {
        schema: 0,
        zero_threshold: 0.25,
        sum: (k as f64) * 3.5 + 0.75,
        reset_hint: ResetHint::No,
        positive_spans: vec![
            Span {
                offset: 1,
                length: 2,
            },
            Span {
                offset: 2,
                length: 1,
            },
        ],
        negative_spans: vec![Span {
            offset: 1,
            length: 1,
        }],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 4 * k + 8,
            zero_count: k,
            positive_deltas: vec![(k + 1) as i64, 2, -1],
            negative_deltas: vec![2],
        },
    };
    histogram
        .validate()
        .expect("constructed native histogram must be valid");
    histogram
}

fn build_input_batch(base_ms: i64) -> InputBatch {
    let mut floats = BTreeMap::new();
    let mut histograms = BTreeMap::new();
    let mut float_exemplars = BTreeMap::new();
    let mut histogram_exemplars = BTreeMap::new();
    for index in 0..TOTAL_SERIES {
        let job = format!("line-{index}");
        let metric = if index % 2 == 0 {
            "temperature"
        } else {
            "request_duration"
        };
        let series_labels = BTreeMap::from([
            ("__name__".to_owned(), metric.to_owned()),
            ("job".to_owned(), job.clone()),
        ]);
        let ex = ExpectedExemplar {
            labels: BTreeMap::from([("trace_id".to_owned(), job)]),
            timestamp_ms: exemplar_timestamp(base_ms, index),
            value: exemplar_value(index),
        };
        if index % 2 == 0 {
            assert!(floats
                .insert(
                    series_labels.clone(),
                    ExpectedFloat {
                        timestamp_ms: sample_timestamp(base_ms, index),
                        value: sample_value(index),
                    },
                )
                .is_none());
            assert!(float_exemplars.insert(series_labels, ex).is_none());
        } else {
            assert!(histograms
                .insert(
                    series_labels.clone(),
                    ExpectedHistogram {
                        timestamp_ms: sample_timestamp(base_ms, index),
                        histogram: histogram_for(index),
                    },
                )
                .is_none());
            assert!(histogram_exemplars.insert(series_labels, ex).is_none());
        }
    }
    assert_eq!(floats.len(), HALF_SERIES);
    assert_eq!(histograms.len(), HALF_SERIES);
    assert_eq!(float_exemplars.len(), HALF_SERIES);
    assert_eq!(histogram_exemplars.len(), HALF_SERIES);
    InputBatch {
        floats,
        histograms,
        float_exemplars,
        histogram_exemplars,
    }
}

fn encode_remote_read_request(
    start_ms: i64,
    end_ms: i64,
    matchers: &[(&str, MatcherKind, &str)],
) -> Vec<u8> {
    let mut query = Vec::new();
    query.push(0x08);
    push_varint(&mut query, start_ms as u64);
    query.push(0x10);
    push_varint(&mut query, end_ms as u64);
    for &(name, kind, value) in matchers {
        let mut matcher = Vec::new();
        matcher.push(0x08);
        matcher.push(kind as u8);
        matcher.push(0x12);
        push_varint(&mut matcher, name.len() as u64);
        matcher.extend_from_slice(name.as_bytes());
        matcher.push(0x1a);
        push_varint(&mut matcher, value.len() as u64);
        matcher.extend_from_slice(value.as_bytes());
        query.push(0x1a);
        push_varint(&mut query, matcher.len() as u64);
        query.extend_from_slice(&matcher);
    }
    let mut request = Vec::new();
    request.push(0x0a);
    push_varint(&mut request, query.len() as u64);
    request.extend_from_slice(&query);
    // Explicitly request SAMPLES (enum value 0).
    request.extend_from_slice(&[0x10, 0x00]);
    request
}

fn read_varint(buf: &[u8], pos: &mut usize, context: &str) -> u64 {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let &byte = buf
            .get(*pos)
            .unwrap_or_else(|| panic!("{context}: truncated varint at offset {}", *pos));
        *pos += 1;
        assert!(
            !(shift == 63 && byte > 1),
            "{context}: varint overflow at offset {}",
            *pos
        );
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return value;
        }
        shift += 7;
        assert!(shift <= 63, "{context}: varint exceeded 10 bytes");
    }
}

fn decode_single_query_result<'a>(raw: &'a [u8], context: &str) -> &'a [u8] {
    let mut pos = 0usize;
    let mut results = Vec::new();
    while pos < raw.len() {
        let key = read_varint(raw, &mut pos, context);
        assert_eq!(
            key, 0x0a,
            "{context}: unexpected ReadResponse field key 0x{key:x}"
        );
        let len = usize::try_from(read_varint(raw, &mut pos, context))
            .unwrap_or_else(|err| panic!("{context}: QueryResult length overflow: {err}"));
        let end = pos
            .checked_add(len)
            .unwrap_or_else(|| panic!("{context}: QueryResult end overflow"));
        assert!(
            end <= raw.len(),
            "{context}: truncated QueryResult (need {end}, have {})",
            raw.len()
        );
        results.push(&raw[pos..end]);
        pos = end;
    }
    assert_eq!(
        results.len(),
        1,
        "{context}: expected exactly 1 QueryResult, got {}",
        results.len()
    );
    results[0]
}

fn remote_read_series(
    node: &Node,
    route: &str,
    start_ms: i64,
    end_ms: i64,
    matchers: &[(&str, MatcherKind, &str)],
    stage: &str,
) -> RemoteSeriesMap {
    let raw_req = encode_remote_read_request(start_ms, end_ms, matchers);
    let compressed = snappy_compress(&raw_req);
    let path = format!("{route}/api/v1/read");
    let context = format!("{stage} remote_read node={} route={route}", node.id);
    let (status, body) = after_takeover(&context, || node.http("POST", &path, &compressed));
    assert_eq!(
        status,
        200,
        "{context}: HTTP {status} {}",
        String::from_utf8_lossy(&body)
    );
    let mut raw = Vec::new();
    snappy_decompress(&body, 16 << 20, &mut raw)
        .unwrap_or_else(|err| panic!("{context}: snappy decompress failed: {err}"));
    let query_result = decode_single_query_result(&raw, &context);
    let mut scratch = SeriesBuf::default();
    let mut out = BTreeMap::new();
    for_each_series(query_result, &mut scratch, |series| {
        assert!(
            series.exemplars.is_empty(),
            "{context}: unexpected exemplars in Remote Read SAMPLES reply"
        );
        let mut labels = LabelMap::new();
        for label in &series.labels {
            let name = std::str::from_utf8(label.name)
                .unwrap_or_else(|err| panic!("{context}: non-UTF-8 label name: {err}"))
                .to_owned();
            let value = std::str::from_utf8(label.value)
                .unwrap_or_else(|err| panic!("{context}: non-UTF-8 label value: {err}"))
                .to_owned();
            assert!(
                labels.insert(name.clone(), value).is_none(),
                "{context}: duplicate label {name:?} in series"
            );
        }
        assert!(
            out.insert(
                labels.clone(),
                (series.samples.clone(), series.histograms.clone()),
            )
            .is_none(),
            "{context}: duplicate series in Remote Read response: {labels:?}"
        );
        Ok(())
    })
    .unwrap_or_else(|err| panic!("{context}: decode QueryResult failed: {err}"));
    out
}

fn parse_wire_timestamp_ms(value: &Value, context: &str) -> i64 {
    let secs = value
        .as_f64()
        .unwrap_or_else(|| panic!("{context}: expected numeric timestamp, got {value}"));
    let ms = (secs * 1000.0).round();
    assert!(
        (secs * 1000.0 - ms).abs() < 1e-3,
        "{context}: timestamp {value} is not millisecond-exact"
    );
    ms as i64
}

fn parse_f64_str(value: &Value, context: &str) -> f64 {
    let text = value
        .as_str()
        .unwrap_or_else(|| panic!("{context}: expected numeric string, got {value}"));
    text.parse::<f64>()
        .unwrap_or_else(|err| panic!("{context}: invalid float string {text:?}: {err}"))
}

fn parse_label_map(value: &Value, context: &str) -> LabelMap {
    let object = value
        .as_object()
        .unwrap_or_else(|| panic!("{context}: expected label object, got {value}"));
    let mut labels = LabelMap::new();
    for (k, v) in object {
        let val = v
            .as_str()
            .unwrap_or_else(|| panic!("{context}: non-string label {k}={v}"));
        assert!(
            labels.insert(k.clone(), val.to_owned()).is_none(),
            "{context}: duplicate label {k:?}"
        );
    }
    labels
}

fn query_raw_matrix(
    node: &Node,
    route: &str,
    expression: &str,
    eval_sec: i64,
    stage: &str,
) -> Vec<Value> {
    let context = format!(
        "{stage} matrix node={} route={route} expr={expression}",
        node.id
    );
    let (status, body) = after_takeover(&context, || query(node, route, expression, eval_sec));
    assert_eq!(
        status,
        200,
        "{context}: HTTP {status} {}",
        String::from_utf8_lossy(&body)
    );
    let reply: Value = serde_json::from_slice(&body)
        .unwrap_or_else(|err| panic!("{context}: invalid JSON: {err}"));
    assert_eq!(reply["status"], "success", "{context}: {reply}");
    assert!(
        reply.get("warnings").is_none(),
        "{context}: unexpected warnings in matrix reply: {reply}"
    );
    assert_eq!(reply["data"]["resultType"], "matrix", "{context}: {reply}");
    reply["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{context}: missing data.result array: {reply}"))
        .clone()
}

fn read_matrix_floats(
    node: &Node,
    route: &str,
    eval_sec: i64,
    stage: &str,
) -> BTreeMap<LabelMap, ObservedFloat> {
    let rows = query_raw_matrix(node, route, "temperature[60s]", eval_sec, stage);
    let context = format!("{stage} matrix_floats node={}", node.id);
    let mut out = BTreeMap::new();
    for row in rows {
        let labels = parse_label_map(&row["metric"], &context);
        assert!(
            row.get("histograms").is_none(),
            "{context}: unexpected histograms on float series {labels:?}: {row}"
        );
        let points = row["values"]
            .as_array()
            .unwrap_or_else(|| panic!("{context}: missing values for {labels:?}: {row}"));
        assert_eq!(
            points.len(),
            1,
            "{context}: expected exactly 1 sample for {labels:?}, got {points:?}"
        );
        let ts = parse_wire_timestamp_ms(&points[0][0], &context);
        let val = parse_f64_str(&points[0][1], &context);
        assert!(
            out.insert(
                labels.clone(),
                ObservedFloat {
                    timestamp_ms: ts,
                    value_bits: val.to_bits(),
                },
            )
            .is_none(),
            "{context}: duplicate float series in matrix: {labels:?}"
        );
    }
    out
}

fn expected_matrix_histogram(timestamp_ms: i64, histogram: &Histogram) -> ObservedMatrixHistogram {
    let buckets = histogram
        .buckets()
        .into_iter()
        .filter(|bucket| {
            !bucket.lower_inclusive
                || !bucket.upper_inclusive
                || histogram.uses_custom_buckets()
                || bucket.count > 0.0
        })
        .map(|bucket| ObservedBucket {
            boundaries: match (bucket.lower_inclusive, bucket.upper_inclusive) {
                (false, true) => 0,
                (true, false) => 1,
                (false, false) => 2,
                (true, true) => 3,
            },
            lower_bits: bucket.lower.to_bits(),
            upper_bits: bucket.upper.to_bits(),
            count_bits: bucket.count.to_bits(),
        })
        .collect();
    ObservedMatrixHistogram {
        timestamp_ms,
        count_bits: histogram.count().to_bits(),
        sum_bits: histogram.sum.to_bits(),
        buckets,
    }
}

fn read_matrix_histograms(
    node: &Node,
    route: &str,
    eval_sec: i64,
    stage: &str,
) -> BTreeMap<LabelMap, ObservedMatrixHistogram> {
    let rows = query_raw_matrix(node, route, "request_duration[60s]", eval_sec, stage);
    let context = format!("{stage} matrix_histograms node={}", node.id);
    let mut out = BTreeMap::new();
    for row in rows {
        let labels = parse_label_map(&row["metric"], &context);
        assert!(
            row.get("values").is_none(),
            "{context}: unexpected float values on histogram series {labels:?}: {row}"
        );
        let points = row["histograms"]
            .as_array()
            .unwrap_or_else(|| panic!("{context}: missing histograms for {labels:?}: {row}"));
        assert_eq!(
            points.len(),
            1,
            "{context}: expected exactly 1 histogram for {labels:?}, got {points:?}"
        );
        let ts = parse_wire_timestamp_ms(&points[0][0], &context);
        let body = &points[0][1];
        let count = parse_f64_str(&body["count"], &context);
        let sum = parse_f64_str(&body["sum"], &context);
        let raw_buckets = body["buckets"]
            .as_array()
            .unwrap_or_else(|| panic!("{context}: missing buckets for {labels:?}: {body}"));
        assert!(
            !raw_buckets.is_empty(),
            "{context}: empty buckets array for {labels:?}: {body}"
        );
        let mut buckets = Vec::with_capacity(raw_buckets.len());
        for entry in raw_buckets {
            let items = entry
                .as_array()
                .unwrap_or_else(|| panic!("{context}: malformed bucket entry: {entry}"));
            assert_eq!(items.len(), 4, "{context}: malformed bucket tuple: {entry}");
            buckets.push(ObservedBucket {
                boundaries: items[0]
                    .as_u64()
                    .unwrap_or_else(|| panic!("{context}: non-integer bucket boundary: {entry}")),
                lower_bits: parse_f64_str(&items[1], &context).to_bits(),
                upper_bits: parse_f64_str(&items[2], &context).to_bits(),
                count_bits: parse_f64_str(&items[3], &context).to_bits(),
            });
        }
        assert!(
            out.insert(
                labels.clone(),
                ObservedMatrixHistogram {
                    timestamp_ms: ts,
                    count_bits: count.to_bits(),
                    sum_bits: sum.to_bits(),
                    buckets,
                },
            )
            .is_none(),
            "{context}: duplicate histogram series in matrix: {labels:?}"
        );
    }
    out
}

fn read_exemplars(
    node: &Node,
    route: &str,
    metric: &str,
    start_sec: i64,
    end_sec: i64,
    stage: &str,
) -> BTreeMap<LabelMap, ObservedExemplar> {
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", metric)
        .append_pair("start", &start_sec.to_string())
        .append_pair("end", &end_sec.to_string())
        .finish();
    let path = format!("{route}/api/v1/query_exemplars?{qs}");
    let context = format!(
        "{stage} query_exemplars node={} route={route} metric={metric}",
        node.id
    );
    let (status, body) = after_takeover(&context, || node.http("GET", &path, &[]));
    assert_eq!(
        status,
        200,
        "{context}: HTTP {status} {}",
        String::from_utf8_lossy(&body)
    );
    let reply: Value = serde_json::from_slice(&body)
        .unwrap_or_else(|err| panic!("{context}: invalid JSON: {err}"));
    assert_eq!(reply["status"], "success", "{context}: {reply}");
    assert!(
        reply.get("warnings").is_none(),
        "{context}: unexpected warnings in query_exemplars reply: {reply}"
    );
    let rows = reply["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{context}: missing data array: {reply}"));
    let mut out = BTreeMap::new();
    for row in rows {
        let series_labels = parse_label_map(&row["seriesLabels"], &context);
        let points = row["exemplars"]
            .as_array()
            .unwrap_or_else(|| panic!("{context}: missing exemplars for {series_labels:?}: {row}"));
        assert_eq!(
            points.len(),
            1,
            "{context}: expected exactly 1 exemplar for {series_labels:?}, got {points:?}"
        );
        let ex_labels = parse_label_map(&points[0]["labels"], &context);
        let ex_value = parse_f64_str(&points[0]["value"], &context);
        let ex_ts = parse_wire_timestamp_ms(&points[0]["timestamp"], &context);
        assert!(
            out.insert(
                series_labels.clone(),
                ObservedExemplar {
                    labels: ex_labels,
                    timestamp_ms: ex_ts,
                    value_bits: ex_value.to_bits(),
                },
            )
            .is_none(),
            "{context}: duplicate series in query_exemplars: {series_labels:?}"
        );
    }
    out
}

fn collect_and_validate_ingress_ledger(
    node: &Node,
    batch: &InputBatch,
    receipt: &QuotaReceipt,
    window: ReadWindow,
    stage: &str,
) -> IngressLedger {
    let raw_floats = remote_read_series(
        node,
        LIMITED_ROUTE,
        window.start_ms,
        window.end_ms,
        &[("__name__", MatcherKind::Eq, "temperature")],
        stage,
    );
    let mut remote_floats = BTreeMap::new();
    for (labels, (samples, histograms)) in raw_floats {
        assert!(
            histograms.is_empty(),
            "{stage} node={}: unexpected histogram on float series {labels:?}",
            node.id
        );
        assert_eq!(
            samples.len(),
            1,
            "{stage} node={}: expected 1 float sample for {labels:?}, got {samples:?}",
            node.id
        );
        let expected = batch.floats.get(&labels).unwrap_or_else(|| {
            panic!(
                "{stage} node={}: unexpected float series outside input batch: {labels:?}",
                node.id
            )
        });
        let sample = samples[0];
        assert_eq!(
            sample.timestamp, expected.timestamp_ms,
            "{stage} node={}: float timestamp mismatch for {labels:?}",
            node.id
        );
        assert_eq!(
            sample.value.to_bits(),
            expected.value.to_bits(),
            "{stage} node={}: float value mismatch for {labels:?}",
            node.id
        );
        assert!(remote_floats
            .insert(
                labels,
                ObservedFloat {
                    timestamp_ms: sample.timestamp,
                    value_bits: sample.value.to_bits(),
                },
            )
            .is_none());
    }
    assert!(
        !remote_floats.is_empty(),
        "{stage} node={}: float readback must not be empty",
        node.id
    );
    assert_eq!(
        remote_floats.len(),
        receipt.samples,
        "{stage} node={}: float series count disagrees with Samples-Written header",
        node.id
    );

    let raw_histograms = remote_read_series(
        node,
        LIMITED_ROUTE,
        window.start_ms,
        window.end_ms,
        &[("__name__", MatcherKind::Eq, "request_duration")],
        stage,
    );
    let mut remote_histograms = BTreeMap::new();
    for (labels, (samples, histograms)) in raw_histograms {
        assert!(
            samples.is_empty(),
            "{stage} node={}: unexpected float sample on histogram series {labels:?}",
            node.id
        );
        assert_eq!(
            histograms.len(),
            1,
            "{stage} node={}: expected 1 histogram for {labels:?}, got {histograms:?}",
            node.id
        );
        let expected = batch.histograms.get(&labels).unwrap_or_else(|| {
            panic!(
                "{stage} node={}: unexpected histogram series outside input batch: {labels:?}",
                node.id
            )
        });
        let (ts, hist) = &histograms[0];
        assert_eq!(
            *ts, expected.timestamp_ms,
            "{stage} node={}: histogram timestamp mismatch for {labels:?}",
            node.id
        );
        assert_eq!(
            hist, &expected.histogram,
            "{stage} node={}: native histogram model mismatch for {labels:?}",
            node.id
        );
        assert_eq!(
            hist.buckets(),
            expected.histogram.buckets(),
            "{stage} node={}: native histogram resolved buckets mismatch for {labels:?}",
            node.id
        );
        assert!(remote_histograms
            .insert(
                labels,
                ObservedHistogram {
                    timestamp_ms: *ts,
                    histogram: hist.clone(),
                },
            )
            .is_none());
    }
    assert!(
        !remote_histograms.is_empty(),
        "{stage} node={}: histogram readback must not be empty",
        node.id
    );
    assert_eq!(
        remote_histograms.len(),
        receipt.histograms,
        "{stage} node={}: histogram series count disagrees with Histograms-Written header",
        node.id
    );

    // Broad sweep over /r/limited proves no extra, leaked, or fabricated series exist.
    let all_limited = remote_read_series(
        node,
        LIMITED_ROUTE,
        window.start_ms,
        window.end_ms,
        &[("__name__", MatcherKind::Re, ".+")],
        stage,
    );
    let expected_all_keys: BTreeSet<LabelMap> = remote_floats
        .keys()
        .chain(remote_histograms.keys())
        .cloned()
        .collect();
    let observed_all_keys: BTreeSet<LabelMap> = all_limited.keys().cloned().collect();
    assert_eq!(
        observed_all_keys, expected_all_keys,
        "{stage} node={}: unexpected extra or missing series in broad /r/limited Remote Read",
        node.id
    );

    // Corroborate via PromQL raw range matrix (original ms timestamps + explicit bucket arrays).
    let matrix_floats = read_matrix_floats(node, LIMITED_ROUTE, window.eval_sec, stage);
    assert_eq!(
        matrix_floats, remote_floats,
        "{stage} node={}: PromQL matrix float readback disagrees with Remote Read",
        node.id
    );

    let matrix_histograms = read_matrix_histograms(node, LIMITED_ROUTE, window.eval_sec, stage);
    let matrix_hist_keys: BTreeSet<&LabelMap> = matrix_histograms.keys().collect();
    let remote_hist_keys: BTreeSet<&LabelMap> = remote_histograms.keys().collect();
    assert_eq!(
        matrix_hist_keys, remote_hist_keys,
        "{stage} node={}: PromQL matrix histogram series set disagrees with Remote Read",
        node.id
    );
    for (labels, observed) in &matrix_histograms {
        let expected = &batch.histograms[labels];
        assert_eq!(
            *observed,
            expected_matrix_histogram(expected.timestamp_ms, &expected.histogram),
            "{stage} node={}: PromQL matrix histogram value/buckets/timestamp mismatch for {labels:?}",
            node.id
        );
    }

    // Corroborate exemplars for both float and histogram metrics.
    let float_exemplars = read_exemplars(
        node,
        LIMITED_ROUTE,
        "temperature",
        window.start_sec,
        window.end_sec,
        stage,
    );
    let histogram_exemplars = read_exemplars(
        node,
        LIMITED_ROUTE,
        "request_duration",
        window.start_sec,
        window.end_sec,
        stage,
    );
    let float_ex_keys: BTreeSet<&LabelMap> = float_exemplars.keys().collect();
    let remote_float_keys: BTreeSet<&LabelMap> = remote_floats.keys().collect();
    assert_eq!(
        float_ex_keys, remote_float_keys,
        "{stage} node={}: float exemplar series set disagrees with accepted floats",
        node.id
    );
    let hist_ex_keys: BTreeSet<&LabelMap> = histogram_exemplars.keys().collect();
    assert_eq!(
        hist_ex_keys, remote_hist_keys,
        "{stage} node={}: histogram exemplar series set disagrees with accepted histograms",
        node.id
    );
    assert_eq!(
        float_exemplars.len() + histogram_exemplars.len(),
        receipt.exemplars,
        "{stage} node={}: total exemplar count disagrees with Exemplars-Written header",
        node.id
    );
    for (labels, observed) in &float_exemplars {
        let expected = &batch.float_exemplars[labels];
        assert_eq!(
            observed.labels, expected.labels,
            "{stage} node={} {labels:?}",
            node.id
        );
        assert_eq!(
            observed.timestamp_ms, expected.timestamp_ms,
            "{stage} node={} {labels:?}",
            node.id
        );
        assert_eq!(
            observed.value_bits,
            expected.value.to_bits(),
            "{stage} node={} {labels:?}",
            node.id
        );
    }
    for (labels, observed) in &histogram_exemplars {
        let expected = &batch.histogram_exemplars[labels];
        assert_eq!(
            observed.labels, expected.labels,
            "{stage} node={} {labels:?}",
            node.id
        );
        assert_eq!(
            observed.timestamp_ms, expected.timestamp_ms,
            "{stage} node={} {labels:?}",
            node.id
        );
        assert_eq!(
            observed.value_bits,
            expected.value.to_bits(),
            "{stage} node={} {labels:?}",
            node.id
        );
    }

    // Cross-route isolation: /r/other must never see /r/limited series or exemplars,
    // and /r/other's control sample must remain isolated from /r/limited.
    let leaked_to_other = remote_read_series(
        node,
        OTHER_ROUTE,
        window.start_ms,
        window.end_ms,
        &[("__name__", MatcherKind::Re, "temperature|request_duration")],
        stage,
    );
    assert!(
        leaked_to_other.is_empty(),
        "{stage} node={}: /r/limited series leaked into /r/other: {leaked_to_other:?}",
        node.id
    );
    for metric in ["temperature", "request_duration"] {
        let leaked_ex = read_exemplars(
            node,
            OTHER_ROUTE,
            metric,
            window.start_sec,
            window.end_sec,
            stage,
        );
        assert!(
            leaked_ex.is_empty(),
            "{stage} node={}: {metric} exemplars leaked into /r/other: {leaked_ex:?}",
            node.id
        );
    }
    let other_control = remote_read_series(
        node,
        OTHER_ROUTE,
        window.start_ms,
        window.end_ms,
        &[("__name__", MatcherKind::Eq, CONTROL_METRIC)],
        stage,
    );
    let expected_control_labels = BTreeMap::from([
        ("__name__".to_owned(), CONTROL_METRIC.to_owned()),
        ("id".to_owned(), CONTROL_ID.to_owned()),
    ]);
    assert_eq!(
        other_control.len(),
        1,
        "{stage} node={}: expected exactly 1 control series on /r/other, got {other_control:?}",
        node.id
    );
    let (ctrl_samples, ctrl_hists) =
        other_control
            .get(&expected_control_labels)
            .unwrap_or_else(|| {
                panic!(
                    "{stage} node={}: missing control series on /r/other",
                    node.id
                )
            });
    assert!(ctrl_hists.is_empty());
    assert_eq!(ctrl_samples.len(), 1);
    assert_eq!(ctrl_samples[0].timestamp, window.control_ts_ms);
    assert_eq!(ctrl_samples[0].value.to_bits(), CONTROL_VALUE.to_bits());

    let leaked_control = remote_read_series(
        node,
        LIMITED_ROUTE,
        window.start_ms,
        window.end_ms,
        &[("__name__", MatcherKind::Eq, CONTROL_METRIC)],
        stage,
    );
    assert!(
        leaked_control.is_empty(),
        "{stage} node={}: /r/other control series leaked into /r/limited: {leaked_control:?}",
        node.id
    );

    IngressLedger {
        remote_floats,
        remote_histograms,
        matrix_floats,
        matrix_histograms,
        float_exemplars,
        histogram_exemplars,
    }
}

fn wait_for_converged_voters(nodes: &[Node], label: &str) {
    eventually(label, || {
        let states = nodes
            .iter()
            .map(|node| node.status().ok())
            .collect::<Option<Vec<_>>>()?;
        let leader = states.first()?["raft"]["leader"].as_u64()?;
        let term = states.first()?["raft"]["term"].as_u64()?;
        states
            .iter()
            .all(|state| {
                state["raft"]["leader"] == leader
                    && state["raft"]["term"] == term
                    && state["raft"]["catalog_version"].as_u64().unwrap_or(0) >= 2
            })
            .then_some(())
    });
}

fn register_eventually(node: &Node, route: &str) {
    eventually(&format!("register {route}"), || {
        match push(node, route, &[]) {
            Ok((503, _)) | Err(_) => None,
            Ok((status, body)) => {
                assert_eq!(status, 204, "{route}: {}", String::from_utf8_lossy(&body));
                Some(())
            }
        }
    });
}

fn snapshot_dual_watermarks(nodes: &[Node], stage: &str) -> BTreeMap<u64, u64> {
    snapshot_dual_watermarks_with(nodes, stage, || raft_disk_state(&nodes[0]))
}

fn snapshot_dual_watermarks_with(
    nodes: &[Node],
    stage: &str,
    read_raft: impl Fn() -> Value,
) -> BTreeMap<u64, u64> {
    let label = format!("{stage} dual-replica watermarks converged");
    eventually(&label, || {
        let raft = read_raft();
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|node| node.status().ok())
            .collect::<Option<Vec<_>>>()?;
        let mut committed_by_tablet = BTreeMap::new();
        for tid in 1..=32u64 {
            let t = placement(&raft, tid);
            let epoch = t["epoch"].as_u64()?;
            let primary_id = t["primary"].as_u64()?;
            let secondary_id = t["secondary"].as_u64()?;
            let find_replica = |node_id: u64, expected_role: &str| -> Option<u64> {
                let replica = statuses[(node_id - 1) as usize]["storage"]["tablets"]
                    .as_array()?
                    .iter()
                    .find(|row| row["tablet"] == tid)?;
                if !replica["role"]
                    .as_str()?
                    .eq_ignore_ascii_case(expected_role)
                    || replica["epoch"].as_u64() != Some(epoch)
                {
                    return None;
                }
                let committed = replica["committed"].as_u64()?;
                let durable = replica["durable"].as_u64()?;
                assert!(
                    durable >= committed,
                    "{stage}: durable < committed for tablet {tid} on node {node_id}: {replica}"
                );
                Some(committed)
            };
            let p_committed = find_replica(primary_id, "Primary")?;
            let s_committed = find_replica(secondary_id, "Secondary")?;
            if p_committed != s_committed {
                return None;
            }
            committed_by_tablet.insert(tid, p_committed);
        }
        Some(committed_by_tablet)
    })
}

fn limited_tablet_for(limited_scope: ScopeId, labels: &LabelMap) -> u64 {
    let subset = select_shared_macro_subset(limited_scope, 32, 32).unwrap();
    let canonical: Vec<CanonicalLabel> = labels
        .iter()
        .map(|(k, v)| CanonicalLabel::new(k.as_str(), v.as_str()).unwrap())
        .collect();
    u64::from(
        route_shared_slot(
            limited_scope,
            &encode_canonical_label_bytes(&canonical),
            &subset,
            128,
        )
        .unwrap()
        .0 / 128,
    ) + 1
}

struct PartialWrite {
    batch: InputBatch,
    receipt: QuotaReceipt,
    window: ReadWindow,
    accepted: IngressLedger,
    rejected_floats: BTreeSet<LabelMap>,
    rejected_histograms: BTreeSet<LabelMap>,
    tablets: BTreeSet<u64>,
    watermarks: BTreeMap<u64, u64>,
}

fn start_partial_write_cluster(
    root: &Path,
    cluster: &str,
    stage: &str,
) -> (Vec<Node>, PathBuf, PathBuf, PartialWrite) {
    let (nodes, tls, config) = start_nodes(
        root,
        json!({
            "cluster": cluster,
            "route_key_shared_k": {"limited": 32, "other": 32},
            "cardinality_quotas": {"scopes": {"limited": {"max_active_series": 12}}}
        }),
    );
    wait_for_ready_ingresses(&nodes);
    wait_for_converged_voters(&nodes, "initial three voters converged");

    // Register control route /r/other and target route /r/limited before snapshotting baselines.
    register_eventually(&nodes[0], OTHER_ROUTE);
    register_eventually(&nodes[0], LIMITED_ROUTE);

    let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let base_sec = now_sec - 10;
    let base_ms = base_sec * 1000;
    let window = ReadWindow {
        start_ms: base_ms - 10_000,
        end_ms: base_ms + 30_000,
        start_sec: base_sec - 10,
        end_sec: base_sec + 30,
        eval_sec: now_sec,
        control_ts_ms: base_ms + 77,
    };

    let (ctrl_status, ctrl_body) = after_takeover("control write on /r/other", || {
        push(
            &nodes[1],
            OTHER_ROUTE,
            &[(
                CONTROL_METRIC,
                CONTROL_ID,
                window.control_ts_ms,
                CONTROL_VALUE,
            )],
        )
    });
    assert_eq!(
        ctrl_status,
        204,
        "control write failed: {}",
        String::from_utf8_lossy(&ctrl_body)
    );

    // Warm read leases on every ingress before issuing the single partial RW2 batch.
    for node in &nodes {
        wait_for_query_readiness(node, LIMITED_ROUTE, "temperature", &[]);
        wait_for_query_readiness(node, LIMITED_ROUTE, "request_duration", &[]);
        let ctrl_reply = after_takeover(&format!("control read on node {}", node.id), || {
            query(node, OTHER_ROUTE, CONTROL_METRIC, window.eval_sec)
        });
        assert_eq!(
            query_values(
                node,
                OTHER_ROUTE,
                CONTROL_METRIC,
                window.eval_sec,
                ctrl_reply
            ),
            ["19.5"]
        );
    }
    wait_for_dual_coverage(&nodes[0], "pre-write dual coverage");
    let before_watermarks = snapshot_dual_watermarks(&nodes, "pre-write");

    // Construct the 64-series mixed RW2 batch (32 floats + 32 native histograms + 64 exemplars)
    // and send it EXACTLY ONCE before recovery (never resend to mask missing records).
    let batch = build_input_batch(base_ms);
    let receipt = quota_write_with(
        &nodes[0],
        |index| sample_timestamp(base_ms, index),
        sample_value,
        histogram_for,
        |index| exemplar_timestamp(base_ms, index),
        exemplar_value,
    );
    assert!(
        !receipt.body.trim().is_empty() && receipt.body.contains("active_series"),
        "expected quota rejection detail in 429 body, got {:?}",
        receipt.body
    );
    assert!(
        (1..HALF_SERIES).contains(&receipt.samples),
        "expected strictly partial float acceptance, got {}",
        receipt.samples
    );
    assert!(
        (1..HALF_SERIES).contains(&receipt.histograms),
        "expected strictly partial histogram acceptance, got {}",
        receipt.histograms
    );
    assert_eq!(
        receipt.exemplars,
        receipt.samples + receipt.histograms,
        "Exemplars-Written header must equal Samples-Written + Histograms-Written"
    );
    assert!(
        (2..usize::from(TOTAL_SERIES)).contains(&receipt.exemplars),
        "expected strictly partial exemplar acceptance, got {}",
        receipt.exemplars
    );

    // Build the exact accepted ledger from raw readback across all three ingresses
    // without inferring accepted IDs from the 429 totals or hardcoding shard order.
    assert_eq!(nodes.len(), 3);
    let pre_ledger =
        collect_and_validate_ingress_ledger(&nodes[0], &batch, &receipt, window, stage);
    for node in &nodes[1..] {
        assert_eq!(
            collect_and_validate_ingress_ledger(node, &batch, &receipt, window, stage),
            pre_ledger,
            "{stage} ledger mismatch between node 1 and node {}",
            node.id
        );
    }

    let rejected_floats: BTreeSet<LabelMap> = batch
        .floats
        .keys()
        .filter(|labels| !pre_ledger.remote_floats.contains_key(*labels))
        .cloned()
        .collect();
    let rejected_histograms: BTreeSet<LabelMap> = batch
        .histograms
        .keys()
        .filter(|labels| !pre_ledger.remote_histograms.contains_key(*labels))
        .cloned()
        .collect();
    assert!(!rejected_floats.is_empty());
    assert!(!rejected_histograms.is_empty());
    assert_eq!(
        pre_ledger.remote_floats.len()
            + pre_ledger.remote_histograms.len()
            + rejected_floats.len()
            + rejected_histograms.len(),
        usize::from(TOTAL_SERIES)
    );

    // Verify dual-replica watermarks advanced on exactly the tablets holding accepted series.
    let limited_scope = ScopeId(
        raft_disk_state(&nodes[0])["catalog"]["route_key_to_scope"]["limited"]
            .as_u64()
            .expect("limited scope id in persisted Raft catalog") as u32,
    );
    let ledger_tablets: BTreeSet<u64> = pre_ledger
        .remote_floats
        .keys()
        .chain(pre_ledger.remote_histograms.keys())
        .map(|labels| limited_tablet_for(limited_scope, labels))
        .collect();
    assert!(
        !ledger_tablets.is_empty(),
        "accepted ledger must map to at least one tablet"
    );
    let watermarks = snapshot_dual_watermarks(&nodes, stage);
    let touched_tablets: BTreeSet<u64> = watermarks
        .iter()
        .filter_map(|(&tid, &committed)| (committed > before_watermarks[&tid]).then_some(tid))
        .collect();
    assert_eq!(
        touched_tablets, ledger_tablets,
        "committed watermark advancement must match exactly the accepted tablets"
    );

    let partial = PartialWrite {
        batch,
        receipt,
        window,
        accepted: pre_ledger,
        rejected_floats,
        rejected_histograms,
        tablets: ledger_tablets,
        watermarks,
    };
    (nodes, tls, config, partial)
}

#[test]
fn partial_rw2_429_receipts_reconcile_item_by_item_across_same_disk_restart() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, _, config, partial) =
        start_partial_write_cluster(root.path(), "receipts-restart", "pre-restart");

    // Record pre-restart PIDs and disk directories, then stop and reopen all three processes
    // on their same disks (`bootstrap = false`) without resending the RW2 batch.
    let pre_identities: Vec<(u64, u64, String)> = nodes
        .iter()
        .map(|node| {
            let status = node.status().unwrap();
            let pid = status["storage"]["pid"].as_u64().unwrap();
            let dir = status["storage"]["directory"].as_str().unwrap().to_owned();
            (node.id, pid, dir)
        })
        .collect();

    for node in &mut nodes {
        node.kill();
    }
    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);
    wait_for_converged_voters(&nodes, "post-restart three voters converged");
    wait_for_dual_coverage(&nodes[0], "post-restart dual coverage");

    for (node, (expected_id, old_pid, expected_dir)) in nodes.iter().zip(&pre_identities) {
        let status = node.status().unwrap();
        assert_eq!(node.id, *expected_id);
        let new_pid = status["storage"]["pid"].as_u64().unwrap();
        let new_dir = status["storage"]["directory"].as_str().unwrap();
        assert_ne!(
            new_pid, *old_pid,
            "node {} did not restart as a new process",
            node.id
        );
        assert_eq!(
            new_dir,
            expected_dir.as_str(),
            "node {} did not reopen the same disk directory",
            node.id
        );
    }

    // Verify dual-replica watermarks did not regress on any accepted tablet after same-disk restart.
    let post_restart_watermarks = snapshot_dual_watermarks(&nodes, "post-restart");
    for &tid in &partial.tablets {
        assert!(
            post_restart_watermarks[&tid] >= partial.watermarks[&tid],
            "tablet {tid} committed watermark regressed across restart: pre={} post={}",
            partial.watermarks[&tid],
            post_restart_watermarks[&tid]
        );
    }
    assert_recovered_ledger(&nodes, &partial, "post-restart");
}

fn assert_recovered_ledger(nodes: &[Node], partial: &PartialWrite, stage: &str) {
    for node in nodes {
        let post_ledger = collect_and_validate_ingress_ledger(
            node,
            &partial.batch,
            &partial.receipt,
            partial.window,
            stage,
        );
        assert_eq!(
            post_ledger, partial.accepted,
            "{stage} ledger on node {} differs from accepted ledger",
            node.id
        );
        for labels in &partial.rejected_floats {
            assert!(
                !post_ledger.remote_floats.contains_key(labels)
                    && !post_ledger.matrix_floats.contains_key(labels)
                    && !post_ledger.float_exemplars.contains_key(labels),
                "{stage}: rejected float series {labels:?} unexpectedly appeared on node {}",
                node.id
            );
        }
        for labels in &partial.rejected_histograms {
            assert!(
                !post_ledger.remote_histograms.contains_key(labels)
                    && !post_ledger.matrix_histograms.contains_key(labels)
                    && !post_ledger.histogram_exemplars.contains_key(labels),
                "{stage}: rejected histogram series {labels:?} unexpectedly appeared on node {}",
                node.id
            );
        }
    }
}
