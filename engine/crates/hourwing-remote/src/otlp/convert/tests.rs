use super::*;
use crate::otlp::{decode_json, decode_protobuf, AnyValue, Buckets, Exemplar, ResourceMetrics};
use crate::otlp::{ScopeMetrics, TEMPORALITY_CUMULATIVE as CUMULATIVE};
use crate::{for_each_series_and_metadata, SeriesBuf};

const LIMITS: SeriesLimits = SeriesLimits {
    max_labels: 512,
    max_name_bytes: 1024,
    max_value_bytes: 16 * 1024,
};
const T: u64 = 1_700_000_000_123_456_789;
const T_MS: i64 = 1_700_000_000_123;

fn kv(key: &'static str, value: &'static str) -> KeyValue<'static> {
    KeyValue {
        key: Cow::Borrowed(key),
        value: AnyValue::String(Cow::Borrowed(value)),
    }
}

type ExemplarRow = (Vec<(String, String)>, f64, i64);

#[derive(Debug, PartialEq)]
struct Row {
    labels: Vec<(String, String)>,
    samples: Vec<(i64, String)>,
    exemplars: Vec<ExemplarRow>,
}

/// Converts and decodes the Remote Write chunks again, as the ingestion path does.
fn convert_rows(
    request: &Request<'_>,
    chunk: usize,
) -> (Conversion, Vec<Row>, Vec<(String, String, String)>) {
    let mut out = Vec::new();
    let mut families = Vec::new();
    let mut chunks = 0;
    let stats = convert(
        request,
        LIMITS,
        chunk,
        &mut |raw: &[u8]| -> Result<(), ()> {
            chunks += 1;
            let text = |b: &[u8]| String::from_utf8(b.to_vec()).unwrap();
            for_each_series_and_metadata(
                raw,
                &mut SeriesBuf::default(),
                |s| {
                    let mut samples: Vec<(i64, String)> = s
                        .samples
                        .iter()
                        .map(|p| (p.timestamp, format!("{:?}", p.value)))
                        .collect();
                    samples.extend(
                        s.histograms
                            .iter()
                            .map(|(t, h)| (*t, format!("h{}/{}/{}", h.schema, h.count(), h.sum))),
                    );
                    out.push(Row {
                        labels: s
                            .labels
                            .iter()
                            .map(|l| (text(l.name), text(l.value)))
                            .collect(),
                        samples,
                        exemplars: s
                            .exemplars
                            .iter()
                            .map(|e| {
                                let labels = s
                                    .labels_of(e)
                                    .iter()
                                    .map(|l| (text(l.name), text(l.value)))
                                    .collect();
                                (labels, e.value, e.timestamp)
                            })
                            .collect(),
                    });
                    Ok(())
                },
                Some(&mut |m| {
                    families.push((m.family.to_owned(), m.kind.to_owned(), m.unit.to_owned()))
                }),
            )
            .unwrap();
            Ok(())
        },
    )
    .unwrap();
    assert!(chunks >= 1 || stats.series == 0);
    (stats, out, families)
}

fn labels(row: &Row) -> Vec<(&str, &str)> {
    row.labels
        .iter()
        .map(|(n, v)| (n.as_str(), v.as_str()))
        .collect()
}

fn one_metric(resource: Vec<KeyValue<'static>>, metric: Metric<'static>) -> Request<'static> {
    Request {
        resource_metrics: vec![ResourceMetrics {
            resource,
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
            }],
        }],
    }
}

fn metric(name: &'static str, unit: &'static str, data: Data<'static>) -> Metric<'static> {
    Metric {
        name: Cow::Borrowed(name),
        description: Cow::Borrowed("help"),
        unit: Cow::Borrowed(unit),
        data,
    }
}

fn number(attributes: Vec<KeyValue<'static>>, value: Number) -> NumberPoint<'static> {
    NumberPoint {
        attributes,
        time_unix_nano: T,
        value,
        ..Default::default()
    }
}

#[test]
fn sums_and_gauges_get_names_job_instance_and_target_info() {
    let resource = vec![
        kv("service.name", "checkout"),
        kv("service.namespace", "shop"),
        kv("service.instance.id", "pod-1"),
        kv("host.name", "h1"),
    ];
    let mut request = one_metric(
        resource,
        metric(
            "http.server.requests",
            "{request}",
            Data::Sum {
                points: vec![number(
                    vec![kv("http.method", "GET"), kv("empty", "")],
                    Number::Int(7),
                )],
                temporality: CUMULATIVE,
                monotonic: true,
            },
        ),
    );
    request.resource_metrics[0].scope_metrics[0]
        .metrics
        .push(metric(
            "queue.depth",
            "1",
            Data::Gauge(vec![number(vec![], Number::Double(0.5))]),
        ));
    let (stats, rows, families) = convert_rows(&request, 1 << 20);
    assert_eq!(
        (stats.points, stats.rejected_points, stats.series),
        (2, 0, 3)
    );
    assert_eq!(
        labels(&rows[0]),
        [
            ("__name__", "http_server_requests_total"),
            ("http_method", "GET"),
            ("instance", "pod-1"),
            ("job", "shop/checkout"),
        ]
    );
    assert_eq!(rows[0].samples, [(T_MS, "7.0".to_owned())]);
    assert_eq!(labels(&rows[1])[0], ("__name__", "queue_depth_ratio"));
    assert_eq!(
        labels(&rows[2]),
        [
            ("__name__", "target_info"),
            ("host_name", "h1"),
            ("instance", "pod-1"),
            ("job", "shop/checkout"),
        ]
    );
    assert_eq!(rows[2].samples, [(T_MS, "1.0".to_owned())]);
    assert_eq!(
        families,
        [
            (
                "http_server_requests_total".into(),
                "counter".into(),
                "".into()
            ),
            ("queue_depth_ratio".into(), "gauge".into(), "".into()),
            ("target_info".into(), "gauge".into(), "".into()),
        ]
    );
}

#[test]
fn colliding_attribute_names_join_their_values_in_key_order() {
    let request = one_metric(
        vec![kv("service.name", "svc")],
        metric(
            "m",
            "",
            Data::Gauge(vec![number(
                vec![
                    kv("a_b", "2"),
                    kv("a.b", "1"),
                    kv("job", "ignored"),
                    kv("__name__", "dropped"),
                ],
                Number::Int(1),
            )]),
        ),
    );
    let (stats, rows, _) = convert_rows(&request, 1 << 20);
    assert_eq!(stats.series, 1, "no target_info without other attributes");
    assert_eq!(
        labels(&rows[0]),
        [("__name__", "m"), ("a_b", "1;2"), ("job", "svc")]
    );
}

#[test]
fn histograms_write_classic_series_with_exemplars_in_their_buckets() {
    let exemplar = |value: f64, trace: u8, time: u64| Exemplar {
        filtered_attributes: vec![kv("user", "u")],
        time_unix_nano: time,
        value: Number::Double(value),
        span_id: Cow::Owned(vec![0; 8]),
        trace_id: Cow::Owned(vec![trace; 16]),
    };
    let request = one_metric(
        vec![],
        metric(
            "latency",
            "ms",
            Data::Histogram {
                points: vec![HistogramPoint {
                    time_unix_nano: T,
                    count: 6,
                    sum: Some(21.5),
                    bucket_counts: vec![1, 2, 3],
                    explicit_bounds: vec![0.5, 10.0],
                    exemplars: vec![
                        exemplar(0.5, 2, 1_000_000),
                        exemplar(0.25, 1, 2_000_000),
                        exemplar(50.0, 3, 3_000_000),
                    ],
                    ..Default::default()
                }],
                temporality: CUMULATIVE,
            },
        ),
    );
    let (stats, rows, families) = convert_rows(&request, 1 << 20);
    assert_eq!((stats.series, stats.exemplars), (5, 3));
    let summary: Vec<_> = rows
        .iter()
        .map(|r| {
            let l = labels(r);
            (
                l[0].1.to_owned(),
                l.get(1).map(|x| x.1.to_owned()),
                r.samples[0].1.clone(),
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            ("latency_milliseconds_sum".into(), None, "21.5".into()),
            ("latency_milliseconds_count".into(), None, "6.0".into()),
            (
                "latency_milliseconds_bucket".into(),
                Some("0.5".into()),
                "1.0".into()
            ),
            (
                "latency_milliseconds_bucket".into(),
                Some("10".into()),
                "3.0".into()
            ),
            (
                "latency_milliseconds_bucket".into(),
                Some("+Inf".into()),
                "6.0".into()
            ),
        ]
    );
    // Both small exemplars belong to le="0.5", sorted by time; the zero span ID is omitted.
    let traces = |row: &Row| -> Vec<(String, i64)> {
        row.exemplars
            .iter()
            .map(|(l, _, t)| (l[0].1.clone(), *t))
            .collect()
    };
    assert_eq!(
        traces(&rows[2]),
        [("02".repeat(16), 1), ("01".repeat(16), 2)]
    );
    assert_eq!(rows[2].exemplars[0].0[1], ("user".into(), "u".into()));
    assert!(rows[3].exemplars.is_empty());
    assert_eq!(traces(&rows[4]), [("03".repeat(16), 3)]);
    assert_eq!(
        families,
        [(
            "latency_milliseconds".into(),
            "histogram".into(),
            "milliseconds".into()
        )]
    );
}

#[test]
fn exemplar_attributes_beyond_128_characters_are_dropped() {
    let long = Box::leak("x".repeat(100).into_boxed_str());
    let point = NumberPoint {
        exemplars: vec![Exemplar {
            filtered_attributes: vec![kv("note", long)],
            value: Number::Int(1),
            trace_id: Cow::Owned(vec![0xab; 16]),
            ..Default::default()
        }],
        ..number(vec![], Number::Int(1))
    };
    let request = one_metric(
        vec![],
        metric(
            "c",
            "",
            Data::Sum {
                points: vec![point],
                temporality: CUMULATIVE,
                monotonic: true,
            },
        ),
    );
    let (_, rows, _) = convert_rows(&request, 1 << 20);
    assert_eq!(
        rows[0].exemplars,
        [(vec![("trace_id".into(), "ab".repeat(16))], 1.0, 0)]
    );
}

#[test]
fn exemplar_attributes_without_a_key_are_dropped() {
    // Found by the `otlp` fuzz target: an empty key made an exemplar label without a name.
    let point = NumberPoint {
        exemplars: vec![Exemplar {
            filtered_attributes: vec![kv("", "x"), kv("user", "u")],
            value: Number::Int(1),
            trace_id: Cow::Owned(vec![1; 16]),
            ..Default::default()
        }],
        ..number(vec![], Number::Int(1))
    };
    let request = one_metric(
        vec![],
        metric(
            "c",
            "",
            Data::Sum {
                points: vec![point],
                temporality: CUMULATIVE,
                monotonic: true,
            },
        ),
    );
    let (_, rows, _) = convert_rows(&request, 1 << 20);
    assert_eq!(
        rows[0].exemplars[0].0,
        [
            ("trace_id".to_owned(), "01".repeat(16)),
            ("user".to_owned(), "u".to_owned())
        ]
    );
}

#[test]
fn exponential_histograms_become_native_histograms() {
    let point = |scale: i32, positive: Vec<u64>| ExponentialPoint {
        time_unix_nano: T,
        count: positive.iter().sum::<u64>() + 1,
        sum: Some(10.0),
        scale,
        zero_count: 1,
        positive: Buckets {
            offset: -1,
            bucket_counts: positive,
        },
        ..Default::default()
    };
    let request = one_metric(
        vec![],
        metric(
            "size",
            "By",
            Data::ExponentialHistogram {
                points: vec![point(3, vec![2, 0, 3]), point(10, vec![1, 1, 1, 1, 1])],
                temporality: CUMULATIVE,
            },
        ),
    );
    let (stats, rows, _) = convert_rows(&request, 1 << 20);
    assert_eq!(stats.rejected_points, 0);
    assert_eq!(rows[0].samples, [(T_MS, "h3/6/10".to_owned())]);
    // Scale 10 is reduced to 8 by merging four buckets into one.
    assert_eq!(rows[1].samples, [(T_MS, "h8/6/10".to_owned())]);
    assert_eq!(labels(&rows[0])[0], ("__name__", "size_bytes"));
}

#[test]
fn bucket_layout_matches_prometheus() {
    // Prometheus' own cases from convertBucketsLayout's tests.
    let spans = |s: &[(i32, u32)]| -> Vec<Span> {
        s.iter()
            .map(|&(offset, length)| Span { offset, length })
            .collect()
    };
    assert_eq!(
        buckets_layout(&[4, 3, 2, 1], 0, 0),
        (spans(&[(1, 4)]), vec![4, -1, -1, -1])
    );
    assert_eq!(
        buckets_layout(&[4, 3, 2, 1], 0, 1),
        (spans(&[(1, 2)]), vec![7, -4])
    );
    assert_eq!(
        buckets_layout(&[1, 0, 0, 0, 0, 2], -1, 0),
        (spans(&[(0, 1), (4, 1)]), vec![1, 1])
    );
    assert_eq!(
        buckets_layout(&[1, 0, 0, 3], 0, 0),
        (spans(&[(1, 4)]), vec![1, -1, 0, 3])
    );
    assert_eq!(buckets_layout(&[], 5, 0), (vec![], vec![]));
    // Found by the `otlp` fuzz target: a scale far above 8 shifts by 32 bits or more, which
    // fills with the sign bit in Go and merges every bucket into one.
    assert_eq!(
        buckets_layout(&[1, 1, 1, 1, 1, 0], 2, 59),
        (spans(&[(1, 1)]), vec![5])
    );
    assert_eq!(buckets_layout(&[1, 2], -3, 40), (spans(&[(0, 1)]), vec![3]));
}

#[test]
fn summaries_and_stale_points() {
    let request = one_metric(
        vec![],
        metric(
            "rpc.duration",
            "s",
            Data::Summary(vec![SummaryPoint {
                time_unix_nano: T,
                count: 4,
                sum: 2.0,
                quantile_values: vec![(0.5, 0.25), (0.99, 1.5)],
                flags: FLAG_NO_RECORDED_VALUE,
                ..Default::default()
            }]),
        ),
    );
    let (_, rows, _) = convert_rows(&request, 1 << 20);
    let names: Vec<_> = rows
        .iter()
        .map(|r| {
            let l = labels(r);
            format!(
                "{}{}",
                l[0].1,
                l.get(1)
                    .map_or(String::new(), |q| format!("{{{}={}}}", q.0, q.1))
            )
        })
        .collect();
    assert_eq!(
        names,
        [
            "rpc_duration_seconds_sum",
            "rpc_duration_seconds_count",
            "rpc_duration_seconds{quantile=0.5}",
            "rpc_duration_seconds{quantile=0.99}",
        ]
    );
    assert!(rows.iter().all(|r| r.samples[0].1 == "NaN"));
}

#[test]
fn delta_and_invalid_points_are_rejected_without_failing_the_request() {
    let mut request = one_metric(
        vec![],
        metric(
            "deltas",
            "",
            Data::Sum {
                points: vec![
                    number(vec![], Number::Int(1)),
                    number(vec![], Number::Int(2)),
                ],
                temporality: crate::otlp::TEMPORALITY_DELTA,
                monotonic: true,
            },
        ),
    );
    let metrics = &mut request.resource_metrics[0].scope_metrics[0].metrics;
    metrics.push(metric(
        "ok",
        "",
        Data::Gauge(vec![
            number(vec![], Number::Int(1)),
            number(vec![kv("名字", "x")], Number::Int(1)),
        ]),
    ));
    metrics.push(metric(
        "...",
        "",
        Data::Gauge(vec![number(vec![], Number::Int(1))]),
    ));
    metrics.push(metric("empty", "", Data::Empty));
    let (stats, rows, _) = convert_rows(&request, 1 << 20);
    assert_eq!(stats.points, 5);
    assert_eq!(stats.rejected_points, 4);
    assert_eq!(rows.len(), 1);
    assert!(stats
        .message()
        .starts_with("metric \"deltas\" has delta temporality"));
    assert!(stats.message().ends_with("(and 3 more)"));
}

#[test]
fn series_over_the_store_limits_are_rejected_per_point() {
    let big = Box::leak("v".repeat(LIMITS.max_value_bytes + 1).into_boxed_str());
    let request = one_metric(
        vec![],
        metric(
            "m",
            "",
            Data::Gauge(vec![
                number(vec![kv("k", big)], Number::Int(1)),
                number(vec![kv("k", "small")], Number::Int(1)),
            ]),
        ),
    );
    let (stats, rows, _) = convert_rows(&request, 1 << 20);
    assert_eq!((stats.rejected_points, rows.len()), (1, 1));
}

#[test]
fn chunks_split_on_series_and_carry_new_families() {
    let points = (0..50)
        .map(|i| {
            let id = Box::leak(i.to_string().into_boxed_str());
            number(vec![kv("id", id)], Number::Int(i))
        })
        .collect();
    let request = one_metric(vec![], metric("m", "", Data::Gauge(points)));
    let mut sizes = Vec::new();
    convert(&request, LIMITS, 200, &mut |raw: &[u8]| -> Result<(), ()> {
        sizes.push(raw.len());
        Ok(())
    })
    .unwrap();
    assert!(sizes.len() > 5, "{sizes:?}");
    let (stats, rows, families) = convert_rows(&request, 200);
    assert_eq!((stats.series, rows.len(), families.len()), (50, 50, 1));
    // A refused chunk stops the conversion with the caller's error.
    let mut calls = 0;
    let refused = convert(&request, LIMITS, 200, &mut |_: &[u8]| {
        calls += 1;
        if calls == 2 {
            Err("stop")
        } else {
            Ok(())
        }
    });
    assert_eq!(refused, Err("stop"));
}

#[test]
fn target_info_repeats_every_lookback_half_and_is_capped() {
    let at = |t: u64| NumberPoint {
        time_unix_nano: t,
        ..number(vec![], Number::Int(1))
    };
    let request = one_metric(
        vec![kv("service.name", "s"), kv("region", "eu")],
        metric(
            "g",
            "",
            Data::Gauge(vec![at(T), at(T + 2 * TARGET_INFO_INTERVAL_NS + 1_000_000)]),
        ),
    );
    let (_, rows, _) = convert_rows(&request, 1 << 20);
    let info = rows
        .iter()
        .find(|r| r.labels[0].1 == "target_info")
        .unwrap();
    let step = (TARGET_INFO_INTERVAL_NS / 1_000_000) as i64;
    let times: Vec<i64> = info.samples.iter().map(|s| s.0).collect();
    assert_eq!(
        times,
        [T_MS, T_MS + step, T_MS + 2 * step, T_MS + 2 * step + 1]
    );

    let request = one_metric(
        vec![kv("service.name", "s"), kv("region", "eu")],
        metric(
            "g",
            "",
            Data::Gauge(vec![at(0), at(10_000 * TARGET_INFO_INTERVAL_NS)]),
        ),
    );
    let (stats, rows, _) = convert_rows(&request, 1 << 20);
    let info = rows
        .iter()
        .find(|r| r.labels[0].1 == "target_info")
        .unwrap();
    assert_eq!(info.samples.len() as u64, MAX_TARGET_INFO_SAMPLES);
    assert!(stats.message().contains("60 hours"));
}

#[test]
fn protobuf_and_json_requests_decode_to_the_same_model() {
    // ExportMetricsServiceRequest with one cumulative monotonic sum: service.name=svc,
    // attribute k=v, value 3 at T, one exemplar with a trace ID.
    fn message(out: &mut Vec<u8>, field: u8, body: &[u8]) {
        out.push(field << 3 | 2);
        crate::put_varint(out, body.len() as u64);
        out.extend_from_slice(body);
    }
    let key_value = |k: &str, v: &str| {
        let mut any = Vec::new();
        message(&mut any, 1, v.as_bytes());
        let mut out = Vec::new();
        message(&mut out, 1, k.as_bytes());
        message(&mut out, 2, &any);
        out
    };
    let mut exemplar = Vec::new();
    exemplar.push(0x11);
    exemplar.extend(5u64.to_le_bytes());
    exemplar.push(0x19);
    exemplar.extend(1.5f64.to_le_bytes());
    message(&mut exemplar, 5, &[0xab; 16]);
    let mut point = Vec::new();
    message(&mut point, 7, &key_value("k", "v"));
    point.push(0x19);
    point.extend(T.to_le_bytes());
    point.push(0x31);
    point.extend(3i64.to_le_bytes());
    message(&mut point, 5, &exemplar);
    let mut sum = Vec::new();
    message(&mut sum, 1, &point);
    sum.extend([0x10, 2, 0x18, 1]);
    let mut metric = Vec::new();
    message(&mut metric, 1, b"requests");
    message(&mut metric, 7, &sum);
    let mut scope = Vec::new();
    message(&mut scope, 2, &metric);
    let mut resource = Vec::new();
    message(&mut resource, 1, &key_value("service.name", "svc"));
    let mut rm = Vec::new();
    message(&mut rm, 1, &resource);
    message(&mut rm, 2, &scope);
    let mut raw = Vec::new();
    message(&mut raw, 1, &rm);

    let json = format!(
        r#"{{"resourceMetrics":[{{"resource":{{"attributes":[{{"key":"service.name","value":{{"stringValue":"svc"}}}}]}},
        "scopeMetrics":[{{"scope":{{"name":"x"}},"metrics":[{{"name":"requests","sum":{{"aggregationTemporality":"AGGREGATION_TEMPORALITY_CUMULATIVE","isMonotonic":true,
        "dataPoints":[{{"attributes":[{{"key":"k","value":{{"stringValue":"v"}}}}],"timeUnixNano":"{T}","asInt":"3",
        "exemplars":[{{"timeUnixNano":5,"asDouble":1.5,"traceId":"{}","spanId":""}}]}}]}}}}]}}],"unknown":null}}],"x":1}}"#,
        "AB".repeat(16)
    );
    let from_proto = decode_protobuf(&raw).unwrap();
    let from_json = decode_json(json.as_bytes()).unwrap();
    assert_eq!(from_proto, from_json);
    let (_, rows, _) = convert_rows(&from_proto, 1 << 20);
    assert_eq!(
        labels(&rows[0]),
        [("__name__", "requests_total"), ("job", "svc"), ("k", "v")]
    );
    assert_eq!(rows[0].exemplars[0].0[0].1, "ab".repeat(16));

    // Truncation anywhere is an error, never a panic.
    for cut in 0..raw.len() {
        let _ = decode_protobuf(&raw[..cut]);
    }
    assert!(decode_json(b"{\"resourceMetrics\": 5}").is_err());
    assert!(decode_json(br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"gauge":{"dataPoints":[{"asInt":"x"}]}}]}]}]}"#).is_err());
    assert!(decode_json(br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"sum":{"dataPoints":[{"exemplars":[{"traceId":"zz"}]}]}}]}]}]}"#).is_err());
}

#[test]
fn nested_attribute_values_have_a_depth_limit() {
    let mut json =
        String::from(r#"{"resourceMetrics":[{"resource":{"attributes":[{"key":"k","value":"#);
    for _ in 0..40 {
        json.push_str(r#"{"arrayValue":{"values":["#);
    }
    json.push_str(r#"{"intValue":1}"#);
    for _ in 0..40 {
        json.push_str("]}}");
    }
    json.push_str("}]}}]}");
    assert!(decode_json(json.as_bytes())
        .unwrap_err()
        .contains("nested too deeply"));
}
