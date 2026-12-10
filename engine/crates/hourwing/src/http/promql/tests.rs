use super::*;
use crate::http::owned_query_routes::{post_sample, request_with_headers};
use crate::http::S;
use bytes::Bytes;
use hourwing_engine::labels::Label;
use hourwing_engine::store::StoreConfig;
use hourwing_faultfs::RealFs;
use hourwing_promql::STALE_NAN;
use http_body_util::Full;
use hyper::Method;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

const INSTANT: &str = "/api/v1/query";
const RANGE: &str = "/api/v1/query_range";

fn app(path: &Path) -> Arc<App> {
    let config = StoreConfig {
        background: false,
        ..StoreConfig::default()
    };
    let store = Arc::new(S::open(RealFs::default(), path, config).unwrap());
    Arc::new(App::new(store.clone(), store))
}

async fn write(app: &Arc<App>, labels: &[Label<'_>], time: i64, value: f64) {
    let (status, body) = post_sample(app, labels, time, value).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body:?}");
}

fn form(params: &[(&str, &str)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params.iter().copied())
        .finish()
}

async fn request(
    app: &Arc<App>,
    method: Method,
    uri: &str,
    content_type: &str,
    body: String,
) -> (StatusCode, hyper::HeaderMap, Bytes) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("host", "hourwing")
        .header("content-type", content_type)
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    request_with_headers(app, req).await
}

async fn call(
    app: &Arc<App>,
    path: &str,
    params: &[(&str, &str)],
    body: Option<&[(&str, &str)]>,
) -> (StatusCode, Value) {
    let uri = format!("{path}?{}", form(params));
    let method = if body.is_some() {
        Method::POST
    } else {
        Method::GET
    };
    let (status, headers, body) = request(
        app,
        method,
        &uri,
        "application/x-www-form-urlencoded; charset=UTF-8",
        form(body.unwrap_or_default()),
    )
    .await;
    assert_eq!(headers["content-type"], "application/json");
    (status, serde_json::from_slice(&body).unwrap())
}

async fn get(app: &Arc<App>, path: &str, params: &[(&str, &str)]) -> Value {
    let (code, result) = call(app, path, params, None).await;
    assert_eq!(code, StatusCode::OK, "{path} {params:?}: {result}");
    assert_eq!(result["status"], "success");
    result
}

#[tokio::test]
async fn invalid_utf8_literals_fail_at_label_validation() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for (query, error) in [
        (
            r#"count_values("a\xc5z", version)"#,
            r#"invalid label name "a\xc5z""#,
        ),
        (
            r#"label_replace(testmetric, "\xff", "", "src", "(.*)")"#,
            "invalid destination label name in label_replace(): �",
        ),
    ] {
        let (status, body) = call(&app, INSTANT, &[("query", query), ("time", "0")], None).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{query}: {body}");
        assert_eq!(
            body,
            json!({"status": "error", "errorType": "execution", "error": error})
        );
    }

    for (query, value) in [
        (r#"count_values("\uFFFD", vector(1))"#, "1"),
        (
            r#"label_replace(vector(1), "\uFFFD", "ok", "src", "(.*)")"#,
            "ok",
        ),
    ] {
        let body = get(&app, INSTANT, &[("query", query), ("time", "0")]).await;
        assert_eq!(body["data"]["result"][0]["metric"], json!({"�": value}));
    }
    let body = get(&app, INSTANT, &[("query", r#""\xe2\x82""#), ("time", "0")]).await;
    assert_eq!(body["data"]["result"], json!([0, "��"]));
}

#[tokio::test]
async fn quantile_label_name_preserves_raw_bytes_in_query_responses() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for (bound, count) in [(b"1".as_slice(), 1.0), (b"+Inf", 2.0)] {
        write(&app, &[(b"__name__", b"h"), (b"le", bound)], 1_000, count).await;
    }
    let query = r#"histogram_quantiles(h, "\xff", 0.5)"#;
    for (endpoint, times) in [
        (INSTANT, &[("time", "1")][..]),
        (RANGE, &[("start", "1"), ("end", "2"), ("step", "1")][..]),
    ] {
        let uri = format!("{endpoint}?{}&{}", form(&[("query", query)]), form(times));
        let (status, headers, body) = request(&app, Method::GET, &uri, "", String::new()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["content-type"], "application/json");
        let metric = b"\"metric\":{\"\xff\":\"0.5\"}";
        assert!(body.windows(metric.len()).any(|bytes| bytes == metric));
    }
}

#[tokio::test]
async fn stored_duplicates_and_stale_markers_round_trip_through_real_routes() {
    let dir = tempfile::tempdir().unwrap();
    let labels = [
        (b"__name__".as_slice(), b"m".as_slice()),
        (b"instance", b"a"),
    ];
    let initial = app(dir.path());
    for (time, value) in [(60_000, 10.0), (100_000, 1.0), (120_000, 3.0)] {
        write(&initial, &labels, time, value).await;
    }
    initial.store.checkpoint().unwrap();
    for (time, value) in [
        (100_000, 20.0),
        (120_000, f64::from_bits(STALE_NAN)),
        (140_000, f64::NAN),
        (145_000, f64::INFINITY),
        (160_000, f64::NEG_INFINITY),
    ] {
        write(&initial, &labels, time, value).await;
    }
    let expected = json!({"resultType":"matrix","result":[{
        "metric":{"__name__":"m","instance":"a"},
        "values":[[100,"20"],[140,"NaN"],[145,"+Inf"],[160,"-Inf"]]
    }]});
    let matrix = [("query", "m[100s]"), ("time", "160")];
    assert_eq!(get(&initial, INSTANT, &matrix).await["data"], expected);
    initial.store.checkpoint().unwrap();
    drop(initial);

    let reopened = app(dir.path());
    assert_eq!(get(&reopened, INSTANT, &matrix).await["data"], expected);
    let absent = get(&reopened, INSTANT, &[("query", "m"), ("time", "139")]).await;
    assert_eq!(absent["data"], json!({"resultType":"vector","result":[]}));
    let samples = get(&reopened, INSTANT, &[("query", "m"), ("time", "360")]).await;
    assert_eq!(samples["data"]["result"][0]["value"], json!([360, "-Inf"]));
    let expired = get(&reopened, INSTANT, &[("query", "m"), ("time", "461")]).await;
    assert_eq!(expired["data"]["result"], json!([]));
}

#[tokio::test]
async fn selects_real_offset_and_subquery_windows() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for step in 0..=6 {
        write(
            &app,
            &[(b"__name__", b"g"), (b"instance", b"a")],
            step * 30_000,
            step as f64,
        )
        .await;
    }
    write(
        &app,
        &[(b"__name__", b"g"), (b"instance", b"other")],
        120_000,
        999.0,
    )
    .await;
    let data = get(
        &app,
        RANGE,
        &[
            (
                "query",
                r#"sum_over_time((g{instance=~"a"} offset 30s)[2m:30s] @ start())"#,
            ),
            ("start", "1970-01-01T01:02:30+01:00"),
            ("end", "210"),
            ("step", "30s"),
        ],
    )
    .await;
    assert_eq!(
        data["data"]["result"],
        json!([{
            "metric":{"instance":"a"}, "values":[[150,"10"],[180,"10"],[210,"10"]],
        }])
    );
    let data = get(
        &app,
        RANGE,
        &[
            ("query", r#"g{instance!="other"} offset -30s @ end()"#),
            ("start", "89"),
            ("end", "120"),
            ("step", "30"),
        ],
    )
    .await;
    assert_eq!(
        data["data"]["result"][0]["values"],
        json!([[89, "5"], [119, "5"]])
    );

    let data = get(
        &app,
        INSTANT,
        &[
            ("query", r#"g{instance="a"}"#),
            ("time", "181"),
            ("lookback_delta", "1ms"),
        ],
    )
    .await;
    assert_eq!(data["data"]["result"], json!([]));
    let data = get(
        &app,
        INSTANT,
        &[
            ("query", r#"g{instance="a"}"#),
            ("time", "181"),
            ("lookback_delta", "-1"),
        ],
    )
    .await;
    assert_eq!(data["data"]["result"][0]["value"], json!([181, "6"]));
}

#[tokio::test]
async fn reads_three_historical_probe_points_after_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let initial = app(dir.path());
    let samples = [
        ("1795507279.438", 1_795_507_279_438, "24.1124183827"),
        ("1795511848.449", 1_795_511_848_449, "80.112406"),
        ("1795514722.174", 1_795_514_722_174, "80.241124"),
    ];
    let labels = [
        (b"__name__".as_slice(), b"hourwing_probe_value".as_slice()),
        (b"instance", b"browser"),
        (b"source", b"visitor"),
    ];
    for (_, time, value) in samples {
        write(&initial, &labels, time, value.parse().unwrap()).await;
    }
    initial.store.checkpoint().unwrap();
    drop(initial);

    let reopened = app(dir.path());
    for (seconds, time, value) in samples {
        let query = format!(r#"hourwing_probe_value{{instance="browser"}} @ {seconds}"#);
        let result = get(&reopened, INSTANT, &[("query", &query), ("time", seconds)]).await;
        assert_eq!(
            result["data"]["result"][0]["value"],
            json!([time as f64 / 1000.0, value])
        );
        let ts = format!("timestamp({query})");
        let result = get(&reopened, INSTANT, &[("query", &ts), ("time", seconds)]).await;
        let original: f64 = result["data"]["result"][0]["value"][1]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!((original * 1000.0).round() as i64, time);
    }
}

#[tokio::test]
async fn duration_expressions_bind_to_the_outer_query_before_storage_reads() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    write(&app, &[(b"__name__", b"m")], 10_000, 3.0).await;
    write(&app, &[(b"__name__", b"m")], 20_000, 9.0).await;
    // A one-step range query still supplies its requested step.
    let query = "m offset max_of(step(), range())";
    let single = get(
        &app,
        RANGE,
        &[
            ("query", query),
            ("start", "20"),
            ("end", "20"),
            ("step", "10"),
        ],
    )
    .await;
    assert_eq!(single["data"]["result"][0]["values"], json!([[20, "3"]]));
    for (expr, error) in [
        ("rate(m[range()])", "7:14: duration must be greater than 0"),
        ("m offset (1/step())", "10:18: division by zero"),
        ("rate(m[1s/0])", "1:10: parse error: division by zero"),
    ] {
        let (code, reply) = call(&app, INSTANT, &[("query", expr), ("time", "20")], None).await;
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert_eq!(reply["errorType"], "bad_data");
        assert_eq!(
            reply["error"],
            format!("invalid parameter \"query\": {error}")
        );
    }
    app.store.close().unwrap();
}

#[tokio::test]
async fn range_context_preserves_request_precision_on_the_millisecond_grid() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for (query, start, end, step, expected) in [
        (
            "step()",
            "0",
            "0.009",
            "0.0015",
            Value::Array(
                std::iter::once(json!([0, "0.0015"]))
                    .chain((1..=9).map(|i| json!([f64::from(i) / 1000.0, "0.0015"])))
                    .collect(),
            ),
        ),
        (
            "range()",
            "1970-01-01T00:00:00.000401Z",
            "1970-01-01T00:00:00.003502Z",
            "0.001",
            json!([
                [0, "0.003101"],
                [0.001, "0.003101"],
                [0.002, "0.003101"],
                [0.003, "0.003101"]
            ]),
        ),
        (
            "step()",
            "1970-01-01T00:00:00.000401Z",
            "1970-01-01T00:00:00.000502Z",
            "0.0015",
            json!([[0, "0.0015"]]),
        ),
        (
            "range()",
            "1970-01-01T00:00:00.000401001Z",
            "1970-01-01T00:00:00.000401002Z",
            "0.0015",
            json!([[0, "1e-09"]]),
        ),
        (
            "step()",
            "1970-01-01T01:00:00.000401+01:00",
            "1970-01-01T00:00:00.000401Z",
            "0.0015",
            json!([[0, "0"]]),
        ),
        (
            "range()",
            "0.000401",
            "0.003502",
            "2ms",
            json!([[0, "0.004"], [0.002, "0.004"], [0.004, "0.004"]]),
        ),
    ] {
        let reply = get(
            &app,
            RANGE,
            &[
                ("query", query),
                ("start", start),
                ("end", end),
                ("step", step),
            ],
        )
        .await;
        assert_eq!(reply["data"]["resultType"], "matrix");
        assert_eq!(
            reply["data"]["result"][0]["values"], expected,
            "{query} from {start} to {end}"
        );
    }
    let saturation = get(
        &app,
        RANGE,
        &[
            ("query", "range()"),
            ("start", "1700-01-01T00:00:00Z"),
            ("end", "2100-01-01T00:00:00Z"),
            ("step", "9000000000"),
        ],
    )
    .await;
    assert_eq!(
        saturation["data"]["result"][0]["values"],
        json!([
            [-8520336000_i64, "9223372036.854776"],
            [479664000, "9223372036.854776"]
        ])
    );
}

#[tokio::test]
async fn query_samples_use_prometheus_float_strings() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for (literal, expected) in [
        ("9.999999999999997e-7", "9.999999999999997e-07"),
        ("1e-6", "0.000001"),
        ("1.0000000000000002e-6", "0.0000010000000000000002"),
        ("-9.999999999999997e-7", "-9.999999999999997e-07"),
        ("9.999999999999999e20", "999999999999999900000"),
        ("1e21", "1e+21"),
        ("1.0000000000000001e21", "1.0000000000000001e+21"),
        ("-1e21", "-1e+21"),
        ("1e-9", "1e-09"),
        ("1e-10", "1e-10"),
        ("1e-99", "1e-99"),
        ("1e-100", "1e-100"),
        ("1e99", "1e+99"),
        ("1e100", "1e+100"),
        ("5e-324", "5e-324"),
        ("1.7976931348623157e308", "1.7976931348623157e+308"),
        ("1125899906842624.25", "1125899906842624.2"),
        ("0", "0"),
        ("-0", "-0"),
        ("NaN", "NaN"),
        ("+Inf", "+Inf"),
        ("-Inf", "-Inf"),
    ] {
        let query = format!("vector({literal})");
        let instant = get(&app, INSTANT, &[("query", &query), ("time", "0")]).await;
        assert_eq!(
            instant["data"]["result"][0]["value"],
            json!([0, expected]),
            "{query}"
        );
        let range = get(
            &app,
            RANGE,
            &[
                ("query", &query),
                ("start", "0"),
                ("end", "1"),
                ("step", "1"),
            ],
        )
        .await;
        assert_eq!(
            range["data"]["result"][0]["values"],
            json!([[0, expected], [1, expected]]),
            "{query}"
        );
    }
    for (query, expected) in [
        ("1e-9", "0.000000001"),
        ("1e21", "1000000000000000000000"),
        ("1125899906842624.25", "1125899906842624.2"),
    ] {
        let scalar = get(&app, INSTANT, &[("query", query), ("time", "0")]).await;
        assert_eq!(scalar["data"]["result"], json!([0, expected]), "{query}");
    }
}

#[tokio::test]
async fn query_errors_report_the_offending_timestamp_or_step() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for (path, fields, message) in [
        (
            INSTANT,
            vec![("time", "bad-time")],
            r#"invalid parameter "time": invalid time value for 'time': cannot parse "bad-time" to a valid timestamp"#,
        ),
        (
            RANGE,
            vec![("end", "1"), ("step", "1")],
            r#"invalid parameter "start": cannot parse "" to a valid timestamp"#,
        ),
        (
            RANGE,
            vec![("start", "0"), ("end", "1")],
            r#"invalid parameter "step": cannot parse "" to a valid duration"#,
        ),
        (
            RANGE,
            vec![("start", "0"), ("end", "1"), ("step", "-1")],
            r#"invalid parameter "step": zero or negative query resolution step widths are not accepted. Try a positive integer"#,
        ),
        (
            RANGE,
            vec![("start", "0"), ("end", "1"), ("step", "0.0009999")],
            r#"invalid parameter "step": query resolution must be at least 1ms"#,
        ),
        (
            RANGE,
            vec![("start", "0"), ("end", "11.001"), ("step", "0.0015")],
            r#"invalid parameter "step": exceeded maximum resolution of 11,000 intervals per time series"#,
        ),
        (
            RANGE,
            vec![
                ("start", "1970-01-01T00:00:00.000502Z"),
                ("end", "1970-01-01T00:00:00.000401Z"),
                ("step", "0.001"),
            ],
            r#"invalid parameter "end": end timestamp must not be before start time"#,
        ),
    ] {
        let (status, body) = call(&app, path, &fields, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["errorType"], "bad_data");
        assert_eq!(body["error"], message);
    }
    app.store.close().unwrap();
}

#[tokio::test]
async fn query_wire_forms_types_limits_and_failures() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let (code, body) = call(
        &app,
        INSTANT,
        &[("query", "wrong"), ("time", "1")],
        Some(&[
            ("query", r#""quoted\n text""#),
            ("time", "-0.1234"),
            ("ignored", "1"),
            ("stats", "true"),
        ]),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["result"], json!([-0.123, "quoted\n text"]));
    assert_eq!(body["data"]["resultType"], "string");
    assert!(body["data"]["stats"]["timings"]["evalTotalTime"].is_number());
    let data = get(
        &app,
        INSTANT,
        &[("query", "-0"), ("time", "7.001"), ("limit", "1")],
    )
    .await;
    assert_eq!(
        data["data"],
        json!({"resultType":"scalar","result":[7.001,"-0"]})
    );

    for instance in [b"a", b"b"] {
        write(
            &app,
            &[(b"__name__", b"m"), (b"instance", instance)],
            0,
            1.0,
        )
        .await;
    }
    let data = get(
        &app,
        INSTANT,
        &[("query", "m"), ("time", "0"), ("limit", "1")],
    )
    .await;
    assert_eq!(data["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(data["warnings"], json!(["results truncated due to limit"]));
    let (code, data) = call(
        &app,
        RANGE,
        &[("end", "0")],
        Some(&[
            ("query", "m"),
            ("start", "0"),
            ("step", "1s"),
            ("limit", "1"),
        ]),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{data}");
    assert_eq!(data["data"]["resultType"], "matrix");
    assert_eq!(data["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(data["warnings"], json!(["results truncated due to limit"]));

    for (path, fields, code, kind) in [
        (
            INSTANT,
            vec![("query", "{job=~\".*\"}")],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            INSTANT,
            vec![("query", "missing_function(1)")],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            INSTANT,
            vec![("query", "m"), ("limit", "-1")],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            INSTANT,
            vec![("query", "m"), ("time", "NaN")],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            INSTANT,
            vec![("query", "m"), ("timeout", "0")],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            INSTANT,
            vec![("query", "m"), ("timeout", "0.000000001")],
            StatusCode::SERVICE_UNAVAILABLE,
            "timeout",
        ),
        (
            RANGE,
            vec![("query", "m"), ("start", "2"), ("end", "1"), ("step", "1")],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            RANGE,
            vec![
                ("query", "m[1s]"),
                ("start", "0"),
                ("end", "1"),
                ("step", "1"),
            ],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            RANGE,
            vec![
                ("query", "1"),
                ("start", "0"),
                ("end", "11001"),
                ("step", "1"),
            ],
            StatusCode::BAD_REQUEST,
            "bad_data",
        ),
        (
            INSTANT,
            vec![
                ("query", "sum_over_time(vector(1)[11002s:1s])"),
                ("time", "12000"),
            ],
            StatusCode::UNPROCESSABLE_ENTITY,
            "cost_limit",
        ),
    ] {
        let (status, result) = call(&app, path, &fields, None).await;
        assert_eq!(status, code, "{fields:?}: {result}");
        assert_eq!(result["errorType"], kind);
    }

    let (code, headers, _) = request(&app, Method::PUT, INSTANT, "", String::new()).await;
    assert_eq!(code, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers["allow"], "GET, POST");
    let (code, _, _) = request(&app, Method::POST, INSTANT, "application/json", "{}".into()).await;
    assert_eq!(code, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let (code, _, _) = request(
        &app,
        Method::POST,
        INSTANT,
        "application/x-www-form-urlencoded",
        "x".repeat(65_537),
    )
    .await;
    assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE);
    let permits = app
        .query_slots
        .try_acquire_many(MAX_INFLIGHT as u32)
        .unwrap();
    let (code, result) = call(&app, INSTANT, &[("query", "1")], None).await;
    assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(result["errorType"], "unavailable");
    drop(permits);
}

#[tokio::test]
async fn native_histograms_and_annotations_use_the_prometheus_query_envelope() {
    use hourwing_engine::store::Batch;
    use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};

    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let hist = |n| Histogram {
        schema: 0,
        zero_threshold: 0.125,
        sum: 2.0 * n as f64,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![Span {
            offset: 1,
            length: 1,
        }],
        negative_spans: vec![Span {
            offset: 1,
            length: 1,
        }],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: n * 3,
            zero_count: n,
            positive_deltas: vec![n as i64],
            negative_deltas: vec![n as i64],
        },
    };
    let mut batch = Batch::default();
    batch.push_mixed_series(
        [(b"__name__".as_slice(), b"latency".as_slice())],
        [(1_000, 7.0), (2_000, 99.0), (4_000, 5.0)],
        [(2_000, hist(1)), (3_000, hist(2))],
    );
    app.store.ingest(&mut batch).unwrap();
    app.store.checkpoint().unwrap();

    let first = json!([2, {"count":"3","sum":"2","buckets":[
        [1,"-2","-1","1"], [3,"-0.125","0.125","1"], [0,"1","2","1"]
    ]}]);
    let second = json!([3, {"count":"6","sum":"4","buckets":[
        [1,"-2","-1","2"], [3,"-0.125","0.125","2"], [0,"1","2","2"]
    ]}]);
    let vector = get(&app, INSTANT, &[("query", "latency"), ("time", "2")]).await;
    assert_eq!(
        vector["data"],
        json!({"resultType":"vector","result":[{
            "metric":{"__name__":"latency"}, "histogram":first
        }]})
    );

    let negative = get(&app, INSTANT, &[("query", "-latency"), ("time", "2")]).await;
    assert_eq!(
        negative["data"]["result"],
        json!([{"metric": {}, "histogram": [2, {
            "count":"-3", "sum":"-2", "buckets":[[1,"-2","-1","-1"],[0,"1","2","-1"]]
        }]}])
    );

    let expected = json!({"resultType":"matrix","result":[{
        "metric":{"__name__":"latency"},
        "values":[[1,"7"], [4,"5"]],
        "histograms":[first, second]
    }]});
    let matrix = get(&app, INSTANT, &[("query", "latency[4s]"), ("time", "4")]).await;
    assert_eq!(matrix["data"], expected);
    let range = get(
        &app,
        RANGE,
        &[
            ("query", "latency"),
            ("start", "1"),
            ("end", "4"),
            ("step", "1"),
        ],
    )
    .await;
    assert_eq!(range["data"], expected);

    let rate = get(
        &app,
        RANGE,
        &[
            ("query", "rate(latency[2s])"),
            ("start", "2"),
            ("end", "4"),
            ("step", "1"),
        ],
    )
    .await;
    assert_eq!(rate["warnings"], json!([
        "PromQL warning: encountered a mix of histograms and floats for metric name \"latency\" (1:6)"
    ]));
    assert_eq!(
        rate["data"]["result"],
        json!([{
            "metric":{}, "histograms":[[3, {"count":"3","sum":"2","buckets":[
                [1,"-2","-1","1"], [3,"-0.125","0.125","1"], [0,"1","2","1"]
            ]}]]
        }])
    );
    let mixed = get(
        &app,
        INSTANT,
        &[("query", "max_over_time(\n  latency[4s])"), ("time", "4")],
    )
    .await;
    assert_eq!(mixed["infos"], json!([
        "PromQL info: ignored histograms in a range containing both floats and histograms for metric name \"latency\" (2:3)"
    ]));
    assert_eq!(
        mixed["data"]["result"],
        json!([{"metric":{}, "value":[4,"7"]}])
    );
}

#[tokio::test]
async fn range_query_diagnostics_keep_source_positions_and_merge_bucket_repairs() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for (bound, values) in [
        (b"1".as_slice(), [3.0, 8.0, 2.0]),
        (b"2".as_slice(), [2.0, 9.0, 3.0]),
        (b"+Inf".as_slice(), [5.0, 4.0, 4.0]),
    ] {
        let labels = [
            (b"__name__".as_slice(), b"delay_bucket".as_slice()),
            (b"le".as_slice(), bound),
        ];
        for (i, value) in values.into_iter().enumerate() {
            write(&app, &labels, (i as i64 + 1) * 1_000, value).await;
        }
    }

    let query = "histogram_quantile(0.5,\n  delay_bucket)";
    let range = get(
        &app,
        RANGE,
        &[
            ("query", query),
            ("start", "1"),
            ("end", "3"),
            ("step", "1"),
        ],
    )
    .await;
    assert_eq!(range["infos"], json!([concat!(
        "PromQL info: input to histogram_quantile needed to be fixed for monotonicity ",
        "(see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) ",
        "for metric name \"delay_bucket\", from buckets 2 to +Inf, with a max diff of 5, ",
        "over 8 samples from 1970-01-01T00:00:01Z to 1970-01-01T00:00:02Z (2:3)"
    )]));
    assert_eq!(
        range["data"]["result"][0]["values"]
            .as_array()
            .unwrap()
            .len(),
        3
    );

    let sort = "sort_desc(\n  sort(delay_bucket))";
    let range = get(
        &app,
        RANGE,
        &[("query", sort), ("start", "1"), ("end", "3"), ("step", "1")],
    )
    .await;
    // Annotations deduplicate the same warning text within a query.
    assert_eq!(range["warnings"], json!([
        "PromQL warning: sort is ineffective for range queries since results are always ordered by labels (1:1)"
    ]));
    let fixed = get(
        &app,
        RANGE,
        &[
            ("query", "sort_desc(delay_bucket @ 2)"),
            ("start", "1"),
            ("end", "3"),
            ("step", "1"),
        ],
    )
    .await;
    assert!(fixed.get("warnings").is_none());
    let fixed = get(
        &app,
        RANGE,
        &[
            ("query", "histogram_quantile(0.5, delay_bucket @ 2)"),
            ("start", "1"),
            ("end", "3"),
            ("step", "1"),
        ],
    )
    .await;
    let info = fixed["infos"][0].as_str().unwrap();
    assert!(info.contains("over 1 samples from 1970-01-01T00:00:01Z to 1970-01-01T00:00:01Z"));
    let invalid = get(
        &app,
        RANGE,
        &[
            ("query", "quantile(\n (time() - 3), delay_bucket)"),
            ("start", "1"),
            ("end", "5"),
            ("step", "1"),
        ],
    )
    .await;
    assert_eq!(
        invalid["warnings"],
        json!([
            "PromQL warning: quantile value should be between 0 and 1, got -2 (2:3)",
            "PromQL warning: quantile value should be between 0 and 1, got 2 (2:3)",
        ])
    );
    let single = get(&app, INSTANT, &[("query", sort), ("time", "2")]).await;
    assert!(single.get("warnings").is_none());
}
