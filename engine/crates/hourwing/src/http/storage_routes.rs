use super::owned_query_routes::{post_sample, request, request_with_headers};
use super::*;
use hourwing_engine::store::StoreConfig;
use hourwing_remote::{
    encode_series, for_each_series, snappy_compress, snappy_decompress, Sample, SeriesBuf,
};
use serde_json::{json, Value};

type Series = (Vec<(Vec<u8>, Vec<u8>)>, Vec<(i64, u64)>);

fn app(dir: &std::path::Path) -> Arc<App> {
    let config = StoreConfig {
        background: false,
        ..StoreConfig::default()
    };
    let store = Arc::new(Store::open(RealFs::default(), dir, config).unwrap());
    Arc::new(App::new(store.clone(), store))
}

fn varint(out: &mut Vec<u8>, value: u64) {
    let mut value = value;
    while value >= 128 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn message(out: &mut Vec<u8>, field: u8, body: &[u8]) {
    varint(out, (u64::from(field) << 3) | 2);
    varint(out, body.len() as u64);
    out.extend_from_slice(body);
}

fn query(out: &mut Vec<u8>, start: i64, end: i64, matchers: &[(u8, &str, &str)]) {
    let mut body = vec![8];
    varint(&mut body, start as u64);
    body.push(16);
    varint(&mut body, end as u64);
    for &(op, name, value) in matchers {
        let mut matcher = vec![8, op];
        message(&mut matcher, 2, name.as_bytes());
        message(&mut matcher, 3, value.as_bytes());
        message(&mut body, 3, &matcher);
    }
    // ReadHints.start_ms = 55. Bounds come from Query, including when hints are present.
    message(&mut body, 4, &[24, 55]);
    message(out, 1, &body);
}

fn proto_post(endpoint: &str, compressed: Vec<u8>) -> Request<Full<Bytes>> {
    Request::post(endpoint)
        .header("host", "hourwing")
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(compressed)))
        .unwrap()
}

fn results(compressed: &[u8]) -> Vec<Vec<Series>> {
    let mut decoded = Vec::new();
    snappy_decompress(compressed, 32 << 20, &mut decoded).unwrap();
    let mut cursor = decoded.as_slice();
    let mut results = Vec::new();
    let mut scratch = SeriesBuf::default();
    while let [key, rest @ ..] = cursor {
        assert_eq!(*key, 0x0a);
        let (len, prefix) = rest
            .iter()
            .enumerate()
            .try_fold(0usize, |value, (i, &byte)| {
                let value = value | (usize::from(byte & 0x7f) << (7 * i));
                if byte < 128 {
                    Err((value, i + 1))
                } else {
                    Ok(value)
                }
            })
            .unwrap_err();
        let (body, rest) = rest[prefix..].split_at(len);
        cursor = rest;
        let mut series = Vec::new();
        // A QueryResult and a sample-only WriteRequest use the same TimeSeries field.
        for_each_series(body, &mut scratch, |s| {
            series.push((
                s.labels
                    .iter()
                    .map(|l| (l.name.to_vec(), l.value.to_vec()))
                    .collect(),
                s.samples
                    .iter()
                    .map(|s| (s.timestamp, s.value.to_bits()))
                    .collect(),
            ));
            Ok(())
        })
        .unwrap();
        results.push(series);
    }
    results
}

#[cfg(unix)]
#[tokio::test]
async fn successor_routes_read_data_and_deny_all_mutation_methods() {
    let dir = tempfile::tempdir().unwrap();
    let original = app(dir.path());
    let mut raw = Vec::new();
    metric(&mut raw, "m", 2, "sample help", "seconds");
    encode_series(
        &mut raw,
        &[(b"__name__", b"m")],
        &[Sample {
            timestamp: 1000,
            value: 3.0,
        }],
    );
    assert_eq!(
        request(
            &original,
            proto_post("/api/v1/write", snappy_compress(&raw))
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    let read_only = Arc::new(App::new(
        original.store.clone(),
        Arc::new(write_ack::OfflineReader),
    ));
    let exchange = |req| {
        let app = read_only.clone();
        super::owned_query_routes::request_route(req, move |req| app.clone().route_successor(req))
    };
    let before = read_only.store.stats();
    for path in [
        "/api/v1/write",
        "/api/v1/push",
        "/internal/checkpoint",
        "/internal/force_merge",
    ] {
        for method in [
            Method::GET,
            Method::POST,
            Method::HEAD,
            Method::PUT,
            Method::DELETE,
            Method::PATCH,
        ] {
            let body = if method == Method::POST {
                Bytes::from(snappy_compress(&raw))
            } else {
                Bytes::new()
            };
            let req = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "hourwing")
                .header("content-encoding", "snappy")
                .body(Full::new(body))
                .unwrap();
            assert_eq!(exchange(req).await.0, StatusCode::FORBIDDEN);
        }
    }
    let after = read_only.store.stats();
    assert_eq!(
        (after.next_lsn, after.checkpoints, after.disk_parts),
        (before.next_lsn, before.checkpoints, before.disk_parts)
    );
    for (uri, expected) in [
        (
            "/api/v1/metadata?metric=m",
            json!([{"type":"gauge","help":"sample help","unit":"seconds"}]),
        ),
        ("/api/v1/query?query=m&time=1", json!([1, "3"])),
    ] {
        let req = Request::get(uri)
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let (status, _, body) = exchange(req).await;
        assert_eq!(status, StatusCode::OK);
        let json: Value = serde_json::from_slice(&body).unwrap();
        let result = if uri.starts_with("/api/v1/metadata") {
            &json["data"]["m"]
        } else {
            &json["data"]["result"][0]["value"]
        };
        assert_eq!(result, &expected);
    }
    let mut request_body = Vec::new();
    query(&mut request_body, 1000, 1000, &[(0, "__name__", "m")]);
    let (status, _, body) =
        exchange(proto_post("/api/v1/read", snappy_compress(&request_body))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(results(&body)[0][0].1, [(1000, 3.0f64.to_bits())]);
}

#[tokio::test]
async fn remote_read_order_bounds_matchers_and_values_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let original = app(dir.path());
    let first: &[(&[u8], &[u8])] = &[(b"job", b"x"), (b"__name__", b"m")];
    let second: &[(&[u8], &[u8])] = &[(b"__name__", b"m"), (b"job", b"y"), (b"zone", b"west")];
    let third: &[(&[u8], &[u8])] = &[(b"__name__", b"n")];
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    for (labels, ts, value) in [
        (first, -2, 5.0),
        (first, -1, 9.0),
        (first, -1, -0.0),
        (first, 0, stale),
        (first, 1, 6.0),
        (second, 0, 11.0),
        (third, 0, f64::INFINITY),
    ] {
        assert_eq!(
            post_sample(&original, labels, ts, value).await.0,
            StatusCode::NO_CONTENT
        );
    }

    let mut raw = Vec::new();
    query(
        &mut raw,
        -1,
        0,
        &[(0, "__name__", "m"), (2, "job", "x|y"), (0, "zone", "")],
    );
    query(&mut raw, -1, 0, &[(0, "__name__", "absent")]);
    query(&mut raw, 0, 0, &[(1, "job", "x"), (3, "zone", "w.*")]);
    query(&mut raw, 0, 0, &[]);
    query(&mut raw, 0, 0, &[(0, "", "")]);
    message(&mut raw, 2, &[1, 19, 0]); // Prefer streamed, then an unknown type, then SAMPLES.

    let check = |body: Bytes| {
        let parsed = results(&body);
        let expected_first = vec![
            (b"__name__".to_vec(), b"m".to_vec()),
            (b"job".to_vec(), b"x".to_vec()),
        ];
        let expected_third = vec![(b"__name__".to_vec(), b"n".to_vec())];
        assert_eq!(parsed.len(), 5);
        assert_eq!(
            parsed[0],
            [(
                expected_first,
                vec![(-1, (-0.0f64).to_bits()), (0, stale.to_bits())]
            )]
        );
        assert!(parsed[1].is_empty());
        assert_eq!(
            parsed[2],
            [(expected_third, vec![(0, f64::INFINITY.to_bits())])]
        );
        assert_eq!(parsed[3].len(), 3);
        assert_eq!(parsed[4], parsed[3]);
    };
    let (status, headers, body) =
        request_with_headers(&original, proto_post("/api/v1/read", snappy_compress(&raw))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "application/x-protobuf");
    assert_eq!(headers["content-encoding"], "snappy");
    assert_eq!(headers["x-prometheus-remote-read-version"], "0.1.0");
    check(body);

    original.store.close().unwrap();
    drop(original);
    let reopened = app(dir.path());
    let (status, body) =
        request(&reopened, proto_post("/api/v1/read", snappy_compress(&raw))).await;
    assert_eq!(status, StatusCode::OK);
    check(body);
}

#[tokio::test]
async fn remote_read_rejects_invalid_protocol_and_bounds_requests() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let get = Request::get("/api/v1/read")
        .header("host", "hourwing")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status, headers, _) = request_with_headers(&app, get).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers["allow"], "POST");

    let mut reversed = Vec::new();
    query(&mut reversed, 1, 0, &[]);
    let mut bad_regex = Vec::new();
    query(&mut bad_regex, 0, 1, &[(2, "job", "(")]);
    let mut bad_type = Vec::new();
    query(&mut bad_type, 0, 1, &[(4, "job", "x")]);
    let mut too_many = Vec::new();
    for _ in 0..33 {
        message(&mut too_many, 1, &[]);
    }
    let mut too_many_matchers = Vec::new();
    query(&mut too_many_matchers, 0, 0, &[(0, "job", "x"); 65]);
    for (bytes, code, diagnostic) in [
        (vec![0x80], StatusCode::BAD_REQUEST, "snappy"),
        (
            b"\xff\x06\x00\x00sNaPpY".to_vec(),
            StatusCode::BAD_REQUEST,
            "snappy",
        ),
        (
            snappy_compress(&[0x0a, 0x02, 0]),
            StatusCode::BAD_REQUEST,
            "truncated field",
        ),
        (
            snappy_compress(&[0x0a, 5, 0x1a, 3, 0x12, 1, 0xff]),
            StatusCode::BAD_REQUEST,
            "invalid UTF-8",
        ),
        (
            snappy_compress(&[0x0a, 4, 0x22, 2, 0x10, 0]),
            StatusCode::BAD_REQUEST,
            "wrong wire type for ReadHints",
        ),
        (
            snappy_compress(&[0x12, 1, 1]),
            StatusCode::BAD_REQUEST,
            "supported remote read response type",
        ),
        (
            snappy_compress(&reversed),
            StatusCode::BAD_REQUEST,
            "start timestamp",
        ),
        (
            snappy_compress(&bad_regex),
            StatusCode::BAD_REQUEST,
            "bad regex",
        ),
        (
            snappy_compress(&bad_type),
            StatusCode::BAD_REQUEST,
            "unknown label matcher type",
        ),
        (
            snappy_compress(&too_many),
            StatusCode::PAYLOAD_TOO_LARGE,
            "too many remote read queries",
        ),
        (
            snappy_compress(&too_many_matchers),
            StatusCode::PAYLOAD_TOO_LARGE,
            "too many matchers",
        ),
        (
            snappy_compress(&vec![0u8; (4 << 20) + 1]),
            StatusCode::PAYLOAD_TOO_LARGE,
            "decoded body",
        ),
        (
            vec![0u8; (1 << 20) + 1],
            StatusCode::PAYLOAD_TOO_LARGE,
            "compressed body",
        ),
    ] {
        let (status, headers, body) =
            request_with_headers(&app, proto_post("/api/v1/read", bytes)).await;
        assert_eq!(status, code, "{body:?}");
        assert_eq!(headers["content-type"], "text/plain; charset=utf-8");
        assert!(headers.get("content-encoding").is_none());
        assert!(
            std::str::from_utf8(&body).unwrap().contains(diagnostic),
            "{body:?}"
        );
    }

    let mut unsupported_encoding = proto_post("/api/v1/read", Vec::new());
    unsupported_encoding
        .headers_mut()
        .insert("content-encoding", "gzip".parse().unwrap());
    assert_eq!(
        request(&app, unsupported_encoding).await.0,
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    let permit = app
        .read_slots
        .acquire_many(remote_read::MAX_INFLIGHT as u32)
        .await
        .unwrap();
    let empty = snappy_compress(&[]);
    assert_eq!(
        request(&app, proto_post("/api/v1/read", empty.clone()))
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(permit);
    // Unset, empty packed and unpacked SAMPLES accepted_response_types are legal.
    for raw in [
        &[0x0a, 0][..],
        &[0x0a, 0, 0x12, 0],
        &[0x0a, 0, 0x10, 1, 0x10, 0],
    ] {
        let (status, body) = request(&app, proto_post("/api/v1/read", snappy_compress(raw))).await;
        assert_eq!(status, StatusCode::OK, "{body:?}");
        assert_eq!(results(&body), [Vec::<Series>::new()]);
    }
}

fn metric(out: &mut Vec<u8>, family: &str, kind: u8, help: &str, unit: &str) {
    let mut entry = vec![8, kind];
    message(&mut entry, 2, family.as_bytes());
    message(&mut entry, 4, help.as_bytes());
    message(&mut entry, 5, unit.as_bytes());
    message(out, 3, &entry);
}

async fn get_json(app: &Arc<App>, uri: &str, expected: StatusCode) -> Value {
    let req = Request::get(uri)
        .header("host", "hourwing")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status, body) = request(app, req).await;
    assert_eq!(status, expected, "{uri}: {body:?}");
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn remote_write_negotiates_schema_and_encoding_before_append() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[("__name__", "negotiation_test")],
        &[Sample {
            timestamp: 1000,
            value: 3.0,
        }],
    );
    let body = Bytes::from(snappy_compress(&raw));
    let post = |path, headers: &[(&str, &str)]| {
        let mut req = Request::post(path).header("host", "hourwing");
        for &(name, value) in headers {
            req = req.header(name, value);
        }
        req.body(Full::new(body.clone())).unwrap()
    };

    let rejected: &[&[(&str, &str)]] = &[
        &[(
            "content-type",
            "application/x-protobuf;proto=prometheus.ReadRequest",
        )],
        &[("content-type", "application/json")],
        &[(
            "content-type",
            "application/x-protobuf;proto=prometheus.WriteRequest;proto=prometheus.ReadRequest",
        )],
        &[
            ("content-type", "application/x-protobuf"),
            ("content-type", "application/json"),
        ],
        &[(
            "content-type",
            "application/x-protobuf;proto=prometheus.WriteRequest;mode=stateless",
        )],
        &[("content-type", "application/x-protobuf;proto=")],
        &[("content-encoding", "gzip")],
        &[("content-encoding", "snappy, snappy")],
        &[("content-encoding", "snappy"), ("content-encoding", "gzip")],
    ];
    let mut unexpected = Vec::new();
    let mut hints = Vec::new();
    for path in ["/api/v1/write", "/api/v1/push"] {
        for &headers in rejected {
            let (status, response, _) = request_with_headers(&app, post(path, headers)).await;
            if status != StatusCode::UNSUPPORTED_MEDIA_TYPE {
                unexpected.push((path, headers, status));
            } else {
                hints.push((headers[0].0, response));
            }
        }
    }
    assert!(
        unexpected.is_empty(),
        "unexpected responses: {unexpected:?}"
    );
    for (name, response) in hints {
        if name == "content-encoding" {
            assert_eq!(response["accept-encoding"], "snappy");
        } else {
            assert_eq!(
                response["accept"],
                "application/x-protobuf, application/x-protobuf;proto=prometheus.WriteRequest, application/x-protobuf;proto=io.prometheus.write.v2.Request"
            );
            assert!(!response.contains_key("accept-encoding"));
        }
    }
    assert_eq!(
        get_json(&app, "/api/v1/series/count", StatusCode::OK).await["data"],
        json!([0])
    );

    for headers in [
        &[][..], // Older senders may omit the representation headers.
        &[(
            "content-type",
            "application/x-protobuf;proto=prometheus.WriteRequest",
        )],
        &[
            (
                "content-type",
                "Application/X-Protobuf \t; \tPrOtO=\"prometheus\\.WriteRequest\"",
            ),
            ("content-encoding", "SnApPy"),
            ("x-prometheus-remote-write-version", "2.0.0"),
        ],
    ] {
        let (status, body) = request(&app, post("/api/v1/push", headers)).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{headers:?}: {body:?}");
    }
}

#[tokio::test]
async fn rw2_counts_only_durable_values_and_rejects_a_bad_tail_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let post = |raw: &[u8]| {
        Request::post("/api/v1/write")
            .header("host", "hourwing")
            .header(
                "content-type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            )
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(raw))))
            .unwrap()
    };
    let mut raw = Vec::new();
    for symbol in ["", "__name__", "temperature", "latency"] {
        message(&mut raw, 4, symbol.as_bytes());
    }
    let mut floats = Vec::new();
    message(&mut floats, 1, &[1, 2]);
    let mut sample = vec![16, 10, 24]; // zero, timestamp 10 ms, start -5 ms
    varint(&mut sample, (-5_i64) as u64);
    message(&mut floats, 2, &sample);
    message(&mut raw, 5, &floats);

    // Three buckets with one observation each. The two finite boundaries are
    // encoded in field 16 of the pinned RW2 histogram schema.
    let mut histogram = vec![8, 3, 32, 105, 90, 2, 16, 3, 98, 3, 2, 0, 0, 120, 10];
    let bounds: Vec<_> = [0.3_f64, 1.0]
        .into_iter()
        .flat_map(f64::to_le_bytes)
        .collect();
    message(&mut histogram, 16, &bounds);
    varint(&mut histogram, 17 << 3);
    varint(&mut histogram, 11);
    let mut series = Vec::new();
    message(&mut series, 1, &[1, 3]);
    message(&mut series, 3, &histogram);
    message(&mut raw, 5, &series);

    let (code, body) = request(&app, proto_post("/api/v1/write", snappy_compress(&raw))).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("decoding prometheus.WriteRequest"));
    for tail in [
        &[10, 2, 1, 99][..],                  // invalid symbol reference
        &[10, 2, 1, 2, 18, 4, 16, 11, 26, 0], // start timestamp has the wrong wire type
        &[10, 2, 1, 3, 34, 0],                // exemplar
    ] {
        let mut broken = raw.clone();
        message(&mut broken, 5, tail);
        let (code, headers, _) = request_with_headers(&app, post(&broken)).await;
        assert_eq!(code, StatusCode::BAD_REQUEST);
        for name in ["samples", "histograms", "exemplars"] {
            assert_eq!(
                headers[format!("x-prometheus-remote-write-{name}-written")],
                "0"
            );
        }
        assert_eq!(app.store.stats().series, 0);
    }

    let mut v1 = Vec::new();
    encode_series(
        &mut v1,
        &[("__name__", "temperature")],
        &[Sample {
            timestamp: 10,
            value: 0.0,
        }],
    );
    let mut label = Vec::new();
    message(&mut label, 1, b"__name__");
    message(&mut label, 2, b"latency");
    let mut series = Vec::new();
    message(&mut series, 1, &label);
    message(&mut series, 4, &histogram);
    message(&mut v1, 1, &series);
    let (code, body) = request(&app, proto_post("/api/v1/push", snappy_compress(&v1))).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8(body.to_vec())
        .unwrap()
        .contains("require remote write 2.0"));
    assert_eq!(app.store.stats().series, 0);

    let (code, headers, body) = request_with_headers(&app, post(&raw)).await;
    assert_eq!(code, StatusCode::NO_CONTENT, "{body:?}");
    assert_eq!(headers["x-prometheus-remote-write-samples-written"], "1");
    assert_eq!(headers["x-prometheus-remote-write-histograms-written"], "1");
    assert_eq!(headers["x-prometheus-remote-write-exemplars-written"], "0");
    assert_eq!(app.store.stats().series, 2);
    assert!(app.store.checkpoint().unwrap());
    let blocks = get_json(&app, "/api/v1/status/tsdb/blocks", StatusCode::OK).await;
    let stats = &blocks["data"]["blocks"][0]["stats"];
    assert_eq!(stats["numSamples"], 2);
    assert_eq!(stats["numFloatSamples"], 1);
    assert_eq!(stats["numHistogramSamples"], 1);
    let features = get_json(&app, "/api/v1/features", StatusCode::OK).await;
    assert_eq!(features["data"]["tsdb"]["native_histograms"], true);
    let export = Request::get("/api/v1/export?match%5B%5D=latency")
        .header("host", "hourwing")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (code, message) = request(&app, export).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(std::str::from_utf8(&message)
        .unwrap()
        .contains("/api/v1/read"));
    app.store.close().unwrap();
    drop(app);

    let reopened = self::app(dir.path());
    for (name, start) in [("temperature", "-0.005"), ("latency", "0.011")] {
        let uri = format!("/api/v1/query?query=start_timestamp({name})&time=0.010");
        let reply = get_json(&reopened, &uri, StatusCode::OK).await;
        assert_eq!(
            reply["data"]["result"],
            json!([{"metric":{}, "value":[0.010,start]}])
        );
    }
    let uri = "/api/v1/query_range?query=start_timestamp(latency)&start=0.010&end=0.020&step=0.010";
    for (setting, expected) in [
        ("False", StatusCode::OK),
        ("maybe", StatusCode::BAD_REQUEST),
    ] {
        let req = Request::get(uri)
            .header("host", "hourwing")
            .header("x-prometheus-use-start-timestamps", setting)
            .body(Full::new(Bytes::new()))
            .unwrap();
        let (status, body) = request(&reopened, req).await;
        assert_eq!(status, expected, "{body:?}");
        let reply: Value = serde_json::from_slice(&body).unwrap();
        if status == StatusCode::OK {
            assert_eq!(reply["data"], json!({"resultType":"matrix", "result":[]}));
        } else {
            assert_eq!(reply["errorType"], "bad_data");
            assert!(reply["error"]
                .as_str()
                .unwrap()
                .contains("strconv.ParseBool"));
        }
    }
    // A subsequent RW1 float replaces the entire histogram, including its start.
    let labels: &[(&[u8], &[u8])] = &[(b"__name__", b"latency")];
    assert_eq!(
        post_sample(&reopened, labels, 10, 2.0).await.0,
        StatusCode::NO_CONTENT
    );
    let uri = "/api/v1/query?query=start_timestamp(latency)&time=0.010";
    let reply = get_json(&reopened, uri, StatusCode::OK).await;
    assert_eq!(
        reply["data"]["result"],
        json!([{"metric":{}, "value":[0.010,"0"]}])
    );
    reopened.store.close().unwrap();
}

#[tokio::test]
async fn remote_write_rejects_invalid_histograms_and_exemplars_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let mut label = Vec::new();
    message(&mut label, 1, b"__name__");
    message(&mut label, 2, b"request_duration_seconds");

    for (field, payload, error) in [
        (4, &b"\x08\x02\x30\x01\x78\xe8\x07"[..], "histogram"), // count=2 but only one observation
        (
            3,
            &b"\x11\x00\x00\x00\x00\x00\x00\xf0\x3f\x18\xe8\x07"[..],
            "exemplars",
        ), // value=1, timestamp=1000
    ] {
        let mut series = Vec::new();
        message(&mut series, 1, &label);
        message(&mut series, field, payload);
        let mut extension_only = Vec::new();
        message(&mut extension_only, 1, &series);

        let mut mixed = Vec::new();
        metric(
            &mut mixed,
            "request_duration_seconds",
            3,
            "Request duration",
            "seconds",
        );
        encode_series(
            &mut mixed,
            &[
                ("__name__", "request_duration_seconds_bucket"),
                ("le", "+Inf"),
            ],
            &[Sample {
                timestamp: 1000,
                value: 1.0,
            }],
        );
        mixed.extend_from_slice(&extension_only);
        for (path, raw) in [("/api/v1/write", extension_only), ("/api/v1/push", mixed)] {
            let (status, response) = request(&app, proto_post(path, snappy_compress(&raw))).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {response:?}");
            assert!(std::str::from_utf8(&response).unwrap().contains(error));
        }
    }
    assert_eq!(
        get_json(&app, "/api/v1/series/count", StatusCode::OK).await["data"],
        json!([0])
    );
    assert_eq!(
        get_json(&app, "/api/v1/metadata", StatusCode::OK).await["data"],
        json!({})
    );
    app.store.close().unwrap();
}

#[tokio::test]
async fn remote_write_classic_histogram_roundtrips_as_float_series() {
    let dir = tempfile::tempdir().unwrap();
    let original = app(dir.path());
    let mut raw = Vec::new();
    metric(
        &mut raw,
        "request_duration_seconds",
        3,
        "Request duration",
        "seconds",
    );
    let rows: &[(&[(&str, &str)], f64)] = &[
        (
            &[
                ("__name__", "request_duration_seconds_bucket"),
                ("le", "0.5"),
            ],
            1.0,
        ),
        (
            &[
                ("__name__", "request_duration_seconds_bucket"),
                ("le", "+Inf"),
            ],
            2.0,
        ),
        (&[("__name__", "request_duration_seconds_count")], 2.0),
        (&[("__name__", "request_duration_seconds_sum")], 1.25),
    ];
    for &(labels, value) in rows {
        encode_series(
            &mut raw,
            labels,
            &[Sample {
                timestamp: 1000,
                value,
            }],
        );
    }
    let (status, body) = request(
        &original,
        proto_post("/api/v1/write", snappy_compress(&raw)),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body:?}");
    assert_eq!(
        get_json(
            &original,
            "/api/v1/metadata?metric=request_duration_seconds",
            StatusCode::OK
        )
        .await["data"],
        json!({"request_duration_seconds":[{"type":"histogram","help":"Request duration","unit":"seconds"}]})
    );
    original.store.close().unwrap();
    drop(original);

    let reopened = app(dir.path());
    let mut read = Vec::new();
    query(
        &mut read,
        1000,
        1000,
        &[(2, "__name__", "request_duration_seconds_(bucket|count|sum)")],
    );
    let (status, body) = request(
        &reopened,
        proto_post("/api/v1/read", snappy_compress(&read)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let mut actual = results(&body).pop().unwrap();
    actual.sort();
    let mut expected = rows
        .iter()
        .map(|&(labels, value)| {
            let labels = labels
                .iter()
                .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()))
                .collect();
            (labels, vec![(1000, value.to_bits())])
        })
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn metadata_reports_only_advertised_information_and_samples_still_discover() {
    let dir = tempfile::tempdir().unwrap();
    let original = app(dir.path());
    let old: &[(&[u8], &[u8])] = &[(b"__name__", b"samples_only_total")];
    assert_eq!(
        post_sample(&original, old, 0, 1.0).await.0,
        StatusCode::NO_CONTENT
    );
    let mut raw = Vec::new();
    metric(&mut raw, "requests", 1, "Requests completed", "requests");
    metric(&mut raw, "requests", 1, "Requests completed", "requests");
    metric(&mut raw, "requests", 1, "Alternate help", "");
    metric(&mut raw, "unknown_from_sender", 0, "Has help", "");
    message(&mut raw, 3, &[0x80]); // Malformed metadata used to be skipped.
    encode_series(
        &mut raw,
        &[(b"__name__", b"requests")],
        &[Sample {
            timestamp: 0,
            value: 3.0,
        }],
    );
    assert_eq!(
        request(
            &original,
            proto_post("/api/v1/write", snappy_compress(&raw))
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );

    let mut rejected = Vec::new();
    metric(&mut rejected, "rejected", 2, "", "");
    rejected.push(0); // Invalid top-level WriteRequest tag after its metadata.
    assert_eq!(
        request(
            &original,
            proto_post("/api/v1/write", snappy_compress(&rejected))
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    let mut metadata_only = Vec::new();
    metric(
        &mut metadata_only,
        "temperature",
        2,
        "Measured temperature",
        "celsius",
    );
    assert_eq!(
        request(
            &original,
            proto_post("/api/v1/push", snappy_compress(&metadata_only))
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    let mut rw2 = Vec::new();
    for symbol in ["", "__name__", "water_depth", "Measured depth", "meters"] {
        message(&mut rw2, 4, symbol.as_bytes());
    }
    let mut series = Vec::new();
    message(&mut series, 1, &[1, 2]);
    message(&mut series, 5, &[8, 2, 24, 3, 32, 4]);
    message(&mut rw2, 5, &series);
    let post_rw2 = Request::post("/api/v1/write")
        .header("host", "hourwing")
        .header(
            "content-type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(&rw2))))
        .unwrap();
    let (code, headers, body) = request_with_headers(&original, post_rw2).await;
    assert_eq!(code, StatusCode::NO_CONTENT, "{body:?}");
    assert_eq!(headers["x-prometheus-remote-write-samples-written"], "0");
    let discovery = json!({"status":"success","data":["requests","samples_only_total"]});
    assert_eq!(
        get_json(&original, "/api/v1/label/__name__/values", StatusCode::OK).await,
        discovery
    );
    let untyped = json!({"status":"success","data":{}});
    for name in ["samples_only_total", "rejected"] {
        assert_eq!(
            get_json(
                &original,
                &format!("/api/v1/metadata?metric={name}"),
                StatusCode::OK
            )
            .await,
            untyped
        );
    }
    let all = get_json(&original, "/api/v1/metadata", StatusCode::OK).await;
    assert_eq!(all["data"]["requests"].as_array().unwrap().len(), 2);
    assert_eq!(
        all["data"]["temperature"][0],
        json!({"type":"gauge","help":"Measured temperature","unit":"celsius"})
    );
    assert_eq!(
        all["data"]["unknown_from_sender"][0],
        json!({"type":"unknown","help":"Has help","unit":""})
    );
    assert_eq!(
        all["data"]["water_depth"][0],
        json!({"type":"gauge","help":"Measured depth","unit":"meters"})
    );
    let specific = get_json(
        &original,
        "/api/v1/metadata?metric=requests&limit_per_metric=1",
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        specific,
        json!({"status":"success","data":{"requests":[{"type":"counter","help":"Requests completed","unit":"requests"}]}})
    );
    assert_eq!(
        get_json(&original, "/api/v1/metadata?limit=0", StatusCode::OK).await,
        untyped
    );
    assert_eq!(
        get_json(
            &original,
            "/api/v1/metadata?limit=bad",
            StatusCode::BAD_REQUEST
        )
        .await["errorType"],
        "bad_data"
    );

    original.store.close().unwrap();
    drop(original);
    let reopened = app(dir.path());
    assert_eq!(
        get_json(&reopened, "/api/v1/metadata", StatusCode::OK).await,
        all
    );
    assert_eq!(
        get_json(&reopened, "/api/v1/label/__name__/values", StatusCode::OK).await,
        discovery
    );
}

#[tokio::test]
async fn p1_supported_samples_and_unsupported_exemplars_are_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let sample = Sample {
        timestamp: 1000,
        value: 42.0,
    };
    let mut raw = Vec::new();
    encode_series(&mut raw, &[("__name__", "temperature")], &[sample]);
    let mut mixed = raw.clone();
    let mut label = Vec::new();
    message(&mut label, 1, b"__name__");
    message(&mut label, 2, b"temperature");
    let mut series = Vec::new();
    message(&mut series, 1, &label);
    let mut exemplar = vec![0x11];
    exemplar.extend(1.0_f64.to_le_bytes());
    exemplar.extend([0x18, 0x01]);
    message(&mut series, 3, &exemplar);
    message(&mut mixed, 1, &series);
    let (status, body) = request(&app, proto_post("/api/v1/write", snappy_compress(&mixed))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(std::str::from_utf8(&body).unwrap().contains("exemplars"));
    assert_eq!(app.store.stats().series, 0);
    let (status, body) = request(&app, proto_post("/api/v1/write", snappy_compress(&raw))).await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "ordinary sample accepted: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(app.store.stats().series, 1);
}

#[tokio::test]
async fn p1_valid_rw2_series_is_counted_after_append() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let mut raw = Vec::new();
    for symbol in ["", "__name__", "temperature"] {
        message(&mut raw, 4, symbol.as_bytes());
    }
    let mut series = Vec::new();
    message(&mut series, 1, &[1, 2]);
    message(&mut series, 2, &[16, 10]);
    message(&mut raw, 5, &series);
    let req = Request::post("/api/v1/write")
        .header("host", "hourwing")
        .header(
            "content-type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(&raw))))
        .unwrap();
    let (code, headers, _) = request_with_headers(&app, req).await;
    assert_eq!(code, StatusCode::NO_CONTENT, "valid RW2 schema");
    assert_eq!(headers["x-prometheus-remote-write-samples-written"], "1");
    assert_eq!(app.store.stats().series, 1);
}

#[tokio::test]
async fn p1_single_node_rw2_nonzero_start() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let mut raw = Vec::new();
    for symbol in ["", "__name__", "temperature"] {
        message(&mut raw, 4, symbol.as_bytes());
    }
    let mut series = Vec::new();
    message(&mut series, 1, &[1, 2]);
    let mut sample = vec![16, 10, 24];
    varint(&mut sample, (-5_i64) as u64);
    message(&mut series, 2, &sample);
    message(&mut raw, 5, &series);
    let req = Request::post("/api/v1/write")
        .header("host", "hourwing")
        .header(
            "content-type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .header("content-encoding", "snappy")
        .body(Full::new(Bytes::from(snappy_compress(&raw))))
        .unwrap();
    let (status, body) = request(&app, req).await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "{}",
        String::from_utf8_lossy(&body)
    );
    let reply = get_json(
        &app,
        "/api/v1/query?query=start_timestamp(temperature)&time=0.010",
        StatusCode::OK,
    )
    .await;
    assert_eq!(reply["data"]["result"][0]["value"][1], "-0.005");
}
