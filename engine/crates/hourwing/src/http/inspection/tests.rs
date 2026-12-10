use super::*;
use crate::http::owned_query_routes::{post_sample, request_with_headers};
use hourwing_engine::labels::Label;
use hourwing_engine::store::StoreConfig;
use hourwing_faultfs::RealFs;
use hyper::Method;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

const STATUS: &str = "/api/v1/status/tsdb";
const BLOCKS: &str = "/api/v1/status/tsdb/blocks";
const SERIES: &str = "/api/v1/series";
const LABELS: &str = "/api/v1/labels";
const INSTANCES: &str = "/api/v1/label/instance/values";
const ZONES: &str = "/api/v1/label/zone/values";

fn app(root: &Path) -> Arc<App> {
    let config = StoreConfig {
        background: false,
        ..StoreConfig::default()
    };
    let store = Arc::new(S::open(RealFs::default(), root, config).unwrap());
    Arc::new(App::new(store.clone(), store))
}

fn form(params: &[(&str, &str)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params.iter().copied())
        .finish()
}

async fn call(
    app: &Arc<App>,
    method: Method,
    uri: &str,
    body: String,
    status: StatusCode,
) -> Value {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("host", "hourwing")
        .header(
            "content-type",
            "application/x-www-form-urlencoded; charset=UTF-8",
        )
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    let (code, headers, body) = request_with_headers(app, req).await;
    assert_eq!(code, status, "{uri}: {body:?}");
    assert_eq!(headers["content-type"], "application/json");
    serde_json::from_slice(&body).unwrap()
}

async fn get(app: &Arc<App>, uri: &str, params: &[(&str, &str)]) -> Value {
    let uri = format!("{uri}?{}", form(params));
    call(app, Method::GET, &uri, String::new(), StatusCode::OK).await
}

async fn write(app: &Arc<App>, labels: &[Label<'_>], ts: i64, value: f64) {
    let (status, body) = post_sample(app, labels, ts, value).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body:?}");
}

#[tokio::test]
async fn status_and_blocks_reflect_staging_seal_checkpoint_merge_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let initial = app(dir.path());
    let empty = get(&initial, STATUS, &[]).await;
    assert_eq!(
        empty,
        json!({"status": "success", "data": {
            "headStats": {"numSeries": 0, "numLabelPairs": 0, "chunkCount": 0, "minTime": i64::MAX, "maxTime": i64::MIN},
            "seriesCountByMetricName": [], "labelValueCountByLabelName": [],
            "memoryInBytesByLabelName": [], "seriesCountByLabelValuePair": []
        }})
    );
    assert_eq!(
        get(&initial, BLOCKS, &[]).await["data"],
        json!({"blocks": []})
    );
    assert_eq!(get(&initial, LABELS, &[]).await["data"], json!([]));

    let a: &[Label<'_>] = &[
        (b"__name__", b"requests_total"),
        (b"instance", b"alpha"),
        (b"job", b"api"),
        (b"zone", b"eu"),
    ];
    let b: &[Label<'_>] = &[
        (b"__name__", b"requests_total"),
        (b"instance", "β".as_bytes()),
        (b"job", b"api"),
    ];
    let c: &[Label<'_>] = &[
        (b"__name__", b"temperature"),
        (b"instance", b"alpha"),
        (b"job", b"room"),
        (b"rack", b"r"),
    ];
    write(&initial, a, -1, 1.0).await;
    let cut = initial.store.head_status();
    write(&initial, a, -1, 2.0).await;
    write(&initial, a, 0, 3.0).await;
    write(&initial, b, 1, 4.0).await;
    write(&initial, c, 2, 5.0).await;
    assert_eq!(cut.postings().count(), 4);
    assert!(cut.postings().all(|(_, _, count)| count == 1));
    assert_eq!((cut.min_time, cut.max_time), (-1, -1));

    let ranked = get(&initial, STATUS, &[("limit", "1")]).await;
    assert_eq!(
        ranked,
        json!({"status": "success", "data": {
            "headStats": {"numSeries": 3, "numLabelPairs": 8, "chunkCount": 0, "minTime": -1, "maxTime": 2},
            "seriesCountByMetricName": [{"name": "requests_total", "value": 2}],
            "labelValueCountByLabelName": [{"name": "__name__", "value": 2}],
            "memoryInBytesByLabelName": [{"name": "__name__", "value": 69}],
            "seriesCountByLabelValuePair": [{"name": "__name__=requests_total", "value": 2}]
        }})
    );
    let complete = get(&initial, STATUS, &[]).await;
    assert_eq!(get(&initial, STATUS, &[("limit", "")]).await, complete);
    assert_eq!(get(&initial, STATUS, &[("limit", "10000")]).await, complete);
    assert_eq!(
        complete["data"]["memoryInBytesByLabelName"],
        json!([
            {"name": "__name__", "value": 69}, {"name": "instance", "value": 42},
            {"name": "job", "value": 25}, {"name": "zone", "value": 8}, {"name": "rack", "value": 7}
        ])
    );
    assert_eq!(
        get(&initial, BLOCKS, &[]).await["data"],
        json!({"blocks": []})
    );

    assert!(initial.store.seal().unwrap());
    assert_eq!(
        get(&initial, STATUS, &[]).await["data"]["headStats"]["chunkCount"],
        2
    );
    assert_eq!(
        get(&initial, BLOCKS, &[]).await["data"],
        json!({"blocks": []})
    );
    assert!(initial.store.checkpoint().unwrap());
    let blocks = get(&initial, BLOCKS, &[]).await;
    let entries = blocks["data"]["blocks"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    let checkpoints = [(-1, 0, 1), (0, 3, 3)];
    for (entry, (min_time, max_time, samples)) in entries.iter().zip(checkpoints) {
        let id = entry["id"].as_str().unwrap();
        let ulid = entry["ulid"].as_str().unwrap();
        let file = dir.path().join("data").join(id);
        let seq = u64::from_str_radix(&id["part-".len()..id.len() - ".cdp".len()], 16).unwrap();
        assert_eq!(ulid, part_ulid(initial.store.store_id(), seq));
        assert_eq!(ulid.len(), 26);
        assert_eq!(&entry["sizeBytes"], &json!(file.metadata().unwrap().len()));
        assert_eq!(entry["minTime"], min_time);
        assert_eq!(entry["maxTime"], max_time);
        assert_eq!(entry["version"], 1);
        assert_eq!(
            entry["compaction"],
            json!({"generationMin": 0, "generationMax": 0})
        );
        assert_eq!(
            entry["stats"],
            json!({"numSeries": samples, "numSamples": samples, "numFloatSamples": samples, "numChunks": 1})
        );
    }
    assert_ne!(entries[0]["ulid"], entries[1]["ulid"]);
    assert_eq!(part_ulid(u64::MAX, u64::MAX), "7ZZZZZZZZZZZZZZZZZZZZZZZZZ");

    write(&initial, a, 0, 6.0).await;
    assert!(initial.store.checkpoint().unwrap());
    let pre_merge = get(&initial, BLOCKS, &[]).await;
    assert_eq!(pre_merge["data"]["blocks"].as_array().unwrap().len(), 3);
    assert_eq!(initial.store.merge(true).unwrap(), 1);
    let merged = get(&initial, BLOCKS, &[]).await;
    let remaining = merged["data"]["blocks"].as_array().unwrap();
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[0], entries[0]);
    assert_ne!(remaining[1]["ulid"], entries[1]["ulid"]);
    assert_eq!(
        remaining[1]["compaction"],
        json!({"generationMin": 0, "generationMax": 1})
    );
    assert_eq!(remaining[1]["stats"]["numSamples"], 3);
    let after = get(&initial, STATUS, &[]).await;
    assert_eq!(
        after["data"]["headStats"],
        json!({
            "numSeries": 3, "numLabelPairs": 8, "chunkCount": 2, "minTime": -1, "maxTime": 2,
        })
    );
    initial.store.close().unwrap();
    drop(initial);

    let reopened = app(dir.path());
    assert_eq!(get(&reopened, BLOCKS, &[]).await, merged);
    assert_eq!(get(&reopened, STATUS, &[]).await, after);
    assert_eq!(
        get(&reopened, INSTANCES, &[]).await["data"],
        json!(["alpha", "β"])
    );
    assert_eq!(
        get(
            &reopened,
            INSTANCES,
            &[("start", "-0.0005"), ("end", "-0.0005")]
        )
        .await["data"],
        json!(["alpha"])
    );
}

#[tokio::test]
async fn discovery_uses_real_samples_in_each_tier_and_combines_form_selectors() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    let old: &[Label<'_>] = &[
        (b"__name__", b"m"),
        (b"instance", b"arch"),
        (b"job", b"old"),
        (b"old_only", b"yes"),
        (b"zone", b"us"),
    ];
    let mem: &[Label<'_>] = &[
        (b"__name__", b"m"),
        (b"instance", b"mem"),
        (b"job", b"api"),
        (b"zone", b"eu"),
        (b"zone_1", "中".as_bytes()),
    ];
    let hot: &[Label<'_>] = &[
        (b"__name__", b"m"),
        (b"instance", b"hot"),
        (b"job", b"api"),
        (b"zone", b""),
    ];
    let dotted: &[Label<'_>] = &[
        (b"__name__", b"ext.metric"),
        (b"job", b"room"),
        (b"hot_only", b"x"),
    ];
    write(&app, old, 1000, 1.0).await;
    write(&app, old, 3000, 2.0).await;
    assert!(app.store.checkpoint().unwrap());
    write(&app, mem, 2000, 3.0).await;
    assert!(app.store.seal().unwrap());
    write(&app, hot, 2000, 4.0).await;
    write(&app, dotted, 2001, 5.0).await;

    let same_millisecond = [("start", "1970-01-01T08:00:02.000999+08:00"), ("end", "2")];
    assert_eq!(
        get(&app, INSTANCES, &same_millisecond).await["data"],
        json!(["hot", "mem"])
    );
    assert_eq!(
        get(&app, LABELS, &same_millisecond).await["data"],
        json!(["__name__", "instance", "job", "zone", "zone_1"])
    );
    assert_eq!(
        get(&app, INSTANCES, &[("start", "1"), ("end", "1")]).await["data"],
        json!(["arch"])
    );
    assert_eq!(
        get(&app, INSTANCES, &[("start", "2.002"), ("end", "2.999")]).await["data"],
        json!([])
    );
    assert_eq!(
        get(&app, "/api/v1/label/U__zone__1/values", &[]).await["data"],
        json!(["中"])
    );
    assert_eq!(
        get(&app, "/api/v1/label/zone%5F1/values", &[]).await["data"],
        json!(["中"])
    );
    assert_eq!(
        get(&app, "/api/v1/label/zone+1/values", &[]).await["data"],
        json!([])
    );
    assert_eq!(
        get(&app, "/api/v1/label/missing/values", &[]).await["data"],
        json!([])
    );
    assert_eq!(
        get(
            &app,
            "/api/v1/label/__name__/values",
            &[("match[]", r#"{"ext.metric","job"="room"}"#)]
        )
        .await["data"],
        json!(["ext.metric"])
    );

    for (selector, expected) in [
        (r#"m{job="api",zone!="eu"}"#, json!(["hot"])),
        (r#"m{zone=""}"#, json!(["hot"])),
        (r#"m{zone!~".+"}"#, json!(["hot"])),
        (r#"{zone!=""}"#, json!(["arch", "mem"])),
        (r#"m{zone=~"u|eu"}"#, json!(["mem"])),
        (r#"m{zone=~"us|eu"}"#, json!(["arch", "mem"])),
    ] {
        assert_eq!(
            get(&app, INSTANCES, &[("match[]", selector)]).await["data"],
            expected,
            "{selector}"
        );
    }
    assert_eq!(
        get(&app, ZONES, &[("match[]", r#"m{zone=""}"#)]).await["data"],
        json!([])
    );
    let none = get(&app, SERIES, &[("match[]", "no_such_metric")]).await;
    assert_eq!(none, json!({"status": "success", "data": []}));

    let uri = format!(
        "{SERIES}?{}",
        form(&[("match[]", r#"m{instance="mem"}"#), ("limit", "15")])
    );
    let body = form(&[
        ("match[]", r#"m{instance="mem"}"#),
        ("match[]", r#"m{instance="hot"}"#),
        ("limit", "1"),
    ]);
    let response = call(&app, Method::POST, &uri, body, StatusCode::OK).await;
    assert_eq!(
        response,
        json!({
            "status": "success", "data": [{"__name__":"m","instance":"mem","job":"api","zone":"eu","zone_1":"中"}],
            "warnings":["results truncated due to limit"]
        })
    );
    let label_form = form(&[
        ("match[]", "m"),
        ("match[]", r#"m{job="api"}"#),
        ("limit", "2"),
    ]);
    let response = call(&app, Method::POST, INSTANCES, label_form, StatusCode::OK).await;
    assert_eq!(
        response,
        json!({"status":"success","data":["arch","hot"],"warnings":["results truncated due to limit"]})
    );
    let response = call(
        &app,
        Method::POST,
        LABELS,
        form(&[
            ("match[]", "m"),
            ("start", "2"),
            ("end", "2"),
            ("limit", "0"),
        ]),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        response,
        json!({"status":"success","data":["__name__","instance","job","zone","zone_1"]})
    );
}

fn discover_views(
    stores: &[&S],
    endpoint: Discovery,
    pairs: &[(&str, &str)],
    budget: &mut DiscoveryBudget,
) -> Result<Value, Error> {
    let params = pairs
        .iter()
        .map(|&(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    let response = execute_discovery(
        &params,
        endpoint,
        |_| Ok(stores.iter().map(|store| store.read_view()).collect()),
        budget,
    )?;
    Ok(serde_json::from_str(&response).unwrap())
}

#[tokio::test]
async fn discovery_merges_full_series_and_sorted_distinct_labels_before_limiting() {
    let dir = tempfile::tempdir().unwrap();
    let left = app(&dir.path().join("left"));
    let right = app(&dir.path().join("right"));
    let shared: &[Label<'_>] = &[(b"__name__", b"m"), (b"instance", b"middle")];
    write(
        &left,
        &[(b"__name__", b"m"), (b"instance", b"zeta"), (b"zone", b"z")],
        1_000,
        1.0,
    )
    .await;
    write(&left, shared, 1_000, 1.0).await;
    write(
        &right,
        &[
            (b"__name__", b"m"),
            (b"instance", b"alpha"),
            (b"rack", b"a"),
        ],
        1_000,
        1.0,
    )
    .await;
    write(&right, shared, 1_000, 1.0).await;

    let stores = [left.store.as_ref(), right.store.as_ref()];
    let discover = |endpoint, pairs: &[(&str, &str)]| {
        discover_views(&stores, endpoint, pairs, &mut DiscoveryBudget::new(4, 4)).unwrap()
    };
    let select = [("match[]", "m"), ("match[]", r#"{instance=~".+"}"#)];
    let mut exact = discover(Discovery::Series, &[select[0], select[1], ("limit", "3")]);
    exact["data"].as_array_mut().unwrap().sort_by(|a, b| {
        a["instance"]
            .as_str()
            .unwrap()
            .cmp(b["instance"].as_str().unwrap())
    });
    assert_eq!(
        exact,
        json!({"status":"success","data":[
            {"__name__":"m","instance":"alpha","rack":"a"},
            {"__name__":"m","instance":"middle"},
            {"__name__":"m","instance":"zeta","zone":"z"}
        ]})
    );
    let warning = json!(["results truncated due to limit"]);
    let truncated = discover(Discovery::Series, &[select[0], select[1], ("limit", "2")]);
    assert_eq!(truncated["data"].as_array().unwrap().len(), 2);
    assert_eq!(truncated["warnings"], warning);

    let names = discover(Discovery::LabelNames, &[("limit", "3")]);
    assert_eq!(names["data"], json!(["__name__", "instance", "rack"]));
    assert_eq!(names["warnings"], warning);
    let values = |limit| {
        discover(
            Discovery::LabelValues("instance".into()),
            &[("limit", limit)],
        )
    };
    assert_eq!(
        values("3"),
        json!({"status":"success","data":["alpha","middle","zeta"]})
    );
    let values = values("2");
    assert_eq!(values["data"], json!(["alpha", "middle"]));
    assert_eq!(values["warnings"], warning);
}

#[tokio::test]
async fn discovery_spends_one_candidate_and_row_budget_across_views() {
    let dir = tempfile::tempdir().unwrap();
    let left = app(&dir.path().join("left"));
    let right = app(&dir.path().join("right"));
    write(&left, &[(b"__name__", b"left")], 1_000, 1.0).await;
    write(&right, &[(b"__name__", b"right")], 1_000, 1.0).await;

    let stores = [left.store.as_ref(), right.store.as_ref()];
    let discover = |stores: &[&S], candidates, rows| {
        discover_views(
            stores,
            Discovery::LabelValues("__name__".into()),
            &[("limit", "1")],
            &mut DiscoveryBudget::new(candidates, rows),
        )
    };
    for store in stores {
        assert!(discover(&[store], 1, 1).is_ok());
    }
    for (candidates, rows) in [(1, 2), (2, 1)] {
        assert!(matches!(
            discover(&stores, candidates, rows),
            Err(Error::ReadLimit(_))
        ));
    }
    assert_eq!(
        discover(&stores, 2, 2).unwrap(),
        json!({"status":"success","data":["left"],"warnings":["results truncated due to limit"]})
    );
}

#[tokio::test]
async fn inspection_rejects_bad_data_and_caps_resources() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for (endpoint, params) in [
        (SERIES, vec![]),
        (LABELS, vec![("match[]", "")]),
        (LABELS, vec![("match[]", "{}")]),
        (LABELS, vec![("match[]", r#"{job=~".*"}"#)]),
        (
            LABELS,
            vec![("match[]", "m"), ("match[]", r#"{job!="nil"}"#)],
        ),
        (LABELS, vec![("match[]", r#"m{job=~"["}"#)]),
        (INSTANCES, vec![("start", "NaN")]),
        (INSTANCES, vec![("start", "1e99")]),
        (INSTANCES, vec![("start", "2026-02-29T00:00:00Z")]),
        (INSTANCES, vec![("start", "2"), ("end", "1")]),
        (INSTANCES, vec![("limit", "-1")]),
        (INSTANCES, vec![("limit", "1.5")]),
        (STATUS, vec![("limit", "0")]),
        (STATUS, vec![("limit", "10001")]),
        (STATUS, vec![("limit", "wrong")]),
    ] {
        let uri = format!("{endpoint}?{}", form(&params));
        let value = call(
            &app,
            Method::GET,
            &uri,
            String::new(),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(value["status"], "error");
        assert_eq!(value["errorType"], "bad_data");
        assert!(value["data"].is_null());
    }
    for endpoint in [
        "/api/v1/label//values",
        "/api/v1/label/%FF/values",
        "/api/v1/labels?x=%0x",
    ] {
        assert_eq!(
            call(
                &app,
                Method::GET,
                endpoint,
                String::new(),
                StatusCode::BAD_REQUEST
            )
            .await["errorType"],
            "bad_data"
        );
    }
    let endpoint = format!("{LABELS}?{}", form(&[("match[]", "m"); 33]));
    assert_eq!(
        call(
            &app,
            Method::GET,
            &endpoint,
            String::new(),
            StatusCode::UNPROCESSABLE_ENTITY
        )
        .await["errorType"],
        "cost_limit"
    );
    let selector = format!("m{{{}}}", [r#"job="api""#; 64].join(","));
    let endpoint = format!("{LABELS}?{}", form(&[("match[]", &selector)]));
    assert_eq!(
        call(
            &app,
            Method::GET,
            &endpoint,
            String::new(),
            StatusCode::UNPROCESSABLE_ENTITY
        )
        .await["errorType"],
        "cost_limit"
    );
    let huge_form = format!("x={}", "a".repeat(1 << 16));
    assert_eq!(
        call(
            &app,
            Method::POST,
            LABELS,
            huge_form,
            StatusCode::PAYLOAD_TOO_LARGE
        )
        .await["errorType"],
        "bad_data"
    );
    let wrong_type = Request::post(LABELS)
        .header("host", "hourwing")
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from_static(b"{}")))
        .unwrap();
    let (status, headers, _) = request_with_headers(&app, wrong_type).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(headers["content-type"], "application/json");
    let busy = app
        .inspection_slots
        .clone()
        .acquire_many_owned(MAX_INFLIGHT as u32)
        .await
        .unwrap();
    assert_eq!(
        call(
            &app,
            Method::GET,
            STATUS,
            String::new(),
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await["errorType"],
        "unavailable"
    );
    write(&app, &[(b"__name__", b"m")], 0, 1.0).await;
    drop(busy);
    assert_eq!(
        get(&app, STATUS, &[]).await["data"]["headStats"]["numSeries"],
        1
    );
    for (path, method, code) in [
        (STATUS, Method::POST, StatusCode::METHOD_NOT_ALLOWED),
        (LABELS, Method::DELETE, StatusCode::METHOD_NOT_ALLOWED),
        ("/api/v1/label/values", Method::GET, StatusCode::NOT_FOUND),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(request_with_headers(&app, req).await.0, code);
    }
}

#[tokio::test]
async fn status_defaults_to_ten_and_blocks_never_wrap_the_exclusive_end() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(dir.path());
    for i in 0..12 {
        let metric = format!("metric_{i:02}");
        write(&app, &[(b"__name__", metric.as_bytes())], i64::MAX, 1.0).await;
    }
    let stats = get(&app, STATUS, &[]).await;
    assert_eq!(stats, get(&app, STATUS, &[("limit", "")]).await);
    assert_eq!(stats["data"]["headStats"]["maxTime"], json!(i64::MAX));
    assert_eq!(
        stats["data"]["seriesCountByMetricName"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
    assert_eq!(
        stats["data"]["seriesCountByLabelValuePair"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
    assert!(app.store.checkpoint().unwrap());
    let result = call(
        &app,
        Method::GET,
        BLOCKS,
        String::new(),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    assert!(result["error"]
        .as_str()
        .unwrap()
        .contains("exclusive i64 timestamp"));
}
