use super::*;
use crate::http::owned_query_routes::{post_sample, request_with_headers};
use crate::http::S;
use hourwing_engine::store::StoreConfig;
use hourwing_faultfs::RealFs;
use http_body_util::Full;
use std::sync::Arc;

async fn request(app: &Arc<App>, method: Method, path: &str, body: &str) -> (StatusCode, Bytes) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "hourwing")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
        .unwrap();
    let (code, _, body) = request_with_headers(app, req).await;
    (code, body)
}

async fn get(app: &Arc<App>, path: &str) -> Value {
    let (code, body) = request(app, Method::GET, path, "").await;
    assert_eq!(code, StatusCode::OK, "{path}: {body:?}");
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["status"], "success");
    value["data"].clone()
}

#[tokio::test]
async fn parse_query_rejects_nonfinite_fill_values_in_the_json_tree() {
    let dir = tempfile::tempdir().unwrap();
    let config = StoreConfig {
        background: false,
        ..StoreConfig::default()
    };
    let store = Arc::new(S::open(RealFs::default(), dir.path(), config).unwrap());
    let app = Arc::new(App::new(store.clone(), store));
    for (encoded, value) in [("NaN", "NaN"), ("%2BInf", "+Inf"), ("-Inf", "-Inf")] {
        let req = Request::builder()
            .uri(format!(
                "/api/v1/parse_query?query=lhs+%2B+fill%28{encoded}%29+rhs"
            ))
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let (code, headers, body) = request_with_headers(&app, req).await;
        assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(headers[CONTENT_TYPE], "text/plain; charset=utf-8");
        assert_eq!(headers[X_CONTENT_TYPE_OPTIONS], "nosniff");
        assert_eq!(
            body,
            format!("v1.Response.Data: unsupported value: {value}\n").as_bytes()
        );
    }
}

#[test]
fn parsed_tree_and_format_keep_label_prefixes_parentheses_and_timing() {
    let expr =
        parse(r#"(sum(rate(req{z="b",a="a"}[5m])) by(job))[1h:30s] offset -2m @ end()"#).unwrap();
    let pretty = format::pretty(&expr);
    assert_eq!(
        pretty,
        r#"(sum by (job) (rate(req{a="a",z="b"}[5m])))[1h:30s] @ end() offset -2m"#
    );
    assert_eq!(pretty, format::pretty(&parse(&pretty).unwrap()));
    let tree = ast::describe(&expr);
    assert_eq!(tree["type"], "subquery");
    assert_eq!(tree["startOrEnd"], "end");
    assert_eq!(tree["offset"], -120000);
    assert_eq!(tree["expr"]["type"], "parenExpr");
    let call = &tree["expr"]["expr"]["expr"];
    assert_eq!(
        call["func"],
        json!({"name":"rate","argTypes":["matrix"],"variadic":0,"returnType":"vector"})
    );
    assert_eq!(call["args"][0]["matchers"][0]["name"], "z");
    assert_eq!(call["args"][0]["matchers"][2]["name"], "__name__");
    let explicit = ast::describe(&parse(r#"{__name__="req"}"#).unwrap());
    assert_eq!(explicit["name"], "");
    let m = ast::describe(&parse("x + on(job) group_left(region) y").unwrap());
    assert_eq!(
        m["matching"],
        json!({"card":"many-to-one","on":true,"include":["region"],
                                     "labels":["job"],"fillValues":{"lhs":null,"rhs":null}})
    );
    assert_eq!(
        ast::describe(&parse("round(x)").unwrap())["func"]["variadic"],
        1
    );
    for (expression, canonical, modifier) in [
        (
            "x anchored offset 2m @ end()",
            "x @ end() anchored offset 2m",
            "anchored",
        ),
        (
            "x[3m] @ start() smoothed offset 1m",
            "x[3m] smoothed @ start() offset 1m",
            "smoothed",
        ),
    ] {
        let expr = parse(expression).unwrap();
        assert_eq!(ast::describe(&expr)[modifier], true);
        assert_eq!(format::pretty(&expr), canonical);
        assert_eq!(format::pretty(&parse(canonical).unwrap()), canonical);
    }
    let expr = parse("x[(2m+step())*3:min_of(range(),5s)] offset -(step()+1s)").unwrap();
    assert_eq!(
        format::pretty(&expr),
        "x[(2m + step()) * 3:min_of(range(), 5s)] offset -(step() + 1s)"
    );
    let tree = ast::describe(&expr);
    assert_eq!(tree["rangeExpr"]["lhs"]["wrapped"], true);
    assert_eq!(
        tree["rangeExpr"]["lhs"]["lhs"],
        json!({"type":"numberLiteral","val":"120","duration":true})
    );
    assert_eq!(tree["stepExpr"]["op"], "min_of");
    assert_eq!(tree["offsetExpr"]["rhs"]["lhs"]["op"], "step");
}

#[tokio::test]
async fn query_helpers_and_status_report_the_serving_store() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let cfg = StoreConfig {
            background: false,
            ..StoreConfig::default()
        };
        let store = Arc::new(S::open(RealFs::default(), dir.path(), cfg).unwrap());
        Arc::new(App::new(store.clone(), store))
    };
    let app = open();
    let parsed = get(&app, "/api/v1/parse_query?query=round%28foo%29").await;
    assert_eq!(parsed["func"]["argTypes"], json!(["vector", "scalar"]));
    let (code, raw) = request(
        &app,
        Method::POST,
        "/api/v1/format_query?query=x",
        "query=sum%28m%29by%28job%29",
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&raw).unwrap()["data"],
        "sum by (job) (m)"
    );
    assert_eq!(
        request(&app, Method::GET, "/api/v1/parse_query?query=sum%28", "")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        request(&app, Method::DELETE, "/api/v1/format_query", "")
            .await
            .0,
        StatusCode::METHOD_NOT_ALLOWED
    );
    assert_eq!(
        request(&app, Method::GET, "/api/v1/query_exemplars?query=1", "")
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        get(&app, "/api/v1/query_exemplars?query=m").await,
        json!([])
    );
    assert_eq!(
        request(
            &app,
            Method::GET,
            "/api/v1/query_exemplars?start=2&end=1&query=m",
            ""
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(get(&app, "/api/v1/features").await["api"]["admin"], false);
    assert_eq!(
        get(&app, "/api/v1/targets").await["activeTargets"],
        json!([])
    );
    assert_eq!(
        get(&app, "/api/v1/status/buildinfo").await["product"],
        "Hourwing"
    );
    assert_eq!(
        get(&app, "/api/v1/status/flags").await["data-dir"],
        dir.path().to_str().unwrap()
    );
    assert_eq!(
        get(&app, "/api/v1/status/runtimeinfo").await["storageMode"],
        "single-node"
    );
    assert!(get(&app, "/api/v1/status/config").await["yaml"]
        .as_str()
        .unwrap()
        .contains(dir.path().to_str().unwrap()));
    assert_eq!(
        request(&app, Method::POST, "/api/v1/rules", "").await.0,
        StatusCode::METHOD_NOT_ALLOWED
    );
    assert_eq!(
        post_sample(&app, &[(b"__name__", b"m")], 10, 1.0).await.0,
        StatusCode::NO_CONTENT
    );
    let sample_count = get(
        &app,
        "/api/v1/status/self_metrics?metric_name_pattern=hourwing_acked_samples_total",
    )
    .await;
    assert_eq!(
        sample_count,
        json!([{"name":"hourwing_acked_samples_total","type":"COUNTER","metric":[{"counter":{"value":1}}]}])
    );
    assert_eq!(
        request(
            &app,
            Method::GET,
            "/api/v1/status/self_metrics?metric_name_pattern=%5B",
            ""
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(app.store.recovered_wal_segments(), None);
    app.store.close().unwrap();
    drop(app);
    let reopened = open();
    let (first, last) = reopened.store.recovered_wal_segments().unwrap();
    assert_eq!(
        get(&reopened, "/api/v1/status/walreplay").await,
        json!({"min":first,"max":last,"current":last})
    );
}
