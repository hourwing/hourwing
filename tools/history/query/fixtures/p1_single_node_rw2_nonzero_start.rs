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
