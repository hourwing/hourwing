// SPDX-License-Identifier: Apache-2.0
//! OTLP metrics and exemplars through three storage processes.

use super::*;

#[cfg(all(unix, debug_assertions))]
#[path = "otlp/exemplar_upgrade.rs"]
mod exemplar_upgrade;

#[path = "otlp/metric_resolution.rs"]
mod metric_resolution;

const ENCODING_ERROR: &str = "OTLP accepts Content-Encoding gzip, deflate, zstd or none";

fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn field(out: &mut Vec<u8>, number: u64, body: &[u8]) {
    varint(out, number << 3 | 2);
    varint(out, body.len() as u64);
    out.extend_from_slice(body);
}

/// An HTTP request with its own content headers. Returns the status, the content type and the
/// body.
fn send(
    node: &Node,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> std::io::Result<(u16, String, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_millis(300))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let extra: String = headers
        .iter()
        .map(|(k, v)| format!("{k}: {v}\r\n"))
        .collect();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{extra}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .inspect_err(|_| eprintln!("writing HTTP request headers"))?;
    stream
        .write_all(body)
        .inspect_err(|_| eprintln!("writing {} HTTP request body bytes", body.len()))?;
    let mut out = Vec::new();
    // Require a clean close even after a complete 415. Preserve the transport error
    // and report how much of the HTTP response actually arrived.
    let read = stream.read_to_end(&mut out);
    let Some(end) = out.windows(4).position(|w| w == b"\r\n\r\n") else {
        read.inspect_err(|_| eprintln!("incomplete HTTP headers, bytes_received={}", out.len()))?;
        panic!("missing HTTP headers");
    };
    let head = String::from_utf8_lossy(&out[..end]);
    let header = |wanted: &str| {
        head.lines().skip(1).find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case(wanted).then_some(value.trim())
        })
    };
    let status = head.split_whitespace().nth(1);
    let length = header("content-length");
    let body = &out[end + 4..];
    let content_type = header("content-type").unwrap_or_default();
    read.inspect_err(|_| {
        let matches_error = match content_type {
            "application/json" => body == hourwing_remote::otlp::encode_status_json(3, ENCODING_ERROR),
            "application/x-protobuf" => {
                body == hourwing_remote::otlp::encode_status_protobuf(3, ENCODING_ERROR)
            }
            _ => false,
        };
        eprintln!(
            "reading HTTP reply, status={status:?}, content_length={length:?}, body_bytes={}, \
             content_type={content_type:?}, accept_encoding={:?}, encoding_error_body={matches_error}",
            body.len(),
            header("accept-encoding")
        )
    })?;
    let status = status.unwrap().parse().unwrap();
    if status == 415 {
        assert_eq!(
            length.and_then(|s| s.parse::<usize>().ok()),
            Some(body.len())
        );
        assert!(header("transfer-encoding").is_none());
    }
    Ok((status, content_type.to_owned(), body.to_vec()))
}

/// Retries a request while the cluster answers 503, as after a takeover.
fn until_served(
    label: &str,
    mut request: impl FnMut() -> std::io::Result<(u16, String, Vec<u8>)>,
) -> (u16, String, Vec<u8>) {
    let deadline = Instant::now() + Duration::from_secs(35);
    loop {
        let reply = request().expect(label);
        if reply.0 != 503 {
            return reply;
        }
        assert!(
            Instant::now() < deadline,
            "{label}: still HTTP 503: {}",
            String::from_utf8_lossy(&reply.2)
        );
        thread::sleep(Duration::from_millis(125));
    }
}

fn exemplars(node: &Node, route: &str, query: &str) -> Value {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", query)
        .append_pair("start", &(TIME_MS / 1000 - 60).to_string())
        .append_pair("end", &(TIME_MS / 1000 + 60).to_string())
        .finish();
    let path = format!("{route}/api/v1/query_exemplars?{query}");
    let label = format!("exemplar query on node {}", node.id);
    let (status, _, body) = until_served(&label, || send(node, "GET", &path, &[], &[]));
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply["status"], "success", "{reply}");
    reply
}

/// A Remote Write 1.0 series `exemplar_probe{id}` with one sample and one exemplar.
fn write_with_exemplar(node: &Node, route: &str, id: &str, trace: &str) {
    let label = |name: &str, value: &str| {
        let mut out = Vec::new();
        field(&mut out, 1, name.as_bytes());
        field(&mut out, 2, value.as_bytes());
        out
    };
    let mut sample = vec![0x09];
    sample.extend(7.0f64.to_le_bytes());
    sample.push(0x10);
    varint(&mut sample, TIME_MS as u64);
    let mut exemplar = Vec::new();
    field(&mut exemplar, 1, &label("trace_id", trace));
    exemplar.push(0x11);
    exemplar.extend(0.25f64.to_le_bytes());
    exemplar.push(0x18);
    varint(&mut exemplar, TIME_MS as u64);
    let mut series = Vec::new();
    field(&mut series, 1, &label("__name__", "exemplar_probe"));
    field(&mut series, 1, &label("id", id));
    field(&mut series, 2, &sample);
    field(&mut series, 3, &exemplar);
    let mut request = Vec::new();
    field(&mut request, 1, &series);
    let body = snappy_compress(&request);
    let path = format!("{route}/api/v1/write");
    let tag = format!("write exemplar_probe{{id={id}}} through node {}", node.id);
    let (status, body) = after_takeover(&tag, || node.http("POST", &path, &body));
    assert_eq!(status, 204, "{tag}: {}", String::from_utf8_lossy(&body));
}

/// `ExportMetricsServiceRequest` with one gauge `temperature` in `Cel`, value 21.5.
fn otlp_protobuf_gauge() -> Vec<u8> {
    let mut point = vec![0x19];
    point.extend((TIME_MS as u64 * 1_000_000).to_le_bytes());
    point.push(0x21);
    point.extend(21.5f64.to_le_bytes());
    let mut gauge = Vec::new();
    field(&mut gauge, 1, &point);
    let mut metric = Vec::new();
    field(&mut metric, 1, b"temperature");
    field(&mut metric, 3, b"Cel");
    field(&mut metric, 5, &gauge);
    let mut scope = Vec::new();
    field(&mut scope, 2, &metric);
    let mut any = Vec::new();
    field(&mut any, 1, b"sensors");
    let mut service = Vec::new();
    field(&mut service, 1, b"service.name");
    field(&mut service, 2, &any);
    let mut resource = Vec::new();
    field(&mut resource, 1, &service);
    let mut resource_metrics = Vec::new();
    field(&mut resource_metrics, 1, &resource);
    field(&mut resource_metrics, 2, &scope);
    let mut request = Vec::new();
    field(&mut request, 1, &resource_metrics);
    request
}

fn otlp_json() -> String {
    let t = TIME_MS as u64 * 1_000_000;
    let trace = "0af7651916cd43dd8448eb211c80319c";
    let span = "b7ad6b7169203331";
    let resource = r#"{"attributes":[
        {"key":"service.name","value":{"stringValue":"checkout"}},
        {"key":"service.instance.id","value":{"stringValue":"pod-1"}},
        {"key":"region","value":{"stringValue":"eu"}}]}"#;
    format!(
        r#"{{"resourceMetrics":[{{"resource":{resource},"scopeMetrics":[{{"scope":{{"name":"shop"}},"metrics":[
        {{"name":"orders","unit":"{{order}}","sum":{{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[
            {{"attributes":[{{"key":"id","value":{{"stringValue":"o"}}}}],"timeUnixNano":"{t}","asInt":"5",
              "exemplars":[{{"timeUnixNano":"{t}","asDouble":5,"traceId":"{trace}","spanId":"{span}"}}]}}]}}}},
        {{"name":"latency","unit":"s","histogram":{{"aggregationTemporality":"AGGREGATION_TEMPORALITY_CUMULATIVE","dataPoints":[
            {{"timeUnixNano":"{t}","count":"3","sum":1.5,"bucketCounts":["1","2"],"explicitBounds":[0.5]}}]}}}},
        {{"name":"deltas","sum":{{"aggregationTemporality":1,"isMonotonic":true,"dataPoints":[
            {{"timeUnixNano":"{t}","asInt":"1"}}]}}}}]}}]}}]}}"#
    )
}

/// OTLP over HTTP in JSON and protobuf lands in the same series as remote write, with
/// Prometheus' names; exemplars from OTLP and remote write are durably persisted on both
/// replicas, stay within their tenant, survive the crash of one replica without warnings,
/// and survive a full three-node cluster restart.
#[test]
fn tablet_product_otlp_and_exemplars_survive_a_replica_crash() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = start_nodes(temp.path(), json!({"cluster": "otlp"}));
    wait_for_ready_ingresses(&nodes);
    wait_for_query_readiness(&nodes[1], "", "orders_total", &[]);
    let path = "/api/v1/otlp/v1/metrics";

    let json = otlp_json();
    let (status, content_type, body) = until_served("OTLP JSON", || {
        send(
            &nodes[0],
            "POST",
            path,
            &[("Content-Type", "application/json")],
            json.as_bytes(),
        )
    });
    assert_eq!((status, content_type.as_str()), (200, "application/json"));
    let reply: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        reply["partialSuccess"]["rejectedDataPoints"], "1",
        "{reply}"
    );
    assert!(reply["partialSuccess"]["errorMessage"]
        .as_str()
        .unwrap()
        .contains("delta temporality"));

    let gauge = otlp_protobuf_gauge();
    let (status, content_type, body) = until_served("OTLP protobuf", || {
        send(
            &nodes[2],
            "POST",
            path,
            &[("Content-Type", "application/x-protobuf")],
            &gauge,
        )
    });
    assert_eq!(
        (status, content_type.as_str(), body.len()),
        (200, "application/x-protobuf", 0)
    );
    let (status, content_type, body) = send(
        &nodes[2],
        "POST",
        path,
        &[
            ("Content-Type", "application/x-protobuf"),
            ("Content-Encoding", "br"),
        ],
        &gauge,
    )
    .unwrap();
    // google.rpc.Status { code: INVALID_ARGUMENT }
    assert_eq!((status, &body[..2]), (415, &[0x08, 3][..]));
    assert_eq!(content_type, "application/x-protobuf");
    assert_eq!(
        body,
        hourwing_remote::otlp::encode_status_protobuf(3, ENCODING_ERROR)
    );

    let seconds = TIME_MS / 1000;
    wait_for_query_readiness(&nodes[1], "", "orders_total", &["5"]);
    for (expression, expected) in [
        (
            r#"orders_total{job="checkout",instance="pod-1",id="o"}"#,
            "5",
        ),
        (r#"latency_seconds_bucket{le="0.5"}"#, "1"),
        (r#"latency_seconds_bucket{le="+Inf"}"#, "3"),
        ("latency_seconds_sum", "1.5"),
        (r#"target_info{job="checkout",region="eu"}"#, "1"),
        (r#"temperature_celsius{job="sensors"}"#, "21.5"),
    ] {
        assert_eq!(
            values(&nodes[1], "", expression, seconds),
            [expected],
            "{expression}"
        );
    }
    assert!(values(&nodes[1], "", "deltas_total", seconds).is_empty());

    let otlp_exemplar = eventually("the OTLP exemplar", || {
        let reply = exemplars(&nodes[2], "", "orders_total");
        let series = reply["data"].as_array()?.first()?.clone();
        Some(series)
    });
    assert_eq!(
        otlp_exemplar["seriesLabels"],
        json!({"__name__": "orders_total", "id": "o", "instance": "pod-1", "job": "checkout"})
    );
    assert_eq!(
        otlp_exemplar["exemplars"],
        json!([{
            "labels": {"span_id": "b7ad6b7169203331", "trace_id": "0af7651916cd43dd8448eb211c80319c"},
            "value": "5",
            "timestamp": seconds,
        }])
    );

    // A Remote Write exemplar in another tenant does not show in the default one.
    register(&nodes[0], "/r/other");
    write_with_exemplar(&nodes[0], "/r/other", "x", "tenant-other");
    write_with_exemplar(&nodes[0], "", "x", "tenant-default");
    let traces = |node: &Node, route: &str| -> Vec<String> {
        exemplars(node, route, "exemplar_probe")["data"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|s| s["exemplars"].as_array().unwrap().clone())
            .map(|e| e["labels"]["trace_id"].as_str().unwrap().to_owned())
            .collect()
    };
    eventually("remote write exemplars in both tenants", || {
        (traces(&nodes[1], "") == ["tenant-default"]
            && traces(&nodes[1], "/r/other") == ["tenant-other"])
        .then_some(())
    });

    // Without the series' primary, PacificA promotes the secondary with every committed
    // exemplar on disk, so an ingress without a local copy answers cleanly with no warnings.
    let (primary, secondary) = pair(tablet(ScopeId::DEFAULT, "exemplar_probe", "x"));
    let third = 6 - primary - secondary;
    nodes[primary as usize - 1].kill();
    let reply = exemplars(&nodes[third as usize - 1], "", "exemplar_probe");
    assert_eq!(
        reply["data"][0]["exemplars"][0]["labels"]["trace_id"], "tenant-default",
        "{reply}"
    );
    assert!(
        reply.get("warnings").is_none(),
        "durable promoted replica should serve exemplars without warnings: {reply}"
    );

    // Full three-node restart: all OTLP and Remote Write exemplars survive on disk across tenants.
    for node in &mut nodes {
        if node.child.is_some() {
            node.kill();
        }
    }
    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);
    wait_for_dual_coverage(&nodes[0], "recovered cluster with durable exemplars");
    let after_otlp = exemplars(&nodes[1], "", "orders_total");
    assert_eq!(
        after_otlp["data"][0]["exemplars"][0]["labels"]["trace_id"],
        "0af7651916cd43dd8448eb211c80319c",
        "{after_otlp}"
    );
    assert_eq!(traces(&nodes[2], ""), ["tenant-default"]);
    assert_eq!(traces(&nodes[2], "/r/other"), ["tenant-other"]);
}
