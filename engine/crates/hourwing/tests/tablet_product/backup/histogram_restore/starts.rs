// SPDX-License-Identifier: Apache-2.0
//! RW2 histogram counter starts across the existing V2 backup cut (item 257).

use super::*;
use hourwing_remote::{histogram::encode_sample, v2, SeriesBuf};

const METRIC: &str = "hw_backup_rw2_duration_seconds";
const STREAMS: [&str; 2] = ["started", "unset"];

pub(super) struct Confirmed {
    observed_ms: i64,
    pub(super) start_ms: i64,
    histogram: Histogram,
}

fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

fn message(out: &mut Vec<u8>, field: u8, payload: &[u8]) {
    out.push((field << 3) | 2);
    varint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

fn encode_pair(point: &(i64, Histogram), start_ms: i64) -> Vec<u8> {
    let mut raw = Vec::new();
    for symbol in ["", "__name__", METRIC, "stream", STREAMS[0], STREAMS[1]] {
        message(&mut raw, 4, symbol.as_bytes());
    }
    for (stream_ref, start) in [(4, start_ms), (5, 0)] {
        let mut histogram = Vec::new();
        encode_sample(point.0, &point.1, &mut histogram);
        if start != 0 {
            varint(&mut histogram, 17 << 3); // RW2 Histogram.start_timestamp
            varint(&mut histogram, start as u64);
        }
        let mut series = Vec::new();
        message(&mut series, 1, &[1, 2, 3, stream_ref]);
        message(&mut series, 3, &histogram);
        message(&mut raw, 5, &series);
    }

    let mut expected = STREAMS.into_iter().zip([start_ms, 0]);
    v2::visit_series_and_metadata(
        &raw,
        &mut SeriesBuf::default(),
        |series| {
            let (stream, start) = expected.next().expect("unexpected RW2 stream");
            assert_eq!(series.labels[1].value, stream.as_bytes());
            assert!(series.samples.is_empty());
            assert_eq!(series.histograms.as_slice(), std::slice::from_ref(point));
            assert_eq!(series.start_timestamps, [start]);
            Ok(())
        },
        None,
    )
    .expect("decode RW2 histogram pair");
    assert!(expected.next().is_none());
    snappy_compress(&raw)
}

// Node::http fixes the RW1 content type and discards the per-kind write receipts.
fn post_rw2(node: &Node, body: &[u8]) -> std::io::Result<String> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    write!(
        stream,
        "POST {ROUTE}/api/v1/write HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Encoding: snappy\r\nContent-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply)?;
    Ok(reply)
}

pub(super) fn write(
    node: &Node,
    ledger: &ConfirmedLedger,
    observed_ms: i64,
    start_ms: i64,
) -> Confirmed {
    assert!(0 < start_ms && start_ms < observed_ms);
    // Reuse the wave's sparse custom buckets (unknown reset hint) for both continuous streams.
    let point = ledger
        .metric_series(CUSTOM_RW2_METRIC)
        .iter()
        .filter(|(labels, _)| labels["kind"] == "phase_only")
        .flat_map(|(_, points)| points)
        .find(|(ts, _)| *ts == observed_ms)
        .expect("confirmed RW2 histogram for this wave");
    let body = encode_pair(point, start_ms);
    let ctx = format!("RW2 histogram pair at {observed_ms} via node {}", node.id);
    let reply = eventually(&ctx, || match post_rw2(node, &body) {
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => None,
        Err(e) => panic!("{ctx}: {e}"),
        Ok(reply) if reply.starts_with("HTTP/1.1 503 ") => None,
        Ok(reply) => Some(reply),
    });
    let (head, payload) = reply.split_once("\r\n\r\n").expect("complete RW2 reply");
    assert!(
        head.starts_with("HTTP/1.1 204 ") && payload.is_empty(),
        "{ctx}: {reply}"
    );
    let mut headers = BTreeMap::new();
    for line in head.lines().skip(1) {
        let (name, value) = line.split_once(':').expect("RW2 response header");
        let previous = headers.insert(name.to_ascii_lowercase(), value.trim());
        assert!(previous.is_none(), "{ctx}: duplicate header {name}");
    }
    assert!(!headers.contains_key("warning"), "{ctx}: {reply}");
    for (kind, count) in [("histograms", "2"), ("samples", "0"), ("exemplars", "0")] {
        let key = format!("x-prometheus-remote-write-{kind}-written");
        assert_eq!(headers.get(&key).copied(), Some(count), "{ctx}: {reply}");
    }
    Confirmed {
        observed_ms,
        start_ms,
        histogram: point.1.clone(),
    }
}

pub(super) fn verify(nodes: &[Node], confirmed: &[&Confirmed], stage: &str) {
    let expected: Vec<_> = confirmed
        .iter()
        .map(|p| (p.observed_ms, p.histogram.clone()))
        .collect();
    let end_ms = POST_RESTORE_TS_MS + 1_000;
    for node in nodes {
        let ctx = format!("{stage} {METRIC} node={}", node.id);
        // Remote Read exposes the exact histogram and observation, but no RW2 start field.
        // Keep this window fixed through restore so even a point in the excluded gap fails.
        let raw = remote_read_histograms(node, ROUTE, METRIC, TIME_MS, end_ms, &ctx);
        assert_eq!(raw.len(), STREAMS.len(), "{ctx}: {raw:?}");
        for stream in STREAMS {
            let labels = LabelSet::from([
                ("__name__".into(), METRIC.into()),
                ("stream".into(), stream.into()),
            ]);
            assert_eq!(raw.get(&labels), Some(&expected), "{ctx} stream={stream}");
        }
        for function in ["timestamp", "start_timestamp"] {
            verify_times(node, confirmed, function, &ctx);
        }
    }
}

fn verify_times(node: &Node, confirmed: &[&Confirmed], function: &str, ctx: &str) {
    // The first two evaluations are at .375 and .875, 125 ms after each side of the cut.
    // In the restored gap both functions must still select the last pre-cut observation.
    let first = PRE_CUT_2_TS_MS + 125;
    let last = POST_RESTORE_TS_MS + 125;
    let step = POST_CUT_1_TS_MS - PRE_CUT_2_TS_MS;
    let grid: Vec<_> = (first..=last).step_by(step as usize).collect();
    assert_eq!(grid.last(), Some(&last));
    let seconds = |ms: i64| ms as f64 / 1000.0;
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", &format!("{function}({METRIC})"))
        .append_pair("start", &seconds(first).to_string())
        .append_pair("end", &seconds(last).to_string())
        .append_pair("step", &seconds(step).to_string())
        .finish();
    let path = format!("{ROUTE}/api/v1/query_range?{params}");
    let (status, body) = node.http("GET", &path, &[]).unwrap();
    assert_eq!(
        status,
        200,
        "{ctx} {function}: {}",
        String::from_utf8_lossy(&body)
    );
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["status"], "success", "{ctx}: {result}");
    assert!(result.get("error").is_none(), "{ctx}: {result}");
    assert!(result.get("warnings").is_none(), "{ctx}: {result}");
    assert_eq!(result["data"]["resultType"], "matrix", "{ctx}: {result}");
    let rows = result["data"]["result"].as_array().unwrap();
    assert_eq!(rows.len(), STREAMS.len(), "{ctx} {function}: {rows:?}");
    for stream in STREAMS {
        let row = rows
            .iter()
            .find(|row| row["metric"] == json!({"stream": stream}))
            .unwrap_or_else(|| panic!("{ctx} {function}: missing {stream} in {rows:?}"));
        assert!(row.get("histograms").is_none(), "{ctx} {function}: {row}");
        let values = row["values"].as_array().expect("timestamp matrix values");
        assert_eq!(values.len(), grid.len(), "{ctx} {function} stream={stream}");
        for (&eval_ms, value) in grid.iter().zip(values) {
            let point = confirmed
                .iter()
                .rev()
                .find(|p| p.observed_ms <= eval_ms)
                .unwrap();
            assert_ne!(eval_ms, point.observed_ms, "{ctx}: unshifted evaluation");
            let value_ms = match function {
                "timestamp" => point.observed_ms,
                "start_timestamp" if stream == "unset" => 0,
                "start_timestamp" => point.start_ms,
                _ => unreachable!(),
            };
            assert_eq!(
                value,
                &json!([seconds(eval_ms), seconds(value_ms).to_string()]),
                "{ctx} {function} stream={stream} eval_ms={eval_ms}"
            );
        }
    }
}
