// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_remote::histogram::{encode_sample, Histogram, HistogramCounts, ResetHint};

#[path = "receipts/restart.rs"]
mod restart;

struct QuotaReceipt {
    samples: usize,
    histograms: usize,
    exemplars: usize,
    body: String,
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

fn quota_write_with(
    ingress: &Node,
    sample_timestamp: impl Fn(u8) -> i64,
    sample_value: impl Fn(u8) -> f64,
    histogram_for: impl Fn(u8) -> Histogram,
    exemplar_timestamp: impl Fn(u8) -> i64,
    exemplar_value: impl Fn(u8) -> f64,
) -> QuotaReceipt {
    let mut raw = Vec::new();
    let mut symbols = vec![
        String::new(),
        "__name__".into(),
        "temperature".into(),
        "request_duration".into(),
        "job".into(),
    ];
    symbols.extend((0..64).map(|index| format!("line-{index}")));
    let trace_key = symbols.len() as u8;
    symbols.push("trace_id".into());
    for symbol in symbols {
        raw.push(0x22);
        push_varint(&mut raw, symbol.len() as u64);
        raw.extend(symbol.as_bytes());
    }
    for index in 0..64u8 {
        let mut sample = Vec::new();
        let (metric, field) = if index % 2 == 0 {
            sample.push(9);
            sample.extend(sample_value(index).to_le_bytes());
            sample.push(16);
            push_varint(&mut sample, sample_timestamp(index) as u64);
            (2, 18)
        } else {
            let histogram = histogram_for(index);
            histogram.validate().expect("valid RW2 native histogram");
            encode_sample(sample_timestamp(index), &histogram, &mut sample);
            (3, 26)
        };
        let mut exemplar = vec![0x0a, 2, trace_key, 5 + index, 0x11];
        exemplar.extend(exemplar_value(index).to_le_bytes());
        exemplar.push(0x18);
        push_varint(&mut exemplar, exemplar_timestamp(index) as u64);

        let mut series = vec![10, 4, 1, metric, 4, 5 + index, field];
        push_varint(&mut series, sample.len() as u64);
        series.extend(sample);
        series.push(0x22);
        push_varint(&mut series, exemplar.len() as u64);
        series.extend(exemplar);

        raw.push(0x2a);
        push_varint(&mut raw, series.len() as u64);
        raw.extend(series);
    }
    let body = snappy_compress(&raw);
    let mut connection =
        TcpStream::connect_timeout(&ingress.external, Duration::from_secs(2)).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        connection,
        "POST /r/limited/api/v1/write HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .unwrap();
    connection.write_all(&body).unwrap();
    let mut response = String::new();
    connection.read_to_string(&mut response).unwrap();
    let (head, reply_body) = response
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("incomplete HTTP 429 receipt response:\n{response}"));
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    assert!(status_line.starts_with("HTTP/1.1 429"), "{response}");
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (key, value) = line
            .split_once(':')
            .unwrap_or_else(|| panic!("malformed HTTP header {line:?} in:\n{response}"));
        headers.push((key.trim(), value.trim()));
    }
    let content_lengths: Vec<&str> = headers
        .iter()
        .filter_map(|&(key, value)| key.eq_ignore_ascii_case("content-length").then_some(value))
        .collect();
    assert!(
        content_lengths.len() <= 1,
        "duplicate Content-Length header in 429 receipt: {content_lengths:?}\n{response}"
    );
    if let Some(&len_str) = content_lengths.first() {
        let expected_len = len_str
            .parse::<usize>()
            .unwrap_or_else(|err| panic!("invalid Content-Length {len_str:?}: {err}\n{response}"));
        assert_eq!(
            reply_body.len(),
            expected_len,
            "truncated HTTP 429 receipt body (got {}, expected {expected_len}):\n{response}",
            reply_body.len()
        );
    }
    let header = |name: &str| {
        let matches: Vec<&str> = headers
            .iter()
            .filter_map(|&(key, value)| key.eq_ignore_ascii_case(name).then_some(value))
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "expected exactly one {name} header in 429 receipt, got {matches:?}\n{response}"
        );
        matches[0].parse::<usize>().unwrap_or_else(|err| {
            panic!(
                "invalid integer for {name}={:?}: {err}\n{response}",
                matches[0]
            )
        })
    };
    let samples = header("x-prometheus-remote-write-samples-written");
    let histograms = header("x-prometheus-remote-write-histograms-written");
    let exemplars = header("x-prometheus-remote-write-exemplars-written");
    QuotaReceipt {
        samples,
        histograms,
        exemplars,
        body: reply_body.to_owned(),
    }
}

fn quota_write(ingress: &Node, timestamp: i64) -> (usize, usize) {
    let histogram = Histogram {
        schema: 0,
        zero_threshold: 0.0,
        sum: 0.0,
        reset_hint: ResetHint::Unknown,
        positive_spans: vec![],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 1,
            zero_count: 1,
            positive_deltas: vec![],
            negative_deltas: vec![],
        },
    };
    let receipt = quota_write_with(
        ingress,
        |_| timestamp,
        |index| f64::from(index + 1),
        |_| histogram.clone(),
        |_| timestamp,
        |index| f64::from(index + 1),
    );
    assert_eq!(receipt.exemplars, receipt.samples + receipt.histograms);
    (receipt.samples, receipt.histograms)
}

#[test]
fn cold_routes_and_partial_quota_receipts_agree_across_ingresses() {
    let root = tempfile::tempdir().unwrap();
    let mut widths = BTreeMap::from([("limited".to_owned(), 32)]);
    widths.extend((0..20).map(|index| (format!("cold{index}"), 32)));
    let (nodes, _, _) = start_nodes(
        root.path(),
        json!({
            "cluster": "receipts", "route_key_shared_k": widths,
            "cardinality_quotas": {"scopes": {"limited": {"max_active_series": 12}}}
        }),
    );
    wait_for_ready_ingresses(&nodes);
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let ids: Vec<_> = (0..64).map(|index| index.to_string()).collect();
    let samples: Vec<_> = ids
        .iter()
        .map(|label| ("signal", label.as_str(), seconds * 1000, 1.0))
        .collect();
    for index in 0..20 {
        let route = format!("/r/cold{index}");
        let (code, body) = push(&nodes[index % 3], &route, &samples).unwrap();
        assert_eq!(code, 204, "{route}: {}", String::from_utf8_lossy(&body));
        assert_eq!(
            values(&nodes[index % 3], &route, "count(signal)", seconds),
            ["64"]
        );
    }
    let (written, histograms) = quota_write(&nodes[0], seconds * 1000);
    assert!((1..32).contains(&written));
    assert!((1..32).contains(&histograms));
    assert!(written + histograms <= 36);
    assert_eq!(
        quota_write(&nodes[1], seconds * 1000),
        (written, histograms)
    );
    for node in &nodes {
        for (metric, count) in [("temperature", written), ("request_duration", histograms)] {
            let path = format!(
                "/r/limited/api/v1/query_exemplars?query={metric}&start={}&end={}",
                seconds - 1,
                seconds + 1
            );
            eventually("only acknowledged tablets have exemplars", || {
                let (status, body) = node.http("GET", &path, &[]).ok()?;
                let reply: Value = serde_json::from_slice(&body).ok()?;
                let series = reply["data"].as_array()?;
                (status == 200
                    && series.len() == count
                    && series.iter().all(|row| {
                        row["exemplars"]
                            .as_array()
                            .is_some_and(|points| points.len() == 1)
                            && row["seriesLabels"]["job"]
                                == row["exemplars"][0]["labels"]["trace_id"]
                    }))
                .then_some(())
            });
        }
        assert_eq!(
            values(node, "/r/limited", "count(temperature)", seconds),
            [written.to_string()]
        );
        assert_eq!(
            values(node, "/r/limited", "count(request_duration)", seconds),
            [histograms.to_string()]
        );
    }
}
