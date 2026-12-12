// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_remote::histogram::{encode_sample, Histogram, HistogramCounts, ResetHint};

fn quota_write(ingress: &Node, timestamp: i64) -> (usize, usize) {
    let mut raw = Vec::new();
    let mut symbols = vec![
        String::new(),
        "__name__".into(),
        "temperature".into(),
        "request_duration".into(),
        "job".into(),
    ];
    symbols.extend((0..64).map(|index| format!("line-{index}")));
    for symbol in symbols {
        raw.extend([0x22, symbol.len() as u8]);
        raw.extend(symbol.as_bytes());
    }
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
    for index in 0..64u8 {
        let mut sample = Vec::new();
        let (metric, field) = if index % 2 == 0 {
            sample.push(9);
            sample.extend(f64::from(index + 1).to_le_bytes());
            sample.push(16);
            let mut remaining = timestamp as u64;
            while remaining >= 128 {
                sample.push(remaining as u8 | 128);
                remaining >>= 7;
            }
            sample.push(remaining as u8);
            (2, 18)
        } else {
            encode_sample(timestamp, &histogram, &mut sample);
            (3, 26)
        };
        raw.extend([
            0x2a,
            8 + sample.len() as u8,
            10,
            4,
            1,
            metric,
            4,
            5 + index,
            field,
            sample.len() as u8,
        ]);
        raw.extend(sample);
    }
    let body = snappy_compress(&raw);
    let mut connection =
        TcpStream::connect_timeout(&ingress.external, Duration::from_secs(2)).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(connection, "POST /r/limited/api/v1/write HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\nContent-Length: {}\r\n\r\n", body.len()).unwrap();
    connection.write_all(&body).unwrap();
    let mut response = String::new();
    connection.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 429"), "{response}");
    let header = |name: &str| {
        response
            .lines()
            .find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name)
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap()
    };
    (
        header("x-prometheus-remote-write-samples-written"),
        header("x-prometheus-remote-write-histograms-written"),
    )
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
