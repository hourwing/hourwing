// SPDX-License-Identifier: Apache-2.0
//! Local RF=2, one client write per fresh cluster. Run both cases serially from engine/:
//! cargo test --offline --locked -p hourwing --test tablet_product scale::write_timing:: -- --include-ignored --test-threads=1 --nocapture

use super::*;

const METRIC: &str = "private_handoff_samples";
const LABEL_PREFIX: &str = "private_machine_";
const TABLETS: u16 = 32;
const MESSAGE: &str = "slow handoff write";
type Batch = BTreeMap<String, [Sample; 2]>;

// The existing tablet() uses the contract router for this 32-tablet layout.
// Two series per default-scope tablet, two points per series: tickets count
// tablets, not samples, series, or primary nodes.
fn routed_batch() -> (BTreeSet<u64>, Batch) {
    let mut counts = BTreeMap::<u64, usize>::new();
    let mut batch = Batch::new();
    for n in 0..128 {
        let id = format!("{LABEL_PREFIX}{n}");
        let count = counts
            .entry(tablet(ScopeId::DEFAULT, METRIC, &id))
            .or_default();
        if *count == 2 {
            continue;
        }
        *count += 1;
        let points = [0, 1].map(|i| Sample {
            timestamp: TIME_MS + 2 * n + i,
            value: (2 * n + i) as f64 + 0.25,
        });
        batch.insert(id, points);
    }
    assert_eq!(counts.len(), 4, "default-scope tablets: {counts:?}");
    assert_eq!(batch.len(), 8, "incomplete routed batch: {counts:?}");
    (counts.into_keys().collect(), batch)
}

// RW2 returns the actual accepted counts. The ordinary push() sends RW1
// and Node::http discards the response headers.
fn rw2_body(batch: &Batch) -> Vec<u8> {
    fn varint(out: &mut Vec<u8>, mut n: u64) {
        while n >= 128 {
            out.push(n as u8 | 128);
            n >>= 7;
        }
        out.push(n as u8);
    }
    fn field(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
        out.push(tag);
        varint(out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    }

    let mut raw = Vec::new();
    for symbol in ["", "__name__", METRIC, "id"]
        .into_iter()
        .chain(batch.keys().map(String::as_str))
    {
        field(&mut raw, 0x22, symbol.as_bytes());
    }
    for (index, points) in batch.values().enumerate() {
        let mut series = Vec::new();
        let mut labels = vec![1, 2, 3];
        varint(&mut labels, 4 + index as u64);
        field(&mut series, 0x0a, &labels);
        for point in points {
            let mut sample = vec![0x09];
            sample.extend(point.value.to_le_bytes());
            sample.push(0x10);
            varint(&mut sample, point.timestamp as u64);
            field(&mut series, 0x12, &sample);
        }
        field(&mut raw, 0x2a, &series);
    }
    snappy_compress(&raw)
}

fn write_once(ingress: &Node, batch: &Batch) {
    let body = rw2_body(batch);
    let timeout = Duration::from_secs(10);
    let mut stream = TcpStream::connect_timeout(&ingress.external, timeout).unwrap();
    stream.set_read_timeout(Some(timeout)).unwrap();
    stream.set_write_timeout(Some(timeout)).unwrap();
    write!(
        stream,
        "POST /api/v1/write HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Encoding: snappy\r\nContent-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    )
    .unwrap();
    stream.write_all(&body).unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    let (headers, body) = reply.split_once("\r\n\r\n").expect("complete RW2 headers");
    assert!(headers.starts_with("HTTP/1.1 204 "), "{reply}");
    assert!(body.is_empty(), "{reply}");
    for (kind, count) in [
        ("samples", batch.len() * 2),
        ("histograms", 0),
        ("exemplars", 0),
    ] {
        let name = format!("x-prometheus-remote-write-{kind}-written");
        let values: Vec<_> = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .filter(|(key, _)| key.eq_ignore_ascii_case(&name))
            .map(|(_, value)| value.trim().parse::<usize>().unwrap())
            .collect();
        assert_eq!(values, [count], "{name}: {reply}");
    }
    eprintln!("node {} RW2 receipt\n{headers}", ingress.id);
}

fn check_storage(nodes: &[Node], catalog: &Value, written: &BTreeSet<u64>, samples: usize) {
    let mut copies = BTreeSet::new();
    for node in nodes {
        let status = node.status().unwrap();
        let storage = &status["storage"];
        assert_eq!(storage["node"], node.id);
        let metrics = &storage["metrics"];
        let ingress = node.id == nodes[0].id;
        assert_eq!(metrics["write_requests"], u64::from(ingress && samples > 0));
        assert_eq!(
            metrics["samples_ingested"],
            if ingress { samples } else { 0 }
        );
        assert_eq!(metrics["write_errors"], 0);
        assert_eq!(metrics["write_rejected"], 0);
        for replica in storage["tablets"].as_array().unwrap() {
            let tid = replica["tablet"].as_u64().unwrap();
            assert!((1..=u64::from(TABLETS)).contains(&tid));
            let entry = placement(catalog, tid);
            assert_ne!(entry["primary"], entry["secondary"], "tablet {tid}");
            let role = match replica["role"].as_str().unwrap() {
                "Primary" => "primary",
                "Secondary" => "secondary",
                _ => panic!("unexpected replica {replica}"),
            };
            assert!(copies.insert((tid, role)), "duplicate role: {replica}");
            assert_eq!(entry[role], node.id, "{replica}");
            assert_eq!(
                replica["epoch"],
                entry["epoch"].as_u64().unwrap(),
                "{replica}"
            );
            let seq = u64::from(written.contains(&tid));
            assert_eq!(replica["durable"], seq, "node {}: {replica}", node.id);
            assert_eq!(replica["committed"], seq, "node {}: {replica}", node.id);
            if seq > 0 {
                eprintln!("node {} {replica}", node.id);
            }
        }
    }
    assert_eq!(copies.len(), 2 * usize::from(TABLETS));
}

fn check_export(node: &Node, batch: &Batch) {
    let path = format!("/api/v1/export?match%5B%5D={METRIC}");
    let (status, body) = node.http("GET", &path, &[]).unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let mut remaining = batch.clone();
    for line in std::str::from_utf8(&body).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let id = row["metric"]["id"].as_str().unwrap();
        assert_eq!(row["metric"], json!({"__name__": METRIC, "id": id}));
        let points = remaining
            .remove(id)
            .unwrap_or_else(|| panic!("duplicate or unexpected {row}"));
        assert_eq!(
            row["timestamps"],
            json!(points.map(|p| p.timestamp)),
            "{id}"
        );
        assert_eq!(row["values"], json!(points.map(|p| p.value)), "{id}");
    }
    assert!(
        remaining.is_empty(),
        "node {} missing {remaining:?}",
        node.id
    );
}

fn summaries(node: &Node) -> Option<Vec<Value>> {
    let log = fs::read(node.dir.join("first.log")).expect("real process log");
    // Never decide uniqueness or absence while a line is still being written.
    if !log.ends_with(b"\n") {
        return None;
    }
    let mut events = Vec::new();
    let mut listening = false;
    for line in std::str::from_utf8(&log).unwrap().lines() {
        if !line.contains("HTTP API listening") && !line.contains(MESSAGE) {
            continue;
        }
        let event: Value = serde_json::from_str(line).expect("JSON process log");
        if event["message"] == "HTTP API listening" {
            assert_eq!(event["addr"], node.external.to_string());
            listening = true;
        }
        if event["message"] == MESSAGE {
            events.push(event);
        }
    }
    // Even the disabled control needs a working log from this ingress.
    assert!(listening, "missing listener record on node {}", node.id);
    Some(events)
}

fn check_summary(event: &Value, tablets: usize) {
    let text = event.to_string();
    assert!(!text.contains(METRIC) && !text.contains(LABEL_PREFIX));
    let mut fields = event.as_object().unwrap().clone();
    let mut take = |key: &str| {
        fields
            .remove(key)
            .unwrap_or_else(|| panic!("missing {key}"))
    };
    assert!(take("timestamp").is_string());
    for (key, expected) in [
        ("level", "INFO"),
        ("target", "hourwing_cluster::runtime::handoff_timing"),
        ("message", MESSAGE),
        ("kind", "remote_write"),
        ("outcome", "ok"),
        ("stop", "returned"),
    ] {
        assert_eq!(take(key), expected, "{key}");
    }
    for key in [
        "attempts",
        "lookups",
        "decode_routes",
        "primary_dispatches",
        "primary_fanouts",
        "ticket_verifications",
    ] {
        assert_eq!(take(key), 1, "{key}");
    }
    assert_eq!(take("tickets_presented"), tablets);
    for key in [
        "error_status",
        "invalidations",
        "leader_refreshes",
        "backoffs",
        "metadata_replications",
        "local_verifications",
        "empty_verifications",
        "verify_failures",
        "dropped",
    ] {
        assert_eq!(take(key), 0, "{key}");
    }

    // Each component is rounded down to whole microseconds before the
    // remainder is computed. Even a successful verification can round to 0.
    let mut us = |key: &str| {
        u128::from(
            take(key)
                .as_u64()
                .unwrap_or_else(|| panic!("invalid {key}")),
        )
    };
    let metadata = us("metadata_replication_us");
    let refresh = us("refresh_us");
    let sleep = us("sleep_us");
    assert_eq!((metadata, refresh, sleep), (0, 0, 0));
    let attempt = us("attempt_us");
    assert_eq!(
        attempt,
        us("decode_route_us")
            + us("primary_dispatch_us")
            + metadata
            + us("ticket_verify_us")
            + us("attempt_other_us")
    );
    let total = us("total_us");
    assert!(total >= 1_000, "below the configured 1 ms threshold");
    assert_eq!(
        total,
        attempt + us("lookup_us") + refresh + sleep + us("other_us")
    );
    // Enqueue happens after the result and request timing are final.
    assert!(take("log_queue_us").is_u64());
    assert!(
        fields.is_empty(),
        "unexpected log fields: {:?}",
        fields.keys().collect::<Vec<_>>()
    );
}

fn exercise(timing: bool) {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = prepare_storage_cluster_named(
        root.path(),
        json!({"cluster": "write-timing", "self_monitoring": false}),
        3,
        TABLETS,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        // Override the parent's environment in both cases. Zero disables
        // capture in the product, it does not force every write to be logged.
        node.start_with_options_and_env(
            &config,
            true,
            &["--log-format", "json", "--log-level", "info,openraft=warn"],
            &[(
                "HOURWING_HANDOFF_SLOW_WRITE_MS",
                if timing { "1" } else { "0" },
            )],
        );
    }
    wait_for_ready_ingresses(&nodes);
    for node in &nodes {
        wait_for_query_readiness(node, "", METRIC, &[]);
    }

    // The default scope requires no registration write. Cross-check its
    // routed tablets against the live catalog and both local replica roles.
    let ingress = &nodes[0];
    let catalog = raft_disk_state(ingress);
    let (tablets, batch) = routed_batch();
    let primaries: BTreeSet<_> = tablets
        .iter()
        .map(|&tid| placement(&catalog, tid)["primary"].as_u64().unwrap())
        .collect();
    assert!(
        primaries.len() >= 2,
        "tablets {tablets:?}, primaries {primaries:?}"
    );
    check_storage(&nodes, &catalog, &BTreeSet::new(), 0);
    write_once(ingress, &batch);
    check_storage(&nodes, &catalog, &tablets, batch.len() * 2);
    for node in &nodes {
        check_export(node, &batch);
    }
    eprintln!(
        "RW2 data verified on all three ingresses: tablets={tablets:?} primaries={primaries:?}"
    );

    for node in nodes.iter().rev() {
        let required = timing && node.id == ingress.id;
        let label = if required {
            "coordinator slow handoff write (data verified, no timing evidence if below threshold or lost)"
        } else {
            "complete first.log for a node without a slow write"
        };
        let events = eventually(label, || {
            let events = summaries(node)?;
            (!required || !events.is_empty()).then_some(events)
        });
        assert_eq!(events.len(), usize::from(required), "node {}", node.id);
        if required {
            check_summary(&events[0], tablets.len());
            eprintln!("node {} first.log {}", node.id, events[0]);
        }
    }
}

#[test]
fn multi_primary_write_without_timing() {
    exercise(false);
}

#[test]
#[ignore = "real 1 ms threshold and asynchronous log delivery; a missing summary fails this drill"]
fn multi_primary_write_with_timing() {
    exercise(true);
}
