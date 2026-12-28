// SPDX-License-Identifier: Apache-2.0
//! Partial RW2 receipts across one online V2 cut and fresh-CA restore (item 252).
//! Three local processes only. This does not exercise power loss or independent hosts.

use super::*;
use crate::backup::{
    assert_isolated_tls, backup_digest, online_command, start_restored, stop_source, ExportedCut,
};

// quota_write_with always submits all 64 series and requires a 429. The two
// subsequent requests must each succeed in full and need no retries.
fn send_confirmed_pair(node: &Node, raw: &[u8], stage: &str) {
    let body = snappy_compress(raw);
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_secs(2)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "POST {LIMITED_ROUTE}/api/v1/write HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Encoding: snappy\r\nContent-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    )
    .unwrap();
    stream.write_all(&body).unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    let (head, _) = reply.split_once("\r\n\r\n").expect("complete RW2 response");
    assert!(head.starts_with("HTTP/1.1 204 "), "{stage}: {reply}");
    for (kind, count) in [("Samples", "1"), ("Histograms", "1"), ("Exemplars", "2")] {
        let name = format!("X-Prometheus-Remote-Write-{kind}-Written");
        let written: Vec<_> = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .filter(|(key, _)| key.eq_ignore_ascii_case(&name))
            .map(|(_, value)| value.trim())
            .collect();
        assert_eq!(written, [count], "{stage}: {name} in {head}");
    }
}

// The quota is already binding. Append to two *observed* identities without retrying
// any rejected series or replaying the original request. Both writes must get a full ACK.
fn append_and_check(
    nodes: &[Node],
    partial: &PartialWrite,
    timestamp: i64,
    index: u8,
    stage: &str,
) {
    let float = partial.accepted.remote_floats.keys().next().unwrap();
    let hist = partial.accepted.remote_histograms.keys().next().unwrap();
    let value = sample_value(index);
    let histogram = histogram_for(index);
    let mut sample = vec![0x09];
    sample.extend(value.to_le_bytes());
    sample.push(0x10);
    push_varint(&mut sample, timestamp as u64);
    let mut encoded_histogram = Vec::new();
    encode_sample(timestamp, &histogram, &mut encoded_histogram);

    let field = |out: &mut Vec<u8>, tag: u8, bytes: &[u8]| {
        out.push(tag);
        push_varint(out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    };
    let mut raw = Vec::new();
    for symbol in [
        "",
        "__name__",
        "temperature",
        "request_duration",
        "job",
        float["job"].as_str(),
        hist["job"].as_str(),
        "trace_id",
    ] {
        field(&mut raw, 0x22, symbol.as_bytes());
    }
    let mut exemplars = BTreeMap::new();
    for (labels, metric, job, tag, point) in [
        (float, 2, 5, 0x12, sample),
        (hist, 3, 6, 0x1a, encoded_histogram),
    ] {
        let mut series = vec![0x0a, 4, 1, metric, 4, job];
        field(&mut series, tag, &point);
        let ex_value = exemplar_value(index + metric);
        let mut exemplar = vec![0x0a, 2, 7, job, 0x11];
        exemplar.extend(ex_value.to_le_bytes());
        exemplar.push(0x18);
        push_varint(&mut exemplar, (timestamp + 5) as u64);
        field(&mut series, 0x22, &exemplar);
        field(&mut raw, 0x2a, &series);
        exemplars.insert(
            labels.clone(),
            ObservedExemplar {
                labels: BTreeMap::from([("trace_id".to_owned(), labels["job"].clone())]),
                timestamp_ms: timestamp + 5,
                value_bits: ex_value.to_bits(),
            },
        );
    }

    send_confirmed_pair(&nodes[1], &raw, stage);

    // This interval excludes the original batch but spans BOTH append timestamps.
    // After restore even a source-only exemplar without its sample must be detected.
    let start = partial.window.eval_sec - 2;
    let end = partial.window.end_sec;
    let expected = BTreeMap::from([
        (float.clone(), (vec![Sample { timestamp, value }], vec![])),
        (hist.clone(), (vec![], vec![(timestamp, histogram)])),
    ]);
    for node in nodes {
        let points = remote_read_series(
            node,
            LIMITED_ROUTE,
            start * 1000,
            end * 1000,
            &[("__name__", MatcherKind::Re, ".+")],
            stage,
        );
        assert_eq!(points, expected, "{stage}: node {}", node.id);
        let observed = read_exemplars(
            node,
            LIMITED_ROUTE,
            r#"{__name__=~".+"}"#,
            start,
            end,
            stage,
        );
        assert_eq!(observed, exemplars, "{stage}: node {}", node.id);
    }
}

#[test]
fn partial_rw2_429_receipts_survive_v2_cut_and_fresh_ca_restore() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let (mut nodes, source_tls, config, mut partial) =
        start_partial_write_cluster(root, "receipts-restore", "pre-cut");
    wait_for_dual_coverage(&nodes[0], "RF=2 dual coverage before cut");
    let cut_id = "partial-rw2";
    let cut = ExportedCut::take(root, &nodes, cut_id);
    let receipt: Value = serde_json::from_slice(&fs::read(&cut.receipt).unwrap()).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], cut_id);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3]));

    // The post-cut points are inside every original read window, including PromQL.
    let eval_ms = partial.window.eval_sec * 1000;
    append_and_check(&nodes, &partial, eval_ms - 250, TOTAL_SERIES, "post-cut");
    let after_cut = snapshot_dual_watermarks(&nodes, "post-cut");
    assert!(partial
        .tablets
        .iter()
        .any(|t| after_cut[t] > partial.watermarks[t]));

    let bin = config.with_file_name("hourwing-test-server");
    let bundle = root.join("bundle");
    let digest = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    let bundle_command = |action: &str| {
        let mut cmd = online_command(action);
        cmd.arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &digest, "--hourwing-bin"])
            .arg(&bin);
        cmd
    };
    assert_eq!(
        backup_digest(&mut bundle_command("verify"), "sha256="),
        digest
    );

    stop_source(&mut nodes);
    for node in &nodes {
        fs::remove_dir_all(node.dir.join("disk")).unwrap();
    }
    let fresh_ca = root.join("fresh-ca");
    issue_certificates(&bin, &fresh_ca);
    let out = root.join("restored");
    let restored_digest = backup_digest(
        bundle_command("restore")
            .arg("--out")
            .arg(&out)
            .args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(&fresh_ca),
        "sha256=",
    );
    assert_eq!(restored_digest, digest);
    assert_isolated_tls(&source_tls, &out);
    let restored = start_restored(&nodes, &bin, &out, &fresh_ca, &[]);
    wait_for_ready_ingresses(&restored);
    wait_for_converged_voters(&restored, "restored voters converged");
    for node in &restored {
        assert!(node.status_as(&source_tls).is_err(), "node {}", node.id);
        node.status().expect("fresh CA peer STATUS");
    }
    // start_restored uses the published node directory directly, without a disk/ subdirectory.
    let raft = restored[0].dir.join("raft-state.json");
    let restored_watermarks = snapshot_dual_watermarks_with(&restored, "restored", || {
        serde_json::from_slice(&fs::read(&raft).unwrap()).unwrap()
    });
    assert_eq!(restored_watermarks, partial.watermarks);
    assert_recovered_ledger(&restored, &partial, "restored before writes");

    append_and_check(
        &restored,
        &partial,
        eval_ms + 250,
        TOTAL_SERIES + 1,
        "resumed",
    );
    // Recheck the original records through the source-only append, stopping before the new ACK.
    partial.window.end_sec = partial.window.eval_sec;
    partial.window.end_ms = eval_ms;
    assert_recovered_ledger(&restored, &partial, "restored after writes");
}
