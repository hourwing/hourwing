//! The ordinary client protocol against the public CLI and four real stores.
#![cfg(all(unix, debug_assertions))]

use bytes::Bytes;
use hourwing_remote::histogram::{self, Histogram, HistogramCounts, Span};
use hourwing_remote::{encode_series, snappy_compress, snappy_decompress, Sample, SeriesBuf};
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const RW1: &str = "application/x-protobuf";
const RW2: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";

fn cli(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_hourwing"));
    cmd.arg("--shard-dir").arg(root);
    cmd.env_remove("HOURWING_TEST_SHARD_FAIL_AFTER_REPLICA");
    cmd
}

fn initialize(root: &Path) {
    let output = cli(root).arg("--init-shards").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

struct Server {
    child: Child,
    addr: SocketAddr,
}

impl Server {
    fn start(root: &Path, log: &Path, fault: Option<&str>) -> Self {
        let mut cmd = cli(root);
        if let Some(after) = fault {
            cmd.env("HOURWING_TEST_SHARD_FAIL_AFTER_REPLICA", after);
        }
        let mut child = cmd
            .args(["--listen", "127.0.0.1:0", "--threads", "2"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(log).unwrap())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let stderr = std::fs::read_to_string(log).unwrap();
            if let Some(addr) = stderr
                .lines()
                .find_map(|line| line.strip_prefix("hourwing: listening on ")?.parse().ok())
            {
                return Self { child, addr };
            }
            if child.try_wait().unwrap().is_some() || Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("listener unavailable: {stderr}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn crash(&mut self) {
        self.child.kill().unwrap();
        assert!(!self.child.wait().unwrap().success());
    }

    async fn request(
        &self,
        target: &str,
        content_type: &str,
        request: &[u8],
    ) -> (StatusCode, HeaderMap, Bytes) {
        let stream = tokio::net::TcpStream::connect(self.addr).await.unwrap();
        let (mut client, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        let task = tokio::spawn(connection);
        let request = Request::post(target)
            .header("host", self.addr.to_string())
            .header("content-type", content_type)
            .header("content-encoding", "snappy")
            .body(Full::new(Bytes::from(snappy_compress(request))))
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(20), client.send_request(request))
            .await
            .unwrap()
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        drop(client);
        task.await.unwrap().unwrap();
        (status, headers, body)
    }

    async fn write(&self, schema: &str, raw: &[u8], expected: StatusCode) -> HeaderMap {
        let (status, headers, body) = self.request("/api/v1/write", schema, raw).await;
        assert_eq!(status, expected, "{}", String::from_utf8_lossy(&body));
        headers
    }

    async fn read(
        &self,
        expected: StatusCode,
    ) -> BTreeMap<String, (Vec<Sample>, Vec<(i64, Histogram)>)> {
        // ReadRequest with one Query covering [0, 1000] and no matchers.
        let (status, headers, body) = self
            .request("/api/v1/read", RW1, &[0x0a, 3, 0x10, 0xe8, 7])
            .await;
        assert_eq!(status, expected, "{}", String::from_utf8_lossy(&body));
        let mut result = BTreeMap::new();
        if expected == StatusCode::OK {
            assert_eq!(headers["content-encoding"], "snappy");
            let mut protobuf = Vec::new();
            snappy_decompress(&body, 1 << 20, &mut protobuf).unwrap();
            // ReadResponse has exactly one QueryResult in this fixture, whose
            // repeated TimeSeries wire fields match the RW1 series decoder.
            assert_eq!(protobuf[0], 0x0a);
            let end_of_length = protobuf[1..].iter().position(|byte| *byte < 128).unwrap() + 2;
            let length = protobuf[1..end_of_length]
                .iter()
                .enumerate()
                .map(|(i, byte)| usize::from(byte & 127) << (7 * i))
                .sum::<usize>();
            assert_eq!(length, protobuf.len() - end_of_length);
            hourwing_remote::for_each_series(
                &protobuf[end_of_length..],
                &mut SeriesBuf::default(),
                |series| {
                    let name = series
                        .labels
                        .iter()
                        .find(|label| label.name == b"__name__")
                        .unwrap();
                    assert!(result
                        .insert(
                            std::str::from_utf8(name.value).unwrap().to_string(),
                            (series.samples.clone(), series.histograms.clone())
                        )
                        .is_none());
                    Ok(())
                },
            )
            .unwrap();
        }
        result
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn inspect(root: &Path, role: &str) -> Value {
    let output = cli(root)
        .args(["--inspect-shard-store", role])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn floats(series: &[(&str, f64)]) -> Vec<u8> {
    let mut raw = Vec::new();
    for &(name, value) in series {
        encode_series(
            &mut raw,
            &[(b"__name__".as_slice(), name.as_bytes())],
            &[Sample {
                timestamp: 100,
                value,
            }],
        );
    }
    raw
}

fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push((value as u8) | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

fn message(out: &mut Vec<u8>, field: u64, payload: &[u8]) {
    varint(out, (field << 3) | 2);
    varint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

fn histogram_request() -> (Vec<u8>, Histogram, Histogram) {
    let exponential = Histogram {
        schema: 0,
        zero_threshold: 0.125,
        sum: 1.0,
        reset_hint: Default::default(),
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        negative_spans: vec![],
        custom_values: vec![],
        counts: HistogramCounts::Integer {
            count: 1,
            zero_count: 0,
            positive_deltas: vec![1],
            negative_deltas: vec![],
        },
    };
    let custom = Histogram {
        schema: histogram::CUSTOM_BUCKETS_SCHEMA,
        zero_threshold: 0.0,
        custom_values: vec![1.0],
        ..exponential.clone()
    };
    let mut proto = Vec::new();
    // Arbitrary symbol indices, unrelated to lexicographic label order.
    for symbol in ["", "route_0", "route_1", "__name__"] {
        message(&mut proto, 4, symbol.as_bytes());
    }
    for (symbol, h) in [(1, &exponential), (2, &custom)] {
        h.validate().unwrap();
        let mut series = Vec::new();
        message(&mut series, 1, &[3, symbol]);
        let mut wire = Vec::new();
        histogram::encode_sample(200, h, &mut wire);
        varint(&mut wire, 17 << 3);
        varint(&mut wire, 175);
        message(&mut series, 3, &wire);
        message(&mut proto, 5, &series);
    }
    (proto, exponential, custom)
}

#[tokio::test]
async fn partial_cross_shard_http_retry_survives_kill_and_keeps_four_copies() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cluster");
    let log = directory.path().join("listener.log");
    initialize(&root);
    let older = floats(&[("route_0", 10.), ("route_1", 11.)]);
    let newer = floats(&[("route_1", 21.), ("route_0", 20.)]);

    let mut server = Server::start(&root, &log, Some("3"));
    let headers = server
        .write(RW1, &older, StatusCode::SERVICE_UNAVAILABLE)
        .await;
    assert!(!headers.contains_key("x-prometheus-remote-write-samples-written"));
    server.read(StatusCode::SERVICE_UNAVAILABLE).await;
    server
        .write(RW1, &newer, StatusCode::SERVICE_UNAVAILABLE)
        .await;
    server.crash();
    // Inspect only the missing-copy boundary before restarting. The offline
    // inspector reopens and closes the addressed Store.
    assert_eq!(
        inspect(&root, "1:primary")["receipts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        inspect(&root, "1:secondary")["receipts"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    let mut server = Server::start(&root, &log, None);
    server.read(StatusCode::SERVICE_UNAVAILABLE).await;
    server.write(RW1, &older, StatusCode::NO_CONTENT).await;
    let after_recovery = server.read(StatusCode::OK).await;
    assert_eq!(
        after_recovery["route_0"].0,
        [Sample {
            timestamp: 100,
            value: 10.
        }]
    );
    assert_eq!(
        after_recovery["route_1"].0,
        [Sample {
            timestamp: 100,
            value: 11.
        }]
    );
    server.write(RW1, &newer, StatusCode::NO_CONTENT).await;
    server.crash();

    let mut server = Server::start(&root, &log, None);
    server.write(RW1, &older, StatusCode::NO_CONTENT).await;
    let (raw, exponential, custom) = histogram_request();
    let headers = server.write(RW2, &raw, StatusCode::NO_CONTENT).await;
    assert_eq!(headers["x-prometheus-remote-write-samples-written"], "0");
    assert_eq!(headers["x-prometheus-remote-write-histograms-written"], "2");
    assert_eq!(headers["x-prometheus-remote-write-exemplars-written"], "0");
    let points = server.read(StatusCode::OK).await;
    assert_eq!(
        points["route_0"],
        (
            vec![Sample {
                timestamp: 100,
                value: 20.
            }],
            vec![(200, exponential)]
        )
    );
    assert_eq!(
        points["route_1"],
        (
            vec![Sample {
                timestamp: 100,
                value: 21.
            }],
            vec![(200, custom)]
        )
    );
    server.crash();

    let mut disks = BTreeSet::new();
    for (shard, metric, schema) in [(0, "route_0", 0), (1, "route_1", -53)] {
        let primary = inspect(&root, &format!("{shard}:primary"));
        let secondary = inspect(&root, &format!("{shard}:secondary"));
        assert_eq!(primary["points"], secondary["points"]);
        for disk in [&primary, &secondary] {
            assert!(disks.insert(disk["store_id"].as_u64().unwrap()));
            let receipts = disk["receipts"].as_array().unwrap();
            assert_eq!(receipts.len(), 3);
            assert!(receipts
                .iter()
                .all(|r| r["last_lsn"].as_u64().unwrap()
                    < disk["durable_exclusive"].as_u64().unwrap()));
            let points = disk["points"].as_array().unwrap();
            assert_eq!(points.len(), 2);
            assert_eq!(points[0]["labels"]["__name__"], metric);
            assert_eq!(points[1]["start_timestamp"], 175);
            assert_eq!(points[1]["sample"]["schema"], schema);
        }
    }
    assert_eq!(disks.len(), 4);

    // The older retry must not have regressed the persisted coverage anchor.
    let server = Server::start(&root, &log, None);
    assert_eq!(server.read(StatusCode::OK).await, points);
}

#[tokio::test]
async fn missing_replica_blocks_affected_writes_and_reads_but_not_healthy_pair() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cluster");
    let log = directory.path().join("listener.log");
    initialize(&root);
    let disk = root.join("shard-1/secondary");
    let saved = directory.path().join("saved");
    std::fs::rename(&disk, &saved).unwrap();

    let mut server = Server::start(&root, &log, None);
    server.read(StatusCode::SERVICE_UNAVAILABLE).await;
    server
        .write(
            RW1,
            &floats(&[("route_0", 1.), ("route_1", 2.)]),
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
    server
        .write(RW1, &floats(&[("route_0", 3.)]), StatusCode::NO_CONTENT)
        .await;
    server.crash();
    assert_eq!(
        inspect(&root, "0:primary")["receipts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        inspect(&root, "1:primary")["receipts"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    std::fs::rename(saved, disk).unwrap();

    let server = Server::start(&root, &log, None);
    let before = server.read(StatusCode::OK).await;
    assert_eq!(before.len(), 1);
    assert_eq!(
        before["route_0"].0,
        [Sample {
            timestamp: 100,
            value: 3.
        }]
    );
    server
        .write(RW1, &floats(&[("route_1", 4.)]), StatusCode::NO_CONTENT)
        .await;
    assert_eq!(server.read(StatusCode::OK).await.len(), 2);
}
