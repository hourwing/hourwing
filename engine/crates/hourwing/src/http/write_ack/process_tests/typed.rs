use super::*;
use bytes::Bytes;
use hourwing_engine::replica_batch::{ReplicaBatch, ReplicaKey, ReplicaReceipt};
use hourwing_engine::store::ExportBudget;
use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, SampleValue, Span};
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Request};
use hyper_util::rt::TokioIo;
use std::sync::atomic::Ordering;

// Unmodified Prometheus 3.16.0 blocks, revision e2e28adeee2c5883d000fc82aca6008cfbf7e96d.
// Paths relative to the previous quantile-bytes acceptance's verified directory:
// sender/rw1/outbound/001, sender/rw2/outbound/005, sender-start/sent/outbound/{001,003}.
// Each directory holds request.snappy and the independently decoded JSON used to transcribe
// the expectations below. The tests need only the embedded captures.
#[derive(Clone, Copy, Debug)]
enum Capture {
    Rw1,
    Rw2,
    Start,
    NextStart,
}

impl Capture {
    fn bytes(self) -> &'static [u8] {
        match self {
            Self::Rw1 => include_bytes!("rw1.snappy"),
            Self::Rw2 => include_bytes!("rw2.snappy"),
            Self::Start => include_bytes!("rw2-start.snappy"),
            Self::NextStart => include_bytes!("rw2-start-next.snappy"),
        }
    }

    fn headers(self) -> (&'static str, &'static str) {
        match self {
            Self::Rw1 => ("application/x-protobuf", "0.1.0"),
            _ => (
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                "2.0.0",
            ),
        }
    }

    fn counts(self) -> (u64, u64) {
        match self {
            Self::Rw1 => (2, 2),
            Self::Rw2 => (1, 4),
            Self::Start | Self::NextStart => (1, 2),
        }
    }

    fn rows(self) -> Vec<Row> {
        const ZERO_THRESHOLD: f64 = 0.125;
        let exponential = |n, sum, zero, positive, negative| Histogram {
            schema: 0,
            zero_threshold: ZERO_THRESHOLD,
            sum,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![
                Span {
                    offset: 0,
                    length: 1,
                },
                Span {
                    offset: 2,
                    length: 1,
                },
            ],
            negative_spans: vec![Span {
                offset: 1,
                length: 1,
            }],
            custom_values: vec![],
            counts: HistogramCounts::Integer {
                count: n,
                zero_count: zero,
                positive_deltas: positive,
                negative_deltas: vec![negative],
            },
        };
        let exponential_float = |sum, counts| Histogram {
            counts,
            sum,
            ..exponential(0, 0.0, 0, vec![], 0)
        };
        let custom = |count, sum, positive| Histogram {
            schema: -53,
            zero_threshold: 0.0,
            sum,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![Span {
                offset: 0,
                length: 6,
            }],
            negative_spans: vec![],
            custom_values: vec![-2.0, 0.0, 0.3, 1.25, 4.5],
            counts: HistogramCounts::Integer {
                count,
                zero_count: 0,
                positive_deltas: positive,
                negative_deltas: vec![],
            },
        };
        let histogram = |hist: Histogram| SampleValue::Histogram(Arc::new(hist));
        let ts = match self {
            Self::Rw1 => 1_795_666_368_123,
            Self::Rw2 => 1_795_666_370_123,
            Self::Start => 1_795_666_384_123,
            Self::NextStart => 1_795_666_386_123,
        };
        let row = |metric, job: &[u8], start, value| {
            (
                vec![
                    (b"__name__".to_vec(), Vec::from(metric)),
                    (b"instance".to_vec(), b"fixture".to_vec()),
                    (b"job".to_vec(), job.to_vec()),
                ],
                ts,
                start,
                SampleBits::from(value),
            )
        };
        let native = |metric, start, value| row(metric, b"sender-native", start, value);
        let classic = |metric, start, value| row(metric, b"sender-classic", start, value);
        match self {
            Self::Rw1 => vec![
                native(
                    b"sender_temperature".as_slice(),
                    0,
                    SampleValue::Float(12.5),
                ),
                native(b"sender_mixed", 0, SampleValue::Float(-2.5)),
                native(
                    b"sender_exponential",
                    0,
                    histogram(exponential(10, 24.75, 2, vec![3, 1], 1)),
                ),
                native(
                    b"sender_exponential_float",
                    0,
                    histogram(exponential_float(
                        12.375,
                        HistogramCounts::Float {
                            count: 5.0,
                            zero_count: 1.0,
                            positive_counts: vec![1.5, 2.0],
                            negative_counts: vec![0.5],
                        },
                    )),
                ),
            ],
            Self::Rw2 => vec![
                native(b"sender_temperature", 0, SampleValue::Float(14.5)),
                native(
                    b"sender_exponential",
                    0,
                    histogram(exponential(30, 74.25, 6, vec![9, 3], 3)),
                ),
                native(
                    b"sender_mixed",
                    0,
                    histogram(exponential(30, 74.25, 6, vec![9, 3], 3)),
                ),
                native(
                    b"sender_exponential_float",
                    0,
                    histogram(exponential_float(
                        37.125,
                        HistogramCounts::Float {
                            count: 15.0,
                            zero_count: 3.0,
                            positive_counts: vec![4.5, 6.0],
                            negative_counts: vec![1.5],
                        },
                    )),
                ),
                classic(
                    b"sender_classic",
                    0,
                    histogram(custom(33, 45.75, vec![3, 3, -6, 9, 3, -9])),
                ),
            ],
            Self::Start => vec![
                native(
                    b"sender_start_events_total",
                    1_795_666_383_516,
                    SampleValue::Float(10.0),
                ),
                native(
                    b"sender_start_exponential",
                    1_795_666_383_464,
                    histogram(exponential(10, 24.75, 2, vec![3, 1], 1)),
                ),
                classic(
                    b"sender_start_custom",
                    1_795_666_383_396,
                    histogram(custom(11, 15.25, vec![1, 1, -2, 3, 1, -3])),
                ),
            ],
            Self::NextStart => vec![
                native(
                    b"sender_start_events_total",
                    1_795_666_385_434,
                    SampleValue::Float(30.0),
                ),
                native(
                    b"sender_start_exponential",
                    1_795_666_385_566,
                    histogram(exponential(30, 74.25, 6, vec![9, 3], 3)),
                ),
                classic(
                    b"sender_start_custom",
                    1_795_666_385_694,
                    histogram(custom(33, 45.75, vec![3, 3, -6, 9, 3, -9])),
                ),
            ],
        }
    }

    fn batch(self, install: Installation, sequence: u64) -> ReplicaBatch {
        let raw = self.protobuf();
        let mut hash = Sha256::new();
        if !matches!(self, Self::Rw1) {
            hash.update(b"\0hourwing-remote-write-v2\0");
        }
        hash.update(&raw);
        ReplicaBatch {
            key: ReplicaKey {
                stream: install.stream,
                epoch: install.epoch,
                sequence,
                primary: install.primary.into(),
                secondary: install.secondary.into(),
            },
            digest: hash.finalize().into(),
        }
    }

    fn protobuf(self) -> Vec<u8> {
        let mut raw = Vec::new();
        hourwing_remote::snappy_decompress(self.bytes(), 1 << 20, &mut raw).unwrap();
        raw
    }
}

#[derive(Debug, PartialEq)]
enum SampleBits {
    Float(u64),
    Histogram(Arc<Histogram>),
}

impl From<SampleValue> for SampleBits {
    fn from(value: SampleValue) -> Self {
        match value {
            SampleValue::Float(v) => Self::Float(v.to_bits()),
            SampleValue::Histogram(v) => Self::Histogram(v),
        }
    }
}

type Labels = Vec<(Vec<u8>, Vec<u8>)>;
type Row = (Labels, i64, i64, SampleBits);

async fn post(
    app: &Arc<App<SupervisedWriter>>,
    path: &str,
    capture: Capture,
) -> (StatusCode, HeaderMap, Bytes) {
    let (url, server) = listen(app.clone()).await;
    let result = tokio::time::timeout(WAIT, async {
        let socket = tokio::net::TcpStream::connect(url.strip_prefix("http://").unwrap())
            .await
            .unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
            .await
            .unwrap();
        let driver = tokio::spawn(connection);
        let (content_type, version) = capture.headers();
        let request = Request::post(path)
            .header("host", url.strip_prefix("http://").unwrap())
            .header("user-agent", "Prometheus/3.16.0")
            .header("content-type", content_type)
            .header("content-encoding", "snappy")
            .header("x-prometheus-remote-write-version", version)
            .body(Full::new(Bytes::from_static(capture.bytes())))
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        drop(sender);
        driver.await.unwrap().unwrap();
        (status, headers, bytes)
    })
    .await;
    stop(server).await;
    result.unwrap()
}

async fn write(
    root: &Path,
    install: Installation,
    sequence: u64,
    capture: Capture,
    mode: &str,
    expected: StatusCode,
) -> Bytes {
    let primary = Arc::new(reopen(&root.join("primary"), install, Primary));
    let (mut child, channel) = spawn_worker(root, mode, install);
    let writer =
        SupervisedWriter::new(primary.clone(), install, sequence, child.0.id(), channel).unwrap();
    let app = Arc::new(App::new(primary, Arc::new(writer)));
    let path = if matches!(capture, Capture::Start | Capture::NextStart) {
        "/api/v1/push"
    } else {
        "/api/v1/write"
    };
    let (status, headers, body) = post(&app, path, capture).await;
    println!(
        "{capture:?} seq={sequence} {path} mode={mode} HTTP={status} {headers:?} body={body:?}"
    );
    assert_eq!(status, expected, "{capture:?} {mode}: {body:?}");
    let (floats, histograms) = capture.counts();
    let confirmed = status == StatusCode::NO_CONTENT;
    assert_eq!(
        app.c.samples.load(Ordering::Relaxed),
        if confirmed { floats + histograms } else { 0 }
    );
    if confirmed {
        assert!(body.is_empty());
    }
    for (key, count) in [
        ("x-prometheus-remote-write-samples-written", floats),
        ("x-prometheus-remote-write-histograms-written", histograms),
        ("x-prometheus-remote-write-exemplars-written", 0),
    ] {
        if confirmed && !matches!(capture, Capture::Rw1) {
            assert_eq!(
                headers.get(key).unwrap().to_str().unwrap(),
                count.to_string()
            );
        } else if !confirmed {
            assert!(headers.get(key).is_none_or(|value| value == "0"));
        }
    }

    drop(app);
    if mode == "crash_after_ack" {
        use std::os::unix::process::ExitStatusExt;
        order::wait_marker(root, "receipt-issued");
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
        fs::remove_file(root.join("receipt-issued")).unwrap();
    } else {
        child.finish();
        let marker = root.join("child-complete");
        assert_eq!(fs::read_to_string(&marker).unwrap(), mode);
        fs::remove_file(marker).unwrap();
    }
    body
}

#[derive(Debug, PartialEq)]
struct Disk {
    receipts: Vec<ReplicaReceipt>,
    next_lsn: u64,
}

fn inspect(
    root: &Path,
    install: Installation,
    role: ReplicaRole,
    writes: &[(u64, Capture)],
    checkpoint: bool,
) -> Disk {
    let path = root.join(if role == Primary {
        "primary"
    } else {
        "secondary"
    });
    let store = reopen(&path, install, role);
    let stats = store.stats();
    let mut expected: Vec<_> = writes
        .iter()
        .flat_map(|(_, capture)| capture.rows())
        .collect();
    let mut actual = Vec::new();
    // Every version consumes the budget, including a duplicate hidden by winner selection.
    let mut budget = ExportBudget::new(16, expected.len());
    store
        .export_with_start_timestamps_bounded(
            &[],
            i64::MIN,
            i64::MAX,
            &mut budget,
            |series, times, values, starts| {
                assert_eq!(times.len(), values.len());
                assert_eq!(times.len(), starts.len());
                let mut borrowed = vec![];
                series.labels(&mut borrowed);
                let mut labels: Labels = borrowed
                    .iter()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect();
                labels.sort_unstable();
                for ((&time, value), &start) in times.iter().zip(values).zip(starts) {
                    actual.push((labels.clone(), time, start, value.clone().into()));
                }
                Ok(())
            },
        )
        .unwrap();
    actual.sort_unstable_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    expected.sort_unstable_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    assert_eq!(actual, expected, "{role:?} typed rows");

    let wanted: Vec<_> = writes
        .iter()
        .map(|&(sequence, capture)| capture.batch(install, sequence))
        .collect();
    let receipts = store.replica_history(wanted[0]).unwrap();
    assert_eq!(
        receipts.iter().map(|r| r.batch).collect::<Vec<_>>(),
        wanted,
        "{role:?} receipts"
    );
    assert!(receipts.windows(2).all(|w| w[0].last_lsn < w[1].last_lsn));
    assert!(receipts.iter().all(|r| r.last_lsn < stats.durable_lsn));
    let history: Vec<_> = receipts
        .iter()
        .map(|r| (r.batch.key.sequence, r.last_lsn))
        .collect();
    println!(
        "{role:?} rows={} next_lsn={} durable_exclusive={} receipt (sequence, LSN)={history:?}",
        actual.len(),
        stats.next_lsn,
        stats.durable_lsn
    );
    if checkpoint {
        assert!(store.checkpoint().unwrap());
        let manifest = fs::read(path.join("MANIFEST")).unwrap();
        let manifest = hourwing_engine::manifest::Manifest::decode(&manifest).unwrap();
        assert_eq!(manifest.replica_receipts, receipts);
        assert!(receipts.iter().all(|r| r.last_lsn < manifest.replay_from));
    }
    Disk {
        receipts,
        next_lsn: stats.next_lsn,
    }
}

fn both(
    root: &Path,
    install: Installation,
    writes: &[(u64, Capture)],
    checkpoint: bool,
) -> [Disk; 2] {
    [Primary, Secondary].map(|role| inspect(root, install, role, writes, checkpoint))
}

#[tokio::test]
async fn captures_survive_wal_and_checkpoint_reopen_and_deduplicate_http_retry() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let install = enroll(root);
    let manifests = ["primary", "secondary"].map(|side| root.join(side).join("MANIFEST"));
    let initial = manifests.each_ref().map(|path| fs::read(path).unwrap());
    let writes = [(19, Capture::Rw1), (20, Capture::Rw2), (21, Capture::Start)];
    for (sequence, capture) in writes {
        write(
            root,
            install,
            sequence,
            capture,
            "crash_after_ack",
            StatusCode::NO_CONTENT,
        )
        .await;
    }
    assert_eq!(
        manifests.each_ref().map(|path| fs::read(path).unwrap()),
        initial
    );
    let wal = both(root, install, &writes, true);
    assert_eq!(both(root, install, &writes, false), wal);

    // Retry an interior receipt after the WAL's durable position has advanced past it.
    write(
        root,
        install,
        20,
        Capture::Rw2,
        "hit_manifest",
        StatusCode::NO_CONTENT,
    )
    .await;
    assert_eq!(both(root, install, &writes, false), wal);

    // An otherwise valid RW2 request with different points must be rejected at the same key.
    let conflict = write(
        root,
        install,
        20,
        Capture::NextStart,
        "peer_no_append",
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert!(String::from_utf8_lossy(&conflict).contains("different payload"));
    assert_eq!(both(root, install, &writes, false), wal);
}

#[tokio::test]
async fn one_sided_typed_write_has_no_http_ack_and_identical_retry_recovers_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let install = enroll(root);
    let seed = (19, Capture::Rw1);
    let interrupted = (20, Capture::Start);
    let next = (21, Capture::NextStart);
    write(
        root,
        install,
        seed.0,
        seed.1,
        "new_key",
        StatusCode::NO_CONTENT,
    )
    .await;
    let [primary_seed, secondary_seed] = both(root, install, &[seed], false);

    write(
        root,
        install,
        interrupted.0,
        interrupted.1,
        "discard_prepared",
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    let primary_pending = inspect(root, install, Primary, &[seed, interrupted], false);
    assert!(primary_pending.next_lsn > primary_seed.next_lsn);
    assert_eq!(primary_pending.receipts[0], primary_seed.receipts[0]);
    assert_eq!(
        inspect(root, install, Secondary, &[seed], false),
        secondary_seed
    );

    let blocked = write(
        root,
        install,
        next.0,
        next.1,
        "peer_no_append",
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert!(String::from_utf8_lossy(&blocked).contains("histories disagree"));
    assert_eq!(
        inspect(root, install, Primary, &[seed, interrupted], false),
        primary_pending
    );
    assert_eq!(
        inspect(root, install, Secondary, &[seed], false),
        secondary_seed
    );

    write(
        root,
        install,
        interrupted.0,
        interrupted.1,
        "new_key",
        StatusCode::NO_CONTENT,
    )
    .await;
    let [primary_repaired, secondary_repaired] = both(root, install, &[seed, interrupted], false);
    assert_eq!(primary_repaired, primary_pending);
    assert!(secondary_repaired.next_lsn > secondary_seed.next_lsn);
    assert_eq!(secondary_repaired.receipts[0], secondary_seed.receipts[0]);

    write(
        root,
        install,
        next.0,
        next.1,
        "new_key",
        StatusCode::NO_CONTENT,
    )
    .await;
    both(root, install, &[seed, interrupted, next], false);
}

// The two HTTP tests above run with cargo test alone. This separate acceptance
// uses the actual CLI built by the caller and checks the same rows and histories.
#[test]
#[ignore = "requires a freshly built hourwing-rf2-pair binary via HOURWING_RF2_PAIR_BIN"]
fn pair_cli_reopens_both_disks() {
    use serde_json::{json, Value};

    let cli =
        PathBuf::from(std::env::var_os("HOURWING_RF2_PAIR_BIN").expect("HOURWING_RF2_PAIR_BIN"));
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let install = installation(101, 202);
    let contract = root.join("contract");
    let [a, b] = [install.primary, install.secondary];
    fs::write(
        &contract,
        format!(
            "{} {} {} {} {} {} {} {}\n",
            install.stream,
            install.epoch,
            a.instance.node,
            a.instance.incarnation,
            a.store_id,
            b.instance.node,
            b.instance.incarnation,
            b.store_id
        ),
    )
    .unwrap();
    let command = |mode, side| {
        let mut cmd = Command::new(&cli);
        cmd.args(["ab", mode])
            .arg(root.join(side))
            .arg(&contract)
            .arg("-");
        cmd
    };
    for (mode, side) in [
        ("create-primary", "primary"),
        ("create-secondary", "secondary"),
    ] {
        let output = command(mode, side).output().unwrap();
        assert!(output.status.success(), "{mode}: {output:?}");
    }

    let append = |sequence: u64, capture: Capture, expect_success| -> Option<Value> {
        let (primary_fd, secondary_fd) = UnixStream::pair().unwrap();
        let secondary = command("secondary", "secondary")
            .stdin(Stdio::from(OwnedFd::from(secondary_fd)))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mode = if matches!(capture, Capture::Rw1) {
            "append"
        } else {
            "append-v2"
        };
        let payload = root.join("request.pb");
        fs::write(&payload, capture.protobuf()).unwrap();
        let primary = command(mode, "primary")
            .arg(sequence.to_string())
            .arg(payload)
            .stdin(Stdio::from(OwnedFd::from(primary_fd)))
            .output()
            .unwrap();
        let secondary = secondary.wait_with_output().unwrap();
        println!(
            "pair CLI {mode} seq={sequence} capture={capture:?} primary={} stdout={} stderr={} secondary={} stderr={}",
            primary.status, String::from_utf8_lossy(&primary.stdout).trim(),
            String::from_utf8_lossy(&primary.stderr).trim(), secondary.status,
            String::from_utf8_lossy(&secondary.stderr).trim(),
        );
        assert_eq!(primary.status.success(), expect_success, "{primary:?}");
        assert_eq!(secondary.status.success(), expect_success, "{secondary:?}");
        if expect_success {
            Some(serde_json::from_slice(&primary.stdout).unwrap())
        } else {
            assert!(primary.stdout.is_empty());
            assert!(String::from_utf8_lossy(&primary.stderr).contains("different payload"));
            None
        }
    };

    let writes = [(19, Capture::Rw1), (20, Capture::Rw2), (21, Capture::Start)];
    let outcomes = writes.map(|(sequence, capture)| append(sequence, capture, true).unwrap());
    let cold = both(root, install, &writes, false);
    for (index, (sequence, capture)) in writes.into_iter().enumerate() {
        let digest = capture.batch(install, sequence).digest;
        let digest: String = digest
            .into_iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let pair = [a, b]
            .into_iter()
            .zip(&cold)
            .map(|(member, disk)| {
                let last = disk.receipts[index].last_lsn;
                json!({
                    "node": member.instance.node,
                    "incarnation": member.instance.incarnation,
                    "store_id": member.store_id,
                    "last_lsn": last,
                    "durable_exclusive": last + 1,
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            outcomes[index],
            json!({
                "stream": STREAM,
                "epoch": EPOCH,
                "sequence": sequence,
                "sha256": digest,
                "receipts": pair,
            })
        );
    }
    assert_eq!(append(20, Capture::Rw2, true).unwrap(), outcomes[1]);
    assert!(append(20, Capture::NextStart, false).is_none());
    assert_eq!(both(root, install, &writes, false), cold);
}
