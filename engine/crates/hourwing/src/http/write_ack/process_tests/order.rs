//! Fixed placement, two real directories, forced scheduling and a wire-visible HTTP result.
use super::*;
use bytes::Bytes;
use hourwing_engine::replica_batch::{ReplicaBatch, ReplicaKey, MAX_REPLICA_RECEIPTS};
use http_body_util::Full;
use hyper::Request;
use std::os::unix::net::UnixListener;
use std::sync::atomic::Ordering;

const LABELS: &[(&[u8], &[u8])] = &[(b"__name__", b"replica_smoke"), (b"job", b"test")];
const MULTI: &str = "http::write_ack::process_tests::order::multi_connection_child";

fn rows(store: &Store<RealFs>) -> Vec<(i64, u64)> {
    let mut rows = Vec::new();
    let metric = hourwing_engine::query::parse_selector(r#"{__name__="replica_smoke"}"#).unwrap();
    store
        .export(&metric, i64::MIN, i64::MAX, |s, ts, values| {
            let mut labels = Vec::new();
            s.labels(&mut labels);
            assert_eq!(&labels[..], LABELS);
            rows.extend(ts.iter().copied().zip(values.iter().map(|v| v.to_bits())));
            Ok(())
        })
        .unwrap();
    rows
}

fn point(value: f64) -> Vec<(i64, u64)> {
    vec![(TIME, value.to_bits())]
}

fn app(
    local: Arc<Store<RealFs>>,
    install: Installation,
    seq: u64,
    pid: u32,
    socket: UnixStream,
) -> Arc<App<SupervisedWriter>> {
    let writer = SupervisedWriter::new(local.clone(), install, seq, pid, socket).unwrap();
    Arc::new(App::new(local, Arc::new(writer)))
}

async fn send(app: &Arc<App<SupervisedWriter>>, value: f64) -> StatusCode {
    post_sample(app, LABELS, TIME, value).await.0
}

async fn isolated(app: &Arc<App<SupervisedWriter>>) {
    for (method, uri) in [
        ("GET", "/api/v1/export"),
        ("GET", "/api/v1/labels"),
        ("GET", "/api/v1/series/count"),
        ("GET", "/api/v1/metadata"),
        ("GET", "/api/v1/status/tsdb"),
        ("GET", "/api/v1/status/tsdb/blocks"),
        ("POST", "/api/v1/read"),
        ("GET", "/internal/checkpoint"),
        ("GET", "/health"),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .header("host", "hourwing")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let (code, _) = crate::http::owned_query_routes::request(app, req).await;
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE, "{uri}");
    }
}

pub(super) fn wait_marker(root: &Path, name: &str) {
    let deadline = Instant::now() + WAIT;
    while !root.join(name).exists() {
        assert!(Instant::now() < deadline, "missing {name}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

// The listener exists only in this test child's temporary directory. It allows two connections
// to the very same locked secondary Store, including while A is deliberately stopped.
#[test]
#[ignore = "only a test supervisor supplies the temporary directory and enrolled primary"]
fn multi_connection_child() {
    let root = PathBuf::from(std::env::var_os("HOURWING_TEST_DATA").unwrap());
    let install = child_installation();
    let peer = Arc::new(reopen(&root.join("secondary"), install, Secondary));
    let delay_receipt = std::env::var("HOURWING_TEST_PAUSE").unwrap() == "receipt";
    let listener = UnixListener::bind(root.join("worker.sock")).unwrap();
    fs::write(root.join("listening"), []).unwrap();
    std::thread::scope(|scope| {
        for i in 0..4 {
            let (socket, _) = listener.accept().unwrap();
            let store = peer.clone();
            let root = &root;
            scope.spawn(move || {
                let result = ReplicaSession::accept(socket, install, &store).and_then(|session| {
                    let staged = session.read_append()?;
                    if i == 0 && !delay_receipt {
                        fs::write(root.join("a-staged"), []).unwrap();
                        wait_marker(root, "release-a");
                    }
                    staged.persist_and_reply()
                });
                if i == 1 {
                    assert!(result.is_err(), "B reached the peer while A was held");
                    if delay_receipt {
                        assert_eq!(rows(&store), point(11.0));
                    } else {
                        assert!(rows(&store).is_empty());
                    }
                    fs::write(root.join("b-refused"), []).unwrap();
                } else {
                    result.unwrap();
                }
            });
        }
    });
    assert_eq!(rows(&peer), point(22.0));
    peer.close().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn separate_connections_cannot_ack_inverted_same_point_writes() {
    competing_connections(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_connection_is_refused_while_synced_receipt_is_in_transit() {
    competing_connections(true).await;
}

async fn competing_connections(delay_receipt: bool) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let install = enroll(root);
    let local = Arc::new(reopen(&root.join("primary"), install, Primary));
    let log_path = root.join("multi.log");
    let log = fs::File::create(&log_path).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            MULTI,
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env_clear()
        .env("HOURWING_TEST_DATA", root)
        .env(
            "HOURWING_TEST_PRIMARY",
            install.primary.store_id.to_string(),
        )
        .env(
            "HOURWING_TEST_SECONDARY",
            install.secondary.store_id.to_string(),
        )
        .env(
            "HOURWING_TEST_PAUSE",
            if delay_receipt { "receipt" } else { "append" },
        )
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    let mut child = Worker(child, log_path);
    wait_marker(root, "listening");
    let pid = child.0.id();
    let connect = |seq| {
        app(
            local.clone(),
            install,
            seq,
            pid,
            UnixStream::connect(root.join("worker.sock")).unwrap(),
        )
    };
    let (a, mut gate) = if delay_receipt {
        let (socket, gate) =
            windows::ReplyGate::new(UnixStream::connect(root.join("worker.sock")).unwrap());
        (app(local.clone(), install, 19, pid, socket), Some(gate))
    } else {
        (connect(19), None)
    };
    let task = tokio::spawn({
        let a = a.clone();
        async move { send(&a, 11.0).await }
    });
    let held = if let Some(gate) = gate.as_mut() {
        gate.forward_hello();
        let ready = gate.read_ready();
        gate.forward(&ready);
        Some(gate.read_receipt(install, 19, 11.0))
    } else {
        wait_marker(root, "a-staged");
        None
    };
    assert!(!task.is_finished());
    let next = local.stats().next_lsn;
    // B's remote thread is free to commit before A if a per-writer lock accidentally admits it.
    let b = connect(20);
    assert_eq!(send(&b, 22.0).await, StatusCode::SERVICE_UNAVAILABLE);
    wait_marker(root, "b-refused");
    assert_eq!(b.c.samples.load(Ordering::Relaxed), 0);
    assert_eq!(local.stats().next_lsn, next);
    assert_eq!(rows(&local), point(11.0)); // privileged inspection of the unconfirmed local tail
    isolated(&a).await;
    assert_eq!(a.c.samples.load(Ordering::Relaxed), 0);
    assert!(!task.is_finished());
    if let (Some(gate), Some(bytes)) = (gate.as_mut(), held) {
        gate.forward(&bytes);
    } else {
        fs::write(root.join("release-a"), []).unwrap();
    }
    assert_eq!(task.await.unwrap(), StatusCode::NO_CONTENT);
    if let Some(gate) = gate {
        gate.finish();
    }
    assert_eq!(a.c.samples.load(Ordering::Relaxed), 1);
    let b_retry = connect(20);
    assert_eq!(send(&b_retry, 22.0).await, StatusCode::NO_CONTENT);
    assert_eq!(b_retry.c.samples.load(Ordering::Relaxed), 1);
    let end = local.stats().next_lsn;
    let a_retry = connect(19);
    assert_eq!(send(&a_retry, 11.0).await, StatusCode::NO_CONTENT);
    assert_eq!(a_retry.c.samples.load(Ordering::Relaxed), 1);
    assert_eq!(local.stats().next_lsn, end);
    assert_eq!(rows(&local), point(22.0));
    child.finish();
    local.close().unwrap();
    drop((a, b, b_retry, a_retry, local));
    for (side, role) in [("primary", Primary), ("secondary", Secondary)] {
        let cold = reopen(&root.join(side), install, role);
        assert_eq!(rows(&cold), point(22.0), "{side}");
    }
}

fn seed(store: &Store<RealFs>, install: Installation, sequence: u64, value: f64) -> u64 {
    let mut raw = Vec::new();
    hourwing_remote::encode_series(
        &mut raw,
        LABELS,
        &[hourwing_remote::Sample {
            timestamp: TIME,
            value,
        }],
    );
    let batch = ReplicaBatch {
        key: ReplicaKey {
            stream: STREAM,
            epoch: EPOCH,
            primary: install.primary.into(),
            secondary: install.secondary.into(),
            sequence,
        },
        digest: Sha256::digest(&raw).into(),
    };
    store
        .ingest_replica(&mut hourwing::decode_batch(&raw).unwrap(), batch)
        .unwrap()
}

#[tokio::test]
async fn asymmetric_histories_reject_before_primary_append_even_after_reopen() {
    for scenario in ["conflict", "capacity", "reversed"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let install = enroll(root);
        let local = reopen(&root.join("primary"), install, Primary);
        let peer = reopen(&root.join("secondary"), install, Secondary);
        local.wait_durable(seed(&local, install, 1, 5.0)).unwrap();
        let seq = match scenario {
            "conflict" => {
                seed(&peer, install, 1, 5.0);
                peer.wait_durable(seed(&peer, install, 19, 42.0)).unwrap();
                19
            }
            "capacity" => {
                let mut last = seed(&peer, install, 1, 5.0);
                for n in 2..=MAX_REPLICA_RECEIPTS as u64 {
                    last = seed(&peer, install, n, 42.0);
                }
                peer.wait_durable(last).unwrap();
                MAX_REPLICA_RECEIPTS as u64 + 1
            }
            "reversed" => {
                // Same two keys, exact same payloads, opposite historical WAL orders.
                local.wait_durable(seed(&local, install, 2, 42.0)).unwrap();
                seed(&peer, install, 2, 42.0);
                peer.wait_durable(seed(&peer, install, 1, 5.0)).unwrap();
                19
            }
            _ => unreachable!(),
        };
        let before = rows(&local);
        let peer_before = rows(&peer);
        assert_ne!(before, peer_before);
        local.close().unwrap();
        peer.close().unwrap();
        drop((local, peer));
        for _ in 0..2 {
            let local = Arc::new(reopen(&root.join("primary"), install, Primary));
            let next = local.stats().next_lsn;
            let (mut child, sock) = spawn_worker(root, "preflight_rejected", install);
            let endpoint = app(local.clone(), install, seq, child.0.id(), sock);
            isolated(&endpoint).await;
            assert_eq!(
                send(&endpoint, 99.0).await,
                StatusCode::SERVICE_UNAVAILABLE,
                "{scenario}"
            );
            assert_eq!(endpoint.c.samples.load(Ordering::Relaxed), 0);
            assert_eq!(local.stats().next_lsn, next);
            assert_eq!(rows(&local), before);
            isolated(&endpoint).await;
            child.finish();
            assert_eq!(
                fs::read_to_string(root.join("child-complete")).unwrap(),
                "preflight_rejected"
            );
            let cold = reopen(&root.join("secondary"), install, Secondary);
            assert_eq!(rows(&cold), peer_before);
        }
    }
}

// A real pre-enrollment disk can contain unkeyed history. Matching its local ID, scope and
// epoch still cannot authorize enrollment. Preserve both histories across repeated rejection.
#[tokio::test]
async fn legacy_secondary_with_unkeyed_history_is_refused_before_hello() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let path = root.join("secondary");
    let open_legacy =
        || Store::open_stream(RealFs::default(), &path, config(), STREAM, EPOCH).unwrap();
    let legacy = open_legacy();
    let install = installation(101, legacy.store_id());
    let mut batch = hourwing_engine::store::Batch::default();
    batch.push_series(LABELS.iter().copied(), [(TIME, 42.0)]);
    let last = legacy
        .ingest_stream(&mut batch, STREAM, EPOCH)
        .unwrap()
        .unwrap();
    legacy.wait_durable(last).unwrap();
    legacy.close().unwrap();
    drop(legacy);
    let manifest = fs::read(path.join("MANIFEST")).unwrap();
    provision(&root.join("primary"), install, Primary);
    let local = Arc::new(reopen(&root.join("primary"), install, Primary));
    local.wait_durable(seed(&local, install, 1, 5.0)).unwrap();
    let before = local.stats().next_lsn;
    for _ in 0..2 {
        let (mut child, sock) = spawn_worker(root, "legacy_disk", install);
        let ep = app(local.clone(), install, 19, child.0.id(), sock);
        isolated(&ep).await;
        assert_eq!(send(&ep, 99.0).await, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(ep.c.samples.load(Ordering::Relaxed), 0);
        child.finish();
        assert_eq!(local.stats().next_lsn, before);
        assert_eq!(rows(&local), point(5.0));
        assert_eq!(fs::read(path.join("MANIFEST")).unwrap(), manifest);
    }
    assert_eq!(rows(&open_legacy()), point(42.0));
}

#[tokio::test]
async fn uncertain_tail_blocks_unrelated_writes_until_exact_repair() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let install = enroll(root);
    let mut original_end = None;
    for (mode, seq, value, expected) in [
        (
            "discard_prepared",
            19,
            11.0,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            "preflight_rejected",
            20,
            22.0,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        ("new_key", 19, 11.0, StatusCode::NO_CONTENT),
        ("new_key", 20, 22.0, StatusCode::NO_CONTENT),
    ] {
        let local = Arc::new(reopen(&root.join("primary"), install, Primary));
        let (mut child, channel) = spawn_worker(root, mode, install);
        let endpoint = app(local.clone(), install, seq, child.0.id(), channel);
        isolated(&endpoint).await;
        assert_eq!(send(&endpoint, value).await, expected);
        assert_eq!(
            endpoint.c.samples.load(Ordering::Relaxed),
            u64::from(expected == StatusCode::NO_CONTENT)
        );
        child.finish();
        let secondary = reopen(&root.join("secondary"), install, Secondary);
        if expected == StatusCode::SERVICE_UNAVAILABLE {
            assert_eq!(rows(&local), point(11.0));
            assert!(rows(&secondary).is_empty());
        } else {
            assert_eq!(rows(&local), point(value));
            assert_eq!(rows(&secondary), point(value));
        }
        let next = local.stats().next_lsn;
        if mode == "discard_prepared" {
            original_end = Some(next);
        } else if seq == 19 || expected == StatusCode::SERVICE_UNAVAILABLE {
            assert_eq!(Some(next), original_end);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_confirmation_pins_the_primary_until_exchange_finishes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let install = enroll(root);
    let (mut child, endpoint) = setup(root, "hold", install);
    let writer = endpoint.writer.clone();
    drop(endpoint);
    let mut raw = Vec::new();
    hourwing_remote::encode_series(
        &mut raw,
        LABELS,
        &[hourwing_remote::Sample {
            timestamp: TIME,
            value: 11.0,
        }],
    );
    let pending = writer.append(&raw).unwrap();
    let task = tokio::spawn(async move { writer.confirm(pending).await });
    wait_marker(root, "ready");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let path = root.join("primary");
    let try_open = || {
        Store::open_replica(
            RealFs::default(),
            &path,
            config(),
            install.enrollment(Primary),
        )
    };
    assert!(
        try_open().is_err(),
        "detached exchange released its primary directory early"
    );
    fs::write(root.join("release"), []).unwrap();
    child.finish();
    let until = Instant::now() + WAIT;
    let local = loop {
        if let Ok(opened) = try_open() {
            break opened;
        }
        assert!(
            Instant::now() < until,
            "worker retained the directory after completion"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(rows(&local), point(11.0));
    assert_eq!(
        rows(&reopen(&root.join("secondary"), install, Secondary)),
        point(11.0)
    );
}

#[test]
fn stale_receiver_preparation_cannot_append_after_a_different_batch() {
    let temp = tempfile::tempdir().unwrap();
    let install = enroll(temp.path());
    let peer = reopen(&temp.path().join("secondary"), install, Secondary);
    let mut raw = Vec::new();
    hourwing_remote::encode_series(
        &mut raw,
        LABELS,
        &[hourwing_remote::Sample {
            timestamp: TIME,
            value: 11.0,
        }],
    );
    let waiting = ReplicaBatch {
        key: ReplicaKey {
            stream: STREAM,
            epoch: EPOCH,
            primary: install.primary.into(),
            secondary: install.secondary.into(),
            sequence: 19,
        },
        digest: Sha256::digest(&raw).into(),
    };
    let observed = peer.replica_history(waiting).unwrap().len();
    peer.wait_durable(seed(&peer, install, 20, 22.0)).unwrap();
    let next = peer.stats().next_lsn;
    assert!(
        matches!(peer.ingest_prepared_replica(&mut hourwing::decode_batch(&raw).unwrap(),waiting,observed),
        Err(hourwing_engine::Error::Failed(ref why)) if why.contains("history changed"))
    );
    assert_eq!(peer.stats().next_lsn, next);
    assert_eq!(rows(&peer), point(22.0));
}

mod windows;
