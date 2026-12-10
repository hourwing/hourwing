//! The supervisor passes only a private, connected socket to the separately exec'd worker.
//! The child's enrollment is bootstrap input, separate from the append frame.
use crate::http::{owned_query_routes::post_sample, App};
use hourwing::receipts::Instance;
use hourwing::replica::{Installation, Member, ReplicaSession, SupervisedWriter};
use hourwing_engine::store::{
    ReplicaRole::{self, Primary, Secondary},
    Store, StoreConfig,
};
use hourwing_faultfs::{Action, FaultFs, Op, PathMatch, RealFs, Rule};
use hyper::StatusCode;
use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::fs;
use std::io::{Read, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const STREAM: u32 = 3;
const EPOCH: u64 = 7;
const TIME: i64 = 1_730_000_000_123;
const WAIT: Duration = Duration::from_secs(8);
const CHILD: &str = "http::write_ack::process_tests::replica_child";

fn config() -> StoreConfig {
    StoreConfig {
        background: false,
        ..StoreConfig::default()
    }
}

fn reopen(path: &Path, install: Installation, role: ReplicaRole) -> Store<RealFs> {
    Store::open_replica(RealFs::default(), path, config(), install.enrollment(role)).unwrap()
}

fn provision(path: &Path, install: Installation, role: ReplicaRole) {
    Store::create_replica(RealFs::default(), path, config(), install.enrollment(role))
        .unwrap()
        .close()
        .unwrap();
}

fn child_installation() -> Installation {
    installation(
        std::env::var("HOURWING_TEST_PRIMARY")
            .unwrap()
            .parse()
            .unwrap(),
        std::env::var("HOURWING_TEST_SECONDARY")
            .unwrap()
            .parse()
            .unwrap(),
    )
}

fn installation(primary: u64, secondary: u64) -> Installation {
    Installation {
        stream: STREAM,
        epoch: EPOCH,
        primary: Member {
            instance: Instance {
                node: 11,
                incarnation: 2,
            },
            store_id: primary,
        },
        secondary: Member {
            instance: Instance {
                node: 22,
                incarnation: 4,
            },
            store_id: secondary,
        },
    }
}

struct Worker(Child, PathBuf);

impl Worker {
    fn finish(&mut self) {
        let until = Instant::now() + WAIT;
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "replica child: {status}: {}",
                    fs::read_to_string(&self.1).unwrap_or_default()
                );
                return;
            }
            assert!(Instant::now() < until, "worker did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "explicit supervisor supplies inherited socket and disposable Store"]
fn replica_child() {
    let root = PathBuf::from(std::env::var_os("HOURWING_TEST_DATA").unwrap());
    let mode = std::env::var("HOURWING_TEST_MODE").unwrap();
    let mut installed = child_installation();
    if mode == "other_node" {
        installed.secondary.instance.node += 1;
    }
    let path = if mode == "disk" {
        root.join("replacement")
    } else {
        root.join("secondary")
    };
    let wrong_disk_contract = matches!(mode.as_str(), "disk" | "other_node" | "legacy_disk");
    let rules = if wrong_disk_contract {
        vec![Rule::once(
            Op::ReadDir,
            PathMatch::Exact(path.join("wal")),
            Action::Eio,
        )]
    } else if mode == "sync" {
        vec![Rule {
            nth: Some(2),
            ..Rule::once(
                Op::SyncData,
                PathMatch::Prefix(path.join("wal")),
                Action::SyncFailure,
            )
        }]
    } else {
        vec![]
    };
    let fsys = FaultFs::new(RealFs::default(), 7, rules).unwrap();
    let opened = Store::open_replica(
        fsys.clone(),
        &path,
        config(),
        installed.enrollment(Secondary),
    );
    if wrong_disk_contract {
        assert!(
            matches!(opened, Err(hourwing_engine::Error::Invalid(ref why)) if why.contains("preregistered contract"))
        );
        assert!(
            fsys.faults().is_empty(),
            "membership rejection reached WAL inventory"
        );
        // The child closes its inherited descriptor without creating a wire session.
        fs::write(root.join("child-complete"), mode).unwrap();
        return;
    }
    let store = Arc::new(opened.unwrap());
    let before = store.stats().next_lsn;
    let sock = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned().unwrap());
    if mode == "fence_kill" {
        store.fence_stream(STREAM, EPOCH + (1 << 32)).unwrap();
        assert_eq!(store.stats().next_lsn, before + 1);
        assert!(store.stats().durable_lsn > before);
        park_after_sync(&root, "fence-durable", before);
    }
    let lost_reply =
        matches!(mode.as_str(), "lost_reply" | "lost_kill").then(|| sock.try_clone().unwrap());
    let fence_arrival = (mode == "fence_after_ready").then(|| {
        let store = store.clone();
        let root = root.clone();
        std::thread::spawn(move || {
            order::wait_marker(&root, "ready-observed");
            store.fence_stream(STREAM, EPOCH + (1u64 << 32)).unwrap();
            assert_eq!(store.stats().next_lsn, before + 1);
            assert!(store.stats().durable_lsn > before);
            fs::write(root.join("fence-synced"), []).unwrap();
        })
    });
    let result = ReplicaSession::accept(sock, installed, &store).and_then(|session| {
        let staged = session.read_append()?;
        if mode == "fence_after_ready" {
            fs::write(root.join("old-append-staged"), []).unwrap();
            order::wait_marker(&root, "fence-synced");
        }
        assert_eq!(
            store.stats().next_lsn,
            before + u64::from(mode == "fence_after_ready"),
            "staging the frame must not write the WAL"
        );
        if matches!(mode.as_str(), "hold" | "revoke" | "primary_fenced") {
            fs::write(root.join("ready"), b"").unwrap();
            let until = Instant::now() + WAIT;
            while !root.join("release").exists() {
                assert!(
                    Instant::now() < until,
                    "supervisor failed to release replica"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        if let Some(fd) = lost_reply {
            fd.shutdown(std::net::Shutdown::Write).unwrap();
        }
        if mode == "discard_prepared" {
            return Err(hourwing_engine::Error::Failed(
                "injected disconnect before replica WAL".into(),
            ));
        }
        staged.persist_and_reply()
    });
    if let Some(fence) = fence_arrival {
        fence.join().unwrap();
    }
    match mode.as_str() {
        "fence_after_ready" => {
            assert!(
                matches!(result, Err(hourwing_engine::Error::Failed(ref message)) if message.contains("epoch"))
            );
            assert_eq!(
                store.stats().next_lsn,
                before + 1,
                "fence is the only new WAL frame"
            );
        }
        "crash_after_ack" => {
            result.unwrap();
            let stats = store.stats();
            assert!(stats.durable_lsn > before);
            fs::write(
                root.join("receipt.tmp"),
                format!(
                    "pid={} store={} epoch={} stream={} durable_exclusive={}\n",
                    std::process::id(),
                    store.store_id(),
                    EPOCH,
                    STREAM,
                    stats.durable_lsn
                ),
            )
            .unwrap();
            fs::rename(root.join("receipt.tmp"), root.join("receipt-issued")).unwrap();
            // The controller must kill this worker before a clean close or checkpoint.
            std::thread::sleep(Duration::from_secs(30));
            panic!("supervisor did not kill the disposable worker");
        }
        "hold" | "revoke" | "primary_fenced" => {
            result.unwrap();
            assert!(store.stats().durable_lsn > before);
            store.close().unwrap();
        }
        "lost_reply" => {
            assert!(result.is_err());
            assert!(store.stats().durable_lsn > before);
            assert!(fsys.faults().is_empty());
        }
        "lost_kill" => {
            assert!(result.is_err());
            let end = store.stats().next_lsn;
            assert!(end > before && store.stats().durable_lsn == end);
            park_after_sync(&root, "lost-durable", end - 1);
        }
        "new_key" => {
            result.unwrap();
            assert!(store.stats().durable_lsn > before);
        }
        "hit_wal" | "hit_manifest" => {
            result.unwrap();
            assert_eq!(store.stats().next_lsn, before);
            if mode == "hit_wal" {
                assert!(store.checkpoint().unwrap());
            }
        }
        "conflict" => {
            assert!(
                matches!(result, Err(hourwing_engine::Error::Failed(ref message)) if message.contains("different payload"))
            );
            assert_eq!(store.stats().next_lsn, before);
        }
        "peer_no_append" | "fenced_hit" => {
            if mode == "fenced_hit" {
                assert!(
                    matches!(result, Err(hourwing_engine::Error::Failed(ref message)) if message.contains("epoch"))
                );
            } else {
                assert!(matches!(result, Err(hourwing_engine::Error::Io(_))));
            }
            assert_eq!(store.stats().next_lsn, before);
        }
        "preflight_rejected" | "discard_prepared" => {
            assert!(result.is_err());
            assert_eq!(store.stats().next_lsn, before);
        }
        "sync" => {
            assert!(result.is_err());
            let faults = fsys.faults();
            assert_eq!(faults.len(), 1);
            assert_eq!(faults[0].op, Op::SyncData);
            assert!(matches!(faults[0].action, Action::SyncFailure));
            assert!(faults[0].path.starts_with(path.join("wal")));
            assert_eq!(store.stats().durable_lsn, before);
        }
        "old_epoch" => {
            assert!(result.is_err());
            assert_eq!(store.stats().next_lsn, before);
        }
        _ => panic!("unrecognized mode"),
    }
    fs::write(root.join("child-complete"), mode).unwrap();
}

fn setup(root: &Path, mode: &str, enrolled: Installation) -> (Worker, Arc<App<SupervisedWriter>>) {
    let local = Arc::new(reopen(&root.join("primary"), enrolled, Primary));
    if mode == "old_epoch" {
        let peer = reopen(&root.join("secondary"), enrolled, Secondary);
        peer.fence_stream(STREAM, EPOCH + (1 << 32)).unwrap();
        peer.close().unwrap();
    }
    if mode == "disk" {
        let mut replacement = enrolled;
        replacement.secondary.store_id = 303;
        assert_ne!(enrolled.secondary.store_id, replacement.secondary.store_id);
        provision(&root.join("replacement"), replacement, Secondary);
    }
    let (child, client) = spawn_worker(root, mode, enrolled);
    let writer = SupervisedWriter::new(local.clone(), enrolled, 19, child.0.id(), client).unwrap();
    (child, Arc::new(App::new(local, Arc::new(writer))))
}

fn spawn_worker(root: &Path, mode: &str, enrolled: Installation) -> (Worker, UnixStream) {
    let (client, private_fd) = UnixStream::pair().unwrap();
    let worker_log = fs::File::create(root.join("worker.log")).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            CHILD,
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .stdout(Stdio::from(worker_log.try_clone().unwrap()))
        .stderr(Stdio::from(worker_log))
        .env_clear()
        .env("HOURWING_TEST_DATA", root)
        .env("HOURWING_TEST_MODE", mode)
        .env(
            "HOURWING_TEST_PRIMARY",
            enrolled.primary.store_id.to_string(),
        )
        .env(
            "HOURWING_TEST_SECONDARY",
            enrolled.secondary.store_id.to_string(),
        )
        .stdin(Stdio::from(OwnedFd::from(private_fd)))
        .spawn()
        .unwrap();
    (Worker(child, root.join("worker.log")), client)
}

// Test-only synchronization. The dedicated worker cannot return to Store::close.
fn park_after_sync(root: &Path, marker: &str, lsn: u64) -> ! {
    fs::write(root.join("durable.tmp"), lsn.to_string()).unwrap();
    fs::rename(root.join("durable.tmp"), root.join(marker)).unwrap();
    std::thread::sleep(Duration::from_secs(30));
    panic!("supervisor did not kill the worker");
}

fn kill_after_sync(child: &mut Worker, marker: &Path) -> u64 {
    use std::os::unix::process::ExitStatusExt;
    let until = Instant::now() + WAIT;
    while !marker.exists() {
        assert!(
            Instant::now() < until && child.0.try_wait().unwrap().is_none(),
            "missing durable marker"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let original = fs::read_to_string(marker).unwrap().parse().unwrap();
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
    original
}

// Independent wire probe to inspect the original LSN, which HTTP intentionally does not expose.
// Every request gets a newly exec'd receiver and the same enrolled store.
fn probe(
    root: &Path,
    mode: &str,
    install: Installation,
    sequence: u64,
    value: f64,
) -> Option<(u64, u64)> {
    let (mut child, mut fd) = spawn_worker(root, mode, install);
    fd.set_read_timeout(Some(WAIT)).unwrap();
    fd.set_write_timeout(Some(WAIT)).unwrap();
    let mut tag = [0; 8];
    fd.read_exact(&mut tag).unwrap();
    assert_eq!(&tag, b"CDBHEL02");
    let members = [
        u64::from(STREAM),
        EPOCH,
        11,
        2,
        install.primary.store_id,
        22,
        4,
        install.secondary.store_id,
    ];
    for expected in members.into_iter().chain([u64::from(child.0.id())]) {
        let mut word = [0; 8];
        fd.read_exact(&mut word).unwrap();
        assert_eq!(u64::from_be_bytes(word), expected);
    }
    let mut raw = Vec::new();
    let labels: &[(&[u8], &[u8])] = &[(b"__name__", b"replica_smoke"), (b"job", b"test")];
    hourwing_remote::encode_series(
        &mut raw,
        labels,
        &[hourwing_remote::Sample {
            timestamp: TIME,
            value,
        }],
    );
    let digest = Sha256::digest(&raw);
    fd.write_all(b"CDBPRE02").unwrap();
    fd.write_all(&sequence.to_be_bytes()).unwrap();
    fd.write_all(&digest).unwrap();
    if matches!(mode, "conflict" | "fenced_hit") {
        let mut rejected = Vec::new();
        fd.read_to_end(&mut rejected).unwrap();
        child.finish();
        assert_eq!(
            fs::read_to_string(root.join("child-complete")).unwrap(),
            mode
        );
        assert!(rejected.is_empty());
        return None;
    }
    fd.read_exact(&mut tag).unwrap();
    assert_eq!(&tag, b"CDBRDY02");
    let mut basis = [0; 32];
    fd.read_exact(&mut basis).unwrap();
    fd.write_all(b"CDBAPP02").unwrap();
    fd.write_all(&basis).unwrap();
    for w in members.into_iter().chain([sequence, raw.len() as u64]) {
        fd.write_all(&w.to_be_bytes()).unwrap();
    }
    fd.write_all(&digest).unwrap();
    fd.write_all(&raw).unwrap();
    let mut response = Vec::new();
    fd.read_to_end(&mut response).unwrap();
    child.finish();
    assert_eq!(
        fs::read_to_string(root.join("child-complete")).unwrap(),
        mode
    );
    if response.is_empty() {
        return None;
    }
    assert_eq!(response.len(), 8 + 8 * 8 + 32);
    assert_eq!(&response[..8], b"CDBACK01");
    let words: Vec<_> = response[8..72]
        .chunks_exact(8)
        .map(|b| u64::from_be_bytes(b.try_into().unwrap()))
        .collect();
    assert_eq!(
        words[..6],
        [
            22,
            4,
            install.secondary.store_id,
            u64::from(STREAM),
            EPOCH,
            sequence
        ]
    );
    assert_eq!(&response[72..], &digest[..]);
    Some((words[6], words[7]))
}

fn enroll(root: &Path) -> Installation {
    // The supervisor allocates both identities before either member initializes its disk.
    let install = installation(101, 202);
    provision(&root.join("primary"), install, Primary);
    provision(&root.join("secondary"), install, Secondary);
    install
}

#[tokio::test]
async fn lost_reply_reopen_reuses_original_receipt_and_rejects_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let install = enroll(root);
    let manifest = root.join("secondary/MANIFEST");
    let prior = fs::read(&manifest).unwrap();
    let (mut child, app) = setup(root, "lost_kill", install);
    assert_eq!(one_request(&app).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(app.c.samples.load(std::sync::atomic::Ordering::Relaxed), 0);
    let original = kill_after_sync(&mut child, &root.join("lost-durable"));
    let first_primary_end = app.store.stats().next_lsn;
    drop(app);
    assert_eq!(fs::read(&manifest).unwrap(), prior);
    let wal = root.join("secondary/wal");
    let segment = fs::read_dir(&wal)
        .unwrap()
        .map(|e| e.unwrap().path())
        .max()
        .unwrap();
    assert!(fs::metadata(&segment).unwrap().len() > hourwing_engine::wal::HEADER_LEN as u64);
    // Advance the watermarks so replaying today's high water cannot pass as the old receipt.
    let other = probe(root, "new_key", install, 20, -0.0).unwrap();
    assert!(other.0 > original && other.1 > original + 1);
    assert_eq!(fs::read(&manifest).unwrap(), prior);
    let receipt = Some((original, original + 1));
    assert_eq!(probe(root, "hit_wal", install, 19, -0.0), receipt);
    assert!(
        !segment.exists(),
        "the segment containing the original frame must be reclaimed"
    );
    let checkpoint =
        hourwing_engine::manifest::Manifest::decode(&fs::read(&manifest).unwrap()).unwrap();
    assert!(checkpoint.replay_from > other.0);
    assert_eq!(checkpoint.replica_receipts.len(), 2);
    assert_eq!(probe(root, "hit_manifest", install, 19, -0.0), receipt);
    assert_eq!(probe(root, "conflict", install, 19, 42.0), None);
    // The low-level probe advanced only the receiver. Reconcile exactly that trailing
    // proposal before presenting an unrelated historical retry through the HTTP writer.
    let primary_end = {
        let local = Arc::new(reopen(&root.join("primary"), install, Primary));
        let (mut worker, channel) = spawn_worker(root, "hit_manifest", install);
        let writer =
            SupervisedWriter::new(local.clone(), install, 20, worker.0.id(), channel).unwrap();
        let app = Arc::new(App::new(local, Arc::new(writer)));
        assert_eq!(one_request(&app).await, StatusCode::NO_CONTENT);
        worker.finish();
        let end = app.store.stats().next_lsn;
        assert_eq!(end, first_primary_end + 1);
        end
    };
    for (mode, value, status) in [
        ("hit_manifest", -0.0, StatusCode::NO_CONTENT),
        ("peer_no_append", 42.0, StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let local = Arc::new(reopen(&root.join("primary"), install, Primary));
        let (mut worker, channel) = spawn_worker(root, mode, install);
        let writer =
            SupervisedWriter::new(local.clone(), install, 19, worker.0.id(), channel).unwrap();
        let app = Arc::new(App::new(local, Arc::new(writer)));
        let (code, _) = post_sample(
            &app,
            &[(b"__name__", b"replica_smoke"), (b"job", b"test")],
            TIME,
            value,
        )
        .await;
        assert_eq!(code, status);
        assert_eq!(app.store.stats().next_lsn, primary_end);
        worker.finish();
        assert_eq!(
            fs::read_to_string(root.join("child-complete")).unwrap(),
            mode
        );
    }
    check_cold_export(&root.join("primary"), install, Primary);
    check_cold_export(&root.join("secondary"), install, Secondary);
}

#[test]
fn synced_fence_sigkill_before_checkpoint_rejects_cached_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let install = enroll(root);
    let (original, _) = probe(root, "new_key", install, 19, -0.0).unwrap();
    let manifest = root.join("secondary/MANIFEST");
    let prior = fs::read(&manifest).unwrap();
    let (mut child, _fd) = spawn_worker(root, "fence_kill", install);
    let fence = kill_after_sync(&mut child, &root.join("fence-durable"));
    assert!(fence > original);
    assert_eq!(fs::read(&manifest).unwrap(), prior);
    assert_eq!(
        hourwing_engine::manifest::Manifest::decode(&prior)
            .unwrap()
            .stream_epoch
            .unwrap()
            .minimum,
        EPOCH
    );
    assert_eq!(probe(root, "fenced_hit", install, 19, -0.0), None);
    assert_eq!(probe(root, "fenced_hit", install, 21, -0.0), None);
    check_cold_export(&root.join("secondary"), install, Secondary);
}

async fn one_request(app: &Arc<App<SupervisedWriter>>) -> StatusCode {
    post_sample(
        app,
        &[(b"__name__", b"replica_smoke"), (b"job", b"test")],
        TIME,
        -0.0,
    )
    .await
    .0
}

fn check_cold_export(path: &Path, install: Installation, role: ReplicaRole) {
    let store = reopen(path, install, role);
    let mut rows = Vec::new();
    let metric = hourwing_engine::query::parse_selector(r#"{__name__="replica_smoke"}"#).unwrap();
    store
        .export(&metric, i64::MIN, i64::MAX, |series, times, values| {
            let mut labels = vec![];
            series.labels(&mut labels);
            let labels: Vec<_> = labels
                .iter()
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect();
            for (&t, &v) in times.iter().zip(values) {
                rows.push((labels.clone(), t, v.to_bits()));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rows,
        vec![(
            vec![
                (b"__name__".to_vec(), b"replica_smoke".to_vec()),
                (b"job".to_vec(), b"test".to_vec())
            ],
            TIME,
            (-0.0_f64).to_bits()
        )]
    );
    store.close().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_waits_for_process_and_rechecks_authority() {
    for mode in ["hold", "revoke", "primary_fenced"] {
        let dir = tempfile::tempdir().unwrap();
        let install = enroll(dir.path());
        let (mut child, app) = setup(dir.path(), mode, install);
        let initial = app.store.stats().next_lsn;
        let client = app.clone();
        let response = tokio::spawn(async move { one_request(&client).await });
        tokio::time::timeout(WAIT, async {
            while !dir.path().join("ready").exists() || app.store.stats().durable_lsn <= initial {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(!response.is_finished());
        assert_eq!(app.c.samples.load(std::sync::atomic::Ordering::Relaxed), 0);
        if mode == "revoke" {
            app.writer.revoke().unwrap();
        }
        if mode == "primary_fenced" {
            app.store.fence_stream(STREAM, EPOCH + (1 << 32)).unwrap();
        }
        fs::write(dir.path().join("release"), b"").unwrap();
        let code = tokio::time::timeout(WAIT, response).await.unwrap().unwrap();
        let expected = if mode == "hold" {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        assert_eq!(code, expected);
        assert_eq!(
            app.c.samples.load(std::sync::atomic::Ordering::Relaxed),
            u64::from(mode == "hold")
        );
        child.finish();
        assert_eq!(
            fs::read_to_string(dir.path().join("child-complete")).unwrap(),
            mode
        );
        if mode == "hold" {
            assert_eq!(one_request(&app).await, StatusCode::SERVICE_UNAVAILABLE);
            app.store.close().unwrap();
            drop(app);
            check_cold_export(&dir.path().join("primary"), install, Primary);
            check_cold_export(&dir.path().join("secondary"), install, Secondary);
        }
    }
}

#[tokio::test]
async fn http_rejects_failed_sync_wrong_member_disk_and_fenced_epoch() {
    for mode in ["sync", "other_node", "disk", "old_epoch", "lost_reply"] {
        let dir = tempfile::tempdir().unwrap();
        let install = enroll(dir.path());
        let (mut child, app) = setup(dir.path(), mode, install);
        let before = app.store.stats().next_lsn;
        assert_eq!(
            one_request(&app).await,
            StatusCode::SERVICE_UNAVAILABLE,
            "{mode}"
        );
        if matches!(mode, "sync" | "lost_reply") {
            assert!(
                app.store.stats().durable_lsn > before,
                "primary WAL must cover its append"
            );
        } else {
            assert_eq!(
                app.store.stats().next_lsn,
                before,
                "bad enrollment reached local append"
            );
        }
        assert_eq!(app.c.samples.load(std::sync::atomic::Ordering::Relaxed), 0);
        child.finish();
        assert_eq!(
            fs::read_to_string(dir.path().join("child-complete")).unwrap(),
            mode
        );
    }
}

async fn listen<W: super::WritePath>(app: Arc<App<W>>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let (conn, _) = listener.accept().await.unwrap();
            let service = hyper::service::service_fn(|req| app.clone().route(req));
            let _ = hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .serve_connection(hyper_util::rt::TokioIo::new(conn), service)
                .await;
        }
    });
    (url, server)
}

async fn stop(server: tokio::task::JoinHandle<()>) {
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

async fn ackcheck(
    bin: &OsStr,
    command: &str,
    url: &str,
    ledger: &Path,
    flags: &[&str],
    log: &Path,
) -> serde_json::Value {
    let mut cmd = Command::new(bin);
    cmd.args([command, "--url", url, "--ledger"])
        .arg(ledger)
        .args(flags);
    let out = tokio::task::spawn_blocking(move || cmd.output())
        .await
        .unwrap()
        .unwrap();
    fs::write(log, &out.stdout).unwrap();
    assert!(
        out.status.success(),
        "{command}: {:?}; {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires pinned independent ackcheck binary and a fresh evidence directory"]
async fn independent_ledger_checks_both_cold_exports() {
    let bin = std::env::var_os("HOURWING_ACKCHECK")
        .or_else(|| std::env::var_os("CDB_ACKCHECK"))
        .expect("HOURWING_ACKCHECK");
    let evidence = PathBuf::from(
        std::env::var_os("HOURWING_RF2_EVIDENCE")
            .or_else(|| std::env::var_os("CDB_RF2_EVIDENCE"))
            .expect("HOURWING_RF2_EVIDENCE"),
    );
    let ledger = evidence.join("client.ledger");
    let dir = tempfile::tempdir().unwrap();
    let install = enroll(dir.path());
    let (mut child, app) = setup(dir.path(), "crash_after_ack", install);
    let (url, server) = listen(app.clone()).await;
    ackcheck(
        &bin,
        "write",
        &url,
        &ledger,
        &[
            "--run",
            "supervised-pair",
            "--series",
            "4",
            "--batch-series",
            "4",
            "--steps",
            "2",
            "--batches",
            "1",
            "--rate",
            "0",
            "--concurrency",
            "1",
            "--retries",
            "0",
            "--start-ms",
            "1730000000123",
        ],
        &evidence.join("write.json"),
    )
    .await;
    stop(server).await;
    tokio::time::timeout(WAIT, async {
        while !dir.path().join("receipt-issued").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    use std::os::unix::process::ExitStatusExt;
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
    fs::copy(
        dir.path().join("receipt-issued"),
        evidence.join("secondary-receipt.txt"),
    )
    .unwrap();
    assert_eq!(app.c.samples.load(std::sync::atomic::Ordering::Relaxed), 8);
    app.store.close().unwrap();
    drop(app);
    for (side, role) in [("primary", Primary), ("secondary", Secondary)] {
        let reopened = Arc::new(reopen(&dir.path().join(side), install, role));
        let (url, server) = listen(Arc::new(App::new(reopened.clone(), reopened.clone()))).await;
        let result = ackcheck(
            &bin,
            "verify",
            &url,
            &ledger,
            &["--reader", "export", "--require-acked-samples", "8"],
            &evidence.join(format!("verify-{side}.json")),
        )
        .await;
        assert_eq!(result["passed"], true);
        assert_eq!(result["acked_samples"], 8);
        assert_eq!(result["returned_unique_samples"], 8);
        assert_eq!(result["missing_acked"], 0);
        stop(server).await;
        reopened.close().unwrap();
    }
}

mod order;
mod typed;
