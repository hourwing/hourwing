//! Test-only protocol relay and process controller. The actual sender and receiver create
//! every frame. The controller can hold an observed frame but cannot mint a receipt.
use super::*;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};

const PRIMARY: &str = "http::write_ack::process_tests::order::windows::primary_child";

fn raw_point(value: f64) -> Vec<u8> {
    let mut raw = Vec::new();
    hourwing_remote::encode_series(
        &mut raw,
        LABELS,
        &[hourwing_remote::Sample {
            timestamp: TIME,
            value,
        }],
    );
    raw
}

pub(super) struct ReplyGate {
    peer: UnixStream,
    caller: UnixStream,
    requests: std::thread::JoinHandle<io::Result<u64>>,
}

impl ReplyGate {
    pub(super) fn new(peer: UnixStream) -> (UnixStream, Self) {
        let (client, caller) = UnixStream::pair().unwrap();
        peer.set_read_timeout(Some(WAIT)).unwrap();
        let mut source = caller.try_clone().unwrap();
        let mut target = peer.try_clone().unwrap();
        let requests = std::thread::spawn(move || {
            let result = io::copy(&mut source, &mut target);
            let _ = target.shutdown(Shutdown::Write);
            result
        });
        (
            client,
            Self {
                peer,
                caller,
                requests,
            },
        )
    }

    fn frame<const N: usize>(&mut self, tag: &[u8; 8]) -> [u8; N] {
        let mut bytes = [0; N];
        self.peer.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes[..8], tag);
        bytes
    }
    pub(super) fn forward(&mut self, bytes: &[u8]) {
        self.caller.write_all(bytes).unwrap();
    }
    pub(super) fn forward_hello(&mut self) {
        let hello = self.frame::<80>(b"CDBHEL02");
        self.forward(&hello);
    }
    pub(super) fn read_ready(&mut self) -> [u8; 40] {
        self.frame(b"CDBRDY02")
    }
    pub(super) fn read_receipt(
        &mut self,
        install: Installation,
        seq: u64,
        value: f64,
    ) -> [u8; 104] {
        let bytes = self.frame::<104>(b"CDBACK01");
        let words: Vec<_> = bytes[8..72]
            .chunks_exact(8)
            .map(|w| u64::from_be_bytes(w.try_into().unwrap()))
            .collect();
        assert_eq!(
            words[..6],
            [
                install.secondary.instance.node,
                install.secondary.instance.incarnation,
                install.secondary.store_id,
                u64::from(STREAM),
                EPOCH,
                seq
            ]
        );
        assert_eq!(words[7], words[6] + 1);
        assert_eq!(&bytes[72..], &Sha256::digest(raw_point(value))[..]);
        println!(
            "holding the received receipt seq={seq} lsn={} durable_exclusive={}",
            words[6], words[7]
        );
        bytes
    }
    fn deny_receipt(&mut self) {
        let mut tail = Vec::new();
        self.peer.read_to_end(&mut tail).unwrap();
        assert!(tail.is_empty(), "fenced request produced receipt bytes");
        // The caller can close its socket as soon as the request fails.
        if let Err(error) = self.caller.shutdown(Shutdown::Write) {
            assert_eq!(
                error.kind(),
                io::ErrorKind::NotConnected,
                "relay shutdown: {error}"
            );
        }
    }
    pub(super) fn finish(self) {
        assert!(self.requests.join().unwrap().unwrap() > 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_ready_cannot_authorize_an_append_after_durable_epoch_fence() {
    for (side, role) in [("primary", Primary), ("secondary", Secondary)] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let install = enroll(root);
        let local = Arc::new(reopen(&root.join("primary"), install, Primary));
        let before = local.stats().next_lsn;
        let manifest = root.join(side).join("MANIFEST");
        let original_manifest = fs::read(&manifest).unwrap();
        let mode = if side == "secondary" {
            "fence_after_ready"
        } else {
            "peer_no_append"
        };
        let (mut child, socket) = spawn_worker(root, mode, install);
        let (upstream, mut gate) = ReplyGate::new(socket);
        let endpoint = app(local.clone(), install, 19, child.0.id(), upstream);
        let task = tokio::spawn({
            let ep = endpoint.clone();
            async move { send(&ep, 11.0).await }
        });
        gate.forward_hello();
        let ready = gate.read_ready();
        assert_eq!(local.stats().next_lsn, before);
        if side == "primary" {
            local.fence_stream(STREAM, EPOCH + (1u64 << 32)).unwrap();
            assert_eq!(local.stats().next_lsn, before + 1);
            assert!(local.stats().durable_lsn > before);
            gate.forward(&ready);
        } else {
            gate.forward(&ready);
            wait_marker(root, "old-append-staged");
            fs::write(root.join("ready-observed"), []).unwrap();
            wait_marker(root, "fence-synced");
        }
        gate.deny_receipt();
        assert_eq!(task.await.unwrap(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(endpoint.c.samples.load(Ordering::Relaxed), 0);
        gate.finish();
        child.finish();
        assert_eq!(
            fs::read_to_string(root.join("child-complete")).unwrap(),
            mode
        );
        if side == "primary" {
            assert!(rows(&local).is_empty());
        } else {
            assert_eq!(rows(&local), point(11.0));
        }
        drop((endpoint, local));
        assert_eq!(fs::read(&manifest).unwrap(), original_manifest);
        let reopened = reopen(&root.join(side), install, role);
        assert!(reopened.check_stream_epoch(STREAM, EPOCH).is_err());
        assert!(rows(&reopened).is_empty());
        println!(
            "READY held; {side} fence={} synced, old batch returned 503 with zero receipt bytes",
            EPOCH + (1u64 << 32)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "only the SIGKILL controller supplies a disposable primary and a private inherited socket"]
async fn primary_child() {
    let root = PathBuf::from(std::env::var_os("HOURWING_TEST_DATA").unwrap());
    let install = child_installation();
    let local = Arc::new(reopen(&root.join("primary"), install, Primary));
    let peer_pid = std::env::var("HOURWING_TEST_PEER_PID")
        .unwrap()
        .parse()
        .unwrap();
    let socket = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned().unwrap());
    let endpoint = app(local.clone(), install, 19, peer_pid, socket);
    let start = local.stats().next_lsn;
    let (url, _server) = listen(endpoint.clone()).await;
    fs::write(root.join("primary-url.tmp"), url).unwrap();
    fs::rename(root.join("primary-url.tmp"), root.join("primary-url")).unwrap();
    tokio::time::timeout(WAIT, async {
        while !root.join("peer-holds-append").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let stats = local.stats();
    assert!(stats.next_lsn > start && stats.durable_lsn == stats.next_lsn);
    assert_eq!(rows(&local), point(11.0));
    assert_eq!(endpoint.c.samples.load(Ordering::Relaxed), 0);
    park_after_sync(&root, "primary-durable", stats.next_lsn - 1);
}

fn independent_request(url: &str) -> Vec<u8> {
    let body = hourwing_remote::snappy_compress(&raw_point(11.0));
    let mut stream = TcpStream::connect(url.strip_prefix("http://").unwrap()).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(stream, "POST /api/v1/write HTTP/1.1\r\nHost: hourwing\r\nContent-Type: application/x-protobuf\r\nContent-Encoding: snappy\r\nX-Prometheus-Remote-Write-Version: 0.1.0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).unwrap();
    stream.write_all(&body).unwrap();
    let mut reply = Vec::new();
    if let Err(e) = stream.read_to_end(&mut reply) {
        assert_eq!(e.kind(), io::ErrorKind::ConnectionReset);
    }
    reply
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_sigkill_after_wal_before_secondary_receipt_preserves_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let install = enroll(root);
    let path = root.join("primary");
    let original_manifest = fs::read(path.join("MANIFEST")).unwrap();
    let peer = reopen(&root.join("secondary"), install, Secondary);
    let peer_start = peer.stats().next_lsn;
    let (child_fd, sock) = UnixStream::pair().unwrap();
    let log_path = root.join("primary-child.log");
    let log = fs::File::create(&log_path).unwrap();
    let process = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            PRIMARY,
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
        .env("HOURWING_TEST_PEER_PID", std::process::id().to_string())
        .stdin(Stdio::from(OwnedFd::from(child_fd)))
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    let mut child = Worker(process, log_path);
    wait_marker(root, "primary-url");
    let url = fs::read_to_string(root.join("primary-url")).unwrap();
    let client = std::thread::spawn(move || independent_request(&url));
    let received = ReplicaSession::accept(sock, install, &peer)
        .unwrap()
        .read_append()
        .unwrap();
    assert_eq!(peer.stats().next_lsn, peer_start);
    assert!(rows(&peer).is_empty());
    assert!(!client.is_finished());
    fs::write(root.join("peer-holds-append"), []).unwrap();
    let last = kill_after_sync(&mut child, &root.join("primary-durable"));
    assert!(
        client.join().unwrap().is_empty(),
        "client received HTTP bytes before SIGKILL"
    );
    drop(received);
    assert_eq!(peer.stats().next_lsn, peer_start);
    drop(peer);
    assert_eq!(fs::read(path.join("MANIFEST")).unwrap(), original_manifest);
    assert!(
        matches!(Store::open(RealFs::default(),&path,config()), Err(hourwing_engine::Error::Invalid(ref reason)) if reason.contains("preregistered contract"))
    );
    let local = Arc::new(reopen(&path, install, Primary));
    assert_eq!(local.stats().next_lsn, last + 1);
    assert_eq!(rows(&local), point(11.0));
    assert_eq!(
        tokio::time::timeout(WAIT, crate::http::serve(local.clone(), "127.0.0.1:0"))
            .await
            .unwrap()
            .unwrap_err(),
        "scoped installation cannot serve local traffic"
    );
    for (mode, seq, value, status) in [
        (
            "preflight_rejected",
            20,
            22.0,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        ("new_key", 19, 11.0, StatusCode::NO_CONTENT),
        ("new_key", 20, 22.0, StatusCode::NO_CONTENT),
    ] {
        let (mut receiver, sock) = spawn_worker(root, mode, install);
        let ep = app(local.clone(), install, seq, receiver.0.id(), sock);
        isolated(&ep).await;
        assert_eq!(send(&ep, value).await, status);
        assert_eq!(
            ep.c.samples.load(Ordering::Relaxed),
            u64::from(status == StatusCode::NO_CONTENT)
        );
        receiver.finish();
        assert_eq!(
            fs::read_to_string(root.join("child-complete")).unwrap(),
            mode
        );
        let cold = reopen(&root.join("secondary"), install, Secondary);
        if status == StatusCode::SERVICE_UNAVAILABLE {
            assert!(rows(&cold).is_empty());
            assert_eq!(cold.stats().next_lsn, peer_start);
            assert_eq!(rows(&local), point(11.0));
        } else {
            assert_eq!(rows(&cold), point(value));
            assert_eq!(rows(&local), point(value));
        }
        if seq == 19 || status == StatusCode::SERVICE_UNAVAILABLE {
            assert_eq!(local.stats().next_lsn, last + 1);
        }
    }
    println!("primary SIGKILL after durable LSN={last}; no HTTP bytes, first B rejected, exact A then B confirmed");
}
