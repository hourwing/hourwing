// SPDX-License-Identifier: Apache-2.0
//! Product processes on real loopback sockets.

use hourwing_remote::{encode_series, snappy_compress, Sample};
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, route_shared_slot, select_shared_macro_subset, CanonicalLabel,
    ScopeId,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{atomic, Arc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TIME_MS: i64 = 1_700_000_000_000;
const STALE: f64 = f64::from_bits(0x7ff0_0000_0000_0002);

struct Node {
    id: u64,
    external: SocketAddr,
    peer: SocketAddr,
    dir: PathBuf,
    /// Cluster TLS directory created by `hourwing cert`.
    tls: PathBuf,
    child: Option<Child>,
}

impl Node {
    fn start(&mut self, config: &Path, bootstrap: bool) {
        self.start_with_options(config, bootstrap, &[]);
    }

    fn start_with_options(&mut self, config: &Path, bootstrap: bool, options: &[&str]) {
        self.start_with_options_and_env(config, bootstrap, options, &[]);
    }

    fn start_with_options_and_env(
        &mut self,
        config: &Path,
        bootstrap: bool,
        options: &[&str],
        envs: &[(&str, &str)],
    ) {
        let log = File::create(self.dir.join(if bootstrap {
            "first.log"
        } else {
            "restart.log"
        }))
        .unwrap();
        let mut cmd = Command::new(config.with_file_name("hourwing-test-server"));
        cmd.arg("--tablet-cluster-dir")
            .arg(self.dir.join("disk"))
            .arg("--tablet-config")
            .arg(config)
            .arg("--peer-tls-dir")
            .arg(self.tls.join(format!("node-{}", self.id)))
            .arg("--tablet-node")
            .arg(self.id.to_string())
            .arg("--listen")
            .arg(self.external.to_string())
            .args(["--threads", "2"])
            .stdout(Stdio::null())
            .stderr(log);
        if bootstrap {
            cmd.arg("--tablet-bootstrap");
        }
        cmd.args(options);
        for &(k, v) in envs {
            cmd.env(k, v);
        }
        self.child = Some(spawn(&mut cmd));
    }

    fn kill(&mut self) -> u32 {
        let mut child = self.child.take().unwrap();
        let pid = child.id();
        child.kill().unwrap();
        child.wait().unwrap();
        pid
    }

    fn http(&self, method: &str, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
        self.request(method, path, body, None)
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        token: Option<&str>,
    ) -> std::io::Result<(u16, Vec<u8>)> {
        let mut stream = self.send_request(method, path, body, token, |_| {})?;
        let mut out = Vec::new();
        stream.read_to_end(&mut out)?;
        let sep = out
            .windows(4)
            .position(|x| x == b"\r\n\r\n")
            .expect("HTTP headers");
        let header = std::str::from_utf8(&out[..sep]).unwrap();
        let status = header.split_whitespace().nth(1).unwrap().parse().unwrap();
        Ok((status, out[sep + 4..].to_vec()))
    }

    fn send_request(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        token: Option<&str>,
        connected: impl FnOnce(&TcpStream),
    ) -> std::io::Result<TcpStream> {
        let mut stream = TcpStream::connect_timeout(&self.external, Duration::from_millis(300))?;
        connected(&stream);
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        let authorization = token
            .map(|t| format!("Authorization: Bearer {t}\r\n"))
            .unwrap_or_default();
        write!(stream, "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{authorization}Connection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n", body.len())?;
        stream.write_all(body)?;
        Ok(stream)
    }

    fn pool_dir(&self) -> PathBuf {
        self.dir.join("disk").join(format!("node-{}", self.id))
    }

    /// Peer RPC `STATUS` with the cluster's gateway identity.
    fn status(&self) -> std::io::Result<Value> {
        self.status_as(&self.tls)
    }

    /// Peer RPC `STATUS` with the gateway identity issued under `tls`.
    fn status_as(&self, tls: &Path) -> std::io::Result<Value> {
        use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
        let pem = |e: rustls::pki_types::pem::Error| std::io::Error::other(e.to_string());
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_file(tls.join("ca.pem")).map_err(pem)?)
            .map_err(std::io::Error::other)?;
        let cert = CertificateDer::from_pem_file(tls.join("gateway/cert.pem")).map_err(pem)?;
        let key = PrivateKeyDer::from_pem_file(tls.join("gateway/key.pem")).map_err(pem)?;
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![cert], key)
            .map_err(std::io::Error::other)?;
        let name = format!("node-{}.hourwing", self.id).try_into().unwrap();
        let conn =
            rustls::ClientConnection::new(Arc::new(config), name).map_err(std::io::Error::other)?;
        let socket = TcpStream::connect_timeout(&self.peer, Duration::from_millis(300))?;
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;
        socket.set_write_timeout(Some(Duration::from_secs(2)))?;
        let mut stream = rustls::StreamOwned::new(conn, socket);
        // The preface and peer protocol versions 1..=1, then on stream 1 a REQUEST frame: STATUS
        // with a JSON null body.
        stream.write_all(b"HWPEER\r\n\0\x01\0\x01\0\0\0\x01\x01\0\0\0\x09\x0b\0\0\0\x04null")?;
        stream.flush()?;
        // The server picks version 1 and states the versions it speaks.
        let mut answer = [0; 6];
        stream.read_exact(&mut answer)?;
        if answer[..2] != [0, 1] {
            return Err(std::io::Error::other(format!("version answer {answer:?}")));
        }
        // A REPLY frame announces the body length; DATA frames carry any remaining bytes.
        let mut data = Vec::new();
        let mut total = None;
        while total != Some(data.len()) {
            let mut head = [0; 9];
            stream.read_exact(&mut head)?;
            let mut payload = vec![0; u32::from_be_bytes(head[5..9].try_into().unwrap()) as usize];
            stream.read_exact(&mut payload)?;
            match head[4] {
                2 if total.is_none() && payload.len() >= 4 => {
                    total = Some(u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize);
                    data.extend_from_slice(&payload[4..]);
                }
                3 if total.is_some() => data.extend_from_slice(&payload),
                kind => return Err(std::io::Error::other(format!("unexpected frame {kind}"))),
            }
        }
        let reply: Value = serde_json::from_slice(&data)?;
        Ok(reply["Ok"].clone())
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

// Declare after the nodes so an assertion failure stops the writer before their sockets close.
struct ContinuousWriter {
    stop: Arc<atomic::AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl ContinuousWriter {
    fn spawn(run: impl FnOnce(&atomic::AtomicBool) + Send + 'static) -> Self {
        let stop = Arc::new(atomic::AtomicBool::new(false));
        let writer_stop = Arc::clone(&stop);
        let handle = thread::spawn(move || run(&writer_stop));
        Self {
            stop,
            handle: Some(handle),
        }
    }

    fn join(mut self) -> thread::Result<()> {
        self.stop_and_join()
    }

    fn stop_and_join(&mut self) -> thread::Result<()> {
        let Some(handle) = self.handle.take() else {
            return Ok(());
        };
        self.stop.store(true, atomic::Ordering::Relaxed);
        handle.join()
    }
}

impl Drop for ContinuousWriter {
    fn drop(&mut self) {
        // Explicit join reports writer panics. During unwinding preserve the test's first failure.
        let _ = self.stop_and_join();
    }
}

#[test]
fn continuous_writer_joins_on_unwind_and_preserves_the_first_failure() {
    use std::panic::{catch_unwind, resume_unwind};

    let stopped = Arc::new(atomic::AtomicBool::new(false));
    let writer_stopped = Arc::clone(&stopped);
    let failure = catch_unwind(move || {
        let _writer = ContinuousWriter::spawn(move |stop| {
            eventually("writer stop signal", || {
                stop.load(atomic::Ordering::Relaxed).then_some(())
            });
            writer_stopped.store(true, atomic::Ordering::Relaxed);
            resume_unwind(Box::new("writer"));
        });
        resume_unwind(Box::new("test"));
    });
    assert_eq!(failure.unwrap_err().downcast_ref::<&str>(), Some(&"test"));
    assert!(stopped.load(atomic::Ordering::Relaxed));

    let writer = ContinuousWriter::spawn(|_| resume_unwind(Box::new("writer")));
    let error = writer.join().unwrap_err();
    assert_eq!(error.downcast_ref::<&str>(), Some(&"writer"));
}

fn eventually<T>(label: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let limit = Instant::now() + Duration::from_secs(35);
    loop {
        if let Some(result) = check() {
            return result;
        }
        assert!(Instant::now() < limit, "timed out waiting for {label}");
        thread::sleep(Duration::from_millis(125));
    }
}

fn push(
    node: &Node,
    scope: &str,
    samples: &[(&str, &str, i64, f64)],
) -> std::io::Result<(u16, Vec<u8>)> {
    node.http(
        "POST",
        &format!("{scope}/api/v1/write"),
        &push_body(samples),
    )
}

fn push_body(samples: &[(&str, &str, i64, f64)]) -> Vec<u8> {
    let mut raw = Vec::new();
    for &(metric, label, timestamp, value) in samples {
        encode_series(
            &mut raw,
            &[("__name__", metric), ("id", label)],
            &[Sample { timestamp, value }],
        );
    }
    snappy_compress(&raw)
}

fn query(
    node: &Node,
    scope: &str,
    expression: &str,
    seconds: i64,
) -> std::io::Result<(u16, Vec<u8>)> {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", expression)
        .append_pair("time", &seconds.to_string())
        .finish();
    node.http("GET", &format!("{scope}/api/v1/query?{query}"), &[])
}

fn query_values(
    node: &Node,
    scope: &str,
    expression: &str,
    seconds: i64,
    (status, body): (u16, Vec<u8>),
) -> Vec<String> {
    assert_eq!(
        status,
        200,
        "query ingress={} route={scope}: {}",
        node.id,
        String::from_utf8_lossy(&body)
    );
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["status"], "success");
    assert_eq!(result["data"]["resultType"], "vector");
    let mut values: Vec<_> = result["data"]["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["value"][1].as_str().unwrap().to_owned())
        .collect();
    values.sort();
    eprintln!(
        "query ingress={} route={scope} expression={expression} time={seconds} values={values:?}",
        node.id
    );
    values
}

fn values(node: &Node, scope: &str, expression: &str, seconds: i64) -> Vec<String> {
    query_values(
        node,
        scope,
        expression,
        seconds,
        query(node, scope, expression, seconds).unwrap(),
    )
}

fn wait_for_ready_ingresses(nodes: &[Node]) {
    eventually("ready on all ingresses", || {
        nodes
            .iter()
            .all(|node| {
                node.http("GET", "/-/ready", &[])
                    .is_ok_and(|reply| reply.0 == 200)
            })
            .then_some(())
    });
}

fn wait_for_query_readiness(node: &Node, scope: &str, expression: &str, expected: &[&str]) {
    let seconds = TIME_MS / 1000;
    let label = format!(
        "query readiness on node {} at {scope}/api/v1/query",
        node.id
    );
    eventually(&label, || {
        let reply = match query(node, scope, expression, seconds) {
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => return None,
            other => other.expect("readiness query transport"),
        };
        if reply.0 == 503 {
            let error: Value = serde_json::from_slice(&reply.1).expect("PromQL error response");
            let message = error["error"].as_str().expect("PromQL error message");
            let shard_waiting = message
                .strip_prefix("storage partition shard-")
                .and_then(|rest| rest.split_once(' '))
                .is_some_and(|(_, reason)| {
                    matches!(
                        reason,
                        "is temporarily unavailable" | "read lease is refreshing; retry shortly"
                    )
                });
            // A heartbeat grant reaches the router before the primary finishes installing it.
            let local_message = message
                .strip_prefix("committed read RPC: ")
                .unwrap_or(message);
            if error["errorType"] == "unavailable"
                && (shard_waiting
                    || local_message == "read lease missing"
                    || local_message == "read primary placement unavailable"
                    || local_message == "read primary placement changed"
                    || local_message.starts_with("read lease unavailable on tablet ")
                    || message.starts_with("control plane node is not leader")
                    || message
                        == "control plane quorum unavailable: routing requires a current majority")
            {
                eprintln!("{label}: waiting after HTTP 503 {message}");
                return None;
            }
        }
        assert_eq!(
            query_values(node, scope, expression, seconds, reply),
            expected,
            "{label}"
        );
        Some(())
    });
}

fn tablet(scope: ScopeId, metric: &str, id: &str) -> u64 {
    let subset = select_shared_macro_subset(scope, 32, 4).unwrap();
    let labels = [
        CanonicalLabel::new("__name__", metric).unwrap(),
        CanonicalLabel::new("id", id).unwrap(),
    ];
    u64::from(
        route_shared_slot(scope, &encode_canonical_label_bytes(&labels), &subset, 128)
            .unwrap()
            .0
            / 128,
    ) + 1
}

fn pair(tablet: u64) -> (u64, u64) {
    ((tablet - 1) % 3 + 1, tablet % 3 + 1)
}

fn register(node: &Node, route: &str) {
    let (status, body) = push(node, route, &[]).unwrap();
    assert_eq!(status, 204, "{route}: {}", String::from_utf8_lossy(&body));
}

/// Starts the copied server. On Linux a process that another test thread forks while `fs::copy`
/// still holds the copy open for writing keeps that descriptor until it executes, and executing
/// the copy fails with `ETXTBSY` until then.
fn spawn(cmd: &mut Command) -> Child {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match cmd.spawn() {
            Err(e)
                if e.kind() == std::io::ErrorKind::ExecutableFileBusy
                    && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(20));
            }
            child => return child.unwrap(),
        }
    }
}

fn issue_certificates(server: &Path, out: &Path) {
    issue_for_nodes(server, out, 3);
}

fn issue_for_nodes(server: &Path, out: &Path, count: u64) {
    let mut command = Command::new(server);
    command.args(["cert", "--out"]).arg(out);
    if count != 3 {
        command.arg("--nodes").arg(count.to_string());
    }
    let created = spawn(command.stdout(Stdio::piped()).stderr(Stdio::piped()))
        .wait_with_output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
}

fn start_nodes(root: &Path, manifest: Value) -> (Vec<Node>, PathBuf, PathBuf) {
    start_storage_cluster(root, manifest, 3, 32)
}

fn start_storage_cluster(
    root: &Path,
    manifest: Value,
    count: u64,
    tablets: u16,
) -> (Vec<Node>, PathBuf, PathBuf) {
    start_storage_cluster_named(root, manifest, count, tablets, |peer| json!(peer))
}

fn prepare_storage_cluster_named(
    root: &Path,
    mut manifest: Value,
    count: u64,
    tablets: u16,
    name: impl Fn(SocketAddr) -> Value,
) -> (Vec<Node>, PathBuf, PathBuf) {
    // Cargo may replace its binary while another test builds in the same
    // target directory. Start and restart this cluster from one executable.
    let server = root.join("hourwing-test-server");
    fs::copy(env!("CARGO_BIN_EXE_hourwing"), &server).unwrap();
    let tls = root.join("tls");
    issue_for_nodes(&server, &tls, count);
    let config = root.join("manifest.json");
    let sockets: Vec<_> = (0..2 * count)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("real loopback listen"))
        .collect();
    let nodes: Vec<_> = (1..=count)
        .map(|id| {
            let dir = root.join(format!("process-{id}"));
            fs::create_dir(&dir).unwrap();
            Node {
                id,
                external: sockets[2 * (id as usize - 1)].local_addr().unwrap(),
                peer: sockets[2 * (id as usize - 1) + 1].local_addr().unwrap(),
                dir,
                tls: tls.clone(),
                child: None,
            }
        })
        .collect();
    manifest["peers"] = json!(nodes
        .iter()
        .map(|n| (n.id, name(n.peer)))
        .collect::<BTreeMap<_, _>>());
    manifest["tablets"] = json!(tablets);
    fs::write(&config, serde_json::to_vec(&manifest).unwrap()).unwrap();
    drop(sockets);
    (nodes, tls, config)
}

/// Starts a cluster whose manifest names each node's peer socket with `name`.
fn start_storage_cluster_named(
    root: &Path,
    manifest: Value,
    count: u64,
    tablets: u16,
    name: impl Fn(SocketAddr) -> Value,
) -> (Vec<Node>, PathBuf, PathBuf) {
    let (mut nodes, tls, config) =
        prepare_storage_cluster_named(root, manifest, count, tablets, name);
    for node in &mut nodes {
        node.start(&config, true);
    }
    (nodes, tls, config)
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum WalDiagSize {
    Bytes(u64),
    Vanished,
}

fn enumerate_wal_files(pool: &Path) -> std::io::Result<Vec<(String, PathBuf)>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(pool)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("wal-") {
            entries.push((name, entry.path()));
        }
    }
    Ok(entries)
}

fn read_wal_diag_sizes(
    pool: &Path,
    entries: Vec<(String, PathBuf)>,
) -> std::io::Result<Vec<(String, WalDiagSize)>> {
    let mut wal = Vec::with_capacity(entries.len());
    for (name, path) in entries {
        let size = match fs::metadata(&path) {
            Ok(meta) => WalDiagSize::Bytes(meta.len()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let _ = fs::read_dir(pool)?;
                WalDiagSize::Vanished
            }
            Err(err) => return Err(err),
        };
        wal.push((name, size));
    }
    wal.sort_unstable();
    Ok(wal)
}

fn snapshot_wal_diag(pool: &Path) -> std::io::Result<Vec<(String, WalDiagSize)>> {
    read_wal_diag_sizes(pool, enumerate_wal_files(pool)?)
}

fn assert_receipts(nodes: &[Node], tablets: &BTreeSet<u64>, min_seq: u64, stage: &str) {
    for &tid in tablets {
        let (p, s) = pair(tid);
        for (id, role) in [(p, "Primary"), (s, "Secondary")] {
            let node = &nodes[(id - 1) as usize];
            let status = node.status().unwrap();
            let storage = &status["storage"];
            let replica = storage["tablets"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["tablet"] == tid)
                .unwrap();
            assert_eq!(
                replica["role"].as_str().unwrap().to_ascii_lowercase(),
                role.to_ascii_lowercase()
            );
            assert!(replica["durable"].as_u64().unwrap() >= min_seq, "{replica}");
            assert!(
                replica["committed"].as_u64().unwrap() >= min_seq,
                "{replica}"
            );
            let pool = node.pool_dir();
            let wal = snapshot_wal_diag(&pool).unwrap();
            eprintln!(
                "{stage} node={id} pid={} disk={} replica={replica} wal={wal:?}",
                storage["pid"], storage["directory"]
            );
        }
    }
}

#[test]
fn assert_receipts_wal_diag_marks_vanished_file_and_keeps_other_errors() {
    let temp = tempfile::tempdir().unwrap();
    let vanished = temp.path().join("wal-0000000000000001.log");
    let present = temp.path().join("wal-0000000000000002.log");
    let non_wal = temp.path().join("MANIFEST");
    let present_bytes = b"active-wal-segment-data";
    fs::write(&vanished, b"rotated-wal").unwrap();
    fs::write(&present, present_bytes).unwrap();
    fs::write(&non_wal, b"other").unwrap();

    let entries = enumerate_wal_files(temp.path()).unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["wal-0000000000000001.log", "wal-0000000000000002.log"])
    );

    fs::remove_file(&vanished).unwrap();
    let wal = read_wal_diag_sizes(temp.path(), entries).unwrap();
    assert_eq!(
        wal,
        [
            ("wal-0000000000000001.log".to_owned(), WalDiagSize::Vanished),
            (
                "wal-0000000000000002.log".to_owned(),
                WalDiagSize::Bytes(present_bytes.len() as u64),
            ),
        ]
    );
    assert_eq!(
        snapshot_wal_diag(temp.path()).unwrap(),
        [(
            "wal-0000000000000002.log".to_owned(),
            WalDiagSize::Bytes(present_bytes.len() as u64),
        )]
    );

    let moved_pool = temp.path().join("moved-pool");
    fs::create_dir(&moved_pool).unwrap();
    fs::write(moved_pool.join("wal-0000000000000004.log"), b"moved-wal").unwrap();
    let moved_entries = enumerate_wal_files(&moved_pool).unwrap();
    assert_eq!(moved_entries.len(), 1);
    let renamed_pool = temp.path().join("moved-pool-renamed");
    fs::rename(&moved_pool, &renamed_pool).unwrap();
    let moved_err = read_wal_diag_sizes(&moved_pool, moved_entries).unwrap_err();
    assert_eq!(moved_err.kind(), std::io::ErrorKind::NotFound);

    let missing = snapshot_wal_diag(&temp.path().join("missing-pool")).unwrap_err();
    assert_eq!(missing.kind(), std::io::ErrorKind::NotFound);

    let not_a_dir = snapshot_wal_diag(&non_wal).unwrap_err();
    assert_ne!(not_a_dir.kind(), std::io::ErrorKind::NotFound);

    #[cfg(unix)]
    {
        let loop_dir = temp.path().join("metadata-error");
        fs::create_dir(&loop_dir).unwrap();
        let loop_wal = loop_dir.join("wal-0000000000000003.log");
        std::os::unix::fs::symlink("wal-0000000000000003.log", &loop_wal).unwrap();
        let loop_entries = enumerate_wal_files(&loop_dir).unwrap();
        assert_eq!(loop_entries.len(), 1);
        let err = read_wal_diag_sizes(&loop_dir, loop_entries).unwrap_err();
        assert_ne!(err.kind(), std::io::ErrorKind::NotFound);
    }
}

#[test]
fn tablet_product_inspection_agrees_across_ingresses() {
    let temp = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(temp.path(), json!({"cluster": "inspection"}));
    let route = "/r/inspection";
    eventually("catalog installed on every inspection ingress", || {
        nodes
            .iter()
            .all(|node| {
                node.status()
                    .ok()
                    .and_then(|s| s["raft"]["catalog_version"].as_u64())
                    .is_some_and(|v| v >= 2)
            })
            .then_some(())
    });
    wait_for_query_readiness(&nodes[0], "", "sum(inspection_probe)", &[]);
    register(&nodes[0], route);
    wait_for_query_readiness(&nodes[2], route, "sum(inspection_probe)", &[]);
    let samples = [
        ("inspection_probe", "a", TIME_MS - 1000, 3.0),
        ("inspection_probe", "a", TIME_MS, 4.0),
        ("inspection_probe", "b", TIME_MS + 1000, 5.0),
    ];
    let (status, body) = push(&nodes[1], route, &samples).unwrap();
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
    for node in &nodes {
        let get = |endpoint| {
            let path = format!("{route}/api/v1/{endpoint}");
            let (status, body) = after_takeover(&path, || node.http("GET", &path, &[]));
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
            serde_json::from_slice::<Value>(&body).unwrap()["data"].clone()
        };
        assert_eq!(get("series/count"), json!([2]));
        assert_eq!(
            get("status/tsdb")["headStats"],
            json!({
                "numSeries": 2, "numLabelPairs": 3, "chunkCount": 2,
                "minTime": TIME_MS - 1000, "maxTime": TIME_MS + 1000
            })
        );
    }
}

/// `SIGTERM` on the Raft leader hands leadership to another voter before the process exits, and
/// the survivors accept every write to tablets they replicate, through the new leader's
/// post-election lease silence.
#[cfg(unix)]
#[test]
fn tablet_product_leader_stop_keeps_surviving_tablets_writable() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, _) = start_nodes(temp.path(), json!({"cluster": "leader-stop"}));
    let leader = eventually("three ready voters agree on a leader", || {
        let states = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<Vec<_>>>()?;
        let lead = states[0]["raft"]["leader"].as_u64()?;
        let agreed = states.iter().all(|s| {
            s["raft"]["leader"] == lead && s["raft"]["catalog_version"].as_u64() >= Some(2)
        });
        let ready = nodes.iter().all(|n| {
            n.http("GET", "/-/ready", &[])
                .is_ok_and(|(status, _)| status == 200)
        });
        (agreed && ready).then_some(lead)
    });
    let old = (leader - 1) as usize;
    let ingress = &nodes[(leader % 3) as usize];
    let ids: Vec<String> = (0..1000)
        .map(|i| i.to_string())
        .filter(|id| {
            let (primary, secondary) = pair(tablet(ScopeId::DEFAULT, "leader_stop_probe", id));
            primary != leader && secondary != leader
        })
        .take(4)
        .collect();
    assert_eq!(ids.len(), 4);

    let pid = nodes[old].child.as_ref().unwrap().id();
    let started = Instant::now();
    let mut signalled = None;
    let mut failures = Vec::new();
    let mut writes = 0;
    // Cover the new leader's silence window, about 7 seconds after the last lease grant of the
    // stopped leader, with a margin.
    while started.elapsed() < Duration::from_secs(15) {
        if signalled.is_none() && started.elapsed() >= Duration::from_secs(2) {
            let kill = Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status()
                .unwrap();
            assert!(kill.success());
            signalled = Some(Instant::now());
        }
        let timestamp = TIME_MS + writes * 1000;
        let samples: Vec<_> = ids
            .iter()
            .map(|id| ("leader_stop_probe", id.as_str(), timestamp, writes as f64))
            .collect();
        let (status, body) = push(ingress, "", &samples).unwrap();
        if status != 204 {
            failures.push(format!(
                "{:?} after start: HTTP {status} {}",
                started.elapsed(),
                String::from_utf8_lossy(&body)
            ));
        }
        writes += 1;
        thread::sleep(Duration::from_millis(50));
    }
    let exit = nodes[old].child.take().unwrap().wait().unwrap();
    assert!(exit.success(), "stopped leader exit: {exit:?}");
    assert!(
        failures.is_empty(),
        "{} of {writes} writes failed: {failures:#?}",
        failures.len()
    );

    let log = fs::read_to_string(nodes[old].dir.join("first.log")).unwrap();
    let successor = log
        .lines()
        .find_map(|line| {
            line.contains("handed Raft leadership")
                .then(|| line.rsplit_once("successor="))
                .flatten()
        })
        .map(|(_, id)| id)
        .unwrap_or_else(|| panic!("no leadership handoff in the stopped leader's log:\n{log}"))
        .parse::<u64>()
        .unwrap();
    assert_ne!(successor, leader);
    let survivors = nodes.iter().filter(|n| n.id != leader);
    for node in survivors {
        let status = node.status().unwrap();
        assert_eq!(status["raft"]["leader"], successor, "node {}", node.id);
        assert!(status["raft"]["term"].as_u64() > Some(1));
    }
}

/// A crash of the control-plane leader's node: tablets without a replica on it never refuse a
/// write, because routing snapshots outlast the election, and its tablets move within the
/// failover bound, because the successor continues the failure detector from what it heard as a
/// follower and counts its silence from the newest contact its voters report.
#[test]
fn tablet_product_leader_crash_moves_its_tablets_within_the_failover_bound() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, _) = start_nodes(temp.path(), json!({"cluster": "leader-crash"}));
    let leader = eventually("three ready voters agree on a leader", || {
        let states = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<Vec<_>>>()?;
        let lead = states[0]["raft"]["leader"].as_u64()?;
        let agreed = states.iter().all(|s| {
            s["raft"]["leader"] == lead && s["raft"]["catalog_version"].as_u64() >= Some(2)
        });
        let ready = nodes.iter().all(|n| {
            n.http("GET", "/-/ready", &[])
                .is_ok_and(|(status, _)| status == 200)
        });
        (agreed && ready).then_some(lead)
    });
    let ingress = (leader % 3) as usize;
    let pick = |keep: &dyn Fn(u64, u64) -> bool| -> Vec<String> {
        (0..2000)
            .map(|i| i.to_string())
            .filter(|id| {
                let (primary, secondary) = pair(tablet(ScopeId::DEFAULT, "leader_crash_probe", id));
                keep(primary, secondary)
            })
            .take(2)
            .collect()
    };
    let surviving = pick(&|p, s| p != leader && s != leader);
    let mut moved = pick(&|p, _| p == leader);
    moved.extend(pick(&|_, s| s == leader));
    assert!(surviving.len() == 2 && moved.len() == 4);

    let started = Instant::now();
    let mut crashed = None;
    let mut surviving_failures = Vec::new();
    let mut moved_failures = Vec::new();
    let mut writes = 0;
    while started.elapsed() < Duration::from_secs(22) {
        if crashed.is_none() && started.elapsed() >= Duration::from_secs(2) {
            nodes[(leader - 1) as usize].kill();
            crashed = Some(Instant::now());
        }
        let timestamp = TIME_MS + writes * 1000;
        for (group, failures) in [
            (&surviving, &mut surviving_failures),
            (&moved, &mut moved_failures),
        ] {
            for id in group {
                let sample = [("leader_crash_probe", id.as_str(), timestamp, writes as f64)];
                let (status, body) = push(&nodes[ingress], "", &sample).unwrap();
                if status != 204 {
                    let after = crashed.map(|at| at.elapsed());
                    failures.push((
                        after,
                        format!("{id}: HTTP {status} {}", String::from_utf8_lossy(&body)),
                    ));
                }
            }
        }
        writes += 1;
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        surviving_failures.is_empty(),
        "writes to tablets without a replica on the crashed leader failed: {surviving_failures:#?}"
    );
    let last = moved_failures
        .iter()
        .map(|(after, _)| after.expect("no write failed before the crash"))
        .max();
    assert!(
        last.is_some_and(|last| last < Duration::from_secs(12)),
        "tablets with a replica on the crashed leader refused writes until {last:?}: {moved_failures:#?}"
    );
    let survivors: Vec<_> = nodes.iter().filter(|n| n.id != leader).collect();
    let term = survivors[0].status().unwrap()["raft"]["term"]
        .as_u64()
        .unwrap();
    assert!(term > 1);
    for node in survivors {
        let status = node.status().unwrap();
        assert_ne!(status["raft"]["leader"], leader, "node {}", node.id);
    }
}

/// A node that stays away longer than the dead-node delay is replaced for good: its interim
/// replacements copy the history, the cluster stops counting on its disk and reclaims it when it
/// returns, and the copied history then serves reads after the original primary fails too.
#[test]
fn tablet_product_long_outage_backfills_history_onto_the_interim_replica() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = start_nodes(
        temp.path(),
        json!({"cluster": "long-outage", "dead_node_delay": "2s"}),
    );
    let leader = eventually("three ready voters agree on a leader", || {
        let states = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<Vec<_>>>()?;
        let lead = states[0]["raft"]["leader"].as_u64()?;
        let agreed = states.iter().all(|s| {
            s["raft"]["leader"] == lead && s["raft"]["catalog_version"].as_u64() >= Some(2)
        });
        let ready = nodes.iter().all(|n| {
            n.http("GET", "/-/ready", &[])
                .is_ok_and(|(status, _)| status == 200)
        });
        (agreed && ready).then_some(lead)
    });
    // The tablet's primary and secondary are the two nodes that do not lead the control plane,
    // so neither failure below needs an election; the leader holds the interim replica.
    let (id, tid) = (0..5000)
        .map(|i| i.to_string())
        .find_map(|id| {
            let tid = tablet(ScopeId::DEFAULT, "outage_probe", &id);
            let (p, s) = pair(tid);
            (p != leader && s != leader).then_some((id, tid))
        })
        .unwrap();
    let (primary, secondary) = pair(tid);
    let node = |id: u64| (id - 1) as usize;
    let history: Vec<_> = (0..5)
        .map(|k| {
            (
                "outage_probe",
                id.as_str(),
                TIME_MS + k * 1000,
                (k + 1) as f64,
            )
        })
        .collect();
    let (status, body) =
        after_takeover("history write", || push(&nodes[node(leader)], "", &history));
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
    let expect_history = |ingress: &Node| {
        for k in 0..5 {
            let (status, body) = after_takeover("history read", || {
                query(ingress, "", "sum(outage_probe)", TIME_MS / 1000 + k)
            });
            let values = query_values(
                ingress,
                "",
                "sum(outage_probe)",
                TIME_MS / 1000 + k,
                (status, body),
            );
            assert_eq!(
                values,
                [(k + 1).to_string()],
                "history at +{k}s through node {}",
                ingress.id
            );
        }
    };
    expect_history(&nodes[node(leader)]);

    // The secondary crashes and stays away: after failure detection the leader's node holds an
    // interim replica, which copies the history once the dead-node delay has passed.
    nodes[node(secondary)].kill();
    wait_for_placement(&nodes[node(leader)], tid, (primary, leader));
    let secondary_coverage = || {
        let (code, bytes) = nodes[node(leader)]
            .http("GET", "/api/v1/status/cluster", &[])
            .ok()?;
        if code != 200 {
            return None;
        }
        let status: Value = serde_json::from_slice(&bytes).ok()?;
        let tablet = status["data"]["tablets"]
            .as_array()?
            .iter()
            .find(|entry| entry["tablet_id"] == tid && entry["secondary_node"] == leader)?;
        if tablet["secondary_healthy"] != true {
            return None;
        }
        tablet["secondary_caught_up"].as_bool()
    };
    eventually("online interim has no historical coverage", || {
        (secondary_coverage() == Some(false)).then_some(())
    });
    wait_for_dual_coverage(
        &nodes[node(leader)],
        "the interim replica holds the history",
    );
    eventually("verified historical coverage in status", || {
        (secondary_coverage() == Some(true)).then_some(())
    });
    let repair = nodes[node(leader)].status().unwrap()["storage"]["repair"].clone();
    assert!(repair["backfill_rows"].as_u64() >= Some(5), "{repair}");
    assert!(
        repair["last_backfill_success_ms"].as_u64() > Some(0),
        "{repair}"
    );
    let (status, body) = nodes[node(leader)]
        .http("GET", "/api/v1/status/cluster", &[])
        .unwrap();
    assert_eq!(status, 200);
    let view: Value = serde_json::from_slice(&body).unwrap();
    let replacement = view["data"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node_id"] == leader)
        .unwrap();
    assert!(replacement["repair"]["backfill_rows"].as_u64() >= Some(5));

    // When it returns, nothing needs its copies any more.
    nodes[node(secondary)].start(&config, false);
    eventually(
        "the returned node reclaims the copies it no longer serves",
        || {
            let status = nodes[node(secondary)].status().ok()?;
            let held = status["storage"]["tablets"]
                .as_array()?
                .iter()
                .any(|r| r["tablet"] == tid);
            (!held).then_some(())
        },
    );

    // The original primary fails as well. The leader's backfilled copy takes over and serves the
    // whole history; the returned node becomes the new interim replica and copies it in turn.
    nodes[node(primary)].kill();
    wait_for_placement(&nodes[node(leader)], tid, (leader, secondary));
    wait_for_dual_coverage(
        &nodes[node(leader)],
        "the backfilled replica holds the history",
    );
    expect_history(&nodes[node(leader)]);
    expect_history(&nodes[node(secondary)]);
}

#[test]
fn tablet_product_honors_per_route_shared_width() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = start_nodes(
        temp.path(),
        json!({
            "cluster": "shared-width",
            "route_key_shared_k": {"wide": 32}
        }),
    );
    let wait_for_catalog = |nodes: &[Node]| {
        eventually("shared placement voters ready", || {
            let states = nodes
                .iter()
                .map(|node| node.status().ok())
                .collect::<Option<Vec<_>>>()?;
            let leader = states.first()?["raft"]["leader"].as_u64()?;
            let term = states.first()?["raft"]["term"].as_u64()?;
            states
                .iter()
                .all(|state| {
                    state["raft"]["leader"] == leader
                        && state["raft"]["term"] == term
                        && state["raft"]["catalog_version"].as_u64().unwrap_or(0) >= 2
                })
                .then_some(())
        });
    };
    let watermarks = |nodes: &[Node]| {
        nodes
            .iter()
            .flat_map(|node| {
                let status = node.status().unwrap();
                status["storage"]["tablets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|row| row["role"] == "Primary")
                    .map(|row| {
                        (
                            row["tablet"].as_u64().unwrap(),
                            row["committed"].as_u64().unwrap(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<BTreeMap<_, _>>()
    };
    let ids = (0..512).map(|id| id.to_string()).collect::<Vec<_>>();
    let samples = ids
        .iter()
        .map(|id| ("shared_width_probe", id.as_str(), TIME_MS, 1.0))
        .collect::<Vec<_>>();
    let expression = "sum(shared_width_probe)";
    wait_for_catalog(&nodes);
    wait_for_query_readiness(&nodes[0], "", expression, &[]);
    for (route, width) in [("/r/narrow", 4), ("/r/wide", 32)] {
        register(&nodes[1], route);
        wait_for_query_readiness(&nodes[2], route, expression, &[]);
        let before = watermarks(&nodes);
        let (status, body) = push(&nodes[1], route, &samples).unwrap();
        assert_eq!(status, 204, "{route}: {}", String::from_utf8_lossy(&body));
        let after = watermarks(&nodes);
        let touched = after
            .into_iter()
            .filter_map(|(tablet, committed)| (committed > before[&tablet]).then_some(tablet))
            .collect::<BTreeSet<_>>();
        assert_eq!(touched.len(), width, "{route}: {touched:?}");
        assert_receipts(&nodes, &touched, 1, route);
        wait_for_query_readiness(&nodes[2], route, expression, &["512"]);
    }
    nodes[2].kill();
    nodes[2].start(&config, false);
    wait_for_catalog(&nodes);
    wait_for_query_readiness(&nodes[2], "/r/wide", expression, &["512"]);
}

#[test]
fn tablet_product_cardinality_quotas_follow_the_primary() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = start_nodes(
        temp.path(),
        json!({
            "cluster": "cardinality-quotas",
            "cardinality_quotas": {
                "scopes": {
                    "limited-a": {"max_active_series": 1},
                    "limited-rate": {"max_active_series": 20, "new_series_burst": 1, "max_new_series_per_hour": 0}
                },
                // 32 tablets in SHARED => cluster ceiling 32 gives exactly 1 active series per shard.
                "tenants": {"limited-tenant": {"max_active_series": 32}}
            }
        }),
    );
    let routes = [
        "/r/limited-a",
        "/r/serving-b",
        "/r/limited-rate",
        "/r/limited-tenant:one",
        "/r/limited-tenant:two",
    ];
    wait_for_ready_ingresses(&nodes);
    let metric = "quota_probe";
    for route in routes {
        eventually("RouteKey registration", || {
            match push(&nodes[0], route, &[]) {
                Ok((503, _)) | Err(_) => None,
                Ok((status, body)) => {
                    assert_eq!(status, 204, "{route}: {}", String::from_utf8_lossy(&body));
                    Some(())
                }
            }
        });
    }
    let [a, b, rate, tenant_one, tenant_two] = routes;
    for route in routes {
        wait_for_query_readiness(&nodes[0], route, metric, &[]);
    }

    // Under cluster-wide conservative shard budgeting (W8 Step 9), with 32 tablets (128 slots each,
    // 1 macro-segment per tablet), a limit of 1 is assigned to the lowest-ID reachable tablet.
    let funded_tablet = |scope: ScopeId| -> u64 {
        select_shared_macro_subset(scope, 32, 4)
            .unwrap()
            .into_iter()
            .map(|m| u64::from(m) + 1)
            .min()
            .unwrap()
    };
    let labels = |scope| {
        let mut by_tablet = BTreeMap::new();
        for i in 0..256 {
            let label = i.to_string();
            by_tablet
                .entry(tablet(ScopeId(scope), metric, &label))
                .or_insert(label);
        }
        by_tablet
    };
    let a_labels = labels(2);
    let b_labels = labels(3);
    let a_funded_tablet = funded_tablet(ScopeId(2));
    let mut a_funded_labels = (0..)
        .map(|i| i.to_string())
        .filter(|label| tablet(ScopeId(2), metric, label) == a_funded_tablet);
    let a1 = a_funded_labels.next().unwrap();
    let a2 = a_funded_labels.next().unwrap();
    let (&a_other_tablet, a_other) = a_labels
        .iter()
        .find(|&(&tid, _)| tid != a_funded_tablet)
        .expect("limited-a spans multiple reachable tablets");
    let primary = pair(a_funded_tablet).0;
    let (_, b_label) = b_labels
        .iter()
        .find(|&(&tid, _)| pair(tid).0 == primary)
        .or_else(|| b_labels.iter().next())
        .unwrap();
    let p = (primary - 1) as usize;
    let alternate = (p + 1) % 3;
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let one = [(metric, a1.as_str(), now, 1.0)];
    let two = [(metric, a2.as_str(), now, 2.0)];
    let other_shard = [(metric, a_other.as_str(), now, 4.0)];
    let serving = [(metric, b_label.as_str(), now, 7.0)];
    let barrier = std::sync::Barrier::new(3);

    // Race two cold writes on limited-a's funded tablet. B writes concurrently.
    let (first, second) = thread::scope(|scope| {
        let first = scope.spawn(|| {
            barrier.wait();
            push(&nodes[p], a, &one).unwrap()
        });
        let second = scope.spawn(|| {
            barrier.wait();
            push(&nodes[alternate], a, &two).unwrap()
        });
        barrier.wait();
        let (status, body) = push(&nodes[(p + 2) % 3], b, &serving).unwrap();
        assert_eq!(
            status,
            204,
            "B concurrent write: {}",
            String::from_utf8_lossy(&body)
        );
        (first.join().unwrap(), second.join().unwrap())
    });
    let (winner, winner_tablet, loser, rejection) = if first.0 == 204 {
        (one, a_funded_tablet, two, second)
    } else {
        assert_eq!(second.0, 204, "{}", String::from_utf8_lossy(&second.1));
        (two, a_funded_tablet, one, first)
    };
    let assert_quota = |(status, body): (u16, Vec<u8>), dimension| {
        let message = String::from_utf8_lossy(&body);
        assert_eq!(status, 429, "{message}");
        assert!(message.contains(dimension), "{message}");
    };
    assert_quota(rejection, "active_series");
    // Unfunded sibling tablet must also reject so cluster-wide active count never exceeds 1.
    assert_ne!(a_other_tablet, a_funded_tablet);
    assert_quota(
        push(&nodes[alternate], a, &other_shard).unwrap(),
        "active_series",
    );
    for node in [&nodes[p], &nodes[alternate]] {
        assert_quota(push(node, a, &loser).unwrap(), "active_series");
        assert_eq!(push(node, a, &winner).unwrap().0, 204, "exact retry at cap");
    }
    let (_, label, _, _) = winner[0];
    assert_eq!(
        push(&nodes[alternate], a, &[(metric, label, now + 1, 3.0)])
            .unwrap()
            .0,
        204
    );
    assert_eq!(
        values(&nodes[alternate], b, metric, (now + 999) / 1000),
        ["7"]
    );

    let rate_tablet = funded_tablet(ScopeId(4));
    let mut rate_labels = (256..)
        .map(|i| i.to_string())
        .filter(|label| tablet(ScopeId(4), metric, label) == rate_tablet);
    let rate_first = rate_labels.next().unwrap();
    let rate_later = rate_labels.next().unwrap();
    let rate_p = (pair(rate_tablet).0 - 1) as usize;
    // One token covers repeated labels within the same protobuf request. This
    // older backfill still consumes a new-series token without using active slots.
    let repeated = [
        (metric, rate_first.as_str(), TIME_MS, 1.0),
        (metric, rate_first.as_str(), TIME_MS + 1, 2.0),
    ];
    assert_eq!(push(&nodes[rate_p], rate, &repeated).unwrap().0, 204);
    assert_eq!(
        push(&nodes[(rate_p + 1) % 3], rate, &repeated).unwrap().0,
        204
    );
    assert_eq!(
        push(
            &nodes[rate_p],
            rate,
            &[(metric, rate_first.as_str(), now, 3.0)]
        )
        .unwrap()
        .0,
        204,
        "reactivating a known identity uses no new-series token"
    );
    assert_quota(
        push(
            &nodes[(rate_p + 1) % 3],
            rate,
            &[(metric, rate_later.as_str(), now, 1.0)],
        )
        .unwrap(),
        "new_series_rate",
    );

    let tenant_a = labels(5);
    let mut tenant_second_route = tenant_two.to_string();
    let mut tenant_b = labels(6);
    if !tenant_a.keys().any(|tid| tenant_b.contains_key(tid)) {
        // If ScopeId(5) and ScopeId(6) have disjoint 4-macro subsets, register one more subkey
        // under `limited-tenant` that shares a tablet with `limited-tenant:one`.
        for extra in 7u32..32 {
            let route = format!("/r/limited-tenant:sub{extra}");
            eventually("extra tenant RouteKey registration", || {
                match push(&nodes[0], &route, &[]) {
                    Ok((503, _)) | Err(_) => None,
                    Ok((status, body)) => {
                        assert_eq!(status, 204, "{route}: {}", String::from_utf8_lossy(&body));
                        Some(())
                    }
                }
            });
            let candidate = labels(extra);
            if tenant_a.keys().any(|tid| candidate.contains_key(tid)) {
                wait_for_query_readiness(&nodes[0], &route, metric, &[]);
                tenant_second_route = route;
                tenant_b = candidate;
                break;
            }
        }
    }
    let (tenant_primary, left, right) = tenant_a
        .iter()
        .find_map(|(&tid, left)| {
            tenant_b
                .get(&tid)
                .map(|right| (pair(tid).0, left.as_str(), right.as_str()))
        })
        .expect(
            "limited-tenant subkeys must share a tablet to exercise per-shard namespace ceiling",
        );
    assert_eq!(
        push(&nodes[0], tenant_one, &[(metric, left, now, 1.0)])
            .unwrap()
            .0,
        204
    );
    assert_quota(
        push(
            &nodes[tenant_primary as usize % 3],
            &tenant_second_route,
            &[(metric, right, now, 1.0)],
        )
        .unwrap(),
        "active_series",
    );

    // Force the restart check to account for checkpointed data, even when the
    // live WAL no longer contains the winning series' first writes.
    eventually("active quota data checkpoint", || {
        let status = nodes[p].status().ok()?;
        status["storage"]["tablets"]
            .as_array()?
            .iter()
            .any(|replica| {
                replica["tablet"] == winner_tablet
                    && replica["checkpoint_cut"]
                        .as_u64()
                        .is_some_and(|cut| cut >= 2)
            })
            .then_some(())
    });
    nodes[p].kill();
    nodes[p].start(&config, false);
    eventually("on-disk active quota after primary restart", || {
        let reply = push(&nodes[alternate], a, &loser).ok()?;
        if reply.0 == 503 {
            return None;
        }
        assert_quota(reply, "active_series");
        Some(())
    });
    assert_eq!(push(&nodes[alternate], a, &winner).unwrap().0, 204);
}

// Leases and placements can converge at different times. Retry an unavailable
// response, but check the first successful response (including partial vectors).
fn after_takeover(
    label: &str,
    mut request: impl FnMut() -> std::io::Result<(u16, Vec<u8>)>,
) -> (u16, Vec<u8>) {
    let deadline = Instant::now() + Duration::from_secs(35);
    loop {
        let (status, body) = request().expect(label);
        if status != 503 {
            return (status, body);
        }
        assert!(
            Instant::now() < deadline,
            "{label}: still HTTP 503: {}",
            String::from_utf8_lossy(&body)
        );
        thread::sleep(Duration::from_millis(125));
    }
}

fn check_probe_pair(node: &Node, ids: [&str; 2], offset: i64, expected: [&str; 2]) {
    let label = format!("cross_probe on node {} at +{offset}s", node.id);
    let (status, body) = after_takeover(&label, || {
        query(node, "", "cross_probe", TIME_MS / 1000 + offset)
    });
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let response: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(response["status"], "success");
    assert_eq!(response["data"]["resultType"], "vector");
    let rows = response["data"]["result"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{label}: {rows:?}");
    for (id, value) in ids.into_iter().zip(expected) {
        assert!(
            rows.iter()
                .any(|r| r["metric"]["id"] == id && r["value"][1] == value),
            "{label}: expected {id}={value}, got {rows:?}"
        );
    }
    eprintln!("{label}: ids={ids:?} values={expected:?}");
}

fn write_probe_pair(node: &Node, ids: [&str; 2], offset: i64, values: [f64; 2]) {
    let samples: [_; 2] =
        std::array::from_fn(|i| ("cross_probe", ids[i], TIME_MS + offset * 1000, values[i]));
    let label = format!("write cross_probe through node {} at +{offset}s", node.id);
    let (status, body) = after_takeover(&label, || push(node, "", &samples));
    assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
    eprintln!("{label}: HTTP {status} ids={ids:?} values={values:?}");
}

// A live image includes complete frames since the checkpoint. Only the writer knows
// whether sync has returned. Never turn a failed read into an older observation.
fn read_raft_disk_state(node_dir: &Path) -> Result<Value, String> {
    let image =
        hourwing_cluster::control_plane::read_raft_state_image(&node_dir.join("raft-state.json"))?;
    serde_json::from_slice(&image).map_err(|err| format!("decode Raft state image: {err}"))
}

fn raft_disk_state(node: &Node) -> Value {
    read_raft_disk_state(&node.dir.join("disk"))
        .unwrap_or_else(|err| panic!("node {} Raft state: {err}", node.id))
}

#[test]
fn tablet_product_interrupted_boot_has_empty_raft_log_and_rejects_missing_state() {
    let temp = tempfile::tempdir().unwrap();
    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = reserved.local_addr().unwrap().to_string();
    let (mut nodes, _, config) = prepare_storage_cluster_named(
        temp.path(),
        json!({"cluster": "interrupted-boot"}),
        3,
        8,
        |peer| json!(peer),
    );
    let node = &mut nodes[0];
    // As in the Compose quickstart, fail after enrollment but before genesis.
    node.start_with_options(&config, true, &["--peer-listen", &addr]);
    let exit = node.child.take().unwrap().wait().unwrap();
    let log = fs::read_to_string(node.dir.join("first.log")).unwrap();
    assert!(
        !exit.success() && log.contains(&format!("bind tablet RPC {addr}")),
        "{log}"
    );
    let disk = node.dir.join("disk");
    assert!(disk.join("tablet-enrolled").is_file());
    assert!(disk.join("tablet-genesis-pending").is_file());
    assert_eq!(raft_disk_state(node)["log"], json!({}));

    let raft = disk.join("raft-state.json");
    fs::rename(&raft, temp.path().join("saved-raft")).unwrap();
    assert!(read_raft_disk_state(&disk).is_err());
    node.start_with_options(&config, false, &["--peer-listen", &addr]);
    let exit = node.child.take().unwrap().wait().unwrap();
    let log = fs::read_to_string(node.dir.join("restart.log")).unwrap();
    assert!(
        !exit.success() && log.contains("open raft-state.json"),
        "{log}"
    );
    assert!(!raft.try_exists().unwrap());
}

fn placement(state: &Value, tablet: u64) -> &Value {
    state["catalog"]["tablets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["tablet_id"] == tablet)
        .unwrap()
}

// Correlate the public write ACK with both members' own durable and committed
// prefixes and the placement observed on a live Raft voter.
fn check_live_receipts(nodes: &[Node], tablets: [u64; 2], previous: [u64; 2]) -> [u64; 2] {
    let raft = raft_disk_state(nodes.iter().find(|n| n.child.is_some()).unwrap());
    std::array::from_fn(|i| {
        let tid = tablets[i];
        let t = placement(&raft, tid);
        let committed =
            [("primary", "Primary"), ("secondary", "Secondary")].map(|(field, role)| {
                let id = t[field]
                    .as_u64()
                    .unwrap_or_else(|| panic!("tablet placement {t}"));
                let node = &nodes[(id - 1) as usize];
                assert!(
                    node.child.is_some(),
                    "member {id} of tablet {tid} is stopped"
                );
                let state = node.status().unwrap();
                let replica = state["storage"]["tablets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|r| r["tablet"] == tid)
                    .expect("live replica");
                assert_eq!(replica["role"], role, "node {}: {replica}", node.id);
                assert_eq!(replica["epoch"], t["epoch"], "node {}: {replica}", node.id);
                let seq = replica["committed"].as_u64().unwrap();
                assert!(
                    seq > previous[i] && replica["durable"].as_u64().unwrap() >= seq,
                    "node {}: {replica}, prior committed {}",
                    node.id,
                    previous[i]
                );
                eprintln!("write receipt node={} tablet={replica}", node.id);
                seq
            });
        assert_eq!(
            committed[0], committed[1],
            "different committed prefixes for tablet {tid}"
        );
        committed[0]
    })
}

// RF=2 tolerates one failure at a time. Waits until every tablet has two members that both hold
// its whole committed history and no former member's copy is still needed.
fn wait_for_dual_coverage(node: &Node, label: &str) -> Value {
    wait_for_dual_coverage_with(label, || raft_disk_state(node))
}

fn wait_for_dual_coverage_with(label: &str, observe: impl Fn() -> Value) -> Value {
    eventually(label, || {
        let raft = observe();
        let covered = raft["catalog"]["tablets"].as_array()?.iter().all(|t| {
            let committed = t["committed_seq"].as_u64().unwrap_or(0);
            let verified = |role: &str| {
                t[format!("{role}_caught_up")] == true
                    && t[format!("{role}_verified_seq")]
                        .as_u64()
                        .is_some_and(|seq| seq >= committed)
            };
            !t["secondary"].is_null()
                && verified("primary")
                && verified("secondary")
                && t["retained_donors"]
                    .as_object()
                    .is_none_or(|donors| donors.is_empty())
        });
        covered.then_some(raft)
    })
}

/// Waits until the local catalog on `node` places `tablet` on `(primary, secondary)`.
fn wait_for_placement(node: &Node, tablet: u64, (primary, secondary): (u64, u64)) {
    eventually(
        &format!("tablet {tablet} on nodes {primary} and {secondary}"),
        || {
            let raft = raft_disk_state(node);
            let t = placement(&raft, tablet);
            (t["primary"] == primary && t["secondary"] == secondary).then_some(())
        },
    );
}

// The two active probes each belong to one primary. Read metrics first so a
// status request cannot mask a stale maintenance gauge by refreshing it.
fn check_active_primaries(nodes: &[Node], ingress: usize, tablets: [u64; 2]) {
    eventually("active counts follow current primaries", || {
        let raft = raft_disk_state(&nodes[ingress]);
        for node in nodes.iter().filter(|n| n.child.is_some()) {
            let expected = tablets
                .iter()
                .filter(|&&t| placement(&raft, t)["primary"] == node.id)
                .count();
            let (code, body) = node.http("GET", "/metrics", &[]).unwrap();
            assert_eq!(code, 200);
            let gauge = format!("hourwing_active_series {expected}");
            if !std::str::from_utf8(&body)
                .unwrap()
                .lines()
                .any(|l| l == gauge)
            {
                return None;
            }
        }
        let (code, body) = nodes[ingress]
            .http("GET", "/api/v1/status/cluster", &[])
            .unwrap();
        assert_eq!(code, 200);
        let response: Value = serde_json::from_slice(&body).unwrap();
        let summary = &response["data"]["summary"];
        (summary["total_active_series"] == 2
            && summary["active_series_by_route"]
                .as_array()?
                .iter()
                .any(|r| r["scope_id"] == ScopeId::DEFAULT.0 && r["active_series"] == 2))
        .then_some(())
    });
}

#[test]
fn tablet_product_three_processes() {
    let parent = std::env::var_os("HOURWING_PRODUCT_TEST_DIR").map(PathBuf::from);
    let temporary = parent.is_none().then(|| tempfile::tempdir().unwrap());
    let root = parent
        .as_deref()
        .unwrap_or_else(|| temporary.as_ref().unwrap().path());
    fs::create_dir_all(root).unwrap();
    assert!(
        fs::read_dir(root).unwrap().next().is_none(),
        "test root must be empty"
    );
    eprintln!("three-process evidence at {}", root.display());
    let (mut nodes, _, config) = start_nodes(root, json!({"cluster":"local-three-process"}));
    let foreign = root.join("foreign-tls");
    issue_certificates(&root.join("hourwing-test-server"), &foreign);
    let (leader, original_term) = eventually("initial catalog and three voters", || {
        let states: Vec<_> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let lead = states[0]["raft"]["leader"].as_u64()?;
        let term = states[0]["raft"]["term"].as_u64()?;
        states
            .iter()
            .all(|s| {
                s["raft"]["leader"] == lead
                    && s["raft"]["term"] == term
                    && s["raft"]["catalog_version"] == 2
                    && s["raft"]["members"] == json!([1, 2, 3])
            })
            .then_some((lead, term))
    });
    for node in &nodes {
        let status = node.status().unwrap();
        assert_eq!(status["storage"]["pid"], node.child.as_ref().unwrap().id());
        assert_eq!(status["storage"]["node"], node.id);
        assert_eq!(
            status["storage"]["directory"].as_str().unwrap(),
            node.dir
                .join("disk")
                .canonicalize()
                .unwrap()
                .to_str()
                .unwrap()
        );
        let local_dirs: Vec<_> = fs::read_dir(node.dir.join("disk"))
            .unwrap()
            .map(|d| d.unwrap())
            .filter(|d| d.file_type().unwrap().is_dir())
            .map(|d| d.file_name())
            .collect();
        assert_eq!(local_dirs, [format!("node-{}", node.id).as_str()]);
        // Peer RPC refuses a client certificate issued by another cluster CA.
        assert!(node.status_as(&foreign).is_err());
        eventually(
            &format!("client listener on node {}", node.id),
            || match node.http("POST", "/internal/checkpoint", &[]) {
                Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => None,
                reply => {
                    assert_eq!(reply.unwrap().0, 404);
                    Some(())
                }
            },
        );
        for path in [
            "/internal/force_merge",
            "/r/maintenance-probe/internal/checkpoint",
            "/r/maintenance-probe/internal/force_merge",
        ] {
            assert_eq!(node.http("POST", path, &[]).unwrap().0, 404, "{path}");
        }
        eprintln!(
            "initial pid={} node={} leader={leader} term={original_term} entry={} peer={} disk={}",
            status["storage"]["pid"],
            node.id,
            node.external,
            node.peer,
            status["storage"]["directory"]
        );
    }

    // Choose an allocated scope whose four macro tablets all have their two replicas on the survivors.
    // Other scopes keep the full three-process placement. Fill Raft with real RouteKey registrations.
    let survivor_scope = (2..20_000_u32)
        .map(ScopeId)
        .find(|&scope| {
            select_shared_macro_subset(scope, 32, 4)
                .unwrap()
                .into_iter()
                .all(|m| {
                    let (p, s) = pair(u64::from(m) + 1);
                    p != leader && s != leader
                })
        })
        .unwrap();
    let survivor_route = format!("/r/survive-{}", survivor_scope.0);
    let survivors: Vec<_> = (1..=3)
        .filter(|id| *id != leader)
        .map(|id| (id - 1) as usize)
        .collect();
    let ingress = survivors[0];
    let query_node = survivors[1];

    let original_wals: BTreeMap<_, _> = nodes
        .iter()
        .map(|node| {
            let active = node.status().unwrap()["storage"]["active_wal_segment"]
                .as_u64()
                .unwrap();
            let path = node.pool_dir().join(format!("wal-{active:016x}.log"));
            assert!(path.is_file(), "initial active WAL {}", path.display());
            (node.id, path)
        })
        .collect();

    // Seed one tablet that will lose its primary and one that will lose its secondary.
    let mut cross_labels = BTreeMap::new();
    for ix in 0..1000 {
        let label = ix.to_string();
        let tid = tablet(ScopeId::DEFAULT, "cross_probe", &label);
        cross_labels.entry(pair(tid).0).or_insert((tid, label));
    }
    let (a_tablet, a) = cross_labels.remove(&leader).unwrap();
    let (b_tablet, b) = cross_labels
        .into_values()
        .find(|(t, _)| pair(*t).1 == leader)
        .unwrap();
    let tablets = [a_tablet, b_tablet];
    let ids = [a.as_str(), b.as_str()];
    let samples = [
        ("cross_probe", a.as_str(), TIME_MS, 42.0),
        ("cross_probe", b.as_str(), TIME_MS, 7.0),
    ];
    // The default-scope selector fans out to tablets on all three primaries, even when empty.
    // Raft catalog and membership readiness can precede the first storage lease on a primary.
    wait_for_query_readiness(&nodes[query_node], "", "sum(cross_probe)", &[]);
    let (status, body) = push(&nodes[ingress], "", &samples).unwrap();
    assert_eq!(
        status,
        204,
        "initial write: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        values(&nodes[query_node], "", "sum(cross_probe)", TIME_MS / 1000),
        ["49"]
    );
    assert_receipts(&nodes, &BTreeSet::from([a_tablet, b_tablet]), 1, "initial");

    // Prove the read path preserved the stale NaN marker across process boundaries.
    let stale = [("cross_probe", a.as_str(), TIME_MS + 1_000, STALE)];
    let (status, body) = push(&nodes[ingress], "", &stale).unwrap();
    assert_eq!(status, 204, "stale: {}", String::from_utf8_lossy(&body));
    assert_eq!(
        values(
            &nodes[query_node],
            "",
            "sum(cross_probe)",
            TIME_MS / 1000 + 1
        ),
        ["7"]
    );

    // Automatic maintenance must run on both replicas through the ordinary server path.
    let required: BTreeMap<_, _> = [(a_tablet, 2), (b_tablet, 1)].into_iter().collect();
    for node in &nodes {
        let local: Vec<_> = required
            .iter()
            .filter(|&(&tablet, _)| {
                let (primary, secondary) = pair(tablet);
                node.id == primary || node.id == secondary
            })
            .collect();
        if local.is_empty() {
            continue;
        }
        let (done, inspect_us) =
            eventually("checkpoint, compaction and physical WAL reclaim", || {
                let status = node.status().ok()?;
                let storage = &status["storage"];
                let maintenance = &storage["maintenance"];
                assert_eq!(storage["poisoned"], false, "{storage}");
                assert_eq!(maintenance["failed"], false, "{maintenance}");
                let cuts = storage["tablets"].as_array()?;
                let checkpointed = local.iter().all(|&(&tablet, &seq)| {
                    cuts.iter().any(|r| {
                        r["tablet"] == tablet
                            && r["checkpoint_cut"].as_u64().is_some_and(|cut| cut >= seq)
                    })
                });
                let parts: Vec<_> = fs::read_dir(node.pool_dir())
                    .ok()?
                    .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                    .collect();
                let has_l1 = parts
                    .iter()
                    .any(|name| name.starts_with("l1-") && name.ends_with(".part"));
                (checkpointed
                    && has_l1
                    && maintenance["checkpoint_parts"].as_u64()? > 0
                    && maintenance["compactions"].as_u64()? > 0
                    && maintenance["wal_segments_unlinked"].as_u64()? > 0
                    && !original_wals[&node.id].try_exists().unwrap())
                .then(|| (maintenance.clone(), storage["inspect_pool_lock_us"].clone()))
            });
        let (status, scrape) = node.http("GET", "/metrics", &[]).unwrap();
        assert_eq!(status, 200);
        let scrape = String::from_utf8(scrape).unwrap();
        assert!(scrape
            .lines()
            .any(|line| line.starts_with("hourwing_write_requests ")));
        assert!(scrape
            .lines()
            .any(|line| line.starts_with("cdb_write_requests ")));
        for name in [
            "checkpoint_rows_total",
            "checkpoint_parts_total",
            "compactions_total",
            "l0_splits_total",
            "wal_segments_unlinked_total",
        ] {
            let metric = format!("hourwing_tablet_maintenance_{name} ");
            let value = scrape
                .lines()
                .find_map(|line| line.strip_prefix(&metric))
                .unwrap();
            assert!(value.parse::<u64>().unwrap() > 0, "{metric}{value}");
        }
        for name in [
            "l1_merges_total",
            "pending_durable_staging_rows",
            "closed_wal_segments",
        ] {
            let metric = format!("hourwing_tablet_maintenance_{name} ");
            let value = scrape
                .lines()
                .find_map(|line| line.strip_prefix(&metric))
                .unwrap();
            assert!(value.parse::<u64>().is_ok(), "{metric}{value}");
        }
        for name in ["step", "manifest", "pool_lock"] {
            let metric = format!("hourwing_tablet_maintenance_{name}_duration_seconds_max ");
            let value = scrape
                .lines()
                .find_map(|line| line.strip_prefix(&metric))
                .unwrap();
            assert!(value.parse::<f64>().unwrap() > 0.0, "{metric}{value}");
        }
        assert!(scrape
            .lines()
            .any(|line| line == "hourwing_tablet_maintenance_failed 0"));
        assert!(scrape
            .lines()
            .any(|line| line == "hourwing_storage_poisoned 0"));
        for metric in [
            "hourwing_query_requests ",
            "hourwing_query_errors ",
            "hourwing_tablet_maintenance_manifest_publications_total ",
            "hourwing_primary_write_groups_total ",
            "hourwing_primary_write_wal_groups_total ",
            "hourwing_primary_write_replica_calls_total ",
            "hourwing_primary_write_commit_groups_total ",
            "hourwing_primary_write_queue_bytes ",
            "hourwing_primary_write_shared_flush_hints_total ",
            "hourwing_primary_write_maintenance_yield_microseconds_total ",
            "hourwing_identity_overlay_payload_bytes ",
            "hourwing_identity_slot_patch_bytes ",
            "hourwing_storage_replica_replay_entries ",
        ] {
            let value = scrape
                .lines()
                .find_map(|line| line.strip_prefix(metric))
                .unwrap_or_else(|| panic!("missing metric {metric}"));
            assert!(value.parse::<u64>().is_ok(), "{metric}{value}");
        }
        let (healthy_status, healthy_body) = node.http("GET", "/-/healthy", &[]).unwrap();
        assert_eq!(healthy_status, 200);
        assert_eq!(healthy_body, b"OK");
        let (ready_status, ready_body) = node.http("GET", "/-/ready", &[]).unwrap();
        assert_eq!(ready_status, 200);
        assert_eq!(ready_body, b"OK");
        let examined = done["max_tablets_examined"].as_u64().unwrap();
        assert!((1..=8).contains(&examined), "{done}");
        let probes = done["max_tablet_probes"].as_u64().unwrap();
        assert!((examined..=16).contains(&probes), "{done}");
        eprintln!(
            "node {} inspect_pool_lock_us={inspect_us} automatic maintenance {done}",
            node.id
        );
    }
    assert_eq!(
        values(&nodes[query_node], "", "sum(cross_probe)", TIME_MS / 1000),
        ["49"]
    );
    assert_eq!(
        values(
            &nodes[query_node],
            "",
            "sum(cross_probe)",
            TIME_MS / 1000 + 1
        ),
        ["7"]
    );

    for sid in 2..=survivor_scope.0 {
        register(&nodes[ingress], &format!("/r/survive-{sid}"));
    }
    assert_eq!(
        nodes[(leader - 1) as usize].status().unwrap()["raft"]["routes"]
            [format!("survive-{}", survivor_scope.0)],
        survivor_scope.0
    );
    let old = (leader - 1) as usize;
    // The historical probes are outside the active window. Add one current
    // series on each affected tablet to detect loss and double counting.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let active_ids = tablets.map(|tid| {
        (0..1000)
            .map(|i| i.to_string())
            .find(|id| tablet(ScopeId::DEFAULT, "active_probe", id) == tid)
            .unwrap()
    });
    let active_samples = active_ids
        .each_ref()
        .map(|id| ("active_probe", id.as_str(), now, 1.0));
    assert_eq!(push(&nodes[ingress], "", &active_samples).unwrap().0, 204);
    check_active_primaries(&nodes, ingress, tablets);
    let original = nodes[old].status().unwrap();
    let old_pid = nodes[old].kill();
    let (replacement, new_term) = eventually("two survivors elect a new Raft leader", || {
        let a = nodes[ingress].status().ok()?;
        let b = nodes[query_node].status().ok()?;
        let replacement = a["raft"]["leader"].as_u64()?;
        let term = a["raft"]["term"].as_u64()?;
        (replacement != leader && term > original_term && b["raft"]["leader"] == replacement)
            .then_some((replacement, term))
    });
    eprintln!("killed old leader={leader} pid={old_pid}; new leader={replacement} term={new_term}; old applied={}", original["raft"]["applied"]);
    let mut survivor_labels = BTreeMap::new();
    for ix in 0..100 {
        let label = ix.to_string();
        survivor_labels
            .entry(tablet(survivor_scope, "survivor_probe", &label))
            .or_insert(label);
    }
    let picked: Vec<_> = survivor_labels.iter().take(2).collect();
    assert_eq!(picked.len(), 2);
    let live_samples: Vec<_> = picked
        .iter()
        .map(|(_, label)| ("survivor_probe", label.as_str(), TIME_MS, 11.0))
        .collect();
    wait_for_query_readiness(
        &nodes[query_node],
        &survivor_route,
        "sum(survivor_probe)",
        &[],
    );
    let (status, body) = push(&nodes[ingress], &survivor_route, &live_samples).unwrap();
    assert_eq!(
        status,
        204,
        "leader-down write: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        values(
            &nodes[query_node],
            &survivor_route,
            "sum(survivor_probe)",
            TIME_MS / 1000
        ),
        ["22"]
    );
    assert_receipts(
        &nodes,
        &picked.iter().map(|(t, _)| **t).collect(),
        1,
        "leader-down",
    );

    // The original voter stays dead through old-data reads, new writes, both
    // storage receipts and a Raft snapshot beyond the old disk's log.
    for i in [ingress, query_node] {
        check_probe_pair(&nodes[i], ids, 0, ["42", "7"]);
    }
    write_probe_pair(&nodes[ingress], ids, 2, [55., 90.]);
    check_probe_pair(&nodes[query_node], ids, 2, ["55", "90"]);
    let first_seq = check_live_receipts(&nodes, tablets, [3, 2]);
    check_active_primaries(&nodes, ingress, tablets);

    // Make the old leader too far behind the retained log for append-only catch-up.
    for n in 0..42 {
        register(&nodes[ingress], &format!("/r/post-election-{n}"));
    }
    let current = (replacement - 1) as usize;
    eventually(
        "new leader compacted beyond the stopped voter's log",
        || {
            let s = nodes[current].status().ok()?;
            let snapshot_index = s["raft"]["snapshot"]["last_log_id"]["index"].as_u64()?;
            let old_index = original["raft"]["applied"]["index"].as_u64()?;
            (snapshot_index > old_index + 16).then_some(())
        },
    );

    nodes[old].start(&config, false);
    let (restored, persisted) = eventually(
        "old leader restarts from its disk and installs the missing snapshot",
        || {
            let s = nodes[old].status().ok()?;
            let l = nodes[current].status().ok()?;
            // Rejoining can commit a membership update between the status RPC
            // and the disk read. Compare the two at the same applied position.
            let disk = raft_disk_state(&nodes[old]);
            (disk["last_applied_log"] == s["raft"]["applied"]
                && disk["committed"] == s["raft"]["applied"]
                && disk["current_snapshot"][0] == s["raft"]["snapshot"]
                && s["raft"]["leader"] == replacement
                && s["raft"]["term"] == new_term
                && s["raft"]["applied"] == l["raft"]["applied"]
                && s["raft"]["catalog_version"] == l["raft"]["catalog_version"]
                && s["raft"]["snapshot_installs"].as_u64()?
                    > original["raft"]["snapshot_installs"].as_u64()?
                && s["raft"]["routes"]["post-election-41"].is_number())
            .then_some((s, disk))
        },
    );
    assert_ne!(restored["storage"]["pid"], old_pid);
    assert_eq!(restored["storage"]["node"], original["storage"]["node"]);
    assert_eq!(
        restored["storage"]["directory"],
        original["storage"]["directory"]
    );
    assert_eq!(restored["raft"]["members"], json!([1, 2, 3]));
    assert_eq!(
        restored["raft"]["routes"][format!("survive-{}", survivor_scope.0)],
        survivor_scope.0
    );
    assert_eq!(persisted["vote"], restored["raft"]["vote"]);
    assert_eq!(
        persisted["catalog"]["route_key_to_scope"],
        restored["raft"]["routes"]
    );
    assert!(persisted["current_snapshot"][1]
        .as_array()
        .is_some_and(|bytes| !bytes.is_empty()));
    let applied_index = persisted["last_applied_log"]["index"].as_u64().unwrap();
    let log = persisted["log"].as_object().unwrap();
    assert!(
        log.contains_key(&applied_index.to_string())
            || persisted["current_snapshot"][0]["last_log_id"]["index"] == applied_index
    );
    assert_eq!(
        persisted["catalog"]["catalog_version"],
        restored["raft"]["catalog_version"]
    );
    eprintln!(
        "restarted old leader node={leader} pid={} applied={} installed={} snapshot={}",
        restored["storage"]["pid"],
        restored["raft"]["applied"],
        restored["raft"]["snapshot_installs"],
        restored["raft"]["snapshot"]
    );
    // The returned voter takes both tablets back as a secondary that keeps its own history and
    // copies only the writes it missed; the interim replicas are then dropped.
    let repaired =
        wait_for_dual_coverage(&nodes[old], "the returned voter holds its tablets again");
    for tid in tablets {
        let t = placement(&repaired, tid);
        assert!(t["primary"] == leader || t["secondary"] == leader, "{t}");
    }
    let status = nodes[old].status().unwrap();
    let repair = &status["storage"]["repair"];
    assert!(repair["enrollments_kept"].as_u64() >= Some(2), "{repair}");
    assert_eq!(repair["enrollments_fresh"], 0, "{repair}");
    eprintln!("returned voter node={leader} repair={repair}");
    wait_for_query_readiness(&nodes[old], "", "sum(cross_probe)", &["49"]);
    assert_eq!(
        values(
            &nodes[query_node],
            "",
            "sum(cross_probe)",
            TIME_MS / 1000 + 1
        ),
        ["7"]
    );
    check_probe_pair(&nodes[old], ids, 2, ["55", "90"]);
    write_probe_pair(&nodes[old], ids, 3, [63., 3.]);
    check_probe_pair(&nodes[query_node], ids, 3, ["63", "3"]);
    let second_seq = check_live_receipts(&nodes, tablets, first_seq);
    let (status, body) = push(&nodes[query_node], &survivor_route, &live_samples).unwrap();
    assert_eq!(
        status,
        204,
        "new ingress: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        values(
            &nodes[old],
            &survivor_route,
            "sum(survivor_probe)",
            TIME_MS / 1000
        ),
        ["22"]
    );
    // A different voter now fails. The returned voter's disk serves both tablets,
    // including the writes it missed while it was offline.
    check_active_primaries(&nodes, old, tablets);
    nodes[query_node].kill();
    check_probe_pair(&nodes[old], ids, 0, ["42", "7"]);
    check_probe_pair(&nodes[old], ids, 2, ["55", "90"]);
    check_probe_pair(&nodes[old], ids, 3, ["63", "3"]);
    write_probe_pair(&nodes[ingress], ids, 4, [85., 12.]);
    for i in [old, ingress] {
        check_probe_pair(&nodes[i], ids, 4, ["85", "12"]);
    }
    let third_seq = check_live_receipts(&nodes, tablets, second_seq);

    // Remove the last continuously running process once the restarted node is
    // back. The first node's disk is now the only live disk that acknowledged
    // the +4s samples of the tablet the restarted node does not hold.
    nodes[query_node].start(&config, false);
    wait_for_query_readiness(&nodes[query_node], "", "sum(cross_probe)", &["49"]);
    check_probe_pair(&nodes[query_node], ids, 4, ["85", "12"]);
    wait_for_dual_coverage(&nodes[old], "the restarted node holds its tablets again");
    nodes[ingress].kill();
    for (offset, expected) in [
        (0, ["42", "7"]),
        (2, ["55", "90"]),
        (3, ["63", "3"]),
        (4, ["85", "12"]),
    ] {
        check_probe_pair(&nodes[query_node], ids, offset, expected);
    }
    write_probe_pair(&nodes[query_node], ids, 5, [51., 26.]);
    check_probe_pair(&nodes[old], ids, 5, ["51", "26"]);
    check_live_receipts(&nodes, tablets, third_seq);

    // Keep the actual primary up and hard-stop its current secondary. Even a
    // write routed directly to that primary cannot obtain a one-disk ACK.
    let raft = raft_disk_state(&nodes[old]);
    let t = placement(&raft, a_tablet);
    let primary = t["primary"].as_u64().unwrap() as usize - 1;
    let secondary = t["secondary"].as_u64().unwrap() as usize - 1;
    nodes[secondary].kill();
    let (status, body) = push(
        &nodes[primary],
        "",
        &[("cross_probe", ids[0], TIME_MS + 6_000, 99.)],
    )
    .unwrap();
    assert_eq!(
        status,
        503,
        "single surviving primary: {}",
        String::from_utf8_lossy(&body)
    );
    eprintln!(
        "single surviving primary={} tablet={a_tablet}: HTTP {status}",
        nodes[primary].id
    );
}

#[path = "tablet_product/strict_metadata.rs"]
mod strict_metadata;

#[path = "tablet_product/receipts.rs"]
mod receipts;

#[path = "tablet_product/scale.rs"]
mod scale;

#[path = "tablet_product/online.rs"]
mod online;

#[cfg(debug_assertions)]
#[path = "tablet_product/upgrade.rs"]
mod upgrade;

#[cfg(not(debug_assertions))]
#[test]
fn release_binary_ignores_test_versions() {
    let version = |forced: Option<&str>| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_hourwing"));
        cmd.arg("--version").env_remove("HOURWING_TEST_VERSIONS");
        if let Some(value) = forced {
            cmd.env("HOURWING_TEST_VERSIONS", value);
        }
        let output = cmd.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let actual = version(None);
    assert!(actual.contains("peer protocol") && actual.contains("cluster versions"));
    assert_eq!(version(Some("peer=9..=9,cluster=9..=9")), actual);
    assert_eq!(version(Some("invalid")), actual);
}

#[path = "tablet_product/names.rs"]
mod names;

#[path = "tablet_product/single.rs"]
mod single;

#[path = "tablet_product/otlp.rs"]
mod otlp;

#[path = "tablet_product/governance.rs"]
mod governance;

#[path = "tablet_product/isolation.rs"]
mod isolation;

#[path = "tablet_product/recovery.rs"]
mod recovery;

#[path = "tablet_product/backup.rs"]
mod backup;
#[path = "tablet_product/drain.rs"]
mod drain;

#[path = "tablet_product/membership.rs"]
mod membership;

#[test]
fn v1_wire_http_reply_framing_handles_reset_after_complete_and_rejects_truncation() {
    use std::io::Write as _;
    use std::net::{TcpListener, TcpStream};
    use std::time::Duration;

    // 1. Complete HTTP 400 rejection response (valid Content-Length) followed immediately by TCP RST
    // (triggered in pure safe Rust by closing server socket with unread client bytes in kernel recv buffer):
    // Client must stop at Content-Length boundary and return the complete 400 body.
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = br#"{"status":"error","errorType":"bad_data","error":"legacy backup V1 endpoint disabled"}"#;
        let srv = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            s.write_all(resp.as_bytes()).unwrap();
            s.write_all(body).unwrap();
            s.flush().unwrap();
            // Wait for client's trailing bytes to arrive unread, then close -> kernel emits TCP RST (errno 54).
            std::thread::sleep(Duration::from_millis(30));
            drop(s);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client
            .write_all(b"POST /x HTTP/1.1\r\n\r\n{\"cut_id\":\"dup-cut\"}")
            .unwrap();
        std::thread::sleep(Duration::from_millis(60));
        let (code, got) = backup::read_http_reply(&mut client)
            .expect("complete Content-Length response before RST must parse cleanly");
        srv.join().unwrap();
        assert_eq!(code, 400);
        assert_eq!(got.as_slice(), body.as_slice());
    }

    // 2. Truncated HTTP 400 (declares Content-Length: 100, sends only 10 bytes then EOF) MUST FAIL
    // with received-bytes and expected Content-Length evidence.
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            s.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 100\r\nConnection: close\r\n\r\n0123456789")
                .unwrap();
            drop(s);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let err =
            backup::read_http_reply(&mut client).expect_err("truncated body before EOF must fail");
        srv.join().unwrap();
        let msg = err.to_string();
        assert!(
            msg.contains("bytes_received=") && msg.contains("expected_content_length=100"),
            "truncated EOF error must report received bytes and expected length: {msg}"
        );
    }

    // 3. Truncated HTTP 400 followed by TCP RST MUST FAIL (never swallow reset on incomplete body)
    // and report bytes_received + expected_content_length.
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            s.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 100\r\nConnection: close\r\n\r\n0123456789")
                .unwrap();
            s.flush().unwrap();
            std::thread::sleep(Duration::from_millis(30));
            drop(s);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client
            .write_all(b"POST /x HTTP/1.1\r\n\r\n{\"cut_id\":\"dup-cut\"}")
            .unwrap();
        std::thread::sleep(Duration::from_millis(60));
        let err = backup::read_http_reply(&mut client)
            .expect_err("truncated body followed by RST must fail");
        srv.join().unwrap();
        let msg = err.to_string();
        assert!(
            msg.contains("bytes_received=") && msg.contains("expected_content_length=100"),
            "truncated RST error must report received bytes and expected length: {msg}"
        );
    }

    // 4. Empty EOF / no response MUST FAIL with bytes_received=0 evidence.
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            drop(s);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let err = backup::read_http_reply(&mut client).expect_err("empty EOF response must fail");
        srv.join().unwrap();
        let msg = err.to_string();
        assert!(
            msg.contains("bytes_received=0"),
            "empty EOF error must report bytes_received=0: {msg}"
        );
    }
}
