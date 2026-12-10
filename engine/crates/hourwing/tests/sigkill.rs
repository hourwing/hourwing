//! DESIGN.md 11 item 7: SIGKILL the real server binary at random points under concurrent
//! remote-write load; after each restart every acknowledged sample must be exported exactly.
//!
//! The client keeps an in-memory ledger of acknowledged samples and, like the durability-test
//! plan, appends each acknowledged batch to an fsync'd ledger file before counting it. Batches
//! use exactly representable integer values and unique (series, timestamp) pairs, so the oracle
//! is A subset of R subset of S (acknowledged within returned within attempted).
//!
//! Run with `cargo test -p hourwing --release --test sigkill -- --ignored --nocapture`
//! (`HOURWING_SIGKILL_ROUNDS`, default 20). The quick variant runs 3 rounds in normal `cargo test`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SERIES: u32 = 200;
const WRITERS: u32 = 8;
const LOOPBACK: &str = "127.0.0.1:0";
const SERVER_TIMEOUT: Duration = Duration::from_secs(60);
const SERVER_POLL: Duration = Duration::from_millis(20);

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_hourwing"))
}

struct Server {
    child: Child,
    log: PathBuf,
}

impl Server {
    fn spawn(dir: &Path, listen: &str, log: PathBuf) -> Self {
        let stderr = std::fs::File::create_new(&log).unwrap();
        let child = Command::new(bin())
            .arg("--data-dir")
            .arg(dir)
            .args(["--listen", listen, "--threads", "4"])
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap();
        Self { child, log }
    }

    fn stderr(&self) -> String {
        match std::fs::read(&self.log) {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(e) => format!("could not read {}: {e}", self.log.display()),
        }
    }

    fn wait_ready(&mut self) -> SocketAddr {
        let deadline = Instant::now() + SERVER_TIMEOUT;
        loop {
            // Only this child can announce readiness in its own stderr file.
            let stderr = self.stderr();
            if let Some(status) = self.child.try_wait().expect("poll server during startup") {
                panic!("server exited during startup: {status}");
            }
            if let Some(addr) = stderr.split_inclusive('\n').find_map(|line| {
                line.strip_suffix('\n')?
                    .strip_prefix("hourwing: listening on ")
            }) {
                let addr: SocketAddr = addr.parse().expect("parse server listen address");
                assert!(
                    addr.ip().is_loopback() && addr.port() != 0,
                    "unexpected listen address: {addr}"
                );
                if matches!(http(addr, "GET", "/health", &[], None), Ok((200, _))) {
                    if let Some(status) = self.child.try_wait().expect("poll server after /health")
                    {
                        panic!("server exited after /health: {status}");
                    }
                    return addr;
                }
            }
            assert!(Instant::now() < deadline, "server did not become healthy");
            std::thread::sleep(SERVER_POLL);
        }
    }

    fn wait_for_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + SERVER_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll server for exit") {
                return status;
            }
            assert!(Instant::now() < deadline, "server did not exit");
            std::thread::sleep(SERVER_POLL);
        }
    }

    fn terminate(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "server exited before SIGTERM"
        );
        // The PID is still owned by this unreaped child.
        if unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) } != 0 {
            panic!("send SIGTERM: {}", io::Error::last_os_error());
        }
        let status = self.wait_for_exit();
        assert_eq!(status.code(), Some(0), "graceful stop failed: {status}");
        assert!(self.stderr().contains("hourwing: closed cleanly"));
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if std::thread::panicking() {
            eprintln!(
                "server pid {} stderr ({}):\n{}",
                self.child.id(),
                self.log.display(),
                self.stderr()
            );
        }
    }
}

/// Minimal HTTP/1.1 client (one request per connection).
fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> io::Result<(u16, Vec<u8>)> {
    let mut s = TcpStream::connect(addr)?;
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str(&format!(
        "Content-Length: {}\r\n\r\n",
        body.map_or(0, |b| b.len())
    ));
    let mut request = req.into_bytes();
    if let Some(b) = body {
        request.extend_from_slice(b);
    }
    s.write_all(&request)
        .map_err(|e| io::Error::new(e.kind(), format!("write HTTP request: {e}")))?;
    read_http_response(BufReader::new(s))
}

fn invalid_response(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn response_line<'a>(reader: &mut impl BufRead, line: &'a mut Vec<u8>) -> io::Result<&'a [u8]> {
    line.clear();
    reader
        .read_until(b'\n', line)
        .map_err(|e| io::Error::new(e.kind(), format!("read HTTP response head: {e}")))?;
    if !line.ends_with(b"\n") {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "incomplete or oversized HTTP response head",
        ));
    }
    line.strip_suffix(b"\r\n")
        .ok_or_else(|| invalid_response("HTTP response lines require CRLF"))
}

fn valid_field_value(bytes: &[u8]) -> bool {
    bytes
        .iter()
        .all(|&b| b == b'\t' || (b >= b' ' && b != 0x7f))
}

/// The local endpoints return a final 204 or a Content-Length framed reply.
fn read_http_response(mut reader: impl BufRead) -> io::Result<(u16, Vec<u8>)> {
    let mut head = (&mut reader).take(16 * 1024);
    let mut line = Vec::new();
    let mut status = response_line(&mut head, &mut line)?.splitn(3, |&b| b == b' ');
    let (Some(version), Some(code), Some(reason)) = (status.next(), status.next(), status.next())
    else {
        return Err(invalid_response("invalid HTTP response status line"));
    };
    if !matches!(version, b"HTTP/1.1" | b"HTTP/1.0")
        || code.len() != 3
        || !code.iter().all(u8::is_ascii_digit)
        || !valid_field_value(reason)
    {
        return Err(invalid_response("invalid HTTP response status line"));
    }
    let code = code.iter().fold(0u16, |n, &b| n * 10 + u16::from(b - b'0'));
    if !(200..=599).contains(&code) || matches!(code, 205 | 304) {
        return Err(invalid_response("unsupported final HTTP response status"));
    }

    let mut length = None;
    loop {
        let field = response_line(&mut head, &mut line)?;
        if field.is_empty() {
            break;
        }
        let colon = field
            .iter()
            .position(|&b| b == b':')
            .ok_or_else(|| invalid_response("invalid HTTP response header"))?;
        let (name, value) = (&field[..colon], &field[colon + 1..]);
        if name.is_empty()
            || !name
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(b))
            || !valid_field_value(value)
        {
            return Err(invalid_response("invalid HTTP response header"));
        }
        if name.eq_ignore_ascii_case(b"transfer-encoding") {
            return Err(invalid_response(
                "unsupported HTTP response Transfer-Encoding",
            ));
        }
        if name.eq_ignore_ascii_case(b"content-length") {
            if length.is_some() {
                return Err(invalid_response(
                    "multiple HTTP response Content-Length headers",
                ));
            }
            let value = value.trim_ascii();
            length = std::str::from_utf8(value)
                .ok()
                .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|s| s.parse::<u64>().ok());
            if length.is_none() {
                return Err(invalid_response("invalid HTTP response Content-Length"));
            }
        }
    }
    if code == 204 {
        if length.is_some() {
            return Err(invalid_response("HTTP 204 must not include Content-Length"));
        }
        return Ok((code, Vec::new()));
    }
    let length =
        length.ok_or_else(|| invalid_response("HTTP response body requires Content-Length"))?;
    let mut body = Vec::new();
    // Take stops at the frame boundary without a socket EOF or upfront allocation.
    reader
        .take(length)
        .read_to_end(&mut body)
        .map_err(|e| io::Error::new(e.kind(), format!("read HTTP response body: {e}")))?;
    if body.len() as u64 != length {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated HTTP response body",
        ));
    }
    Ok((code, body))
}

fn labels(i: u32) -> Vec<(String, String)> {
    vec![
        // Existing durability verifiers select this fixture name.
        ("__name__".into(), "cdb_durability".into()),
        ("run".into(), "sigkill".into()),
        ("series".into(), format!("{i}")),
    ]
}

struct Ledger {
    file: std::fs::File,
    acked: BTreeMap<u32, BTreeMap<i64, u64>>,
    attempted: BTreeMap<u32, BTreeSet<i64>>,
}

/// Returns (attempted, acked) counts for this round.
fn load_round(
    addr: SocketAddr,
    ledger: &Arc<Mutex<Ledger>>,
    next_ts: &Arc<AtomicU64>,
    stop: &Arc<AtomicBool>,
) -> (u64, u64) {
    let attempted = Arc::new(AtomicU64::new(0));
    let acked = Arc::new(AtomicU64::new(0));
    let mut hs = Vec::new();
    for w in 0..WRITERS {
        let (ledger, next_ts, stop, attempted, acked) = (
            ledger.clone(),
            next_ts.clone(),
            stop.clone(),
            attempted.clone(),
            acked.clone(),
        );
        hs.push(std::thread::spawn(move || {
            let mut k = 0u64;
            while !stop.load(Ordering::SeqCst) {
                // Each batch: one fresh timestamp for a slice of series (unique (series, ts)).
                let ts = next_ts.fetch_add(1, Ordering::SeqCst) as i64;
                let series: Vec<u32> = (0..SERIES)
                    .filter(|s| (s + w + k as u32) % 3 == 0)
                    .collect();
                k += 1;
                let mut raw = Vec::new();
                let mut batch: Vec<(u32, i64, u64)> = Vec::new();
                for &s in &series {
                    let v = (ts as u64).wrapping_mul(31).wrapping_add(s as u64) % (1 << 40);
                    hourwing_remote::encode_series(
                        &mut raw,
                        &labels(s),
                        &[hourwing_remote::Sample {
                            value: v as f64,
                            timestamp: ts,
                        }],
                    );
                    batch.push((s, ts, (v as f64).to_bits()));
                }
                {
                    let mut l = ledger.lock().unwrap();
                    for &(s, t, _) in &batch {
                        l.attempted.entry(s).or_default().insert(t);
                    }
                }
                attempted.fetch_add(batch.len() as u64, Ordering::SeqCst);
                let body = hourwing_remote::snappy_compress(&raw);
                let r = http(
                    addr,
                    "POST",
                    "/api/v1/write",
                    &[
                        ("Content-Encoding", "snappy"),
                        ("Content-Type", "application/x-protobuf"),
                    ],
                    Some(&body),
                );
                if let Ok((204, _)) = r {
                    let mut l = ledger.lock().unwrap();
                    let mut line = String::new();
                    for &(s, t, v) in &batch {
                        l.acked.entry(s).or_default().insert(t, v);
                        line.push_str(&format!("{s} {t} {v}\n"));
                    }
                    l.file.write_all(line.as_bytes()).unwrap();
                    l.file.sync_data().unwrap();
                    acked.fetch_add(batch.len() as u64, Ordering::SeqCst);
                }
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    (
        attempted.load(Ordering::SeqCst),
        acked.load(Ordering::SeqCst),
    )
}

fn verify(addr: SocketAddr, ledger: &Ledger) -> u64 {
    let q = "match%5B%5D=%7B__name__%3D%22cdb_durability%22%7D&start=0&end=100000000000";
    let (code, body) = http(addr, "GET", &format!("/api/v1/export?{q}"), &[], None).unwrap();
    assert_eq!(
        code,
        200,
        "export failed: {}",
        String::from_utf8_lossy(&body)
    );
    let mut got: BTreeMap<u32, BTreeMap<i64, u64>> = BTreeMap::new();
    for line in String::from_utf8(body).unwrap().lines() {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        let s: u32 = v["metric"]["series"].as_str().unwrap().parse().unwrap();
        let ts = v["timestamps"].as_array().unwrap();
        let vals = v["values"].as_array().unwrap();
        assert_eq!(ts.len(), vals.len());
        let e = got.entry(s).or_default();
        for (t, x) in ts.iter().zip(vals) {
            let t = t.as_i64().unwrap();
            let x = x.as_f64().unwrap();
            assert!(
                e.insert(t, x.to_bits()).is_none(),
                "duplicate sample series {s} ts {t}"
            );
        }
    }
    let mut n = 0;
    for (s, samples) in &ledger.acked {
        let g = got
            .get(s)
            .unwrap_or_else(|| panic!("acknowledged series {s} missing"));
        for (t, v) in samples {
            assert_eq!(
                g.get(t),
                Some(v),
                "acknowledged sample series {s} ts {t} lost or changed"
            );
            n += 1;
        }
    }
    // R subset of S: nothing that was never attempted.
    for (s, samples) in &got {
        let att = ledger
            .attempted
            .get(s)
            .unwrap_or_else(|| panic!("unexpected series {s}"));
        for t in samples.keys() {
            assert!(
                att.contains(t),
                "sample series {s} ts {t} was never written"
            );
        }
    }
    n
}

fn run(rounds: u32) {
    let td = tempfile::tempdir().unwrap();
    let dir = td.path().join("db");
    let ledger = Arc::new(Mutex::new(Ledger {
        file: std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(td.path().join("ledger.txt"))
            .unwrap(),
        acked: BTreeMap::new(),
        attempted: BTreeMap::new(),
    }));
    let next_ts = Arc::new(AtomicU64::new(1_000_000));
    let mut rng: u64 = 0x5eed ^ std::process::id() as u64;
    let mut total_acked = 0;
    for round in 0..rounds {
        let mut server =
            Server::spawn(&dir, LOOPBACK, td.path().join(format!("round-{round}.log")));
        let addr = server.wait_ready();
        let verified = verify(addr, &ledger.lock().unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        rng = rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let kill_after = Duration::from_millis(50 + (rng >> 33) % 1500);
        let (l2, n2, s2) = (ledger.clone(), next_ts.clone(), stop.clone());
        let loader = std::thread::spawn(move || load_round(addr, &l2, &n2, &s2));
        std::thread::sleep(kill_after);
        // SIGKILL while requests are in flight.
        let kill = server.child.kill();
        stop.store(true, Ordering::SeqCst);
        kill.expect("send SIGKILL");
        let status = server.wait_for_exit();
        assert_eq!(
            status.signal(),
            Some(libc::SIGKILL),
            "expected SIGKILL: {status}"
        );
        let (att, acked) = loader.join().unwrap();
        total_acked += acked;
        eprintln!("round {round}: killed after {kill_after:?}; attempted {att}, acked {acked}; verified {verified} acked samples at start");
    }
    let mut server = Server::spawn(&dir, LOOPBACK, td.path().join("final.log"));
    let addr = server.wait_ready();
    let n = verify(addr, &ledger.lock().unwrap());
    eprintln!("final: {n} acknowledged samples verified ({total_acked} acknowledged in total)");
    assert_eq!(n, total_acked);
    assert!(total_acked > 0);
    server.terminate();
    drop(server);

    let mut reopened = Server::spawn(&dir, LOOPBACK, td.path().join("after-term.log"));
    let addr = reopened.wait_ready();
    let n = verify(addr, &ledger.lock().unwrap());
    assert_eq!(n, total_acked);
    eprintln!("after SIGTERM: {n} acknowledged samples verified after reopening");
    reopened.terminate();
}

#[test]
fn sigkill_quick() {
    run(3);
}

#[test]
fn occupied_listener_exits_with_failure_after_close() {
    let td = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind(LOOPBACK).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut server = Server::spawn(
        &td.path().join("db"),
        &addr.to_string(),
        td.path().join("bind.log"),
    );
    let status = server.wait_for_exit();
    assert_eq!(status.code(), Some(1), "expected bind failure: {status}");
    let stderr = server.stderr();
    assert!(stderr.contains(&format!("hourwing: bind {addr}:")));
    assert!(stderr.contains("hourwing: closed cleanly"));
    drop(listener);
}

#[test]
#[ignore]
fn sigkill_loop() {
    let rounds = std::env::var("HOURWING_SIGKILL_ROUNDS")
        .or_else(|_| std::env::var("CDB_SIGKILL_ROUNDS"))
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(20);
    run(rounds);
}

#[test]
fn http_response_completes_without_connection_close() {
    struct NoEof;
    impl Read for NoEof {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::from(io::ErrorKind::WouldBlock))
        }
    }
    const ACK: &[u8] = b"HTTP/1.1 204 No Content\r\nconnection: close\r\ndate: Mon, 23 Nov 2026 09:17:32 GMT\r\n\r\n";
    const DENIED: &[u8] = b"HTTP/1.1 415 Unsupported Media Type\r\nconnection: close\r\ncontent-length: 33\r\n\r\nremote write 2.0 is not supported";
    const EXPORTED: &[u8] =
        b"{\"metric\":{\"series\":\"1\"},\"values\":[1],\"timestamps\":[1000]}\n";
    let export = [
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            EXPORTED.len()
        )
        .as_bytes(),
        EXPORTED,
    ]
    .concat();
    for (wire, status, body) in [
        (ACK, 204, &b""[..]),
        (DENIED, 415, &b"remote write 2.0 is not supported"[..]),
        (export.as_slice(), 200, EXPORTED),
    ] {
        let input = BufReader::with_capacity(7, wire.chain(NoEof));
        assert_eq!(read_http_response(input).unwrap(), (status, body.to_vec()));
    }
}

#[test]
fn http_response_rejects_truncation() {
    for wire in [
        &b"HTTP/1.1 204"[..],
        b"HTTP/1.1 204 No Content\r\n",
        b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r",
        b"HTTP/1.1 415 Unsupported Media Type\r\ncontent-length: 33\r\n\r\nremote write 2.0 is not supporte",
    ] {
        assert_eq!(read_http_response(wire).unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }
}

#[test]
fn http_response_rejects_invalid_or_unsupported_framing() {
    for wire in [
        &b"not-http 204 No Content\r\n\r\n"[..],
        b"HTTP/1.1 204\r\n\r\n",
        b"HTTP/1.1 100 Continue\r\n\r\n",
        b"HTTP/1.1 204 No Content\n\n",
        b"HTTP/1.1 204 No Content\r\nconnection : close\r\n\r\n",
        b"HTTP/1.1 204 No Content\r\nconnection: close\0\r\n\r\n",
        b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n",
        b"HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nOK",
        b"HTTP/1.1 200 OK\r\nContent-Length: +2\r\n\r\nOK",
        b"HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551616\r\n\r\nOK",
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\ncontent-length: 2\r\n\r\nOK",
        b"HTTP/1.1 200 OK\r\nContent-Length: 2, 2\r\n\r\nOK",
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\nOK",
    ] {
        assert_eq!(
            read_http_response(wire).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}

/// HTTP review: unsupported or malformed content is rejected with 4xx and stores nothing.
#[test]
fn rejects_unsupported_content() {
    let td = tempfile::tempdir().unwrap();
    let dir = td.path().join("db");
    let mut server = Server::spawn(&dir, LOOPBACK, td.path().join("server.log"));
    let addr = server.wait_ready();
    let post = |case: &str, raw: &[u8], ct: &str| {
        let body = hourwing_remote::snappy_compress(raw);
        http(
            addr,
            "POST",
            "/api/v1/write",
            &[("Content-Encoding", "snappy"), ("Content-Type", ct)],
            Some(&body),
        )
        .unwrap_or_else(|e| panic!("{case}: {e}"))
        .0
    };
    let mut ok = Vec::new();
    hourwing_remote::encode_series(
        &mut ok,
        &labels(1),
        &[hourwing_remote::Sample {
            value: 1.0,
            timestamp: 1000,
        }],
    );
    // Exemplar attached to an otherwise valid series (TimeSeries field 3).
    let mut with_ex = ok.clone();
    let inner_len = with_ex[1] as usize;
    with_ex[1] = (inner_len + 2) as u8;
    with_ex.extend_from_slice(&[0x1a, 0x00]);
    assert_eq!(
        post("exemplar", &with_ex, "application/x-protobuf"),
        400,
        "exemplars"
    );
    // Each negotiated schema rejects a body encoded for the other schema.
    assert_eq!(
        post(
            "v1 body under v2 media type",
            &ok,
            "application/x-protobuf;proto=io.prometheus.write.v2.Request"
        ),
        400
    );
    assert_eq!(
        post("v2 fields", &[0x2a, 0x00], "application/x-protobuf"),
        400,
        "v2 fields"
    );
    // Invalid UTF-8 in a label value.
    let mut bad = Vec::new();
    hourwing_remote::encode_series(
        &mut bad,
        &[("__name__", &b"m"[..]), ("l", &b"\xff"[..])].map(|(n, v)| (n.as_bytes(), v)),
        &[hourwing_remote::Sample {
            value: 1.0,
            timestamp: 1,
        }],
    );
    assert_eq!(
        post("invalid UTF-8", &bad, "application/x-protobuf"),
        400,
        "invalid utf-8"
    );
    let (code, body) = http(addr, "GET", "/api/v1/series/count", &[], None).unwrap();
    assert_eq!(code, 200);
    assert_eq!(
        String::from_utf8_lossy(&body),
        "{\"status\":\"success\",\"data\":[0]}",
        "nothing was stored"
    );
    // The valid request is accepted.
    assert_eq!(post("valid write", &ok, "application/x-protobuf"), 204);

    let (code, body) = http(addr, "GET", "/metrics", &[], None).unwrap();
    assert_eq!(code, 200);
    let metrics: BTreeMap<_, _> = std::str::from_utf8(&body)
        .unwrap()
        .lines()
        .map(|line| line.split_once(' ').unwrap())
        .collect();
    assert_eq!(metrics["hourwing_acked_samples_total"], "1");
    for (&name, &value) in &metrics {
        if let Some(suffix) = name.strip_prefix("hourwing_") {
            assert_eq!(metrics.get(format!("cdb_{suffix}").as_str()), Some(&value));
        }
    }
    server.terminate();
}
