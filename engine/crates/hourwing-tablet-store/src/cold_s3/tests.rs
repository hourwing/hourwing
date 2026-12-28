// SPDX-License-Identifier: Apache-2.0

mod receipt_stats;
mod reopened_window;

use super::S3Method::{Get, PutIfAbsent};
use super::{target, PartObjects, S3Method, S3Objects};
use crate::l1_part::cold::{ArchivedPart, ColdObjectRequests, ColdObjectStats, ColdTier};
use crate::{encode_l1_part_bytes, l1_part_filename, L1PartBuildParams};
use hourwing_tablet_contract::{
    ContractError, Epoch, OriginSeq, SampleValue, ScopeId, SeriesId, SingleScopePartMeta, SlotId,
    TabletId, TabletSeq, TimedSample,
};
use sha2::{Digest, Sha256};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{mpsc::Receiver, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(10);
const PREFIX: &str = "bucket/tenant-2";
const MARKER: &str = "synthetic-private-marker";

// The peer checks the exact request target and the actual wire headers. The
// signature-shaped fields are inert fixtures, never credentials or real signatures.
fn signed(origin: &str, method: S3Method, path: &str) -> String {
    let (headers, action) = match method {
        PutIfAbsent => ("host%3Bif-none-match", "PutObject"),
        Get => ("host", "GetObject"),
    };
    format!(
        "{origin}/{path}?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=fixture%2Ftest\
         &X-Amz-Date=20261226T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders={headers}\
         &X-Amz-Security-Token={MARKER}%2B%2F%3D&x-id={action}&X-Amz-Signature={}",
        "a".repeat(64)
    )
}

type Receipt = Receiver<Result<ArchivedPart, ContractError>>;

struct Fixture {
    listener: TcpListener,
    origin: String,
    store: TempDir,
    meta: SingleScopePartMeta,
    bytes: Vec<u8>,
    objects: S3Objects,
    tier: ColdTier<S3Objects>,
    wire: Mutex<Vec<S3Method>>,
}

impl Fixture {
    fn new(timeout: Duration) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let base = origin.clone();
        let objects = S3Objects::new(&origin, PREFIX, timeout, move |method, path| {
            Ok(signed(&base, method, path))
        })
        .unwrap();
        let store = tempfile::tempdir().unwrap();
        let (bytes, meta) = encode_l1_part_bytes(
            L1PartBuildParams {
                part_id: 3,
                tablet_id: TabletId(1),
                scope_id: ScopeId(2),
                level: 1,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            vec![TimedSample {
                series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
                timestamp_ms: 10,
                start_timestamp_ms: 0,
                value: SampleValue::Float(2.5),
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            }],
        )
        .unwrap();
        std::fs::write(store.path().join(l1_part_filename(3)), &bytes).unwrap();
        let tier = ColdTier::start(objects.clone(), bytes.len(), 1 << 20).unwrap();
        assert_eq!(tier.object_stats(), None);
        Self {
            listener,
            origin,
            store,
            meta,
            bytes,
            objects,
            tier,
            wire: Mutex::new(Vec::new()),
        }
    }

    fn take_wire(&self) -> Vec<S3Method> {
        std::mem::take(&mut *self.wire.lock().unwrap())
    }

    fn assert_archive(
        &self,
        archive_receipts: u64,
        puts: [u64; 4],
        put_bytes: [u64; 2],
        gets: [u64; 4],
        archive_verified_bytes: u64,
    ) -> ColdObjectStats {
        let req =
            |[attempts, successes, io_failures, verify_failures]: [u64; 4]| ColdObjectRequests {
                attempts,
                successes,
                io_failures,
                verify_failures,
            };
        let expected = ColdObjectStats {
            archive_receipts,
            archive_puts: req(puts),
            put_request_bytes: put_bytes[0],
            acknowledged_put_bytes: put_bytes[1],
            archive_gets: req(gets),
            archive_verified_bytes,
            ..Default::default()
        };
        assert_eq!(self.tier.object_stats(), Some(expected));
        expected
    }

    fn archive(&self) -> Receipt {
        self.tier
            .try_archive(self.store.path(), self.meta.clone())
            .unwrap()
    }

    fn receive(&self, method: S3Method) -> TcpStream {
        let deadline = Instant::now() + WAIT;
        let stream = loop {
            match self.listener.accept() {
                Ok((stream, _)) => break stream,
                Err(err)
                    if err.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(2))
                }
                Err(err) => panic!("missing {method:?} request: {err}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        let mut reader = BufReader::new(&stream);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let key = format!(
            "{PREFIX}/l1-0000000000000001-00000002-0000000000000003-{:x}.part",
            Sha256::digest(&self.bytes)
        );
        let target = signed("", method, &key);
        let verb = if method == PutIfAbsent { "PUT" } else { "GET" };
        assert_eq!(line, format!("{verb} {target} HTTP/1.1\r\n"));
        let mut headers = Vec::new();
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            headers.push(line.trim().to_ascii_lowercase());
        }
        let count = |name: &str| headers.iter().filter(|h| h.starts_with(name)).count();
        assert!(headers.contains(&format!("host: {}", self.listener.local_addr().unwrap())));
        assert_eq!(count("authorization:"), 0);
        assert_eq!(count("transfer-encoding:"), 0);
        if method == PutIfAbsent {
            assert_eq!(count("if-none-match:"), 1);
            assert!(headers.iter().any(|h| h == "if-none-match: *"));
            assert_eq!(count("content-length:"), 1);
            assert!(headers.contains(&format!("content-length: {}", self.bytes.len())));
            let mut body = vec![0; self.bytes.len()];
            reader.read_exact(&mut body).unwrap();
            assert_eq!(body, self.bytes);
        } else {
            assert_eq!(count("if-none-match:"), 0);
        }
        self.wire.lock().unwrap().push(method);
        stream
    }

    fn send_reply(&self, mut stream: TcpStream, status: u16, body: &[u8]) {
        let location = if (300..400).contains(&status) {
            format!("Location: {}/must-not-follow?{MARKER}\r\n", self.origin)
        } else {
            String::new()
        };
        let mut response = format!(
            "HTTP/1.1 {status} Response\r\n{location}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(body);
        stream.write_all(&response).unwrap();
    }

    fn reply(&self, method: S3Method, status: u16, body: &[u8]) {
        let stream = self.receive(method);
        self.send_reply(stream, status, body);
    }

    fn idle(&self) {
        assert_eq!(
            self.listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }
}

#[test]
fn conditional_creation_duplicate_and_cache_miss_use_the_same_part() {
    let mut f = Fixture::new(WAIT);
    f.tier = f.tier.with_object_stats();
    let len = f.bytes.len() as u64;
    let first = f.archive();
    f.reply(PutIfAbsent, 200, &[]);
    f.reply(Get, 200, &f.bytes);
    let part = first.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(f.take_wire(), [PutIfAbsent, Get]);
    f.assert_archive(1, [1, 1, 0, 0], [len, len], [1, 1, 0, 0], len);
    let second = f.archive();
    f.reply(PutIfAbsent, 412, b"precondition failed");
    let winner = f.receive(Get); // direct duplicate verification inside S3Objects::put_if_absent
    f.assert_archive(1, [2, 1, 0, 0], [2 * len, len], [1, 1, 0, 0], len);
    f.send_reply(winner, 200, &f.bytes);
    let readback = f.receive(Get); // tier receipt
    f.assert_archive(1, [2, 2, 0, 0], [2 * len, 2 * len], [2, 1, 0, 0], len);
    f.send_reply(readback, 200, &f.bytes);
    assert_eq!(second.recv_timeout(WAIT).unwrap().unwrap(), part);
    assert_eq!(f.take_wire(), [PutIfAbsent, Get, Get]);
    let archived = f.assert_archive(2, [2, 2, 0, 0], [2 * len, 2 * len], [2, 2, 0, 0], 2 * len);

    let mut bad = f.bytes.clone();
    bad[0] ^= 1;
    assert!(f.objects.put_if_absent(&part, &bad).is_err());
    assert!(f.objects.get(&part, &mut bad[1..]).is_err());
    f.idle();
    thread::scope(|scope| {
        let miss = scope.spawn(|| f.tier.open(&part, &f.meta));
        f.reply(Get, 200, &bad);
        assert!(matches!(
            miss.join().unwrap(),
            Err(ContractError::CorruptFormat(_))
        ));
    });
    assert_eq!(f.tier.cached_bytes(), 0);
    thread::scope(|scope| {
        let miss = scope.spawn(|| {
            f.tier
                .open(&part, &f.meta)
                .unwrap()
                .read_all_samples()
                .unwrap()
        });
        f.reply(Get, 200, &f.bytes);
        let rows = miss.join().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, SampleValue::Float(2.5));
    });
    assert!(f.tier.cached_bytes() >= part.bytes());
    f.tier.open(&part, &f.meta).unwrap();
    assert_eq!(f.take_wire(), [Get, Get]);
    assert_eq!(f.tier.object_stats(), Some(archived));

    f.idle();
}

#[test]
fn lost_put_response_retries_conditionally_and_checks_the_winner() {
    let mut f = Fixture::new(WAIT);
    f.tier = f.tier.with_object_stats();
    let len = f.bytes.len() as u64;
    let receipt = f.archive();
    drop(f.receive(PutIfAbsent));
    f.reply(PutIfAbsent, 412, &[]);
    let winner = f.receive(Get);
    f.assert_archive(0, [2, 0, 1, 0], [2 * len, 0], [0, 0, 0, 0], 0);
    f.send_reply(winner, 200, &f.bytes);
    let readback = f.receive(Get);
    f.assert_archive(0, [2, 1, 1, 0], [2 * len, len], [1, 0, 0, 0], 0);
    f.send_reply(readback, 200, &f.bytes);
    receipt
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap()
        .verify(&f.bytes)
        .unwrap();
    assert_eq!(f.take_wire(), [PutIfAbsent, PutIfAbsent, Get, Get]);
    f.assert_archive(1, [2, 1, 1, 0], [2 * len, len], [1, 1, 0, 0], len);
    f.idle();
}

#[test]
fn short_trailing_and_wrong_digest_never_issue_a_receipt() {
    let mut f = Fixture::new(WAIT);
    f.tier = f.tier.with_object_stats();
    let len = f.bytes.len() as u64;
    let mut longer = f.bytes.clone();
    longer.push(0);
    let mut wrong = f.bytes.clone();
    wrong[0] ^= 1;
    let mut expected = ColdObjectStats::default();
    for (put, body) in [
        (200, &f.bytes[1..]),
        (200, &longer[..]),
        (200, &wrong[..]),
        (412, &wrong[..]),
    ] {
        let receipt = f.archive();
        f.reply(PutIfAbsent, put, &[]);
        f.reply(Get, 200, body);
        assert!(matches!(
            receipt.recv_timeout(WAIT).unwrap(),
            Err(ContractError::CorruptFormat(_))
        ));
        assert_eq!(f.tier.cached_bytes(), 0);
        assert_eq!(f.take_wire(), [PutIfAbsent, Get]);
        expected.archive_puts.attempts += 1;
        expected.put_request_bytes += len;
        if put == 412 {
            expected.archive_puts.verify_failures += 1;
        } else {
            expected.archive_puts.successes += 1;
            expected.acknowledged_put_bytes += len;
            expected.archive_gets.attempts += 1;
            expected.archive_gets.verify_failures += 1;
        }
        assert_eq!(f.tier.object_stats(), Some(expected));
        f.idle();
    }
    // HTTP advertises the expected length but closes the connection early.
    let receipt = f.archive();
    f.reply(PutIfAbsent, 200, &[]);
    let mut stream = f.receive(Get);
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        f.bytes.len()
    )
    .unwrap();
    stream.write_all(&f.bytes[1..]).unwrap();
    drop(stream);
    assert!(matches!(
        receipt.recv_timeout(WAIT).unwrap(),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(f.take_wire(), [PutIfAbsent, Get]);
    f.assert_archive(0, [5, 4, 0, 1], [5 * len, 4 * len], [4, 0, 0, 4], 0);
    f.idle();
}

#[test]
fn redirects_partial_content_and_http_errors_are_never_success() {
    let mut f = Fixture::new(WAIT);
    f.tier = f.tier.with_object_stats();
    let len = f.bytes.len() as u64;
    let mut expected = ColdObjectStats::default();
    for (method, status) in [
        (PutIfAbsent, 307),
        (PutIfAbsent, 403),
        (PutIfAbsent, 409),
        (Get, 302),
        (Get, 206),
        (Get, 412),
        (Get, 500),
    ] {
        let receipt = f.archive();
        for _ in 0..2 {
            if method == Get {
                f.reply(PutIfAbsent, 200, &[]);
            }
            let body = if status == 206 {
                f.bytes.as_slice()
            } else {
                MARKER.as_bytes()
            };
            f.reply(method, status, body);
        }
        let error = receipt.recv_timeout(WAIT).unwrap().unwrap_err();
        assert!(matches!(error, ContractError::StorageIo(_)));
        assert!(error.to_string().contains(&format!("HTTP status {status}")));
        assert!(!format!("{error:?}").contains(MARKER));
        expected.archive_puts.attempts += 2;
        expected.put_request_bytes += 2 * len;
        if method == Get {
            assert_eq!(f.take_wire(), [PutIfAbsent, Get, PutIfAbsent, Get]);
            expected.archive_puts.successes += 2;
            expected.acknowledged_put_bytes += 2 * len;
            expected.archive_gets.attempts += 2;
            expected.archive_gets.io_failures += 2;
        } else {
            assert_eq!(f.take_wire(), [PutIfAbsent, PutIfAbsent]);
            expected.archive_puts.io_failures += 2;
        }
        assert_eq!(f.tier.object_stats(), Some(expected));
        f.idle();
    }
    f.assert_archive(0, [14, 8, 6, 0], [14 * len, 8 * len], [8, 0, 8, 0], 0);
}

#[test]
fn stalled_requests_time_out_and_release_the_archive_worker() {
    let f = Fixture::new(Duration::from_secs(1));
    let receipt = f.archive();
    let _first = f.receive(PutIfAbsent);
    let _retry = f.receive(PutIfAbsent);
    let error = receipt.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(matches!(error, ContractError::StorageIo(_)));
    assert!(error.to_string().contains("timed out"));
    let next = f.archive();
    f.reply(PutIfAbsent, 200, &[]);
    f.reply(Get, 200, &f.bytes);
    next.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(f.tier.object_stats(), None);
    f.idle();
}

#[test]
fn provider_cannot_switch_the_key_before_upload() {
    let f = Fixture::new(WAIT);
    let origin = f.origin.clone();
    let objects = S3Objects::new(&f.origin, PREFIX, Duration::from_secs(1), move |m, key| {
        Ok(signed(&origin, m, &format!("other/{key}")))
    })
    .unwrap();
    let tier = ColdTier::start(objects, f.bytes.len(), 0).unwrap();
    let error = tier
        .try_archive(f.store.path(), f.meta.clone())
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("S3 request outside policy"));
    assert!(!format!("{error:?}").contains(MARKER));
    f.idle();
}

#[test]
fn signed_query_cannot_change_the_object_action_origin_or_curl_config() {
    let origin = "https://bucket.storage.invalid";
    let path = "tenant/sealed.part";
    let url = signed(origin, PutIfAbsent, path);
    let allowed = |request: &str| target::matches(request, origin, path, PutIfAbsent);
    assert!(allowed(&url));
    assert!(target::matches(
        &signed(origin, Get, path),
        origin,
        path,
        Get
    ));
    assert!(!target::matches(&url, origin, path, Get));
    assert!(!target::valid_origin("http://127.0.0.2:8080"));
    for invalid in [
        url.replace("https:", "http:"),
        url.replace("storage.invalid", "storage.invalid.other.invalid"),
        url.replace("tenant/", "tenant/../tenant/"),
        url.replace("tenant/", "other/"),
        url.replace("sealed.part", "other.part"),
        url.replace("Expires=60", "Expires=901"),
        url.replace("host%3Bif-none-match", "host"),
        url.replace(MARKER, "x\"\nlocation\nurl = \"other"),
        url.replace(MARKER, "x\\"),
        url.replace(MARKER, "%ZZ"),
        url.replace(MARKER, "%0D%0A"),
        format!("{url}&versionId=past"),
        format!("{url}&acl=private"),
        format!("{url}&X-Amz-Expires=1"),
        format!("{url}#fragment"),
    ] {
        assert!(!allowed(&invalid));
    }
}
