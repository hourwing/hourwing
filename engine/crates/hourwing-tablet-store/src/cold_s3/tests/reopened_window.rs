// SPDX-License-Identifier: Apache-2.0
//! End-to-end M2 product regression connecting conditional S3 archive uploads,
//! persistent `RealFs` pool reopen, receipt recovery, and narrow-window cold
//! reads through [`S3Objects`].
//!
//! Loopback HTTP checks [`S3Objects`]'s local protocol boundary (presigned
//! target, `If-None-Match: *`, exact `Content-Length` and payload bytes, no
//! `Authorization` or `Transfer-Encoding`, no redirects). It does NOT verify
//! cloud-side SigV4 signature authentication, signing-time checks, IAM policy,
//! or TLS.

mod batch;
mod combined;
mod repair;

use super::super::S3Method::{Get, PutIfAbsent};
use super::super::{S3Method, S3Objects};
use super::{signed, MARKER, PREFIX, WAIT};
use crate::l1_part::cold::{ArchiveBudget, ColdTier};
use crate::l1_part::tiered_read::{L1Window, L1WindowReader, WindowLimits};
use crate::store_pool::cold_index::receipts::{
    ObjectReads, ReceiptLimits, ReceiptSource, RecoveredWindow,
};
use crate::store_pool::cold_index::window::ColdWindowError;
use crate::store_pool::cold_index::{
    ColdIndexBudget, ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget,
};
use crate::{l1_part_filename, PersistentTabletPool, TabletPoolConfig, WindowQueryError};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeReplicateBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TimeRange, TimedExemplar,
    TimedSample,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use tempfile::{tempdir, TempDir};

type Pool = PersistentTabletPool<RealFs, SimClock>;

const TABLET: TabletId = TabletId(1);
const TENANT: ScopeId = ScopeId(2);
const OTHER: ScopeId = ScopeId(3);
const EPOCH: Epoch = Epoch(1);
const SERIES_A: SeriesId = SeriesId(1);
const SERIES_B: SeriesId = SeriesId(2);
const FOREIGN: SeriesId = SeriesId(3);

const LIMITS: ReceiptLimits = ReceiptLimits {
    index: ColdIndexBudget {
        max_catalog_parts: 8,
        max_index_bytes: 1 << 16,
    },
    query: ColdQueryBudget {
        max_examined_parts: 16,
        max_index_blocks: 16,
        max_candidates: 8,
    },
    recovery: ArchiveBudget {
        parts: 8,
        bytes: 1 << 20,
    },
    window: WindowLimits {
        max_parts: 8,
        max_part_bytes: 1 << 20,
        max_backfill_bytes: 1 << 20,
        max_selected_rows: 64,
        max_payload_bytes: 1 << 20,
        max_series_quota: 4,
    },
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct WireExchange {
    method: S3Method,
    key: String,
    status: u16,
    body_bytes: usize,
}

#[derive(Clone, Copy)]
enum GetReply<'a> {
    Stored,
    Status(u16, &'a [u8]),
    Raw200(&'a [u8]),
}

struct SetDone<'a>(&'a AtomicBool);

impl Drop for SetDone<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

struct LoopbackS3 {
    listener: TcpListener,
    addr: SocketAddr,
    origin: String,
    objects: BTreeMap<String, Vec<u8>>,
    exchanges: Vec<WireExchange>,
}

impl LoopbackS3 {
    fn bind() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let origin = format!("http://{addr}");
        Self {
            listener,
            addr,
            origin,
            objects: BTreeMap::new(),
            exchanges: Vec::new(),
        }
    }

    fn client(&self, timeout: Duration) -> S3Objects {
        let base = self.origin.clone();
        S3Objects::new(&self.origin, PREFIX, timeout, move |method, path| {
            Ok(signed(&base, method, path))
        })
        .unwrap()
    }

    fn clear_exchanges(&mut self) {
        self.exchanges.clear();
    }

    fn exchanges(&self) -> &[WireExchange] {
        &self.exchanges
    }

    fn idle(&self) {
        assert_eq!(
            self.listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }

    fn accept(&self, expected: &str, done: Option<&AtomicBool>) -> TcpStream {
        let deadline = Instant::now() + WAIT;
        loop {
            match self.listener.accept() {
                Ok((stream, _)) => return stream,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    if done.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                        if let Ok((stream, _)) = self.listener.accept() {
                            return stream;
                        }
                        panic!("client finished before sending expected {expected} request");
                    }
                    if Instant::now() >= deadline {
                        panic!("timed out waiting for expected {expected} request");
                    }
                    thread::sleep(Duration::from_millis(2));
                }
                Err(err) => panic!("accept failed while waiting for {expected}: {err}"),
            }
        }
    }

    fn read_request(
        &self,
        stream: &TcpStream,
        expected_method: S3Method,
        expected_key: &str,
    ) -> Vec<u8> {
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let target = signed("", expected_method, expected_key);
        let verb = match expected_method {
            PutIfAbsent => "PUT",
            Get => "GET",
        };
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
        assert!(headers.contains(&format!("host: {}", self.addr)));
        assert_eq!(count("authorization:"), 0);
        assert_eq!(count("transfer-encoding:"), 0);
        if expected_method == PutIfAbsent {
            assert_eq!(count("if-none-match:"), 1);
            assert!(headers.iter().any(|h| h == "if-none-match: *"));
            assert_eq!(count("content-length:"), 1);
            let len: usize = headers
                .iter()
                .find_map(|h| h.strip_prefix("content-length:"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let mut body = vec![0; len];
            reader.read_exact(&mut body).unwrap();
            body
        } else {
            assert_eq!(count("if-none-match:"), 0);
            Vec::new()
        }
    }

    fn handle_put(&mut self, expected_key: &str, expected_bytes: &[u8]) {
        let mut stream = self.accept("PUT", None);
        let body = self.read_request(&stream, PutIfAbsent, expected_key);
        assert_eq!(body, expected_bytes);
        let (status, reply_body): (u16, &[u8]) = if self.objects.contains_key(expected_key) {
            (412, b"precondition failed")
        } else {
            self.objects.insert(expected_key.to_owned(), body);
            (200, &[])
        };
        write_response(&mut stream, status, reply_body);
        self.exchanges.push(WireExchange {
            method: PutIfAbsent,
            key: expected_key.to_owned(),
            status,
            body_bytes: expected_bytes.len(),
        });
    }

    fn handle_get(&mut self, expected_key: &str, mode: GetReply<'_>, done: Option<&AtomicBool>) {
        let mut stream = self.accept("GET", done);
        let request_body = self.read_request(&stream, Get, expected_key);
        assert!(request_body.is_empty());
        let (status, body) = match mode {
            GetReply::Stored => (
                200,
                self.objects
                    .get(expected_key)
                    .unwrap_or_else(|| panic!("missing stored object for {expected_key}"))
                    .clone(),
            ),
            GetReply::Status(code, payload) => (code, payload.to_vec()),
            GetReply::Raw200(payload) => (200, payload.to_vec()),
        };
        write_response(&mut stream, status, &body);
        self.exchanges.push(WireExchange {
            method: Get,
            key: expected_key.to_owned(),
            status,
            body_bytes: body.len(),
        });
    }
}

fn write_response(stream: &mut TcpStream, status: u16, body: &[u8]) {
    let mut response = format!(
        "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    stream.write_all(&response).unwrap();
}

fn open_pool(path: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        path,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn reopen_in_place(pool: &mut Pool) {
    let root = pool.root().to_owned();
    let spare = tempdir().unwrap();
    drop(std::mem::replace(pool, open_pool(spare.path())));
    *pool = open_pool(&root);
}

fn seal(
    pool: &mut Pool,
    scope_id: ScopeId,
    ids: &[SeriesId],
    samples: &[(SeriesId, i64, f64)],
    traces: &[(SeriesId, i64, &str)],
) {
    let seq = pool
        .tablet_fence_state(TABLET)
        .unwrap()
        .durable_seq
        .checked_next()
        .unwrap();
    let origin = OriginSeq::new(EPOCH, seq, 0);
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id,
        sub_batch_id: SubBatchId(seq.0.into()),
        payload_sha256: [seq.0 as u8; 32],
        inline_series_defs: ids
            .iter()
            .map(|&id| {
                let name = CanonicalLabel::new("__name__", format!("m2_s3_{}", id.0)).unwrap();
                SeriesDef::new(scope_id, id, vec![name], origin).unwrap()
            })
            .collect(),
        samples: samples
            .iter()
            .map(|&(series_id, timestamp_ms, value)| TimedSample {
                series_id,
                timestamp_ms,
                start_timestamp_ms: 0,
                value: SampleValue::Float(value),
                origin,
            })
            .collect(),
        exemplars: traces
            .iter()
            .map(|&(series_id, timestamp_ms, trace)| TimedExemplar {
                series_id,
                timestamp_ms,
                value: 1.0,
                labels: vec![CanonicalLabel::new("trace_id", trace).unwrap()],
                origin,
            })
            .collect(),
        piggybacked_committed_seq: seq,
    };
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    let l0 = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(l0.len(), 1);
    assert_eq!(
        pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap().len(),
        1
    );
}

fn object_key(meta: &SingleScopePartMeta, bytes: &[u8]) -> String {
    format!(
        "{PREFIX}/l1-{:016x}-{:08x}-{:016x}-{:x}.part",
        meta.tablet_id.0,
        meta.scope_id.0,
        meta.part_id,
        Sha256::digest(bytes)
    )
}

fn window_req(
    tablet_id: TabletId,
    scope_id: ScopeId,
    min_ts: i64,
    max_ts: i64,
    cut: u64,
) -> L1Window {
    L1Window {
        tablet_id,
        scope_id,
        range: TimeRange::inclusive(min_ts, max_ts).unwrap(),
        watermark: ReadWatermark::new(EPOCH, TabletSeq(cut)),
    }
}

struct SealedPart {
    meta: SingleScopePartMeta,
    bytes: Vec<u8>,
    key: String,
}

struct ReopenedFixture {
    root: TempDir,
    projection: TempDir,
    pool: Mutex<Pool>,
    tier: ColdTier<S3Objects>,
    peer: LoopbackS3,
    parts: Vec<SealedPart>,
    catalog: Vec<SingleScopePartMeta>,
}

impl ReopenedFixture {
    /// Seal four distinct L1 parts in a real `RealFs` pool, archive them over
    /// `S3Objects` conditional PUT + readback GET, drop the original pool and
    /// archive tier, then reopen from disk with a fresh `ColdTier` and empty
    /// projection directory.
    fn archived_and_reopened(cache_bytes: usize) -> (Self, Vec<WireExchange>) {
        let root = tempdir().unwrap();
        let projection = tempdir().unwrap();
        let mut peer = LoopbackS3::bind();

        let (parts, archive_exchanges) = {
            let mut pool = open_pool(root.path());
            let group = ScopeGroupId::SHARED;
            let slots = SlotRange::new(0, 127).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                group,
                TABLET,
                slots,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(group, TABLET, slots, EPOCH),
            ))
            .unwrap();

            // Part 0 (seq 1): TENANT, early window [100, 100], SERIES_A + SERIES_B.
            seal(
                &mut pool,
                TENANT,
                &[SERIES_A, SERIES_B],
                &[(SERIES_A, 100, 1.0), (SERIES_B, 100, 10.0)],
                &[(SERIES_A, 100, "early")],
            );
            // Part 1 (seq 2): TENANT, mid window [500, 500], SERIES_A.
            seal(
                &mut pool,
                TENANT,
                &[],
                &[(SERIES_A, 500, 2.0)],
                &[(SERIES_A, 500, "mid")],
            );
            // Part 2 (seq 3): TENANT, same mid window [500, 500], SERIES_B only.
            seal(&mut pool, TENANT, &[], &[(SERIES_B, 500, 30.0)], &[]);
            // Part 3 (seq 4): OTHER tenant, same mid window [500, 500], FOREIGN.
            seal(
                &mut pool,
                OTHER,
                &[FOREIGN],
                &[(FOREIGN, 500, 40.0)],
                &[(FOREIGN, 500, "foreign")],
            );

            let catalog = pool.l1_parts(TABLET).unwrap();
            assert_eq!(catalog.len(), 4);
            assert!(catalog.windows(2).all(|w| w[0].part_id < w[1].part_id));
            for (i, meta) in catalog.iter().enumerate() {
                assert_eq!(meta.min_origin.tablet_seq, i as u64 + 1);
            }

            let archive_tier =
                ColdTier::start(peer.client(WAIT), LIMITS.window.max_part_bytes, 0).unwrap();
            let mut sealed = Vec::with_capacity(catalog.len());
            for meta in catalog {
                let bytes = fs::read(root.path().join(l1_part_filename(meta.part_id))).unwrap();
                let key = object_key(&meta, &bytes);
                let receipt_rx = archive_tier.try_archive(root.path(), meta.clone()).unwrap();
                peer.handle_put(&key, &bytes);
                peer.handle_get(&key, GetReply::Stored, None);
                let receipt = receipt_rx.recv_timeout(WAIT).unwrap().unwrap();
                assert_eq!(format!("{PREFIX}/{}", receipt.object_name()), key);
                assert_eq!(receipt.bytes(), bytes.len());
                sealed.push(SealedPart { meta, bytes, key });
            }
            peer.idle();
            assert_eq!(archive_tier.cached_bytes(), 0);
            let exchanges = peer.exchanges().to_vec();
            // Drop archive_tier, receipts, and pool so nothing crosses reopen.
            (sealed, exchanges)
        };

        peer.clear_exchanges();
        let pool = Mutex::new(open_pool(root.path()));
        let catalog = pool.lock().l1_parts(TABLET).unwrap();
        assert_eq!(catalog.len(), parts.len());
        for (live, sealed) in catalog.iter().zip(&parts) {
            assert_eq!(live, &sealed.meta);
        }
        let tier = ColdTier::start_with_cache_stats(
            peer.client(WAIT),
            LIMITS.window.max_part_bytes,
            cache_bytes,
        )
        .unwrap();

        let fixture = Self {
            root,
            projection,
            pool,
            tier,
            peer,
            parts,
            catalog,
        };
        fixture.assert_originals_intact();
        (fixture, archive_exchanges)
    }

    fn index(&self, scope_id: ScopeId, cut: u64) -> ColdL1Index {
        let scope = ColdL1Scope {
            tablet_id: TABLET,
            scope_id,
            watermark: ReadWatermark::new(EPOCH, TabletSeq(cut)),
        };
        self.pool
            .lock()
            .build_cold_l1_index(scope, LIMITS.index)
            .unwrap()
    }

    fn local_truth(&self, req: L1Window) -> (Vec<TimedSample>, Vec<TimedExemplar>) {
        let mut reader = L1WindowReader::new(
            self.root.path(),
            &self.tier,
            &self.catalog,
            req,
            LIMITS.window,
        )
        .unwrap();
        let mut outcome = reader.query_window(req).unwrap();
        assert_eq!(outcome.archived_parts, 0);
        assert_eq!(outcome.backfill_bytes, 0);
        (
            outcome
                .samples
                .series_samples
                .remove(&SERIES_A)
                .unwrap_or_default(),
            outcome.exemplars.remove(&SERIES_A).unwrap_or_default(),
        )
    }

    fn query_scripted(
        &mut self,
        index: &ColdL1Index,
        series: SeriesId,
        req: L1Window,
        limits: ReceiptLimits,
        script: &[(&str, GetReply<'_>)],
    ) -> Result<RecoveredWindow, ColdWindowError> {
        let done = AtomicBool::new(false);
        let pool = &self.pool;
        let projection = self.projection.path();
        let tier = &mut self.tier;
        let peer = &mut self.peer;
        thread::scope(|scope| {
            let handle = scope.spawn(|| {
                let _guard = SetDone(&done);
                index.query_series_with_receipts(
                    pool,
                    series,
                    req,
                    ReceiptSource {
                        local_root: projection,
                        tier,
                    },
                    limits,
                )
            });
            for &(key, reply) in script {
                peer.handle_get(key, reply, Some(&done));
            }
            handle.join().unwrap()
        })
    }

    fn assert_originals_intact(&self) {
        for part in &self.parts {
            let path = self.root.path().join(l1_part_filename(part.meta.part_id));
            assert_eq!(fs::read(path).unwrap(), part.bytes);
        }
        assert_eq!(fs::read_dir(self.projection.path()).unwrap().count(), 0);
    }
}

#[test]
fn archive_reopen_and_narrow_window_fetch_only_needed_objects() {
    let (mut f, archive_exchanges) = ReopenedFixture::archived_and_reopened(0);
    let total_part_bytes: usize = f.parts.iter().map(|p| p.bytes.len()).sum();
    let put_exchanges: Vec<_> = archive_exchanges
        .iter()
        .filter(|e| e.method == PutIfAbsent)
        .collect();
    let archive_get_exchanges: Vec<_> = archive_exchanges
        .iter()
        .filter(|e| e.method == Get)
        .collect();
    assert_eq!(put_exchanges.len(), 4);
    assert_eq!(archive_get_exchanges.len(), 4);
    assert!(put_exchanges.iter().all(|e| e.status == 200));
    assert!(archive_get_exchanges.iter().all(|e| e.status == 200));
    assert_eq!(
        put_exchanges.iter().map(|e| e.body_bytes).sum::<usize>(),
        total_part_bytes
    );
    assert_eq!(
        archive_get_exchanges
            .iter()
            .map(|e| e.body_bytes)
            .sum::<usize>(),
        total_part_bytes
    );

    let key0 = f.parts[0].key.clone();
    let key1 = f.parts[1].key.clone();
    let len0 = f.parts[0].bytes.len();
    let len1 = f.parts[1].bytes.len();

    // Narrow window [450, 550] at cut 4 selects only part 1 (skips part 0 by
    // time, part 2 by series, and part 3 by tenant).
    let index4 = f.index(TENANT, 4);
    let narrow_req = window_req(TABLET, TENANT, 450, 550, 4);
    let (truth_samples, truth_exemplars) = f.local_truth(narrow_req);
    f.peer.idle();

    let mut exact = LIMITS;
    exact.recovery = ArchiveBudget {
        parts: 1,
        bytes: len1,
    };
    exact.query.max_candidates = 1;
    exact.window.max_parts = 1;
    exact.window.max_backfill_bytes = len1;

    let narrow = f
        .query_scripted(
            &index4,
            SERIES_A,
            narrow_req,
            exact,
            &[(&key1, GetReply::Stored), (&key1, GetReply::Stored)],
        )
        .unwrap();
    f.peer.idle();

    assert_eq!(narrow.window.series_id, SERIES_A);
    assert_eq!(narrow.window.samples, truth_samples);
    assert_eq!(narrow.window.exemplars, truth_exemplars);
    assert_eq!(narrow.window.samples.len(), 1);
    assert_eq!(narrow.window.samples[0].timestamp_ms, 500);
    assert_eq!(narrow.window.samples[0].value, SampleValue::Float(2.0));
    assert_eq!(narrow.window.exemplars.len(), 1);
    assert_eq!(narrow.window.access.local_parts, 0);
    assert_eq!(narrow.window.access.archived_parts, 1);
    assert_eq!(narrow.window.access.archive_bindings, 1);
    assert_eq!(narrow.window.access.touched_parts, 1);
    assert_eq!(narrow.window.access.backfill_bytes, len1);
    assert_eq!(
        narrow.recovery,
        ObjectReads {
            gets: 1,
            bytes: len1 as u64,
        }
    );
    assert_eq!(
        narrow.query,
        ObjectReads {
            gets: 1,
            bytes: len1 as u64,
        }
    );
    assert_eq!(
        f.peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
        ]
    );
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 1);
    assert_eq!(stats.fetched_bytes, len1 as u64);
    assert_eq!(stats.hot_hits, 0);
    assert_eq!(stats.shared_fill_hits, 0);
    assert_eq!(stats.resident_bytes, 0);
    assert_eq!(stats.resident_parts, 0);
    assert_eq!(stats.budget_bypasses, 1);
    assert_eq!(stats.bypassed_bytes, len1 as u64);
    assert_eq!(stats.get_failures, 0);
    assert_eq!(stats.verify_failures, 0);

    // Two-block window [100, 550] at cut 4 fetches parts 0 and 1 in part_id
    // order, still skipping parts 2 and 3, with zero PUTs after reopen.
    f.peer.clear_exchanges();
    let both_req = window_req(TABLET, TENANT, 100, 550, 4);
    let (both_samples, both_exemplars) = f.local_truth(both_req);
    let both = f
        .query_scripted(
            &index4,
            SERIES_A,
            both_req,
            LIMITS,
            &[
                (&key0, GetReply::Stored),
                (&key1, GetReply::Stored),
                (&key0, GetReply::Stored),
                (&key1, GetReply::Stored),
            ],
        )
        .unwrap();
    f.peer.idle();

    assert_eq!(both.window.samples, both_samples);
    assert_eq!(both.window.exemplars, both_exemplars);
    assert_eq!(both.window.samples.len(), 2);
    assert_eq!(both.window.exemplars.len(), 2);
    assert_eq!(both.window.access.local_parts, 0);
    assert_eq!(both.window.access.archived_parts, 2);
    assert_eq!(both.window.access.archive_bindings, 2);
    assert_eq!(both.window.access.touched_parts, 2);
    assert_eq!(both.window.access.backfill_bytes, len0 + len1);
    assert_eq!(
        both.recovery,
        ObjectReads {
            gets: 2,
            bytes: (len0 + len1) as u64,
        }
    );
    assert_eq!(
        both.query,
        ObjectReads {
            gets: 2,
            bytes: (len0 + len1) as u64,
        }
    );
    assert_eq!(
        f.peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: key0.clone(),
                status: 200,
                body_bytes: len0,
            },
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
            WireExchange {
                method: Get,
                key: key0.clone(),
                status: 200,
                body_bytes: len0,
            },
            WireExchange {
                method: Get,
                key: key1,
                status: 200,
                body_bytes: len1,
            },
        ]
    );
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 3);
    assert_eq!(stats.fetched_bytes, (len0 + 2 * len1) as u64);
    assert_eq!(stats.hot_hits, 0);
    assert_eq!(stats.resident_bytes, 0);
    assert_eq!(stats.get_failures, 0);
    assert_eq!(stats.verify_failures, 0);

    // Historical cut 1 on [100, 550] prunes part 1 (seq 2 > cut 1) and fetches
    // only part 0.
    f.peer.clear_exchanges();
    let index1 = f.index(TENANT, 1);
    let cut1_req = window_req(TABLET, TENANT, 100, 550, 1);
    let (cut1_samples, cut1_exemplars) = f.local_truth(cut1_req);
    let cut1 = f
        .query_scripted(
            &index1,
            SERIES_A,
            cut1_req,
            LIMITS,
            &[(&key0, GetReply::Stored), (&key0, GetReply::Stored)],
        )
        .unwrap();
    f.peer.idle();
    assert_eq!(cut1.window.samples, cut1_samples);
    assert_eq!(cut1.window.exemplars, cut1_exemplars);
    assert_eq!(cut1.window.samples.len(), 1);
    assert_eq!(cut1.window.samples[0].timestamp_ms, 100);
    assert_eq!(
        cut1.recovery,
        ObjectReads {
            gets: 1,
            bytes: len0 as u64,
        }
    );
    assert_eq!(
        cut1.query,
        ObjectReads {
            gets: 1,
            bytes: len0 as u64,
        }
    );
    assert_eq!(f.peer.exchanges().len(), 2);
    assert!(f
        .peer
        .exchanges()
        .iter()
        .all(|e| e.method == Get && e.key == key0 && e.status == 200));

    f.assert_originals_intact();
}

#[test]
fn corrupt_or_missing_object_during_recovery_fails_without_partial_result() {
    let (mut f, _) = ReopenedFixture::archived_and_reopened(0);
    let index = f.index(TENANT, 4);
    let req = window_req(TABLET, TENANT, 100, 550, 4);
    let key0 = f.parts[0].key.clone();
    let key1 = f.parts[1].key.clone();
    let len0 = f.parts[0].bytes.len();
    let len1 = f.parts[1].bytes.len();

    // Digest mismatch on the second part aborts recovery before any query GET.
    let mut corrupt1 = f.parts[1].bytes.clone();
    corrupt1[0] ^= 1;
    let err = f
        .query_scripted(
            &index,
            SERIES_A,
            req,
            LIMITS,
            &[
                (&key0, GetReply::Stored),
                (&key1, GetReply::Raw200(&corrupt1)),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(
        f.peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: key0.clone(),
                status: 200,
                body_bytes: len0,
            },
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
        ]
    );
    // Recovery GETs bypass the read cache counters.
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 0);
    assert_eq!(stats.fetched_bytes, 0);
    assert_eq!(stats.get_failures, 0);
    assert_eq!(stats.verify_failures, 0);

    // Truncated body on the first part aborts immediately.
    f.peer.clear_exchanges();
    let short0 = f.parts[0].bytes[1..].to_vec();
    let err = f
        .query_scripted(
            &index,
            SERIES_A,
            req,
            LIMITS,
            &[(&key0, GetReply::Raw200(&short0))],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(f.peer.exchanges().len(), 1);
    assert_eq!(f.peer.exchanges()[0].method, Get);
    assert_eq!(f.peer.exchanges()[0].key, key0);

    // Missing object (HTTP 404) on the second part surfaces the HTTP status
    // without leaking response body markers.
    f.peer.clear_exchanges();
    let err = f
        .query_scripted(
            &index,
            SERIES_A,
            req,
            LIMITS,
            &[
                (&key0, GetReply::Stored),
                (&key1, GetReply::Status(404, MARKER.as_bytes())),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    match err {
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(msg))) => {
            assert!(msg.contains("HTTP status 404"), "unexpected error: {msg}");
            assert!(!msg.contains(MARKER), "error leaked response marker: {msg}");
        }
        other => panic!("expected StorageIo HTTP 404, got {other:?}"),
    }
    assert_eq!(
        f.peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: key0,
                status: 200,
                body_bytes: len0,
            },
            WireExchange {
                method: Get,
                key: key1,
                status: 404,
                body_bytes: MARKER.len(),
            },
        ]
    );
    assert_eq!(f.tier.cache_stats().unwrap().object_gets, 0);
    f.assert_originals_intact();
}

#[test]
fn post_recovery_query_get_failure_surfaces_original_error_without_cache_masking() {
    let (mut f, _) = ReopenedFixture::archived_and_reopened(0);
    let index = f.index(TENANT, 4);
    let req = window_req(TABLET, TENANT, 100, 550, 4);
    let key0 = f.parts[0].key.clone();
    let key1 = f.parts[1].key.clone();
    let len0 = f.parts[0].bytes.len();
    let len1 = f.parts[1].bytes.len();

    // Both receipts recover cleanly and part 0 decodes during the query, then
    // part 1 fails its query-phase GET with HTTP 503. No partial result escapes
    // and the original HTTP error is preserved.
    let err = f
        .query_scripted(
            &index,
            SERIES_A,
            req,
            LIMITS,
            &[
                (&key0, GetReply::Stored),
                (&key1, GetReply::Stored),
                (&key0, GetReply::Stored),
                (&key1, GetReply::Status(503, MARKER.as_bytes())),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    match err {
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(msg))) => {
            assert!(msg.contains("HTTP status 503"), "unexpected error: {msg}");
            assert!(!msg.contains(MARKER), "error leaked response marker: {msg}");
        }
        other => panic!("expected StorageIo HTTP 503, got {other:?}"),
    }
    assert_eq!(
        f.peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: key0.clone(),
                status: 200,
                body_bytes: len0,
            },
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
            WireExchange {
                method: Get,
                key: key0.clone(),
                status: 200,
                body_bytes: len0,
            },
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 503,
                body_bytes: MARKER.len(),
            },
        ]
    );
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 2);
    assert_eq!(stats.fetched_bytes, len0 as u64);
    assert_eq!(stats.get_failures, 1);
    assert_eq!(stats.verify_failures, 0);
    assert_eq!(stats.hot_hits, 0);
    assert_eq!(stats.resident_bytes, 0);

    // Both receipts recover cleanly, then part 1 returns a corrupted body on
    // the query-phase GET. Verification rejects it with CorruptFormat.
    f.peer.clear_exchanges();
    let mut corrupt1 = f.parts[1].bytes.clone();
    corrupt1[0] ^= 1;
    let err = f
        .query_scripted(
            &index,
            SERIES_A,
            req,
            LIMITS,
            &[
                (&key0, GetReply::Stored),
                (&key1, GetReply::Stored),
                (&key0, GetReply::Stored),
                (&key1, GetReply::Raw200(&corrupt1)),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(f.peer.exchanges().len(), 4);
    assert!(f.peer.exchanges().iter().all(|e| e.method == Get));
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 4);
    assert_eq!(stats.fetched_bytes, (2 * len0) as u64);
    assert_eq!(stats.get_failures, 1);
    assert_eq!(stats.verify_failures, 1);
    assert_eq!(stats.hot_hits, 0);
    assert_eq!(stats.resident_bytes, 0);

    // Even when a separate tier holds a warm cache entry for part 1, a later
    // restarted query still re-verifies over S3 and cannot mask a missing or
    // corrupted object with cached bytes.
    f.peer.clear_exchanges();
    f.tier = ColdTier::start_with_cache_stats(
        f.peer.client(WAIT),
        LIMITS.window.max_part_bytes,
        1 << 20,
    )
    .unwrap();
    let narrow_req = window_req(TABLET, TENANT, 450, 550, 4);
    let warmed = f
        .query_scripted(
            &index,
            SERIES_A,
            narrow_req,
            LIMITS,
            &[(&key1, GetReply::Stored), (&key1, GetReply::Stored)],
        )
        .unwrap();
    f.peer.idle();
    assert_eq!(warmed.window.samples.len(), 1);
    assert!(f.tier.cached_bytes() >= len1);
    assert_eq!(f.tier.cache_stats().unwrap().resident_parts, 1);

    f.peer.clear_exchanges();
    let err = f
        .query_scripted(
            &index,
            SERIES_A,
            narrow_req,
            LIMITS,
            &[(&key1, GetReply::Status(404, MARKER.as_bytes()))],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(ref msg)))
            if msg.contains("HTTP status 404") && !msg.contains(MARKER)
    ));
    assert_eq!(f.tier.cache_stats().unwrap().hot_hits, 0);
    assert_eq!(f.peer.exchanges().len(), 1);

    f.peer.clear_exchanges();
    let err = f
        .query_scripted(
            &index,
            SERIES_A,
            narrow_req,
            LIMITS,
            &[(&key1, GetReply::Raw200(&corrupt1))],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(f.tier.cache_stats().unwrap().hot_hits, 0);
    assert_eq!(f.peer.exchanges().len(), 1);

    f.assert_originals_intact();
}

#[test]
fn unauthorized_stale_and_empty_reads_never_issue_s3_requests() {
    let (mut f, _) = ReopenedFixture::archived_and_reopened(0);
    let index = f.index(TENANT, 3);
    let other_index = f.index(OTHER, 4);

    let run = |f: &mut ReopenedFixture, idx: &ColdL1Index, series: SeriesId, req: L1Window| {
        idx.query_series_with_receipts(
            &f.pool,
            series,
            req,
            ReceiptSource {
                local_root: f.projection.path(),
                tier: &mut f.tier,
            },
            LIMITS,
        )
    };

    // Wrong tenant for index grant.
    assert_eq!(
        run(
            &mut f,
            &index,
            FOREIGN,
            window_req(TABLET, OTHER, 100, 550, 3)
        )
        .unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    // Foreign series inside TENANT.
    assert!(matches!(
        run(
            &mut f,
            &index,
            FOREIGN,
            window_req(TABLET, TENANT, 100, 550, 3)
        ),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        )))
    ));
    // TENANT series queried through OTHER tenant's index.
    assert!(matches!(
        run(
            &mut f,
            &other_index,
            SERIES_A,
            window_req(TABLET, OTHER, 100, 550, 4)
        ),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        )))
    ));
    // Wrong tablet.
    assert!(matches!(
        run(
            &mut f,
            &index,
            SERIES_A,
            window_req(TabletId(2), TENANT, 100, 550, 3)
        ),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownTablet(TabletId(2))
        )))
    ));
    // Watermark beyond index grant (cut 4 vs index cut 3).
    assert_eq!(
        run(
            &mut f,
            &index,
            SERIES_A,
            window_req(TABLET, TENANT, 100, 550, 4)
        )
        .unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    // Watermark beyond committed_seq.
    assert!(matches!(
        run(
            &mut f,
            &index,
            SERIES_A,
            window_req(TABLET, TENANT, 100, 550, 99)
        ),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));

    // Authorized empty time window returns empty with zero S3 I/O.
    let empty = run(
        &mut f,
        &index,
        SERIES_A,
        window_req(TABLET, TENANT, 2000, 3000, 3),
    )
    .unwrap();
    assert!(empty.window.samples.is_empty());
    assert!(empty.window.exemplars.is_empty());
    assert_eq!(empty.window.access.touched_parts, 0);
    assert_eq!(empty.recovery, ObjectReads::default());
    assert_eq!(empty.query, ObjectReads::default());

    // Reopening the pool in place invalidates the earlier catalog generation.
    {
        let mut pool = f.pool.lock();
        reopen_in_place(&mut pool);
    }
    assert_eq!(
        run(
            &mut f,
            &index,
            SERIES_A,
            window_req(TABLET, TENANT, 450, 550, 3)
        )
        .unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );

    // Fencing the tablet to a newer epoch invalidates a freshly built Epoch(1)
    // index before any object lookup.
    let fresh = f.index(TENANT, 3);
    f.pool.lock().fence_tablet(TABLET, Epoch(2)).unwrap();
    assert!(matches!(
        run(
            &mut f,
            &fresh,
            SERIES_A,
            window_req(TABLET, TENANT, 450, 550, 3)
        ),
        Err(ColdWindowError::Index(ColdIndexError::Storage(_)))
    ));

    f.peer.idle();
    assert!(f.peer.exchanges().is_empty());
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 0);
    assert_eq!(stats.fetched_bytes, 0);
    f.assert_originals_intact();
}
