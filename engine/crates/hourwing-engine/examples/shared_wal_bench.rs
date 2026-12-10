// SPDX-License-Identifier: Apache-2.0
//! M1-G3 Node-Wide Shared WAL Reproducible Microbenchmark (`D12`).
//!
//! Compares on identical hardware, identical durability (`RealFs`: `F_FULLFSYNC` on macOS,
//! `fdatasync`/`fsync` on Linux), identical WAL sizing, and identical 2,048-sample/request
//! float workloads across `concurrency = 1` and `concurrency = 8`:
//!
//! 1. `1_wal_baseline` — single `Wal<CountingFs<RealFs>>` (pure WAL control)
//! 2. `1_store_head_baseline` — single `Store<CountingFs<RealFs>>` (`background: false`, foreground Head + Staging + WAL control)
//! 3. `16_separate_wals` / `32_separate_wals` — counterfactual without D12 (1 independent `Wal` per tablet)
//! 4. `shared_wal_16_coalesced` / `shared_wal_32_coalesced` — D12 `SharedWal` with node-coalesced sub-batch submission
//! 5. `shared_wal_16_concurrent_subbatches` / `shared_wal_32_concurrent_subbatches` — `SharedWal` with uncoalesced concurrent per-tablet appends
//!
//! Every `(scenario, concurrency)` runs 1 warmup round followed by 3 measured rounds; each round
//! uses an isolated temporary directory, performs a cold reopen verifying 100% of acknowledged
//! frames, sequence numbers, and bit-exact IEEE-754 sample digests, and deletes the temporary
//! directory immediately afterwards.

use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_engine::shared_wal::{
    SharedWal, SharedWalConfig, SharedWalMode, SharedWalTicket, SharedWalWrite,
};
use hourwing_engine::store::{Batch, Store, StoreConfig};
use hourwing_engine::wal::{Wal, WalConfig, KIND_SAMPLES};
use hourwing_faultfs::{DirEntry, File, Fs, LockGuard, Metadata, Open, RealFile, RealFs};
use hourwing_tablet_contract::{
    Epoch, ScopeId, SeriesId, SlotId, TabletId, TabletSeq, WalFrameKind,
};
use serde_json::json;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use xxhash_rust::xxh3::xxh3_64;

const TOTAL_SLOTS: u16 = 4096;
const SERIES_PER_SLOT: u64 = 4;
const ACTIVE_SERIES: usize = (TOTAL_SLOTS as usize) * (SERIES_PER_SLOT as usize); // 16,384
const BASE_TS_MS: i64 = 1_700_000_000_000;
const SEED_TS_MS: i64 = BASE_TS_MS - 60_000;

/// Atomic filesystem I/O counters wrapping `RealFs`.
#[derive(Default)]
struct FsCounters {
    sync_data_calls: AtomicU64,
    sync_all_calls: AtomicU64,
    sync_dir_calls: AtomicU64,
    write_calls: AtomicU64,
    write_bytes: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
struct FsCounterSnapshot {
    sync_data_calls: u64,
    sync_all_calls: u64,
    sync_dir_calls: u64,
    write_calls: u64,
    write_bytes: u64,
}

impl FsCounterSnapshot {
    fn total_fsync_calls(self) -> u64 {
        self.sync_data_calls + self.sync_all_calls + self.sync_dir_calls
    }
}

impl FsCounters {
    fn reset(&self) {
        self.sync_data_calls.store(0, Ordering::SeqCst);
        self.sync_all_calls.store(0, Ordering::SeqCst);
        self.sync_dir_calls.store(0, Ordering::SeqCst);
        self.write_calls.store(0, Ordering::SeqCst);
        self.write_bytes.store(0, Ordering::SeqCst);
    }

    fn snapshot(&self) -> FsCounterSnapshot {
        FsCounterSnapshot {
            sync_data_calls: self.sync_data_calls.load(Ordering::SeqCst),
            sync_all_calls: self.sync_all_calls.load(Ordering::SeqCst),
            sync_dir_calls: self.sync_dir_calls.load(Ordering::SeqCst),
            write_calls: self.write_calls.load(Ordering::SeqCst),
            write_bytes: self.write_bytes.load(Ordering::SeqCst),
        }
    }
}

#[derive(Clone)]
struct CountingFs<F: Fs + Clone> {
    inner: F,
    counters: Arc<FsCounters>,
}

impl CountingFs<RealFs> {
    fn new_real() -> (Self, Arc<FsCounters>) {
        let counters = Arc::new(FsCounters::default());
        (
            Self {
                inner: RealFs::default(),
                counters: counters.clone(),
            },
            counters,
        )
    }
}

struct CountingFile<Fl: File> {
    inner: Fl,
    counters: Arc<FsCounters>,
}

impl<Fl: File> File for CountingFile<Fl> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.inner.read_at(buf, offset)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        let n = self.inner.write_at(buf, offset)?;
        self.counters.write_calls.fetch_add(1, Ordering::Relaxed);
        self.counters
            .write_bytes
            .fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }

    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.append(buf)?;
        self.counters.write_calls.fetch_add(1, Ordering::Relaxed);
        self.counters
            .write_bytes
            .fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }

    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        self.inner.fallocate(offset, len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.counters
            .sync_data_calls
            .fetch_add(1, Ordering::Relaxed);
        self.inner.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.counters.sync_all_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.sync_all()
    }

    fn metadata(&self) -> io::Result<Metadata> {
        self.inner.metadata()
    }

    fn persist_torn(&self, prefix: &[u8], offset: Option<u64>) -> io::Result<()> {
        self.inner.persist_torn(prefix, offset)
    }
}

impl<F: Fs + Clone> Fs for CountingFs<F> {
    type File = CountingFile<F::File>;

    fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
        let inner = self.inner.open(path, flags)?;
        Ok(CountingFile {
            inner,
            counters: self.counters.clone(),
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.inner.unlink(path)
    }

    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.inner.mkdir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.inner.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.counters.sync_dir_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.sync_dir(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.inner.metadata(path)
    }

    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        self.inner.lock_exclusive(path)
    }
}

/// Pre-allocated series metadata for deterministic zero-allocation label lookup during benchmark runs.
struct SeriesEntry {
    series_id: SeriesId,
    host_val: String,
    slot_val: String,
    local_val: String,
}

struct SeriesUniverse {
    entries: Vec<SeriesEntry>,
}

impl SeriesUniverse {
    fn build() -> Self {
        let mut entries = Vec::with_capacity(ACTIVE_SERIES);
        for slot in 0..TOTAL_SLOTS {
            for local in 1..=SERIES_PER_SLOT {
                let series_id =
                    SeriesId::encode(SlotId(slot), local).expect("valid benchmark SeriesId");
                entries.push(SeriesEntry {
                    series_id,
                    host_val: format!("node-{:03}", slot % 128),
                    slot_val: format!("slot-{slot:04}"),
                    local_val: format!("s-{local}"),
                });
            }
        }
        Self { entries }
    }

    #[inline]
    fn get(&self, slot: u16, local: u64) -> &SeriesEntry {
        let idx = (slot as usize) * (SERIES_PER_SLOT as usize) + (local as usize - 1);
        &self.entries[idx]
    }
}

/// Deterministic sample hash used for commutative multiset verification on cold reopen.
#[inline]
fn hash_sample_tuple(series_id: u64, ts_ms: i64, val: f64) -> u64 {
    let mut raw = [0u8; 24];
    raw[0..8].copy_from_slice(&series_id.to_le_bytes());
    raw[8..16].copy_from_slice(&ts_ms.to_le_bytes());
    raw[16..24].copy_from_slice(&val.to_bits().to_le_bytes());
    xxh3_64(&raw)
}

#[inline]
fn hash_store_sample_tuple(slot_val: &[u8], local_val: &[u8], ts_ms: i64, val: f64) -> u64 {
    let mut buf = Vec::with_capacity(32);
    buf.extend_from_slice(slot_val);
    buf.push(0xff);
    buf.extend_from_slice(local_val);
    buf.push(0xff);
    buf.extend_from_slice(&ts_ms.to_le_bytes());
    buf.extend_from_slice(&val.to_bits().to_le_bytes());
    xxh3_64(&buf)
}

/// Generates the `samples_per_request` deterministic `(slot, local, series_id, ts_ms, val)` tuples
/// for request `req_idx`, scattering uniformly across all 32 macro-segments (`0..4096` slots).
fn generate_request_samples(
    universe: &SeriesUniverse,
    req_idx: usize,
    samples_per_request: usize,
    out: &mut Vec<(u16, u64, u64, i64, f64)>,
) -> u64 {
    out.clear();
    out.reserve(samples_per_request);
    let ts_ms = BASE_TS_MS + (req_idx as i64) * 1_000;
    let local = ((req_idx / 2) as u64 % SERIES_PER_SLOT) + 1;
    let mut digest_sum = 0u64;

    for i in 0..samples_per_request {
        let macro_id = (i % 32) as u16;
        let slot_in_macro = (((i / 32) * 2 + (req_idx & 1)) % 128) as u16;
        let slot = macro_id * 128 + slot_in_macro;
        let entry = universe.get(slot, local);
        let sid = entry.series_id.0;
        let val = (req_idx as f64) * 0.125 + (slot as f64) * 0.001 + (local as f64);
        digest_sum = digest_sum.wrapping_add(hash_sample_tuple(sid, ts_ms, val));
        out.push((slot, local, sid, ts_ms, val));
    }
    digest_sum
}

/// Same delta-varint + IEEE-754 `f64` sample frame encoding used by `hourwing-engine::store`.
fn encode_samples_payload(rows: &[(u64, i64, f64)], out: &mut Vec<u8>) {
    out.clear();
    put_uvarint(out, rows.len() as u64);
    let (mut ps, mut pt) = (0u64, 0i64);
    for &(sid, ts, val) in rows {
        put_varint(out, sid.wrapping_sub(ps) as i64);
        put_varint(out, ts.wrapping_sub(pt));
        out.extend_from_slice(&val.to_le_bytes());
        ps = sid;
        pt = ts;
    }
}

/// Decodes a delta-varint sample frame payload during cold reopen verification.
fn decode_and_verify_samples_payload(payload: &[u8]) -> (u64, u64) {
    let mut r = Reader::new(payload);
    let count = r.uvarint().expect("decode sample count");
    let (mut ps, mut pt) = (0u64, 0i64);
    let mut digest_sum = 0u64;
    for _ in 0..count {
        ps = ps.wrapping_add(r.varint().expect("decode sid delta") as u64);
        pt = pt.wrapping_add(r.varint().expect("decode ts delta"));
        let raw_v = r.bytes(8).expect("decode f64 bytes");
        let mut arr = [0u8; 8];
        arr.copy_from_slice(raw_v);
        let val = f64::from_le_bytes(arr);
        assert!(val.is_finite(), "decoded non-finite sample value");
        digest_sum = digest_sum.wrapping_add(hash_sample_tuple(ps, pt, val));
    }
    assert!(r.is_empty(), "trailing bytes in sample frame");
    (count, digest_sum)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    Wal1Baseline,
    Store1HeadBaseline,
    SeparateWals16,
    SeparateWals32,
    SharedWal16Coalesced,
    SharedWal32Coalesced,
    SharedWal16ConcurrentSubbatches,
    SharedWal32ConcurrentSubbatches,
}

impl Scenario {
    const ALL: [Self; 8] = [
        Self::Wal1Baseline,
        Self::Store1HeadBaseline,
        Self::SeparateWals16,
        Self::SeparateWals32,
        Self::SharedWal16Coalesced,
        Self::SharedWal32Coalesced,
        Self::SharedWal16ConcurrentSubbatches,
        Self::SharedWal32ConcurrentSubbatches,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::Wal1Baseline => "1_wal_baseline",
            Self::Store1HeadBaseline => "1_store_head_baseline",
            Self::SeparateWals16 => "16_separate_wals",
            Self::SeparateWals32 => "32_separate_wals",
            Self::SharedWal16Coalesced => "shared_wal_16_coalesced",
            Self::SharedWal32Coalesced => "shared_wal_32_coalesced",
            Self::SharedWal16ConcurrentSubbatches => "shared_wal_16_concurrent_subbatches",
            Self::SharedWal32ConcurrentSubbatches => "shared_wal_32_concurrent_subbatches",
        }
    }

    const fn shards(self) -> usize {
        match self {
            Self::Wal1Baseline | Self::Store1HeadBaseline => 1,
            Self::SeparateWals16
            | Self::SharedWal16Coalesced
            | Self::SharedWal16ConcurrentSubbatches => 16,
            Self::SeparateWals32
            | Self::SharedWal32Coalesced
            | Self::SharedWal32ConcurrentSubbatches => 32,
        }
    }

    const fn category(self) -> &'static str {
        match self {
            Self::Wal1Baseline => "control_1_pure_wal",
            Self::Store1HeadBaseline => "control_1_store_with_head",
            Self::SeparateWals16 | Self::SeparateWals32 => "control_2_separate_wals_counterfactual",
            Self::SharedWal16Coalesced | Self::SharedWal32Coalesced => {
                "experiment_3_d12_shared_wal_node_coalesced"
            }
            Self::SharedWal16ConcurrentSubbatches | Self::SharedWal32ConcurrentSubbatches => {
                "experiment_4_shared_wal_uncoalesced_subbatches"
            }
        }
    }
}

#[derive(Clone, Debug)]
struct RoundMetrics {
    round_index: usize,
    is_warmup: bool,
    requests: usize,
    samples_per_request: usize,
    total_samples: u64,
    elapsed_ms: f64,
    req_per_sec: f64,
    samples_per_sec: f64,
    total_fsync_calls: u64,
    sync_data_calls: u64,
    sync_all_calls: u64,
    sync_dir_calls: u64,
    fsync_per_req: f64,
    write_calls: u64,
    write_bytes: u64,
    acked_payload_bytes: u64,
    wal_groups: u64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    max_us: f64,
    client_prep_share_of_req_latency_pct: f64,
    client_prep_wall_pct: f64,
    process_user_cpu_ms: f64,
    process_sys_cpu_ms: f64,
    cold_verified_frames: u64,
    cold_verified_samples: u64,
}

fn process_cpu_times_ms() -> (f64, f64) {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    if rc != 0 {
        return (0.0, 0.0);
    }
    let user_ms =
        (usage.ru_utime.tv_sec as f64) * 1_000.0 + (usage.ru_utime.tv_usec as f64) / 1_000.0;
    let sys_ms =
        (usage.ru_stime.tv_sec as f64) * 1_000.0 + (usage.ru_stime.tv_usec as f64) / 1_000.0;
    (user_ms, sys_ms)
}

fn percentile_us(sorted_us: &[f64], p: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = (((sorted_us.len() - 1) as f64) * p).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)]
}

fn median_f64(vals: &[f64]) -> f64 {
    let mut v = vals.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = v.len() / 2;
    if v.len() % 2 == 1 {
        v[mid]
    } else {
        0.5 * (v[mid - 1] + v[mid])
    }
}

fn median_u64(vals: &[u64]) -> u64 {
    let mut v = vals.to_vec();
    v.sort_unstable();
    v[v.len() / 2]
}

#[derive(Clone)]
struct BenchConfig {
    requests: usize,
    warmup_requests: usize,
    samples_per_request: usize,
    rounds: usize,
    segment_bytes: u64,
    max_buffer_bytes: usize,
    max_body_bytes: usize,
    cooldown_ms: u64,
    work_dir: Option<PathBuf>,
    json_out: Option<PathBuf>,
}

impl BenchConfig {
    fn wal_config(&self) -> WalConfig {
        WalConfig {
            segment_bytes: self.segment_bytes,
            max_buffer_bytes: self.max_buffer_bytes,
            max_body_bytes: self.max_body_bytes,
            max_group_wait: Duration::ZERO,
        }
    }

    fn shared_wal_config(&self) -> SharedWalConfig {
        SharedWalConfig {
            segment_bytes: self.segment_bytes,
            max_buffer_bytes: self.max_buffer_bytes,
            max_frame_payload_bytes: self.max_body_bytes,
            max_group_wait: Duration::ZERO,
        }
    }

    fn make_tempdir(&self) -> tempfile::TempDir {
        match &self.work_dir {
            Some(base) => {
                std::fs::create_dir_all(base).expect("create work_dir");
                tempfile::tempdir_in(base).expect("tempdir_in")
            }
            None => tempfile::tempdir().expect("tempdir"),
        }
    }
}

fn run_single_round(
    cfg: &BenchConfig,
    universe: &Arc<SeriesUniverse>,
    scenario: Scenario,
    concurrency: usize,
    round_index: usize,
    is_warmup: bool,
) -> RoundMetrics {
    let requests = if is_warmup {
        cfg.warmup_requests
    } else {
        cfg.requests
    };
    let samples_per_req = cfg.samples_per_request;
    let shards = scenario.shards();
    assert_eq!(samples_per_req % shards, 0);
    let samples_per_sub = (samples_per_req / shards) as u32;
    let slots_per_shard = (TOTAL_SLOTS as usize) / shards;

    let td = cfg.make_tempdir();
    let root = td.path().to_path_buf();
    let (counting_fs, counters) = CountingFs::new_real();

    // Runner closure executed identically by 1 or 8 pre-spawned client threads.
    let next_req = Arc::new(AtomicUsize::new(0));
    let start_barrier = Arc::new(Barrier::new(concurrency + 1));

    struct WorkerOutput {
        latencies_us: Vec<f64>,
        prep_ns_sum: u64,
        req_ns_sum: u64,
        payload_bytes: u64,
        sample_digest_sum: u64,
        store_digest_sum: u64,
    }

    let (
        elapsed,
        cpu_before,
        cpu_after,
        fs_snap,
        wal_groups,
        worker_outputs,
        cold_verified_frames,
        cold_verified_samples,
    ) = match scenario {
        Scenario::Wal1Baseline => {
            let wal_dir = root.join("wal");
            let wal = Arc::new(
                Wal::open(counting_fs, &wal_dir, cfg.wal_config(), 0, |_| Ok(()))
                    .expect("open Wal1Baseline"),
            );
            counters.reset();

            let mut handles = Vec::with_capacity(concurrency);
            for c in 0..concurrency {
                let w = wal.clone();
                let u = universe.clone();
                let q = next_req.clone();
                let bar = start_barrier.clone();
                handles.push(
                    std::thread::Builder::new()
                        .name(format!("client-{c}"))
                        .spawn(move || {
                            let mut raw = Vec::with_capacity(samples_per_req);
                            let mut sorted = Vec::with_capacity(samples_per_req);
                            let mut payload = Vec::with_capacity(samples_per_req * 14);
                            let mut out = WorkerOutput {
                                latencies_us: Vec::with_capacity(requests / concurrency + 2),
                                prep_ns_sum: 0,
                                req_ns_sum: 0,
                                payload_bytes: 0,
                                sample_digest_sum: 0,
                                store_digest_sum: 0,
                            };
                            bar.wait();
                            loop {
                                let req_idx = q.fetch_add(1, Ordering::Relaxed);
                                if req_idx >= requests {
                                    break;
                                }
                                let t0 = Instant::now();
                                let digest = generate_request_samples(
                                    &u,
                                    req_idx,
                                    samples_per_req,
                                    &mut raw,
                                );
                                sorted.clear();
                                sorted
                                    .extend(raw.iter().map(|&(_, _, sid, ts, val)| (sid, ts, val)));
                                sorted.sort_unstable_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
                                encode_samples_payload(&sorted, &mut payload);
                                let prep_ns = t0.elapsed().as_nanos() as u64;

                                let lsn = w
                                    .append_payload(KIND_SAMPLES, 0, 0, &payload)
                                    .expect("wal append");
                                w.wait_durable(lsn).expect("wal wait_durable");
                                let total_ns = t0.elapsed().as_nanos() as u64;

                                out.prep_ns_sum += prep_ns;
                                out.req_ns_sum += total_ns;
                                out.payload_bytes += payload.len() as u64;
                                out.sample_digest_sum = out.sample_digest_sum.wrapping_add(digest);
                                out.latencies_us.push(total_ns as f64 / 1_000.0);
                            }
                            out
                        })
                        .expect("spawn client"),
                );
            }

            let cpu_b = process_cpu_times_ms();
            start_barrier.wait();
            let wall_t0 = Instant::now();
            let outs: Vec<WorkerOutput> = handles
                .into_iter()
                .map(|h| h.join().expect("join client"))
                .collect();
            let wall_elapsed = wall_t0.elapsed();
            let cpu_a = process_cpu_times_ms();
            let snap = counters.snapshot();
            let groups = wal.groups();
            wal.close().expect("close wal");
            drop(wal);

            // Cold reopen verification!
            let expected_bytes: u64 = outs.iter().map(|o| o.payload_bytes).sum();
            let expected_digest: u64 = outs
                .iter()
                .fold(0u64, |acc, o| acc.wrapping_add(o.sample_digest_sum));
            let mut v_frames = 0u64;
            let mut v_samples = 0u64;
            let mut v_bytes = 0u64;
            let mut v_digest = 0u64;
            let reopened = Wal::open(RealFs::default(), &wal_dir, cfg.wal_config(), 0, |fr| {
                assert_eq!(fr.kind, KIND_SAMPLES);
                v_frames += 1;
                v_bytes += fr.payload.len() as u64;
                let (cnt, dg) = decode_and_verify_samples_payload(fr.payload);
                v_samples += cnt;
                v_digest = v_digest.wrapping_add(dg);
                Ok(())
            })
            .expect("cold reopen Wal1Baseline");
            drop(reopened);
            assert_eq!(v_frames, requests as u64);
            assert_eq!(v_samples, (requests * samples_per_req) as u64);
            assert_eq!(v_bytes, expected_bytes);
            assert_eq!(v_digest, expected_digest);

            (
                wall_elapsed,
                cpu_b,
                cpu_a,
                snap,
                groups,
                outs,
                v_frames,
                v_samples,
            )
        }

        Scenario::Store1HeadBaseline => {
            let store_root = root.join("store");
            let store_cfg = StoreConfig {
                wal: cfg.wal_config(),
                seal_rows: usize::MAX / 4,
                checkpoint_bytes: usize::MAX / 4,
                background: false,
                ..StoreConfig::default()
            };
            let store = Arc::new(
                Store::open(counting_fs, &store_root, store_cfg.clone())
                    .expect("open Store1HeadBaseline"),
            );

            // Pre-register the 16,384 active series before steady-state measurement so we measure
            // pure steady-state foreground Head lookup + Staging + WAL durability on equal footing.
            for chunk in universe.entries.chunks(2048) {
                let mut seed_batch = Batch::default();
                for e in chunk {
                    seed_batch.push_series(
                        [
                            (
                                b"__name__".as_slice(),
                                b"hw_node_cpu_seconds_total".as_slice(),
                            ),
                            (b"host".as_slice(), e.host_val.as_bytes()),
                            (b"series".as_slice(), e.local_val.as_bytes()),
                            (b"slot".as_slice(), e.slot_val.as_bytes()),
                        ],
                        [(SEED_TS_MS, 0.0)],
                    );
                }
                let lsn = store
                    .ingest(&mut seed_batch)
                    .expect("seed ingest")
                    .expect("seed lsn");
                store.wait_durable(lsn).expect("seed wait_durable");
            }
            let groups_before = store.stats().wal_groups;
            counters.reset();

            let mut handles = Vec::with_capacity(concurrency);
            for c in 0..concurrency {
                let st = store.clone();
                let u = universe.clone();
                let q = next_req.clone();
                let bar = start_barrier.clone();
                handles.push(
                    std::thread::Builder::new()
                        .name(format!("client-{c}"))
                        .spawn(move || {
                            let mut raw = Vec::with_capacity(samples_per_req);
                            let mut batch = Batch::default();
                            let mut out = WorkerOutput {
                                latencies_us: Vec::with_capacity(requests / concurrency + 2),
                                prep_ns_sum: 0,
                                req_ns_sum: 0,
                                payload_bytes: 0,
                                sample_digest_sum: 0,
                                store_digest_sum: 0,
                            };
                            bar.wait();
                            loop {
                                let req_idx = q.fetch_add(1, Ordering::Relaxed);
                                if req_idx >= requests {
                                    break;
                                }
                                let t0 = Instant::now();
                                let _ = generate_request_samples(
                                    &u,
                                    req_idx,
                                    samples_per_req,
                                    &mut raw,
                                );
                                batch.clear();
                                let mut s_digest = 0u64;
                                for &(slot, local, _, ts, val) in &raw {
                                    let e = u.get(slot, local);
                                    s_digest = s_digest.wrapping_add(hash_store_sample_tuple(
                                        e.slot_val.as_bytes(),
                                        e.local_val.as_bytes(),
                                        ts,
                                        val,
                                    ));
                                    batch.push_series(
                                        [
                                            (
                                                b"__name__".as_slice(),
                                                b"hw_node_cpu_seconds_total".as_slice(),
                                            ),
                                            (b"host".as_slice(), e.host_val.as_bytes()),
                                            (b"series".as_slice(), e.local_val.as_bytes()),
                                            (b"slot".as_slice(), e.slot_val.as_bytes()),
                                        ],
                                        [(ts, val)],
                                    );
                                }
                                let prep_ns = t0.elapsed().as_nanos() as u64;

                                let lsn = st
                                    .ingest(&mut batch)
                                    .expect("store ingest")
                                    .expect("store lsn");
                                st.wait_durable(lsn).expect("store wait_durable");
                                let total_ns = t0.elapsed().as_nanos() as u64;

                                out.prep_ns_sum += prep_ns;
                                out.req_ns_sum += total_ns;
                                out.store_digest_sum = out.store_digest_sum.wrapping_add(s_digest);
                                out.latencies_us.push(total_ns as f64 / 1_000.0);
                            }
                            out
                        })
                        .expect("spawn client"),
                );
            }

            let cpu_b = process_cpu_times_ms();
            start_barrier.wait();
            let wall_t0 = Instant::now();
            let outs: Vec<WorkerOutput> = handles
                .into_iter()
                .map(|h| h.join().expect("join client"))
                .collect();
            let wall_elapsed = wall_t0.elapsed();
            let cpu_a = process_cpu_times_ms();
            let snap = counters.snapshot();
            let groups = store.stats().wal_groups.saturating_sub(groups_before);
            store.close().expect("close store");
            drop(store);

            // Cold reopen Store from disk and verify all 16,384 series and all timed samples!
            let expected_s_digest: u64 = outs
                .iter()
                .fold(0u64, |acc, o| acc.wrapping_add(o.store_digest_sum));
            let reopened =
                Store::open(RealFs::default(), &store_root, store_cfg).expect("cold reopen Store");
            let rstats = reopened.stats();
            assert_eq!(rstats.series, ACTIVE_SERIES);
            let mut v_samples = 0u64;
            let mut v_digest = 0u64;
            let all_matcher = [hourwing_engine::query::Matcher::new(
                b"__name__",
                hourwing_engine::query::Op::Eq,
                b"hw_node_cpu_seconds_total",
            )
            .expect("valid matcher")];
            reopened
                .export(
                    &all_matcher,
                    BASE_TS_MS,
                    i64::MAX,
                    |sref, ts_slice, val_slice| {
                        let mut labels_buf = Vec::new();
                        sref.labels(&mut labels_buf);
                        let mut slot_b: &[u8] = b"";
                        let mut local_b: &[u8] = b"";
                        for &(k, v) in &labels_buf {
                            if k == b"slot" {
                                slot_b = v;
                            } else if k == b"series" {
                                local_b = v;
                            }
                        }
                        for (&ts, &val) in ts_slice.iter().zip(val_slice.iter()) {
                            v_samples += 1;
                            v_digest = v_digest
                                .wrapping_add(hash_store_sample_tuple(slot_b, local_b, ts, val));
                        }
                        Ok(())
                    },
                )
                .expect("cold export Store");
            reopened.close().expect("close reopened store");
            drop(reopened);
            assert_eq!(v_samples, (requests * samples_per_req) as u64);
            assert_eq!(v_digest, expected_s_digest);

            (
                wall_elapsed,
                cpu_b,
                cpu_a,
                snap,
                groups,
                outs,
                requests as u64,
                v_samples,
            )
        }

        Scenario::SeparateWals16 | Scenario::SeparateWals32 => {
            let mut wals = Vec::with_capacity(shards);
            for t in 0..shards {
                let dir = root.join(format!("wal-{t:02}"));
                let w = Wal::open(counting_fs.clone(), &dir, cfg.wal_config(), 0, |_| Ok(()))
                    .expect("open separate wal");
                wals.push(w);
            }
            let wals = Arc::new(wals);
            counters.reset();

            let mut handles = Vec::with_capacity(concurrency);
            for c in 0..concurrency {
                let ws = wals.clone();
                let u = universe.clone();
                let q = next_req.clone();
                let bar = start_barrier.clone();
                handles.push(
                    std::thread::Builder::new()
                        .name(format!("client-{c}"))
                        .spawn(move || {
                            let mut raw = Vec::with_capacity(samples_per_req);
                            let mut buckets: Vec<Vec<(u64, i64, f64)>> = (0..shards)
                                .map(|_| Vec::with_capacity(samples_per_sub as usize))
                                .collect();
                            let mut payloads: Vec<Vec<u8>> =
                                (0..shards).map(|_| Vec::with_capacity(2048)).collect();
                            let mut lsns = Vec::with_capacity(shards);
                            let mut out = WorkerOutput {
                                latencies_us: Vec::with_capacity(requests / concurrency + 2),
                                prep_ns_sum: 0,
                                req_ns_sum: 0,
                                payload_bytes: 0,
                                sample_digest_sum: 0,
                                store_digest_sum: 0,
                            };
                            bar.wait();
                            loop {
                                let req_idx = q.fetch_add(1, Ordering::Relaxed);
                                if req_idx >= requests {
                                    break;
                                }
                                let t0 = Instant::now();
                                let digest = generate_request_samples(
                                    &u,
                                    req_idx,
                                    samples_per_req,
                                    &mut raw,
                                );
                                for b in &mut buckets {
                                    b.clear();
                                }
                                for &(slot, _, sid, ts, val) in &raw {
                                    let shard = (slot as usize) / slots_per_shard;
                                    buckets[shard].push((sid, ts, val));
                                }
                                let mut req_bytes = 0u64;
                                for (b, p) in buckets.iter_mut().zip(payloads.iter_mut()) {
                                    b.sort_unstable_by(|x, y| (x.0, x.1).cmp(&(y.0, y.1)));
                                    encode_samples_payload(b, p);
                                    req_bytes += p.len() as u64;
                                }
                                let prep_ns = t0.elapsed().as_nanos() as u64;

                                // Enqueue into all `shards` independent WALs so their committer
                                // threads issue `sync_data` concurrently, then wait for all `shards`.
                                lsns.clear();
                                for (w, p) in ws.iter().zip(payloads.iter()) {
                                    lsns.push(
                                        w.append_payload(KIND_SAMPLES, 0, 0, p)
                                            .expect("append separate wal"),
                                    );
                                }
                                for (w, &lsn) in ws.iter().zip(lsns.iter()) {
                                    w.wait_durable(lsn).expect("wait separate wal");
                                }
                                let total_ns = t0.elapsed().as_nanos() as u64;

                                out.prep_ns_sum += prep_ns;
                                out.req_ns_sum += total_ns;
                                out.payload_bytes += req_bytes;
                                out.sample_digest_sum = out.sample_digest_sum.wrapping_add(digest);
                                out.latencies_us.push(total_ns as f64 / 1_000.0);
                            }
                            out
                        })
                        .expect("spawn client"),
                );
            }

            let cpu_b = process_cpu_times_ms();
            start_barrier.wait();
            let wall_t0 = Instant::now();
            let outs: Vec<WorkerOutput> = handles
                .into_iter()
                .map(|h| h.join().expect("join client"))
                .collect();
            let wall_elapsed = wall_t0.elapsed();
            let cpu_a = process_cpu_times_ms();
            let snap = counters.snapshot();
            let groups: u64 = wals.iter().map(|w| w.groups()).sum();
            for w in wals.iter() {
                w.close().expect("close separate wal");
            }
            drop(wals);

            // Cold reopen all 16 / 32 separate WALs and verify 100% of frames & sample digests!
            let expected_bytes: u64 = outs.iter().map(|o| o.payload_bytes).sum();
            let expected_digest: u64 = outs
                .iter()
                .fold(0u64, |acc, o| acc.wrapping_add(o.sample_digest_sum));
            let mut v_frames = 0u64;
            let mut v_samples = 0u64;
            let mut v_bytes = 0u64;
            let mut v_digest = 0u64;
            for t in 0..shards {
                let dir = root.join(format!("wal-{t:02}"));
                let mut shard_frames = 0u64;
                let reopened = Wal::open(RealFs::default(), &dir, cfg.wal_config(), 0, |fr| {
                    assert_eq!(fr.kind, KIND_SAMPLES);
                    shard_frames += 1;
                    v_bytes += fr.payload.len() as u64;
                    let (cnt, dg) = decode_and_verify_samples_payload(fr.payload);
                    v_samples += cnt;
                    v_digest = v_digest.wrapping_add(dg);
                    Ok(())
                })
                .expect("cold reopen separate wal");
                drop(reopened);
                assert_eq!(shard_frames, requests as u64);
                v_frames += shard_frames;
            }
            assert_eq!(v_frames, (requests * shards) as u64);
            assert_eq!(v_samples, (requests * samples_per_req) as u64);
            assert_eq!(v_bytes, expected_bytes);
            assert_eq!(v_digest, expected_digest);

            (
                wall_elapsed,
                cpu_b,
                cpu_a,
                snap,
                groups,
                outs,
                v_frames,
                v_samples,
            )
        }

        Scenario::SharedWal16Coalesced
        | Scenario::SharedWal32Coalesced
        | Scenario::SharedWal16ConcurrentSubbatches
        | Scenario::SharedWal32ConcurrentSubbatches => {
            let coalesced = matches!(
                scenario,
                Scenario::SharedWal16Coalesced | Scenario::SharedWal32Coalesced
            );
            let wal_dir = root.join("shared_wal");
            let swal = Arc::new(
                SharedWal::open(
                    counting_fs,
                    &wal_dir,
                    cfg.shared_wal_config(),
                    SharedWalMode::BackgroundGroupCommit,
                    |_| Ok(()),
                )
                .expect("open SharedWal"),
            );
            for t in 1..=shards as u64 {
                swal.register_tablet(TabletId(t), Epoch(1), TabletSeq::ZERO)
                    .expect("register_tablet");
            }
            counters.reset();

            let mut handles = Vec::with_capacity(concurrency);
            for c in 0..concurrency {
                let sw = swal.clone();
                let u = universe.clone();
                let q = next_req.clone();
                let bar = start_barrier.clone();
                handles.push(
                    std::thread::Builder::new()
                        .name(format!("client-{c}"))
                        .spawn(move || {
                            let mut raw = Vec::with_capacity(samples_per_req);
                            let mut buckets: Vec<Vec<(u64, i64, f64)>> = (0..shards)
                                .map(|_| Vec::with_capacity(samples_per_sub as usize))
                                .collect();
                            let mut payloads: Vec<Vec<u8>> =
                                (0..shards).map(|_| Vec::with_capacity(2048)).collect();
                            let mut tickets: Vec<SharedWalTicket> = Vec::with_capacity(shards);
                            let mut out = WorkerOutput {
                                latencies_us: Vec::with_capacity(requests / concurrency + 2),
                                prep_ns_sum: 0,
                                req_ns_sum: 0,
                                payload_bytes: 0,
                                sample_digest_sum: 0,
                                store_digest_sum: 0,
                            };
                            bar.wait();
                            loop {
                                let req_idx = q.fetch_add(1, Ordering::Relaxed);
                                if req_idx >= requests {
                                    break;
                                }
                                let t0 = Instant::now();
                                let digest = generate_request_samples(
                                    &u,
                                    req_idx,
                                    samples_per_req,
                                    &mut raw,
                                );
                                for b in &mut buckets {
                                    b.clear();
                                }
                                for &(slot, _, sid, ts, val) in &raw {
                                    let shard = (slot as usize) / slots_per_shard;
                                    buckets[shard].push((sid, ts, val));
                                }
                                let mut req_bytes = 0u64;
                                for (b, p) in buckets.iter_mut().zip(payloads.iter_mut()) {
                                    b.sort_unstable_by(|x, y| (x.0, x.1).cmp(&(y.0, y.1)));
                                    encode_samples_payload(b, p);
                                    req_bytes += p.len() as u64;
                                }
                                let prep_ns = t0.elapsed().as_nanos() as u64;

                                if !coalesced {
                                    // Uncoalesced per-tablet appends: enqueue each sub-batch
                                    // individually (acquiring the WAL mutex and waking the committer
                                    // per tablet without node-level pre-coalescing), then wait for
                                    // all `shards` tickets across all `concurrency` client threads.
                                    tickets.clear();
                                    for (idx, p) in payloads.iter().enumerate() {
                                        tickets.push(
                                            sw.enqueue_frame(SharedWalWrite::data_next_seq(
                                                TabletId(idx as u64 + 1),
                                                Epoch(1),
                                                ScopeId(2),
                                                WalFrameKind::Samples,
                                                0,
                                                samples_per_sub,
                                                p,
                                            ))
                                            .expect("enqueue uncoalesced sub-batch"),
                                        );
                                    }
                                    for t in &tickets {
                                        sw.wait_durable(t.frame_seq)
                                            .expect("wait uncoalesced sub-batch");
                                    }
                                } else if concurrency == 1 {
                                    // At concurrency=1, requests execute strictly 0..requests so we
                                    // exercise exact `tablet_seq == next_seq` validation.
                                    let exact_seq = TabletSeq(req_idx as u64 + 1);
                                    let writes: Vec<SharedWalWrite<'_>> = (0..shards)
                                        .map(|idx| {
                                            SharedWalWrite::data(
                                                TabletId(idx as u64 + 1),
                                                Epoch(1),
                                                exact_seq,
                                                ScopeId(2),
                                                WalFrameKind::Samples,
                                                0,
                                                samples_per_sub,
                                                &payloads[idx],
                                            )
                                        })
                                        .collect();
                                    let outcomes =
                                        sw.submit_node_batch(&writes).expect("submit_node_batch");
                                    for item in outcomes {
                                        item.expect("tablet sub-batch ack");
                                    }
                                } else {
                                    let writes: Vec<SharedWalWrite<'_>> = (0..shards)
                                        .map(|idx| {
                                            SharedWalWrite::data_next_seq(
                                                TabletId(idx as u64 + 1),
                                                Epoch(1),
                                                ScopeId(2),
                                                WalFrameKind::Samples,
                                                0,
                                                samples_per_sub,
                                                &payloads[idx],
                                            )
                                        })
                                        .collect();
                                    let outcomes =
                                        sw.submit_node_batch(&writes).expect("submit_node_batch");
                                    for item in outcomes {
                                        item.expect("tablet sub-batch ack");
                                    }
                                }
                                let total_ns = t0.elapsed().as_nanos() as u64;

                                out.prep_ns_sum += prep_ns;
                                out.req_ns_sum += total_ns;
                                out.payload_bytes += req_bytes;
                                out.sample_digest_sum = out.sample_digest_sum.wrapping_add(digest);
                                out.latencies_us.push(total_ns as f64 / 1_000.0);
                            }
                            out
                        })
                        .expect("spawn client"),
                );
            }

            let cpu_b = process_cpu_times_ms();
            start_barrier.wait();
            let wall_t0 = Instant::now();
            let outs: Vec<WorkerOutput> = handles
                .into_iter()
                .map(|h| h.join().expect("join client"))
                .collect();
            let wall_elapsed = wall_t0.elapsed();
            let cpu_a = process_cpu_times_ms();
            let snap = counters.snapshot();
            let groups = swal.groups();
            swal.close().expect("close SharedWal");
            drop(swal);

            // Cold reopen SharedWal and verify every frame CRC, contiguous tablet_seq 1..=requests, and sample digests!
            let expected_bytes: u64 = outs.iter().map(|o| o.payload_bytes).sum();
            let expected_digest: u64 = outs
                .iter()
                .fold(0u64, |acc, o| acc.wrapping_add(o.sample_digest_sum));
            let mut v_frames = 0u64;
            let mut v_samples = 0u64;
            let mut v_bytes = 0u64;
            let mut v_digest = 0u64;
            let mut expected_next_per_tablet = vec![1u64; shards];
            let reopened = SharedWal::open(
                RealFs::default(),
                &wal_dir,
                cfg.shared_wal_config(),
                SharedWalMode::ManualStep,
                |fr| {
                    assert_eq!(fr.header.kind, WalFrameKind::Samples);
                    let tid_idx = (fr.header.tablet_id.0 as usize) - 1;
                    assert_eq!(
                        fr.header.tablet_seq.0, expected_next_per_tablet[tid_idx],
                        "cold replay non-contiguous tablet_seq on tablet {}",
                        fr.header.tablet_id.0
                    );
                    expected_next_per_tablet[tid_idx] += 1;
                    v_frames += 1;
                    v_bytes += fr.payload.len() as u64;
                    let (cnt, dg) = decode_and_verify_samples_payload(fr.payload);
                    v_samples += cnt;
                    v_digest = v_digest.wrapping_add(dg);
                    Ok(())
                },
            )
            .expect("cold reopen SharedWal");
            for t in 1..=shards as u64 {
                let st = reopened
                    .tablet_durable_state(TabletId(t))
                    .expect("state")
                    .expect("tablet present");
                assert_eq!(st.durable_seq, TabletSeq(requests as u64));
                assert_eq!(st.fenced_epoch, Epoch(1));
            }
            drop(reopened);
            assert_eq!(v_frames, (requests * shards) as u64);
            assert_eq!(v_samples, (requests * samples_per_req) as u64);
            assert_eq!(v_bytes, expected_bytes);
            assert_eq!(v_digest, expected_digest);

            (
                wall_elapsed,
                cpu_b,
                cpu_a,
                snap,
                groups,
                outs,
                v_frames,
                v_samples,
            )
        }
    };

    // Drop TempDir immediately so temporary WAL segments are cleaned up after each round!
    drop(td);

    let mut all_latencies_us: Vec<f64> = worker_outputs
        .iter()
        .flat_map(|o| o.latencies_us.iter().copied())
        .collect();
    all_latencies_us.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    assert_eq!(all_latencies_us.len(), requests);

    let prep_ns_total: u64 = worker_outputs.iter().map(|o| o.prep_ns_sum).sum();
    let req_ns_total: u64 = worker_outputs.iter().map(|o| o.req_ns_sum).sum();
    let acked_payload_bytes: u64 = worker_outputs.iter().map(|o| o.payload_bytes).sum();

    let wall_ns = elapsed.as_nanos() as f64;
    let elapsed_secs = elapsed.as_secs_f64();
    let total_samples = (requests * samples_per_req) as u64;
    let total_fsync = fs_snap.total_fsync_calls();

    RoundMetrics {
        round_index,
        is_warmup,
        requests,
        samples_per_request: samples_per_req,
        total_samples,
        elapsed_ms: elapsed_secs * 1_000.0,
        req_per_sec: (requests as f64) / elapsed_secs,
        samples_per_sec: (total_samples as f64) / elapsed_secs,
        total_fsync_calls: total_fsync,
        sync_data_calls: fs_snap.sync_data_calls,
        sync_all_calls: fs_snap.sync_all_calls,
        sync_dir_calls: fs_snap.sync_dir_calls,
        fsync_per_req: (total_fsync as f64) / (requests as f64),
        write_calls: fs_snap.write_calls,
        write_bytes: fs_snap.write_bytes,
        acked_payload_bytes,
        wal_groups,
        p50_us: percentile_us(&all_latencies_us, 0.50),
        p95_us: percentile_us(&all_latencies_us, 0.95),
        p99_us: percentile_us(&all_latencies_us, 0.99),
        max_us: percentile_us(&all_latencies_us, 1.00),
        client_prep_share_of_req_latency_pct: if req_ns_total > 0 {
            (prep_ns_total as f64) / (req_ns_total as f64) * 100.0
        } else {
            0.0
        },
        client_prep_wall_pct: if wall_ns > 0.0 {
            (prep_ns_total as f64) / wall_ns * 100.0
        } else {
            0.0
        },
        process_user_cpu_ms: (cpu_after.0 - cpu_before.0).max(0.0),
        process_sys_cpu_ms: (cpu_after.1 - cpu_before.1).max(0.0),
        cold_verified_frames,
        cold_verified_samples,
    }
}

fn round_to_json(r: &RoundMetrics) -> serde_json::Value {
    json!({
        "round_index": r.round_index,
        "is_warmup": r.is_warmup,
        "requests": r.requests,
        "samples_per_request": r.samples_per_request,
        "total_samples": r.total_samples,
        "elapsed_ms": r.elapsed_ms,
        "req_per_sec": r.req_per_sec,
        "samples_per_sec": r.samples_per_sec,
        "total_fsync_calls": r.total_fsync_calls,
        "sync_data_calls": r.sync_data_calls,
        "sync_all_calls": r.sync_all_calls,
        "sync_dir_calls": r.sync_dir_calls,
        "fsync_per_req": r.fsync_per_req,
        "write_calls": r.write_calls,
        "write_bytes": r.write_bytes,
        "acked_payload_bytes": r.acked_payload_bytes,
        "wal_groups": r.wal_groups,
        "latency_us": {
            "p50": r.p50_us,
            "p95": r.p95_us,
            "p99": r.p99_us,
            "max": r.max_us,
        },
        "client_prep_share_of_req_latency_pct": r.client_prep_share_of_req_latency_pct,
        "client_prep_wall_pct": r.client_prep_wall_pct,
        "process_user_cpu_ms": r.process_user_cpu_ms,
        "process_sys_cpu_ms": r.process_sys_cpu_ms,
        "cold_verified_frames": r.cold_verified_frames,
        "cold_verified_samples": r.cold_verified_samples,
    })
}

fn cmd_stdout(prog: &str, args: &[&str]) -> String {
    Command::new(prog)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".into())
}

fn proc_field(path: &str, key: &str) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()?
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            (name.trim() == key).then(|| value.trim().to_string())
        })
}

fn parse_args() -> BenchConfig {
    let mut cfg = BenchConfig {
        requests: 256,
        warmup_requests: 64,
        samples_per_request: 2048,
        rounds: 3,
        segment_bytes: 64 << 20,
        max_buffer_bytes: 16 << 20,
        max_body_bytes: 16 << 20,
        cooldown_ms: 2000,
        work_dir: None,
        json_out: None,
    };

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--json-out" => {
                cfg.json_out = Some(PathBuf::from(
                    args.next().expect("--json-out requires a path"),
                ));
            }
            "--requests" => {
                cfg.requests = args
                    .next()
                    .expect("--requests requires an integer")
                    .parse()
                    .expect("invalid --requests");
            }
            "--warmup-requests" => {
                cfg.warmup_requests = args
                    .next()
                    .expect("--warmup-requests requires an integer")
                    .parse()
                    .expect("invalid --warmup-requests");
            }
            "--samples-per-request" => {
                cfg.samples_per_request = args
                    .next()
                    .expect("--samples-per-request requires an integer")
                    .parse()
                    .expect("invalid --samples-per-request");
            }
            "--rounds" => {
                cfg.rounds = args
                    .next()
                    .expect("--rounds requires an integer")
                    .parse()
                    .expect("invalid --rounds");
            }
            "--cooldown-ms" => {
                cfg.cooldown_ms = args
                    .next()
                    .expect("--cooldown-ms requires an integer")
                    .parse()
                    .expect("invalid --cooldown-ms");
            }
            "--work-dir" => {
                cfg.work_dir = Some(PathBuf::from(
                    args.next().expect("--work-dir requires a path"),
                ));
            }
            other => panic!("unknown argument: {other}"),
        }
    }
    assert!(cfg.requests > 0 && cfg.warmup_requests > 0 && cfg.rounds > 0);
    assert_eq!(
        cfg.samples_per_request % 32,
        0,
        "--samples-per-request must be divisible by 32"
    );
    cfg
}

fn main() {
    // Silence unused-import warning if RealFile is only referenced via trait associated type.
    let _ = std::marker::PhantomData::<RealFile>;

    let cfg = parse_args();
    let universe = Arc::new(SeriesUniverse::build());
    let concurrencies = [1usize, 8usize];

    let os_name = std::env::consts::OS;
    let arch_name = std::env::consts::ARCH;
    let cpu_brand = if os_name == "macos" {
        cmd_stdout("sysctl", &["-n", "machdep.cpu.brand_string"])
    } else {
        proc_field("/proc/cpuinfo", "model name").unwrap_or_else(|| cmd_stdout("uname", &["-p"]))
    };
    let hw_mem_bytes = if os_name == "macos" {
        cmd_stdout("sysctl", &["-n", "hw.memsize"])
    } else {
        proc_field("/proc/meminfo", "MemTotal")
            .and_then(|kib| kib.trim_end_matches("kB").trim().parse::<u64>().ok())
            .map(|kib| (kib * 1024).to_string())
            .unwrap_or_else(|| "unknown".into())
    };
    let kernel_version = cmd_stdout("uname", &["-srvm"]);
    let git_head = cmd_stdout(
        "git",
        &["-C", env!("CARGO_MANIFEST_DIR"), "rev-parse", "HEAD"],
    );
    let rustc_version = cmd_stdout("rustc", &["--version"]);
    let unix_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    let durability_primitive = if os_name == "macos" {
        "RealFs: fcntl(fd, F_FULLFSYNC) on both sync_data/sync_all and directory sync_dir (includes NVMe device volatile write-cache flush)"
    } else {
        "RealFs: fdatasync on sync_data, fsync on sync_all and directory sync_dir"
    };

    println!("=== Hourwing M1-G3 Shared WAL Microbenchmark (D12) ===");
    println!("Host: {cpu_brand} ({os_name}/{arch_name}), kernel: {kernel_version}");
    println!("Durability: {durability_primitive}");
    println!(
        "Workload: {} requests/round ({} warmup), {} float samples/req ({} samples/round), {} active series, {} measured rounds",
        cfg.requests,
        cfg.warmup_requests,
        cfg.samples_per_request,
        cfg.requests * cfg.samples_per_request,
        ACTIVE_SERIES,
        cfg.rounds
    );
    println!(
        "Equal-footing WAL config: segment_bytes={} MiB, max_buffer_bytes={} MiB, max_group_wait=0ms\n",
        cfg.segment_bytes >> 20,
        cfg.max_buffer_bytes >> 20
    );

    let mut suite_results = Vec::new();

    for &concurrency in &concurrencies {
        println!(
            "--- Concurrency = {concurrency} -----------------------------------------------------------------------------------"
        );
        println!(
            "{:<38} {:>9} {:>9} {:>9} {:>12} {:>9} {:>9} {:>9} {:>7}",
            "Scenario",
            "fsyncs",
            "fsync/req",
            "req/s",
            "samples/s",
            "p50(us)",
            "p95(us)",
            "p99(us)",
            "prep%"
        );

        for scenario in Scenario::ALL {
            if cfg.cooldown_ms > 0 {
                std::thread::sleep(Duration::from_millis(cfg.cooldown_ms));
            }
            let warmup = run_single_round(&cfg, &universe, scenario, concurrency, 0, true);
            let mut rounds = Vec::with_capacity(cfg.rounds);
            for r in 1..=cfg.rounds {
                rounds.push(run_single_round(
                    &cfg,
                    &universe,
                    scenario,
                    concurrency,
                    r,
                    false,
                ));
            }

            let med_total_fsync = median_u64(
                &rounds
                    .iter()
                    .map(|x| x.total_fsync_calls)
                    .collect::<Vec<_>>(),
            );
            let med_sync_data =
                median_u64(&rounds.iter().map(|x| x.sync_data_calls).collect::<Vec<_>>());
            let med_fsync_per_req =
                median_f64(&rounds.iter().map(|x| x.fsync_per_req).collect::<Vec<_>>());
            let med_req_s = median_f64(&rounds.iter().map(|x| x.req_per_sec).collect::<Vec<_>>());
            let med_samples_s =
                median_f64(&rounds.iter().map(|x| x.samples_per_sec).collect::<Vec<_>>());
            let med_p50 = median_f64(&rounds.iter().map(|x| x.p50_us).collect::<Vec<_>>());
            let med_p95 = median_f64(&rounds.iter().map(|x| x.p95_us).collect::<Vec<_>>());
            let med_p99 = median_f64(&rounds.iter().map(|x| x.p99_us).collect::<Vec<_>>());
            let med_max = median_f64(&rounds.iter().map(|x| x.max_us).collect::<Vec<_>>());
            let med_write_calls =
                median_u64(&rounds.iter().map(|x| x.write_calls).collect::<Vec<_>>());
            let med_write_bytes =
                median_u64(&rounds.iter().map(|x| x.write_bytes).collect::<Vec<_>>());
            let med_groups = median_u64(&rounds.iter().map(|x| x.wal_groups).collect::<Vec<_>>());
            let med_prep_share = median_f64(
                &rounds
                    .iter()
                    .map(|x| x.client_prep_share_of_req_latency_pct)
                    .collect::<Vec<_>>(),
            );
            let med_prep_wall = median_f64(
                &rounds
                    .iter()
                    .map(|x| x.client_prep_wall_pct)
                    .collect::<Vec<_>>(),
            );

            println!(
                "{:<38} {:>9} {:>9.3} {:>9.1} {:>12.0} {:>9.0} {:>9.0} {:>9.0} {:>6.2}%",
                scenario.name(),
                med_total_fsync,
                med_fsync_per_req,
                med_req_s,
                med_samples_s,
                med_p50,
                med_p95,
                med_p99,
                med_prep_share
            );

            suite_results.push(json!({
                "scenario": scenario.name(),
                "category": scenario.category(),
                "shards": scenario.shards(),
                "concurrency": concurrency,
                "warmup": round_to_json(&warmup),
                "rounds": rounds.iter().map(round_to_json).collect::<Vec<_>>(),
                "median": {
                    "total_fsync_calls": med_total_fsync,
                    "sync_data_calls": med_sync_data,
                    "fsync_per_req": med_fsync_per_req,
                    "req_per_sec": med_req_s,
                    "samples_per_sec": med_samples_s,
                    "write_calls": med_write_calls,
                    "write_bytes": med_write_bytes,
                    "wal_groups": med_groups,
                    "latency_us": {
                        "p50": med_p50,
                        "p95": med_p95,
                        "p99": med_p99,
                        "max": med_max,
                    },
                    "client_prep_share_of_req_latency_pct": med_prep_share,
                    "client_prep_wall_pct": med_prep_wall,
                }
            }));
        }
        println!();
    }

    let receipt = json!({
        "gate": "M1-G3",
        "decision": "D12",
        "generated_at_unix_sec": unix_ts,
        "environment": {
            "os": os_name,
            "arch": arch_name,
            "cpu_brand": cpu_brand,
            "hw_mem_bytes": hw_mem_bytes,
            "kernel": kernel_version,
            "git_head": git_head,
            "rustc": rustc_version,
            "durability_semantics": durability_primitive,
            "vm_reference_note": "Hourwing acknowledges only after RealFs sync_data (macOS F_FULLFSYNC / Linux fdatasync) completes; VictoriaMetrics acknowledges after in-memory raw-row insertion without a WAL or fsync.",
        },
        "parameters": {
            "active_series": ACTIVE_SERIES,
            "total_slots": TOTAL_SLOTS,
            "series_per_slot": SERIES_PER_SLOT,
            "requests_per_round": cfg.requests,
            "warmup_requests": cfg.warmup_requests,
            "samples_per_request": cfg.samples_per_request,
            "samples_per_round": cfg.requests * cfg.samples_per_request,
            "measured_rounds": cfg.rounds,
            "concurrencies": concurrencies,
            "segment_bytes": cfg.segment_bytes,
            "max_buffer_bytes": cfg.max_buffer_bytes,
            "max_body_bytes": cfg.max_body_bytes,
            "max_group_wait_ms": 0,
            "inter_scenario_cooldown_ms": cfg.cooldown_ms,
            "cold_reopen_verification": "every round cold-reopens WAL/Store from disk and verifies 100% of frames, contiguous per-tablet sequences, and commutative XXH3-64 sample multiset digests before deleting the round temp directory",
        },
        "results": suite_results,
    });

    if let Some(out_path) = &cfg.json_out {
        if let Some(parent) = out_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).expect("create json-out parent dir");
            }
        }
        let pretty = serde_json::to_string_pretty(&receipt).expect("serialize JSON receipt");
        std::fs::write(out_path, pretty).expect("write JSON receipt");
        println!("Wrote JSON receipt to {}", out_path.display());
    }
}
