//! `M1-G3` on the product engine: does one node-wide WAL shared by 16 or 32 tablets keep the
//! throughput, tail latency and sync count of a node that writes a single tablet?
//!
//! Every scenario writes the same requests of 2,048 float samples over 16,384 active series (4,096
//! slots with 4 series each) through `PersistentTabletPool`'s three-phase write path: prepare under
//! the pool lock, encode and sync through `WalIo` outside it, publish under the lock again. That is
//! the path the storage node takes for the primary copy of a write.
//!
//! - `1_tablet_baseline`: one tablet owns every slot; a request is one sub-batch.
//! - `shared_wal_16_coalesced`, `shared_wal_32_coalesced`: 16 or 32 tablets share the pool and its
//!   WAL; a request is one `NodeWriteBatch` with one sub-batch per tablet.
//! - `16_separate_wals`, `32_separate_wals`: the counterfactual without a shared WAL, one pool and
//!   WAL per tablet; a request writes its sub-batches one pool after another.
//!
//! Each `(scenario, concurrency)` runs one warmup round and three measured rounds, each in a fresh
//! directory: open the pools, register the tablets as primaries at epoch 1, write every series once
//! with its definition (not timed), then send the round's requests from `concurrency` threads. After
//! a round the pools are closed and checked cold: every WAL segment is scanned without a torn tail,
//! each tablet's sequence numbers run contiguously from 1, the samples match an order-independent
//! digest of everything acknowledged, and the pools reopen through recovery. The receipt holds each
//! round and the median of the measured rounds. Syncs are counted by `RealFs` (file and directory
//! syncs). WAL segments rotate at 32 MiB as on a storage node. No maintenance runs, so the numbers
//! cover the foreground write path only.
//!
//! ```text
//! cargo run --release -p hourwing-tablet-store --example shared_wal_bench -- \
//!     --work-dir DIR --json-out RECEIPT.json [--git-head SHA] [--requests N] [--rounds N]
//!     [--warmup N] [--concurrency 1,8]
//! ```
//!
//! Judge receipts with `python3 -B tools/g3_gate.py RECEIPT.json ...`.

use hourwing_faultfs::latency::{DATA_SYNC, FULL_SYNC};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::coverage::CoverageManifest;
use hourwing_tablet_contract::engine::{
    NodeWriteBatch, TabletRegistration, TabletStorageEngine, TabletWriteSubBatch,
};
use hourwing_tablet_contract::fence::TabletRole;
use hourwing_tablet_contract::ids::{
    Epoch, OriginSeq, ScopeGroupId, ScopeId, SeriesId, SlotId, SlotRange, SubBatchId, TabletId,
    SLOTS_PER_GROUP,
};
use hourwing_tablet_contract::lease::SimClock;
use hourwing_tablet_contract::series::{CanonicalLabel, SeriesDef};
use hourwing_tablet_contract::SampleValue;
use hourwing_tablet_store::{
    scan_wal_segment, PersistentTabletPool, PreparedWriteBatch, SegmentScanOutcome,
    TabletPoolConfig, WalRecordPayload,
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

type Pool = PersistentTabletPool<RealFs, SimClock>;

const SERIES_PER_SLOT: usize = 4;
const SERIES: usize = SLOTS_PER_GROUP as usize * SERIES_PER_SLOT;
const SAMPLES_PER_REQUEST: usize = 2048;
const WAL_SEGMENT_BYTES: u64 = 32 * 1024 * 1024;
const SCOPE_GROUP: ScopeGroupId = ScopeGroupId(1);
const SCOPE: ScopeId = ScopeId(2);
const EPOCH: Epoch = Epoch(1);
const BASE_TS_MS: i64 = 1_700_000_000_000;
const PAUSE_BETWEEN_GROUPS: Duration = Duration::from_secs(2);

/// Name, tablets and whether each tablet has its own pool and WAL.
const SCENARIOS: [(&str, usize, bool); 5] = [
    ("1_tablet_baseline", 1, false),
    ("shared_wal_16_coalesced", 16, false),
    ("shared_wal_32_coalesced", 32, false),
    ("16_separate_wals", 16, true),
    ("32_separate_wals", 32, true),
];

struct Args {
    work_dir: PathBuf,
    json_out: PathBuf,
    git_head: String,
    requests: usize,
    rounds: usize,
    warmup: usize,
    concurrency: Vec<usize>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        work_dir: std::env::temp_dir().join("hourwing-shared-wal-bench"),
        json_out: PathBuf::from("shared-wal-bench.json"),
        git_head: std::env::var("HOURWING_GIT_HEAD").unwrap_or_else(|_| "unknown".to_owned()),
        requests: 256,
        rounds: 3,
        warmup: 64,
        concurrency: vec![1, 8],
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or(format!("{flag} needs a value"));
        let number = |raw: String| raw.parse::<usize>().map_err(|e| format!("{raw}: {e}"));
        match flag.as_str() {
            "--work-dir" => args.work_dir = PathBuf::from(value()?),
            "--json-out" => args.json_out = PathBuf::from(value()?),
            "--git-head" => args.git_head = value()?,
            "--requests" => args.requests = number(value()?)?,
            "--rounds" => args.rounds = number(value()?)?,
            "--warmup" => args.warmup = number(value()?)?,
            "--concurrency" => {
                args.concurrency = value()?
                    .split(',')
                    .map(|c| number(c.to_owned()))
                    .collect::<Result<_, _>>()?
            }
            _ => return Err(format!("unknown argument {flag}")),
        }
    }
    if args.requests == 0 || args.rounds == 0 || args.concurrency.contains(&0) {
        return Err("--requests, --rounds and every concurrency must be positive".to_owned());
    }
    Ok(args)
}

fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Order-independent digest term of one sample.
fn sample_term(series: SeriesId, timestamp_ms: i64, value: f64) -> u64 {
    splitmix(series.0 ^ splitmix(timestamp_ms as u64 ^ splitmix(value.to_bits())))
}

fn series_id(index: usize) -> SeriesId {
    let slot = (index / SERIES_PER_SLOT) as u16;
    let local = (index % SERIES_PER_SLOT) as u64 + 1;
    SeriesId::encode(SlotId(slot), local).expect("series id")
}

fn series_def(index: usize) -> SeriesDef {
    SeriesDef::new(
        SCOPE,
        series_id(index),
        vec![
            CanonicalLabel::new("__name__", "node_cpu_seconds_total").expect("name"),
            CanonicalLabel::new("series", index.to_string()).expect("series"),
        ],
        OriginSeq::ZERO,
    )
    .expect("series def")
}

/// One scenario's tablets over its pools.
struct Layout {
    tablets: usize,
    separate: bool,
}

impl Layout {
    fn pools(&self) -> usize {
        if self.separate {
            self.tablets
        } else {
            1
        }
    }

    fn pool_of(&self, tablet: usize) -> usize {
        if self.separate {
            tablet
        } else {
            0
        }
    }

    fn series_per_tablet(&self) -> usize {
        SERIES / self.tablets
    }

    fn slot_range(&self, tablet: usize) -> SlotRange {
        let width = SLOTS_PER_GROUP as usize / self.tablets;
        SlotRange::new((tablet * width) as u16, ((tablet + 1) * width - 1) as u16).expect("range")
    }

    /// Request `request`'s batches, one per pool, and the digest of their samples. A request
    /// takes `2048 / tablets` series of every tablet, rotating through its series. `define`
    /// writes every series of every tablet once, with its definition.
    fn batches(&self, request: u64, define: bool) -> (Vec<NodeWriteBatch>, u64) {
        let per_tablet = SAMPLES_PER_REQUEST / self.tablets;
        let mut batches: Vec<NodeWriteBatch> = (0..self.pools())
            .map(|_| NodeWriteBatch {
                sub_batches: Vec::new(),
            })
            .collect();
        let mut digest = 0u64;
        let timestamp_ms = if define {
            BASE_TS_MS - 1000
        } else {
            BASE_TS_MS + request as i64 * 1000
        };
        for tablet in 0..self.tablets {
            let first = tablet * self.series_per_tablet();
            let picks: Vec<usize> = if define {
                (first..first + self.series_per_tablet()).collect()
            } else {
                (0..per_tablet)
                    .map(|j| first + (request as usize * per_tablet + j) % self.series_per_tablet())
                    .collect()
            };
            let mut samples = Vec::with_capacity(picks.len());
            for (j, &index) in picks.iter().enumerate() {
                let value = (request as usize * SAMPLES_PER_REQUEST + tablet * per_tablet + j)
                    as f64
                    * 0.25;
                digest = digest.wrapping_add(sample_term(series_id(index), timestamp_ms, value));
                samples.push((series_id(index), timestamp_ms, SampleValue::Float(value)));
            }
            let id = (u128::from(!define) << 96) | (u128::from(request) << 16) | tablet as u128;
            let mut sha = [0u8; 32];
            sha[..16].copy_from_slice(&id.to_le_bytes());
            sha[16..].copy_from_slice(&id.to_be_bytes());
            batches[self.pool_of(tablet)]
                .sub_batches
                .push(TabletWriteSubBatch {
                    tablet_id: TabletId(tablet as u64 + 1),
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(id),
                    payload_sha256: sha,
                    series_defs: if define {
                        picks.iter().map(|&index| series_def(index)).collect()
                    } else {
                        Vec::new()
                    },
                    samples,
                    exemplars: Vec::new(),
                });
        }
        (batches, digest)
    }
}

fn open_pool(dir: &Path) -> Result<Pool, String> {
    let config = TabletPoolConfig {
        max_wal_segment_bytes: WAL_SEGMENT_BYTES,
        ..TabletPoolConfig::default()
    };
    PersistentTabletPool::open(
        RealFs::default(),
        dir,
        Arc::new(SimClock::new(1_000)),
        config,
    )
    .map_err(|e| format!("open {}: {e}", dir.display()))
}

/// Writes one batch through the three-phase path and fails on any refused sub-batch.
fn submit(pool: &Mutex<Pool>, batch: NodeWriteBatch) -> Result<(), String> {
    let prepared = pool
        .lock()
        .prepare_node_write_batch_for_replicate(batch, &[]);
    let outcome = match prepared {
        PreparedWriteBatch::Immediate(outcome, _) => outcome,
        PreparedWriteBatch::Pending {
            flush,
            tentative_results,
            wal_sync_ops,
        } => {
            let flushed = flush.flush_durable_for_replicate();
            pool.lock()
                .finish_prepared_write_batch(tentative_results, wal_sync_ops, flushed)
                .0
        }
    };
    for result in outcome.results {
        result.map_err(|e| format!("write refused: {e}"))?;
    }
    Ok(())
}

fn syncs() -> u64 {
    let last = |h: &hourwing_faultfs::latency::Histogram| h.cumulative()[h.cumulative().len() - 1];
    last(&DATA_SYNC) + last(&FULL_SYNC)
}

fn wal_segments(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))? {
        let path = entry.map_err(|e| e.to_string())?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if name.starts_with("wal-") && name.ends_with(".log") {
            found.push(path);
        }
    }
    found.sort();
    Ok(found)
}

fn wal_bytes(dirs: &[PathBuf]) -> Result<u64, String> {
    let mut total = 0;
    for dir in dirs {
        for path in wal_segments(dir)? {
            total += std::fs::metadata(&path).map_err(|e| e.to_string())?.len();
        }
    }
    Ok(total)
}

/// Scans every WAL segment of the closed pools and checks contiguous tablet sequences, the
/// sample count and digest, then reopens each pool through recovery.
fn verify(dirs: &[PathBuf], tablets: usize, samples: u64, digest: u64) -> Result<Value, String> {
    let fs = RealFs::default();
    let mut last_seq: BTreeMap<u64, u64> = BTreeMap::new();
    let (mut seen_samples, mut seen_digest, mut frames) = (0u64, 0u64, 0u64);
    for dir in dirs {
        for path in wal_segments(dir)? {
            let outcome = scan_wal_segment(&fs, &path).map_err(|e| e.to_string())?;
            let SegmentScanOutcome::Valid {
                records,
                had_torn_tail: false,
                ..
            } = outcome
            else {
                return Err(format!("{}: torn segment", path.display()));
            };
            for record in records {
                let WalRecordPayload::PrimaryWrite { samples: rows, .. } = record.payload else {
                    continue;
                };
                frames += 1;
                let tablet = record.header.tablet_id.0;
                let seq = record.header.tablet_seq.0;
                let previous = last_seq.insert(tablet, seq).unwrap_or(0);
                if seq != previous + 1 {
                    return Err(format!("tablet {tablet}: sequence {previous} then {seq}"));
                }
                for row in rows {
                    let SampleValue::Float(value) = row.value else {
                        return Err("unexpected sample kind".to_owned());
                    };
                    seen_samples += 1;
                    seen_digest = seen_digest.wrapping_add(sample_term(
                        row.series_id,
                        row.timestamp_ms,
                        value,
                    ));
                }
            }
        }
    }
    if last_seq.len() != tablets {
        return Err(format!(
            "{} of {tablets} tablets in the WAL",
            last_seq.len()
        ));
    }
    if seen_samples != samples || seen_digest != digest {
        return Err(format!(
            "WAL holds {seen_samples} samples, {samples} acknowledged; digests differ: {}",
            seen_digest != digest
        ));
    }
    for dir in dirs {
        drop(open_pool(dir)?);
    }
    Ok(json!({"frames": frames, "samples": seen_samples, "reopened": dirs.len()}))
}

fn percentile(sorted: &[u64], q: f64) -> u64 {
    let rank = ((q * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

/// One round in a fresh directory. Returns its measurements.
fn round(
    root: &Path,
    layout: &Layout,
    concurrency: usize,
    requests: usize,
) -> Result<Value, String> {
    if root.exists() {
        std::fs::remove_dir_all(root).map_err(|e| e.to_string())?;
    }
    let dirs: Vec<PathBuf> = (0..layout.pools())
        .map(|p| root.join(format!("pool-{p}")))
        .collect();
    let mut pools = Vec::new();
    for dir in &dirs {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        pools.push(Mutex::new(open_pool(dir)?));
    }
    for tablet in 0..layout.tablets {
        let id = TabletId(tablet as u64 + 1);
        let range = layout.slot_range(tablet);
        pools[layout.pool_of(tablet)]
            .lock()
            .register_tablet(TabletRegistration::standard(
                SCOPE_GROUP,
                id,
                range,
                EPOCH,
                TabletRole::Primary,
                CoverageManifest::new_full(SCOPE_GROUP, id, range, EPOCH),
            ))
            .map_err(|e| format!("register tablet {tablet}: {e}"))?;
    }
    let (definitions, mut digest) = layout.batches(0, true);
    for (pool, batch) in pools.iter().zip(definitions) {
        submit(pool, batch)?;
    }
    let mut expected_samples = SERIES as u64;

    let bytes_before = wal_bytes(&dirs)?;
    let syncs_before = syncs();
    let next = AtomicUsize::new(0);
    let acknowledged_digest = AtomicU64::new(0);
    let started = Instant::now();
    let per_thread: Vec<Result<Vec<u64>, String>> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..concurrency)
            .map(|_| {
                scope.spawn(|| {
                    let mut latencies = Vec::new();
                    loop {
                        let request = next.fetch_add(1, Ordering::Relaxed);
                        if request >= requests {
                            return Ok(latencies);
                        }
                        let (batches, request_digest) = layout.batches(request as u64, false);
                        let sent = Instant::now();
                        for (pool, batch) in pools.iter().zip(batches) {
                            if !batch.sub_batches.is_empty() {
                                submit(pool, batch)?;
                            }
                        }
                        latencies.push(sent.elapsed().as_micros() as u64);
                        acknowledged_digest.fetch_add(request_digest, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().expect("worker panicked"))
            .collect()
    });
    let elapsed = started.elapsed();
    let fsyncs = syncs() - syncs_before;
    let mut latencies = Vec::with_capacity(requests);
    for worker in per_thread {
        latencies.extend(worker?);
    }
    let bytes = wal_bytes(&dirs)? - bytes_before;
    drop(pools);
    digest = digest.wrapping_add(acknowledged_digest.load(Ordering::Relaxed));
    expected_samples += (requests * SAMPLES_PER_REQUEST) as u64;
    let check = verify(&dirs, layout.tablets, expected_samples, digest)?;
    std::fs::remove_dir_all(root).map_err(|e| e.to_string())?;

    latencies.sort_unstable();
    let seconds = elapsed.as_secs_f64();
    Ok(json!({
        "requests": requests,
        "elapsed_s": seconds,
        "req_per_sec": requests as f64 / seconds,
        "samples_per_sec": (requests * SAMPLES_PER_REQUEST) as f64 / seconds,
        "latency_us": {
            "p50": percentile(&latencies, 0.50),
            "p95": percentile(&latencies, 0.95),
            "p99": percentile(&latencies, 0.99),
            "max": latencies[latencies.len() - 1],
        },
        "fsync_total": fsyncs,
        "fsync_per_req": fsyncs as f64 / requests as f64,
        "wal_bytes": bytes,
        "wal_bytes_per_sample": bytes as f64 / (requests * SAMPLES_PER_REQUEST) as f64,
        "verify": check,
    }))
}

/// The median of each numeric field over the measured rounds.
fn median(rounds: &[Value]) -> Value {
    fn mid(mut values: Vec<f64>) -> f64 {
        values.sort_by(f64::total_cmp);
        let n = values.len();
        if n % 2 == 1 {
            values[n / 2]
        } else {
            (values[n / 2 - 1] + values[n / 2]) / 2.0
        }
    }
    let field = |path: &[&str]| {
        mid(rounds
            .iter()
            .map(|r| {
                path.iter()
                    .fold(r, |v, k| &v[*k])
                    .as_f64()
                    .unwrap_or(f64::NAN)
            })
            .collect())
    };
    json!({
        "req_per_sec": field(&["req_per_sec"]),
        "samples_per_sec": field(&["samples_per_sec"]),
        "latency_us": {
            "p50": field(&["latency_us", "p50"]),
            "p95": field(&["latency_us", "p95"]),
            "p99": field(&["latency_us", "p99"]),
            "max": field(&["latency_us", "max"]),
        },
        "fsync_per_req": field(&["fsync_per_req"]),
        "wal_bytes_per_sample": field(&["wal_bytes_per_sample"]),
    })
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new(program)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn cpu_brand() -> String {
    std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|info| {
            info.lines()
                .find(|l| l.starts_with("model name"))
                .and_then(|l| l.split(':').nth(1))
                .map(|s| s.trim().to_owned())
        })
        .or_else(|| command_output("sysctl", &["-n", "machdep.cpu.brand_string"]))
        .unwrap_or_else(|| "unknown".to_owned())
}

fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(error) => {
            eprintln!("shared_wal_bench: {error}");
            std::process::exit(2);
        }
    };
    let mut results = Vec::new();
    for &concurrency in &args.concurrency {
        for (name, tablets, separate) in SCENARIOS {
            let layout = Layout { tablets, separate };
            std::thread::sleep(PAUSE_BETWEEN_GROUPS);
            let root = args.work_dir.join(format!("{name}-c{concurrency}"));
            let run = |requests| {
                round(&root, &layout, concurrency, requests).unwrap_or_else(|error| {
                    eprintln!("shared_wal_bench: {name} c={concurrency}: {error}");
                    std::process::exit(1);
                })
            };
            let warmup = (args.warmup > 0).then(|| run(args.warmup));
            let rounds: Vec<Value> = (0..args.rounds).map(|_| run(args.requests)).collect();
            let summary = median(&rounds);
            eprintln!(
                "c={concurrency} {name}: {:.0} samples/s, p99 {:.0} us, {:.3} fsync/req",
                summary["samples_per_sec"].as_f64().unwrap_or(0.0),
                summary["latency_us"]["p99"].as_f64().unwrap_or(0.0),
                summary["fsync_per_req"].as_f64().unwrap_or(0.0),
            );
            results.push(json!({
                "scenario": name,
                "concurrency": concurrency,
                "tablets": tablets,
                "wals": layout.pools(),
                "warmup": warmup,
                "rounds": rounds,
                "median": summary,
            }));
        }
    }
    let receipt = json!({
        "tool": "engine/crates/hourwing-tablet-store/examples/shared_wal_bench.rs",
        "engine": "product (PersistentTabletPool, WalIo)",
        "parameters": {
            "requests_per_round": args.requests,
            "measured_rounds": args.rounds,
            "warmup_requests": args.warmup,
            "samples_per_request": SAMPLES_PER_REQUEST,
            "active_series": SERIES,
            "wal_segment_bytes": WAL_SEGMENT_BYTES,
            "concurrency": args.concurrency,
        },
        "environment": {
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "cpu_brand": cpu_brand(),
            "logical_cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
            "kernel": command_output("uname", &["-r"]),
            "git_head": args.git_head,
        },
        "results": results,
    });
    let text = serde_json::to_string_pretty(&receipt).expect("receipt");
    if let Err(error) = std::fs::write(&args.json_out, text + "\n") {
        eprintln!("shared_wal_bench: {}: {error}", args.json_out.display());
        std::process::exit(1);
    }
}
