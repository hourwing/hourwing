// SPDX-License-Identifier: Apache-2.0
//! `M1-P1` Local High-Cardinality & Churn Scale Probe (`cluster-architecture-decisions.md` §15).
//!
//! Exercises the unified Track 2 tablet storage & streaming PromQL pushdown kernel on a single
//! `RF=1` multi-tablet node (`16` tablets sharing a single `SharedWal<RealFs>`):
//! - **Part A**: Active series scaling curve (`100k -> 250k -> 500k -> 1,000k`, plus automatic
//!   `2,000k` high-water extension when projected RSS `< 5 GiB`), ingesting 6 scrape intervals
//!   (`[60s..360s]`) per series across 16 `GenerationalHead<RealFs>` + `ChunkedPostingsIndex<RealFs>`
//!   tablets via node-coalesced `SharedWal<RealFs>` (`BackgroundGroupCommit`).
//! - **Part B**: `10%/hour` pod churn convergence at `1,000,000` active series across `6`
//!   consecutive 1-hour epochs (`1,000,000` active -> `1,600,000` cumulative series, `600,000`
//!   cold evicted identities in `HWIDIDX1`/`HWIDMAN1` + sealed `HWTPOST1` postings segments),
//!   plus 1,000-series cold-return `SeriesId` recovery verification.
//! - **Part C**: `1,000,000`-series `sum by (namespace) (rate(http_requests_total[5m]))`
//!   streaming `u32` `SymbolId` pushdown (`analyze_pushdown` -> `execute_tablet_partial` ->
//!   `HWPB` wire `encode_bytes`/`decode_bytes_bounded` -> `merge_tablet_partials`), verified
//!   against `hourwing_promql::eval::Evaluator` (`<= 1e-12` relative error) across 3 rounds.

#![forbid(unsafe_code)]
#![deny(warnings, clippy::all)]

use hashbrown::HashTable;
use hourwing_engine::chunked_postings::{ChunkedPostingsConfig, ChunkedPostingsIndex};
use hourwing_engine::generational_head::{
    GenerationalHead, GenerationalHeadConfig, ResolutionSource,
};
use hourwing_engine::labels::Label;
use hourwing_engine::query::parse_selector;
use hourwing_engine::shared_wal::{SharedWal, SharedWalConfig, SharedWalMode, SharedWalWrite};
use hourwing_faultfs::{protocol::ensure_dir_durable, RealFs};
use hourwing_promql::eval::Evaluator;
use hourwing_promql::parser;
use hourwing_promql::pushdown::{
    analyze_pushdown, execute_tablet_partial, merge_tablet_partials, InternedSeries,
    InternedSeriesCursor, PushdownError, PushdownPlan, PushdownSpec, QueryGrid, QueryMemoryBudget,
    SymbolId, SymbolResolver, TabletPartialBatch,
};
use hourwing_promql::{Labels, MemorySource, Sample, SampleValue, Series, Value};
use hourwing_tablet_contract::{
    Epoch, ScopeId, SeriesId, SlotId, SlotRange, TabletId, TabletSeq, WalFrameKind,
    MAX_WAL_FRAME_PAYLOAD_BYTES, SLOTS_PER_GROUP,
};
use parking_lot::Mutex;
use serde::Serialize;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use xxhash_rust::xxh3::xxh3_64;

#[global_allocator]
static ALLOCATOR: hourwing_cluster::ProcessAllocator = hourwing_cluster::ProcessAllocator;

const SCOPE_ID: u32 = 2;
const SCRAPE_INTERVAL_MS: i64 = 60_000;
const WINDOW_SPAN_MS: i64 = 3_600_000;
const SCRAPES_PER_WINDOW: usize = 6;
const RING_CAP: usize = 6;
const SYMBOL_ARENA_CHUNK_BYTES: usize = 64 * 1024;
const WAL_BATCH_SERIES_PER_TABLET: usize = 2_048;
const AUTO_2M_RSS_BUDGET_BYTES: u64 = 5 * (1 << 30); // 5 GiB

// ============================================================================
// CLI Configuration
// ============================================================================

#[derive(Clone, Debug)]
struct ProbeCli {
    tablets: usize,
    worker_threads: usize,
    max_active_series: usize,
    scale_points: Vec<usize>,
    explicit_scale_points: bool,
    auto_2m: bool,
    churn_windows: usize,
    churn_rate: f64,
    query_rounds: usize,
    query_iters_per_round: usize,
    json_out: Option<PathBuf>,
}

impl Default for ProbeCli {
    fn default() -> Self {
        Self {
            tablets: 16,
            worker_threads: 8,
            max_active_series: 1_000_000,
            scale_points: vec![100_000, 250_000, 500_000, 1_000_000],
            explicit_scale_points: false,
            auto_2m: true,
            churn_windows: 6,
            churn_rate: 0.10,
            query_rounds: 3,
            query_iters_per_round: 25,
            json_out: None,
        }
    }
}

fn parse_cli() -> Result<ProbeCli, String> {
    let mut cfg = ProbeCli::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--tablets" => {
                i += 1;
                cfg.tablets = args
                    .get(i)
                    .ok_or("missing value for --tablets")?
                    .parse()
                    .map_err(|e| format!("bad --tablets: {e}"))?;
            }
            "--worker-threads" => {
                i += 1;
                cfg.worker_threads = args
                    .get(i)
                    .ok_or("missing value for --worker-threads")?
                    .parse()
                    .map_err(|e| format!("bad --worker-threads: {e}"))?;
            }
            "--max-active-series" => {
                i += 1;
                cfg.max_active_series = args
                    .get(i)
                    .ok_or("missing value for --max-active-series")?
                    .parse()
                    .map_err(|e| format!("bad --max-active-series: {e}"))?;
                if !cfg.explicit_scale_points {
                    let mut pts: Vec<usize> = [100_000, 250_000, 500_000, 1_000_000]
                        .into_iter()
                        .filter(|&p| p < cfg.max_active_series)
                        .collect();
                    pts.push(cfg.max_active_series);
                    cfg.scale_points = pts;
                }
            }
            "--scale-points" => {
                i += 1;
                let raw = args.get(i).ok_or("missing value for --scale-points")?;
                let mut pts = Vec::new();
                for part in raw.split(',') {
                    let trimmed = part.trim();
                    if !trimmed.is_empty() {
                        let v: usize = trimmed
                            .parse()
                            .map_err(|e| format!("bad --scale-points entry `{trimmed}`: {e}"))?;
                        pts.push(v);
                    }
                }
                pts.sort_unstable();
                pts.dedup();
                if pts.is_empty() {
                    return Err("--scale-points must not be empty".into());
                }
                cfg.scale_points = pts;
                cfg.explicit_scale_points = true;
            }
            "--no-auto-2m" => {
                cfg.auto_2m = false;
            }
            "--churn-windows" => {
                i += 1;
                cfg.churn_windows = args
                    .get(i)
                    .ok_or("missing value for --churn-windows")?
                    .parse()
                    .map_err(|e| format!("bad --churn-windows: {e}"))?;
            }
            "--churn-rate" => {
                i += 1;
                cfg.churn_rate = args
                    .get(i)
                    .ok_or("missing value for --churn-rate")?
                    .parse()
                    .map_err(|e| format!("bad --churn-rate: {e}"))?;
            }
            "--query-rounds" => {
                i += 1;
                cfg.query_rounds = args
                    .get(i)
                    .ok_or("missing value for --query-rounds")?
                    .parse()
                    .map_err(|e| format!("bad --query-rounds: {e}"))?;
            }
            "--query-iters-per-round" => {
                i += 1;
                cfg.query_iters_per_round = args
                    .get(i)
                    .ok_or("missing value for --query-iters-per-round")?
                    .parse()
                    .map_err(|e| format!("bad --query-iters-per-round: {e}"))?;
            }
            "--json-out" => {
                i += 1;
                cfg.json_out = Some(PathBuf::from(
                    args.get(i).ok_or("missing value for --json-out")?,
                ));
            }
            other => {
                return Err(format!("unknown argument: {other}"));
            }
        }
        i += 1;
    }

    if cfg.tablets == 0 || (SLOTS_PER_GROUP as usize) % cfg.tablets != 0 {
        return Err(format!(
            "--tablets must divide {SLOTS_PER_GROUP} evenly, got {}",
            cfg.tablets
        ));
    }
    if cfg.worker_threads == 0 {
        return Err("--worker-threads must be >= 1".into());
    }
    if cfg.max_active_series == 0 {
        return Err("--max-active-series must be >= 1".into());
    }
    if !(0.0..=1.0).contains(&cfg.churn_rate) {
        return Err("--churn-rate must be in [0.0, 1.0]".into());
    }
    Ok(cfg)
}

// ============================================================================
// Safe Cross-Platform Live OS RSS & Physical Footprint Sampler (forbid unsafe_code)
// ============================================================================

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct OsMemorySample {
    os_rss_bytes: u64,
    os_phys_footprint_bytes: u64,
}

struct ProcessMemoryMonitor {
    pid: u32,
    helper: Option<(Child, ChildStdin, BufReader<ChildStdout>)>,
}

impl ProcessMemoryMonitor {
    fn new() -> Self {
        let pid = std::process::id();
        let helper = Self::spawn_macos_rusage_helper(pid);
        Self { pid, helper }
    }

    fn spawn_macos_rusage_helper(pid: u32) -> Option<(Child, ChildStdin, BufReader<ChildStdout>)> {
        if !cfg!(target_os = "macos") {
            return None;
        }
        let script = r#"
import ctypes, sys
libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
pid = int(sys.argv[1])
buf = (ctypes.c_uint64 * 64)()
for line in sys.stdin:
    if line.strip() == "quit":
        break
    rc = libc.proc_pid_rusage(pid, 4, ctypes.byref(buf))
    if rc == 0:
        sys.stdout.write(f"{buf[8]} {buf[9]}\n")
    else:
        sys.stdout.write("0 0\n")
    sys.stdout.flush()
"#;
        let mut child = Command::new("python3")
            .args(["-u", "-c", script, &pid.to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        let stdin = child.stdin.take()?;
        let stdout = BufReader::new(child.stdout.take()?);
        Some((child, stdin, stdout))
    }

    fn sample(&mut self) -> OsMemorySample {
        // 1. Linux fast path: `/proc/self/status` (`VmRSS:` in kB).
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    if let Some(kb_str) = rest.split_whitespace().next() {
                        if let Ok(kb) = kb_str.parse::<u64>() {
                            let bytes = kb * 1024;
                            return OsMemorySample {
                                os_rss_bytes: bytes,
                                os_phys_footprint_bytes: bytes,
                            };
                        }
                    }
                }
            }
        }

        // 2. macOS `proc_pid_rusage(pid, RUSAGE_INFO_V4)` helper (`ri_resident_size` & `ri_phys_footprint`).
        if let Some((_, stdin, stdout)) = &mut self.helper {
            if stdin
                .write_all(b"sample\n")
                .and_then(|_| stdin.flush())
                .is_ok()
            {
                let mut line = String::new();
                if stdout.read_line(&mut line).is_ok() {
                    let mut parts = line.split_whitespace();
                    if let (Some(rss_s), Some(fp_s)) = (parts.next(), parts.next()) {
                        if let (Ok(rss), Ok(fp)) = (rss_s.parse::<u64>(), fp_s.parse::<u64>()) {
                            if rss > 0 {
                                return OsMemorySample {
                                    os_rss_bytes: rss,
                                    os_phys_footprint_bytes: fp,
                                };
                            }
                        }
                    }
                }
            }
        }

        // 3. Fallback: `ps -o rss= -p <pid>` (`KiB`).
        if let Ok(out) = Command::new("ps")
            .args(["-o", "rss=", "-p", &self.pid.to_string()])
            .output()
        {
            if out.status.success() {
                if let Ok(s) = std::str::from_utf8(&out.stdout) {
                    if let Ok(kb) = s.trim().parse::<u64>() {
                        let bytes = kb * 1024;
                        return OsMemorySample {
                            os_rss_bytes: bytes,
                            os_phys_footprint_bytes: bytes,
                        };
                    }
                }
            }
        }

        OsMemorySample::default()
    }
}

impl Drop for ProcessMemoryMonitor {
    fn drop(&mut self) {
        if let Some((mut child, mut stdin, _)) = self.helper.take() {
            let _ = stdin.write_all(b"quit\n");
            let _ = stdin.flush();
            drop(stdin);
            let _ = child.wait();
        }
    }
}

// ============================================================================
// Compact Arena-Backed Tablet Symbol Table & Streaming Sample Ring
// ============================================================================

#[derive(Clone, Copy, Debug)]
struct SymSpan {
    chunk_idx: u32,
    offset: u32,
    len: u32,
}

/// Zero-per-symbol-malloc bidirectional `SymbolId <-> &str` dictionary backed by `64 KiB` UTF-8
/// chunks, implementing [`hourwing_promql::pushdown::SymbolResolver`] with `O(1)` reverse lookup.
struct CompactTabletSymbols {
    chunks: Vec<String>,
    spans: Vec<SymSpan>,
    by_hash: HashTable<u32>,
}

impl CompactTabletSymbols {
    fn new() -> Self {
        Self {
            chunks: Vec::new(),
            spans: Vec::new(),
            by_hash: HashTable::new(),
        }
    }

    fn with_capacity(expected_syms: usize) -> Self {
        Self {
            chunks: Vec::new(),
            spans: Vec::with_capacity(expected_syms),
            by_hash: HashTable::with_capacity(expected_syms),
        }
    }

    #[inline]
    fn get_str<'a>(chunks: &'a [String], spans: &[SymSpan], sym_id: u32) -> Option<&'a str> {
        let sp = *spans.get(sym_id as usize)?;
        if sp.len == 0 {
            return Some("");
        }
        let chunk = chunks.get(sp.chunk_idx as usize)?;
        let start = sp.offset as usize;
        let end = start.checked_add(sp.len as usize)?;
        chunk.get(start..end)
    }

    fn intern(&mut self, text: &str) -> SymbolId {
        let h = xxh3_64(text.as_bytes());
        let chunks_ref = &self.chunks;
        let spans_ref = &self.spans;
        if let Some(&existing) = self.by_hash.find(h, |&id| {
            Self::get_str(chunks_ref, spans_ref, id) == Some(text)
        }) {
            return SymbolId(existing);
        }

        let span = if text.is_empty() {
            SymSpan {
                chunk_idx: 0,
                offset: 0,
                len: 0,
            }
        } else {
            let fits_last = self
                .chunks
                .last()
                .is_some_and(|c| c.len() + text.len() <= c.capacity());
            if !fits_last {
                let cap = SYMBOL_ARENA_CHUNK_BYTES.max(text.len());
                self.chunks.push(String::with_capacity(cap));
            }
            let chunk_idx = (self.chunks.len() - 1) as u32;
            let chunk = &mut self.chunks[chunk_idx as usize];
            let offset = chunk.len() as u32;
            chunk.push_str(text);
            SymSpan {
                chunk_idx,
                offset,
                len: text.len() as u32,
            }
        };

        let id = self.spans.len() as u32;
        self.spans.push(span);
        let chunks_ref = &self.chunks;
        let spans_ref = &self.spans;
        self.by_hash.insert_unique(h, id, |&other_id| {
            let s = Self::get_str(chunks_ref, spans_ref, other_id).unwrap_or("");
            xxh3_64(s.as_bytes())
        });
        SymbolId(id)
    }

    fn shrink_compact(&mut self) {
        self.chunks.shrink_to_fit();
        self.spans.shrink_to_fit();
        let chunks_ref = &self.chunks;
        let spans_ref = &self.spans;
        self.by_hash.shrink_to_fit(|&id| {
            let s = Self::get_str(chunks_ref, spans_ref, id).unwrap_or("");
            xxh3_64(s.as_bytes())
        });
    }

    fn resident_bytes(&self) -> usize {
        self.chunks.capacity() * std::mem::size_of::<String>()
            + self.chunks.iter().map(String::capacity).sum::<usize>()
            + self.spans.capacity() * std::mem::size_of::<SymSpan>()
            + self.by_hash.allocation_size()
    }
}

impl SymbolResolver for CompactTabletSymbols {
    #[inline]
    fn resolve(&self, id: SymbolId) -> Option<&str> {
        Self::get_str(&self.chunks, &self.spans, id.0)
    }

    #[inline]
    fn lookup(&self, text: &str) -> Option<SymbolId> {
        let h = xxh3_64(text.as_bytes());
        self.by_hash
            .find(h, |&id| {
                Self::get_str(&self.chunks, &self.spans, id) == Some(text)
            })
            .copied()
            .map(SymbolId)
    }

    #[inline]
    fn has_reverse_index(&self) -> bool {
        true
    }
}

#[derive(Clone, Copy)]
struct ActiveSampleRecord {
    series_id: SeriesId,
    pair_off: u32,
    pair_len: u16,
    sample_len: u8,
    last_ts_ms: i64,
    timestamps: [i64; RING_CAP],
    values: [f64; RING_CAP],
}

/// Compact per-tablet active sample ring + symbol table with zero per-series heap allocations.
struct TabletActiveSamples {
    symbols: CompactTabletSymbols,
    label_pairs: Vec<(SymbolId, SymbolId)>,
    records: Vec<ActiveSampleRecord>,
    by_series_id: HashTable<u32>,
}

impl TabletActiveSamples {
    fn new() -> Self {
        Self {
            symbols: CompactTabletSymbols::new(),
            label_pairs: Vec::new(),
            records: Vec::new(),
            by_series_id: HashTable::new(),
        }
    }

    #[inline]
    fn sid_hash(sid: SeriesId) -> u64 {
        sid.0.wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }

    fn append_sample(
        &mut self,
        series_id: SeriesId,
        canon_labels: &[Label<'_>],
        ts_ms: i64,
        value: f64,
    ) {
        let h = Self::sid_hash(series_id);
        let records_ref = &self.records;
        if let Some(&idx) = self
            .by_series_id
            .find(h, |&i| records_ref[i as usize].series_id == series_id)
        {
            let rec = &mut self.records[idx as usize];
            rec.last_ts_ms = rec.last_ts_ms.max(ts_ms);
            let len = rec.sample_len as usize;
            if len > 0 && rec.timestamps[len - 1] == ts_ms {
                rec.values[len - 1] = value;
            } else if len < RING_CAP {
                rec.timestamps[len] = ts_ms;
                rec.values[len] = value;
                rec.sample_len = (len + 1) as u8;
            } else {
                rec.timestamps.copy_within(1..RING_CAP, 0);
                rec.values.copy_within(1..RING_CAP, 0);
                rec.timestamps[RING_CAP - 1] = ts_ms;
                rec.values[RING_CAP - 1] = value;
            }
            return;
        }

        let pair_off = self.label_pairs.len() as u32;
        for &(k, v) in canon_labels {
            let ks = std::str::from_utf8(k).unwrap_or("");
            let vs = std::str::from_utf8(v).unwrap_or("");
            let kid = self.symbols.intern(ks);
            let vid = self.symbols.intern(vs);
            self.label_pairs.push((kid, vid));
        }
        let pair_len = canon_labels.len() as u16;
        let idx = self.records.len() as u32;
        let mut timestamps = [0i64; RING_CAP];
        let mut values = [0.0f64; RING_CAP];
        timestamps[0] = ts_ms;
        values[0] = value;
        self.records.push(ActiveSampleRecord {
            series_id,
            pair_off,
            pair_len,
            sample_len: 1,
            last_ts_ms: ts_ms,
            timestamps,
            values,
        });
        let records_ref = &self.records;
        self.by_series_id.insert_unique(h, idx, |&i| {
            Self::sid_hash(records_ref[i as usize].series_id)
        });
    }

    /// Compacts active sample rings & interned symbols, dropping all series with `last_ts_ms < cutoff_ts_ms`.
    fn evict_before(&mut self, cutoff_ts_ms: i64) {
        let surviving = self
            .records
            .iter()
            .filter(|r| r.last_ts_ms >= cutoff_ts_ms)
            .count();
        let mut next_syms = CompactTabletSymbols::with_capacity(surviving + 4_200);
        let mut next_pairs = Vec::with_capacity(surviving * 5);
        let mut next_records = Vec::with_capacity(surviving);
        let mut next_by_sid = HashTable::with_capacity(surviving);

        for rec in &self.records {
            if rec.last_ts_ms < cutoff_ts_ms {
                continue;
            }
            let new_off = next_pairs.len() as u32;
            let start = rec.pair_off as usize;
            let end = start + rec.pair_len as usize;
            for &(old_k, old_v) in &self.label_pairs[start..end] {
                let k_str = self.symbols.resolve(old_k).unwrap_or("");
                let v_str = self.symbols.resolve(old_v).unwrap_or("");
                let nk = next_syms.intern(k_str);
                let nv = next_syms.intern(v_str);
                next_pairs.push((nk, nv));
            }
            let idx = next_records.len() as u32;
            next_records.push(ActiveSampleRecord {
                pair_off: new_off,
                ..*rec
            });
            let h = Self::sid_hash(rec.series_id);
            next_by_sid.insert_unique(h, idx, |&i| {
                Self::sid_hash(next_records[i as usize].series_id)
            });
        }

        next_syms.shrink_compact();
        next_pairs.shrink_to_fit();
        next_records.shrink_to_fit();
        self.symbols = next_syms;
        self.label_pairs = next_pairs;
        self.records = next_records;
        self.by_series_id = next_by_sid;
    }

    fn resident_bytes(&self) -> usize {
        self.symbols.resident_bytes()
            + self.label_pairs.capacity() * std::mem::size_of::<(SymbolId, SymbolId)>()
            + self.records.capacity() * std::mem::size_of::<ActiveSampleRecord>()
            + self.by_series_id.allocation_size()
    }

    fn materialize_memory_source(&self) -> MemorySource {
        let mut series = Vec::with_capacity(self.records.len());
        for rec in &self.records {
            let mut labels = Labels::new();
            let start = rec.pair_off as usize;
            let end = start + rec.pair_len as usize;
            for &(kid, vid) in &self.label_pairs[start..end] {
                if let (Some(k), Some(v)) = (self.symbols.resolve(kid), self.symbols.resolve(vid)) {
                    labels.insert(k.to_owned(), v.to_owned());
                }
            }
            let n = rec.sample_len as usize;
            let mut samples = Vec::with_capacity(n);
            for s_idx in 0..n {
                samples.push(Sample {
                    timestamp: rec.timestamps[s_idx],
                    start_timestamp: 0,
                    value: SampleValue::Float(rec.values[s_idx]),
                });
            }
            series.push(Series { labels, samples });
        }
        MemorySource { series }
    }
}

/// Lending `InternedSeriesCursor` streaming directly over `TabletActiveSamples` with a single
/// reusable `RING_CAP`-element scratch `Vec<Sample>` (`0` heap allocations across 1M series!).
struct TabletRingCursor<'a> {
    store: &'a TabletActiveSamples,
    pos: usize,
    sample_buf: Vec<Sample>,
}

impl<'a> TabletRingCursor<'a> {
    fn new(store: &'a TabletActiveSamples) -> Self {
        Self {
            store,
            pos: 0,
            sample_buf: Vec::with_capacity(RING_CAP),
        }
    }
}

impl InternedSeriesCursor for TabletRingCursor<'_> {
    #[inline]
    fn next_series(&mut self) -> Result<Option<InternedSeries<'_>>, PushdownError> {
        let Some(rec) = self.store.records.get(self.pos) else {
            return Ok(None);
        };
        self.pos += 1;
        let start = rec.pair_off as usize;
        let end = start + rec.pair_len as usize;
        let labels = &self.store.label_pairs[start..end];

        self.sample_buf.clear();
        let n = rec.sample_len as usize;
        for i in 0..n {
            self.sample_buf.push(Sample {
                timestamp: rec.timestamps[i],
                start_timestamp: 0,
                value: SampleValue::Float(rec.values[i]),
            });
        }
        Ok(Some(InternedSeries {
            labels,
            samples: &self.sample_buf,
        }))
    }
}

// ============================================================================
// Kubernetes Series Catalog & Single-Node Multi-Tablet Cluster Fixture
// ============================================================================

struct K8sLabelCatalog {
    namespaces: Vec<String>,
    services: Vec<String>,
    instances: Vec<String>,
    slots_per_tablet: u16,
}

impl K8sLabelCatalog {
    fn new(num_tablets: usize) -> Self {
        let namespaces = (0..64).map(|i| format!("ns-{i:02}")).collect();
        let services = (0..32).map(|i| format!("svc-{i:02}")).collect();
        let instances = (0..4_096)
            .map(|i| format!("10.0.{}.{}:8080", (i >> 8) & 0xff, i & 0xff))
            .collect();
        Self {
            namespaces,
            services,
            instances,
            slots_per_tablet: SLOTS_PER_GROUP / (num_tablets as u16),
        }
    }

    #[inline]
    fn slot_and_tablet(&self, global_id: u64) -> (SlotId, usize) {
        let slot_raw = (xxh3_64(&global_id.to_le_bytes()) & u64::from(SLOTS_PER_GROUP - 1)) as u16;
        let tablet_idx = (slot_raw / self.slots_per_tablet) as usize;
        (SlotId(slot_raw), tablet_idx)
    }

    #[inline]
    fn format_pod(mut global_id: u64, out: &mut [u8; 12]) {
        out[0..4].copy_from_slice(b"pod-");
        for idx in (4..12).rev() {
            out[idx] = b'0' + (global_id % 10) as u8;
            global_id /= 10;
        }
    }

    #[inline]
    fn build_labels<'a>(&'a self, global_id: u64, pod_buf: &'a mut [u8; 12]) -> [Label<'a>; 5] {
        Self::format_pod(global_id, pod_buf);
        let ns = self.namespaces[(global_id as usize) & 63].as_bytes();
        let svc = self.services[((global_id >> 6) as usize) & 31].as_bytes();
        let inst_idx = ((global_id.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 52) & 0x0fff) as usize;
        let inst = self.instances[inst_idx].as_bytes();
        // Pre-sorted canonical byte order: `__name__` < `instance` < `namespace` < `pod` < `service`
        [
            (b"__name__", b"http_requests_total"),
            (b"instance", inst),
            (b"namespace", ns),
            (b"pod", &pod_buf[..]),
            (b"service", svc),
        ]
    }

    #[inline]
    fn counter_value(global_id: u64, ts_ms: i64) -> f64 {
        let rps = 1.0 + ((global_id % 97) as f64) * 0.25 + (((global_id / 97) % 13) as f64) * 0.05;
        let secs = (ts_ms.max(0) as f64) / 1_000.0;
        100.0 + secs * rps
    }
}

struct NodeTablet {
    tablet_id: TabletId,
    head: GenerationalHead<RealFs>,
    postings: ChunkedPostingsIndex<RealFs>,
    active_samples: Mutex<TabletActiveSamples>,
}

struct ScaleProbeNode {
    _tempdir: tempfile::TempDir,
    catalog: K8sLabelCatalog,
    shared_wal: SharedWal<RealFs>,
    tablets: Vec<NodeTablet>,
}

impl ScaleProbeNode {
    fn open(num_tablets: usize) -> Result<Self, String> {
        let tempdir = tempfile::tempdir().map_err(|e| format!("create tempdir: {e}"))?;
        let root = tempdir.path();
        let wal_dir = root.join("shared_wal");

        let wal_cfg = SharedWalConfig {
            segment_bytes: 128 << 20,
            max_buffer_bytes: 32 << 20,
            max_frame_payload_bytes: MAX_WAL_FRAME_PAYLOAD_BYTES as usize,
            max_group_wait: Duration::ZERO,
        };
        let shared_wal = SharedWal::open_with_baselines(
            RealFs::default(),
            &wal_dir,
            wal_cfg,
            SharedWalMode::BackgroundGroupCommit,
            &[],
            |_| Ok(()),
        )
        .map_err(|e| format!("open SharedWal: {e}"))?;

        let slots_per_tablet = SLOTS_PER_GROUP / (num_tablets as u16);
        let per_tablet_cache = (16 << 20) / num_tablets;
        let mut tablets = Vec::with_capacity(num_tablets);

        for t in 0..num_tablets {
            let tablet_id = TabletId(t as u64 + 1);
            shared_wal
                .register_tablet(tablet_id, Epoch(1), TabletSeq::ZERO)
                .map_err(|e| format!("register tablet {}: {e}", tablet_id.0))?;

            let start_slot = (t as u16) * slots_per_tablet;
            let end_slot = start_slot + slots_per_tablet - 1;
            let slot_range = SlotRange::new(start_slot, end_slot)
                .map_err(|e| format!("slot range {start_slot}..={end_slot}: {e}"))?;

            let t_dir = root.join(format!("tablet-{t:02}"));
            ensure_dir_durable(&RealFs::default(), &t_dir)
                .map_err(|e| format!("ensure tablet dir {}: {e}", t_dir.display()))?;
            let head = GenerationalHead::open(
                RealFs::default(),
                &t_dir.join("head"),
                GenerationalHeadConfig {
                    partition_count: 64,
                    slot_range,
                },
            )
            .map_err(|e| format!("open GenerationalHead {t}: {e}"))?;

            let postings = ChunkedPostingsIndex::open(
                RealFs::default(),
                &t_dir.join("postings"),
                ChunkedPostingsConfig {
                    window_span_ms: WINDOW_SPAN_MS,
                    max_cache_bytes: per_tablet_cache,
                },
            )
            .map_err(|e| format!("open ChunkedPostingsIndex {t}: {e}"))?;

            tablets.push(NodeTablet {
                tablet_id,
                head,
                postings,
                active_samples: Mutex::new(TabletActiveSamples::new()),
            });
        }

        Ok(Self {
            _tempdir: tempdir,
            catalog: K8sLabelCatalog::new(num_tablets),
            shared_wal,
            tablets,
        })
    }

    /// Partitions `series_range` (`start_id..end_id`) deterministically across the `N` tablets.
    fn partition_series_by_tablet(&self, start_id: u64, end_id: u64) -> Vec<Vec<(u64, SlotId)>> {
        let count = end_id.saturating_sub(start_id) as usize;
        let approx_per_tablet = (count / self.tablets.len()).saturating_add(64);
        let mut by_tablet: Vec<Vec<(u64, SlotId)>> = (0..self.tablets.len())
            .map(|_| Vec::with_capacity(approx_per_tablet))
            .collect();
        for gid in start_id..end_id {
            let (slot, tidx) = self.catalog.slot_and_tablet(gid);
            by_tablet[tidx].push((gid, slot));
        }
        by_tablet
    }

    /// Read first-scrape identities after the wave has finished and its metrics have been sampled.
    fn capture_first_active_ids(
        &self,
        samples: &mut [HistoricalSeries],
        new_gids: std::ops::Range<u64>,
        by_tablet: &[Vec<(u64, SlotId)>],
        first_scrape_ms: i64,
    ) -> Result<(), String> {
        let start = samples.partition_point(|s| s.gid < new_gids.start);
        let end = samples.partition_point(|s| s.gid < new_gids.end);
        for sample in &mut samples[start..end] {
            let gid = sample.gid;
            let (slot, tidx) = self.catalog.slot_and_tablet(gid);
            let input = &by_tablet[tidx];
            let pos = input
                .binary_search_by_key(&gid, |&(id, _)| id)
                .map_err(|_| format!("gid {gid} missing from first ingest wave"))?;
            let store = self.tablets[tidx].active_samples.lock();
            // One worker per tablet appends new records in increasing gid order.
            // New gids are the suffix of this tablet's wave. Eviction preserves their order.
            let rec = store
                .records
                .len()
                .checked_sub(input.len() - pos)
                .and_then(|i| store.records.get(i))
                .ok_or_else(|| format!("gid {gid} missing from active sample ring"))?;
            let mut pod = [0; 12];
            let labels = self.catalog.build_labels(gid, &mut pod);
            let off = rec.pair_off as usize;
            let pairs = store
                .label_pairs
                .get(off..off + usize::from(rec.pair_len))
                .ok_or_else(|| format!("invalid active label span for gid {gid}"))?;
            let same_labels = pairs.len() == labels.len()
                && pairs.iter().zip(labels).all(|(&(k, v), (key, value))| {
                    store.symbols.resolve(k).map(str::as_bytes) == Some(key)
                        && store.symbols.resolve(v).map(str::as_bytes) == Some(value)
                });
            if sample.original_id.is_some()
                || !same_labels
                || rec.series_id.slot() != slot
                || rec.sample_len == 0
                || rec.timestamps[0] != first_scrape_ms
            {
                return Err(format!(
                    "first-active identity not established for gid {gid}"
                ));
            }
            sample.original_id = Some(rec.series_id);
        }
        Ok(())
    }

    /// Ingests `scrape_timestamps` across `by_tablet` using `worker_threads` concurrent workers
    /// submitting realistic binary `(series_id, ts_ms, f64)` frames into `SharedWal<RealFs>`.
    fn ingest_partitioned_window(
        &self,
        by_tablet: &[Vec<(u64, SlotId)>],
        window_id: i64,
        scrape_timestamps: &[i64],
        worker_threads: usize,
    ) -> Result<IngestWaveStats, String> {
        let groups_before = self.shared_wal.groups();
        let batches_submitted = AtomicU64::new(0);
        let total_samples = AtomicU64::new(0);
        let cold_misses = AtomicU64::new(0);
        let next_tablet_idx = AtomicUsize::new(0);

        let t0 = Instant::now();
        let worker_count = worker_threads.min(self.tablets.len()).max(1);

        std::thread::scope(|s| -> Result<(), String> {
            let mut handles = Vec::with_capacity(worker_count);
            for _ in 0..worker_count {
                handles.push(s.spawn(|| -> Result<(), String> {
                    let mut wal_payload = Vec::with_capacity(WAL_BATCH_SERIES_PER_TABLET * 24);
                    let mut pod_buf = [0u8; 12];

                    loop {
                        let tidx = next_tablet_idx.fetch_add(1, Ordering::Relaxed);
                        if tidx >= self.tablets.len() {
                            break;
                        }
                        let tablet = &self.tablets[tidx];
                        let series_slice = &by_tablet[tidx];
                        if series_slice.is_empty() {
                            continue;
                        }

                        for (s_idx, &ts_ms) in scrape_timestamps.iter().enumerate() {
                            for chunk in series_slice.chunks(WAL_BATCH_SERIES_PER_TABLET) {
                                wal_payload.clear();
                                let mut has_new_def = false;
                                let mut local_cold_allocs = 0u64;

                                {
                                    let mut sample_store = tablet.active_samples.lock();
                                    for &(gid, slot) in chunk {
                                        let labels = self.catalog.build_labels(gid, &mut pod_buf);
                                        let res = tablet
                                            .head
                                            .resolve_or_allocate(
                                                SCOPE_ID,
                                                Some(slot),
                                                &labels,
                                                ts_ms,
                                            )
                                            .map_err(|e| format!("resolve_or_allocate: {e}"))?;

                                        if matches!(
                                            res.source,
                                            ResolutionSource::NewlyAllocated { .. }
                                                | ResolutionSource::ColdRecovered { .. }
                                        ) {
                                            has_new_def = true;
                                            local_cold_allocs += 1;
                                        }
                                        if s_idx == 0 {
                                            tablet
                                                .postings
                                                .record_series_in_window(
                                                    SCOPE_ID,
                                                    window_id,
                                                    res.series_id,
                                                    &labels,
                                                )
                                                .map_err(|e| {
                                                    format!("record_series_in_window: {e}")
                                                })?;
                                        }

                                        let val = K8sLabelCatalog::counter_value(gid, ts_ms);
                                        sample_store.append_sample(
                                            res.series_id,
                                            &labels,
                                            ts_ms,
                                            val,
                                        );

                                        wal_payload
                                            .extend_from_slice(&res.series_id.0.to_le_bytes());
                                        wal_payload.extend_from_slice(&ts_ms.to_le_bytes());
                                        wal_payload.extend_from_slice(&val.to_bits().to_le_bytes());
                                    }
                                }

                                let kind = if has_new_def {
                                    WalFrameKind::SamplesWithDefs
                                } else {
                                    WalFrameKind::Samples
                                };
                                let write = SharedWalWrite::data_next_seq(
                                    tablet.tablet_id,
                                    Epoch(1),
                                    ScopeId(SCOPE_ID),
                                    kind,
                                    0,
                                    chunk.len() as u32,
                                    &wal_payload,
                                );
                                self.shared_wal
                                    .append_frame(write)
                                    .map_err(|e| format!("SharedWal append_frame: {e}"))?;

                                batches_submitted.fetch_add(1, Ordering::Relaxed);
                                total_samples.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                                if local_cold_allocs > 0 {
                                    cold_misses.fetch_add(local_cold_allocs, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                    Ok(())
                }));
            }

            for h in handles {
                h.join()
                    .map_err(|_| "ingest worker panicked".to_string())??;
            }
            Ok(())
        })?;

        let elapsed = t0.elapsed();
        let groups_delta = self.shared_wal.groups().saturating_sub(groups_before);
        let submitted = batches_submitted.load(Ordering::Relaxed);
        let samples = total_samples.load(Ordering::Relaxed);
        let samples_per_sec = if elapsed.as_secs_f64() > 0.0 {
            (samples as f64) / elapsed.as_secs_f64()
        } else {
            0.0
        };
        let wal_fsync_per_batch = if submitted > 0 {
            (groups_delta as f64) / (submitted as f64)
        } else {
            0.0
        };

        Ok(IngestWaveStats {
            samples_ingested: samples,
            batches_submitted: submitted,
            wal_fsync_groups: groups_delta,
            wal_fsync_per_batch,
            new_or_recovered_series: cold_misses.load(Ordering::Relaxed),
            elapsed_ms: elapsed.as_secs_f64() * 1_000.0,
            ingest_samples_per_sec: samples_per_sec,
        })
    }

    fn seal_postings_window(&self, window_id: i64, worker_threads: usize) -> Result<(), String> {
        let next_idx = AtomicUsize::new(0);
        let workers = worker_threads.min(self.tablets.len()).max(1);
        std::thread::scope(|s| -> Result<(), String> {
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                handles.push(s.spawn(|| -> Result<(), String> {
                    loop {
                        let i = next_idx.fetch_add(1, Ordering::Relaxed);
                        if i >= self.tablets.len() {
                            break;
                        }
                        self.tablets[i]
                            .postings
                            .seal_window(SCOPE_ID, window_id)
                            .map_err(|e| format!("seal_window tablet {i}: {e}"))?;
                    }
                    Ok(())
                }));
            }
            for h in handles {
                h.join().map_err(|_| "seal worker panicked".to_string())??;
            }
            Ok(())
        })
    }

    fn rotate_and_evict_before(
        &self,
        cutoff_ts_ms: i64,
        worker_threads: usize,
    ) -> Result<usize, String> {
        let next_idx = AtomicUsize::new(0);
        let evicted_total = AtomicUsize::new(0);
        let workers = worker_threads.min(self.tablets.len()).max(1);
        std::thread::scope(|s| -> Result<(), String> {
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                handles.push(s.spawn(|| -> Result<(), String> {
                    loop {
                        let i = next_idx.fetch_add(1, Ordering::Relaxed);
                        if i >= self.tablets.len() {
                            break;
                        }
                        let rep = self.tablets[i]
                            .head
                            .rotate_and_evict_before(cutoff_ts_ms)
                            .map_err(|e| format!("rotate_and_evict_before tablet {i}: {e}"))?;
                        evicted_total.fetch_add(rep.evicted_series, Ordering::Relaxed);
                        self.tablets[i]
                            .active_samples
                            .lock()
                            .evict_before(cutoff_ts_ms);
                    }
                    Ok(())
                }));
            }
            for h in handles {
                h.join()
                    .map_err(|_| "evict worker panicked".to_string())??;
            }
            Ok(())
        })?;
        Ok(evicted_total.load(Ordering::Relaxed))
    }

    fn checkpoint_and_reclaim_wal(&self) -> Result<usize, String> {
        let states = self
            .shared_wal
            .all_tablet_durable_states()
            .map_err(|e| format!("all_tablet_durable_states: {e}"))?;
        for (&tid, st) in &states {
            self.shared_wal
                .advance_tablet_checkpoint_cut(tid, st.durable_seq)
                .map_err(|e| format!("advance_tablet_checkpoint_cut {}: {e}", tid.0))?;
        }
        self.shared_wal
            .rotate_active_segment()
            .map_err(|e| format!("rotate_active_segment: {e}"))?;
        let reclaimed = self
            .shared_wal
            .reclaim_segments()
            .map_err(|e| format!("reclaim_segments: {e}"))?;
        Ok(reclaimed.len())
    }

    fn memory_breakdown(&self) -> EngineMemoryBreakdown {
        let mut head_bytes = 0usize;
        let mut postings_bytes = 0usize;
        let mut post_cache_bytes = 0usize;
        let mut symbol_table_bytes = 0usize;
        let mut sample_ring_bytes = 0usize;
        let mut active_series = 0usize;
        let mut cold_identities = 0u64;
        let mut sealed_segments = 0usize;

        for t in &self.tablets {
            head_bytes += t.head.resident_memory_bytes();
            postings_bytes += t.postings.resident_memory_bytes();
            post_cache_bytes += t.postings.cache().used_bytes();
            active_series += t.head.active_series_count();
            cold_identities += t.head.cold_indexed_series_count();
            sealed_segments += t.postings.sealed_segment_count();

            let g = t.active_samples.lock();
            let sym_b = g.symbols.resident_bytes();
            let tot_b = g.resident_bytes();
            symbol_table_bytes += sym_b;
            sample_ring_bytes += tot_b.saturating_sub(sym_b);
        }

        EngineMemoryBreakdown {
            active_series,
            cold_evicted_identities: cold_identities,
            sealed_postings_segments: sealed_segments,
            generational_head_bytes: head_bytes,
            chunked_postings_bytes: postings_bytes,
            postings_cache_used_bytes: post_cache_bytes,
            engine_index_resident_bytes: head_bytes + postings_bytes,
            tablet_symbol_tables_bytes: symbol_table_bytes,
            active_sample_rings_bytes: sample_ring_bytes,
            total_tracked_resident_bytes: head_bytes
                + postings_bytes
                + symbol_table_bytes
                + sample_ring_bytes,
        }
    }

    fn shutdown(self) -> Result<(), String> {
        self.shared_wal
            .close()
            .map_err(|e| format!("close SharedWal: {e}"))
    }
}

// ============================================================================
// Structured Receipt Types
// ============================================================================

#[derive(Clone, Debug, Serialize)]
struct IngestWaveStats {
    samples_ingested: u64,
    batches_submitted: u64,
    wal_fsync_groups: u64,
    wal_fsync_per_batch: f64,
    new_or_recovered_series: u64,
    elapsed_ms: f64,
    ingest_samples_per_sec: f64,
}

#[derive(Clone, Copy, Debug, Serialize)]
struct EngineMemoryBreakdown {
    active_series: usize,
    cold_evicted_identities: u64,
    sealed_postings_segments: usize,
    generational_head_bytes: usize,
    chunked_postings_bytes: usize,
    postings_cache_used_bytes: usize,
    engine_index_resident_bytes: usize,
    tablet_symbol_tables_bytes: usize,
    active_sample_rings_bytes: usize,
    total_tracked_resident_bytes: usize,
}

#[derive(Clone, Debug, Serialize)]
struct ScaleCurvePoint {
    target_active_series: usize,
    active_series: usize,
    ingest_samples_per_sec: f64,
    wal_fsync_per_batch: f64,
    wave_elapsed_ms: f64,
    engine_tracked_resident_bytes: usize,
    total_tracked_resident_bytes: usize,
    os_rss_bytes: u64,
    os_phys_footprint_bytes: u64,
    engine_bytes_per_active_series: f64,
    total_tracked_bytes_per_active_series: f64,
    rss_bytes_per_active_series: f64,
    phys_footprint_bytes_per_active_series: f64,
    note: String,
}

#[derive(Clone, Debug, Serialize)]
struct ChurnEpochPoint {
    epoch: usize,
    active_series: usize,
    cumulative_series: u64,
    cold_evicted_identities: u64,
    sealed_postings_segments: usize,
    ingest_samples_per_sec: f64,
    wal_fsync_per_batch: f64,
    evict_and_seal_elapsed_ms: f64,
    engine_resident_bytes: usize,
    total_tracked_resident_bytes: usize,
    os_rss_bytes: u64,
    os_phys_footprint_bytes: u64,
    engine_bytes_per_active_series: f64,
    rss_bytes_per_active_series: f64,
    phys_footprint_bytes_per_active_series: f64,
}

struct HistoricalSeries {
    gid: u64,
    original_id: Option<SeriesId>,
}

fn historical_series(total_retired: u64) -> Vec<HistoricalSeries> {
    let count = total_retired.min(1_000);
    (0..count)
        .map(|k| HistoricalSeries {
            gid: (u128::from(k) * u128::from(total_retired) / u128::from(count)) as u64,
            original_id: None,
        })
        .collect()
}

#[derive(Clone, Debug, Serialize)]
struct CrossWindowIdentity {
    gid: u64,
    // Decimal strings preserve all 64 bits for JSON consumers.
    original_id: String,
    returned_id: String,
    cold_recovered: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
struct ColdReturnProbeReport {
    identity_basis: &'static str,
    probed_historical_series: usize,
    cold_recovered: usize,
    recovered_exact_series_id: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    cross_window_sample: Option<CrossWindowIdentity>,
    p50_us: f64,
    p99_us: f64,
    max_us: f64,
}

impl ColdReturnProbeReport {
    fn observe(&mut self, original: SeriesId, actual: SeriesId, source: &ResolutionSource) {
        self.probed_historical_series += 1;
        if matches!(source, ResolutionSource::ColdRecovered { .. }) {
            self.cold_recovered += 1;
            self.recovered_exact_series_id += usize::from(actual.0 == original.0);
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct SealedPostingsQueryProbe {
    selector: String,
    matched_series: usize,
    cache_used_bytes: usize,
    latency_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
struct OracleVerificationReport {
    tablet_id: u64,
    verified_series: usize,
    verified_samples: usize,
    output_groups: usize,
    max_relative_error: f64,
    full_node_groups: usize,
    full_node_analytical_max_rel_error: f64,
}

#[derive(Clone, Debug, Serialize)]
struct QueryRoundMetrics {
    round: usize,
    iterations: usize,
    worker_threads: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    min_ms: f64,
    mean_ms: f64,
    wire_payload_bytes: usize,
    output_groups: usize,
    query_budget_peak_bytes: usize,
    tablet_symbol_tables_bytes: usize,
    peak_used_bytes_with_symbol_tables: usize,
    os_rss_before_bytes: u64,
    os_rss_after_bytes: u64,
    os_rss_delta_bytes: i64,
}

#[derive(Clone, Debug, Serialize)]
struct PartCQueryReport {
    query: String,
    eval_timestamp_ms: i64,
    active_series: usize,
    total_samples_scanned: usize,
    oracle_verification: OracleVerificationReport,
    rounds: Vec<QueryRoundMetrics>,
    median_p50_ms: f64,
    median_p95_ms: f64,
    median_p99_ms: f64,
    median_max_ms: f64,
    median_query_budget_peak_bytes: usize,
    median_peak_used_bytes_with_symbol_tables: usize,
    single_thread_reference: QueryRoundMetrics,
    post_churn_verification: Option<QueryRoundMetrics>,
}

#[derive(Clone, Debug, Serialize)]
struct ScaleProbeReceipt {
    probe: String,
    allocator: &'static str,
    os: String,
    arch: String,
    tablets: usize,
    worker_threads: usize,
    total_wall_seconds: f64,
    peak_os_rss_bytes: u64,
    peak_os_phys_footprint_bytes: u64,
    part_a_scaling_curve: Vec<ScaleCurvePoint>,
    part_b_churn_curve: Vec<ChurnEpochPoint>,
    part_b_engine_mem_spread_pct: f64,
    part_b_phys_footprint_spread_pct: f64,
    part_b_rss_spread_pct: f64,
    part_b_cold_return_probe: ColdReturnProbeReport,
    part_b_sealed_postings_probe: SealedPostingsQueryProbe,
    part_c_pushdown_benchmark: PartCQueryReport,
}

// ============================================================================
// PromQL Pushdown Execution & Statistical Helpers
// ============================================================================

fn quantile_sorted(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let pos = ((sorted.len() - 1) as f64 * q).ceil() as usize;
    sorted[pos.min(sorted.len() - 1)]
}

fn median_f64(mut vals: Vec<f64>) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    vals.sort_by(|a, b| a.total_cmp(b));
    vals[vals.len() / 2]
}

fn median_usize(mut vals: Vec<usize>) -> usize {
    if vals.is_empty() {
        return 0;
    }
    vals.sort_unstable();
    vals[vals.len() / 2]
}

type PushdownIterOutput = (Vec<(String, f64)>, usize, usize);

/// Executes one full distributed pushdown iteration across all tablets (`execute_tablet_partial` ->
/// `HWPB` `encode_bytes` -> coordinator `decode_bytes_bounded` -> `merge_tablet_partials`).
fn run_pushdown_once(
    node: &ScaleProbeNode,
    spec: &PushdownSpec,
    worker_threads: usize,
) -> Result<PushdownIterOutput, String> {
    let budget = QueryMemoryBudget::new(512 << 20);
    let num_tablets = node.tablets.len();
    let wire_slots: Vec<Mutex<Option<Vec<u8>>>> =
        (0..num_tablets).map(|_| Mutex::new(None)).collect();

    let next_idx = AtomicUsize::new(0);
    let workers = worker_threads.min(num_tablets).max(1);
    std::thread::scope(|s| -> Result<(), String> {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            handles.push(s.spawn(|| -> Result<(), String> {
                loop {
                    let tidx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if tidx >= num_tablets {
                        break;
                    }
                    let store = node.tablets[tidx].active_samples.lock();
                    let mut cursor = TabletRingCursor::new(&store);
                    let batch = execute_tablet_partial(spec, &store.symbols, &mut cursor, &budget)
                        .map_err(|e| format!("execute_tablet_partial {tidx}: {e}"))?;
                    let wire = batch.encode_bytes();
                    budget.release(batch.heap_bytes());
                    drop(batch);
                    *wire_slots[tidx].lock() = Some(wire);
                }
                Ok(())
            }));
        }
        for h in handles {
            h.join()
                .map_err(|_| "pushdown tablet worker panicked".to_string())??;
        }
        Ok(())
    })?;

    let mut total_wire_bytes = 0usize;
    let mut decoded_batches = Vec::with_capacity(num_tablets);
    for slot in &wire_slots {
        let wire = slot
            .lock()
            .take()
            .ok_or_else(|| "missing tablet wire payload".to_string())?;
        total_wire_bytes += wire.len();
        let decoded = TabletPartialBatch::decode_bytes_bounded(&wire, &budget)
            .map_err(|e| format!("decode_bytes_bounded: {e}"))?;
        decoded_batches.push(decoded);
    }

    let merged_val = merge_tablet_partials(spec, &decoded_batches, &budget)
        .map_err(|e| format!("merge_tablet_partials: {e}"))?;
    for b in &decoded_batches {
        budget.release(b.heap_bytes());
    }
    drop(decoded_batches);

    if budget.used_bytes() != 0 {
        return Err(format!(
            "QueryMemoryBudget leak detected after query completion: {} bytes",
            budget.used_bytes()
        ));
    }

    let vec = match merged_val {
        Value::Vector(v) => v,
        other => return Err(format!("expected Value::Vector, got {other:?}")),
    };
    let mut out_groups = Vec::with_capacity(vec.len());
    for sample in vec {
        let ns = sample.labels.get("namespace").cloned().unwrap_or_default();
        let SampleValue::Float(v) = sample.value else {
            return Err("expected float aggregate value".into());
        };
        out_groups.push((ns, v));
    }
    out_groups.sort_by(|a, b| a.0.cmp(&b.0));

    Ok((out_groups, total_wire_bytes, budget.peak_bytes()))
}

fn verify_pushdown_against_evaluator(
    node: &ScaleProbeNode,
    query_str: &str,
    expr: &parser::Expr,
    spec: &PushdownSpec,
    eval_ts_ms: i64,
    active_series_end: u64,
) -> Result<OracleVerificationReport, String> {
    // 1. Exact single-tablet verification (`Tablet 0`, ~62,500 series / ~375,000 samples) against
    //    `hourwing_promql::eval::Evaluator`!
    let (mem_src, verified_series, verified_samples, pushdown_t0) = {
        let store = node.tablets[0].active_samples.lock();
        let v_series = store.records.len();
        let v_samples: usize = store.records.iter().map(|r| r.sample_len as usize).sum();
        let mem_src = store.materialize_memory_source();

        let budget = QueryMemoryBudget::new(256 << 20);
        let mut cursor = TabletRingCursor::new(&store);
        let batch = execute_tablet_partial(spec, &store.symbols, &mut cursor, &budget)
            .map_err(|e| format!("oracle execute_tablet_partial: {e}"))?;
        let wire = batch.encode_bytes();
        budget.release(batch.heap_bytes());
        let decoded = TabletPartialBatch::decode_bytes_bounded(&wire, &budget)
            .map_err(|e| format!("oracle decode_bytes_bounded: {e}"))?;
        let val = merge_tablet_partials(spec, &[decoded], &budget)
            .map_err(|e| format!("oracle merge_tablet_partials: {e}"))?;
        (mem_src, v_series, v_samples, val)
    };

    let mut evaluator = Evaluator::new(&mem_src);
    evaluator.max_points = 10_000_000;
    evaluator.max_eval_steps = 20_000_000;
    let oracle_val = evaluator
        .instant(expr, eval_ts_ms)
        .map_err(|e| format!("Evaluator::instant({query_str}): {e}"))?;

    let to_map = |v: Value| -> Result<BTreeMap<String, f64>, String> {
        let Value::Vector(vec) = v else {
            return Err("expected Vector".into());
        };
        let mut m = BTreeMap::new();
        for s in vec {
            let ns = s.labels.get("namespace").cloned().unwrap_or_default();
            let SampleValue::Float(fv) = s.value else {
                return Err("expected Float".into());
            };
            m.insert(ns, fv);
        }
        Ok(m)
    };

    let got_map = to_map(pushdown_t0)?;
    let want_map = to_map(oracle_val)?;
    if got_map.keys().collect::<Vec<_>>() != want_map.keys().collect::<Vec<_>>() {
        return Err(format!(
            "pushdown group keys mismatch vs Evaluator on Tablet 0: {} vs {}",
            got_map.len(),
            want_map.len()
        ));
    }
    let mut max_rel_err = 0.0f64;
    for (k, &want) in &want_map {
        let got = got_map[k];
        let denom = want.abs().max(1e-12);
        let rel = (got - want).abs() / denom;
        if rel > 1e-12 {
            return Err(format!(
                "pushdown value mismatch on namespace `{k}`: got={got:.15e}, want={want:.15e}, rel={rel:.3e}"
            ));
        }
        max_rel_err = max_rel_err.max(rel);
    }

    // 2. Full-node 1,000,000-series analytical rate verification across all 64 namespaces:
    //    Each series has linear counter slope `rps(gid)` at `t = 60s, 120s, 180s, 240s, 300s, 360s`.
    //    In `(60_000, 360_000]`, samples `120s..360s` span `240s` with extrapolated factor `300/240`
    //    -> exact `rate` per series equals `rps(gid)`!
    let (full_groups, _, _) = run_pushdown_once(node, spec, 8)?;
    let mut analytical: BTreeMap<String, f64> = BTreeMap::new();
    for gid in 0..active_series_end {
        let ns = &node.catalog.namespaces[(gid as usize) & 63];
        let rps = 1.0 + ((gid % 97) as f64) * 0.25 + (((gid / 97) % 13) as f64) * 0.05;
        *analytical.entry(ns.clone()).or_insert(0.0) += rps;
    }
    if full_groups.len() != analytical.len() {
        return Err(format!(
            "full-node group count {} != analytical {}",
            full_groups.len(),
            analytical.len()
        ));
    }
    let mut full_max_rel = 0.0f64;
    for (ns, got_v) in &full_groups {
        let want_v = analytical[ns];
        let rel = (*got_v - want_v).abs() / want_v.abs().max(1e-12);
        if rel > 1e-11 {
            return Err(format!(
                "full-node analytical rate mismatch on `{ns}`: got={got_v:.15e}, want={want_v:.15e}, rel={rel:.3e}"
            ));
        }
        full_max_rel = full_max_rel.max(rel);
    }

    Ok(OracleVerificationReport {
        tablet_id: node.tablets[0].tablet_id.0,
        verified_series,
        verified_samples,
        output_groups: got_map.len(),
        max_relative_error: max_rel_err,
        full_node_groups: full_groups.len(),
        full_node_analytical_max_rel_error: full_max_rel,
    })
}

fn benchmark_pushdown_round(
    node: &ScaleProbeNode,
    spec: &PushdownSpec,
    round: usize,
    iterations: usize,
    worker_threads: usize,
    mem_mon: &mut ProcessMemoryMonitor,
) -> Result<QueryRoundMetrics, String> {
    let symbol_bytes = node.memory_breakdown().tablet_symbol_tables_bytes;
    let rss_before = mem_mon.sample().os_rss_bytes;

    let mut latencies_ms = Vec::with_capacity(iterations);
    let mut max_budget_peak = 0usize;
    let mut wire_bytes = 0usize;
    let mut out_groups_len = 0usize;

    for _ in 0..iterations {
        let t0 = Instant::now();
        let (groups, wb, peak_b) = run_pushdown_once(node, spec, worker_threads)?;
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        latencies_ms.push(elapsed_ms);
        max_budget_peak = max_budget_peak.max(peak_b);
        wire_bytes = wb;
        out_groups_len = groups.len();
    }

    let rss_after = mem_mon.sample().os_rss_bytes;
    latencies_ms.sort_by(|a, b| a.total_cmp(b));
    let mean_ms = latencies_ms.iter().sum::<f64>() / (latencies_ms.len().max(1) as f64);

    Ok(QueryRoundMetrics {
        round,
        iterations,
        worker_threads,
        p50_ms: quantile_sorted(&latencies_ms, 0.50),
        p95_ms: quantile_sorted(&latencies_ms, 0.95),
        p99_ms: quantile_sorted(&latencies_ms, 0.99),
        max_ms: latencies_ms.last().copied().unwrap_or(0.0),
        min_ms: latencies_ms.first().copied().unwrap_or(0.0),
        mean_ms,
        wire_payload_bytes: wire_bytes,
        output_groups: out_groups_len,
        query_budget_peak_bytes: max_budget_peak,
        tablet_symbol_tables_bytes: symbol_bytes,
        peak_used_bytes_with_symbol_tables: max_budget_peak + symbol_bytes,
        os_rss_before_bytes: rss_before,
        os_rss_after_bytes: rss_after,
        os_rss_delta_bytes: (rss_after as i64) - (rss_before as i64),
    })
}

fn make_scale_point(
    target_active: usize,
    wave: &IngestWaveStats,
    mem: EngineMemoryBreakdown,
    os_mem: OsMemorySample,
    note: &str,
) -> ScaleCurvePoint {
    let denom = (mem.active_series.max(1)) as f64;
    ScaleCurvePoint {
        target_active_series: target_active,
        active_series: mem.active_series,
        ingest_samples_per_sec: wave.ingest_samples_per_sec,
        wal_fsync_per_batch: wave.wal_fsync_per_batch,
        wave_elapsed_ms: wave.elapsed_ms,
        engine_tracked_resident_bytes: mem.engine_index_resident_bytes,
        total_tracked_resident_bytes: mem.total_tracked_resident_bytes,
        os_rss_bytes: os_mem.os_rss_bytes,
        os_phys_footprint_bytes: os_mem.os_phys_footprint_bytes,
        engine_bytes_per_active_series: (mem.engine_index_resident_bytes as f64) / denom,
        total_tracked_bytes_per_active_series: (mem.total_tracked_resident_bytes as f64) / denom,
        rss_bytes_per_active_series: (os_mem.os_rss_bytes as f64) / denom,
        phys_footprint_bytes_per_active_series: (os_mem.os_phys_footprint_bytes as f64) / denom,
        note: note.to_string(),
    }
}

fn build_scrape_timestamps(window_id: i64) -> [i64; SCRAPES_PER_WINDOW] {
    let base = window_id * WINDOW_SPAN_MS;
    [
        base + SCRAPE_INTERVAL_MS,
        base + 2 * SCRAPE_INTERVAL_MS,
        base + 3 * SCRAPE_INTERVAL_MS,
        base + 4 * SCRAPE_INTERVAL_MS,
        base + 5 * SCRAPE_INTERVAL_MS,
        base + 6 * SCRAPE_INTERVAL_MS,
    ]
}

fn main() {
    if let Err(err) = run_probe() {
        eprintln!("m1_p1_scale_probe failed: {err}");
        std::process::exit(1);
    }
}

fn run_probe() -> Result<(), String> {
    let cli = parse_cli()?;
    let global_start = Instant::now();
    let mut mem_mon = ProcessMemoryMonitor::new();
    let mut peak_rss_bytes = 0u64;
    let mut peak_phys_bytes = 0u64;

    let mut update_peaks = |s: OsMemorySample| {
        peak_rss_bytes = peak_rss_bytes.max(s.os_rss_bytes);
        peak_phys_bytes = peak_phys_bytes.max(s.os_phys_footprint_bytes);
    };

    println!(
        "=== Hourwing M1-P1 Scale Probe (tablets={}, workers={}, max_active={}, churn={}x{:.0}%) ===",
        cli.tablets,
        cli.worker_threads,
        cli.max_active_series,
        cli.churn_windows,
        cli.churn_rate * 100.0
    );

    let node = ScaleProbeNode::open(cli.tablets)?;
    let initial_os = mem_mon.sample();
    update_peaks(initial_os);

    // ------------------------------------------------------------------------
    // Part A (100k ..= max_active_series): Active Series Scaling Curve
    // ------------------------------------------------------------------------
    let primary_points: Vec<usize> = cli
        .scale_points
        .iter()
        .copied()
        .filter(|&p| p <= cli.max_active_series)
        .collect();
    let active_span = primary_points.last().copied().unwrap_or(0) as u64;
    let churn_step = ((active_span as f64) * cli.churn_rate).round() as u64;
    let total_retired = (cli.churn_windows as u64)
        .checked_mul(churn_step)
        .ok_or("retired gid range overflow")?;
    let mut historical = historical_series(total_retired);
    let mut scale_curve: Vec<ScaleCurvePoint> = Vec::new();
    let scrapes_w0 = build_scrape_timestamps(0);
    let mut prev_id = 0u64;

    println!("\n[Part A] Active Series Scaling Curve (6 scrapes/series via SharedWal<RealFs>):");
    for &target in &primary_points {
        let target_u64 = target as u64;
        if target_u64 <= prev_id {
            continue;
        }
        let partitioned = node.partition_series_by_tablet(prev_id, target_u64);
        let wave =
            node.ingest_partitioned_window(&partitioned, 0, &scrapes_w0, cli.worker_threads)?;
        let _ = node.checkpoint_and_reclaim_wal()?;
        let mem = node.memory_breakdown();
        let os_mem = mem_mon.sample();
        update_peaks(os_mem);

        let pt = make_scale_point(target, &wave, mem, os_mem, "incremental_active_window_0");
        println!(
            "  active={:>9} | {:>9.0} samples/s | fsync/batch={:.3} | engine={:>6.1} MiB ({:>5.1} B/ser) | phys={:>6.1} MiB ({:>5.1} B/ser) | rss={:>6.1} MiB ({:>5.1} B/ser)",
            pt.active_series,
            pt.ingest_samples_per_sec,
            pt.wal_fsync_per_batch,
            (pt.engine_tracked_resident_bytes as f64) / (1024.0 * 1024.0),
            pt.engine_bytes_per_active_series,
            (pt.os_phys_footprint_bytes as f64) / (1024.0 * 1024.0),
            pt.phys_footprint_bytes_per_active_series,
            (pt.os_rss_bytes as f64) / (1024.0 * 1024.0),
            pt.rss_bytes_per_active_series,
        );
        scale_curve.push(pt);
        node.capture_first_active_ids(
            &mut historical,
            prev_id..target_u64,
            &partitioned,
            scrapes_w0[0],
        )?;
        prev_id = target_u64;
    }

    // ------------------------------------------------------------------------
    // Part C: Streaming PromQL Pushdown on `max_active_series` (`[60s, 360s]`)
    // ------------------------------------------------------------------------
    let query_str = "sum by (namespace) (rate(http_requests_total[5m]))";
    let parsed_expr =
        parser::parse(query_str).map_err(|e| format!("parse PromQL `{query_str}`: {e}"))?;
    let eval_ts_ms = 6 * SCRAPE_INTERVAL_MS; // 360,000 ms
    let grid = QueryGrid::instant(eval_ts_ms, 300_000, 60_000);
    let plan = analyze_pushdown(&parsed_expr, grid, false)
        .map_err(|e| format!("analyze_pushdown: {e}"))?;
    let PushdownPlan::PartialAgg(spec) = plan else {
        return Err(format!("expected PushdownPlan::PartialAgg, got {plan:?}"));
    };

    println!("\n[Part C] Streaming PromQL Pushdown (`{query_str}` @ {prev_id} active series):");
    let oracle_report = verify_pushdown_against_evaluator(
        &node,
        query_str,
        &parsed_expr,
        &spec,
        eval_ts_ms,
        prev_id,
    )?;
    println!(
        "  Oracle verified: Tablet 0 ({} series, {} samples) max_rel_err={:.3e}; Full node ({} groups) max_rel_err={:.3e}",
        oracle_report.verified_series,
        oracle_report.verified_samples,
        oracle_report.max_relative_error,
        oracle_report.full_node_groups,
        oracle_report.full_node_analytical_max_rel_error
    );

    // Warmup 5 iterations
    for _ in 0..5 {
        let _ = run_pushdown_once(&node, &spec, cli.worker_threads)?;
    }

    let mut rounds = Vec::with_capacity(cli.query_rounds);
    for r in 1..=cli.query_rounds {
        let rm = benchmark_pushdown_round(
            &node,
            &spec,
            r,
            cli.query_iters_per_round,
            cli.worker_threads,
            &mut mem_mon,
        )?;
        update_peaks(OsMemorySample {
            os_rss_bytes: rm.os_rss_after_bytes,
            os_phys_footprint_bytes: 0,
        });
        println!(
            "  Round {r} ({} iters, {} threads): p50={:.2} ms | p95={:.2} ms | p99={:.2} ms | max={:.2} ms | wire={} B | query_peak={:.1} KiB | rss_delta={:+} B",
            rm.iterations,
            rm.worker_threads,
            rm.p50_ms,
            rm.p95_ms,
            rm.p99_ms,
            rm.max_ms,
            rm.wire_payload_bytes,
            (rm.query_budget_peak_bytes as f64) / 1024.0,
            rm.os_rss_delta_bytes
        );
        rounds.push(rm);
    }

    let single_thread_ref = benchmark_pushdown_round(&node, &spec, 0, 15, 1, &mut mem_mon)?;
    println!(
        "  Single-thread reference (15 iters, 1 thread): p50={:.2} ms | p99={:.2} ms | max={:.2} ms",
        single_thread_ref.p50_ms, single_thread_ref.p99_ms, single_thread_ref.max_ms
    );

    // ------------------------------------------------------------------------
    // Part B: 10%/hour Churn Convergence across `churn_windows` 1-Hour Epochs
    // ------------------------------------------------------------------------
    println!(
        "\n[Part B] {:.0}%/hour Pod Churn Convergence ({} epochs @ {} active series):",
        cli.churn_rate * 100.0,
        cli.churn_windows,
        prev_id
    );

    // Seal Hour 0 postings segment (`HWTPOST1`) to establish clean post-seal Epoch 0 baseline.
    let seal0_t0 = Instant::now();
    node.seal_postings_window(0, cli.worker_threads)?;
    let seal0_ms = seal0_t0.elapsed().as_secs_f64() * 1_000.0;
    let mem_e0 = node.memory_breakdown();
    let os_e0 = mem_mon.sample();
    update_peaks(os_e0);

    let mut churn_curve = Vec::with_capacity(cli.churn_windows + 1);
    let baseline_sps = scale_curve.last().map_or(0.0, |p| p.ingest_samples_per_sec);
    let baseline_fsync = scale_curve.last().map_or(0.0, |p| p.wal_fsync_per_batch);

    let e0_pt = ChurnEpochPoint {
        epoch: 0,
        active_series: mem_e0.active_series,
        cumulative_series: prev_id,
        cold_evicted_identities: mem_e0.cold_evicted_identities,
        sealed_postings_segments: mem_e0.sealed_postings_segments,
        ingest_samples_per_sec: baseline_sps,
        wal_fsync_per_batch: baseline_fsync,
        evict_and_seal_elapsed_ms: seal0_ms,
        engine_resident_bytes: mem_e0.engine_index_resident_bytes,
        total_tracked_resident_bytes: mem_e0.total_tracked_resident_bytes,
        os_rss_bytes: os_e0.os_rss_bytes,
        os_phys_footprint_bytes: os_e0.os_phys_footprint_bytes,
        engine_bytes_per_active_series: (mem_e0.engine_index_resident_bytes as f64)
            / (mem_e0.active_series.max(1) as f64),
        rss_bytes_per_active_series: (os_e0.os_rss_bytes as f64)
            / (mem_e0.active_series.max(1) as f64),
        phys_footprint_bytes_per_active_series: (os_e0.os_phys_footprint_bytes as f64)
            / (mem_e0.active_series.max(1) as f64),
    };
    println!(
        "  epoch=0 | active={:>9} | cum={:>9} | cold={:>7} | engine={:>6.1} MiB | phys={:>6.1} MiB | rss={:>6.1} MiB",
        e0_pt.active_series,
        e0_pt.cumulative_series,
        e0_pt.cold_evicted_identities,
        (e0_pt.engine_resident_bytes as f64) / (1024.0 * 1024.0),
        (e0_pt.os_phys_footprint_bytes as f64) / (1024.0 * 1024.0),
        (e0_pt.os_rss_bytes as f64) / (1024.0 * 1024.0),
    );
    churn_curve.push(e0_pt);

    for epoch in 1..=cli.churn_windows {
        let wid = epoch as i64;
        let active_start = (epoch as u64) * churn_step;
        let active_end = active_start
            .checked_add(active_span)
            .ok_or("active gid range overflow")?;
        let scrapes = build_scrape_timestamps(wid);
        let partitioned = node.partition_series_by_tablet(active_start, active_end);

        let wave =
            node.ingest_partitioned_window(&partitioned, wid, &scrapes, cli.worker_threads)?;

        let rot_t0 = Instant::now();
        node.seal_postings_window(wid, cli.worker_threads)?;
        let cutoff_ts_ms = wid * WINDOW_SPAN_MS;
        let _evicted = node.rotate_and_evict_before(cutoff_ts_ms, cli.worker_threads)?;
        let _ = node.checkpoint_and_reclaim_wal()?;
        let evict_seal_ms = rot_t0.elapsed().as_secs_f64() * 1_000.0;

        let mem = node.memory_breakdown();
        let os_mem = mem_mon.sample();
        update_peaks(os_mem);

        let pt = ChurnEpochPoint {
            epoch,
            active_series: mem.active_series,
            cumulative_series: active_end,
            cold_evicted_identities: mem.cold_evicted_identities,
            sealed_postings_segments: mem.sealed_postings_segments,
            ingest_samples_per_sec: wave.ingest_samples_per_sec,
            wal_fsync_per_batch: wave.wal_fsync_per_batch,
            evict_and_seal_elapsed_ms: evict_seal_ms,
            engine_resident_bytes: mem.engine_index_resident_bytes,
            total_tracked_resident_bytes: mem.total_tracked_resident_bytes,
            os_rss_bytes: os_mem.os_rss_bytes,
            os_phys_footprint_bytes: os_mem.os_phys_footprint_bytes,
            engine_bytes_per_active_series: (mem.engine_index_resident_bytes as f64)
                / (mem.active_series.max(1) as f64),
            rss_bytes_per_active_series: (os_mem.os_rss_bytes as f64)
                / (mem.active_series.max(1) as f64),
            phys_footprint_bytes_per_active_series: (os_mem.os_phys_footprint_bytes as f64)
                / (mem.active_series.max(1) as f64),
        };
        println!(
            "  epoch={epoch} | active={:>9} | cum={:>9} | cold={:>7} | {:>9.0} sps | evict+seal={:>5.0} ms | engine={:>6.1} MiB | phys={:>6.1} MiB | rss={:>6.1} MiB",
            pt.active_series,
            pt.cumulative_series,
            pt.cold_evicted_identities,
            pt.ingest_samples_per_sec,
            pt.evict_and_seal_elapsed_ms,
            (pt.engine_resident_bytes as f64) / (1024.0 * 1024.0),
            (pt.os_phys_footprint_bytes as f64) / (1024.0 * 1024.0),
            (pt.os_rss_bytes as f64) / (1024.0 * 1024.0),
        );
        churn_curve.push(pt);
        node.capture_first_active_ids(
            &mut historical,
            active_end - churn_step..active_end,
            &partitioned,
            scrapes[0],
        )?;
    }

    // Post-churn Part C verification at the final epoch's 5m window!
    let post_churn_verification = if cli.churn_windows > 0 {
        let final_eval_ts = (cli.churn_windows as i64) * WINDOW_SPAN_MS + 6 * SCRAPE_INTERVAL_MS;
        let final_grid = QueryGrid::instant(final_eval_ts, 300_000, 60_000);
        if let PushdownPlan::PartialAgg(final_spec) =
            analyze_pushdown(&parsed_expr, final_grid, false)
                .map_err(|e| format!("post-churn analyze_pushdown: {e}"))?
        {
            let pm = benchmark_pushdown_round(
                &node,
                &final_spec,
                99,
                cli.query_iters_per_round,
                cli.worker_threads,
                &mut mem_mon,
            )?;
            println!(
                "  Post-churn query check (epoch {}): p50={:.2} ms | p99={:.2} ms | groups={}",
                cli.churn_windows, pm.p50_ms, pm.p99_ms, pm.output_groups
            );
            Some(pm)
        } else {
            None
        }
    } else {
        None
    };

    // Selective sealed `HWTPOST1` postings time-range probe across all sealed windows!
    let sel_str = r#"http_requests_total{namespace="ns-07", service=~"svc-(01|02)"}"#;
    let sel_matchers =
        parse_selector(sel_str).map_err(|e| format!("parse_selector `{sel_str}`: {e}"))?;
    let p_t0 = Instant::now();
    let max_range_ts = (cli.churn_windows as i64 + 1) * WINDOW_SPAN_MS - 1;
    let mut matched_postings_series = 0usize;
    let mut total_cache_used = 0usize;
    for t in &node.tablets {
        let ids = t
            .postings
            .select_time_range(SCOPE_ID, 0, max_range_ts, &sel_matchers)
            .map_err(|e| format!("select_time_range: {e}"))?;
        matched_postings_series += ids.len();
        total_cache_used += t.postings.cache().used_bytes();
    }
    let sealed_postings_probe = SealedPostingsQueryProbe {
        selector: sel_str.to_string(),
        matched_series: matched_postings_series,
        cache_used_bytes: total_cache_used,
        latency_ms: p_t0.elapsed().as_secs_f64() * 1_000.0,
    };

    let mut cold_latencies_us = Vec::with_capacity(historical.len());
    let mut cold_return_probe = ColdReturnProbeReport {
        identity_basis: "first_active_full_series_id",
        ..Default::default()
    };
    let resurrect_ts = (cli.churn_windows as i64 + 2) * WINDOW_SPAN_MS;
    let mut pod_buf = [0u8; 12];
    for HistoricalSeries { gid, original_id } in historical {
        let original =
            original_id.ok_or_else(|| format!("missing first-active SeriesId for gid {gid}"))?;
        let (slot, tidx) = node.catalog.slot_and_tablet(gid);
        let labels = node.catalog.build_labels(gid, &mut pod_buf);
        let c_t0 = Instant::now();
        let res = node.tablets[tidx]
            .head
            .resolve_or_allocate(SCOPE_ID, Some(slot), &labels, resurrect_ts)
            .map_err(|e| format!("cold return resolve_or_allocate: {e}"))?;
        cold_latencies_us.push(c_t0.elapsed().as_secs_f64() * 1_000_000.0);
        cold_return_probe.observe(original, res.series_id, &res.source);
        if gid >= active_span && cold_return_probe.cross_window_sample.is_none() {
            cold_return_probe.cross_window_sample = Some(CrossWindowIdentity {
                gid,
                original_id: original.0.to_string(),
                returned_id: res.series_id.0.to_string(),
                cold_recovered: matches!(res.source, ResolutionSource::ColdRecovered { .. }),
            });
        }
    }
    cold_latencies_us.sort_by(|a, b| a.total_cmp(b));
    cold_return_probe.p50_us = quantile_sorted(&cold_latencies_us, 0.50);
    cold_return_probe.p99_us = quantile_sorted(&cold_latencies_us, 0.99);
    cold_return_probe.max_us = cold_latencies_us.last().copied().unwrap_or(0.0);
    println!(
        "  Cold identity return probe: {}/{} recovered exact SeriesId | p50={:.1} us | p99={:.1} us",
        cold_return_probe.recovered_exact_series_id,
        cold_return_probe.probed_historical_series,
        cold_return_probe.p50_us,
        cold_return_probe.p99_us
    );

    // Tear down the 1M node cleanly before running the optional 2,000,000-series high-water point!
    node.shutdown()?;

    // ------------------------------------------------------------------------
    // Optional Part A Extension: Clean `2,000,000` Active Series Scale Point
    // ------------------------------------------------------------------------
    let want_2m = cli.scale_points.contains(&2_000_000)
        || (cli.auto_2m && cli.max_active_series == 1_000_000);
    if want_2m && cli.max_active_series < 2_000_000 {
        let rss_at_max = scale_curve.last().map_or(0, |p| p.os_rss_bytes);
        let projected_2m = ((rss_at_max as f64)
            * (2_000_000.0 / (cli.max_active_series.max(1) as f64))
            * 1.15) as u64;
        if projected_2m < AUTO_2M_RSS_BUDGET_BYTES {
            println!(
                "\n[Part A Extension] Projected 2M RSS {:.1} MiB < 5120 MiB budget -> running 2,000,000 active series point:",
                (projected_2m as f64) / (1024.0 * 1024.0)
            );
            let node_2m = ScaleProbeNode::open(cli.tablets)?;
            let part_2m = node_2m.partition_series_by_tablet(0, 2_000_000);
            let wave_2m =
                node_2m.ingest_partitioned_window(&part_2m, 0, &scrapes_w0, cli.worker_threads)?;
            let _ = node_2m.checkpoint_and_reclaim_wal()?;
            let mem_2m = node_2m.memory_breakdown();
            let os_2m = mem_mon.sample();
            update_peaks(os_2m);

            let pt_2m = make_scale_point(
                2_000_000,
                &wave_2m,
                mem_2m,
                os_2m,
                "clean_2m_extension_active_window_0",
            );
            println!(
                "  active={:>9} | {:>9.0} samples/s | fsync/batch={:.3} | engine={:>6.1} MiB ({:>5.1} B/ser) | phys={:>6.1} MiB ({:>5.1} B/ser) | rss={:>6.1} MiB ({:>5.1} B/ser)",
                pt_2m.active_series,
                pt_2m.ingest_samples_per_sec,
                pt_2m.wal_fsync_per_batch,
                (pt_2m.engine_tracked_resident_bytes as f64) / (1024.0 * 1024.0),
                pt_2m.engine_bytes_per_active_series,
                (pt_2m.os_phys_footprint_bytes as f64) / (1024.0 * 1024.0),
                pt_2m.phys_footprint_bytes_per_active_series,
                (pt_2m.os_rss_bytes as f64) / (1024.0 * 1024.0),
                pt_2m.rss_bytes_per_active_series,
            );
            scale_curve.push(pt_2m);
            node_2m.shutdown()?;
        } else {
            println!(
                "\n[Part A Extension] Skipping 2,000,000 point: projected RSS {:.1} MiB >= 5120 MiB cap.",
                (projected_2m as f64) / (1024.0 * 1024.0)
            );
        }
    }

    // Compute Part B steady-state spreads across epochs `1..=churn_windows` (or `0..=churn_windows`):
    let steady_slice = if churn_curve.len() > 1 {
        &churn_curve[1..]
    } else {
        &churn_curve[..]
    };
    let spread_pct_usize = |vals: Vec<usize>| -> f64 {
        let min_v = vals.iter().copied().min().unwrap_or(1).max(1) as f64;
        let max_v = vals.iter().copied().max().unwrap_or(1) as f64;
        ((max_v - min_v) / min_v) * 100.0
    };
    let spread_pct_u64 = |vals: Vec<u64>| -> f64 {
        let min_v = vals.iter().copied().min().unwrap_or(1).max(1) as f64;
        let max_v = vals.iter().copied().max().unwrap_or(1) as f64;
        ((max_v - min_v) / min_v) * 100.0
    };

    let part_b_engine_mem_spread_pct = spread_pct_usize(
        steady_slice
            .iter()
            .map(|p| p.engine_resident_bytes)
            .collect(),
    );
    let part_b_phys_footprint_spread_pct = spread_pct_u64(
        steady_slice
            .iter()
            .map(|p| p.os_phys_footprint_bytes)
            .collect(),
    );
    let part_b_rss_spread_pct =
        spread_pct_u64(steady_slice.iter().map(|p| p.os_rss_bytes).collect());

    let median_p50_ms = median_f64(rounds.iter().map(|r| r.p50_ms).collect());
    let median_p95_ms = median_f64(rounds.iter().map(|r| r.p95_ms).collect());
    let median_p99_ms = median_f64(rounds.iter().map(|r| r.p99_ms).collect());
    let median_max_ms = median_f64(rounds.iter().map(|r| r.max_ms).collect());
    let median_query_budget_peak_bytes =
        median_usize(rounds.iter().map(|r| r.query_budget_peak_bytes).collect());
    let median_peak_used_bytes_with_symbol_tables = median_usize(
        rounds
            .iter()
            .map(|r| r.peak_used_bytes_with_symbol_tables)
            .collect(),
    );

    let total_wall_seconds = global_start.elapsed().as_secs_f64();
    let receipt = ScaleProbeReceipt {
        probe: "M1-P1 Local High-Cardinality & Churn Scale Probe".to_string(),
        allocator: hourwing_cluster::ALLOCATOR_NAME,
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        tablets: cli.tablets,
        worker_threads: cli.worker_threads,
        total_wall_seconds,
        peak_os_rss_bytes: peak_rss_bytes,
        peak_os_phys_footprint_bytes: peak_phys_bytes,
        part_a_scaling_curve: scale_curve,
        part_b_churn_curve: churn_curve,
        part_b_engine_mem_spread_pct,
        part_b_phys_footprint_spread_pct,
        part_b_rss_spread_pct,
        part_b_cold_return_probe: cold_return_probe,
        part_b_sealed_postings_probe: sealed_postings_probe,
        part_c_pushdown_benchmark: PartCQueryReport {
            query: query_str.to_string(),
            eval_timestamp_ms: eval_ts_ms,
            active_series: cli.max_active_series,
            total_samples_scanned: cli.max_active_series * SCRAPES_PER_WINDOW,
            oracle_verification: oracle_report,
            rounds,
            median_p50_ms,
            median_p95_ms,
            median_p99_ms,
            median_max_ms,
            median_query_budget_peak_bytes,
            median_peak_used_bytes_with_symbol_tables,
            single_thread_reference: single_thread_ref,
            post_churn_verification,
        },
    };

    if let Some(out_path) = &cli.json_out {
        if let Some(parent) = out_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create output dir {}: {e}", parent.display()))?;
        }
        let json = serde_json::to_string_pretty(&receipt)
            .map_err(|e| format!("serialize receipt JSON: {e}"))?;
        std::fs::write(out_path, json.as_bytes())
            .map_err(|e| format!("write {}: {e}", out_path.display()))?;
        println!("\nSaved JSON receipt to {}", out_path.display());
    }

    println!(
        "\n=== M1-P1 Summary: wall={:.2}s | peak_rss={:.1} MiB | peak_phys={:.1} MiB | pushdown({}) median p99={:.2} ms ===",
        receipt.total_wall_seconds,
        (receipt.peak_os_rss_bytes as f64) / (1024.0 * 1024.0),
        (receipt.peak_os_phys_footprint_bytes as f64) / (1024.0 * 1024.0),
        cli.max_active_series,
        receipt.part_c_pushdown_benchmark.median_p99_ms,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_sample_preserves_the_original_gids() {
        assert!(historical_series(0).is_empty());
        assert_eq!(
            historical_series(3)
                .iter()
                .map(|s| s.gid)
                .collect::<Vec<_>>(),
            [0, 1, 2]
        );
        let sampled = historical_series(6_000_000);
        assert_eq!(sampled.len(), 1_000);
        assert!(sampled
            .iter()
            .enumerate()
            .all(|(k, s)| s.gid == k as u64 * 6_000));
    }

    #[test]
    fn same_slot_different_local_id_is_not_an_exact_cold_return() -> Result<(), String> {
        let node = ScaleProbeNode::open(1)?;
        let mut seen = BTreeMap::new();
        let (a, b, slot) = (0..=u64::from(SLOTS_PER_GROUP))
            .find_map(|gid| {
                let (slot, _) = node.catalog.slot_and_tablet(gid);
                seen.insert(slot.0, gid).map(|a| (a, gid, slot))
            })
            .expect("one more gid than there are slots");
        let mut samples = [
            HistoricalSeries {
                gid: a,
                original_id: None,
            },
            HistoricalSeries {
                gid: b,
                original_id: None,
            },
        ];
        let wave0 = node.partition_series_by_tablet(0, b);
        let t0 = build_scrape_timestamps(0);
        node.ingest_partitioned_window(&wave0, 0, &t0, 1)?;
        node.capture_first_active_ids(&mut samples, 0..b, &wave0, t0[0])?;
        let original_a = samples[0].original_id.expect("A was written in window 0");
        assert!(samples[1].original_id.is_none());
        node.seal_postings_window(0, 1)?;

        let wave1 = node.partition_series_by_tablet(1, b + 1);
        let t1 = build_scrape_timestamps(1);
        node.ingest_partitioned_window(&wave1, 1, &t1, 1)?;
        node.seal_postings_window(1, 1)?;
        node.rotate_and_evict_before(WINDOW_SPAN_MS, 1)?;
        node.capture_first_active_ids(&mut samples, b..b + 1, &wave1, t1[0])?;
        let original_b = samples[1]
            .original_id
            .expect("B was first written in window 1");
        assert_eq!(original_a.slot(), original_b.slot());
        assert_ne!(original_a.0, original_b.0);

        let ts = 2 * WINDOW_SPAN_MS;
        node.rotate_and_evict_before(ts, 1)?;
        let mut pod = [0; 12];
        let labels = node.catalog.build_labels(b, &mut pod);
        let resolve_b = || {
            node.tablets[0]
                .head
                .resolve_or_allocate(SCOPE_ID, Some(slot), &labels, ts)
                .map_err(|e| e.to_string())
        };
        let cold = resolve_b()?;
        assert_eq!(cold.series_id.slot(), original_a.slot()); // the old predicate's slot check
        assert_eq!(cold.series_id.0, original_b.0);
        let mut report = ColdReturnProbeReport::default();
        report.observe(original_a, cold.series_id, &cold.source);
        assert_eq!(
            (report.cold_recovered, report.recovered_exact_series_id),
            (1, 0)
        );
        report.observe(original_b, cold.series_id, &cold.source);
        assert_eq!(
            (report.cold_recovered, report.recovered_exact_series_id),
            (2, 1)
        );

        let active = resolve_b()?;
        assert_eq!(active.series_id.0, original_b.0);
        report.observe(original_b, active.series_id, &active.source);
        assert_eq!(
            (report.cold_recovered, report.recovered_exact_series_id),
            (2, 1)
        );
        node.shutdown()
    }
}
