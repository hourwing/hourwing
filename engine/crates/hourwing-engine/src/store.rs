//! The store: write path, generations, checkpoints, merges, recovery and reads (DESIGN.md 4-8).
//!
//! ```text
//! <root>/MANIFEST             current manifest (atomic replace)
//! <root>/METRIC_METADATA      optional sender metadata catalog (atomic replace)
//! <root>/wal/<seq>.wal        WAL segments
//! <root>/data/part-<seq>.cdp  part files
//! <root>/data/cat-<seq>.cdc   catalog segments
//! <root>/data/receipts-*.seg  continuous replica receipt segments
//! ```
//!
//! Invariants (DESIGN.md 5.4): every WAL append and the publication of its effects (head,
//! pending catalog list, staging) happen under the shared side of `gate`; a seal takes it
//! exclusively, so a generation holds exactly the effects of frames `[cut[g-1], cut[g])`. A
//! checkpoint installs a prefix of generations for all days, plus a catalog segment with every
//! series those generations created, in one manifest whose `replay_from` is the last cut.

use crate::catalog::{self, CatalogWriter};
use crate::error::{Error, Result};
use crate::head::Head;
use crate::labels::{self, Label};
pub use crate::manifest::SuccessorBinding;
use crate::manifest::{CatalogEntry, Manifest, PartEntry, ReplicaReceiptCut, StreamEpoch};
use crate::metric_metadata::{self, Catalog, Updates};
use crate::part::{day_of, merge_into, FileSink, Part, PartBuilder, PartData};
use crate::query::{select, Matcher};
use crate::replica_batch::{ReplicaBatch, ReplicaIndex, ReplicaReceipt};
pub use crate::replica_batch::{ReplicaEnrollment, ReplicaRole};
use crate::replica_receipts;
use crate::typed::{put_float, put_histogram, read_sample, StoredValue};
use crate::wal::{
    Frame, Wal, WalConfig, BODY_HEADER_LEN, KIND_FENCE, KIND_REPLICA_SAMPLES,
    KIND_REPLICA_TYPED_SAMPLES, KIND_SAMPLES, KIND_SAMPLES_WITH_STARTS, KIND_SERIES_DEF,
    KIND_TYPED_SAMPLES,
};
use hourwing_encoding::varint::{put_uvarint, put_varint, uvarint_len, varint_len, Reader};
use hourwing_faultfs::protocol::{atomic_replace, ensure_dir_durable};
use hourwing_faultfs::{read_exact_at, File, Fs, Open};
use hourwing_remote::histogram::{encode_sample, Histogram, SampleValue};
use parking_lot::{Condvar, Mutex, RwLock};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

mod history;
mod inspection;
mod read_view;
pub use crate::successor_history::MissingHistoryPart;
pub use inspection::{HeadStatus, PersistedPart, PersistedPartView};
pub use read_view::ReadView;

#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub wal: WalConfig,
    /// Seal staging into a generation when it holds this many rows.
    pub seal_rows: usize,
    /// Seal at least this often when staging is not empty.
    pub seal_interval: Duration,
    /// Checkpoint when in-memory parts exceed this many bytes.
    pub checkpoint_bytes: usize,
    /// Checkpoint at least this often when there are sealed generations.
    pub checkpoint_interval: Duration,
    /// Merge a day when it has more than this many parts.
    pub max_parts_per_day: usize,
    pub staging_shards: usize,
    /// Run the background sealer/checkpointer (tests drive it manually when false).
    pub background: bool,
    /// zstd level for parts written by checkpoints and merges.
    pub zstd_level: i32,
}

impl Default for StoreConfig {
    fn default() -> Self {
        StoreConfig {
            wal: WalConfig::default(),
            seal_rows: 1 << 20,
            seal_interval: Duration::from_secs(1),
            checkpoint_bytes: 128 << 20,
            checkpoint_interval: Duration::from_secs(10),
            max_parts_per_day: 8,
            staging_shards: 16,
            background: true,
            zstd_level: 3,
        }
    }
}

/// A write request in flat form. Label names and values must be nonempty UTF-8.
#[derive(Default)]
pub struct Batch<'a> {
    pub labels: Vec<Label<'a>>,
    pub series: Vec<SeriesSpan>,
    pub samples: Vec<(i64, f64)>,
    histograms: Vec<(i64, Histogram)>,
    // A span without a nonzero start has an empty range here.
    start_timestamps: Vec<i64>,
}

#[derive(Clone, Copy, Debug)]
pub struct SeriesSpan {
    pub labels: (u32, u32),
    pub samples: (u32, u32),
    histograms: (u32, u32),
    starts: (u32, u32),
}

impl SeriesSpan {
    fn is_empty(self) -> bool {
        self.samples.0 == self.samples.1 && self.histograms.0 == self.histograms.1
    }
}

impl<'a> Batch<'a> {
    pub fn clear(&mut self) {
        self.labels.clear();
        self.series.clear();
        self.samples.clear();
        self.histograms.clear();
        self.start_timestamps.clear();
    }

    pub fn push_series(
        &mut self,
        labels: impl IntoIterator<Item = Label<'a>>,
        samples: impl IntoIterator<Item = (i64, f64)>,
    ) {
        let l0 = self.labels.len() as u32;
        self.labels.extend(labels);
        let s0 = self.samples.len() as u32;
        self.samples.extend(samples);
        let h = self.histograms.len() as u32;
        let st = self.start_timestamps.len() as u32;
        self.series.push(SeriesSpan {
            labels: (l0, self.labels.len() as u32),
            samples: (s0, self.samples.len() as u32),
            histograms: (h, h),
            starts: (st, st),
        });
    }

    /// For equal timestamps in this span the last histogram wins over every float.
    /// Across spans, the later span wins just as for float-only writes.
    pub fn push_mixed_series(
        &mut self,
        labels: impl IntoIterator<Item = Label<'a>>,
        floats: impl IntoIterator<Item = (i64, f64)>,
        histograms: impl IntoIterator<Item = (i64, Histogram)>,
    ) {
        self.push_series(labels, floats);
        self.histograms.extend(histograms);
        self.series.last_mut().unwrap().histograms.1 = self.histograms.len() as u32;
    }

    /// Append a series with one signed start timestamp per sample, first for
    /// the floats in iterator order, then for the histograms. Zero means
    /// unset. All-zero starts keep the same encoding as `push_mixed_series`.
    /// An error leaves all previously added series intact.
    pub fn push_mixed_series_with_starts(
        &mut self,
        labels: impl IntoIterator<Item = Label<'a>>,
        floats: impl IntoIterator<Item = (i64, f64)>,
        histograms: impl IntoIterator<Item = (i64, Histogram)>,
        starts: &[i64],
    ) -> Result<()> {
        let (l0, f0, h0) = (self.labels.len(), self.samples.len(), self.histograms.len());
        self.push_mixed_series(labels, floats, histograms);
        let (l1, f1, h1) = (self.labels.len(), self.samples.len(), self.histograms.len());
        let has_starts = starts.iter().any(|&start| start != 0);
        let start_count = if has_starts { starts.len() } else { 0 };
        let last_start = self.start_timestamps.len().saturating_add(start_count);
        let error = if (f1 - f0) + (h1 - h0) != starts.len() {
            Some("start timestamp count must match samples and histograms")
        } else if [l1, f1, h1, last_start]
            .into_iter()
            .any(|end| u32::try_from(end).is_err())
        {
            Some("batch exceeds series span index limit")
        } else {
            None
        };
        if let Some(error) = error {
            self.series.pop();
            self.labels.truncate(l0);
            self.samples.truncate(f0);
            self.histograms.truncate(h0);
            return Err(Error::invalid(error));
        }
        if has_starts {
            self.start_timestamps.extend_from_slice(starts);
            self.series.last_mut().unwrap().starts.1 = last_start as u32;
        }
        Ok(())
    }

    pub fn n_samples(&self) -> usize {
        self.samples.len() + self.histograms.len()
    }

    pub fn has_histograms(&self) -> bool {
        !self.histograms.is_empty()
    }

    fn validate_typed_spans(&self) -> Result<()> {
        let mut previous = (0, 0, 0, 0);
        for s in &self.series {
            let (l, f, h, t) = (s.labels, s.samples, s.histograms, s.starts);
            if (l.0, f.0, h.0, t.0) != previous || l.0 > l.1 || f.0 > f.1 || h.0 > h.1 || t.0 > t.1
            {
                return Err(Error::invalid("invalid mixed batch spans"));
            }
            if t.1 != t.0 && u64::from(t.1 - t.0) != u64::from(f.1 - f.0) + u64::from(h.1 - h.0) {
                return Err(Error::invalid(
                    "start timestamp count must match samples and histograms",
                ));
            }
            previous = (l.1, f.1, h.1, t.1);
        }
        if (
            previous.0 as usize,
            previous.1 as usize,
            previous.2 as usize,
            previous.3 as usize,
        ) != (
            self.labels.len(),
            self.samples.len(),
            self.histograms.len(),
            self.start_timestamps.len(),
        ) {
            return Err(Error::invalid("incomplete mixed batch spans"));
        }
        Ok(())
    }
}

/// One staged sample; `lsn` orders conflicting writes inside a generation.
#[derive(Clone, Copy, Debug)]
struct Row<V = f64> {
    sid: u64,
    ts: i64,
    value: V,
    lsn: u64,
}

// Float staging retains its original, untagged row layout. Both vectors are
// published in the same shard lock and captured at the same WAL cut.
#[derive(Default)]
struct Staging {
    floats: Vec<Row>,
    typed: Vec<Row<StoredValue>>,
}

impl Staging {
    fn len(&self) -> usize {
        self.floats.len() + self.typed.len()
    }

    fn bounds(&self) -> impl Iterator<Item = (u64, i64)> + '_ {
        self.floats
            .iter()
            .map(|r| (r.sid, r.ts))
            .chain(self.typed.iter().map(|r| (r.sid, r.ts)))
    }

    fn push(&mut self, sid: u64, ts: i64, value: StoredValue, lsn: u64) {
        match value {
            StoredValue {
                value: SampleValue::Float(value),
                start_timestamp: 0,
            } => self.floats.push(Row {
                sid,
                ts,
                value,
                lsn,
            }),
            value => self.typed.push(Row {
                sid,
                ts,
                value,
                lsn,
            }),
        }
    }
}

#[derive(Default)]
struct StagingShard {
    current: Staging,
    frozen: Vec<Arc<Staging>>,
}

impl StagingShard {
    // A read cut moves the writable buffers into a shared immutable block.
    // The next write appends to fresh buffers without copying the pinned rows.
    fn freeze(&mut self) {
        if self.current.len() != 0 {
            self.frozen
                .push(Arc::new(std::mem::take(&mut self.current)));
        }
    }
}

struct MemGen<Fl: File> {
    gen: u64,
    /// Write authority at the same cut as this generation.
    stream_epoch: Option<StreamEpoch>,
    /// Receipts from exactly the same interval as the rows.
    replica_receipts: Vec<ReplicaReceipt>,
    /// Exclusive WAL cut of this generation.
    cut: u64,
    next_local: u64,
    parts: Vec<(i32, Arc<Part<Fl>>)>,
    /// Dictionary that assigned the local offsets in `new_series`.
    head: Arc<Head>,
    new_series: Vec<u32>,
    bytes: usize,
}

type DiskParts<Fl> = BTreeMap<i32, Vec<Arc<Part<Fl>>>>;

struct State<Fl: File> {
    manifest: Manifest,
    next_gen: u64,
    /// Rows swapped out of staging by a seal in progress (visible to readers).
    sealing: Option<Arc<[Arc<Staging>]>>,
    gens: Vec<Arc<MemGen<Fl>>>,
    /// Manifest-published parts per day, in generation order. Views pin this map.
    disk: Arc<DiskParts<Fl>>,
    missing_history: Arc<[MissingHistoryPart]>,
    mem_bytes: usize,
    last_seal: Instant,
    last_ckpt: Instant,
}

// The shared ingest guard pins both the dictionary and its pending definitions until
// the write has published its WAL frames and rows. The exclusive guard takes the cut.
struct WriteHead {
    replica: Mutex<ReplicaIndex>,
    stream_epoch: Option<StreamEpoch>,
    head: Arc<Head>,
    // Immutable for the lifetime of this head. When a replacement head omits durable
    // identities, this prefix must cover them all; uncheckpointed identities cannot be evicted.
    cold_catalogs: Option<Arc<[CatalogEntry]>>,
    pending_new: Mutex<Vec<u32>>,
}

impl WriteHead {
    fn check_writer(&self, writer: Option<(u32, u64)>) -> Result<()> {
        match (self.stream_epoch, writer) {
            (None, None) => Ok(()),
            (Some(s), Some((id, epoch)))
                if s.stream == id && s.installed == epoch && epoch >= s.minimum =>
            {
                Ok(())
            }
            _ => Err(Error::invalid("write outside the active stream epoch")),
        }
    }
}

struct Inner<F: Fs + Clone + 'static> {
    fs: F,
    root: PathBuf,
    data: PathBuf,
    cfg: StoreConfig,
    wal: Wal<F>,
    gate: RwLock<WriteHead>,
    staging: Vec<Mutex<StagingShard>>,
    staged: AtomicUsize,
    staged_mixed_bytes: AtomicUsize,
    seal_lock: Mutex<()>,
    ckpt_lock: Mutex<()>,
    state: Mutex<State<F::File>>,
    metric_metadata: Mutex<Arc<Catalog>>,
    history: Option<history::InheritedHistory>,
    failed: Mutex<Option<Arc<str>>>,
    stop: AtomicBool,
    wake: (Mutex<()>, Condvar),
    pressure: (Mutex<()>, Condvar),
    // Rust drops fields in declaration order. Keep the directory locked until
    // the WAL has joined its committer and all store state is destroyed.
    _lock: hourwing_faultfs::LockGuard,
}

/// A local offset cannot be detached from the dictionary that interprets it.
#[derive(Clone, Copy)]
pub struct SeriesRef<'a> {
    head: &'a Head,
    local: u32,
}

impl<'a> SeriesRef<'a> {
    pub fn id(self) -> u64 {
        self.head.record(self.local).series_id
    }
    pub fn labels(self, out: &mut Vec<Label<'a>>) {
        self.head.labels(self.local, out);
    }
}

/// Frozen membership with an owned dictionary lease; it may outlive the Store.
pub struct MetadataSelection {
    head: Arc<Head>,
    refs: roaring::RoaringBitmap,
    cold: Option<(Arc<Head>, roaring::RoaringBitmap)>,
}

impl MetadataSelection {
    fn select(head: Arc<Head>, selectors: &[Vec<Matcher>]) -> Result<Self> {
        let refs = Self::matching_refs(&head, selectors)?;
        Ok(Self {
            head,
            refs,
            cold: None,
        })
    }

    fn matching_refs(head: &Head, selectors: &[Vec<Matcher>]) -> Result<roaring::RoaringBitmap> {
        let mut refs = if selectors.is_empty() {
            head.all()
        } else {
            roaring::RoaringBitmap::new()
        };
        for matcher in selectors {
            refs |= select(head, matcher)?;
        }
        Ok(refs)
    }

    pub fn iter(&self) -> impl Iterator<Item = SeriesRef<'_>> {
        let resident = self.refs.iter().map(|local| SeriesRef {
            head: &self.head,
            local,
        });
        let cold = self
            .cold
            .iter()
            .flat_map(|(head, refs)| refs.iter().map(move |local| SeriesRef { head, local }));
        resident.chain(cold)
    }

    pub fn names(&self) -> Vec<Vec<u8>> {
        self.distinct_labels(None)
    }
    pub fn values(&self, name: &[u8]) -> Vec<Vec<u8>> {
        self.distinct_labels(Some(name))
    }

    fn distinct_labels(&self, name: Option<&[u8]>) -> Vec<Vec<u8>> {
        let mut values = std::collections::BTreeSet::new();
        let mut labels = Vec::new();
        for series in self.iter() {
            labels.clear();
            series.labels(&mut labels);
            for &(key, value) in &labels {
                match name {
                    None => {
                        values.insert(key);
                    }
                    Some(wanted) if wanted == key => {
                        values.insert(value);
                    }
                    _ => (),
                }
            }
        }
        values.into_iter().map(<[u8]>::to_vec).collect()
    }
}

/// Shared discovery limits. Each view charges its matching candidates and the
/// rows visited to establish their presence.
pub struct DiscoveryBudget {
    candidates: u64,
    scan_rows: usize,
}

impl DiscoveryBudget {
    pub fn new(max_candidates: u64, max_scan_rows: usize) -> Self {
        Self {
            candidates: max_candidates,
            scan_rows: max_scan_rows,
        }
    }

    fn charge_candidates(&mut self, n: u64) -> Result<()> {
        self.candidates = self
            .candidates
            .checked_sub(n)
            .ok_or(Error::ReadLimit("too many discovery candidates"))?;
        Ok(())
    }

    fn charge_rows(&mut self, n: usize) -> Result<()> {
        self.scan_rows = self
            .scan_rows
            .checked_sub(n)
            .ok_or(Error::ReadLimit("too many rows visited by discovery"))?;
        Ok(())
    }
}

/// A shared budget for the series and raw matching rows read by a group of queries.
/// Multiple stored versions of a sample each count towards the row budget.
pub struct ExportBudget {
    series: u64,
    rows: usize,
}

impl ExportBudget {
    pub fn new(series: u64, rows: usize) -> Self {
        Self { series, rows }
    }

    fn charge_series(&mut self, n: u64) -> Result<()> {
        self.series = self
            .series
            .checked_sub(n)
            .ok_or(Error::ReadLimit("too many selected series"))?;
        Ok(())
    }

    fn charge_rows(&mut self, n: usize) -> Result<()> {
        if n > self.rows {
            self.rows = 0;
            return Err(Error::ReadLimit(
                "too many sample rows in the selected range",
            ));
        }
        self.rows -= n;
        Ok(())
    }
}

pub struct Store<F: Fs + Clone + 'static> {
    replica_enrollment: Option<ReplicaEnrollment>,
    // One permit for every writer borrowing this directory's exclusive Store lock.
    // A permit is held across both WAL receipts, including a detached blocking exchange.
    supervised_flight: Option<Arc<tokio::sync::Semaphore>>,
    inner: Arc<Inner<F>>,
    bg: Mutex<Option<JoinHandle<()>>>,
}

/// Statistics for `/metrics` and tests.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub series: usize,
    pub next_lsn: u64,
    pub durable_lsn: u64,
    pub wal_groups: u64,
    pub wal_segments: usize,
    pub staged_rows: usize,
    pub mem_generations: usize,
    pub mem_bytes: usize,
    pub disk_parts: usize,
    pub disk_bytes: u64,
    pub disk_samples: u64,
    pub disk_histograms: u64,
    pub catalogs: usize,
    pub checkpoints: u64,
    pub replay_from: u64,
    pub head_bytes: usize,
    pub failed: Option<String>,
}

/// Samples per WAL frame: 28 bytes worst case per sample keeps a frame under 16 MiB.
pub const MAX_SAMPLES_PER_FRAME: usize = 400_000;

fn part_name(seq: u64) -> String {
    format!("part-{seq:016x}.cdp")
}

fn cat_name(seq: u64) -> String {
    format!("cat-{seq:016x}.cdc")
}

enum DataFile {
    Part(u64),
    Catalog(u64),
}

fn parse_data_name(name: &str) -> Option<DataFile> {
    let hex = |s: &str| {
        (s.len() == 16
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        .then(|| u64::from_str_radix(s, 16).ok())
        .flatten()
    };
    if let Some(h) = name
        .strip_prefix("part-")
        .and_then(|s| s.strip_suffix(".cdp"))
    {
        return hex(h).map(DataFile::Part);
    }
    if let Some(h) = name
        .strip_prefix("cat-")
        .and_then(|s| s.strip_suffix(".cdc"))
    {
        return hex(h).map(DataFile::Catalog);
    }
    None
}

fn encode_series_def(id: u64, labels: &[Label<'_>], out: &mut Vec<u8>) {
    put_uvarint(out, id);
    labels::encode_borrowed(labels, out);
}

/// Encodes rows sorted by (sid, ts).
fn encode_samples(rows: &[(u64, i64, f64)], out: &mut Vec<u8>) {
    put_uvarint(out, rows.len() as u64);
    let (mut ps, mut pt) = (0u64, 0i64);
    for &(sid, ts, v) in rows {
        put_varint(out, sid.wrapping_sub(ps) as i64);
        put_varint(out, ts.wrapping_sub(pt));
        out.extend_from_slice(&v.to_le_bytes());
        ps = sid;
        pt = ts;
    }
}

fn decode_samples(payload: &[u8], mut f: impl FnMut(u64, i64, f64) -> Result<()>) -> Result<()> {
    let mut r = Reader::new(payload);
    let n = r.uvarint()?;
    if n > payload.len() as u64 {
        return Err(Error::corrupt("samples frame count"));
    }
    let (mut ps, mut pt) = (0u64, 0i64);
    for _ in 0..n {
        ps = ps.wrapping_add(r.varint()? as u64);
        pt = pt.wrapping_add(r.varint()?);
        let v = f64::from_le_bytes(r.bytes(8)?.try_into().unwrap());
        f(ps, pt, v)?;
    }
    if !r.is_empty() {
        return Err(Error::corrupt("trailing bytes in samples frame"));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum MixedValue {
    Float(f64),
    Histogram(usize),
}

/// Validate and bound the entire mixed write before publishing any series definitions.
fn prepare_typed_write(
    batch: &Batch<'_>,
    prefix_len: usize,
    max_body: usize,
) -> Result<Vec<Vec<u8>>> {
    const ROW_PREFIX: usize = 8 + 1; // fixed-width series ID and sample tag
                                     // Size the received rows before deduplication, while no series IDs or WAL
                                     // definitions have been allocated yet.
    let mut size = BODY_HEADER_LEN + prefix_len + uvarint_len(batch.n_samples() as u64);
    for &(timestamp, _) in &batch.samples {
        size += ROW_PREFIX + varint_len(timestamp) + 8;
    }
    size += batch
        .start_timestamps
        .iter()
        .copied()
        .filter(|&start| start != 0)
        .map(varint_len)
        .sum::<usize>();
    let oversized = || Error::invalid("mixed batch exceeds configured single WAL frame bound");
    if size > max_body {
        return Err(oversized());
    }
    let mut encoded = Vec::with_capacity(batch.histograms.len());
    for (timestamp, histogram) in &batch.histograms {
        histogram
            .validate()
            .map_err(|e| Error::invalid(format!("invalid native histogram: {e:?}")))?;
        let mut payload = Vec::new();
        encode_sample(*timestamp, histogram, &mut payload);
        size += ROW_PREFIX + uvarint_len(payload.len() as u64) + payload.len();
        if size > max_body {
            return Err(oversized());
        }
        encoded.push(payload);
    }
    let mut def = Vec::new();
    for span in batch.series.iter().filter(|span| !span.is_empty()) {
        def.clear();
        encode_series_def(
            u64::MAX,
            &batch.labels[span.labels.0 as usize..span.labels.1 as usize],
            &mut def,
        );
        if BODY_HEADER_LEN + def.len() > max_body {
            return Err(Error::invalid(
                "mixed batch series definition exceeds WAL frame bound",
            ));
        }
    }
    Ok(encoded)
}

fn decode_typed_samples(
    payload: &[u8],
    allow_starts: bool,
    mut f: impl FnMut(u64, i64, StoredValue) -> Result<()>,
) -> Result<()> {
    let mut r = Reader::new(payload);
    let n = r.uvarint()?;
    if n == 0 || n > MAX_SAMPLES_PER_FRAME as u64 || n > payload.len() as u64 {
        return Err(Error::corrupt("invalid typed WAL row count"));
    }
    let mut previous = None;
    for _ in 0..n {
        let sid = u64::from_le_bytes(r.bytes(8)?.try_into().unwrap());
        let (ts, value) = read_sample(&mut r, allow_starts)?;
        if previous.is_some_and(|key| key >= (sid, ts)) {
            return Err(Error::corrupt("unordered typed WAL rows"));
        }
        f(sid, ts, value)?;
        previous = Some((sid, ts));
    }
    if !r.is_empty() {
        return Err(Error::corrupt("trailing bytes in typed WAL frame"));
    }
    Ok(())
}

/// Test hook: called after a request's sample frames are appended to the WAL and before its rows
/// are published to staging (the gate is held shared).
#[cfg(test)]
pub(crate) static AFTER_APPEND_HOOK: parking_lot::Mutex<Option<Arc<dyn Fn() + Send + Sync>>> =
    parking_lot::Mutex::new(None);

#[inline]
fn after_append() {
    #[cfg(test)]
    {
        let hook = AFTER_APPEND_HOOK.lock().clone();
        if let Some(h) = hook {
            h();
        }
    }
}

thread_local! {
    static SHARD_HINT: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

fn shard_hint(n: usize) -> usize {
    SHARD_HINT.with(|c| {
        if c.get() == usize::MAX {
            c.set(NEXT_SHARD.fetch_add(1, Ordering::Relaxed));
        }
        c.get() % n
    })
}

#[derive(Clone, Copy)]
enum OpenTarget {
    Local,
    Stream(StreamEpoch),
    CreateReplica(ReplicaEnrollment, bool),
    OpenReplica(ReplicaEnrollment, bool),
    Successor(ReplicaEnrollment, SuccessorBinding, SuccessorOpen),
}

#[derive(Clone, Copy)]
enum SuccessorOpen {
    Complete,
    ProgressivePrimary,
    DeferredSecondary,
}

impl<F: Fs + Clone + 'static> Store<F> {
    /// Opens (or creates) a store at `root` and recovers it (DESIGN.md 8).
    pub fn open(fs: F, root: &Path, cfg: StoreConfig) -> Result<Self> {
        Self::open_scoped(fs, root, cfg, OpenTarget::Local)
    }

    /// Open a dedicated single-stream store with an immutable bootstrap installation.
    /// No server route selects this entry point. Reopen requires the original installation.
    pub fn open_stream(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        stream: u32,
        installed: u64,
    ) -> Result<Self> {
        if installed == 0 {
            return Err(Error::invalid("installed epoch must be positive"));
        }
        Self::open_scoped(
            fs,
            root,
            cfg,
            OpenTarget::Stream(StreamEpoch {
                stream,
                installed,
                minimum: installed,
            }),
        )
    }

    /// Provision a fresh directory from the supervisor's preregistered pair and disk IDs.
    /// Existing or interrupted installations require separate inspection, never replacement.
    pub fn create_replica(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        contract: ReplicaEnrollment,
    ) -> Result<Self> {
        Self::open_scoped(fs, root, cfg, OpenTarget::CreateReplica(contract, false))
    }

    /// Reopen a provisioned disk. This path cannot provision a missing disk or upgrade a legacy manifest.
    pub fn open_replica(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        contract: ReplicaEnrollment,
    ) -> Result<Self> {
        Self::open_scoped(fs, root, cfg, OpenTarget::OpenReplica(contract, false))
    }

    /// Provision a fresh enrolled replica with continuous, segmented receipts.
    pub fn create_continuous_replica(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        contract: ReplicaEnrollment,
    ) -> Result<Self> {
        Self::open_scoped(fs, root, cfg, OpenTarget::CreateReplica(contract, true))
    }

    /// Reopen a continuous replica, or migrate a matching standalone enrolled disk.
    /// A successful migration commits the new format before accepting any writes.
    pub fn open_continuous_replica(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        contract: ReplicaEnrollment,
    ) -> Result<Self> {
        Self::open_scoped(fs, root, cfg, OpenTarget::OpenReplica(contract, true))
    }

    /// Requires an existing, explicitly installed successor generation and the supervisor's commit.
    pub fn open_successor(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        contract: ReplicaEnrollment,
        binding: SuccessorBinding,
    ) -> Result<Self> {
        if !binding.valid() {
            return Err(Error::invalid("missing successor commitment"));
        }
        Self::open_scoped(
            fs,
            root,
            cfg,
            OpenTarget::Successor(contract, binding, SuccessorOpen::Complete),
        )
    }

    /// Open a complete progressive primary with the expected signed history inventory.
    pub fn open_successor_progressive(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        contract: ReplicaEnrollment,
        binding: SuccessorBinding,
    ) -> Result<Self> {
        if !binding.valid() || contract.role != ReplicaRole::Primary {
            return Err(Error::invalid("expected a committed progressive primary"));
        }
        Self::open_scoped(
            fs,
            root,
            cfg,
            OpenTarget::Successor(contract, binding, SuccessorOpen::ProgressivePrimary),
        )
    }

    /// Open an explicitly authorized deferred secondary. Its read views expose their history gaps.
    pub fn open_successor_deferred(
        fs: F,
        root: &Path,
        cfg: StoreConfig,
        contract: ReplicaEnrollment,
        binding: SuccessorBinding,
    ) -> Result<Self> {
        if !binding.valid() || contract.role != ReplicaRole::Secondary {
            return Err(Error::invalid("expected a committed deferred secondary"));
        }
        Self::open_scoped(
            fs,
            root,
            cfg,
            OpenTarget::Successor(contract, binding, SuccessorOpen::DeferredSecondary),
        )
    }

    fn open_scoped(fs: F, root: &Path, cfg: StoreConfig, target: OpenTarget) -> Result<Self> {
        if cfg.seal_rows == 0
            || cfg.checkpoint_bytes == 0
            || cfg.staging_shards == 0
            || cfg.max_parts_per_day == 0
        {
            return Err(Error::invalid(format!("invalid store config {cfg:?}")));
        }
        let continuous = matches!(
            target,
            OpenTarget::CreateReplica(_, true) | OpenTarget::OpenReplica(_, true)
        );
        let (requested, replica_enrollment) = match target {
            OpenTarget::Local => (None, None),
            OpenTarget::Stream(scope) => (Some(scope), None),
            OpenTarget::CreateReplica(c, _)
            | OpenTarget::OpenReplica(c, _)
            | OpenTarget::Successor(c, _, _) => {
                if !c.valid() {
                    return Err(Error::invalid(
                        "invalid preregistered replica members or epoch",
                    ));
                }
                (
                    Some(StreamEpoch {
                        stream: c.stream,
                        installed: c.epoch,
                        minimum: c.epoch,
                    }),
                    Some(c),
                )
            }
        };
        let io = |what: String| move |e| Error::io(what, e);
        if !matches!(
            target,
            OpenTarget::OpenReplica(..) | OpenTarget::Successor(..)
        ) {
            ensure_dir_durable(&fs, root).map_err(io(format!("create {}", root.display())))?;
        }
        // Exclusive for the whole session, before any inventory or cleanup.
        let lock = fs.lock_exclusive(&root.join("LOCK")).map_err(io(format!(
            "lock {} (is another hourwing running on it?)",
            root.display()
        )))?;
        let data = root.join("data");
        let manifest_path = root.join("MANIFEST");
        let tmp_path = root.join("MANIFEST.tmp");

        // Complete inventory of the root before any decision.
        let mut have_manifest = false;
        let mut have_tmp = false;
        let mut have_wal = false;
        let mut have_data = false;
        let mut have_metadata = false;
        let mut have_metadata_tmp = false;
        let mut have_history = false;
        for e in fs
            .read_dir(root)
            .map_err(io(format!("list {}", root.display())))?
        {
            match e.path.file_name().and_then(|n| n.to_str()) {
                Some("MANIFEST") => have_manifest = true,
                Some("MANIFEST.tmp") => have_tmp = true,
                Some("wal") => have_wal = true,
                Some("data") => have_data = true,
                Some(metric_metadata::FILE_NAME) => have_metadata = true,
                Some(metric_metadata::TEMP_NAME) => have_metadata_tmp = true,
                Some(crate::successor_history::FILE_NAME) => have_history = true,
                Some("LOCK") => {}
                _ => {
                    return Err(Error::corrupt(format!(
                        "unrecognised entry in store root: {}",
                        e.path.display()
                    )))
                }
            }
        }
        if !have_manifest && (have_metadata || have_metadata_tmp) {
            return Err(Error::corrupt("METRIC_METADATA present without a MANIFEST"));
        }
        if !have_manifest && have_history {
            return Err(Error::corrupt(
                "SUCCESSOR_HISTORY present without a MANIFEST",
            ));
        }
        match target {
            OpenTarget::CreateReplica(..) if have_manifest || have_tmp || have_data || have_wal => {
                return Err(Error::invalid(
                    "replica creation requires a fresh directory",
                ));
            }
            OpenTarget::OpenReplica(..) | OpenTarget::Successor(..) if !have_manifest => {
                return Err(Error::invalid(
                    "replica reopen requires an enrolled manifest",
                ));
            }
            _ => {}
        }
        let existing = if have_manifest {
            let f = fs
                .open(&manifest_path, Open::READ)
                .map_err(io("open MANIFEST".into()))?;
            let len = f.metadata().map_err(io("stat MANIFEST".into()))?.len as usize;
            let mut b = vec![0u8; len];
            read_exact_at(&f, &mut b, 0).map_err(io("read MANIFEST".into()))?;
            let m = Manifest::decode(&b)?;
            if m.replica_receipt_cut.is_some() && !continuous {
                return Err(Error::invalid(
                    "continuous replica requires an explicit continuous open",
                ));
            }
            let expected_binding = match target {
                OpenTarget::Successor(_, binding, _) => Some(binding),
                _ => None,
            };
            if m.successor != expected_binding {
                return Err(Error::invalid("successor commit or seed mismatch"));
            }
            if m.replica_enrollment != replica_enrollment {
                return Err(Error::invalid(
                    "replica membership does not match the preregistered contract",
                ));
            }
            if m.stream_epoch.map(|s| (s.stream, s.installed))
                != requested.map(|s| (s.stream, s.installed))
            {
                return Err(Error::invalid(
                    "store installation does not match requested stream and epoch",
                ));
            }
            if m.successor_progressive != have_history {
                return Err(Error::corrupt(
                    "progressive MANIFEST and SUCCESSOR_HISTORY must both be present",
                ));
            }
            if matches!(
                target,
                OpenTarget::Successor(
                    _,
                    _,
                    SuccessorOpen::ProgressivePrimary | SuccessorOpen::DeferredSecondary
                )
            ) && !m.successor_progressive
            {
                return Err(Error::invalid(
                    "expected an installed progressive successor",
                ));
            }
            // Re-establish the matching manifest's durability before relying on it.
            f.sync_all().map_err(io("sync MANIFEST".into()))?;
            fs.sync_dir(root).map_err(io("sync store root".into()))?;
            Some(m)
        } else {
            None
        };
        let mut replica = ReplicaIndex::default();
        if let Some(manifest) = &existing {
            if let Some(cut) = manifest.replica_receipt_cut {
                cut.load(
                    &fs,
                    &data,
                    replica_enrollment.unwrap(),
                    manifest.replay_from,
                    |receipt| replica.restore(receipt),
                )?;
                replica.enable_continuous();
            } else {
                replica = ReplicaIndex::from_manifest(
                    &manifest.replica_receipts,
                    manifest.successor.is_none() && !manifest.parts.is_empty(),
                );
            }
        } else if continuous {
            replica.enable_continuous();
        }
        let history_seed = match target {
            OpenTarget::Successor(c, binding, _) if have_history => {
                let seed = history::load_seed(&fs, root, c, binding)?;
                seed.check_manifest(existing.as_ref().unwrap())?;
                Some(seed)
            }
            _ => None,
        };
        let metric_metadata = match &existing {
            Some(m) if have_metadata => {
                metric_metadata::load(&fs, root, m.store_id, m.successor_seed_metadata)?
            }
            Some(m) if m.successor_seed_metadata.is_some() => {
                return Err(Error::corrupt("required seed METRIC_METADATA is missing"));
            }
            _ => Catalog::default(),
        };
        if have_metadata_tmp {
            // The current catalog (or the legacy absence of one) is stable.
            fs.unlink(&root.join(metric_metadata::TEMP_NAME))
                .map_err(io("remove METRIC_METADATA.tmp".into()))?;
            fs.sync_dir(root).map_err(io("sync store root".into()))?;
        }
        ensure_dir_durable(&fs, &data).map_err(io(format!("create {}", data.display())))?;
        let mut data_files: Vec<(DataFile, PathBuf)> = Vec::new();
        let mut have_history_tmp = false;
        let mut have_receipts_tmp = false;
        for e in fs
            .read_dir(&data)
            .map_err(io(format!("list {}", data.display())))?
        {
            let name = e
                .path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_string();
            match parse_data_name(&name) {
                Some(d) => data_files.push((d, e.path.clone())),
                None if have_history && name == history::PART_TEMP_NAME => have_history_tmp = true,
                None if continuous && have_manifest && name == replica_receipts::TEMP_NAME => {
                    have_receipts_tmp = true
                }
                None if continuous && have_manifest && replica_receipts::is_segment_name(&name) => {
                }
                None => {
                    return Err(Error::corrupt(format!(
                        "unrecognised file in data dir: {}",
                        e.path.display()
                    )))
                }
            }
        }

        let mut manifest = if let Some(existing) = existing {
            existing
        } else {
            if have_wal {
                let segs = fs
                    .read_dir(&root.join("wal"))
                    .map_err(io("list wal".into()))?;
                if !segs.is_empty() {
                    return Err(Error::corrupt("WAL present without a MANIFEST"));
                }
            }
            // Fresh store (files in data/ can only be outputs of an unpublished checkpoint of a
            // store that never had a manifest; that cannot happen because the initial manifest
            // is written before the WAL exists).
            if !data_files.is_empty() {
                return Err(Error::corrupt("data files present without a MANIFEST"));
            }
            if have_tmp {
                fs.unlink(&tmp_path)
                    .map_err(io("remove MANIFEST.tmp".into()))?;
                fs.sync_dir(root).map_err(io("sync store root".into()))?;
                have_tmp = false;
            }
            let store_id = replica_enrollment.map_or_else(
                || {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos() as u64)
                        .unwrap_or(1)
                },
                ReplicaEnrollment::local_store_id,
            );
            let m = Manifest {
                store_id,
                stream_epoch: requested,
                replica_enrollment,
                replica_receipt_cut: continuous.then(ReplicaReceiptCut::default),
                ..Default::default()
            };
            atomic_replace(&fs, &tmp_path, &manifest_path, &m.encode())
                .map_err(io("write initial MANIFEST".into()))?;
            m
        };
        let mut stream_epoch = manifest.stream_epoch;
        if have_tmp {
            fs.unlink(&tmp_path)
                .map_err(io("remove MANIFEST.tmp".into()))?;
            fs.sync_dir(root).map_err(io("sync store root".into()))?;
        }

        // Open referenced files; collect orphans.
        let head = Arc::new(Head::new());
        head.bump_next_local(manifest.next_local);
        let mut referenced = std::collections::BTreeSet::new();
        let mut disk = DiskParts::<F::File>::new();
        for p in &manifest.parts {
            referenced.insert(p.seq);
            let path = data.join(part_name(p.seq));
            let f = fs
                .open(&path, Open::READ)
                .map_err(io(format!("open {}", path.display())))?;
            let part = Part::open_file(f, p.seq, Some(p.size))?;
            if part.meta.day != p.day
                || part.meta.gen_lo != p.gen_lo
                || part.meta.gen_hi != p.gen_hi
                || part.meta.n_samples != p.n_samples
            {
                return Err(Error::corrupt(format!(
                    "part {} does not match the manifest",
                    path.display()
                )));
            }
            disk.entry(p.day).or_default().push(Arc::new(part));
        }
        // id -> head_ref for conflict checks during recovery only.
        let mut ids: HashMap<u64, u32> = HashMap::new();
        let mut inherited_ids = roaring::RoaringTreemap::new();
        for (catalog_index, c) in manifest.catalogs.iter().enumerate() {
            referenced.insert(c.seq);
            let path = data.join(cat_name(c.seq));
            let f = fs
                .open(&path, Open::READ)
                .map_err(io(format!("open {}", path.display())))?;
            // check_manifest established the seed catalog as an exact prefix.
            let inherited = history_seed.as_ref().and_then(|seed| {
                seed.catalogs
                    .get(catalog_index)
                    .map(|catalog| (seed, catalog))
            });
            if let Some((_, catalog)) = inherited {
                crate::successor_history::verify_file(&f, c.size, catalog.sha256)?;
            }
            let n = catalog::read_all(&f, c.size, |id, l| {
                if let Some((seed, _)) = inherited {
                    if id >= seed.reserved_local() || !inherited_ids.insert(id) {
                        return Err(Error::corrupt("invalid inherited series ID"));
                    }
                } else if history_seed
                    .as_ref()
                    .is_some_and(|seed| id < seed.reserved_local())
                {
                    return Err(Error::corrupt("live catalog reused a reserved series ID"));
                }
                let (r, created) = head.get_or_create::<Error>(
                    l,
                    labels::hash(l.iter().copied()),
                    Some(id),
                    |_| Ok(()),
                )?;
                if !created || r.series_id != id || ids.insert(id, r.head_ref).is_some() {
                    return Err(Error::corrupt(format!(
                        "duplicate series definition {id} in catalog"
                    )));
                }
                Ok(())
            })?;
            if n != c.n_series {
                return Err(Error::corrupt(
                    "catalog series count does not match the manifest",
                ));
            }
        }
        let (history, missing_history) = if let Some(seed) = history_seed {
            let history = history::InheritedHistory {
                seed,
                series: inherited_ids,
            };
            let paths = data_files
                .iter()
                .filter_map(|(file, path)| {
                    if let DataFile::Part(seq) = file {
                        Some((*seq, path.as_path()))
                    } else {
                        None
                    }
                })
                .collect();
            let missing = history::recover(
                &fs,
                root,
                history::RecoveryState {
                    manifest: &mut manifest,
                    disk: &mut disk,
                    referenced: &mut referenced,
                },
                &paths,
                &history,
                matches!(
                    target,
                    OpenTarget::Successor(_, _, SuccessorOpen::DeferredSecondary)
                ),
                have_history_tmp,
            )?;
            (Some(history), missing.into())
        } else {
            (None, Arc::from([]))
        };
        let orphans: Vec<PathBuf> = data_files
            .into_iter()
            .filter(|(d, _)| match d {
                DataFile::Part(s) | DataFile::Catalog(s) => !referenced.contains(s),
            })
            .map(|(_, p)| p)
            .collect();
        if !orphans.is_empty() {
            // The manifest was re-synced above; outputs of unpublished checkpoints or merges and
            // inputs of published merges are safe to delete.
            for p in &orphans {
                fs.unlink(p)
                    .map_err(io(format!("remove orphan {}", p.display())))?;
            }
            fs.sync_dir(&data).map_err(io("sync data dir".into()))?;
        }

        // Replay the WAL from the manifest's cut into staging.
        let shards = cfg.staging_shards.max(1);
        let mut replay_rows = Staging::default();
        let mut replay_mixed_bytes = 0usize;
        let mut pending_new: Vec<u32> = Vec::new();
        // Replay is bounded: whenever the replayed rows reach the seal size, the frames applied
        // so far become a generation (cut at the next frame), like a live seal.
        let mut replay_gens: Vec<Arc<MemGen<F::File>>> = Vec::new();
        let mut next_gen = manifest.next_gen;
        let seal_rows = cfg.seal_rows;
        let wal = Wal::open(
            fs.clone(),
            &root.join("wal"),
            cfg.wal.clone(),
            manifest.replay_from,
            |fr: Frame<'_>| {
                let lsn = fr.lsn;
                if let Some(scope) = stream_epoch.as_mut() {
                    // The immutable installation supplies the full u64 data epoch. The
                    // reserved 32-bit header epoch is zero; no write epoch is truncated.
                    if fr.stream != scope.stream || fr.epoch != 0 {
                        return Err(Error::corrupt(
                            "WAL frame belongs to a different installation",
                        ));
                    }
                    if fr.kind == KIND_FENCE {
                        let bytes = fr
                            .payload
                            .try_into()
                            .map_err(|_| Error::corrupt("invalid fence size"))?;
                        let minimum = u64::from_le_bytes(bytes);
                        if minimum <= scope.minimum {
                            return Err(Error::corrupt("non-increasing WAL fence"));
                        }
                        scope.minimum = minimum;
                        return Ok(());
                    }
                    if scope.installed < scope.minimum {
                        return Err(Error::corrupt("data frame after write fence"));
                    }
                }
                let mut payload = fr.payload;
                let replica_batch =
                    if matches!(fr.kind, KIND_REPLICA_SAMPLES | KIND_REPLICA_TYPED_SAMPLES) {
                        let mut r = Reader::new(payload);
                        let batch = ReplicaBatch::decode(&mut r)?;
                        if !batch.matches_store(manifest.store_id, stream_epoch)
                            || replica_enrollment.is_some_and(|c| !c.accepts(batch.key))
                            || (fr.kind == KIND_REPLICA_TYPED_SAMPLES
                                && replica_enrollment.is_none())
                            || !matches!(replica.lookup(batch), Ok(None))
                        {
                            return Err(Error::corrupt("invalid or repeated replica WAL key"));
                        }
                        payload = &payload[r.pos()..];
                        if Reader::new(payload).uvarint()? == 0 {
                            return Err(Error::corrupt("empty replica samples frame"));
                        }
                        Some(batch)
                    } else {
                        None
                    };
                let r = match fr.kind {
                    KIND_SERIES_DEF => {
                        let mut r = Reader::new(fr.payload);
                        let id = r.uvarint()?;
                        let mut lbuf: Vec<Label<'_>> = Vec::new();
                        labels::decode(&mut r, &mut lbuf)?;
                        if !r.is_empty() {
                            return Err(Error::corrupt("trailing bytes in series definition"));
                        }
                        let (res, created) = head.get_or_create::<Error>(
                            &lbuf,
                            labels::hash(lbuf.iter().copied()),
                            Some(id),
                            |_| Ok(()),
                        )?;
                        if res.series_id != id {
                            return Err(Error::corrupt(format!(
                                "series defined as {id} already has id {}",
                                res.series_id
                            )));
                        }
                        if created {
                            if ids.insert(id, res.head_ref).is_some() {
                                return Err(Error::corrupt(format!(
                                    "series id {id} defined twice with different labels"
                                )));
                            }
                            pending_new.push(res.head_ref);
                        }
                        Ok(())
                    }
                    KIND_SAMPLES | KIND_REPLICA_SAMPLES => {
                        if replica_batch.is_none() {
                            if replica_enrollment.is_some() {
                                return Err(Error::corrupt("unkeyed WAL data in enrolled replica"));
                            }
                            if stream_epoch.is_some() {
                                replica.check_unkeyed().map_err(|_| {
                                    Error::corrupt("unkeyed WAL data in replica stream")
                                })?;
                                replica.record_unkeyed();
                            }
                        }
                        decode_samples(payload, |sid, ts, value| {
                            if !ids.contains_key(&sid) {
                                return Err(Error::corrupt(format!(
                                    "samples for undefined series {sid}"
                                )));
                            }
                            replay_rows.floats.push(Row {
                                sid,
                                ts,
                                value,
                                lsn: fr.lsn,
                            });
                            Ok(())
                        })
                    }
                    KIND_TYPED_SAMPLES | KIND_SAMPLES_WITH_STARTS | KIND_REPLICA_TYPED_SAMPLES => {
                        if replica_batch.is_none()
                            && (stream_epoch.is_some() || fr.stream != 0 || fr.epoch != 0)
                        {
                            return Err(Error::corrupt("typed WAL frame outside standalone store"));
                        }
                        replay_mixed_bytes += fr.payload.len();
                        decode_typed_samples(
                            payload,
                            fr.kind != KIND_TYPED_SAMPLES,
                            |sid, ts, value| {
                                if !ids.contains_key(&sid) {
                                    return Err(Error::corrupt(format!(
                                        "samples for undefined series {sid}"
                                    )));
                                }
                                replay_rows.push(sid, ts, value, lsn);
                                Ok(())
                            },
                        )
                    }
                    k => Err(Error::corrupt(format!("unsupported WAL frame kind {k}"))),
                };
                r?;
                if let Some(batch) = replica_batch {
                    replica.record(ReplicaReceipt {
                        batch,
                        last_lsn: lsn,
                    });
                }
                if replay_rows.len() >= seal_rows || replay_mixed_bytes >= cfg.checkpoint_bytes {
                    let (parts, bytes) =
                        build_staging_parts::<F::File>(std::mem::take(&mut replay_rows), next_gen)?;
                    replay_mixed_bytes = 0;
                    let new_series = std::mem::take(&mut pending_new);
                    replay_gens.push(Arc::new(MemGen {
                        gen: next_gen,
                        stream_epoch,
                        replica_receipts: std::mem::take(&mut replica.pending),
                        cut: lsn + 1,
                        next_local: head.next_local(),
                        head: head.clone(),
                        parts,
                        new_series,
                        bytes,
                    }));
                    next_gen += 1;
                }
                Ok(())
            },
        )?;
        drop(ids);
        if have_receipts_tmp {
            fs.unlink(&data.join(replica_receipts::TEMP_NAME))
                .map_err(io("remove interrupted receipt segment".into()))?;
            fs.sync_dir(&data).map_err(io("sync data dir".into()))?;
        }
        if continuous && manifest.replica_receipt_cut.is_none() {
            // Replay above still used the fixed index. Copy only the inline checkpointed
            // prefix; WAL receipts remain at the same cut and keep their original LSNs.
            let mut cut = ReplicaReceiptCut::default();
            cut.append(
                &fs,
                &data,
                replica_enrollment.unwrap(),
                manifest.replica_receipts.drain(..),
            )?;
            manifest.replica_receipt_cut = Some(cut);
            atomic_replace(&fs, &tmp_path, &manifest_path, &manifest.encode())
                .map_err(io("publish continuous replica MANIFEST".into()))?;
            replica.enable_continuous();
        }
        // Recovered segments are retired now (open started a new one) and the manifest was
        // re-synced above, so segments entirely below its cut can go.
        wal.remove_segments_below(manifest.replay_from)?;
        let staging: Vec<_> = (0..shards)
            .map(|_| Mutex::new(StagingShard::default()))
            .collect();
        let staged = replay_rows.len();
        staging[0].lock().current = replay_rows;
        let now = Instant::now();
        let replay_bytes: usize = replay_gens.iter().map(|g| g.bytes).sum();
        let replayed_gens = !replay_gens.is_empty();
        let state = State {
            next_gen,
            manifest,
            sealing: None,
            gens: replay_gens,
            disk: Arc::new(disk),
            missing_history,
            mem_bytes: replay_bytes,
            last_seal: now,
            last_ckpt: now,
        };
        let inner = Arc::new(Inner {
            fs,
            root: root.to_path_buf(),
            data,
            cfg,
            wal,
            gate: RwLock::new(WriteHead {
                head,
                stream_epoch,
                replica: Mutex::new(replica),
                cold_catalogs: None,
                pending_new: Mutex::new(pending_new),
            }),
            staging,
            staged: AtomicUsize::new(staged),
            staged_mixed_bytes: AtomicUsize::new(replay_mixed_bytes),
            seal_lock: Mutex::new(()),
            ckpt_lock: Mutex::new(()),
            state: Mutex::new(state),
            metric_metadata: Mutex::new(Arc::new(metric_metadata)),
            history,
            failed: Mutex::new(None),
            stop: AtomicBool::new(false),
            wake: (Mutex::new(()), Condvar::new()),
            pressure: (Mutex::new(()), Condvar::new()),
            _lock: lock,
        });
        let store = Store {
            inner,
            bg: Mutex::new(None),
            replica_enrollment,
            supervised_flight: stream_epoch.map(|_| Arc::new(tokio::sync::Semaphore::new(1))),
        };
        if replayed_gens {
            // A long replay is installed right away so the next recovery is short (DESIGN 8).
            store.checkpoint()?;
        }
        if store.inner.cfg.background {
            let inner = store.inner.clone();
            let h = std::thread::Builder::new()
                .name("hourwing-flusher".into())
                .spawn(move || background(inner))
                .map_err(|e| Error::io("spawn flusher", e))?;
            *store.bg.lock() = Some(h);
        }
        Ok(store)
    }

    fn check_failed(&self) -> Result<()> {
        match &*self.inner.failed.lock() {
            Some(f) => Err(Error::Failed(f.clone())),
            None => Ok(()),
        }
    }

    /// Returns a stable snapshot of this store's sender-advertised metadata.
    pub fn metric_metadata(&self) -> Result<Arc<Catalog>> {
        let catalog = self.inner.metric_metadata.lock();
        self.check_failed()?;
        Ok(catalog.clone())
    }

    /// Admits novel records against the current catalog and durably publishes any changes.
    pub fn record_metric_metadata(&self, updates: &Updates) -> Result<()> {
        let mut catalog = self.inner.metric_metadata.lock();
        self.check_failed()?;
        if self.inner.stop.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        let Some(next) = catalog.apply(updates) else {
            return Ok(());
        };
        if let Err(e) =
            metric_metadata::persist(&self.inner.fs, &self.inner.root, self.store_id(), &next)
        {
            // After a failed barrier the live name may already hold the replacement.
            // Refuse both reads and retries through this handle until a fresh open.
            self.fail(&e);
            return Err(e);
        }
        *catalog = Arc::new(next);
        Ok(())
    }

    /// Validates, resolves and appends a batch. Returns the LSN that must be durable before the
    /// batch may be acknowledged (None for a batch without samples).
    pub fn ingest(&self, batch: &mut Batch<'_>) -> Result<Option<u64>> {
        self.ingest_scoped(batch, None, None, None)
    }

    /// Writes only to the matching, still writable installation.
    pub fn ingest_stream(
        &self,
        batch: &mut Batch<'_>,
        stream: u32,
        epoch: u64,
    ) -> Result<Option<u64>> {
        self.ingest_scoped(batch, Some((stream, epoch)), None, None)
    }

    /// The admitted endpoint has hashed the same immutable bytes it decoded into this batch.
    /// Returns the original frame LSN on retry. Callers must wait for durability, including hits.
    pub fn ingest_replica(&self, batch: &mut Batch<'_>, identity: ReplicaBatch) -> Result<u64> {
        self.ingest_replica_at(batch, identity, None)
    }

    pub fn is_scoped(&self) -> bool {
        self.supervised_flight.is_some()
    }

    /// Verify the caller's expected local role and complete ordered pair before sending a HELLO.
    pub fn check_replica_enrollment(&self, expected: ReplicaEnrollment) -> Result<()> {
        if self.replica_enrollment != Some(expected) {
            return Err(Error::invalid(
                "replica membership does not match the preregistered contract",
            ));
        }
        Ok(())
    }

    fn check_replica_batch(&self, identity: ReplicaBatch) -> Result<()> {
        if self
            .replica_enrollment
            .is_none_or(|c| !c.accepts(identity.key))
        {
            return Err(Error::Failed(
                "replica batch outside preregistered membership".into(),
            ));
        }
        Ok(())
    }

    pub fn try_supervised_flight(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        self.supervised_flight
            .as_ref()
            .ok_or_else(|| Error::invalid("scoped Store required"))?
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Failed("another pair write is in flight".into()))
    }

    /// Enumerate the enrolled replica's complete receipt history in original WAL order.
    /// The returned snapshot is durable and also available for a fenced enrollment.
    pub fn replica_receipts(&self) -> Result<Vec<ReplicaReceipt>> {
        self.check_failed()?;
        if self.replica_enrollment.is_none() {
            return Err(Error::invalid(
                "receipt enumeration requires an enrolled replica",
            ));
        }
        let entries = self.inner.gate.read().replica.lock().receipts();
        if let Some(last) = entries.last() {
            self.wait_durable(last.last_lsn)?;
        }
        Ok(entries)
    }

    /// Prepare a proposed write against the active installation and its receipt history.
    pub fn replica_history(&self, identity: ReplicaBatch) -> Result<Vec<ReplicaReceipt>> {
        self.check_failed()?;
        let entries = {
            let gate = self.inner.gate.read();
            gate.check_writer(Some((identity.key.stream, identity.key.epoch)))
                .map_err(|_| Error::Failed("inactive replica epoch".into()))?;
            self.check_replica_batch(identity)?;
            let index = gate.replica.lock();
            index.ordered_history(identity)?
        };
        if let Some(last) = entries.last() {
            self.wait_durable(last.last_lsn)?;
        }
        Ok(entries)
    }

    /// The supervised channel supplies its observed append-only history length. Recheck
    /// it inside the same lock as lookup and frame publication, after any cold lookup.
    pub fn ingest_prepared_replica(
        &self,
        batch: &mut Batch<'_>,
        identity: ReplicaBatch,
        expected: usize,
    ) -> Result<u64> {
        self.ingest_replica_at(batch, identity, Some(expected))
    }

    fn ingest_replica_at(
        &self,
        batch: &mut Batch<'_>,
        identity: ReplicaBatch,
        expected: Option<usize>,
    ) -> Result<u64> {
        if batch.n_samples() == 0 || batch.n_samples() > MAX_SAMPLES_PER_FRAME {
            return Err(Error::invalid(
                "replica batch must fit one nonempty WAL frame",
            ));
        }
        self.ingest_scoped(
            batch,
            Some((identity.key.stream, identity.key.epoch)),
            Some(identity),
            expected,
        )?
        .ok_or_else(|| Error::invalid("replica batch has no rows"))
    }

    fn ingest_scoped(
        &self,
        batch: &mut Batch<'_>,
        writer: Option<(u32, u64)>,
        replica: Option<ReplicaBatch>,
        expected: Option<usize>,
    ) -> Result<Option<u64>> {
        self.check_failed()?;
        let inner = &*self.inner;
        let has_starts = !batch.start_timestamps.is_empty();
        let typed = batch.has_histograms() || has_starts;
        if typed {
            if writer.is_some() && replica.is_none() {
                return Err(Error::invalid(
                    "typed samples on a scoped store require a replica batch key",
                ));
            }
            batch.validate_typed_spans()?;
            if batch.n_samples() > MAX_SAMPLES_PER_FRAME {
                return Err(Error::invalid(
                    "mixed batch exceeds single WAL frame row bound",
                ));
            }
        }
        // Canonicalize and hash outside the gate.
        let mut hashes: Vec<u64> = Vec::with_capacity(batch.series.len());
        for s in &batch.series {
            let l = &mut batch.labels[s.labels.0 as usize..s.labels.1 as usize];
            labels::canonicalize_slice(l)?;
            hashes.push(labels::hash(l.iter().copied()));
        }
        self.backpressure();
        let mut payload = Vec::new();
        if let Some(identity) = replica {
            identity.encode(&mut payload);
        }
        // Prepare outside the gate. A durable retry still gets its original LSN
        // if the admission limit for *new* frames was reduced after a restart.
        let prepared_histograms = if typed {
            prepare_typed_write(batch, payload.len(), inner.cfg.wal.max_body_bytes)
        } else {
            Ok(Vec::new())
        };
        let mut typed_rows = Vec::new();
        let mut rows: Vec<(u64, i64, f64)> =
            Vec::with_capacity(if typed { 0 } else { batch.samples.len() });
        let mut def = Vec::new();
        let mut max_lsn: Option<u64> = None;
        let mut active = inner.gate.read();
        active.check_writer(writer)?;
        let mut durable = Vec::new();
        while let Some(catalogs) = active.cold_catalogs.clone() {
            let head = active.head.clone();
            drop(active);
            durable = lookup_cold_series(inner, &catalogs, &head, batch, &hashes)?;
            active = inner.gate.read();
            // Fencing can change authority without replacing the dictionary. This
            // guard stays held through all definition/sample frames and publication.
            active.check_writer(writer)?;
            if Arc::ptr_eq(&head, &active.head) {
                break;
            }
            durable.clear();
        }
        // Keep this lock through frame publication. Unscoped single-node writes never take it. Retrying
        // a hit cannot skip the installation check above (including after a cold lookup).
        let mut receipt_index = None;
        if let Some(identity) = replica {
            self.check_replica_batch(identity)?;
            let index = active.replica.lock();
            index.check_length(expected)?;
            if let Some(original) = index.lookup(identity)? {
                return Ok(Some(original));
            }
            // Each delta-varint pair and value needs at most 28 bytes. Check the configured
            // limit before appending even a series definition. Capacity never evicts old keys.
            if !typed
                && BODY_HEADER_LEN + payload.len() + 10 + 28 * batch.n_samples()
                    > inner.cfg.wal.max_body_bytes
            {
                return Err(Error::invalid(
                    "replica batch exceeds configured single-frame bound",
                ));
            }
            receipt_index = Some(index);
        } else if writer.is_some() && batch.n_samples() != 0 {
            if self.replica_enrollment.is_some() {
                return Err(Error::invalid("enrolled replica requires keyed batches"));
            }
            // A legacy stream may already contain accepted batches whose old frames lack keys.
            let index = active.replica.lock();
            index.check_unkeyed()?;
            receipt_index = Some(index);
        }
        let encoded_histograms = prepared_histograms?;
        let stream = writer.map_or(0, |(id, _)| id);
        for (i, (s, &h)) in batch.series.iter().zip(&hashes).enumerate() {
            if s.is_empty() {
                continue;
            }
            let l = &batch.labels[s.labels.0 as usize..s.labels.1 as usize];
            let r = if let Some(id) = durable.get(i).copied().flatten() {
                // Reload publishes a head-local offset, but the catalog already defines the ID.
                let (r, _) = active
                    .head
                    .get_or_create::<Error>(l, h, Some(id), |_| Ok(()))?;
                if r.series_id != id {
                    return Err(Error::corrupt("resident and catalog series IDs disagree"));
                }
                r
            } else {
                let (r, created) = active.head.get_or_create::<Error>(l, h, None, |id| {
                    def.clear();
                    encode_series_def(id, l, &mut def);
                    let lsn = inner.wal.append_payload(KIND_SERIES_DEF, stream, 0, &def)?;
                    max_lsn = Some(lsn);
                    Ok(())
                })?;
                if created {
                    active.pending_new.lock().push(r.head_ref);
                }
                r
            };
            let floats = &batch.samples[s.samples.0 as usize..s.samples.1 as usize];
            if typed {
                let starts = &batch.start_timestamps[s.starts.0 as usize..s.starts.1 as usize];
                let start_at = |index: usize| starts.get(index).copied().unwrap_or(0);
                typed_rows.extend(floats.iter().enumerate().map(|(i, &(ts, value))| {
                    (r.series_id, ts, MixedValue::Float(value), start_at(i))
                }));
                let histograms = s.histograms.0 as usize..s.histograms.1 as usize;
                typed_rows.extend(histograms.enumerate().map(|(i, idx)| {
                    (
                        r.series_id,
                        batch.histograms[idx].0,
                        MixedValue::Histogram(idx),
                        start_at(floats.len() + i),
                    )
                }));
            } else {
                rows.extend(floats.iter().map(|&(ts, v)| (r.series_id, ts, v)));
            }
        }
        if typed {
            // Stable sort in reversed request order, then keep the latest occurrence.
            typed_rows.reverse();
            typed_rows.sort_by_key(|row| (row.0, row.1));
            typed_rows.dedup_by_key(|row| (row.0, row.1));
            put_uvarint(&mut payload, typed_rows.len() as u64);
            let mut kind = KIND_TYPED_SAMPLES;
            for &(sid, ts, value, start_timestamp) in &typed_rows {
                if start_timestamp != 0 {
                    kind = KIND_SAMPLES_WITH_STARTS;
                }
                payload.extend_from_slice(&sid.to_le_bytes());
                match value {
                    MixedValue::Float(value) => put_float(&mut payload, ts, value, start_timestamp),
                    MixedValue::Histogram(idx) => {
                        put_histogram(&mut payload, &encoded_histograms[idx], start_timestamp)
                    }
                }
            }
            if replica.is_some() {
                kind = KIND_REPLICA_TYPED_SAMPLES;
            }
            let lsn = inner.wal.append_payload(kind, stream, 0, &payload)?;
            after_append();
            if let (Some(index), Some(batch)) = (receipt_index.as_mut(), replica) {
                index.record(ReplicaReceipt {
                    batch,
                    last_lsn: lsn,
                });
            }
            let count = typed_rows.len();
            // The same LSN orders both types. Publish all rows before releasing the seal gate.
            {
                let mut shard = inner.staging[shard_hint(inner.staging.len())].lock();
                for (sid, ts, value, start_timestamp) in typed_rows {
                    let value = match value {
                        MixedValue::Float(value) => SampleValue::Float(value),
                        MixedValue::Histogram(idx) => {
                            SampleValue::Histogram(Arc::new(batch.histograms[idx].1.clone()))
                        }
                    };
                    shard.current.push(
                        sid,
                        ts,
                        StoredValue {
                            value,
                            start_timestamp,
                        },
                        lsn,
                    );
                }
            }
            let n = inner.staged.fetch_add(count, Ordering::Relaxed) + count;
            let bytes = inner
                .staged_mixed_bytes
                .fetch_add(payload.len(), Ordering::Relaxed)
                + payload.len();
            drop(receipt_index);
            drop(active);
            if n >= inner.cfg.seal_rows || bytes >= inner.cfg.checkpoint_bytes {
                inner.wake.1.notify_one();
            }
            return Ok(Some(lsn));
        }
        if rows.is_empty() {
            return Ok(max_lsn);
        }
        // Sort by (sid, ts); for duplicates inside one request the last one wins.
        rows.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
        let mut w = 0;
        for i in 0..rows.len() {
            if i + 1 < rows.len() && rows[i + 1].0 == rows[i].0 && rows[i + 1].1 == rows[i].1 {
                continue;
            }
            rows[w] = rows[i];
            w += 1;
        }
        rows.truncate(w);
        let mut lsns = Vec::with_capacity(rows.len().div_ceil(MAX_SAMPLES_PER_FRAME));
        if replica.is_some() {
            // One frame contains the identity and every row; never commit a replica prefix.
            if rows.len() > MAX_SAMPLES_PER_FRAME {
                return Err(Error::invalid("replica rows exceed one WAL frame"));
            }
            encode_samples(&rows, &mut payload);
            lsns.push(
                inner
                    .wal
                    .append_payload(KIND_REPLICA_SAMPLES, stream, 0, &payload)?,
            );
        } else {
            for chunk in rows.chunks(MAX_SAMPLES_PER_FRAME) {
                payload.clear();
                encode_samples(chunk, &mut payload);
                lsns.push(
                    inner
                        .wal
                        .append_payload(KIND_SAMPLES, stream, 0, &payload)?,
                );
            }
        }
        after_append();
        let lsn = *lsns.last().unwrap();
        if let Some(index) = receipt_index.as_mut() {
            if let Some(batch) = replica {
                index.record(ReplicaReceipt {
                    batch,
                    last_lsn: lsn,
                });
            } else {
                index.record_unkeyed();
            }
        }
        {
            let mut st = inner.staging[shard_hint(inner.staging.len())].lock();
            for (chunk, &l) in rows.chunks(MAX_SAMPLES_PER_FRAME).zip(&lsns) {
                st.current
                    .floats
                    .extend(chunk.iter().map(|&(sid, ts, value)| Row {
                        sid,
                        ts,
                        value,
                        lsn: l,
                    }));
            }
        }
        let n = inner.staged.fetch_add(rows.len(), Ordering::Relaxed) + rows.len();
        drop(receipt_index);
        drop(active);
        if n >= inner.cfg.seal_rows {
            inner.wake.1.notify_one();
        }
        Ok(Some(lsn))
    }

    /// Durably raises the minimum epoch while excluding data appends. An identical
    /// retry succeeds without appending a second fence. Installation is separate.
    pub fn fence_stream(&self, stream: u32, minimum: u64) -> Result<()> {
        let mut head = self.inner.gate.write();
        self.check_failed()?;
        let scope = head
            .stream_epoch
            .as_mut()
            .ok_or_else(|| Error::invalid("unscoped store"))?;
        if stream != scope.stream || minimum <= scope.installed || minimum < scope.minimum {
            return Err(Error::invalid("invalid stream or write fence"));
        }
        if minimum == scope.minimum {
            return Ok(());
        }
        let wal = &self.inner.wal;
        let durable = wal
            .append_payload(KIND_FENCE, stream, 0, &minimum.to_le_bytes())
            .and_then(|lsn| wal.wait_durable(lsn));
        if let Err(e) = durable {
            self.fail(&e);
            return Err(e);
        }
        scope.minimum = minimum;
        Ok(())
    }

    fn backpressure(&self) {
        let inner = &*self.inner;
        if !inner.cfg.background {
            return;
        }
        let limit_rows = inner.cfg.seal_rows.saturating_mul(4);
        let limit_mem = inner.cfg.checkpoint_bytes.saturating_mul(2);
        let mut g = inner.pressure.0.lock();
        loop {
            let rows = inner.staged.load(Ordering::Relaxed);
            let mixed = inner.staged_mixed_bytes.load(Ordering::Relaxed);
            let mem = inner.state.lock().mem_bytes;
            if (rows < limit_rows && mixed < limit_mem && mem < limit_mem)
                || inner.stop.load(Ordering::Relaxed)
                || inner.failed.lock().is_some()
            {
                return;
            }
            inner.wake.1.notify_one();
            inner.pressure.1.wait_for(&mut g, Duration::from_millis(50));
        }
    }

    pub fn wait_durable(&self, lsn: u64) -> Result<()> {
        self.inner.wal.wait_durable(lsn)
    }

    pub async fn wait_durable_async(&self, lsn: u64) -> Result<()> {
        self.inner.wal.wait_durable_async(lsn).await
    }

    fn fail(&self, e: &Error) {
        fail_inner(&self.inner, e);
    }

    /// Seals staging into a new in-memory generation.
    pub fn seal(&self) -> Result<bool> {
        let r = seal(&self.inner);
        if let Err(e) = &r {
            self.fail(e);
        }
        r
    }

    /// Seals and installs every sealed generation (DESIGN.md 5.4).
    pub fn checkpoint(&self) -> Result<bool> {
        let r = checkpoint(&self.inner);
        if let Err(e) = &r {
            self.fail(e);
        }
        r
    }

    /// Merges days with too many parts (or every day into one part when `full`).
    pub fn merge(&self, full: bool) -> Result<usize> {
        let r = merge(&self.inner, full);
        if let Err(e) = &r {
            self.fail(e);
        }
        r
    }

    /// Identity from the manifest of the directory locked by this Store.
    pub fn store_id(&self) -> u64 {
        self.inner.state.lock().manifest.store_id
    }

    /// Inclusive segment numbers validated during the last open. The active
    /// segment created after recovery is excluded.
    pub fn recovered_wal_segments(&self) -> Option<(u64, u64)> {
        self.inner.wal.recovered_segments()
    }

    /// Linearization point for issuing a receipt after WAL sync on an installed stream.
    pub fn check_stream_epoch(&self, stream: u32, epoch: u64) -> Result<()> {
        self.check_failed()?;
        self.inner
            .gate
            .read()
            .check_writer(Some((stream, epoch)))
            .map_err(|_| Error::Failed("stream epoch is not active for a durable receipt".into()))
    }

    pub fn stats(&self) -> Stats {
        let inner = &*self.inner;
        let head = inner.gate.read().head.clone();
        let d = inner.wal.durable();
        let st = inner.state.lock();
        Stats {
            series: head.num_series(),
            next_lsn: inner.wal.next_lsn(),
            durable_lsn: d.durable_lsn,
            wal_groups: inner.wal.groups(),
            wal_segments: inner.wal.segment_count(),
            staged_rows: inner.staged.load(Ordering::Relaxed),
            mem_generations: st.gens.len(),
            mem_bytes: st.mem_bytes,
            disk_parts: st.disk.values().map(|v| v.len()).sum(),
            disk_bytes: st.disk.values().flatten().map(|p| p.size).sum(),
            disk_samples: st.disk.values().flatten().map(|p| p.meta.n_samples).sum(),
            disk_histograms: st
                .disk
                .values()
                .flatten()
                .map(|p| p.meta.n_histograms)
                .sum(),
            catalogs: st.manifest.catalogs.len(),
            checkpoints: st.manifest.checkpoint,
            replay_from: st.manifest.replay_from,
            head_bytes: head.allocated_bytes(),
            failed: inner.failed.lock().as_ref().map(|s| s.to_string()),
        }
    }

    /// Freeze matching membership together with its dictionary owner.
    /// An empty selector list selects all published series.
    pub fn select_metadata(&self, selectors: &[Vec<Matcher>]) -> Result<MetadataSelection> {
        let active = self.inner.gate.write();
        MetadataSelection::select(active.head.clone(), selectors)
    }

    /// Calls `f(series, timestamps, values)` for every selected series with samples in
    /// `[start, end]`, in series-id order. Reads may include samples not yet durable.
    pub fn export(
        &self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        f: impl FnMut(SeriesRef<'_>, &[i64], &[f64]) -> Result<()>,
    ) -> Result<()> {
        self.export_floats(matchers, start, end, None, f)
    }

    /// Bounded storage read for Remote Read. Empty matchers select all series.
    pub fn export_bounded(
        &self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        budget: &mut ExportBudget,
        f: impl FnMut(SeriesRef<'_>, &[i64], &[f64]) -> Result<()>,
    ) -> Result<()> {
        self.export_floats(matchers, start, end, Some(budget), f)
    }

    /// Bounded read of winning floats and native histograms, in series-id order.
    /// Empty matchers select all series. Every matching stored row (including
    /// overwritten versions) counts towards the budget.
    pub fn export_typed_bounded(
        &self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        budget: &mut ExportBudget,
        mut f: impl FnMut(SeriesRef<'_>, &[i64], &[SampleValue]) -> Result<()>,
    ) -> Result<()> {
        self.export_impl(
            matchers,
            start,
            end,
            Some(budget),
            false,
            |series, times, values, _| f(series, times, values),
        )
    }

    /// Bounded read of winning samples with their start timestamps. The
    /// callback's three slices align. An unset start timestamp is returned as zero.
    pub fn export_with_start_timestamps_bounded(
        &self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        budget: &mut ExportBudget,
        f: impl FnMut(SeriesRef<'_>, &[i64], &[SampleValue], &[i64]) -> Result<()>,
    ) -> Result<()> {
        self.export_impl(matchers, start, end, Some(budget), true, f)
    }

    // Filter only after resolving conflicts: a histogram winner suppresses an older float.
    fn export_floats(
        &self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        budget: Option<&mut ExportBudget>,
        mut f: impl FnMut(SeriesRef<'_>, &[i64], &[f64]) -> Result<()>,
    ) -> Result<()> {
        let (mut timestamps, mut floats) = (Vec::new(), Vec::new());
        self.export_impl(
            matchers,
            start,
            end,
            budget,
            false,
            |series, ts, values, _| {
                timestamps.clear();
                floats.clear();
                for (&t, value) in ts.iter().zip(values) {
                    if let SampleValue::Float(value) = value {
                        timestamps.push(t);
                        floats.push(*value);
                    }
                }
                if !floats.is_empty() {
                    f(series, &timestamps, &floats)?;
                }
                Ok(())
            },
        )
    }

    fn export_impl(
        &self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        budget: Option<&mut ExportBudget>,
        with_starts: bool,
        f: impl FnMut(SeriesRef<'_>, &[i64], &[SampleValue], &[i64]) -> Result<()>,
    ) -> Result<()> {
        self.read_view()
            .export_legacy(matchers, start..=end, budget, with_starts, f)
    }

    /// Seals, checkpoints and stops background work and the WAL.
    pub fn close(&self) -> Result<()> {
        self.inner.stop.store(true, Ordering::SeqCst);
        // Wait for any metadata publication that passed the stop check.
        drop(self.inner.metric_metadata.lock());
        self.inner.wake.1.notify_all();
        if let Some(h) = self.bg.lock().take() {
            let _ = h.join();
        }
        let r = if self.inner.failed.lock().is_none() {
            self.checkpoint().map(|_| ())
        } else {
            Ok(())
        };
        let w = self.inner.wal.close();
        r.and(w).and(self.check_failed())
    }

    /// Root directory.
    pub fn root(&self) -> &Path {
        &self.inner.root
    }
}

impl<F: Fs + Clone + 'static> Drop for Store<F> {
    fn drop(&mut self) {
        self.inner.stop.store(true, Ordering::SeqCst);
        self.inner.wake.1.notify_all();
        if let Some(h) = self.bg.lock().take() {
            let _ = h.join();
        }
    }
}

fn fail_inner<F: Fs + Clone + 'static>(inner: &Inner<F>, e: &Error) {
    let mut f = inner.failed.lock();
    if f.is_none() {
        *f = Some(e.to_string().into());
    }
    drop(f);
    inner.wal.poison(&e.to_string());
    inner.pressure.1.notify_all();
}

fn background<F: Fs + Clone + 'static>(inner: Arc<Inner<F>>) {
    loop {
        {
            let mut g = inner.wake.0.lock();
            if inner.stop.load(Ordering::SeqCst) {
                return;
            }
            inner.wake.1.wait_for(&mut g, Duration::from_millis(100));
        }
        if inner.stop.load(Ordering::SeqCst) || inner.failed.lock().is_some() {
            return;
        }
        let (seal_due, ckpt_due) = {
            let pending = !inner.gate.read().pending_new.lock().is_empty();
            let st = inner.state.lock();
            let staged = inner.staged.load(Ordering::Relaxed);
            let mixed = inner.staged_mixed_bytes.load(Ordering::Relaxed);
            let seal_due = staged >= inner.cfg.seal_rows
                || mixed >= inner.cfg.checkpoint_bytes
                || ((staged > 0 || pending) && st.last_seal.elapsed() >= inner.cfg.seal_interval);
            let ckpt_due = st.mem_bytes >= inner.cfg.checkpoint_bytes
                || (!st.gens.is_empty() && st.last_ckpt.elapsed() >= inner.cfg.checkpoint_interval);
            (seal_due, ckpt_due)
        };
        let r = (|| -> Result<()> {
            if ckpt_due {
                checkpoint(&inner)?;
                merge(&inner, false)?;
            } else if seal_due {
                seal(&inner)?;
            }
            Ok(())
        })();
        inner.pressure.1.notify_all();
        if let Err(e) = r {
            fail_inner(&inner, &e);
            return;
        }
    }
}

#[cfg(test)]
thread_local! {
    // One-shot rendezvous on this writer thread, after observing a cold miss.
    static BEFORE_COLD_SCAN: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    static AFTER_SEAL_CUT: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

// Catalog segments (HWCAT001; legacy CDBCAT01 on read) have no on-disk label index. Scan the
// immutable prefix once per batch with cold misses, outside the gate. Retain only request
// positions and their IDs.
fn lookup_cold_series<F: Fs + Clone + 'static>(
    inner: &Inner<F>,
    catalogs: &[CatalogEntry],
    head: &Head,
    batch: &Batch<'_>,
    hashes: &[u64],
) -> Result<Vec<Option<u64>>> {
    let mut misses: HashMap<u64, Vec<usize>> = HashMap::new();
    for (i, (s, &hash)) in batch.series.iter().zip(hashes).enumerate() {
        let labels = &batch.labels[s.labels.0 as usize..s.labels.1 as usize];
        if !s.is_empty() && head.get(labels, hash).is_none() {
            misses.entry(hash).or_default().push(i);
        }
    }
    if misses.is_empty() {
        return Ok(Vec::new());
    }
    #[cfg(test)]
    if let Some(hook) = BEFORE_COLD_SCAN.take() {
        hook();
    }
    let mut ids = vec![None; batch.series.len()];
    for c in catalogs {
        let path = inner.data.join(cat_name(c.seq));
        let file = inner
            .fs
            .open(&path, Open::READ)
            .map_err(|e| Error::io(format!("open {}", path.display()), e))?;
        let n = catalog::read_all(&file, c.size, |id, stored| {
            if let Some(positions) = misses.get(&labels::hash(stored.iter().copied())) {
                for &i in positions {
                    let (lo, hi) = batch.series[i].labels;
                    if &batch.labels[lo as usize..hi as usize] != stored {
                        continue;
                    }
                    if ids[i].replace(id).is_some() {
                        return Err(Error::corrupt(
                            "duplicate catalog definition for requested labels",
                        ));
                    }
                }
            }
            Ok(())
        })?;
        if n != c.n_series {
            return Err(Error::corrupt(
                "catalog series count does not match the manifest",
            ));
        }
    }
    Ok(ids)
}

fn seal<F: Fs + Clone + 'static>(inner: &Inner<F>) -> Result<bool> {
    let _seal = inner.seal_lock.lock();
    let (rows, head, new_series, cut, next_local, stream_epoch, replica_receipts) = {
        let mut active = inner.gate.write();
        let mut blocks = Vec::new();
        for s in &inner.staging {
            let mut shard = s.lock();
            shard.freeze();
            blocks.append(&mut shard.frozen);
        }
        inner.staged.store(0, Ordering::Relaxed);
        inner.staged_mixed_bytes.store(0, Ordering::Relaxed);
        let new_series = std::mem::take(active.pending_new.get_mut());
        let cut = inner.wal.next_lsn();
        let next_local = active.head.next_local();
        let rows: Arc<[Arc<Staging>]> = blocks.into();
        let mut st = inner.state.lock();
        st.sealing = Some(rows.clone());
        st.last_seal = Instant::now();
        let receipts = std::mem::take(&mut active.replica.get_mut().pending);
        (
            rows,
            active.head.clone(),
            new_series,
            cut,
            next_local,
            active.stream_epoch,
            receipts,
        )
    };
    if rows.is_empty() && new_series.is_empty() {
        inner.state.lock().sealing = None;
        return Ok(false);
    }
    #[cfg(test)]
    if let Some(hook) = AFTER_SEAL_CUT.take() {
        hook();
    }
    let gen = inner.state.lock().next_gen;
    let mut sorted = Staging {
        floats: Vec::with_capacity(rows.iter().map(|block| block.floats.len()).sum()),
        typed: Vec::with_capacity(rows.iter().map(|block| block.typed.len()).sum()),
    };
    for block in rows.iter() {
        sorted.floats.extend_from_slice(&block.floats);
        sorted.typed.extend_from_slice(&block.typed);
    }
    let (parts, bytes) = build_staging_parts::<F::File>(sorted, gen)?;
    let mg = Arc::new(MemGen {
        gen,
        cut,
        stream_epoch,
        replica_receipts,
        next_local,
        head,
        parts,
        new_series,
        bytes,
    });
    let mut st = inner.state.lock();
    st.next_gen = gen + 1;
    st.mem_bytes += bytes;
    st.gens.push(mg);
    st.sealing = None;
    Ok(true)
}

/// Sorts rows and encodes one in-memory part per UTC day; for equal (series, timestamp) the row
/// with the highest LSN wins.
type DayParts<Fl> = Vec<(i32, Arc<Part<Fl>>)>;

fn build_staging_parts<Fl: File>(mut rows: Staging, gen: u64) -> Result<(DayParts<Fl>, usize)> {
    if rows.typed.is_empty() {
        return build_gen_parts(&mut rows.floats, gen, PartBuilder::add_run);
    }
    rows.typed.extend(rows.floats.into_iter().map(|r| Row {
        sid: r.sid,
        ts: r.ts,
        lsn: r.lsn,
        value: StoredValue::from(r.value),
    }));
    build_gen_parts(&mut rows.typed, gen, PartBuilder::add_typed_run)
}

fn build_gen_parts<Fl: File, V: Clone>(
    sorted: &mut [Row<V>],
    gen: u64,
    add: impl Fn(&mut PartBuilder, &mut Vec<u8>, u64, &[i64], &[V]) -> Result<()>,
) -> Result<(DayParts<Fl>, usize)> {
    sorted.sort_unstable_by_key(|r| (day_of(r.ts), r.sid, r.ts, r.lsn));
    let mut parts: Vec<(i32, Arc<Part<Fl>>)> = Vec::new();
    let mut bytes = 0usize;
    let mut i = 0;
    let (mut ts, mut vals) = (Vec::new(), Vec::new());
    while i < sorted.len() {
        let day = day_of(sorted[i].ts);
        let mut sink: Vec<u8> = Vec::new();
        let mut b = PartBuilder::new(day, gen, gen, 1);
        while i < sorted.len() && day_of(sorted[i].ts) == day {
            let sid = sorted[i].sid;
            ts.clear();
            vals.clear();
            while i < sorted.len() && sorted[i].sid == sid && day_of(sorted[i].ts) == day {
                if i + 1 < sorted.len()
                    && sorted[i + 1].sid == sid
                    && sorted[i + 1].ts == sorted[i].ts
                {
                    i += 1;
                    continue;
                }
                ts.push(sorted[i].ts);
                vals.push(sorted[i].value.clone());
                i += 1;
            }
            add(&mut b, &mut sink, sid, &ts, &vals)?;
        }
        b.finish(&mut sink)?;
        bytes += sink.len();
        parts.push((day, Arc::new(Part::from_mem(sink)?)));
    }
    Ok((parts, bytes))
}

fn alloc_seq<Fl: File>(st: &mut State<Fl>) -> u64 {
    let s = st.manifest.next_file_seq;
    st.manifest.next_file_seq += 1;
    s
}

/// Writes the manifest atomically; caller holds ckpt_lock.
fn publish<F: Fs + Clone + 'static>(inner: &Inner<F>, m: &Manifest) -> Result<()> {
    atomic_replace(
        &inner.fs,
        &inner.root.join("MANIFEST.tmp"),
        &inner.root.join("MANIFEST"),
        &m.encode(),
    )
    .map_err(|e| Error::io("publish MANIFEST", e))
}

fn checkpoint<F: Fs + Clone + 'static>(inner: &Inner<F>) -> Result<bool> {
    let _ck = inner.ckpt_lock.lock();
    check_ok(inner)?;
    let r = checkpoint_locked(inner);
    if let Err(e) = &r {
        fail_inner(inner, e);
    }
    r
}

fn checkpoint_locked<F: Fs + Clone + 'static>(inner: &Inner<F>) -> Result<bool> {
    seal(inner)?;
    let gens: Vec<Arc<MemGen<F::File>>> = inner.state.lock().gens.clone();
    let Some(last) = gens.last().cloned() else {
        return Ok(false);
    };
    let cut = last.cut;
    // The manifest may only claim a cut that the WAL has durably reached, so the WAL stays
    // contiguous with it.
    if cut > 0 {
        inner.wal.wait_durable(cut - 1)?;
    }
    let fs = &inner.fs;
    let io = |what: &str, e| Error::io(what.to_string(), e);
    // One disk part per day.
    let mut by_day: BTreeMap<i32, Vec<Arc<Part<F::File>>>> = BTreeMap::new();
    for g in &gens {
        for (day, p) in &g.parts {
            by_day.entry(*day).or_default().push(p.clone());
        }
    }
    let mut new_parts: Vec<(i32, Arc<Part<F::File>>)> = Vec::new();
    let mut new_entries: Vec<PartEntry> = Vec::new();
    let (gen_lo, gen_hi) = (gens[0].gen, last.gen);
    for (day, inputs) in &by_day {
        let seq = alloc_seq(&mut inner.state.lock());
        let path = inner.data.join(part_name(seq));
        let file = fs
            .open(&path, Open::NEW)
            .map_err(|e| io("create part", e))?;
        let mut sink = FileSink::new(&file);
        let mut b = PartBuilder::new(*day, gen_lo, gen_hi, inner.cfg.zstd_level);
        merge_into(inputs, &mut b, &mut sink)?;
        let (meta, size) = b.finish(&mut sink)?;
        sink.flush()?;
        file.sync_all().map_err(|e| io("sync part", e))?;
        new_entries.push(PartEntry {
            seq,
            day: *day,
            gen_lo,
            gen_hi,
            size,
            n_samples: meta.n_samples,
        });
        new_parts.push((
            *day,
            Arc::new(Part {
                meta,
                size,
                seq: Some(seq),
                data: PartData::File(file),
            }),
        ));
    }
    // Catalog segment with every series created in these generations.
    let mut cat_entry = None;
    if gens.iter().any(|g| !g.new_series.is_empty()) {
        let seq = alloc_seq(&mut inner.state.lock());
        let path = inner.data.join(cat_name(seq));
        let file = fs
            .open(&path, Open::NEW)
            .map_err(|e| io("create catalog", e))?;
        let mut w = CatalogWriter::new(&file, inner.cfg.zstd_level)?;
        let mut l = Vec::new();
        for g in &gens {
            for &hr in &g.new_series {
                l.clear();
                g.head.labels(hr, &mut l);
                w.add(g.head.record(hr).series_id, &l)?;
            }
        }
        let (size, n) = w.finish()?;
        file.sync_all().map_err(|e| io("sync catalog", e))?;
        cat_entry = Some(CatalogEntry {
            seq,
            size,
            n_series: n,
        });
    }
    fs.sync_dir(&inner.data)
        .map_err(|e| io("sync data dir", e))?;
    let mut m = inner.state.lock().manifest.clone();
    m.checkpoint += 1;
    m.replay_from = cut;
    m.stream_epoch = last.stream_epoch;
    if let Some(receipt_cut) = &mut m.replica_receipt_cut {
        receipt_cut.append(
            fs,
            &inner.data,
            m.replica_enrollment.unwrap(),
            gens.iter().flat_map(|g| g.replica_receipts.iter().copied()),
        )?;
    } else {
        for g in &gens {
            m.replica_receipts.extend_from_slice(&g.replica_receipts);
        }
    }
    m.next_gen = gen_hi + 1;
    m.next_local = m.next_local.max(last.next_local);
    m.parts.extend(new_entries);
    m.parts.sort_by_key(|p| (p.day, p.gen_lo));
    m.catalogs.extend(cat_entry);
    publish(inner, &m)?;
    {
        let mut st = inner.state.lock();
        st.manifest.checkpoint = m.checkpoint;
        st.manifest.replay_from = m.replay_from;
        st.manifest.stream_epoch = m.stream_epoch;
        st.manifest.replica_receipts = m.replica_receipts;
        st.manifest.replica_receipt_cut = m.replica_receipt_cut;
        st.manifest.next_gen = m.next_gen;
        st.manifest.next_local = m.next_local;
        st.manifest.parts = m.parts.clone();
        st.manifest.catalogs = m.catalogs.clone();
        let n = gens.len();
        let freed: usize = st.gens[..n].iter().map(|g| g.bytes).sum();
        st.gens.drain(..n);
        st.mem_bytes -= freed;
        for (day, p) in new_parts {
            Arc::make_mut(&mut st.disk).entry(day).or_default().push(p);
        }
        st.last_ckpt = Instant::now();
    }
    inner.wal.reclaim_checkpointed_segments(cut)?;
    Ok(true)
}

/// Chooses a contiguous window of parts to merge (indices), or None.
fn pick_window(sizes: &[u64], max_parts: usize, full: bool) -> Option<(usize, usize)> {
    let n = sizes.len();
    if n < 2 || (!full && n <= max_parts) {
        return None;
    }
    if full {
        return Some((0, n));
    }
    let mut best: Option<(f64, usize, usize)> = None;
    for i in 0..n {
        for len in 2..=16.min(n - i) {
            let w = &sizes[i..i + len];
            let sum: u64 = w.iter().sum();
            let max = *w.iter().max().unwrap();
            let score = sum as f64 / max.max(1) as f64;
            if best.is_none_or(|(s, _, l)| score > s || (score == s && len > l)) {
                best = Some((score, i, len));
            }
        }
    }
    best.map(|(_, i, len)| (i, i + len))
}

fn check_ok<F: Fs + Clone + 'static>(inner: &Inner<F>) -> Result<()> {
    match &*inner.failed.lock() {
        Some(f) => Err(Error::Failed(f.clone())),
        None => Ok(()),
    }
}

fn merge<F: Fs + Clone + 'static>(inner: &Inner<F>, full: bool) -> Result<usize> {
    let _ck = inner.ckpt_lock.lock();
    check_ok(inner)?;
    let r = merge_locked(inner, full);
    if let Err(e) = &r {
        fail_inner(inner, e);
    }
    r
}

fn merge_locked<F: Fs + Clone + 'static>(inner: &Inner<F>, full: bool) -> Result<usize> {
    let mut merges = 0;
    let days: Vec<i32> = inner.state.lock().disk.keys().copied().collect();
    for day in days {
        loop {
            let parts: Vec<Arc<Part<F::File>>> = inner
                .state
                .lock()
                .disk
                .get(&day)
                .cloned()
                .unwrap_or_default();
            // Retain every inherited part so its coverage remains independently verifiable.
            let first = inner.history.as_ref().map_or(0, |h| {
                parts.partition_point(|p| p.meta.gen_hi < h.seed.next_generation())
            });
            let sizes: Vec<u64> = parts[first..].iter().map(|p| p.size).collect();
            let Some((a, b)) = pick_window(&sizes, inner.cfg.max_parts_per_day, full) else {
                break;
            };
            let (a, b) = (first + a, first + b);
            let inputs = &parts[a..b];
            let (gen_lo, gen_hi) = (inputs[0].meta.gen_lo, inputs[inputs.len() - 1].meta.gen_hi);
            let seq = alloc_seq(&mut inner.state.lock());
            let path = inner.data.join(part_name(seq));
            let io = |what: &str, e| Error::io(what.to_string(), e);
            let file = inner
                .fs
                .open(&path, Open::NEW)
                .map_err(|e| io("create merged part", e))?;
            let mut sink = FileSink::new(&file);
            let mut builder = PartBuilder::new(day, gen_lo, gen_hi, inner.cfg.zstd_level.max(3));
            merge_into(inputs, &mut builder, &mut sink)?;
            let (meta, size) = builder.finish(&mut sink)?;
            sink.flush()?;
            file.sync_all().map_err(|e| io("sync merged part", e))?;
            inner
                .fs
                .sync_dir(&inner.data)
                .map_err(|e| io("sync data dir", e))?;
            let input_seqs: Vec<u64> = inputs.iter().map(|p| p.seq.expect("disk part")).collect();
            let mut m = inner.state.lock().manifest.clone();
            m.parts.retain(|p| !input_seqs.contains(&p.seq));
            m.parts.push(PartEntry {
                seq,
                day,
                gen_lo,
                gen_hi,
                size,
                n_samples: meta.n_samples,
            });
            m.parts.sort_by_key(|p| (p.day, p.gen_lo));
            publish(inner, &m)?;
            {
                let mut st = inner.state.lock();
                st.manifest.parts = m.parts.clone();
                let v = Arc::make_mut(&mut st.disk).get_mut(&day).unwrap();
                v.splice(
                    a..b,
                    [Arc::new(Part {
                        meta,
                        size,
                        seq: Some(seq),
                        data: PartData::File(file),
                    })],
                );
            }
            // Inputs are unreferenced now; open handles held by readers keep their inodes.
            for s in input_seqs {
                inner
                    .fs
                    .unlink(&inner.data.join(part_name(s)))
                    .map_err(|e| io("remove merged input", e))?;
            }
            inner
                .fs
                .sync_dir(&inner.data)
                .map_err(|e| io("sync data dir", e))?;
            merges += 1;
        }
    }
    Ok(merges)
}

#[cfg(test)]
mod tests;
