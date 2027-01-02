// SPDX-License-Identifier: Apache-2.0
//! Immutable time indexes. This encoding is private to RAM and rebuildable scratch.
//! Part and manifest codecs still validate and encode the original logical entries.
use super::{SeriesId, SeriesTimeBounds, TimeRange};
use hourwing_faultfs::{PageFile, PageKind, PageWriter, SharedPageBatch};
use std::collections::HashSet;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

// At most 192 KiB of deltas per block even for full-width IDs and times.
const ROWS: usize = 8192;
// Full blocks preceding the tail carry a fixed-size directory record. On the
// heap it holds the ID base, the two time bases and the three column widths.
// On scratch the ID base (also in the fences) gives way to the payload offset.
// Both representations charge exactly the same number of packed bytes.
const RECORD: usize = 3 * 8 + 3;
// Cold positional reads fetch 16 KiB chunks (one Apple Silicon host page) so
// scans and ascending lookups amortize pread syscalls without pinning mmaps.
const COLD_SCAN_CHUNK_BYTES: usize = 16 << 10;
// Stack-allocated window for single-point cold `contains_id` probes (0 heap allocs).
const COLD_POINT_WINDOW_BYTES: usize = 4 << 10;

#[inline]
fn use_cold_copy_at(file: &PageFile) -> bool {
    file.has_backing_fd() && !file.is_mapping_touched()
}

#[inline]
fn cold_copy_at(file: &PageFile, offset: usize, out: &mut [u8]) {
    #[cfg(test)]
    tests::PAGE_READS.set(tests::PAGE_READS.get() + 1);
    file.copy_at(offset, out);
}

/// Summary of one scratch [`PageFile`] backing referenced by a [`SeriesTimeIndex`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BoundsPageBacking {
    /// Stable process-local identity for deduplicating references to the same
    /// underlying FD (`backing_id` when FD-backed, or mapping pointer when uncaptured).
    pub group_key: u64,
    /// Stable process-local identity for one [`PageFile`] mapping subrange.
    pub mapping_key: usize,
    /// Logical mapped bytes of this subrange mapping (`PageFile::len()`).
    pub mapped_bytes: usize,
    /// Whether this mapping currently retains a private backing descriptor.
    pub has_backing_fd: bool,
    /// Live logical subranges sharing this backing FD (`0` if uncaptured).
    pub live_subranges: usize,
    /// Total logical subranges originally sealed into this backing FD (`0` if uncaptured).
    pub total_subranges: usize,
}

impl BoundsPageBacking {
    fn from_page_file(file: &Arc<PageFile>) -> Self {
        let mapping_key = Arc::as_ptr(file) as usize;
        let group_key = match file.backing_id() {
            Some(id) => (id << 1) | 1,
            None => (mapping_key as u64) << 1,
        };
        Self {
            group_key,
            mapping_key,
            mapped_bytes: file.len(),
            has_backing_fd: file.has_backing_fd(),
            live_subranges: file.backing_live_subranges(),
            total_subranges: file.backing_total_subranges(),
        }
    }
}

/// Per-slot `[min_local, max_local]` zone map over [`SeriesId`]s, sorted by slot.
///
/// Within each slot, `SeriesId::local()` is monotonically allocated, so disjoint
/// per-slot ranges soundly exclude out-of-window label generations while any
/// returning old ID present in a pinned part or staging widens its slot range.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlotLocalBounds {
    entries: Vec<(u16, u64, u64)>,
}

impl SlotLocalBounds {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub fn heap_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<(u16, u64, u64)>()
    }

    #[inline]
    pub fn next_growth_bytes(&self, id: SeriesId) -> usize {
        if self.entries.len() < self.entries.capacity() {
            return 0;
        }
        let slot = id.slot().0;
        if self
            .entries
            .binary_search_by_key(&slot, |&(s, _, _)| s)
            .is_ok()
        {
            return 0;
        }
        let next_cap = if self.entries.capacity() == 0 {
            1
        } else {
            (self.entries.capacity() * 2).max(4)
        };
        next_cap * size_of::<(u16, u64, u64)>()
    }

    pub fn shrink_to_fit(&mut self) {
        self.entries.shrink_to_fit();
    }

    #[inline]
    pub fn record(&mut self, id: SeriesId) {
        let slot = id.slot().0;
        let local = id.local();
        match self.entries.binary_search_by_key(&slot, |&(s, _, _)| s) {
            Ok(pos) => {
                let entry = &mut self.entries[pos];
                if local < entry.1 {
                    entry.1 = local;
                }
                if local > entry.2 {
                    entry.2 = local;
                }
            }
            Err(pos) => {
                if self.entries.capacity() == 0 {
                    self.entries.reserve_exact(1);
                }
                self.entries.insert(pos, (slot, local, local));
            }
        }
    }

    /// Fast path when feeding `SeriesId`s in ascending `(slot, local)` order.
    #[inline]
    pub fn record_sorted(&mut self, id: SeriesId) {
        let slot = id.slot().0;
        let local = id.local();
        if let Some(last) = self.entries.last_mut() {
            if last.0 == slot {
                if local < last.1 {
                    last.1 = local;
                }
                if local > last.2 {
                    last.2 = local;
                }
                return;
            }
            if slot > last.0 {
                self.entries.push((slot, local, local));
                return;
            }
        } else {
            self.entries.push((slot, local, local));
            return;
        }
        self.record(id);
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.entries.is_empty() {
            return;
        }
        if self.entries.is_empty() {
            self.entries.extend_from_slice(&other.entries);
            return;
        }
        let mut merged = Vec::with_capacity(self.entries.len().max(other.entries.len()));
        let (mut i, mut j) = (0, 0);
        while i < self.entries.len() && j < other.entries.len() {
            let a = self.entries[i];
            let b = other.entries[j];
            if a.0 < b.0 {
                merged.push(a);
                i += 1;
            } else if b.0 < a.0 {
                merged.push(b);
                j += 1;
            } else {
                merged.push((a.0, a.1.min(b.1), a.2.max(b.2)));
                i += 1;
                j += 1;
            }
        }
        merged.extend_from_slice(&self.entries[i..]);
        merged.extend_from_slice(&other.entries[j..]);
        self.entries = merged;
    }

    /// Whether any slot's `[min_local, max_local]` interval overlaps `other`.
    #[inline]
    pub fn overlaps(&self, other: &Self) -> bool {
        let (mut i, mut j) = (0, 0);
        while i < self.entries.len() && j < other.entries.len() {
            let a = self.entries[i];
            let b = other.entries[j];
            if a.0 < b.0 {
                i += 1;
            } else if b.0 < a.0 {
                j += 1;
            } else {
                if a.1 <= b.2 && b.1 <= a.2 {
                    return true;
                }
                i += 1;
                j += 1;
            }
        }
        false
    }

    #[inline]
    pub fn may_contain(&self, id: SeriesId) -> bool {
        let slot = id.slot().0;
        let local = id.local();
        self.entries
            .binary_search_by_key(&slot, |&(s, _, _)| s)
            .ok()
            .is_some_and(|pos| {
                let (_, lo, hi) = self.entries[pos];
                lo <= local && local <= hi
            })
    }
}

/// Sorted per-series time bounds, shared by catalog generations. Empty indexes
/// and constant columns need no encoded payload.
#[derive(Clone, Default)]
pub struct SeriesTimeIndex {
    len: usize,
    // Empty V2 projections allocate nothing. All generations share the byte count.
    data: Option<Arc<IndexData>>,
}

// Keep the Arc target small, including when only a cache stamp survives.
pub(super) struct IndexData(Contents);

enum Contents {
    Single(SeriesTimeBounds),
    Packed(Packed),
}

struct Packed {
    tail: Box<Block>,
    prefix: Option<Box<Prefix>>,
    heap_bytes: AtomicUsize,
}

// The single-block layout still uses just the index Arc, one block and the
// packed bytes. The optional prefix replaces a word in the old Arc target.
struct Block {
    header: Header,
    storage: RwLock<Storage>,
}

struct Prefix {
    packed_bytes: usize,
    fences: Fences,
    sources: RwLock<Sources>,
    pending: AtomicUsize,
    source_bytes: AtomicUsize,
}

// Bulk operations only clone or exchange an Arc under the prefix lock.
// Pending blocks publish independently. The fold runs outside that lock.
#[derive(Clone)]
enum Sources {
    Pending(Arc<[RwLock<Storage>]>),
    Contiguous(Storage),
    Split(Arc<[Run<Storage>]>),
}

struct Run<T> {
    first: usize,
    source: T,
}

// Adjacent records in one image share a pin after the last install.
fn run_for<T>(runs: &[Run<T>], block: usize) -> usize {
    if runs.get(block).is_some_and(|run| run.first == block) {
        block
    } else {
        runs.partition_point(|run| run.first <= block) - 1
    }
}

// Exact block fences keep gap misses and bitmap endpoint hits off scratch.
// Only elide a fence when both endpoints can be reconstructed exactly.
enum Fences {
    Regular { first: u64, step: u64, span: u64 },
    Explicit(Box<[[u64; 2]]>),
}

impl Fences {
    fn new(bounds: Vec<[u64; 2]>) -> Self {
        let [first, end] = bounds[0];
        let span = end - first;
        let step = bounds.get(1).map_or(0, |pair| pair[0].wrapping_sub(first));
        if bounds.iter().enumerate().all(|(i, &[lo, hi])| {
            step.checked_mul(i as u64)
                .and_then(|d| first.checked_add(d))
                == Some(lo)
                && hi - lo == span
        }) {
            Self::Regular { first, step, span }
        } else {
            Self::Explicit(bounds.into_boxed_slice())
        }
    }

    fn at(&self, i: usize) -> [u64; 2] {
        match self {
            Self::Regular { first, step, span } => {
                let lo = *first + *step * i as u64;
                [lo, lo + *span]
            }
            Self::Explicit(bounds) => bounds[i],
        }
    }

    fn candidate(&self, id: u64, count: usize) -> Option<(usize, [u64; 2])> {
        let i = match self {
            Self::Regular { first, step, .. } => {
                // A single prefix block has step zero. Clamp in u64 before
                // narrowing so high IDs cannot wrap into an earlier block.
                let last = (count - 1) as u64;
                id.checked_sub(*first)?
                    .checked_div(*step)
                    .unwrap_or(last)
                    .min(last) as usize
            }
            Self::Explicit(bounds) => bounds
                .partition_point(|pair| pair[0] <= id)
                .checked_sub(1)?,
        };
        let bounds = self.at(i);
        (id <= bounds[1]).then_some((i, bounds))
    }

    fn extra_bytes(&self) -> usize {
        match self {
            Self::Regular { .. } => 0,
            Self::Explicit(bounds) => size_of_val(&**bounds),
        }
    }
}

#[derive(Clone, Copy)]
struct Header {
    base: [u64; 3],
    max_id: u64,
    width: [u8; 3],
}

#[derive(Clone)]
enum Storage {
    Heap(Arc<[u8]>),
    Paged(Arc<PageFile>, usize),
    // A zero-stride tail or malformed all-constant input. No empty Arc.
    Constant([u64; 2]),
}

fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().expect("bounds word"))
}

impl Storage {
    fn heap(&self) -> Option<&Arc<[u8]>> {
        match self {
            Self::Heap(bytes) => Some(bytes),
            _ => None,
        }
    }

    fn heap_bytes(&self) -> usize {
        self.heap().map_or(0, |bytes| bytes.len())
    }

    fn pin(&self) -> Pin {
        match self {
            Self::Heap(bytes) => Pin::Heap(bytes.clone()),
            Self::Paged(file, offset) => Pin::Paged(file.as_ref().clone(), *offset),
            Self::Constant(times) => Pin::Constant(*times),
        }
    }
}

fn columns(row: SeriesTimeBounds) -> [u64; 3] {
    // Bias signed times into unsigned order, preserving even MIN..=MAX.
    [
        row.series_id.0,
        row.time_range.min_ts as u64 ^ (1 << 63),
        row.time_range.max_ts as u64 ^ (1 << 63),
    ]
}

impl Header {
    fn stride(&self) -> usize {
        self.width.iter().copied().sum::<u8>() as usize
    }

    fn pack(rows: &[SeriesTimeBounds], prefix: bool) -> (Self, Storage) {
        let mut base = columns(rows[0]);
        let mut high = base;
        for &row in &rows[1..] {
            let values = columns(row);
            for i in 0..3 {
                base[i] = base[i].min(values[i]);
                high[i] = high[i].max(values[i]);
            }
        }
        // A constant column takes no payload. No assumption about sorting or
        // min <= max here: malformed input must still reach the codec checks.
        let width: [u8; 3] = std::array::from_fn(|i| {
            (u64::BITS - (high[i] - base[i]).leading_zeros()).div_ceil(8) as u8
        });
        let header = Self {
            base,
            max_id: high[0],
            width,
        };
        let stride = header.stride();
        if stride == 0 {
            return (header, Storage::Constant([base[1], base[2]]));
        }
        let mut bytes = Vec::with_capacity(stride * rows.len() + if prefix { RECORD } else { 0 });
        if prefix {
            for value in base {
                bytes.extend_from_slice(&value.to_le_bytes());
            }
            bytes.extend_from_slice(&width);
        }
        for &row in rows {
            for (i, value) in columns(row).into_iter().enumerate() {
                bytes.extend_from_slice(&(value - base[i]).to_le_bytes()[..width[i] as usize]);
            }
        }
        (header, Storage::Heap(bytes.into()))
    }

    fn from_record(record: &[u8], [lo, hi]: [u64; 2]) -> Self {
        Self {
            base: [lo, word(&record[8..]), word(&record[16..])],
            max_id: hi,
            width: record[24..RECORD].try_into().expect("bounds widths"),
        }
    }

    // Bitmap operations only need the first column.
    fn raw_id(&self, bytes: &[u8], row: usize) -> u64 {
        let pos = row * self.stride();
        let width = self.width[0] as usize;
        let mut raw = [0; 8];
        raw[..width].copy_from_slice(&bytes[pos..pos + width]);
        self.base[0] + u64::from_le_bytes(raw)
    }

    fn raw_id_cold(&self, file: &PageFile, body_offset: usize, row: usize) -> u64 {
        let width = self.width[0] as usize;
        if width == 0 {
            return self.base[0];
        }
        let pos = body_offset + row * self.stride();
        let mut raw = [0u8; 8];
        cold_copy_at(file, pos, &mut raw[..width]);
        self.base[0] + u64::from_le_bytes(raw)
    }

    fn constant_time_range(&self) -> TimeRange {
        TimeRange {
            min_ts: (self.base[1] ^ (1 << 63)) as i64,
            max_ts: (self.base[2] ^ (1 << 63)) as i64,
        }
    }

    fn find_id(&self, bytes: &[u8], count: usize, id: SeriesId) -> Option<usize> {
        let (mut lo, mut hi) = (0, count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.raw_id(bytes, mid).cmp(&id.0) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    fn read(&self, bytes: &[u8], row: usize) -> SeriesTimeBounds {
        let mut pos = row * self.stride();
        let mut values = self.base;
        for (value, width) in values.iter_mut().zip(self.width) {
            let end = pos + width as usize;
            let mut raw = [0u8; 8];
            raw[..width as usize].copy_from_slice(&bytes[pos..end]);
            *value += u64::from_le_bytes(raw);
            pos = end;
        }
        SeriesTimeBounds {
            series_id: SeriesId(values[0]),
            time_range: TimeRange {
                min_ts: (values[1] ^ (1 << 63)) as i64,
                max_ts: (values[2] ^ (1 << 63)) as i64,
            },
        }
    }
}

impl Packed {
    fn new(rows: &[SeriesTimeBounds]) -> Self {
        let tail_start = (rows.len() - 1) / ROWS * ROWS;
        let (header, storage) = Header::pack(&rows[tail_start..], false);
        let mut total = storage.heap_bytes();
        let prefix = (tail_start != 0).then(|| {
            let mut bounds = Vec::with_capacity(tail_start / ROWS);
            let mut entries = Vec::with_capacity(tail_start / ROWS);
            let mut pending = 0;
            let mut packed_bytes = 0;
            for chunk in rows[..tail_start].chunks_exact(ROWS) {
                let (header, source) = Header::pack(chunk, true);
                bounds.push([header.base[0], header.max_id]);
                packed_bytes += source.heap_bytes();
                pending += usize::from(source.heap().is_some());
                entries.push(RwLock::new(source));
            }
            total += packed_bytes;
            Box::new(Prefix {
                packed_bytes,
                fences: Fences::new(bounds),
                pending: AtomicUsize::new(pending),
                source_bytes: AtomicUsize::new(size_of_val(entries.as_slice())),
                sources: RwLock::new(Sources::Pending(entries.into())),
            })
        });
        Self {
            heap_bytes: AtomicUsize::new(total),
            tail: Box::new(Block {
                header,
                storage: RwLock::new(storage),
            }),
            prefix,
        }
    }

    fn header_bytes(&self) -> usize {
        size_of::<Block>()
            + self.prefix.as_ref().map_or(0, |prefix| {
                size_of::<Prefix>()
                    + prefix.fences.extra_bytes()
                    + prefix.source_bytes.load(Ordering::Relaxed)
            })
    }

    // None addresses the tail. The second argument is the block's position
    // within a contiguous directory run, zero for all unpaged blocks.
    fn with_storage<T>(&self, block: Option<usize>, f: impl FnOnce(&Storage, usize) -> T) -> T {
        if let Some(i) = block {
            let prefix = self.prefix.as_ref().expect("bounds prefix");
            let sources = prefix.sources.read().expect("bounds lock poisoned");
            match &*sources {
                Sources::Pending(slots) => {
                    let slot = slots[i].read().expect("bounds lock poisoned");
                    f(&slot, 0)
                }
                Sources::Contiguous(source) => f(source, i),
                Sources::Split(runs) => {
                    let run = &runs[run_for(runs, i)];
                    f(&run.source, i - run.first)
                }
            }
        } else {
            f(&self.tail.storage.read().expect("bounds lock poisoned"), 0)
        }
    }
}

impl From<Vec<SeriesTimeBounds>> for SeriesTimeIndex {
    fn from(rows: Vec<SeriesTimeBounds>) -> Self {
        let contents = match rows.as_slice() {
            [] => return Self::default(),
            [row] => Contents::Single(*row),
            _ => Contents::Packed(Packed::new(&rows)),
        };
        Self {
            len: rows.len(),
            data: Some(Arc::new(IndexData(contents))),
        }
    }
}

impl fmt::Debug for SeriesTimeIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeriesTimeIndex")
            .field("len", &self.len)
            .finish()
    }
}

impl PartialEq for SeriesTimeIndex {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && (self.shares_storage(other) || self.iter().eq(other.iter()))
    }
}

impl Eq for SeriesTimeIndex {}

impl SeriesTimeIndex {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn packed(&self) -> Option<&Packed> {
        match &self.data.as_ref()?.0 {
            Contents::Single(_) => None,
            Contents::Packed(packed) => Some(packed),
        }
    }

    pub(super) fn shares_storage(&self, other: &Self) -> bool {
        match (&self.data, &other.data) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        }
    }

    // Identify the stable owner, not the block payloads replaced during paging.
    pub(super) fn weak_data(&self) -> Weak<IndexData> {
        self.data.as_ref().map_or_else(Weak::new, Arc::downgrade)
    }

    fn tail(&self) -> Header {
        match &self.data.as_ref().expect("nonempty bounds").0 {
            Contents::Single(row) => Header {
                base: columns(*row),
                max_id: row.series_id.0,
                width: [0; 3],
            },
            Contents::Packed(packed) => packed.tail.header,
        }
    }

    fn prefix(&self) -> &Prefix {
        self.packed()
            .and_then(|p| p.prefix.as_deref())
            .expect("bounds prefix")
    }

    fn prefix_block(&self, i: usize) -> Option<usize> {
        assert!(i < self.block_count());
        (i + 1 < self.block_count()).then_some(i)
    }

    // Reject gaps and out-of-range IDs without pinning a scratch mapping.
    fn block_for(&self, id: SeriesId) -> Option<(usize, [u64; 2])> {
        let last = self.block_count().checked_sub(1)?;
        let tail = self.tail();
        if id.0 >= tail.base[0] {
            return (id.0 <= tail.max_id).then_some((last, [tail.base[0], tail.max_id]));
        }
        if last == 0 {
            return None;
        }
        self.prefix().fences.candidate(id.0, last)
    }

    pub(super) fn contains_id(&self, id: SeriesId) -> bool {
        let Some((i, bounds)) = self.block_for(id) else {
            return false;
        };
        if bounds.contains(&id.0) {
            return true;
        }
        let block = self.prefix_block(i);
        let (pin, delta) = self
            .packed()
            .expect("nonconstant bounds")
            .with_storage(block, |storage, delta| (storage.pin(), delta));
        let count = (self.len - i * ROWS).min(ROWS);
        if let Pin::Paged(file, start) = &pin {
            if use_cold_copy_at(file) {
                let (header, body_offset) = self.resolve_cold(block, file, *start, delta);
                let stride = header.stride();
                if stride == 0 {
                    return id.0 == header.base[0];
                }
                let rows_per_window = (COLD_POINT_WINDOW_BYTES / stride).max(1);
                let (mut lo, mut hi) = (0usize, count);
                while hi - lo > rows_per_window {
                    let mid = lo + (hi - lo) / 2;
                    match header.raw_id_cold(file, body_offset, mid).cmp(&id.0) {
                        std::cmp::Ordering::Less => lo = mid + 1,
                        std::cmp::Ordering::Greater => hi = mid,
                        std::cmp::Ordering::Equal => return true,
                    }
                }
                if lo >= hi {
                    return false;
                }
                let span_rows = hi - lo;
                let byte_len = span_rows * stride;
                let mut buf = [0u8; COLD_POINT_WINDOW_BYTES];
                cold_copy_at(file, body_offset + lo * stride, &mut buf[..byte_len]);
                return header.find_id(&buf[..byte_len], span_rows, id).is_some();
            }
        }
        let (header, offset) = self.resolve(block, &pin, delta);
        header.find_id(&pin.bytes()[offset..], count, id).is_some()
    }

    pub(super) fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.view().into_ids()
    }

    /// Compute per-slot `[min_local, max_local]` bounds over all IDs in this index.
    pub fn slot_local_bounds(&self) -> SlotLocalBounds {
        let mut bounds = SlotLocalBounds::new();
        self.merge_slot_local_bounds(&mut bounds);
        bounds.shrink_to_fit();
        bounds
    }

    /// Fold all IDs in this index into `out`.
    pub fn merge_slot_local_bounds(&self, out: &mut SlotLocalBounds) {
        let Some(data) = self.data.as_ref() else {
            return;
        };
        match &data.0 {
            Contents::Single(row) => out.record(row.series_id),
            Contents::Packed(_) => {
                if out.is_empty() {
                    for raw in self.ids() {
                        out.record_sorted(SeriesId(raw));
                    }
                } else {
                    let mut local = SlotLocalBounds::new();
                    for raw in self.ids() {
                        local.record_sorted(SeriesId(raw));
                    }
                    out.merge_from(&local);
                }
            }
        }
    }

    pub fn block_count(&self) -> usize {
        self.len.div_ceil(ROWS)
    }

    /// Resident index, block, fence and run headers. Directory records that
    /// move with the packed payload are included in packed_bytes instead.
    /// Excludes Arc control words, allocation overhead and reader-owned views.
    pub fn header_bytes(&self) -> usize {
        if self.is_empty() {
            return 0;
        }
        size_of::<IndexData>() + self.packed().map_or(0, Packed::header_bytes)
    }

    /// Packed payload still owned by this block, excluding snapshots and headers.
    pub fn block_heap_bytes(&self, block: usize) -> usize {
        let block = self.prefix_block(block);
        self.packed().map_or(0, |packed| {
            packed.with_storage(block, |storage, _| storage.heap_bytes())
        })
    }

    /// Logical packed payload across both heap and scratch blocks.
    pub fn packed_bytes(&self) -> usize {
        self.packed().map_or(0, |packed| {
            let tail_rows = (self.len - 1) % ROWS + 1;
            packed.tail.header.stride() * tail_rows
                + packed.prefix.as_ref().map_or(0, |p| p.packed_bytes)
        })
    }

    /// O(1) snapshot of the current backing, excluding detached read pins.
    pub fn heap_bytes(&self) -> usize {
        self.packed()
            .map_or(0, |packed| packed.heap_bytes.load(Ordering::Relaxed))
    }

    /// Visit each distinct [`PageFile`] currently backing this index without faulting pages.
    /// Returns `false` if prefix blocks are still in `Sources::Pending`.
    pub fn visit_paged_backings(&self, mut f: impl FnMut(BoundsPageBacking)) -> bool {
        let Some(packed) = self.packed() else {
            return true;
        };
        let mut seen = [0usize; 8];
        let mut seen_len = 0usize;
        let mut emit = |file: &Arc<PageFile>| {
            let mapping_key = Arc::as_ptr(file) as usize;
            if seen[..seen_len].contains(&mapping_key) {
                return;
            }
            if seen_len < seen.len() {
                seen[seen_len] = mapping_key;
                seen_len += 1;
            }
            f(BoundsPageBacking::from_page_file(file));
        };
        if let Some(prefix) = &packed.prefix {
            let sources = prefix.sources.read().expect("bounds lock poisoned");
            match &*sources {
                Sources::Pending(_) => return false,
                Sources::Contiguous(Storage::Paged(file, _)) => emit(file),
                Sources::Contiguous(_) => {}
                Sources::Split(runs) => {
                    for run in runs.iter() {
                        if let Storage::Paged(file, _) = &run.source {
                            emit(file);
                        }
                    }
                }
            }
        }
        let tail = packed.tail.storage.read().expect("bounds lock poisoned");
        if let Storage::Paged(file, _) = &*tail {
            emit(file);
        }
        true
    }

    /// Capture once per part cursor. No storage lock is held during the scan.
    pub fn view(&self) -> SeriesTimeView<'_> {
        let mut pins = Vec::new();
        if let Some(packed) = self.packed() {
            if let Some(prefix) = &packed.prefix {
                let sources = prefix.sources.read().expect("bounds lock poisoned").clone();
                match sources {
                    Sources::Pending(slots) => {
                        pins.reserve_exact(slots.len() + 1);
                        for (first, slot) in slots.iter().enumerate() {
                            pins.push(Run {
                                first,
                                source: slot.read().expect("bounds lock poisoned").pin(),
                            });
                        }
                    }
                    Sources::Contiguous(source) => {
                        pins.reserve_exact(2);
                        pins.push(Run {
                            first: 0,
                            source: source.pin(),
                        });
                    }
                    Sources::Split(runs) => {
                        pins.reserve_exact(runs.len() + 1);
                        for run in runs.iter() {
                            pins.push(Run {
                                first: run.first,
                                source: run.source.pin(),
                            });
                        }
                    }
                }
            } else {
                pins.reserve_exact(1);
            }
            pins.push(Run {
                first: self.block_count() - 1,
                source: packed
                    .tail
                    .storage
                    .read()
                    .expect("bounds lock poisoned")
                    .pin(),
            });
        }
        SeriesTimeView {
            index: self,
            pins,
            cold_lookup: Mutex::new(None),
        }
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = SeriesTimeBounds> + '_ {
        let view = self.view();
        let mut cursor = None;
        (0..self.len).map(move |i| view.at(i, &mut cursor))
    }

    fn resolve_cold(
        &self,
        block: Option<usize>,
        file: &PageFile,
        start: usize,
        delta: usize,
    ) -> (Header, usize) {
        let Some(i) = block else {
            return (self.tail(), start);
        };
        let mut record = [0u8; RECORD];
        cold_copy_at(file, start + delta * RECORD, &mut record);
        (
            Header::from_record(&record, self.prefix().fences.at(i)),
            word(&record) as usize,
        )
    }

    // Resolve once per block in a scan. The file handle in the catalog never
    // calls as_ref(), even when reading the directory itself.
    fn resolve(&self, block: Option<usize>, pin: &Pin, delta: usize) -> (Header, usize) {
        let Some(i) = block else {
            let offset = match pin {
                Pin::Paged(_, offset) => *offset,
                _ => 0,
            };
            return (self.tail(), offset);
        };
        match pin {
            Pin::Heap(bytes) => {
                let bounds = self.prefix().fences.at(i);
                debug_assert_eq!(word(bytes), bounds[0]);
                (Header::from_record(bytes, bounds), RECORD)
            }
            Pin::Paged(_, start) => {
                let record = &pin.bytes()[*start + delta * RECORD..];
                (
                    Header::from_record(record, self.prefix().fences.at(i)),
                    word(record) as usize,
                )
            }
            Pin::Constant([min, max]) => {
                let bounds = self.prefix().fences.at(i);
                (
                    Header {
                        base: [bounds[0], *min, *max],
                        max_id: bounds[1],
                        width: [0; 3],
                    },
                    0,
                )
            }
        }
    }
}

enum Pin {
    Heap(Arc<[u8]>),
    Paged(PageFile, usize),
    Constant([u64; 2]),
}

impl Pin {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Heap(bytes) => bytes.as_ref(),
            Self::Constant(_) => &[],
            Self::Paged(file, _) => {
                #[cfg(test)]
                tests::PAGE_READS.set(tests::PAGE_READS.get() + 1);
                file.as_ref()
            }
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        // The catalog's handle never calls as_ref(). Only the last reader can
        // release the mapping, and a later view can fault the same bytes back in.
        // Cold positional copy_at readers leave the mapping untouched and skip unpin.
        if let Self::Paged(file, _) = self {
            if file.is_mapping_touched() {
                file.unpin();
            }
        }
    }
}

struct ColdLookupWindow {
    block: usize,
    header: Header,
    body_offset: usize,
    start_row: usize,
    end_row: usize,
    first_id: u64,
    last_id: u64,
    buf: Vec<u8>,
}

/// A read pin for repeated lookups or a full scan, including across a storage swap.
pub struct SeriesTimeView<'a> {
    index: &'a SeriesTimeIndex,
    pins: Vec<Run<Pin>>,
    cold_lookup: Mutex<Option<ColdLookupWindow>>,
}

// A scan needs just one decoded record and at most one 16 KiB cold chunk buffer,
// independent of the index size.
struct Cursor {
    block: usize,
    run: usize,
    header: Header,
    offset: usize,
    cold_paged: bool,
    chunk_start: usize,
    chunk_end: usize,
    cold_buf: Vec<u8>,
}

impl<'a> SeriesTimeView<'a> {
    pub fn len(&self) -> usize {
        self.index.len
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    fn locate(&self, block: usize, cold_buf: Vec<u8>) -> Cursor {
        if self.pins.is_empty() {
            return Cursor {
                block,
                run: 0,
                header: self.index.tail(),
                offset: 0,
                cold_paged: false,
                chunk_start: 0,
                chunk_end: 0,
                cold_buf,
            };
        }
        let run = run_for(&self.pins, block);
        let pin = &self.pins[run];
        if let Pin::Paged(file, start) = &pin.source {
            if use_cold_copy_at(file) {
                let (header, offset) = self.index.resolve_cold(
                    self.index.prefix_block(block),
                    file,
                    *start,
                    block - pin.first,
                );
                return Cursor {
                    block,
                    run,
                    header,
                    offset,
                    cold_paged: true,
                    chunk_start: 0,
                    chunk_end: 0,
                    cold_buf,
                };
            }
        }
        let (header, offset) = self.index.resolve(
            self.index.prefix_block(block),
            &pin.source,
            block - pin.first,
        );
        Cursor {
            block,
            run,
            header,
            offset,
            cold_paged: false,
            chunk_start: 0,
            chunk_end: 0,
            cold_buf,
        }
    }

    fn frame_row<'s, 'c>(
        &'s self,
        i: usize,
        cursor: &'c mut Option<Cursor>,
    ) -> (&'c Header, &'c [u8], usize)
    where
        's: 'c,
    {
        let block = i / ROWS;
        if cursor.as_ref().is_none_or(|c| c.block != block) {
            let reused = cursor.take().map_or_else(Vec::new, |c| c.cold_buf);
            *cursor = Some(self.locate(block, reused));
        }
        let c = cursor.as_mut().expect("bounds cursor");
        let local_row = i % ROWS;
        if c.cold_paged {
            let stride = c.header.stride();
            if stride == 0 {
                return (&c.header, &[], 0);
            }
            if local_row < c.chunk_start || local_row >= c.chunk_end {
                let block_rows = (self.len() - block * ROWS).min(ROWS);
                let rows_per_chunk = (COLD_SCAN_CHUNK_BYTES / stride).max(1);
                let start = local_row;
                let end = (start + rows_per_chunk).min(block_rows);
                let byte_len = (end - start) * stride;
                c.cold_buf.resize(byte_len, 0);
                let Pin::Paged(file, _) = &self.pins[c.run].source else {
                    unreachable!("cold_paged cursor must reference a paged pin");
                };
                cold_copy_at(file, c.offset + start * stride, &mut c.cold_buf[..byte_len]);
                c.chunk_start = start;
                c.chunk_end = end;
            }
            let rel = local_row - c.chunk_start;
            let byte_len = (c.chunk_end - c.chunk_start) * stride;
            return (&c.header, &c.cold_buf[..byte_len], rel);
        }
        let bytes = self
            .pins
            .get(c.run)
            .map_or(&[][..], |pin| &pin.source.bytes()[c.offset..]);
        (&c.header, bytes, local_row)
    }

    fn at(&self, i: usize, cursor: &mut Option<Cursor>) -> SeriesTimeBounds {
        let (header, bytes, row) = self.frame_row(i, cursor);
        header.read(bytes, row)
    }

    pub(super) fn into_ids(self) -> impl Iterator<Item = u64> + 'a {
        let mut cursor = None;
        (0..self.len()).map(move |i| {
            let (header, bytes, row) = self.frame_row(i, &mut cursor);
            header.raw_id(bytes, row)
        })
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = SeriesTimeBounds> + '_ {
        let mut cursor = None;
        (0..self.len()).map(move |i| self.at(i, &mut cursor))
    }

    fn lookup_cold(
        &self,
        block: usize,
        file: &PageFile,
        start: usize,
        delta: usize,
        id: SeriesId,
    ) -> Option<TimeRange> {
        let block_rows = (self.len() - block * ROWS).min(ROWS);
        let mut guard = self
            .cold_lookup
            .lock()
            .expect("bounds lookup cache poisoned");
        let (header, body_offset, mut lo, mut hi, mut buf) = match guard.take() {
            Some(win) if win.block == block => {
                let stride = win.header.stride();
                if stride == 0 {
                    let res =
                        (id.0 == win.header.base[0]).then(|| win.header.constant_time_range());
                    *guard = Some(win);
                    return res;
                }
                if win.start_row < win.end_row {
                    if id.0 >= win.first_id && id.0 <= win.last_id {
                        let count = win.end_row - win.start_row;
                        let bytes = &win.buf[..count * stride];
                        let res = win
                            .header
                            .find_id(bytes, count, id)
                            .map(|rel| win.header.read(bytes, rel).time_range);
                        *guard = Some(win);
                        return res;
                    }
                    if (id.0 > win.last_id && win.end_row == block_rows)
                        || (id.0 < win.first_id && win.start_row == 0)
                    {
                        *guard = Some(win);
                        return None;
                    }
                    let (lo, hi) = if id.0 > win.last_id {
                        (win.end_row, block_rows)
                    } else {
                        (0, win.start_row)
                    };
                    (win.header, win.body_offset, lo, hi, win.buf)
                } else {
                    (win.header, win.body_offset, 0, block_rows, win.buf)
                }
            }
            other => {
                let buf = other.map_or_else(Vec::new, |win| win.buf);
                let (header, body_offset) =
                    self.index
                        .resolve_cold(self.index.prefix_block(block), file, start, delta);
                (header, body_offset, 0, block_rows, buf)
            }
        };
        let stride = header.stride();
        if stride == 0 {
            let res = (id.0 == header.base[0]).then(|| header.constant_time_range());
            *guard = Some(ColdLookupWindow {
                block,
                header,
                body_offset,
                start_row: 0,
                end_row: 0,
                first_id: header.base[0],
                last_id: header.max_id,
                buf,
            });
            return res;
        }
        let rows_per_window = (COLD_SCAN_CHUNK_BYTES / stride).max(1);
        while hi - lo > rows_per_window {
            let mid = lo + (hi - lo) / 2;
            match header.raw_id_cold(file, body_offset, mid).cmp(&id.0) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    lo = mid;
                    hi = (mid + rows_per_window).min(block_rows);
                    break;
                }
            }
        }
        if lo >= hi {
            *guard = Some(ColdLookupWindow {
                block,
                header,
                body_offset,
                start_row: 0,
                end_row: 0,
                first_id: 0,
                last_id: 0,
                buf,
            });
            return None;
        }
        let span_rows = hi - lo;
        let byte_len = span_rows * stride;
        buf.resize(byte_len, 0);
        cold_copy_at(file, body_offset + lo * stride, &mut buf[..byte_len]);
        let bytes = &buf[..byte_len];
        let first_id = header.raw_id(bytes, 0);
        let last_id = header.raw_id(bytes, span_rows - 1);
        let res = header
            .find_id(bytes, span_rows, id)
            .map(|rel| header.read(bytes, rel).time_range);
        *guard = Some(ColdLookupWindow {
            block,
            header,
            body_offset,
            start_row: lo,
            end_row: hi,
            first_id,
            last_id,
            buf,
        });
        res
    }

    pub fn lookup(&self, id: SeriesId) -> Option<TimeRange> {
        let (i, _) = self.index.block_for(id)?;
        if !self.pins.is_empty() {
            let run = run_for(&self.pins, i);
            let pin = &self.pins[run];
            if let Pin::Paged(file, start) = &pin.source {
                if use_cold_copy_at(file) {
                    return self.lookup_cold(i, file, *start, i - pin.first, id);
                }
            }
        }
        let c = self.locate(i, Vec::new());
        let bytes = self
            .pins
            .get(c.run)
            .map_or(&[][..], |pin| &pin.source.bytes()[c.offset..]);
        let row = c
            .header
            .find_id(bytes, (self.len() - i * ROWS).min(ROWS), id)?;
        Some(c.header.read(bytes, row).time_range)
    }
}

impl Prefix {
    // Only the last publisher walks the immutable slots. A stale batch can
    // still hold this array but can no longer match any captured heap Arc.
    // Walk and reclaim outside the prefix lock, without reading scratch.
    fn fold(&self, slots: &[RwLock<Storage>]) {
        let mut runs: Vec<Run<Storage>> = Vec::new();
        for (first, slot) in slots.iter().enumerate() {
            let source = slot.read().expect("bounds lock poisoned");
            if let (Some(prev), Storage::Paged(file, offset)) = (runs.last(), &*source) {
                if let Storage::Paged(old, start) = &prev.source {
                    if Arc::ptr_eq(file, old) && *offset == *start + (first - prev.first) * RECORD {
                        continue;
                    }
                }
            }
            runs.push(Run {
                first,
                source: source.clone(),
            });
        }
        // Most indexes fit one image. The handle fits directly in Sources,
        // so only split images need a separate allocation after publication.
        let (cold, bytes) = if runs.len() == 1 {
            (Sources::Contiguous(runs.pop().expect("one run").source), 0)
        } else {
            let bytes = size_of_val(runs.as_slice());
            (Sources::Split(runs.into()), bytes)
        };
        let old = {
            let mut sources = self.sources.write().expect("bounds lock poisoned");
            let old = std::mem::replace(&mut *sources, cold);
            self.source_bytes.store(bytes, Ordering::Relaxed);
            old
        };
        drop(old);
    }
}

struct Entry {
    owner: Arc<IndexData>,
    block: Option<usize>,
    bytes: Arc<[u8]>,
}

impl Entry {
    fn key(&self) -> (*const IndexData, usize) {
        (Arc::as_ptr(&self.owner), self.block.unwrap_or(usize::MAX))
    }

    fn payload(&self) -> &[u8] {
        if self.block.is_some() {
            &self.bytes[RECORD..]
        } else {
            &self.bytes
        }
    }

    fn install(&self, file: &Arc<PageFile>, offset: usize) -> bool {
        let Contents::Packed(packed) = &self.owner.0 else {
            unreachable!("singleton has no packed bytes");
        };
        let replace = |slot: &RwLock<Storage>| {
            let mut storage = slot.write().expect("bounds lock poisoned");
            if !storage
                .heap()
                .is_some_and(|old| Arc::ptr_eq(old, &self.bytes))
            {
                return false;
            }
            *storage = Storage::Paged(file.clone(), offset);
            packed
                .heap_bytes
                .fetch_sub(self.bytes.len(), Ordering::Relaxed);
            true
        };
        let Some(block) = self.block else {
            return replace(&packed.tail.storage);
        };
        let prefix = packed.prefix.as_ref().expect("bounds prefix");
        let slots = match &*prefix.sources.read().expect("bounds lock poisoned") {
            Sources::Pending(slots) => slots.clone(),
            Sources::Contiguous(_) | Sources::Split(_) => return false,
        };
        if !replace(&slots[block]) {
            return false;
        }
        if prefix.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            prefix.fold(&slots);
        }
        true
    }
}

/// One scratch image for blocks from any number of parts and tablets.
#[derive(Default)]
pub struct SeriesTimeBatch {
    entries: Vec<Entry>,
    bytes: usize,
}

impl SeriesTimeBatch {
    pub fn block_count(&self) -> usize {
        self.entries.len()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn push(&mut self, index: &SeriesTimeIndex, block: usize) {
        let Some(owner) = &index.data else { return };
        let block = index.prefix_block(block);
        let Contents::Packed(packed) = &owner.0 else {
            return;
        };
        if let Some(bytes) = packed.with_storage(block, |storage, _| storage.heap().cloned()) {
            self.bytes += bytes.len();
            self.entries.push(Entry {
                owner: owner.clone(),
                block,
                bytes,
            });
        }
    }

    pub fn seal(self, writer: PageWriter) -> io::Result<()> {
        self.seal_with_counts(writer).map(|_| ())
    }

    // The pager normally visits blocks in order. Public callers may interleave
    // indexes, push in reverse or repeat blocks. Keep one contiguous directory
    // per owner, placing duplicates last so they cannot split a run. The key
    // is process-local and never serialized. No catalog lock is held here.
    fn group_records(&mut self) {
        if self.entries.windows(2).all(|w| w[0].key() < w[1].key()) {
            return;
        }
        self.entries.sort_unstable_by_key(Entry::key);
        let mut unique = 1;
        for i in 1..self.entries.len() {
            if self.entries[unique - 1].key() != self.entries[i].key() {
                self.entries.swap(unique, i);
                unique += 1;
            }
        }
    }

    /// Return the number of blocks and bytes actually moved. A competing
    /// successful seal may have already replaced one of the captured blocks.
    pub fn seal_with_counts(mut self, mut writer: PageWriter) -> io::Result<(usize, usize)> {
        if self.entries.is_empty() {
            return Ok((0, 0));
        }
        writer.preflight(self.bytes)?;
        // Place the fixed-size records together, followed by all deltas.
        // Offsets include any bytes already in the writer. A tail has no
        // record and points straight to its deltas.
        let mut record = writer.position();
        let records = self.entries.iter().filter(|e| e.block.is_some()).count();
        if records > 1 {
            self.group_records();
        }
        let start = record + records * RECORD;
        let mut body = start;
        for entry in &self.entries {
            if entry.block.is_some() {
                let mut header = [0; RECORD];
                header[..8].copy_from_slice(&(body as u64).to_le_bytes());
                header[8..].copy_from_slice(&entry.bytes[8..RECORD]);
                writer.append(&header)?;
            }
            body += entry.payload().len();
        }
        for entry in &self.entries {
            writer.append(entry.payload())?;
        }
        debug_assert_eq!(writer.position(), record + self.bytes);
        let file = Arc::new(writer.seal_for_reads_with_kind(PageKind::Bounds)?);

        let mut moved = (0, 0);
        body = start;
        for entry in self.entries {
            let offset = if entry.block.is_some() {
                let offset = record;
                record += RECORD;
                offset
            } else {
                body
            };
            // Stale and duplicate entries still occupy space in this image.
            body += entry.payload().len();
            if entry.install(&file, offset) {
                moved.0 += 1;
                moved.1 += entry.bytes.len();
            }
        }
        Ok(moved)
    }

    fn write_into_subrange(mut self, shared: &mut SharedPageBatch) -> io::Result<PendingHeapGroup> {
        let subrange_idx = shared.len();
        let start = shared.begin_subrange()?;
        let records = self.entries.iter().filter(|e| e.block.is_some()).count();
        if records > 1 {
            self.group_records();
        }
        let body_start = records * RECORD;
        let mut body = body_start;
        for entry in &self.entries {
            if entry.block.is_some() {
                let mut header = [0u8; RECORD];
                header[..8].copy_from_slice(&(body as u64).to_le_bytes());
                header[8..].copy_from_slice(&entry.bytes[8..RECORD]);
                shared.writer_mut().append(&header)?;
            }
            body += entry.payload().len();
        }
        for entry in &self.entries {
            shared.writer_mut().append(entry.payload())?;
        }
        let written = shared.finish_subrange(start)?;
        debug_assert_eq!(written, self.bytes);
        Ok(PendingHeapGroup {
            subrange_idx,
            entries: self.entries,
            body_start,
        })
    }
}

struct PendingHeapGroup {
    subrange_idx: usize,
    entries: Vec<Entry>,
    body_start: usize,
}

impl PendingHeapGroup {
    fn install(self, file: &Arc<PageFile>) -> (usize, usize) {
        let mut record = 0usize;
        let mut body = self.body_start;
        let mut moved = (0, 0);
        for entry in self.entries {
            let offset = if entry.block.is_some() {
                let offset = record;
                record += RECORD;
                offset
            } else {
                body
            };
            body += entry.payload().len();
            if entry.install(file, offset) {
                moved.0 += 1;
                moved.1 += entry.bytes.len();
            }
        }
        moved
    }
}

enum PrefixCapture {
    None,
    Contiguous {
        file: Arc<PageFile>,
        start: usize,
        block_count: usize,
    },
    Split {
        runs: Arc<[Run<Storage>]>,
        block_count: usize,
    },
}

struct TailCapture {
    file: Arc<PageFile>,
    offset: usize,
    len: usize,
}

struct RepackEntry {
    owner: Arc<IndexData>,
    prefix: PrefixCapture,
    tail: Option<TailCapture>,
    bytes: usize,
}

struct PendingRepackEntry {
    owner: Arc<IndexData>,
    prefix: PrefixCapture,
    new_prefix_record_start: usize,
    tail: Option<TailCapture>,
    new_tail_offset: usize,
    bytes: usize,
}

struct PendingRepackGroup {
    subrange_idx: usize,
    entries: Vec<PendingRepackEntry>,
}

fn stream_copy_at(
    src: &PageFile,
    src_off: usize,
    len: usize,
    dst: &mut PageWriter,
    chunk: &mut [u8],
) -> io::Result<()> {
    let mut copied = 0usize;
    while copied < len {
        let take = (len - copied).min(chunk.len());
        src.copy_at(src_off + copied, &mut chunk[..take]);
        dst.append(&chunk[..take])?;
        copied += take;
    }
    Ok(())
}

impl PendingRepackEntry {
    fn install(self, file: &Arc<PageFile>) -> (usize, usize) {
        let Contents::Packed(packed) = &self.owner.0 else {
            unreachable!("singleton has no packed bytes");
        };
        let mut installed_any = false;
        match self.prefix {
            PrefixCapture::None => {}
            PrefixCapture::Contiguous {
                file: old_file,
                start: old_start,
                ..
            } => {
                let prefix = packed.prefix.as_ref().expect("bounds prefix");
                let old = {
                    let mut sources = prefix.sources.write().expect("bounds lock poisoned");
                    let matches = matches!(
                        &*sources,
                        Sources::Contiguous(Storage::Paged(cur_file, cur_start))
                            if Arc::ptr_eq(cur_file, &old_file) && *cur_start == old_start
                    );
                    if matches {
                        installed_any = true;
                        prefix.source_bytes.store(0, Ordering::Relaxed);
                        Some(std::mem::replace(
                            &mut *sources,
                            Sources::Contiguous(Storage::Paged(
                                file.clone(),
                                self.new_prefix_record_start,
                            )),
                        ))
                    } else {
                        None
                    }
                };
                drop(old);
            }
            PrefixCapture::Split {
                runs: old_runs,
                block_count,
            } => {
                let prefix = packed.prefix.as_ref().expect("bounds prefix");
                let mut new_runs: Vec<Run<Storage>> = Vec::new();
                let mut rec_off = self.new_prefix_record_start;
                for b in 0..block_count {
                    let old_run = &old_runs[run_for(&old_runs, b)];
                    match &old_run.source {
                        Storage::Constant(times) => {
                            new_runs.push(Run {
                                first: b,
                                source: Storage::Constant(*times),
                            });
                        }
                        Storage::Paged(_, _) => {
                            let can_extend = matches!(
                                new_runs.last(),
                                Some(prev)
                                    if matches!(
                                        &prev.source,
                                        Storage::Paged(prev_file, prev_start)
                                            if Arc::ptr_eq(prev_file, file)
                                                && rec_off == *prev_start + (b - prev.first) * RECORD
                                    )
                            );
                            if !can_extend {
                                new_runs.push(Run {
                                    first: b,
                                    source: Storage::Paged(file.clone(), rec_off),
                                });
                            }
                            rec_off += RECORD;
                        }
                        Storage::Heap(_) => {
                            unreachable!("repack only captures fully paged splits");
                        }
                    }
                }
                let (replacement, new_bytes) = if new_runs.len() == 1 {
                    (
                        Sources::Contiguous(new_runs.pop().expect("one run").source),
                        0,
                    )
                } else {
                    let bytes = size_of_val(new_runs.as_slice());
                    (Sources::Split(new_runs.into()), bytes)
                };
                let old = {
                    let mut sources = prefix.sources.write().expect("bounds lock poisoned");
                    let matches = matches!(
                        &*sources,
                        Sources::Split(cur_runs) if Arc::ptr_eq(cur_runs, &old_runs)
                    );
                    if matches {
                        installed_any = true;
                        prefix.source_bytes.store(new_bytes, Ordering::Relaxed);
                        Some(std::mem::replace(&mut *sources, replacement))
                    } else {
                        None
                    }
                };
                drop(old);
            }
        }
        if let Some(old_tail) = self.tail {
            let old = {
                let mut storage = packed.tail.storage.write().expect("bounds lock poisoned");
                let matches = matches!(
                    &*storage,
                    Storage::Paged(cur_file, cur_off)
                        if Arc::ptr_eq(cur_file, &old_tail.file) && *cur_off == old_tail.offset
                );
                if matches {
                    installed_any = true;
                    Some(std::mem::replace(
                        &mut *storage,
                        Storage::Paged(file.clone(), self.new_tail_offset),
                    ))
                } else {
                    None
                }
            };
            drop(old);
        }
        if installed_any {
            (1, self.bytes)
        } else {
            (0, 0)
        }
    }
}

impl PendingRepackGroup {
    fn install(self, file: &Arc<PageFile>) -> (usize, usize) {
        let mut repacked = (0, 0);
        for entry in self.entries {
            let (count, bytes) = entry.install(file);
            repacked.0 += count;
            repacked.1 += bytes;
        }
        repacked
    }
}

/// Off-lock repack staging for already-paged [`SeriesTimeIndex`]es whose
/// underlying backing FDs are small, fragmented, or uncaptured.
#[derive(Default)]
pub struct SeriesTimeRepackBatch {
    entries: Vec<RepackEntry>,
    seen: HashSet<usize>,
    bytes: usize,
}

impl SeriesTimeRepackBatch {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn index_count(&self) -> usize {
        self.entries.len()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Capture a fully-paged index for off-lock repacking without faulting pages.
    /// Returns `true` if the index was added to the batch.
    pub fn push(&mut self, index: &SeriesTimeIndex) -> bool {
        let Some(owner) = &index.data else {
            return false;
        };
        let key = Arc::as_ptr(owner) as usize;
        if self.seen.contains(&key) {
            return false;
        }
        let Contents::Packed(packed) = &owner.0 else {
            return false;
        };
        if packed.heap_bytes.load(Ordering::Relaxed) != 0 {
            return false;
        }
        let prefix = if let Some(prefix_state) = &packed.prefix {
            let block_count = index.block_count() - 1;
            let sources = prefix_state
                .sources
                .read()
                .expect("bounds lock poisoned")
                .clone();
            match sources {
                Sources::Pending(_) => return false,
                Sources::Contiguous(Storage::Paged(file, start)) => PrefixCapture::Contiguous {
                    file,
                    start,
                    block_count,
                },
                Sources::Contiguous(Storage::Constant(_)) => PrefixCapture::None,
                Sources::Contiguous(Storage::Heap(_)) => return false,
                Sources::Split(runs) => {
                    let mut has_paged = false;
                    for run in runs.iter() {
                        match &run.source {
                            Storage::Heap(_) => return false,
                            Storage::Paged(_, _) => has_paged = true,
                            Storage::Constant(_) => {}
                        }
                    }
                    if has_paged {
                        PrefixCapture::Split { runs, block_count }
                    } else {
                        PrefixCapture::None
                    }
                }
            }
        } else {
            PrefixCapture::None
        };
        let tail = {
            let storage = packed.tail.storage.read().expect("bounds lock poisoned");
            match &*storage {
                Storage::Paged(file, offset) => {
                    let tail_rows = (index.len - 1) % ROWS + 1;
                    let len = packed.tail.header.stride() * tail_rows;
                    if len == 0 {
                        None
                    } else {
                        Some(TailCapture {
                            file: file.clone(),
                            offset: *offset,
                            len,
                        })
                    }
                }
                Storage::Constant(_) => None,
                Storage::Heap(_) => return false,
            }
        };
        if matches!(prefix, PrefixCapture::None) && tail.is_none() {
            return false;
        }
        let prefix_bytes = match prefix {
            PrefixCapture::None => 0,
            _ => packed.prefix.as_ref().map_or(0, |p| p.packed_bytes),
        };
        let tail_bytes = tail.as_ref().map_or(0, |t| t.len);
        let entry_bytes = prefix_bytes + tail_bytes;
        if entry_bytes == 0 {
            return false;
        }
        self.seen.insert(key);
        self.bytes += entry_bytes;
        self.entries.push(RepackEntry {
            owner: owner.clone(),
            prefix,
            tail,
            bytes: entry_bytes,
        });
        true
    }

    fn write_into_subrange(self, shared: &mut SharedPageBatch) -> io::Result<PendingRepackGroup> {
        let subrange_idx = shared.len();
        let start = shared.begin_subrange()?;
        let mut rel_pos = 0usize;
        let mut chunk = vec![0u8; 64 << 10];
        let mut pending = Vec::with_capacity(self.entries.len());

        for entry in self.entries {
            let index_record_start = rel_pos;
            let n_paged_prefix = match &entry.prefix {
                PrefixCapture::None => 0,
                PrefixCapture::Contiguous { block_count, .. } => *block_count,
                PrefixCapture::Split { runs, block_count } => (0..*block_count)
                    .filter(|&b| matches!(runs[run_for(runs, b)].source, Storage::Paged(_, _)))
                    .count(),
            };
            let mut body_cursor = index_record_start + n_paged_prefix * RECORD;
            let mut prefix_bodies: Vec<(Arc<PageFile>, usize, usize)> =
                Vec::with_capacity(n_paged_prefix);

            match &entry.prefix {
                PrefixCapture::None => {}
                PrefixCapture::Contiguous {
                    file,
                    start: old_start,
                    block_count,
                } => {
                    for b in 0..*block_count {
                        let mut old_rec = [0u8; RECORD];
                        file.copy_at(*old_start + b * RECORD, &mut old_rec);
                        let old_body_off = word(&old_rec[..8]) as usize;
                        let stride = (old_rec[24] as usize)
                            + (old_rec[25] as usize)
                            + (old_rec[26] as usize);
                        let payload_len = stride * ROWS;
                        let mut new_rec = [0u8; RECORD];
                        new_rec[..8].copy_from_slice(&(body_cursor as u64).to_le_bytes());
                        new_rec[8..].copy_from_slice(&old_rec[8..]);
                        shared.writer_mut().append(&new_rec)?;
                        rel_pos += RECORD;
                        body_cursor += payload_len;
                        prefix_bodies.push((file.clone(), old_body_off, payload_len));
                    }
                }
                PrefixCapture::Split { runs, block_count } => {
                    for b in 0..*block_count {
                        let run = &runs[run_for(runs, b)];
                        if let Storage::Paged(file, old_start) = &run.source {
                            let delta = b - run.first;
                            let mut old_rec = [0u8; RECORD];
                            file.copy_at(*old_start + delta * RECORD, &mut old_rec);
                            let old_body_off = word(&old_rec[..8]) as usize;
                            let stride = (old_rec[24] as usize)
                                + (old_rec[25] as usize)
                                + (old_rec[26] as usize);
                            let payload_len = stride * ROWS;
                            let mut new_rec = [0u8; RECORD];
                            new_rec[..8].copy_from_slice(&(body_cursor as u64).to_le_bytes());
                            new_rec[8..].copy_from_slice(&old_rec[8..]);
                            shared.writer_mut().append(&new_rec)?;
                            rel_pos += RECORD;
                            body_cursor += payload_len;
                            prefix_bodies.push((file.clone(), old_body_off, payload_len));
                        }
                    }
                }
            }

            for (src_file, src_off, payload_len) in prefix_bodies {
                stream_copy_at(
                    &src_file,
                    src_off,
                    payload_len,
                    shared.writer_mut(),
                    &mut chunk,
                )?;
                rel_pos += payload_len;
            }

            let new_tail_offset = rel_pos;
            if let Some(tail) = &entry.tail {
                stream_copy_at(
                    &tail.file,
                    tail.offset,
                    tail.len,
                    shared.writer_mut(),
                    &mut chunk,
                )?;
                rel_pos += tail.len;
            }
            debug_assert_eq!(rel_pos - index_record_start, entry.bytes);
            pending.push(PendingRepackEntry {
                owner: entry.owner,
                prefix: entry.prefix,
                new_prefix_record_start: index_record_start,
                tail: entry.tail,
                new_tail_offset,
                bytes: entry.bytes,
            });
        }

        let written = shared.finish_subrange(start)?;
        debug_assert_eq!(written, self.bytes);
        Ok(PendingRepackGroup {
            subrange_idx,
            entries: pending,
        })
    }
}

/// Counts returned by [`SeriesTimeSharedPack::seal_with_counts`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BoundsSealCounts {
    pub heap_blocks: usize,
    pub heap_bytes: usize,
    pub repacked_indexes: usize,
    pub repacked_bytes: usize,
}

/// Coalesces new L0/L1 heap spills and repacked small/fragmented/uncaptured
/// paged [`SeriesTimeIndex`]es into one [`SharedPageBatch`] (`PageKind::Bounds`,
/// one backing FD), keeping L0 and L1 subranges independently droppable.
#[derive(Default)]
pub struct SeriesTimeSharedPack {
    l0_heap: SeriesTimeBatch,
    l1_heap: SeriesTimeBatch,
    l0_repack: SeriesTimeRepackBatch,
    l1_repack: SeriesTimeRepackBatch,
}

impl SeriesTimeSharedPack {
    pub fn is_empty(&self) -> bool {
        self.total_bytes() == 0
    }

    pub fn heap_bytes(&self) -> usize {
        self.l0_heap.bytes() + self.l1_heap.bytes()
    }

    pub fn repack_bytes(&self) -> usize {
        self.l0_repack.bytes() + self.l1_repack.bytes()
    }

    pub fn total_bytes(&self) -> usize {
        self.heap_bytes() + self.repack_bytes()
    }

    pub fn push_heap(&mut self, l1: bool, index: &SeriesTimeIndex, block: usize) {
        if l1 {
            self.l1_heap.push(index, block);
        } else {
            self.l0_heap.push(index, block);
        }
    }

    pub fn push_repack(&mut self, l1: bool, index: &SeriesTimeIndex) -> bool {
        if l1 {
            self.l1_repack.push(index)
        } else {
            self.l0_repack.push(index)
        }
    }

    pub fn seal_with_counts(self, writer: PageWriter) -> io::Result<BoundsSealCounts> {
        if self.is_empty() {
            return Ok(BoundsSealCounts::default());
        }
        let mut shared = writer.into_shared_batch(PageKind::Bounds)?;
        let ps = shared.page_size();
        let mut expected_total = 0usize;
        for group_bytes in [
            self.l0_heap.bytes(),
            self.l1_heap.bytes(),
            self.l0_repack.bytes(),
            self.l1_repack.bytes(),
        ] {
            if group_bytes == 0 {
                continue;
            }
            expected_total = expected_total
                .checked_add(ps - 1)
                .map(|v| v / ps * ps)
                .and_then(|v| v.checked_add(group_bytes))
                .ok_or_else(|| io::Error::other("bounds shared batch size overflow"))?;
        }
        shared.preflight_batch(expected_total)?;

        let mut heap_groups = Vec::with_capacity(2);
        let mut repack_groups = Vec::with_capacity(2);
        if self.l0_heap.bytes() > 0 {
            heap_groups.push(self.l0_heap.write_into_subrange(&mut shared)?);
        }
        if self.l1_heap.bytes() > 0 {
            heap_groups.push(self.l1_heap.write_into_subrange(&mut shared)?);
        }
        if self.l0_repack.bytes() > 0 {
            repack_groups.push(self.l0_repack.write_into_subrange(&mut shared)?);
        }
        if self.l1_repack.bytes() > 0 {
            repack_groups.push(self.l1_repack.write_into_subrange(&mut shared)?);
        }

        let files: Vec<Arc<PageFile>> = shared.seal()?.into_iter().map(Arc::new).collect();
        let mut counts = BoundsSealCounts::default();
        for group in heap_groups {
            let file = &files[group.subrange_idx];
            let (blocks, bytes) = group.install(file);
            counts.heap_blocks += blocks;
            counts.heap_bytes += bytes;
        }
        for group in repack_groups {
            let file = &files[group.subrange_idx];
            let (indexes, bytes) = group.install(file);
            counts.repacked_indexes += indexes;
            counts.repacked_bytes += bytes;
        }
        Ok(counts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parts::SeriesIdBitmap;
    use hourwing_faultfs::{Fs, RealFs};

    // Process-wide PageFile counters also include concurrent paging tests.
    // Count even transient reads that immediately unpin the image.
    thread_local! {
        pub(super) static PAGE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    // Mirror the old layout here so an ABI-dependent RwLock size is part of
    // the comparison on both Linux and macOS.
    #[allow(dead_code)]
    enum OldStorage {
        Heap(Arc<[u8]>),
        Paged(Arc<PageFile>, usize),
    }
    type OldBlock = ([u64; 3], u64, [u8; 3], RwLock<OldStorage>);
    type OldIndex = (Box<[OldBlock]>, usize, AtomicUsize);
    const OLD_ONE_BLOCK: usize = size_of::<OldIndex>() + size_of::<OldBlock>();
    const FIXED: usize = size_of::<IndexData>() + size_of::<Block>() + size_of::<Prefix>();

    fn writer() -> PageWriter {
        RealFs::default()
            .page_writer(&std::env::temp_dir())
            .unwrap()
            .unwrap()
    }

    fn rows(n: usize) -> Vec<SeriesTimeBounds> {
        (0..n)
            .map(|i| {
                let t = i as i64;
                let (min_ts, max_ts) = match (i / ROWS) % 3 {
                    0 => (i64::MIN + t, i64::MAX - t),
                    1 => (-7, -7),
                    _ if i & 1 == 0 => (i64::MIN, i64::MIN),
                    _ => (i64::MAX, i64::MAX),
                };
                SeriesTimeBounds {
                    series_id: SeriesId(2 * i as u64 + 1),
                    time_range: TimeRange { min_ts, max_ts },
                }
            })
            .collect()
    }

    fn batch(index: &SeriesTimeIndex, blocks: impl IntoIterator<Item = usize>) -> SeriesTimeBatch {
        let mut batch = SeriesTimeBatch::default();
        for block in blocks {
            batch.push(index, block);
        }
        batch
    }

    #[test]
    fn constant_bounds_only_charge_headers_and_empty_indexes_charge_nothing() {
        let empty = SeriesTimeIndex::default();
        assert_eq!(empty.header_bytes(), 0);
        let singleton = SeriesTimeIndex::from(vec![SeriesTimeBounds {
            series_id: SeriesId(1),
            time_range: TimeRange::inclusive(2, 3).unwrap(),
        }]);
        assert_eq!(singleton.heap_bytes(), 0);
        assert_eq!(singleton.header_bytes(), size_of::<IndexData>());
        assert!(singleton.header_bytes() < OLD_ONE_BLOCK);
        assert!(singleton.packed().is_none());
        assert_eq!(singleton.block_count(), 1);
        assert_eq!(singleton.block_heap_bytes(0), 0);
        assert_eq!(batch(&singleton, [0]).block_count(), 0);
        let view = singleton.view();
        assert!(view.pins.is_empty());
        assert_eq!(
            view.lookup(SeriesId(1)),
            Some(TimeRange::inclusive(2, 3).unwrap())
        );
        assert_eq!(view.lookup(SeriesId(2)), None);
        assert!(singleton.ids().eq([1]));
        assert_eq!(view.iter().next().unwrap().series_id, SeriesId(1));
    }

    #[test]
    fn small_parts_keep_the_old_allocation_shape_and_header_budget() {
        for n in [2, 37, ROWS] {
            let input = rows(n);
            let index = SeriesTimeIndex::from(input.clone());
            let packed = index.packed().unwrap();
            // One owning Arc, one thin block Box and one payload Arc. No
            // auxiliary directory, shared slot array or extra byte prefix.
            assert_eq!(Arc::strong_count(index.data.as_ref().unwrap()), 1);
            assert!(packed.prefix.is_none());
            assert_eq!(size_of_val(&packed.tail), size_of::<usize>());
            let bytes = packed.tail.header.stride() * n;
            {
                let storage = packed.tail.storage.read().unwrap();
                let payload = storage.heap().unwrap();
                assert_eq!(Arc::strong_count(payload), 1);
                assert_eq!(payload.len(), bytes);
            }
            assert!(index.header_bytes() <= OLD_ONE_BLOCK);
            assert_eq!(
                index.header_bytes(),
                size_of::<IndexData>() + size_of::<Block>()
            );
            assert_eq!(index.heap_bytes(), bytes);
            assert_eq!(
                batch(&index, [0]).seal_with_counts(writer()).unwrap(),
                (1, bytes)
            );
            assert_eq!(index.heap_bytes(), 0);
            assert!(index.header_bytes() <= OLD_ONE_BLOCK);
            {
                let storage = packed.tail.storage.read().unwrap();
                let Storage::Paged(file, _) = &*storage else {
                    panic!("expected a single page handle")
                };
                assert_eq!(Arc::strong_count(file), 1);
            }
            assert!(index.iter().eq(input));
        }
    }

    #[test]
    fn regular_fences_cost_one_cold_run_even_with_variable_widths_and_a_constant_tail() {
        for (blocks, tail) in [(2, 1), (5, 37), (12, ROWS)] {
            let input = rows(blocks * ROWS + tail);
            let index = SeriesTimeIndex::from(input.clone());
            let snapshot = index.clone();
            let old = snapshot.view();
            let slots = match &*index.prefix().sources.read().unwrap() {
                Sources::Pending(slots) => Arc::downgrade(slots),
                _ => panic!("expected heap slots"),
            };
            let mut ids = SeriesIdBitmap::new();
            for row in &input {
                ids.insert(row.series_id);
            }
            ids.share_index(&index).unwrap();
            let stamp = ids.index_stamp(&index);
            let bytes = index.packed_bytes();
            assert_eq!(index.heap_bytes(), bytes);
            assert_eq!(
                index.header_bytes(),
                FIXED + blocks * size_of::<RwLock<Storage>>()
            );
            let batch = batch(&index, 0..index.block_count());
            assert_eq!(batch.bytes(), bytes);
            let mut image = writer();
            image.append(b"existing image prefix").unwrap();
            let reads = PAGE_READS.get();
            assert_eq!(
                batch.seal_with_counts(image).unwrap(),
                (blocks + usize::from(tail > 1), bytes)
            );
            assert_eq!(snapshot.header_bytes(), FIXED);
            // Even a pre-publication reader pins only payloads, never the
            // retired per-block locks or an uncharged second directory.
            assert!(slots.upgrade().is_none());
            assert_eq!(snapshot.heap_bytes(), 0);
            assert_eq!(snapshot.packed_bytes(), bytes);
            assert_eq!(stamp, ids.index_stamp(&snapshot));
            assert!(old.iter().eq(input.iter().copied()));
            let view = index.view();
            assert_eq!(view.pins.len(), 2);
            for i in 1..=blocks {
                let first = input[i * ROWS].series_id;
                assert!(ids.contains(first));
                assert!(!ids.contains(SeriesId(first.0 - 1)));
                assert_eq!(view.lookup(SeriesId(first.0 - 1)), None);
            }
            assert_eq!(PAGE_READS.get(), reads);
            for i in [0, ROWS - 1, ROWS, blocks * ROWS - 1, input.len() - 1] {
                let row = input[i];
                assert_eq!(view.lookup(row.series_id), Some(row.time_range));
                assert_eq!(view.iter().nth(i), Some(row));
            }
            assert!(ids.iter().eq(input.iter().map(|row| row.series_id.0)));
            assert!(view.iter().eq(input));
        }
    }

    #[test]
    fn irregular_fences_and_split_images_keep_exact_gaps_and_charge_each_run() {
        let mut input = rows(4 * ROWS + 3);
        for (i, row) in input.iter_mut().enumerate() {
            row.series_id.0 += (i / ROWS).pow(2) as u64;
        }
        let index = SeriesTimeIndex::from(input.clone());
        let total = index.packed_bytes();
        let stale = batch(&index, [3, 1, 4, 0, 2]);
        let moved = index.block_heap_bytes(1) + index.block_heap_bytes(2);
        let first = batch(&index, [1, 2, 1]);
        assert_eq!(first.seal_with_counts(writer()).unwrap(), (2, moved));
        let mixed = index.view();
        let fences = 4 * size_of::<[u64; 2]>();
        assert_eq!(
            index.header_bytes(),
            FIXED + fences + 4 * size_of::<RwLock<Storage>>()
        );
        assert_eq!(index.heap_bytes(), total - moved);
        assert_eq!(index.block_heap_bytes(1), 0);
        assert_eq!(index.block_heap_bytes(2), 0);
        assert_eq!(
            stale.seal_with_counts(writer()).unwrap(),
            (3, total - moved)
        );
        assert_eq!(index.heap_bytes(), 0);
        assert_eq!(
            index.header_bytes(),
            FIXED + fences + 3 * size_of::<Run<Storage>>()
        );
        assert_eq!(batch(&index, 0..5).block_count(), 0);
        let before = PAGE_READS.get();
        let cold = index.view();
        for i in 1..=4 {
            let first = input[i * ROWS].series_id;
            let prev = input[i * ROWS - 1].series_id;
            assert!(index.contains_id(first) && index.contains_id(prev));
            for raw in prev.0 + 1..first.0 {
                assert!(!index.contains_id(SeriesId(raw)));
                assert_eq!(cold.lookup(SeriesId(raw)), None);
            }
        }
        assert_eq!(PAGE_READS.get(), before);
        assert!(mixed.iter().eq(input.iter().copied()));
        assert!(cold.iter().eq(input.iter().copied()));
        for i in [1, ROWS + 2, 2 * ROWS + 2, 3 * ROWS + 2, 4 * ROWS + 1] {
            let row = input[i];
            assert!(index.contains_id(row.series_id));
            assert!(!index.contains_id(SeriesId(row.series_id.0 + 1)));
            assert_eq!(cold.lookup(row.series_id), Some(row.time_range));
        }
    }

    #[test]
    fn interleaved_reverse_pushes_and_duplicates_keep_one_run_per_index() {
        let a = SeriesTimeIndex::from(rows(3 * ROWS + 1));
        let mut second = rows(3 * ROWS + 5);
        for row in &mut second {
            row.series_id.0 <<= 16;
        }
        let b = SeriesTimeIndex::from(second.clone());
        let mut shared = SeriesTimeBatch::default();
        for i in [2, 2, 1, 3, 0, 1] {
            shared.push(&b, i);
            shared.push(&a, i);
        }
        let expected = a.packed_bytes() + b.packed_bytes();
        assert!(shared.bytes() > expected);
        assert_eq!(shared.seal_with_counts(writer()).unwrap(), (7, expected));
        for index in [&a, &b] {
            assert_eq!(index.heap_bytes(), 0);
            assert_eq!(index.header_bytes(), FIXED);
        }
        assert!(a.iter().eq(rows(a.len())));
        assert!(b.iter().eq(second));
    }

    #[test]
    fn sparse_ids_match_the_plain_index_across_partial_seals_and_nonzero_offsets() {
        let mut input = rows(6 * ROWS + 91);
        let mut raw = u64::MAX - 100_000_000;
        for (i, row) in input.iter_mut().enumerate() {
            raw += 1 + ((i * 257 + i / ROWS) % 719) as u64;
            row.series_id = SeriesId(raw);
        }
        let index = SeriesTimeIndex::from(input.clone());
        let old = index.view();
        let stale = batch(&index, [6, 3, 0, 1, 2, 5, 4, 1, 6]);
        let first = batch(&index, [4, 3, 1]);
        let mut file = writer();
        file.append(b"unrelated page prefix").unwrap();
        let (first_count, first_bytes) = first.seal_with_counts(file).unwrap();
        let mixed = index.view();
        let mut next = writer();
        next.append(&[0; 11]).unwrap();
        let (remaining, bytes) = stale.seal_with_counts(next).unwrap();
        assert_eq!(first_count + remaining, index.block_count());
        assert_eq!(first_bytes + bytes, index.packed_bytes());
        assert_eq!(index.heap_bytes(), 0);
        for view in [old, mixed, index.view()] {
            assert!(view.iter().eq(input.iter().copied()));
            for (i, row) in input.iter().enumerate() {
                if i % 379 != 0 && i % ROWS > 0 && i % ROWS != ROWS - 1 {
                    continue;
                }
                for id in [row.series_id.0 - 1, row.series_id.0, row.series_id.0 + 1] {
                    let expected = input
                        .binary_search_by_key(&id, |r| r.series_id.0)
                        .ok()
                        .map(|j| input[j].time_range);
                    assert_eq!(view.lookup(SeriesId(id)), expected);
                    assert_eq!(index.contains_id(SeriesId(id)), expected.is_some());
                }
            }
        }
    }

    #[test]
    fn malformed_rows_reach_validation_unchanged_across_zero_stride_and_full_width_blocks() {
        let invalid = SeriesTimeBounds {
            series_id: SeriesId(u64::MAX),
            time_range: TimeRange {
                min_ts: 1,
                max_ts: -1,
            },
        };
        let mut input = vec![invalid; 2 * ROWS + 1];
        input[ROWS + 1].series_id = SeriesId(0);
        let index = SeriesTimeIndex::from(input.clone());
        assert_eq!(index.block_heap_bytes(0), 0);
        assert_eq!(index.block_heap_bytes(1), RECORD + 8 * ROWS);
        assert_eq!(index.block_heap_bytes(2), 0);
        assert!(index.iter().eq(input.iter().copied()));
        batch(&index, 0..3).seal(writer()).unwrap();
        assert_eq!(index.heap_bytes(), 0);
        assert!(index.ids().eq(input.iter().map(|row| row.series_id.0)));
        assert!(index.iter().eq(input));
    }

    #[test]
    fn failed_then_competing_seals_publish_each_record_once() {
        let input = rows(3 * ROWS + 2);
        let index = SeriesTimeIndex::from(input.clone());
        let old = index.view();
        let bytes = index.packed_bytes();
        let headers = index.header_bytes();
        let a = batch(&index, 0..4);
        let b = batch(&index, (0..4).rev());
        let fs = RealFs::default();
        let failed = fs.page_writer(&std::env::temp_dir()).unwrap().unwrap();
        assert!(fs.sync_dir(std::path::Path::new("")).is_err());
        assert!(batch(&index, 0..4).seal(failed).is_err());
        assert_eq!((index.heap_bytes(), index.header_bytes()), (bytes, headers));
        assert!(index.iter().eq(input.iter().copied()));

        let ((na, ba), (nb, bb)) = std::thread::scope(|scope| {
            let other = scope.spawn(move || a.seal_with_counts(writer()).unwrap());
            let here = b.seal_with_counts(writer()).unwrap();
            (other.join().unwrap(), here)
        });
        assert_eq!((na + nb, ba + bb), (4, bytes));
        assert_eq!(index.heap_bytes(), 0);
        assert_eq!(index.prefix().pending.load(Ordering::Relaxed), 0);
        assert!(matches!(
            &*index.prefix().sources.read().unwrap(),
            Sources::Contiguous(_) | Sources::Split(_)
        ));
        assert!(old.iter().eq(input.iter().copied()));
        assert!(index.iter().eq(input));
    }

    #[test]
    fn independent_stamp_survives_paging_without_pinning_the_scratch_file() {
        let mut ids = SeriesIdBitmap::new();
        let rows = [SeriesId(1), SeriesId(2)].map(|series_id| {
            ids.insert(series_id);
            SeriesTimeBounds {
                series_id,
                time_range: TimeRange::inclusive(1, 2).unwrap(),
            }
        });
        let index = SeriesTimeIndex::from(rows.to_vec());
        let stamp = ids.index_stamp(&index);
        let charge = stamp.retained_bytes();
        let mut batch = SeriesTimeBatch::default();
        batch.push(&index, 0);
        let writer = RealFs::default()
            .page_writer(&std::env::temp_dir())
            .unwrap()
            .unwrap();
        batch.seal(writer).unwrap();
        let file = match &*index.packed().unwrap().tail.storage.read().unwrap() {
            Storage::Paged(file, _) => Arc::downgrade(file),
            _ => panic!("expected paged bounds"),
        };
        assert_eq!(stamp, ids.index_stamp(&index));
        drop(index);
        assert!(file.upgrade().is_none());
        assert_eq!(stamp.retained_bytes(), charge);
    }

    #[test]
    fn gaps_and_tail_misses_leave_paged_bounds_cold() {
        let first_max = 2 * ROWS as u64;
        let last = SeriesId::MAX_LOCAL_ID - 1;
        let time_range = TimeRange::inclusive(-1, 1).unwrap();
        let mut ids = SeriesIdBitmap::new();
        let rows = (1..=ROWS as u64)
            .map(|i| 2 * i)
            .chain([last - 2, last])
            .map(|raw| {
                let series_id = SeriesId(raw);
                ids.insert(series_id);
                SeriesTimeBounds {
                    series_id,
                    time_range,
                }
            })
            .collect::<Vec<_>>();
        let index = SeriesTimeIndex::from(rows);
        assert_eq!(index.header_bytes(), FIXED + size_of::<RwLock<Storage>>());
        ids.share_index(&index).unwrap();
        let mut batch = SeriesTimeBatch::default();
        for block in 0..index.block_count() {
            batch.push(&index, block);
        }
        let writer = RealFs::default()
            .page_writer(&std::env::temp_dir())
            .unwrap()
            .unwrap();
        assert_eq!(batch.seal_with_counts(writer).unwrap().0, 2);

        let before = PAGE_READS.get();
        assert_eq!(index.header_bytes(), FIXED);
        assert_eq!(index.heap_bytes(), 0);
        let view = index.view();
        for raw in [1, first_max + 1, last - 3, last + 1] {
            assert!(!ids.contains(SeriesId(raw)));
            assert_eq!(view.lookup(SeriesId(raw)), None);
        }
        for raw in [2, first_max, last - 2, last] {
            assert!(ids.contains(SeriesId(raw)));
        }
        assert_eq!(PAGE_READS.get(), before);

        // Endpoints still have readable times. Interior holes need an exact search.
        for raw in [first_max, last - 2, last] {
            assert_eq!(view.lookup(SeriesId(raw)), Some(time_range));
        }
        assert!(PAGE_READS.get() > before);
        assert!(!ids.contains(SeriesId(3)));
        assert_eq!(view.lookup(SeriesId(last - 1)), None);
    }

    #[test]
    fn shared_pack_repacks_split_constant_and_heap_indexes_into_one_fd() {
        // 1) Split-paged index across two separate initial files.
        let split_rows = rows(3 * ROWS + 17);
        let split_index = SeriesTimeIndex::from(split_rows.clone());
        batch(&split_index, [0, 2]).seal(writer()).unwrap();
        batch(&split_index, [1, 3]).seal(writer()).unwrap();
        assert_eq!(split_index.heap_bytes(), 0);
        assert!(matches!(
            &*split_index.prefix().sources.read().unwrap(),
            Sources::Split(_)
        ));
        let pre_repack_view = split_index.view();

        // 2) Mixed Constant + Paged prefix + Constant tail index.
        let invalid = SeriesTimeBounds {
            series_id: SeriesId(u64::MAX),
            time_range: TimeRange {
                min_ts: 1,
                max_ts: -1,
            },
        };
        let mut const_rows = vec![invalid; 2 * ROWS + 1];
        const_rows[ROWS + 1].series_id = SeriesId(0);
        let const_index = SeriesTimeIndex::from(const_rows.clone());
        batch(&const_index, 0..3).seal(writer()).unwrap();
        assert_eq!(const_index.heap_bytes(), 0);

        // 3) Fresh heap index sealed together in the same SharedPageBatch.
        let fresh_rows = rows(ROWS + 9);
        let fresh_index = SeriesTimeIndex::from(fresh_rows.clone());

        let mut pack = SeriesTimeSharedPack::default();
        assert!(pack.push_repack(true, &split_index));
        assert!(!pack.push_repack(true, &split_index)); // dedup
        assert!(pack.push_repack(true, &const_index));
        for block in 0..fresh_index.block_count() {
            pack.push_heap(false, &fresh_index, block);
        }
        let counts = pack.seal_with_counts(writer()).unwrap();
        assert_eq!(counts.heap_blocks, fresh_index.block_count());
        assert_eq!(counts.heap_bytes, fresh_index.packed_bytes());
        assert_eq!(counts.repacked_indexes, 2);
        assert_eq!(
            counts.repacked_bytes,
            split_index.packed_bytes() + const_index.packed_bytes()
        );

        // Split prefix collapsed cleanly back into Contiguous after repack.
        assert!(matches!(
            &*split_index.prefix().sources.read().unwrap(),
            Sources::Contiguous(Storage::Paged(_, _))
        ));
        assert_eq!(split_index.header_bytes(), FIXED);

        // All three indexes share one single underlying backing FD (group_key).
        let mut keys = Vec::new();
        for idx in [&split_index, &const_index, &fresh_index] {
            assert!(idx.visit_paged_backings(|b| {
                assert!(b.has_backing_fd);
                keys.push(b.group_key);
            }));
        }
        assert!(keys.len() >= 3);
        assert!(keys.iter().all(|&k| k == keys[0]));

        // Pre-repack view and post-repack reads agree identically.
        assert!(pre_repack_view.iter().eq(split_rows.iter().copied()));
        assert!(split_index.iter().eq(split_rows.iter().copied()));
        for i in [0, 1, ROWS - 1, ROWS, 2 * ROWS + 5, split_rows.len() - 1] {
            let row = split_rows[i];
            assert_eq!(
                split_index.view().lookup(row.series_id),
                Some(row.time_range)
            );
            assert!(split_index.contains_id(row.series_id));
        }
        assert!(const_index.iter().eq(const_rows));
        assert!(fresh_index.iter().eq(fresh_rows));
    }
}
