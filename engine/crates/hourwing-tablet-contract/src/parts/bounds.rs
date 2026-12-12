// SPDX-License-Identifier: Apache-2.0
//! Immutable time indexes. This encoding is private to RAM and rebuildable scratch.
//! Part and manifest codecs still validate and encode the original logical entries.
use super::{SeriesId, SeriesTimeBounds, TimeRange};
use hourwing_faultfs::{PageFile, PageWriter};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

// At most 192 KiB of packed payload per block even for full-width IDs and times.
const ROWS: usize = 8192;

/// Sorted per-series time bounds, shared by catalog generations. Empty indexes
/// and constant columns need no encoded payload.
#[derive(Clone, Default)]
pub struct SeriesTimeIndex {
    len: usize,
    // Empty V2 projections allocate nothing. All generations share the byte count.
    data: Option<Arc<IndexData>>,
}

struct IndexData {
    blocks: Box<[Block]>,
    packed_bytes: usize,
    heap_bytes: AtomicUsize,
}

struct Block {
    base: [u64; 3],
    width: [u8; 3],
    // Only the backing changes, once, after the entire batch seals successfully.
    storage: RwLock<Storage>,
}

enum Storage {
    Heap(Arc<[u8]>),
    Paged(Arc<PageFile>, usize),
}

fn columns(row: SeriesTimeBounds) -> [u64; 3] {
    // Bias signed times into unsigned order, preserving even MIN..=MAX.
    [
        row.series_id.0,
        row.time_range.min_ts as u64 ^ (1 << 63),
        row.time_range.max_ts as u64 ^ (1 << 63),
    ]
}

impl Block {
    fn pack(rows: &[SeriesTimeBounds], packed_bytes: &mut usize) -> Self {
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
        let stride = width.iter().copied().sum::<u8>() as usize;
        let mut bytes = Vec::with_capacity(stride * rows.len());
        for &row in rows {
            for (i, value) in columns(row).into_iter().enumerate() {
                bytes.extend_from_slice(&(value - base[i]).to_le_bytes()[..width[i] as usize]);
            }
        }
        *packed_bytes += bytes.len();
        Self {
            base,
            width,
            storage: RwLock::new(Storage::Heap(bytes.into())),
        }
    }

    fn read(&self, bytes: &[u8], row: usize) -> SeriesTimeBounds {
        let mut pos = row * self.width.iter().copied().sum::<u8>() as usize;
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

impl From<Vec<SeriesTimeBounds>> for SeriesTimeIndex {
    fn from(rows: Vec<SeriesTimeBounds>) -> Self {
        if rows.is_empty() {
            return Self::default();
        }
        let mut packed_bytes = 0;
        let blocks = rows
            .chunks(ROWS)
            .map(|chunk| Block::pack(chunk, &mut packed_bytes))
            .collect();
        Self {
            len: rows.len(),
            data: Some(Arc::new(IndexData {
                blocks,
                packed_bytes,
                heap_bytes: AtomicUsize::new(packed_bytes),
            })),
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
        self.len == other.len
            && (std::ptr::eq(self.blocks(), other.blocks()) || self.iter().eq(other.iter()))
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

    fn blocks(&self) -> &[Block] {
        self.data.as_ref().map_or(&[], |data| &data.blocks)
    }

    pub fn block_count(&self) -> usize {
        self.blocks().len()
    }

    /// Packed payload still owned by this block, excluding snapshots and headers.
    pub fn block_heap_bytes(&self, block: usize) -> usize {
        match &*self.blocks()[block]
            .storage
            .read()
            .expect("bounds lock poisoned")
        {
            Storage::Heap(bytes) => bytes.len(),
            Storage::Paged(..) => 0,
        }
    }

    /// Logical packed payload across both heap and scratch blocks.
    pub fn packed_bytes(&self) -> usize {
        self.data.as_ref().map_or(0, |data| data.packed_bytes)
    }

    /// O(1) snapshot of the current backing, excluding detached read pins.
    pub fn heap_bytes(&self) -> usize {
        self.data
            .as_ref()
            .map_or(0, |data| data.heap_bytes.load(Ordering::Relaxed))
    }

    /// Capture once per part cursor. No storage lock is held during the scan.
    pub fn view(&self) -> SeriesTimeView<'_> {
        let pins = self
            .blocks()
            .iter()
            .map(
                |block| match &*block.storage.read().expect("bounds lock poisoned") {
                    Storage::Heap(bytes) => Pin::Heap(bytes.clone()),
                    Storage::Paged(file, offset) => Pin::Paged(file.as_ref().clone(), *offset),
                },
            )
            .collect();
        SeriesTimeView { index: self, pins }
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = SeriesTimeBounds> + '_ {
        let view = self.view();
        (0..self.len).map(move |i| view.at(i))
    }
}

enum Pin {
    Heap(Arc<[u8]>),
    Paged(PageFile, usize),
}

impl Drop for Pin {
    fn drop(&mut self) {
        // The catalog's handle never calls as_ref(). Only the last reader can
        // release the mapping, and a later view can fault the same bytes back in.
        if let Self::Paged(file, _) = self {
            file.unpin();
        }
    }
}

/// A read pin for repeated lookups or a full scan, including across a storage swap.
pub struct SeriesTimeView<'a> {
    index: &'a SeriesTimeIndex,
    pins: Vec<Pin>,
}

impl SeriesTimeView<'_> {
    pub fn len(&self) -> usize {
        self.index.len
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    fn at(&self, i: usize) -> SeriesTimeBounds {
        let block = i / ROWS;
        let bytes = match &self.pins[block] {
            Pin::Heap(bytes) => bytes.as_ref(),
            Pin::Paged(file, offset) => &file.as_ref()[*offset..],
        };
        self.index.blocks()[block].read(bytes, i % ROWS)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = SeriesTimeBounds> + '_ {
        (0..self.len()).map(|i| self.at(i))
    }

    pub fn lookup(&self, id: SeriesId) -> Option<TimeRange> {
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let row = self.at(mid);
            match row.series_id.cmp(&id) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(row.time_range),
            }
        }
        None
    }
}

/// One scratch image for blocks from any number of parts and tablets.
#[derive(Default)]
pub struct SeriesTimeBatch {
    entries: Vec<(Arc<IndexData>, usize, Arc<[u8]>)>,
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
        let Some(data) = &index.data else { return };
        let storage = data.blocks[block]
            .storage
            .read()
            .expect("bounds lock poisoned");
        if let Storage::Heap(bytes) = &*storage {
            if !bytes.is_empty() {
                self.bytes += bytes.len();
                self.entries.push((data.clone(), block, bytes.clone()));
            }
        }
    }

    pub fn seal(self, writer: PageWriter) -> io::Result<()> {
        self.seal_with_counts(writer).map(|_| ())
    }

    /// Return the number of blocks and bytes actually moved. A competing
    /// successful seal may have already replaced one of the captured blocks.
    pub fn seal_with_counts(self, mut writer: PageWriter) -> io::Result<(usize, usize)> {
        if self.entries.is_empty() {
            return Ok((0, 0));
        }
        let mut offset = writer.position();
        writer.preflight(self.bytes)?;
        for (_, _, bytes) in &self.entries {
            writer.append(bytes)?;
        }
        let file = Arc::new(writer.seal()?);
        let mut moved = (0, 0);
        for (index, block, bytes) in self.entries {
            let mut storage = index.blocks[block]
                .storage
                .write()
                .expect("bounds lock poisoned");
            if matches!(&*storage, Storage::Heap(old) if Arc::ptr_eq(old, &bytes)) {
                *storage = Storage::Paged(file.clone(), offset);
                index.heap_bytes.fetch_sub(bytes.len(), Ordering::Relaxed);
                moved.0 += 1;
                moved.1 += bytes.len();
            }
            offset += bytes.len();
        }
        Ok(moved)
    }
}
