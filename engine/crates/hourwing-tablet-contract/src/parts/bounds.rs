// SPDX-License-Identifier: Apache-2.0
//! Immutable time indexes. This encoding is private to RAM and rebuildable scratch.
//! Part and manifest codecs still validate and encode the original logical entries.
use super::{SeriesId, SeriesTimeBounds, TimeRange};
use hourwing_faultfs::{PageFile, PageWriter};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, Weak};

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

pub(super) struct IndexData {
    blocks: Box<[Block]>,
    packed_bytes: usize,
    heap_bytes: AtomicUsize,
}

struct Block {
    base: [u64; 3],
    max_id: u64,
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
            max_id: high[0],
            width,
            storage: RwLock::new(Storage::Heap(bytes.into())),
        }
    }

    fn pin(&self) -> Pin {
        match &*self.storage.read().expect("bounds lock poisoned") {
            Storage::Heap(bytes) => Pin::Heap(bytes.clone()),
            Storage::Paged(file, offset) => Pin::Paged(file.as_ref().clone(), *offset),
        }
    }

    // Bitmap operations only need the first column.
    fn raw_id(&self, bytes: &[u8], row: usize) -> u64 {
        let pos = row * self.width.iter().copied().sum::<u8>() as usize;
        let width = self.width[0] as usize;
        let mut raw = [0; 8];
        raw[..width].copy_from_slice(&bytes[pos..pos + width]);
        self.base[0] + u64::from_le_bytes(raw)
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

    fn blocks(&self) -> &[Block] {
        self.data.as_ref().map_or(&[], |data| &data.blocks)
    }

    pub(super) fn shares_storage(&self, other: &Self) -> bool {
        std::ptr::eq(self.blocks(), other.blocks())
    }

    // Identify the stable owner, not the block payloads replaced during paging.
    pub(super) fn weak_data(&self) -> Weak<IndexData> {
        self.data.as_ref().map_or_else(Weak::new, Arc::downgrade)
    }

    // For sorted rows the minimum ID in each header is the first ID.
    // Return the candidate block and its actual length, including a short tail.
    fn block_for(&self, id: SeriesId) -> Option<(usize, usize)> {
        let blocks = self.blocks();
        let end = blocks.partition_point(|block| block.base[0] <= id.0);
        let i = end.checked_sub(1)?;
        // Reject gaps and IDs past the tail before accessing the packed bytes.
        if id.0 > blocks[i].max_id {
            return None;
        }
        Some((i, (self.len - i * ROWS).min(ROWS)))
    }

    pub(super) fn contains_id(&self, id: SeriesId) -> bool {
        let Some((i, count)) = self.block_for(id) else {
            return false;
        };
        let block = &self.blocks()[i];
        block.base[0] == id.0
            || block.max_id == id.0
            || block.find_id(block.pin().bytes(), count, id).is_some()
    }

    pub(super) fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.view().into_ids()
    }

    pub fn block_count(&self) -> usize {
        self.blocks().len()
    }

    /// Heap-resident block and index headers, even after payload paging.
    /// Excludes Arc control words, allocation overhead and reader-owned views.
    pub fn header_bytes(&self) -> usize {
        self.data.as_ref().map_or(0, |data| {
            size_of::<IndexData>() + size_of_val(&*data.blocks)
        })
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
        let pins = self.blocks().iter().map(Block::pin).collect();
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

impl Pin {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Heap(bytes) => bytes.as_ref(),
            Self::Paged(file, offset) => {
                #[cfg(test)]
                tests::PAGE_READS.set(tests::PAGE_READS.get() + 1);
                &file.as_ref()[*offset..]
            }
        }
    }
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

impl<'a> SeriesTimeView<'a> {
    pub fn len(&self) -> usize {
        self.index.len
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    fn at(&self, i: usize) -> SeriesTimeBounds {
        let block = i / ROWS;
        self.index.blocks()[block].read(self.pins[block].bytes(), i % ROWS)
    }

    fn raw_id(&self, i: usize) -> u64 {
        let block = i / ROWS;
        self.index.blocks()[block].raw_id(self.pins[block].bytes(), i % ROWS)
    }

    pub(super) fn into_ids(self) -> impl Iterator<Item = u64> + 'a {
        (0..self.len()).map(move |i| self.raw_id(i))
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = SeriesTimeBounds> + '_ {
        (0..self.len()).map(|i| self.at(i))
    }

    pub fn lookup(&self, id: SeriesId) -> Option<TimeRange> {
        let (i, count) = self.index.block_for(id)?;
        let block = &self.index.blocks()[i];
        let bytes = self.pins[i].bytes();
        let row = block.find_id(bytes, count, id)?;
        Some(block.read(bytes, row).time_range)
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

    #[test]
    fn constant_bounds_only_charge_headers_and_empty_indexes_charge_nothing() {
        let empty = SeriesTimeIndex::default();
        assert_eq!(empty.header_bytes(), 0);
        let singleton = SeriesTimeIndex::from(vec![SeriesTimeBounds {
            series_id: SeriesId(1),
            time_range: TimeRange::inclusive(2, 3).unwrap(),
        }]);
        assert_eq!(singleton.heap_bytes(), 0);
        assert_eq!(
            singleton.header_bytes(),
            size_of::<IndexData>() + size_of::<Block>()
        );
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
        let file = match &*index.blocks()[0].storage.read().unwrap() {
            Storage::Paged(file, _) => Arc::downgrade(file),
            Storage::Heap(_) => panic!("expected paged bounds"),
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
        let headers = index.header_bytes();
        assert_eq!(headers, size_of::<IndexData>() + 2 * size_of::<Block>());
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
        assert_eq!(index.header_bytes(), headers);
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
}
