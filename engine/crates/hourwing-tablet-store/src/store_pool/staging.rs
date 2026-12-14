// SPDX-License-Identifier: Apache-2.0
//! Copy-on-write staging in WAL order. Snapshots share whole chunks. Appending
//! transfers handles, and only a chunk straddling a cut needs to be split.

use super::{OriginSeq, ScopeId, SeriesId, TabletSeq, TimedSample};
use hourwing_tablet_contract::SampleValue;
use std::borrow::Cow;
use std::sync::Arc;

pub(super) const STAGING_CHUNK_CAP: usize = 4096;
// Small batches can keep filling an unshared full-row chunk. For larger
// homogeneous writes the savings easily cover a separate header and Arc.
pub(super) const MIN_FLOAT_BATCH: usize = 64;

type FullRow = (ScopeId, TimedSample);
pub(super) type FloatRow = (SeriesId, f64);

/// A verified header only applies to the immutable slice that supplied it.
/// Readers of legacy WAL records must still check the origin against the record.
pub(super) struct Batch<'a> {
    samples: &'a [TimedSample],
    scope: ScopeId,
    header: Option<FloatHeader>,
}

impl<'a> Batch<'a> {
    pub(super) fn new(scope: ScopeId, samples: &'a [TimedSample]) -> Option<Self> {
        samples.first()?;
        Some(Self {
            scope,
            samples,
            header: FloatHeader::for_batch(scope, samples),
        })
    }

    pub(super) fn bounds(&self, seq: TabletSeq) -> (i64, i64, bool) {
        if let Some(header) = self.header {
            return (
                header.timestamp_ms,
                header.timestamp_ms,
                header.origin.tablet_seq != seq.0,
            );
        }
        let mut lo = self.samples[0].timestamp_ms;
        let mut hi = lo;
        let mut mismatched = false;
        for sample in self.samples {
            lo = lo.min(sample.timestamp_ms);
            hi = hi.max(sample.timestamp_ms);
            mismatched |= sample.origin.tablet_seq != seq.0;
        }
        (lo, hi, mismatched)
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct FloatHeader {
    scope: ScopeId,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
}

impl FloatHeader {
    #[inline]
    pub(super) const fn new(
        scope: ScopeId,
        timestamp_ms: i64,
        start_timestamp_ms: i64,
        origin: OriginSeq,
    ) -> Self {
        Self {
            scope,
            timestamp_ms,
            start_timestamp_ms,
            origin,
        }
    }

    fn for_batch(scope: ScopeId, samples: &[TimedSample]) -> Option<Self> {
        if samples.len() < MIN_FLOAT_BATCH {
            return None;
        }
        let first = &samples[0];
        // Check the complete batch before changing staging, even across chunk
        // boundaries. Origin equality includes epoch, tablet_seq and ordinal.
        samples
            .iter()
            .all(|s| {
                s.timestamp_ms == first.timestamp_ms
                    && s.start_timestamp_ms == first.start_timestamp_ms
                    && s.origin == first.origin
                    && matches!(s.value, SampleValue::Float(_))
            })
            .then_some(Self {
                scope,
                timestamp_ms: first.timestamp_ms,
                start_timestamp_ms: first.start_timestamp_ms,
                origin: first.origin,
            })
    }

    #[inline]
    pub(super) const fn timestamp_ms(self) -> i64 {
        self.timestamp_ms
    }

    #[inline]
    pub(super) const fn start_timestamp_ms(self) -> i64 {
        self.start_timestamp_ms
    }

    #[inline]
    pub(super) const fn origin(self) -> OriginSeq {
        self.origin
    }

    #[inline]
    fn sample(self, (series_id, value): FloatRow) -> TimedSample {
        TimedSample {
            series_id,
            timestamp_ms: self.timestamp_ms,
            start_timestamp_ms: self.start_timestamp_ms,
            value: SampleValue::Float(value),
            origin: self.origin,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) enum Chunk {
    Full(Vec<FullRow>),
    Floats(FloatHeader, Vec<FloatRow>),
}

impl Chunk {
    #[inline]
    pub(super) fn as_floats(&self) -> Option<(FloatHeader, &[FloatRow])> {
        match self {
            Self::Floats(header, rows) => Some((*header, rows.as_slice())),
            Self::Full(_) => None,
        }
    }

    pub(super) fn to_timed_samples(&self) -> Vec<TimedSample> {
        match self {
            Self::Floats(header, rows) => rows.iter().map(|&row| header.sample(row)).collect(),
            Self::Full(rows) => rows.iter().map(|(_, s)| s.clone()).collect(),
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Full(rows) => rows.len(),
            Self::Floats(_, rows) => rows.len(),
        }
    }

    // Only a verified shared header can rule out every row without
    // inspecting the samples. Mixed chunks still need per-row checks.
    fn scan_len(&self, keep: &impl Fn(ScopeId, OriginSeq, i64) -> bool) -> usize {
        match self {
            Self::Floats(h, _) if !keep(h.scope, h.origin, h.timestamp_ms) => 0,
            _ => self.len(),
        }
    }

    #[inline]
    fn row(&self, offset: usize) -> (&ScopeId, Cow<'_, TimedSample>) {
        match self {
            Self::Full(rows) => {
                let (scope, sample) = &rows[offset];
                (scope, Cow::Borrowed(sample))
            }
            Self::Floats(header, rows) => (&header.scope, Cow::Owned(header.sample(rows[offset]))),
        }
    }

    // When a reader still owns the old chunk, copy each side exactly once.
    fn split(chunk: &mut Arc<Self>, at: usize) -> Arc<Self> {
        if let Some(unique) = Arc::get_mut(chunk) {
            return Arc::new(match unique {
                Self::Full(rows) => Self::Full(rows.split_off(at)),
                Self::Floats(header, rows) => Self::Floats(*header, rows.split_off(at)),
            });
        }
        let (head, tail) = match chunk.as_ref() {
            Self::Full(rows) => (
                Self::Full(rows[..at].to_vec()),
                Self::Full(rows[at..].to_vec()),
            ),
            Self::Floats(header, rows) => (
                Self::Floats(*header, rows[..at].to_vec()),
                Self::Floats(*header, rows[at..].to_vec()),
            ),
        };
        *chunk = Arc::new(head);
        Arc::new(tail)
    }
}

/// Position within one pinned snapshot. A selected read can keep one word
/// per match on 64-bit hosts, even when all staged samples are compact.
#[derive(Clone, Copy)]
pub(super) struct RowIndex(u64);

/// Metadata needed to filter a selected read, without reconstructing values.
pub(super) struct IndexedRow {
    pub(super) index: RowIndex,
    pub(super) scope: ScopeId,
    pub(super) series_id: SeriesId,
    pub(super) timestamp_ms: i64,
    pub(super) origin: OriginSeq,
}

/// Inline storage for 0 or 1 chunk to avoid per-tablet `Vec` heap allocations on every staged batch.
#[derive(Clone, Debug, Default)]
pub(super) enum ChunkList {
    #[default]
    Empty,
    One([Arc<Chunk>; 1]),
    Many(Vec<Arc<Chunk>>),
}

impl std::ops::Deref for ChunkList {
    type Target = [Arc<Chunk>];

    #[inline]
    fn deref(&self) -> &[Arc<Chunk>] {
        match self {
            Self::Empty => &[],
            Self::One(one) => one,
            Self::Many(vec) => vec,
        }
    }
}

impl std::ops::DerefMut for ChunkList {
    #[inline]
    fn deref_mut(&mut self) -> &mut [Arc<Chunk>] {
        match self {
            Self::Empty => &mut [],
            Self::One(one) => one,
            Self::Many(vec) => vec,
        }
    }
}

impl ChunkList {
    #[inline]
    fn push(&mut self, chunk: Arc<Chunk>) {
        match self {
            Self::Empty => *self = Self::One([chunk]),
            Self::One(_) => {
                let Self::One([first]) = std::mem::take(self) else {
                    unreachable!();
                };
                let mut vec = Vec::with_capacity(16);
                vec.push(first);
                vec.push(chunk);
                *self = Self::Many(vec);
            }
            Self::Many(vec) => vec.push(chunk),
        }
    }

    fn extend_from(&mut self, other: Self) {
        match other {
            Self::Empty => {}
            Self::One([chunk]) => self.push(chunk),
            Self::Many(mut vec) => match self {
                Self::Empty => *self = Self::Many(vec),
                Self::One(_) => {
                    let Self::One([first]) = std::mem::take(self) else {
                        unreachable!();
                    };
                    let mut combined = Vec::with_capacity(vec.len() + 1);
                    combined.push(first);
                    combined.append(&mut vec);
                    *self = Self::Many(combined);
                }
                Self::Many(dst) => dst.append(&mut vec),
            },
        }
    }

    fn split_off_at(&mut self, idx: usize) -> Self {
        match self {
            Self::Empty => Self::Empty,
            Self::One(_) => {
                if idx == 0 {
                    std::mem::take(self)
                } else {
                    Self::Empty
                }
            }
            Self::Many(vec) => {
                let mut tail = vec.split_off(idx);
                if vec.len() == 1 {
                    let first = vec.pop().expect("single remaining chunk");
                    *self = Self::One([first]);
                } else if vec.is_empty() {
                    *self = Self::Empty;
                }
                if tail.is_empty() {
                    Self::Empty
                } else if tail.len() == 1 {
                    Self::One([tail.pop().expect("single split chunk")])
                } else {
                    Self::Many(tail)
                }
            }
        }
    }

    fn drain_after(&mut self, idx: usize) -> impl Iterator<Item = Arc<Chunk>> + '_ {
        match self {
            Self::Many(vec) => vec.drain(idx + 1..),
            _ => unreachable!("drain_after only called when idx + 1 < len"),
        }
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(v) => v.capacity(),
        }
    }

    fn into_vec(self) -> Vec<Arc<Chunk>> {
        match self {
            Self::Empty => Vec::new(),
            Self::One([c]) => vec![c],
            Self::Many(v) => v,
        }
    }
}

#[derive(Debug, Default)]
#[cfg_attr(not(test), derive(Clone))]
pub(super) struct StagingRows {
    pub(super) chunks: ChunkList,
    pub(super) len: usize,
    pub(super) compact_len: usize,
}

impl StagingRows {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn compact_len(&self) -> usize {
        self.compact_len
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(test)]
    pub(super) fn back(&self) -> Option<(&ScopeId, Cow<'_, TimedSample>)> {
        self.chunks.last().map(|chunk| chunk.row(chunk.len() - 1))
    }

    fn writable_tail(&mut self) -> Option<&mut Vec<FullRow>> {
        match Arc::get_mut(self.chunks.last_mut()?)? {
            Chunk::Full(rows) if rows.len() < STAGING_CHUNK_CAP => Some(rows),
            _ => None,
        }
    }

    pub(super) fn push_back(&mut self, item: FullRow) {
        if let Some(rows) = self.writable_tail() {
            rows.push(item);
        } else {
            let mut rows = Vec::with_capacity(64);
            rows.push(item);
            self.chunks.push(Arc::new(Chunk::Full(rows)));
        }
        self.len += 1;
    }

    #[cfg(test)]
    pub(super) fn extend_batch(&mut self, scope: ScopeId, samples: &[TimedSample]) {
        if let Some(batch) = Batch::new(scope, samples) {
            self.extend_verified(batch);
        }
    }

    pub(super) fn extend_verified(&mut self, batch: Batch<'_>) {
        let Batch {
            samples,
            scope,
            header,
        } = batch;
        if let Some(header) = header {
            for batch in samples.chunks(STAGING_CHUNK_CAP) {
                let mut rows = Vec::with_capacity(batch.len());
                for s in batch {
                    let SampleValue::Float(value) = s.value else {
                        unreachable!("for_batch checked every value in this immutable slice");
                    };
                    rows.push((s.series_id, value));
                }
                self.chunks.push(Arc::new(Chunk::Floats(header, rows)));
            }
            self.compact_len += samples.len();
        } else {
            let mut remaining = samples;
            if let Some(rows) = self.writable_tail() {
                let take = remaining.len().min(STAGING_CHUNK_CAP - rows.len());
                rows.extend(remaining[..take].iter().cloned().map(|s| (scope, s)));
                remaining = &remaining[take..];
            }
            for batch in remaining.chunks(STAGING_CHUNK_CAP) {
                let rows = batch.iter().cloned().map(|s| (scope, s)).collect();
                self.chunks.push(Arc::new(Chunk::Full(rows)));
            }
        }
        self.len += samples.len();
    }

    #[inline]
    pub(super) fn push_float_rows(
        &mut self,
        header: FloatHeader,
        rows: Vec<FloatRow>,
    ) -> Option<Arc<Chunk>> {
        let total = rows.len();
        let single = if total <= STAGING_CHUNK_CAP {
            let chunk = Arc::new(Chunk::Floats(header, rows));
            let handle = Arc::clone(&chunk);
            self.chunks.push(chunk);
            Some(handle)
        } else {
            for slice in rows.chunks(STAGING_CHUNK_CAP) {
                self.chunks
                    .push(Arc::new(Chunk::Floats(header, slice.to_vec())));
            }
            None
        };
        self.compact_len += total;
        self.len += total;
        single
    }

    pub(super) fn push_full_rows(&mut self, scope: ScopeId, samples: &[TimedSample]) {
        let mut remaining = samples;
        if let Some(rows) = self.writable_tail() {
            let take = remaining.len().min(STAGING_CHUNK_CAP - rows.len());
            rows.extend(remaining[..take].iter().cloned().map(|s| (scope, s)));
            remaining = &remaining[take..];
        }
        for batch in remaining.chunks(STAGING_CHUNK_CAP) {
            let rows = batch.iter().cloned().map(|s| (scope, s)).collect();
            self.chunks.push(Arc::new(Chunk::Full(rows)));
        }
        self.len += samples.len();
    }

    #[inline]
    pub(super) fn push_chunk(&mut self, chunk: Arc<Chunk>) {
        let n = chunk.len();
        if chunk.as_floats().is_some() {
            self.compact_len += n;
        }
        self.len += n;
        self.chunks.push(chunk);
    }

    #[inline]
    pub(super) fn take_single_chunk(&mut self) -> Option<Arc<Chunk>> {
        if let ChunkList::One(_) = &self.chunks {
            let ChunkList::One([chunk]) = std::mem::take(&mut self.chunks) else {
                unreachable!();
            };
            self.len = 0;
            self.compact_len = 0;
            Some(chunk)
        } else {
            None
        }
    }

    pub(super) fn append(&mut self, other: Self) {
        self.chunks.extend_from(other.chunks);
        self.len += other.len;
        self.compact_len += other.compact_len;
    }

    pub(super) fn split_off(&mut self, at: usize) -> Self {
        if at >= self.len {
            return Self::new();
        }
        if at == 0 {
            return std::mem::take(self);
        }
        let mut remaining = at;
        let mut compact_head = 0;
        for idx in 0..self.chunks.len() {
            let chunk = &self.chunks[idx];
            let len = chunk.len();
            if matches!(chunk.as_ref(), Chunk::Floats(..)) {
                compact_head += remaining.min(len);
            }
            if remaining >= len {
                remaining -= len;
                continue;
            }
            let chunks = if remaining == 0 {
                self.chunks.split_off_at(idx)
            } else if idx + 1 == self.chunks.len() {
                ChunkList::One([Chunk::split(&mut self.chunks[idx], remaining)])
            } else {
                let mut tail = Vec::with_capacity(self.chunks.len() - idx);
                tail.push(Chunk::split(&mut self.chunks[idx], remaining));
                tail.extend(self.chunks.drain_after(idx));
                ChunkList::Many(tail)
            };
            let suffix = Self {
                chunks,
                len: self.len - at,
                compact_len: self.compact_len - compact_head,
            };
            self.len = at;
            self.compact_len = compact_head;
            return suffix;
        }
        unreachable!("staging length exceeds chunk contents");
    }

    pub(super) fn iter(&self) -> StagingRowsIter<'_> {
        self.into_iter()
    }

    pub(super) fn indexed_iter(&self) -> impl Iterator<Item = IndexedRow> + '_ {
        self.indexed_chunks(|_, _, _| true)
    }

    pub(super) fn scan_len(&self, keep: impl Fn(ScopeId, OriginSeq, i64) -> bool) -> usize {
        self.chunks.iter().map(|chunk| chunk.scan_len(&keep)).sum()
    }

    /// Keep original chunk numbers even across skipped chunks: sample_at
    /// addresses the pinned snapshot, not the filtered stream.
    pub(super) fn indexed_chunks<'a>(
        &'a self,
        keep: impl Fn(ScopeId, OriginSeq, i64) -> bool + 'a,
    ) -> impl Iterator<Item = IndexedRow> + 'a {
        let chunks = self.chunks.iter().enumerate();
        chunks.flat_map(move |(number, chunk)| {
            // Reserve a full chunk's range even for short chunks so lookup
            // needs neither a prefix table nor a scan through earlier chunks.
            let base = (number as u64)
                .checked_mul(STAGING_CHUNK_CAP as u64)
                .expect("staging chunk index overflow");
            (0..chunk.scan_len(&keep)).map(move |offset| {
                let index = RowIndex(base + offset as u64);
                match chunk.as_ref() {
                    Chunk::Full(rows) => {
                        let (scope, sample) = &rows[offset];
                        IndexedRow {
                            index,
                            scope: *scope,
                            series_id: sample.series_id,
                            timestamp_ms: sample.timestamp_ms,
                            origin: sample.origin,
                        }
                    }
                    Chunk::Floats(header, rows) => IndexedRow {
                        index,
                        scope: header.scope,
                        series_id: rows[offset].0,
                        timestamp_ms: header.timestamp_ms,
                        origin: header.origin,
                    },
                }
            })
        })
    }

    pub(super) fn sample_at(&self, index: RowIndex) -> Cow<'_, TimedSample> {
        let chunk = (index.0 / STAGING_CHUNK_CAP as u64) as usize;
        let offset = (index.0 % STAGING_CHUNK_CAP as u64) as usize;
        self.chunks[chunk].row(offset).1
    }
}

pub(super) struct StagingRowsIter<'a> {
    chunks: &'a [Arc<Chunk>],
    offset: usize,
}

impl<'a> Iterator for StagingRowsIter<'a> {
    type Item = (&'a ScopeId, Cow<'a, TimedSample>);

    fn next(&mut self) -> Option<Self::Item> {
        let chunk = self.chunks.first()?;
        let row = chunk.row(self.offset);
        self.offset += 1;
        if self.offset == chunk.len() {
            self.chunks = &self.chunks[1..];
            self.offset = 0;
        }
        Some(row)
    }
}

impl<'a> IntoIterator for &'a StagingRows {
    type Item = (&'a ScopeId, Cow<'a, TimedSample>);
    type IntoIter = StagingRowsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        StagingRowsIter {
            chunks: &self.chunks,
            offset: 0,
        }
    }
}

enum Drain {
    Full(std::vec::IntoIter<FullRow>),
    Floats(FloatHeader, std::vec::IntoIter<FloatRow>),
}

pub(super) struct StagingRowsIntoIter {
    chunks: std::vec::IntoIter<Arc<Chunk>>,
    current: Drain,
}

impl Iterator for StagingRowsIntoIter {
    type Item = FullRow;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let next = match &mut self.current {
                Drain::Full(rows) => rows.next(),
                Drain::Floats(header, rows) => {
                    rows.next().map(|r| (header.scope, header.sample(r)))
                }
            };
            if next.is_some() {
                return next;
            }
            self.current = match Arc::unwrap_or_clone(self.chunks.next()?) {
                Chunk::Full(rows) => Drain::Full(rows.into_iter()),
                Chunk::Floats(header, rows) => Drain::Floats(header, rows.into_iter()),
            };
        }
    }
}

impl IntoIterator for StagingRows {
    type Item = FullRow;
    type IntoIter = StagingRowsIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        StagingRowsIntoIter {
            chunks: self.chunks.into_vec().into_iter(),
            current: Drain::Full(Vec::new().into_iter()),
        }
    }
}

impl FromIterator<FullRow> for StagingRows {
    fn from_iter<T: IntoIterator<Item = FullRow>>(iter: T) -> Self {
        let mut out = Self::new();
        for item in iter {
            out.push_back(item);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_tablet_contract::ids::{Epoch, SlotId};
    use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint};
    use std::mem::size_of;

    fn floats(n: usize) -> Vec<TimedSample> {
        (0..n)
            .map(|i| {
                let bits = match i % 10 {
                    0 => 0,
                    1 => (-0.0_f64).to_bits(),
                    2 => 0x7ff0_0000_0000_0002, // Prometheus stale marker
                    3 => 0xfff8_0000_0000_0000 | i as u64,
                    4 => f64::INFINITY.to_bits(),
                    5 => f64::NEG_INFINITY.to_bits(),
                    6 => 1,
                    _ => (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15),
                };
                TimedSample {
                    series_id: SeriesId::encode(SlotId(1), (i + 1) as u64).unwrap(),
                    timestamp_ms: 42_000,
                    start_timestamp_ms: 40_000,
                    value: SampleValue::Float(f64::from_bits(bits)),
                    origin: OriginSeq::new(Epoch(3), TabletSeq(17), 7),
                }
            })
            .collect()
    }

    fn assert_sample(actual: &TimedSample, expected: &TimedSample) {
        assert_eq!(actual.series_id, expected.series_id);
        assert_eq!(actual.timestamp_ms, expected.timestamp_ms);
        assert_eq!(actual.start_timestamp_ms, expected.start_timestamp_ms);
        assert_eq!(actual.origin, expected.origin);
        match (&actual.value, &expected.value) {
            (SampleValue::Float(a), SampleValue::Float(b)) => assert_eq!(a.to_bits(), b.to_bits()),
            (SampleValue::Histogram(a), SampleValue::Histogram(b)) => assert!(Arc::ptr_eq(a, b)),
            _ => panic!("changed staged sample type"),
        }
    }

    fn assert_rows(rows: &StagingRows, expected: &[FullRow], compact: usize) {
        assert_eq!(rows.len(), expected.len());
        assert_eq!(rows.compact_len(), compact);
        let mut read = rows.iter();
        let mut indexed = rows.indexed_iter();
        let mut drained = rows.clone().into_iter();
        let mut expanded = 0;
        for (scope, sample) in expected {
            let (s, row) = read.next().unwrap();
            assert_eq!(s, scope);
            assert_sample(&row, sample);
            expanded += usize::from(matches!(row, Cow::Owned(_)));
            let meta = indexed.next().unwrap();
            assert_eq!(meta.scope, *scope);
            assert_eq!(meta.series_id, sample.series_id);
            assert_eq!(meta.timestamp_ms, sample.timestamp_ms);
            assert_eq!(meta.origin, sample.origin);
            assert_sample(&rows.sample_at(meta.index), sample);
            let (s, row) = drained.next().unwrap();
            assert_eq!(s, *scope);
            assert_sample(&row, sample);
        }
        assert_eq!(expanded, compact);
        assert!(read.next().is_none());
        assert!(indexed.next().is_none());
        assert!(drained.next().is_none());
    }

    #[test]
    fn batch_bounds_check_the_actual_record_even_for_a_shared_header() {
        let mut rows = floats(MIN_FLOAT_BATCH);
        let scope = ScopeId(3);
        assert!(Batch::new(scope, &[]).is_none());
        let compact = Batch::new(scope, &rows).unwrap();
        assert_eq!(compact.bounds(TabletSeq(17)), (42_000, 42_000, false));
        assert_eq!(compact.bounds(TabletSeq(18)), (42_000, 42_000, true));
        rows[1].timestamp_ms = -41;
        rows[2].timestamp_ms = 43_001;
        rows[MIN_FLOAT_BATCH - 1].origin = OriginSeq::new(Epoch(3), TabletSeq(18), 7);
        let full = Batch::new(scope, &rows).unwrap();
        assert_eq!(full.bounds(TabletSeq(17)), (-41, 43_001, true));
    }

    #[test]
    fn compact_batch_stores_only_two_words_per_float_and_one_header() {
        let mut rows = StagingRows::new();
        let batch = floats(625);
        rows.extend_batch(ScopeId(3), &batch);
        assert_eq!(rows.len(), 625);
        assert_eq!(rows.compact_len(), 625);
        assert_eq!(rows.chunks.len(), 1);
        let Chunk::Floats(_, values) = rows.chunks[0].as_ref() else {
            panic!("expected shared float header");
        };
        assert_eq!(size_of::<FloatRow>(), 16);
        assert_eq!(size_of::<RowIndex>(), 8);
        assert_eq!(values.len(), 625);
        assert_eq!(values.capacity(), 625);
        // Count reserved row storage, the chunk, Arc counters and the handle array.
        // Allocator-specific rounding and external WAL buffers are excluded.
        let bytes = values.capacity() * size_of::<FloatRow>()
            + size_of::<Chunk>()
            + 2 * size_of::<usize>()
            + rows.chunks.capacity() * size_of::<Arc<Chunk>>();
        assert!(bytes < 17 * batch.len(), "{bytes}");
        assert_sample(&rows.back().unwrap().1, batch.last().unwrap());
    }

    #[test]
    fn compact_requires_the_whole_batch_to_match_including_ordinal_and_type() {
        let scope = ScopeId(1);
        let mut rows = StagingRows::new();
        let batch = floats(MIN_FLOAT_BATCH);
        rows.extend_batch(scope, &[]);
        assert!(rows.chunks.is_empty());
        rows.extend_batch(scope, &batch[..MIN_FLOAT_BATCH - 1]);
        assert_eq!(rows.compact_len(), 0);
        rows.extend_batch(scope, &batch);
        assert_eq!(rows.compact_len(), MIN_FLOAT_BATCH);
        assert_eq!(rows.len(), 2 * MIN_FLOAT_BATCH - 1);

        let histogram = SampleValue::Histogram(Arc::new(Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum: 0.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Integer {
                count: 1,
                zero_count: 1,
                positive_deltas: vec![],
                negative_deltas: vec![],
            },
        }));
        for case in 0..7 {
            let mut batch = floats(STAGING_CHUNK_CAP + 1);
            let last = batch.last_mut().unwrap();
            match case {
                0 => last.timestamp_ms += 1,
                1 => last.start_timestamp_ms += 1,
                2 => last.origin.epoch += 1,
                3 => last.origin.tablet_seq += 1,
                4 => last.origin.ordinal += 1,
                5 => last.value = histogram.clone(),
                _ => batch.iter_mut().for_each(|s| s.value = histogram.clone()),
            }
            let mut staged = StagingRows::new();
            staged.extend_batch(scope, &batch);
            let expected: Vec<_> = batch.into_iter().map(|s| (scope, s)).collect();
            assert_rows(&staged, &expected, 0);
        }
    }

    #[test]
    fn compact_splits_preserve_snapshot_order_and_bits_across_mixed_boundaries() {
        let mut batch = floats(STAGING_CHUNK_CAP + 13);
        // Exact origin ties are legal in staging. Do not sort or deduplicate them.
        batch[1].series_id = batch[0].series_id;
        let a = ScopeId(1);
        let b = ScopeId(2);
        let mut rows = StagingRows::new();
        rows.push_back((b, batch[0].clone()));
        rows.extend_batch(a, &batch);
        let pinned = rows.clone();
        let mut suffix = StagingRows::new();
        suffix.extend_batch(b, &batch[..MIN_FLOAT_BATCH]);
        let handle = Arc::clone(&suffix.chunks[0]);
        rows.append(suffix);
        rows.extend_batch(a, &batch[..2]);
        rows.push_back((b, batch[2].clone()));
        assert!(Arc::ptr_eq(&handle, &rows.chunks[3]));
        assert!(Arc::ptr_eq(&pinned.chunks[1], &rows.chunks[1]));

        let mut expected = vec![(b, batch[0].clone())];
        expected.extend(batch.iter().cloned().map(|s| (a, s)));
        assert_rows(&pinned, &expected, batch.len());
        expected.extend(batch[..MIN_FLOAT_BATCH].iter().cloned().map(|s| (b, s)));
        expected.extend(batch[..2].iter().cloned().map(|s| (a, s)));
        expected.push((b, batch[2].clone()));
        let compact = batch.len() + MIN_FLOAT_BATCH;
        for cut in [
            0,
            1,
            2,
            STAGING_CHUNK_CAP,
            STAGING_CHUNK_CAP + 1,
            STAGING_CHUNK_CAP + 2,
            batch.len() + 1,
            compact,
            compact + 1,
            compact + 2,
            expected.len(),
            expected.len() + 1,
        ] {
            let mut head = rows.clone();
            let tail = head.split_off(cut);
            let at = cut.min(expected.len());
            let prefix = at.saturating_sub(1).min(compact);
            assert_rows(&head, &expected[..at], prefix);
            assert_rows(&tail, &expected[at..], compact - prefix);
            head.append(tail);
            assert_rows(&head, &expected, compact);
        }
        assert_rows(&rows, &expected, compact);
        drop(pinned);
        let tail = rows.split_off(100);
        assert_rows(&rows, &expected[..100], 99);
        assert_rows(&tail, &expected[100..], compact - 99);
    }
}
