// SPDX-License-Identifier: Apache-2.0
//! Immutable identity pages. Readers pin their generation through the ordinary
//! directory/allocator Arcs. A new write always goes to a mutable suffix or
//! overlay. Repacking does not change series IDs, origins or slot high waters.
mod overlay;
pub use overlay::{PreparedAllocatorFold, PreparedDirectoryFold};
mod runs;
mod window;
use super::*;
use hourwing_faultfs::{PageFile, PageKind, PageWriter, SharedPageBatch};
use runs::{Cut, Run};
use std::{
    io,
    mem::{size_of, size_of_val},
    ops::{Deref, Range},
};

#[derive(Clone, Debug)]
pub(super) enum Slab {
    Heap(Vec<u8>),
    File(PageFile, Range<usize>),
}

impl Deref for Slab {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Self::Heap(data) => data,
            Self::File(file, range) => &file.as_ref()[range.clone()],
        }
    }
}
impl Slab {
    fn unpin(&mut self) {
        #[cfg(test)]
        paging_tests::UNPIN_VISITS.set(paging_tests::UNPIN_VISITS.get() + 1);
        if let Self::File(file, _) = self {
            file.forget_view();
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Heap(bytes) => bytes.len(),
            Self::File(_, range) => range.len(),
        }
    }

    #[inline]
    pub(super) fn is_hot_mapped(&self) -> bool {
        match self {
            Self::Heap(_) => true,
            Self::File(file, _) => file.is_mapping_touched(),
        }
    }

    #[inline]
    pub(super) fn as_slice_with_budget(&self, kind_budget: u64) -> Option<&[u8]> {
        match self {
            Self::Heap(data) => Some(data),
            Self::File(file, range) => file
                .as_ref_if_within_budget(kind_budget)
                .map(|bytes| &bytes[range.clone()]),
        }
    }

    // Inspect the saved range without pinning a mapping via Deref.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(super) fn capacity(&self) -> usize {
        match self {
            Self::Heap(data) => data.capacity(),
            Self::File(..) => 0,
        }
    }
}

const SLOT: usize = 32;
const MAX_ENTRY: usize = 48;
const ALIAS: usize = 16;

#[inline]
fn word(data: &[u8], offset: usize) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&data[offset..offset + 8]);
    u64::from_le_bytes(bytes)
}

// One handle per run, including runs with no new label bytes. Its range
// contains one little-endian u64 end per slab, followed by the payload.
// Ends count label bytes from logical slab zero, excluding all tables and
// other columns. A merge can concatenate tables without rebasing any IDs,
// rewriting packed anchors or building a temporary array of offsets.
#[derive(Clone, Debug)]
struct SlabRun {
    ids: Range<usize>,
    base: usize,
    ends: Arc<[u64]>,
    bytes: Slab,
}

impl SlabRun {
    #[cfg(test)]
    fn parts(&self) -> (&[u8], &[u8]) {
        self.bytes.split_at(self.ids.len() * size_of::<u64>())
    }

    #[inline]
    fn slab_bounds(&self, id: usize) -> Option<Range<usize>> {
        let ends_bytes = self.ids.len().checked_mul(size_of::<u64>())?;
        let idx = id.checked_sub(self.ids.start)?;
        let end_off = usize::try_from(*self.ends.get(idx)?)
            .ok()
            .and_then(|end| end.checked_sub(self.base))?;
        let start_off = if idx == 0 {
            0
        } else {
            usize::try_from(*self.ends.get(idx - 1)?)
                .ok()
                .and_then(|end| end.checked_sub(self.base))?
        };
        let lo = ends_bytes.checked_add(start_off)?;
        let hi = ends_bytes.checked_add(end_off)?;
        (lo <= hi && hi <= self.bytes.len()).then_some(lo..hi)
    }

    #[inline]
    fn slab(&self, id: usize) -> &[u8] {
        let range = self.slab_bounds(id).expect("invalid scratch slab offset");
        &self.bytes[range]
    }

    #[inline]
    fn slab_with_budget(&self, id: usize, kind_budget: u64) -> Option<&[u8]> {
        let range = self.slab_bounds(id)?;
        let slice = self.bytes.as_slice_with_budget(kind_budget)?;
        slice.get(range)
    }

    fn compare_range_cold(&self, range: Range<usize>, expected: &[u8]) -> bool {
        if range.len() != expected.len() || range.end > self.bytes.len() {
            return false;
        }
        let mut buf = [0u8; 512];
        let mut off = 0usize;
        while off < expected.len() {
            let take = (expected.len() - off).min(buf.len());
            self.bytes.copy_at(range.start + off, &mut buf[..take]);
            if buf[..take] != expected[off..off + take] {
                return false;
            }
            off += take;
        }
        true
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct LabelSlabs {
    runs: Vec<SlabRun>,
    tail: Vec<Slab>,
    // Only the last heap slab can grow. Count the others once when
    // starting a new slab, using encoded lengths even for shared keys.
    prior_tail_bytes: usize,
}

impl LabelSlabs {
    pub(super) fn writable(&mut self) -> Option<&mut Vec<u8>> {
        match self.tail.last_mut()? {
            Slab::Heap(bytes) => Some(bytes),
            Slab::File(..) => unreachable!("mapped labels belong to immutable runs"),
        }
    }

    pub(super) fn push_slab(&mut self, bytes: Vec<u8>) {
        self.prior_tail_bytes = self.tail_bytes();
        self.tail.push(Slab::Heap(bytes));
    }

    fn tail_bytes(&self) -> usize {
        self.prior_tail_bytes + self.tail.last().map_or(0, Slab::len)
    }

    #[inline]
    fn frozen_len(&self) -> usize {
        self.runs.last().map_or(0, |run| run.ids.end)
    }

    pub(super) fn len(&self) -> usize {
        self.frozen_len() + self.tail.len()
    }

    #[inline]
    pub(super) fn is_slab_hot(&self, id: usize) -> bool {
        let frozen = self.frozen_len();
        if id >= frozen {
            return true;
        }
        let pos = self.runs.partition_point(|run| run.ids.end <= id);
        self.runs
            .get(pos)
            .is_none_or(|run| run.bytes.is_hot_mapped())
    }

    #[inline]
    pub(super) fn get_with_budget(&self, id: usize, kind_budget: u64) -> Option<&[u8]> {
        let frozen = self.frozen_len();
        if id >= frozen {
            return self.tail.get(id - frozen).map(Deref::deref);
        }
        let pos = self.runs.partition_point(|run| run.ids.end <= id);
        self.runs.get(pos)?.slab_with_budget(id, kind_budget)
    }

    /// Compare a packed label key against a cold paged slab via bounded
    /// positional `copy_at` reads without pinning the backing mapping.
    /// Coalesces header+middle and anchor prefix+suffix reads so typical shared
    /// entries perform at most 2 `copy_at` calls (1 for non-shared entries).
    pub(super) fn matches_packed_cold(
        &self,
        slab_idx: usize,
        offset: u32,
        len: u32,
        shared_bit: u32,
        header_len: usize,
        packed: &[u8],
    ) -> bool {
        if len as usize != packed.len() {
            return false;
        }
        let frozen = self.frozen_len();
        if slab_idx >= frozen {
            return false;
        }
        let pos = self.runs.partition_point(|run| run.ids.end <= slab_idx);
        let Some(run) = self.runs.get(pos) else {
            return false;
        };
        let Some(slab_range) = run.slab_bounds(slab_idx) else {
            return false;
        };
        let start = (offset & !shared_bit) as usize;
        if offset & shared_bit == 0 {
            let Some(lo) = slab_range.start.checked_add(start) else {
                return false;
            };
            let Some(hi) = lo.checked_add(packed.len()) else {
                return false;
            };
            if hi > slab_range.end {
                return false;
            }
            return run.compare_range_cold(lo..hi, packed);
        }
        if header_len != 8 {
            return false;
        }
        let Some(hdr_lo) = slab_range.start.checked_add(start) else {
            return false;
        };
        let Some(hdr_hi) = hdr_lo.checked_add(8) else {
            return false;
        };
        if hdr_hi > slab_range.end {
            return false;
        }
        // Coalesce header + middle into a single copy_at whenever bounded by 512 B.
        let mut hdr_mid_buf = [0u8; 512];
        let avail = slab_range.end - hdr_lo;
        let prefetch_len = 8usize
            .saturating_add(packed.len())
            .min(avail)
            .min(hdr_mid_buf.len());
        let prefetched_mid = prefetch_len >= 8 + packed.len().min(avail - 8);
        let read_len = if prefetched_mid { prefetch_len } else { 8 };
        run.bytes.copy_at(hdr_lo, &mut hdr_mid_buf[..read_len]);
        let field = |i: usize| u16::from_le_bytes([hdr_mid_buf[i], hdr_mid_buf[i + 1]]) as usize;
        let Some(base) = start.checked_sub(field(0)) else {
            return false;
        };
        let anchor_len = field(2);
        let Some(end) = base.checked_add(anchor_len) else {
            return false;
        };
        let prefix = field(4);
        let suffix = field(6);
        if prefix.saturating_add(suffix) > anchor_len {
            return false;
        }
        let Some(middle_len) = packed
            .len()
            .checked_sub(prefix)
            .and_then(|v| v.checked_sub(suffix))
        else {
            return false;
        };
        let Some(middle) = start.checked_add(header_len) else {
            return false;
        };
        let (Some(p_lo), Some(p_hi)) = (
            slab_range.start.checked_add(base),
            slab_range
                .start
                .checked_add(base)
                .and_then(|v| v.checked_add(prefix)),
        ) else {
            return false;
        };
        let (Some(m_lo), Some(m_hi)) = (
            slab_range.start.checked_add(middle),
            slab_range
                .start
                .checked_add(middle)
                .and_then(|v| v.checked_add(middle_len)),
        ) else {
            return false;
        };
        let (Some(s_lo), Some(s_hi)) = (
            end.checked_sub(suffix)
                .and_then(|v| slab_range.start.checked_add(v)),
            slab_range.start.checked_add(end),
        ) else {
            return false;
        };
        if p_hi > slab_range.end || m_hi > slab_range.end || s_hi > slab_range.end {
            return false;
        }
        let middle_expected = &packed[prefix..prefix + middle_len];
        if read_len >= 8 + middle_len {
            if &hdr_mid_buf[8..8 + middle_len] != middle_expected {
                return false;
            }
        } else if !run.compare_range_cold(m_lo..m_hi, middle_expected) {
            return false;
        }
        let prefix_expected = &packed[..prefix];
        let suffix_expected = &packed[packed.len() - suffix..];
        if prefix == 0 && suffix == 0 {
            return true;
        }
        if prefix > 0 && suffix > 0 && anchor_len <= 512 {
            let mut anchor_buf = [0u8; 512];
            run.bytes.copy_at(p_lo, &mut anchor_buf[..anchor_len]);
            return &anchor_buf[..prefix] == prefix_expected
                && &anchor_buf[anchor_len - suffix..anchor_len] == suffix_expected;
        }
        (prefix == 0 || run.compare_range_cold(p_lo..p_hi, prefix_expected))
            && (suffix == 0 || run.compare_range_cold(s_lo..s_hi, suffix_expected))
    }

    #[inline]
    pub(super) fn get(&self, id: usize) -> Option<&[u8]> {
        let frozen = self.frozen_len();
        if id >= frozen {
            return self.tail.get(id - frozen).map(Deref::deref);
        }
        let pos = self.runs.partition_point(|run| run.ids.end <= id);
        Some(self.runs[pos].slab(id))
    }

    pub(super) fn heap_bytes(&self) -> usize {
        self.runs.capacity() * size_of::<SlabRun>()
            + self
                .runs
                .iter()
                .map(|run| size_of_val(&*run.ends))
                .sum::<usize>()
            + self.tail.capacity() * size_of::<Slab>()
            + self.tail.iter().map(Slab::capacity).sum::<usize>()
    }

    fn append_suffix(
        &self,
        file: &mut PageWriter,
        cut: Cut<'_>,
        scratch: &mut Vec<u8>,
    ) -> io::Result<(usize, Vec<u64>)> {
        let merged = &self.runs[cut.kept.len()..];
        debug_assert_eq!(merged.len(), cut.merged.len());
        let total_slabs = merged.iter().map(|run| run.ends.len()).sum::<usize>() + self.tail.len();
        let mut ends = Vec::with_capacity(total_slabs);
        for run in merged {
            ends.extend_from_slice(&run.ends);
            write_words(file, &run.ends)?;
        }
        let mut end = cut
            .merged
            .last()
            .map_or(cut.slab_bytes(), |run| run.sealed_slab_bytes);
        for slab in &self.tail {
            end = end.checked_add(slab.len()).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "label arena size overflow")
            })?;
            let end_u64 = end as u64;
            ends.push(end_u64);
            file.append(&end_u64.to_le_bytes())?;
        }
        let start = file.position();
        for run in merged {
            run.bytes.append_range(
                file,
                run.ids.len() * size_of::<u64>()..run.bytes.len(),
                scratch,
            )?;
        }
        for slab in &self.tail {
            file.append(slab)?;
        }
        if cut.slab_bytes().checked_add(file.position() - start) != Some(end) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "inconsistent label payload",
            ));
        }
        Ok((end, ends))
    }
}

impl std::ops::Index<usize> for LabelSlabs {
    type Output = [u8];

    #[inline]
    fn index(&self, id: usize) -> &[u8] {
        self.get(id).expect("invalid label slab ID")
    }
}

fn write_words(file: &mut PageWriter, words: &[u64]) -> io::Result<()> {
    // Append a slot under one scratch-session check, preserving the
    // little-endian layout even on hosts with a different native order.
    let mut bytes = [0_u8; 64];
    for block in words.chunks(8) {
        for (dest, value) in bytes.chunks_exact_mut(8).zip(block) {
            dest.copy_from_slice(&value.to_le_bytes());
        }
        file.append(&bytes[..block.len() * 8])?;
    }
    Ok(())
}

impl CompactSeriesSlot {
    fn store_in(self, file: &mut PageWriter) -> io::Result<()> {
        write_words(
            file,
            &[
                self.origin_epoch,
                self.origin_seq,
                self.arena_meta,
                (u64::from(self.scope_id.0) << 32) | u64::from(self.origin_ordinal),
            ],
        )
    }
    #[inline]
    fn read_from(data: &[u8]) -> Self {
        let tail = word(data, 24);
        Self {
            origin_epoch: word(data, 0),
            origin_seq: word(data, 8),
            arena_meta: word(data, 16),
            scope_id: ScopeId((tail >> 32) as u32),
            origin_ordinal: tail as u32,
        }
    }
}

#[derive(Clone, Debug)]
struct Section {
    end: usize,
    bytes: Slab,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Column {
    // One section per run, including empty columns. Cumulative ends
    // allow a lookup without faulting in any earlier section.
    sections: Vec<Section>,
    tail: Vec<CompactSeriesSlot>,
    changes: BTreeMap<usize, CompactSeriesSlot>,
}

impl Column {
    #[inline]
    fn before(&self, count: usize) -> usize {
        self.sections[..count]
            .last()
            .map_or(0, |section| section.end)
    }
    #[inline]
    fn prefix_len(&self) -> usize {
        self.before(self.sections.len())
    }
    pub(super) fn len(&self) -> usize {
        self.prefix_len() + self.tail.len()
    }
    fn frozen(sections: &[Section], index: usize, point: bool) -> CompactSeriesSlot {
        let pos = sections.partition_point(|section| section.end <= index);
        let start = sections[..pos].last().map_or(0, |section| section.end);
        let offset = (index - start) * SLOT;
        let data = &sections[pos].bytes;
        if point || !data.is_hot_mapped() {
            let mut record = [0; SLOT];
            data.copy_at(offset, &mut record);
            CompactSeriesSlot::read_from(&record)
        } else {
            CompactSeriesSlot::read_from(&data[offset..])
        }
    }
    #[inline]
    pub(super) fn tail_slice(&self) -> (usize, &[CompactSeriesSlot]) {
        (self.prefix_len(), &self.tail)
    }
    #[inline]
    pub(super) fn get(&self, index: usize) -> Option<CompactSeriesSlot> {
        self.read(index, false)
    }
    // A catalog cut visits only recently changed IDs. The last record of
    // each slot can be a page apart once the historical prefix grows.
    #[inline]
    pub(super) fn point(&self, index: usize) -> Option<CompactSeriesSlot> {
        self.read(index, true)
    }
    #[inline]
    fn read(&self, index: usize, point: bool) -> Option<CompactSeriesSlot> {
        let prefix = self.prefix_len();
        if index < prefix {
            if let Some(change) = self.changes.get(&index) {
                return Some(*change);
            }
            Some(Self::frozen(&self.sections, index, point))
        } else {
            self.tail.get(index - prefix).copied()
        }
    }
    pub(super) fn existing_mut(&mut self, index: usize) -> &mut CompactSeriesSlot {
        let prefix = self.prefix_len();
        if index < prefix {
            return self
                .changes
                .entry(index)
                .or_insert_with(|| Self::frozen(&self.sections, index, true));
        }
        &mut self.tail[index - prefix]
    }
    fn append_suffix(
        &self,
        file: &mut PageWriter,
        kept: usize,
        scratch: &mut Vec<u8>,
    ) -> io::Result<()> {
        let mut start = self.before(kept);
        for section in &self.sections[kept..] {
            if start == section.end {
                continue;
            }
            let mut offset = 0;
            for (&index, slot) in self.changes.range(start..section.end) {
                let position = (index - start) * SLOT;
                section
                    .bytes
                    .append_range(file, offset..position, scratch)?;
                slot.store_in(file)?;
                offset = position + SLOT;
            }
            section
                .bytes
                .append_range(file, offset..section.bytes.len(), scratch)?;
            start = section.end;
        }
        for slot in &self.tail {
            slot.store_in(file)?;
        }
        Ok(())
    }
    pub(super) fn pad_gap(&mut self, gap: usize, copies: &mut usize, limit: usize) -> bool {
        if gap + 1 > self.tail.capacity() - self.tail.len() {
            // A jump must not double a large tail. Bound copying too, so
            // repeated jumps cannot force a reallocation on every insert.
            if self.tail.len() > limit - *copies {
                return false;
            }
            *copies += self.tail.len();
            self.tail.reserve_exact(gap + 1);
        }
        self.tail
            .resize(self.tail.len() + gap, CompactSeriesSlot::EMPTY);
        true
    }
    #[inline]
    pub(super) fn push(&mut self, entry: CompactSeriesSlot) {
        self.tail.push(entry);
    }
}

const SPARSE: usize = 8 + SLOT;

// At most one fence per occupied slot in an immutable run. A fresh ID
// above this slot's last sparse ID can still lie inside the run's ID range.
#[derive(Clone, Debug)]
struct SparseFence {
    last: SeriesId,
    end: usize,
}

#[derive(Clone, Debug)]
struct SparseRun {
    // Backfills can interleave runs. Skip disjoint ranges without pinning
    // any old page when appending beyond the previous high water.
    ids: std::ops::RangeInclusive<SeriesId>,
    fences: Arc<[SparseFence]>,
    bytes: Slab,
}

#[derive(Clone, Debug, Default)]
pub(super) struct SparseRows {
    // One entry per bucket run, including None for a dense-only cut.
    runs: Vec<Option<SparseRun>>,
    hot: BTreeMap<SeriesId, CompactSeriesSlot>,
    // Each promoted ID is counted once and remains hot until the full cut.
    shadowed: usize,
}
impl SparseRows {
    pub(super) fn is_empty(&self) -> bool {
        self.hot.is_empty() && self.runs.iter().all(Option::is_none)
    }
    fn sealed_entry(&self, id: SeriesId) -> Option<CompactSeriesSlot> {
        self.runs
            .iter()
            .rev()
            .flatten()
            .filter(|run| run.ids.contains(&id))
            .find_map(|run| Self::search(run, id))
    }
    fn search(run: &SparseRun, id: SeriesId) -> Option<CompactSeriesSlot> {
        let pos = run.fences.partition_point(|fence| fence.last < id);
        let fence = run.fences.get(pos)?;
        if fence.last.slot() != id.slot() {
            return None;
        }
        let mut left = run.fences[..pos].last().map_or(0, |f| f.end);
        let mut right = fence.end;
        let mut row = [0; SPARSE];
        while left < right {
            let middle = left + (right - left) / 2;
            run.bytes.copy_at(middle * SPARSE, &mut row);
            match word(&row, 0).cmp(&id.0) {
                std::cmp::Ordering::Less => left = middle + 1,
                std::cmp::Ordering::Greater => right = middle,
                std::cmp::Ordering::Equal => return Some(CompactSeriesSlot::read_from(&row[8..])),
            }
        }
        None
    }
    pub(super) fn get(&self, id: &SeriesId) -> Option<CompactSeriesSlot> {
        self.hot.get(id).copied().or_else(|| self.sealed_entry(*id))
    }
    pub(super) fn get_mut(&mut self, id: &SeriesId) -> Option<&mut CompactSeriesSlot> {
        if !self.hot.contains_key(id) {
            let row = self.sealed_entry(*id)?;
            // DenseSlotTable::insert also checks get_mut before inserting a
            // new ID, even under a dense hole. Only promotions overlap runs.
            self.shadowed += 1;
            self.hot.insert(*id, row);
        }
        self.hot.get_mut(id)
    }
    pub(super) fn insert(
        &mut self,
        id: SeriesId,
        row: CompactSeriesSlot,
    ) -> Option<CompactSeriesSlot> {
        self.hot.insert(id, row)
    }
    pub(super) fn iter(&self) -> SparseIter<'_> {
        self.suffix(0)
    }
    fn suffix(&self, kept: usize) -> SparseIter<'_> {
        debug_assert!(self.shadowed == 0 || kept == 0);
        SparseIter {
            hot: self.hot.iter().peekable(),
            cold: self.runs[kept..]
                .iter()
                .flatten()
                .map(|run| run.bytes.stream())
                .collect(),
        }
    }
}

pub(super) struct SparseIter<'a> {
    hot: std::iter::Peekable<std::collections::btree_map::Iter<'a, SeriesId, CompactSeriesSlot>>,
    // Nonempty, sorted streams. A sealed ID belongs to exactly one run.
    cold: Vec<window::Window<'a, Vec<u8>>>,
}

impl Iterator for SparseIter<'_> {
    type Item = (SeriesId, CompactSeriesSlot);
    fn next(&mut self) -> Option<Self::Item> {
        let first = self.hot.peek().map(|(&id, _)| id);
        let next = self
            .cold
            .iter_mut()
            .enumerate()
            .map(|(i, stream)| (SeriesId(word(stream.head(), 0)), i))
            .min();
        if let Some((id, i)) = next {
            if first.is_none_or(|entry| entry >= id) {
                let stream = &mut self.cold[i];
                let slot = CompactSeriesSlot::read_from(&stream.head()[8..SPARSE]);
                stream.advance(SPARSE);
                if stream.is_empty() {
                    self.cold.swap_remove(i);
                }
                if first != Some(id) {
                    return Some((id, slot));
                }
            }
        }
        self.hot.next().map(|(&id, &row)| (id, row))
    }
}

/// Frozen sorted buckets store fingerprints for narrowing only. Equality
/// always checks scope plus the full label bytes, including on a hash collision.
#[derive(Clone, Debug)]
pub(super) struct BucketPages {
    runs: Vec<Run>,
    shadowed: bool,
    trim_next: usize,
}

/// A bounded Bloom filter over every row in the immutable bucket stream.
/// A positive result still goes through the full scope and label comparison.
/// No space (or a saturated filter) simply means more cold page reads.
#[derive(Clone, Debug)]
pub(crate) struct FingerprintFilter {
    words: Arc<[u64]>,
    probes: u8,
}

impl FingerprintFilter {
    pub(crate) fn new(entries: usize, budget: usize) -> Self {
        let words = entries.div_ceil(4).min(budget / size_of::<u64>());
        // A fixed probe count sets nearly every bit on a long cold run.
        // Use (bits per entry) * ln(2), rounded and capped at seven probes.
        let probes = if words == 0 {
            0
        } else {
            let bits = (words as u128) * u128::from(u64::BITS);
            let count = entries as u128;
            ((bits * 693 + count * 500) / (count * 1000)).clamp(1, 7) as u8
        };
        Self {
            words: vec![0; words].into(),
            probes,
        }
    }

    fn positions(fingerprint: u64, words: usize, probes: u8) -> impl Iterator<Item = (usize, u64)> {
        let step = fingerprint.rotate_left(31) | 1;
        let bits = (words * u64::BITS as usize) as u64;
        (0..u64::from(probes)).map(move |probe| {
            let offset = fingerprint.wrapping_add(step.wrapping_mul(probe)) % bits;
            ((offset / 64) as usize, 1u64 << (offset % 64))
        })
    }

    pub(crate) fn inserter(&mut self) -> impl FnMut(u64) + '_ {
        // Only the completed filter can be shared. Acquire the private
        // slice once for the entire ordered stream, including old runs.
        let words = Arc::get_mut(&mut self.words).expect("private filter under construction");
        let probes = self.probes;
        move |fingerprint| {
            for (word, bit) in Self::positions(fingerprint, words.len(), probes) {
                words[word] |= bit;
            }
        }
    }

    pub(crate) fn may_contain(&self, fingerprint: u64) -> bool {
        Self::positions(fingerprint, self.words.len(), self.probes)
            .all(|(word, bit)| self.words[word] & bit != 0)
    }
}

fn slot_patch_bytes(slots: &DenseSlotTable) -> usize {
    slot_payload_bytes(slots, false)
}

// One pass over slot headers. Even with no new IDs a sealed column can
// have corrections, and a sparse row may shadow an older on-disk entry.
fn slot_payload_bytes(slots: &DenseSlotTable, include_tail: bool) -> usize {
    let mut bytes = slots.overflow.hot.len() * size_of::<(SeriesId, CompactSeriesSlot)>();
    for column in &slots.by_slot {
        bytes += column.changes.len() * size_of::<(usize, CompactSeriesSlot)>();
        if include_tail {
            bytes += column.tail.len() * SLOT;
        }
    }
    bytes
}

fn page_buffers(index: &Option<BucketPages>, slots: &DenseSlotTable) -> usize {
    index.as_ref().map_or(0, BucketPages::buffer_bytes)
        + slots.overflow.runs.capacity() * size_of::<Option<SparseRun>>()
        + slots
            .overflow
            .runs
            .iter()
            .flatten()
            .map(|run| size_of_val(&*run.fences))
            .sum::<usize>()
        + slots
            .by_slot
            .iter()
            .map(|column| column.sections.capacity() * size_of::<Section>())
            .sum::<usize>()
}

// Each scratch bucket already has a 64-bit offset. When its record
// stream fits in 32 bits, use the high half to rule out most misses before
// faulting in the records. No extra heap entries, file bytes or I/O on seal.
// Bucket selection uses at most the high 20 bits of the fingerprint.
#[inline]
fn bucket_mask(fingerprint: u64) -> u64 {
    let mask = (1u32 << (fingerprint & 31))
        | (1u32 << ((fingerprint >> 16) & 31))
        | (1u32 << ((fingerprint >> 32) & 31));
    u64::from(mask) << 32
}

struct BucketOffsets {
    words: Vec<u64>,
    narrow: bool,
}

impl BucketOffsets {
    fn new(buckets: usize) -> io::Result<Self> {
        Ok(Self {
            words: scratch(buckets + 1)?,
            narrow: true,
        })
    }

    fn advance(&mut self, bucket: usize, offset: u64) {
        // Include the sentinel in the decision. The last row may be the
        // only one to cross the 4 GiB boundary. Widen at most once per file.
        if self.narrow && offset > u64::from(u32::MAX) {
            for value in &mut self.words {
                *value &= u64::from(u32::MAX);
            }
            self.narrow = false;
        }
        self.words.resize(bucket + 1, offset);
    }

    fn record(&mut self, bucket: usize, offset: u64, fingerprint: u64) {
        self.advance(bucket, offset);
        if self.narrow {
            self.words[bucket] |= bucket_mask(fingerprint);
        }
    }
}

impl Run {
    #[cfg(test)]
    fn bucket(&self, fingerprint: u64) -> &[u8] {
        let range = self.bucket_range(fingerprint);
        if range.is_empty() {
            &[]
        } else {
            &self.data[range]
        }
    }

    #[cfg(test)]
    #[inline]
    fn bucket_range(&self, fingerprint: u64) -> Range<usize> {
        self.bucket_range_with_budget(fingerprint, 0)
    }

    #[inline]
    fn bucket_range_with_budget(&self, fingerprint: u64, kind_budget: u64) -> Range<usize> {
        #[cfg(test)]
        paging_tests::BUCKET_VISITS.set(paging_tests::BUCKET_VISITS.get() + 1);
        if self.data.is_empty() || !self.absent_filter.may_contain(fingerprint) {
            return 0..0;
        }
        let pos = ((fingerprint >> self.shift) as usize) * 8;
        let (first, second) = if let Some(offsets) = self.offsets.as_slice_with_budget(kind_budget)
        {
            let slice = &offsets[pos..pos + 16];
            (word(slice, 0), word(slice, 8))
        } else {
            let mut offsets = [0; 16];
            self.offsets.copy_at(pos, &mut offsets);
            (word(&offsets, 0), word(&offsets, 8))
        };
        let narrow = self.data.len() <= u32::MAX as usize;
        if narrow {
            let required = bucket_mask(fingerprint);
            if first & required != required {
                return 0..0;
            }
        }
        let offset_mask = if narrow {
            u64::from(u32::MAX)
        } else {
            u64::MAX
        };
        let start = (first & offset_mask) as usize;
        let end = (second & offset_mask) as usize;
        start..end
    }
}

impl BucketPages {
    pub(super) fn record_shadow(&mut self) {
        self.shadowed = true;
    }

    fn file_bytes(&self) -> usize {
        self.runs
            .iter()
            .fold(0usize, |sum, run| sum.saturating_add(run.file_size()))
    }

    fn buffer_bytes(&self) -> usize {
        self.runs.capacity() * size_of::<Run>()
            + self.runs.iter().map(Run::filter_bytes).sum::<usize>()
    }

    fn sealed(&self) -> &Run {
        self.runs.last().expect("sealed identity run")
    }

    pub(super) fn alias_matches(
        &self,
        fingerprint: u64,
        matches: impl Fn(&SeriesId) -> bool,
    ) -> bool {
        self.runs.iter().any(|run| {
            run.find(
                fingerprint,
                |_| ALIAS,
                |row| matches(&SeriesId(word(row, 8))).then_some(()),
            )
            .is_some()
        })
    }
}

// Scratch only. A SeriesId has 12 slot bits and 48 local bits. Use two spare
// bits to skip unrelated records without decoding their origins or fetching
// by_id. Identity origins and durability can differ from the by_id row.
const SHORT: u64 = 1 << 62;
const MEDIUM: u64 = 2 << 62;
const WIDTH_TAG: u64 = SHORT | MEDIUM;
const _: () = assert!(crate::ids::SLOTS_PER_GROUP <= 1 << 14);

fn frozen_width(data: &[u8]) -> usize {
    match word(data, 8) & WIDTH_TAG {
        SHORT => 32,
        MEDIUM => 40,
        0 => MAX_ENTRY,
        _ => unreachable!("invalid allocator scratch width"),
    }
}

#[cfg(test)]
fn frozen_rows(mut data: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        if data.is_empty() {
            return None;
        }
        let width = frozen_width(data);
        let (row, rest) = data.split_at(width);
        data = rest;
        Some(row)
    })
}

impl FlatIdentityEntry {
    fn read_from(data: &[u8]) -> Self {
        let id = word(data, 8);
        let first = word(data, 24);
        let (origin_epoch, origin_seq, scope, origin_ordinal) = match id & WIDTH_TAG {
            SHORT => (
                first >> 56,
                first & u64::from(u32::MAX),
                (first >> 48) as u8 as u32,
                (first >> 32) as u16 as u32,
            ),
            MEDIUM => {
                let tail = word(data, 32);
                (
                    first >> 32,
                    first & u64::from(u32::MAX),
                    (tail >> 32) as u32,
                    tail as u32,
                )
            }
            0 => {
                let tail = word(data, 40);
                (first, word(data, 32), (tail >> 32) as u32, tail as u32)
            }
            _ => unreachable!("invalid allocator scratch width"),
        };
        Self {
            fingerprint: word(data, 0),
            series_id: SeriesId(id & !WIDTH_TAG),
            arena_meta: word(data, 16),
            origin_epoch,
            origin_seq,
            scope_id: ScopeId(scope),
            origin_ordinal,
        }
    }

    fn store_in(&self, file: &mut PageWriter) -> io::Result<()> {
        let id = self.series_id.0;
        if id & WIDTH_TAG != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "allocator series ID out of range",
            ));
        }
        let scope = u64::from(self.scope_id.0);
        let ordinal = u64::from(self.origin_ordinal);
        let epoch = self.origin_epoch;
        let seq = self.origin_seq;
        let mut words = [
            self.fingerprint,
            id,
            self.arena_meta,
            epoch,
            seq,
            (scope << 32) | ordinal,
        ];
        let count = if epoch <= 0xff && scope <= 0xff && ordinal <= 0xffff && seq <= u32::MAX as u64
        {
            words[1] |= SHORT;
            words[3] = (epoch << 56) | (scope << 48) | (ordinal << 32) | seq;
            4
        } else if epoch <= u32::MAX as u64 && seq <= u32::MAX as u64 {
            words[1] |= MEDIUM;
            words[3] = (epoch << 32) | seq;
            words[4] = words[5];
            5
        } else {
            6
        };
        write_words(file, &words[..count])
    }
}

impl FlatAllocatorStore {
    pub(super) fn hot_contains(&self, fp: u64, scope: ScopeId, packed: &[u8]) -> bool {
        self.identity_table
            .find(fp, |entry| {
                entry.fingerprint == fp
                    && entry.scope_id == scope
                    && self
                        .arena
                        .matches(entry.slab_idx(), entry.offset(), entry.len(), packed)
            })
            .is_some()
    }

    // Probe the writable table before touching a frozen label page. A promoted
    // entry normally still points to the very same immutable bytes.
    fn hot_shadows(&self, row: &FlatIdentityEntry) -> bool {
        self.identity_table
            .find(row.fingerprint, |entry| {
                if entry.fingerprint != row.fingerprint
                    || entry.scope_id != row.scope_id
                    || entry.len() != row.len()
                {
                    return false;
                }
                if (entry.arena_meta ^ row.arena_meta) & !ARENA_FLAG_BIT == 0 {
                    return true;
                }
                let bytes = |e: &FlatIdentityEntry| {
                    self.arena
                        .parts(e.slab_idx(), e.offset(), e.len())
                        .into_iter()
                        .flatten()
                };
                bytes(entry).eq(bytes(row))
            })
            .is_some()
    }

    #[inline]
    pub(super) fn cold_identity(
        &self,
        fp: u64,
        scope: ScopeId,
        packed: &[u8],
    ) -> Option<FlatIdentityEntry> {
        self.cold_identity_with_budget(fp, scope, packed, 0)
    }

    #[inline]
    pub(super) fn cold_identity_with_budget(
        &self,
        fp: u64,
        scope: ScopeId,
        packed: &[u8],
        hot_budget: u64,
    ) -> Option<FlatIdentityEntry> {
        self.cold.as_ref()?.runs.iter().find_map(|run| {
            run.find_with_budget(fp, frozen_width, hot_budget, |row| {
                let e = FlatIdentityEntry::read_from(row);
                (e.scope_id == scope
                    && self.arena.matches_with_budget(
                        e.slab_idx(),
                        e.offset(),
                        e.len(),
                        packed,
                        hot_budget,
                    ))
                .then_some(e)
            })
        })
    }
}

struct Image {
    slabs: LabelSlabs,
    slots: DenseSlotTable,
    buckets: BucketPages,
}

// One bounded sorting buffer per builder, even if the initial tablet is large.
const SORT_LIMIT: usize = 32 << 20;
fn scratch<T>(count: usize) -> io::Result<Vec<T>> {
    if count.saturating_mul(std::mem::size_of::<T>()) > SORT_LIMIT {
        return Err(io::Error::new(
            io::ErrorKind::OutOfMemory,
            "identity scratch budget exceeded",
        ));
    }
    let mut items = Vec::new();
    items.try_reserve_exact(count).map_err(io::Error::other)?;
    Ok(items)
}
fn buckets_for(length: usize) -> usize {
    (length / 8).clamp(2, 1 << 20).next_power_of_two()
}
fn image_size(
    slabs: &LabelSlabs,
    slots: &DenseSlotTable,
    hot: usize,
    cut: Cut<'_>,
    width: usize,
) -> usize {
    let mut size = (buckets_for(cut.rows(slots.len)) + 1) * 8;
    // Only the merged suffix and the writable tail need space in this
    // file. The pool lock never faults in a previous generation.
    size = size.saturating_add((slabs.len() - cut.slabs()).saturating_mul(size_of::<u64>()));
    if let Some(last) = cut.merged.last() {
        size = size.saturating_add(last.sealed_slab_bytes - cut.slab_bytes());
    }
    size = size.saturating_add(slabs.tail_bytes());
    for column in &slots.by_slot {
        let rows = column.len() - column.before(cut.kept.len());
        size = size.saturating_add(rows.saturating_mul(SLOT));
    }
    for run in cut.merged {
        size = size.saturating_add(run.data.len());
    }
    for run in slots.overflow.runs[cut.kept.len()..].iter().flatten() {
        size = size.saturating_add(run.bytes.len());
    }
    // Promoted rows replace an equal-width record already counted above.
    let new_sparse = slots.overflow.hot.len() - slots.overflow.shadowed;
    size.saturating_add(new_sparse.saturating_mul(SPARSE))
        .saturating_add(hot.saturating_mul(width))
}

/// Read the writable table once in the normal case. An oversized table can
/// be rescanned by fingerprint range, using a single fixed-size sort buffer.
/// Identical fingerprints may span the entire range, so stream such runs.
fn visit_ordered<T>(
    source: impl ExactSizeIterator<Item = T> + Clone,
    limit: usize,
    key: &impl Fn(&T) -> u64,
    mut visit: impl FnMut(T) -> io::Result<()>,
) -> io::Result<()> {
    let mut rows = scratch::<T>(source.len().min(limit))?;
    if source.len() <= limit {
        rows.extend(source);
        rows.sort_unstable_by_key(key);
        return rows.into_iter().try_for_each(visit);
    }
    let mut pending = vec![(0, u64::MAX)];
    while let Some((low, high)) = pending.pop() {
        let mut smallest = u64::MAX;
        let mut largest = 0;
        let mut overflow = false;
        for row in source.clone() {
            let fp = key(&row);
            if fp < low || fp > high {
                continue;
            }
            smallest = smallest.min(fp);
            largest = largest.max(fp);
            if rows.len() < limit {
                rows.push(row)
            } else {
                overflow = true;
            }
        }
        if !overflow {
            rows.sort_unstable_by_key(key);
            rows.drain(..).try_for_each(&mut visit)?;
        } else if smallest == largest {
            rows.clear();
            source
                .clone()
                .filter(|row| key(row) == smallest)
                .try_for_each(&mut visit)?;
        } else {
            rows.clear();
            let cut = smallest + (largest - smallest) / 2;
            pending.push((cut + 1, largest));
            pending.push((smallest, cut));
        }
    }
    Ok(())
}

struct StagedImageParts {
    slab_range: Range<usize>,
    slab_ends: Vec<u64>,
    columns: Vec<Range<usize>>,
    sparse_bounds: Option<(SeriesId, SeriesId)>,
    sparse_fences: Vec<SparseFence>,
    sparse_range: Range<usize>,
    bucket_data_range: Range<usize>,
    bucket_offsets_range: Range<usize>,
    absent_filter: FingerprintFilter,
    shift: u32,
    sealed_slab_bytes: usize,
    kept_len: usize,
    cut_slabs: usize,
    cut_slab_bytes: usize,
}

impl StagedImageParts {
    fn into_image(
        self,
        pages: PageFile,
        slabs: &LabelSlabs,
        slots: &DenseSlotTable,
        kept_runs: &[Run],
    ) -> Image {
        let slice = |range| Slab::File(pages.clone(), range);
        let mut sparse = Vec::with_capacity(self.kept_len + 1);
        sparse.extend_from_slice(&slots.overflow.runs[..self.kept_len]);
        sparse.push(self.sparse_bounds.map(|(first, last)| SparseRun {
            ids: first..=last,
            fences: self.sparse_fences.into(),
            bytes: slice(self.sparse_range),
        }));
        let by_slot = slots
            .by_slot
            .iter()
            .zip(self.columns)
            .map(|(column, range)| {
                let mut sections = Vec::with_capacity(self.kept_len + 1);
                sections.extend_from_slice(&column.sections[..self.kept_len]);
                sections.push(Section {
                    end: column.len(),
                    bytes: slice(range),
                });
                Column {
                    sections,
                    ..Column::default()
                }
            })
            .collect();
        let mut arena = LabelSlabs::default();
        arena.runs.reserve_exact(self.kept_len + 1);
        arena.runs.extend_from_slice(&slabs.runs[..self.kept_len]);
        arena.runs.push(SlabRun {
            ids: self.cut_slabs..slabs.len(),
            base: self.cut_slab_bytes,
            ends: self.slab_ends.into(),
            bytes: slice(self.slab_range),
        });
        let mut runs = Vec::with_capacity(self.kept_len + 1);
        runs.extend_from_slice(&kept_runs[..self.kept_len]);
        runs.push(Run {
            absent_filter: self.absent_filter,
            data: slice(self.bucket_data_range),
            offsets: slice(self.bucket_offsets_range),
            shift: self.shift,
            sealed: slots.len,
            sealed_slabs: slabs.len(),
            sealed_slab_bytes: self.sealed_slab_bytes,
        });
        Image {
            slabs: arena,
            slots: DenseSlotTable {
                slot_start: slots.slot_start,
                by_slot,
                quick: slots.quick.clone(),
                overflow: SparseRows {
                    runs: sparse,
                    ..SparseRows::default()
                },
                dense_holes: slots.dense_holes,
                gap_copies: slots.gap_copies,
                len: slots.len,
            },
            buckets: BucketPages {
                runs,
                shadowed: false,
                trim_next: 0,
            },
        }
    }
}

/// Serialize one logical image into `file` starting at `base_offset`, returning
/// subrange-local offsets so callers can seal either standalone or inside a
/// shared immutable anonymous backing.
#[allow(clippy::too_many_arguments)]
fn stage_image_into<T>(
    file: &mut PageWriter,
    base_offset: usize,
    cut: Cut<'_>,
    slabs: &LabelSlabs,
    slots: &DenseSlotTable,
    hot: impl ExactSizeIterator<Item = T> + Clone,
    cold: impl Iterator<Item = T>,
    key: impl Fn(&T) -> u64,
    write_record: impl Fn(&T, &mut PageWriter) -> io::Result<()>,
) -> io::Result<StagedImageParts> {
    let slab_start = file.position() - base_offset;
    let mut copy_buffer = Vec::new();
    let (sealed_slab_bytes, slab_ends) = slabs.append_suffix(file, cut, &mut copy_buffer)?;
    let slab_end = file.position() - base_offset;
    let mut columns = scratch(slots.by_slot.len())?;
    for column in &slots.by_slot {
        let start = file.position() - base_offset;
        column.append_suffix(file, cut.kept.len(), &mut copy_buffer)?;
        columns.push(start..(file.position() - base_offset));
    }
    let sparse_start = file.position() - base_offset;
    let mut bounds = None;
    let mut fences = Vec::<SparseFence>::new();
    for (i, (id, slot)) in slots.overflow.suffix(cut.kept.len()).enumerate() {
        bounds.get_or_insert((id, id)).1 = id;
        let fence = SparseFence {
            last: id,
            end: i + 1,
        };
        match fences.last_mut() {
            Some(last) if last.last.slot() == id.slot() => *last = fence,
            _ => fences.push(fence),
        }
        file.append(&id.0.to_le_bytes())?;
        slot.store_in(file)?;
    }
    let start_abs = file.position();
    let start = start_abs - base_offset;
    let rows = cut.rows(slots.len);
    let buckets = buckets_for(rows);
    let shift = 64 - buckets.trailing_zeros();
    let mut offsets = BucketOffsets::new(buckets)?;
    let mut cold = cold.peekable();
    // After finding a label alias the directory still records every ID,
    // but later runs can have no reverse entries at all.
    let indexed = if hot.len() == 0 && cold.peek().is_none() {
        0
    } else {
        rows
    };
    let mut absent_filter = FingerprintFilter::new(indexed, cut.filter_budget);
    {
        let mut add_fingerprint = absent_filter.inserter();
        let mut emit = |row: T| -> io::Result<()> {
            let fingerprint = key(&row);
            add_fingerprint(fingerprint);
            let bucket = (fingerprint >> shift) as usize;
            offsets.record(bucket, (file.position() - start_abs) as u64, fingerprint);
            write_record(&row, &mut *file)
        };
        visit_ordered(hot, SORT_LIMIT / std::mem::size_of::<T>(), &key, |row| {
            while cold
                .peek()
                .is_some_and(|previous| key(previous) < key(&row))
            {
                if let Some(previous) = cold.next() {
                    emit(previous)?;
                }
            }
            emit(row)
        })?;
        cold.try_for_each(emit)?;
    }
    let end_abs = file.position();
    let end = end_abs - base_offset;
    offsets.advance(buckets, (end_abs - start_abs) as u64);
    write_words(file, &offsets.words)?;
    let length = file.position() - base_offset;
    Ok(StagedImageParts {
        slab_range: slab_start..slab_end,
        slab_ends,
        columns,
        sparse_bounds: bounds,
        sparse_fences: fences,
        sparse_range: sparse_start..start,
        bucket_data_range: start..end,
        bucket_offsets_range: end..length,
        absent_filter,
        shift,
        sealed_slab_bytes,
        kept_len: cut.kept.len(),
        cut_slabs: cut.slabs(),
        cut_slab_bytes: cut.slab_bytes(),
    })
}

/// Serialize in one pass. The temporary sort covers only the writable table.
/// Old buckets are already sorted, so they can be merged as a stream.
#[allow(clippy::too_many_arguments)]
fn build_image<T>(
    mut file: PageWriter,
    kind: PageKind,
    cut: Cut<'_>,
    slabs: &LabelSlabs,
    slots: &DenseSlotTable,
    hot: impl ExactSizeIterator<Item = T> + Clone,
    cold: impl Iterator<Item = T>,
    key: impl Fn(&T) -> u64,
    write_record: impl Fn(&T, &mut PageWriter) -> io::Result<()>,
) -> io::Result<Image> {
    let kept_runs = cut.kept;
    let staged = stage_image_into(
        &mut file,
        0,
        cut,
        slabs,
        slots,
        hot,
        cold,
        key,
        write_record,
    )?;
    let pages = file.seal_for_reads_with_kind(kind)?;
    Ok(staged.into_image(pages, slabs, slots, kept_runs))
}

struct DirectoryBase {
    store: Arc<CompactSeriesStore>,
    aliases: Arc<FlatAliasIndex>,
}

impl DirectoryBase {
    fn stage(
        &self,
        file: &mut PageWriter,
        base_offset: usize,
        filter_budget: usize,
    ) -> io::Result<StagedImageParts> {
        let arena = &self.store.arena;
        let hot = self.aliases.table.iter().map(|(fp, id)| (*fp, id.0));
        let cut = Cut::plan(&self.store.slots, &self.aliases.cold, filter_budget);
        let cold = runs::ordered(
            cut.merged.iter().map(|run| {
                run.data
                    .stream()
                    .rows(|_| ALIAS, |row| (word(row, 0), word(row, 8)))
            }),
            |row| row.0,
        );
        stage_image_into(
            file,
            base_offset,
            cut,
            &arena.slabs,
            &self.store.slots,
            hot,
            cold,
            |row| row.0,
            |row, out| write_words(out, &[row.0, row.1]),
        )
    }

    fn finish_staged(&self, staged: StagedImageParts, pages: PageFile) -> Self {
        let arena = &self.store.arena;
        let kept_runs = self
            .aliases
            .cold
            .as_ref()
            .map_or(&[][..], |index| index.runs.as_slice());
        let image = staged.into_image(pages, &arena.slabs, &self.store.slots, kept_runs);
        let compact = CompactLabelArena {
            name_str: arena.name_str.clone(),
            name_offsets: arena.name_offsets.clone(),
            name_map: arena.name_map.clone(),
            value_str: arena.value_str.clone(),
            value_offsets: arena.value_offsets.clone(),
            value_map: arena.value_map.clone(),
            recent_values: arena.recent_values.clone(),
            slabs: image.slabs,
            scratch: Vec::new(),
        };
        Self {
            store: Arc::new(CompactSeriesStore {
                arena: compact,
                slots: image.slots,
            }),
            aliases: Arc::new(FlatAliasIndex {
                table: hashbrown::HashTable::new(),
                cold: Some(image.buckets),
            }),
        }
    }

    fn page(&self, file: PageWriter, filter_budget: usize) -> io::Result<Self> {
        let arena = &self.store.arena;
        let hot = self.aliases.table.iter().map(|(fp, id)| (*fp, id.0));
        let cut = Cut::plan(&self.store.slots, &self.aliases.cold, filter_budget);
        let cold = runs::ordered(
            cut.merged.iter().map(|run| {
                run.data
                    .stream()
                    .rows(|_| ALIAS, |row| (word(row, 0), word(row, 8)))
            }),
            |row| row.0,
        );
        let image = build_image(
            file,
            PageKind::Directory,
            cut,
            &arena.slabs,
            &self.store.slots,
            hot,
            cold,
            |row| row.0,
            |row, out| write_words(out, &[row.0, row.1]),
        )?;
        let compact = CompactLabelArena {
            name_str: arena.name_str.clone(),
            name_offsets: arena.name_offsets.clone(),
            name_map: arena.name_map.clone(),
            value_str: arena.value_str.clone(),
            value_offsets: arena.value_offsets.clone(),
            value_map: arena.value_map.clone(),
            recent_values: arena.recent_values.clone(),
            slabs: image.slabs,
            scratch: Vec::new(),
        };
        Ok(Self {
            store: Arc::new(CompactSeriesStore {
                arena: compact,
                slots: image.slots,
            }),
            aliases: Arc::new(FlatAliasIndex {
                table: hashbrown::HashTable::new(),
                cold: Some(image.buckets),
            }),
        })
    }
}

impl FlatAllocatorStore {
    fn stage(
        &self,
        file: &mut PageWriter,
        base_offset: usize,
        filter_budget: usize,
    ) -> io::Result<StagedImageParts> {
        let hot = self.identity_table.iter().copied();
        let cut = Cut::plan(&self.by_id, &self.cold, filter_budget);
        let shadowed = self.cold.as_ref().is_some_and(|index| index.shadowed);
        let cold = runs::ordered(
            cut.merged.iter().map(|run| {
                run.data
                    .stream()
                    .rows(frozen_width, FlatIdentityEntry::read_from)
            }),
            |row| row.fingerprint,
        )
        .filter(|row| !shadowed || !self.hot_shadows(row));
        stage_image_into(
            file,
            base_offset,
            cut,
            &self.arena.slabs,
            &self.by_id,
            hot,
            cold,
            |row| row.fingerprint,
            FlatIdentityEntry::store_in,
        )
    }

    fn finish_staged(&self, staged: StagedImageParts, pages: PageFile) -> Self {
        let kept_runs = self
            .cold
            .as_ref()
            .map_or(&[][..], |index| index.runs.as_slice());
        let image = staged.into_image(pages, &self.arena.slabs, &self.by_id, kept_runs);
        Self {
            arena: PackedArena {
                slabs: image.slabs,
                anchor: 0..0,
            },
            by_id: image.slots,
            identity_table: hashbrown::HashTable::new(),
            cold: Some(image.buckets),
        }
    }

    fn page(&self, file: PageWriter, filter_budget: usize) -> io::Result<Self> {
        let hot = self.identity_table.iter().copied();
        let cut = Cut::plan(&self.by_id, &self.cold, filter_budget);
        let shadowed = self.cold.as_ref().is_some_and(|index| index.shadowed);
        let cold = runs::ordered(
            cut.merged.iter().map(|run| {
                run.data
                    .stream()
                    .rows(frozen_width, FlatIdentityEntry::read_from)
            }),
            |row| row.fingerprint,
        )
        .filter(|row| !shadowed || !self.hot_shadows(row));
        let image = build_image(
            file,
            PageKind::Allocator,
            cut,
            &self.arena.slabs,
            &self.by_id,
            hot,
            cold,
            |row| row.fingerprint,
            FlatIdentityEntry::store_in,
        )?;
        Ok(Self {
            arena: PackedArena {
                slabs: image.slabs,
                anchor: 0..0,
            },
            by_id: image.slots,
            identity_table: hashbrown::HashTable::new(),
            cold: Some(image.buckets),
        })
    }
}

enum Base {
    Directory(DirectoryBase),
    Allocator(Arc<FlatAllocatorStore>),
}

/// Captures only immutable base indexes. While pinned, concurrent edits go
/// into their existing copy-on-write deltas and stay visible after install.
pub struct IdentityPagePlan(Base, usize);
pub struct PreparedIdentityPages {
    original: Base,
    paged: Base,
}

impl DenseSlotTable {
    fn unpin(&mut self, slabs: &mut LabelSlabs, index: &mut BucketPages) -> Option<PageFile> {
        let mut out = Vec::with_capacity(1);
        self.unpin_matching(slabs, index, None, false, &mut out);
        out.pop()
    }

    fn unpin_matching(
        &mut self,
        slabs: &mut LabelSlabs,
        index: &mut BucketPages,
        min_idle: Option<std::time::Duration>,
        all_runs: bool,
        out: &mut Vec<PageFile>,
    ) {
        // Skip busy mappings. A pinned oldest run must not starve younger runs.
        let count = index.runs.len();
        for _ in 0..count {
            let pos = index.trim_next;
            index.trim_next = (pos + 1) % count;
            let run = &mut index.runs[pos];
            let Slab::File(file, _) = &run.data else {
                continue;
            };
            if file.try_is_touched() != Some(true) {
                continue;
            }
            if let Some(idle) = min_idle {
                if !file.is_idle_for(idle) {
                    continue;
                }
            }
            let candidate = file.clone();
            slabs.runs[pos].bytes.unpin();
            for column in &mut self.by_slot {
                column.sections[pos].bytes.unpin();
            }
            if let Some(sparse) = &mut self.overflow.runs[pos] {
                sparse.bytes.unpin();
            }
            run.data.unpin();
            run.offsets.unpin();
            out.push(candidate);
            if !all_runs {
                return;
            }
        }
    }

    fn buffer_bytes(&self) -> usize {
        self.by_slot
            .iter()
            .map(|column| column.tail.capacity() * std::mem::size_of::<CompactSeriesSlot>())
            .sum()
    }
}

fn sealed(index: &Option<BucketPages>) -> usize {
    index.as_ref().map_or(0, |pages| pages.sealed().sealed)
}

// Below the staggered row gate, count only newly encoded label payload.
// Defer small rewrites as the old image grows, but never let the cold
// size set an unbounded threshold for the next resident suffix.
// Hash growth or one mostly empty slab cannot trigger this path.
fn wide_tail(payload: usize, limit: usize, image_bytes: usize) -> bool {
    let floor = limit.saturating_mul(4).max(1 << 20);
    let required = image_bytes
        .div_ceil(32)
        .clamp(floor, floor.saturating_mul(2));
    payload >= required
}

fn eligible(
    slots: &DenseSlotTable,
    index: &Option<BucketPages>,
    minimum: usize,
    early_cut: Option<(usize, usize)>,
    slabs: &LabelSlabs,
    table_bytes: usize,
) -> bool {
    let old = sealed(index);
    let added = slots.len.saturating_sub(old);
    // Recovery already gated the work by input volume. A zero minimum
    // allows even a single new wide row to seal after a large cold prefix.
    // Online cuts grow geometrically up to twice the ordinary row gate.
    if added >= minimum.max(1).max((old / 3).min(minimum.saturating_mul(2))) {
        return true;
    }
    let minimum = minimum.max(1);
    // Long labels can fill the byte allowance with far fewer rows than the
    // ordinary cut, even before the first seal. Check live payload only.
    if added > 0
        && added < minimum
        && early_cut.is_some_and(|(_, limit)| {
            wide_tail(
                slabs.tail_bytes(),
                limit,
                index.as_ref().map_or(0, BucketPages::file_bytes),
            )
        })
    {
        return true;
    }
    if old == 0 {
        return false;
    }
    let target = early_cut.filter(|_| added >= minimum);
    let count_buffers = target.is_some_and(|(rows, _)| added >= rows);
    let mut changes = slots.overflow.hot.len();
    let mut bytes = table_bytes;
    for column in &slots.by_slot {
        changes = changes.saturating_add(column.changes.len());
        if count_buffers {
            bytes = bytes.saturating_add(column.tail.capacity() * size_of::<CompactSeriesSlot>());
        }
    }
    if changes >= minimum {
        return true;
    }
    let Some((rows, limit)) = target else {
        return false;
    };
    if added < rows {
        let Some(cold) = index else { return false };
        return wide_tail(slabs.tail_bytes(), limit, cold.file_bytes());
    }
    // Only count buffers retired by a cut. Dictionaries, filters, overlays
    // and mapped prefixes must never cause another rewrite. Count all
    // encoded bytes, but inspect spare capacity only in recent slabs.
    bytes = bytes.saturating_add(slabs.tail_bytes());
    for slab in slabs.tail.iter().rev().take(128) {
        if bytes >= limit {
            break;
        }
        bytes = bytes.saturating_add(slab.capacity() - slab.len());
    }
    bytes >= limit
}
impl ReplicaSeriesDirectory {
    /// Retire the clean working set only when no reader or builder shares it.
    pub fn unpin_identity_pages(&mut self) -> Option<PageFile> {
        if let (Some(store), Some(aliases)) = (
            Arc::get_mut(&mut self.store),
            Arc::get_mut(&mut self.fast_identities),
        ) {
            if let Some(index) = aliases.cold.as_mut() {
                return store.slots.unpin(&mut store.arena.slabs, index);
            }
        }
        None
    }

    /// Retire clean runs matching `min_idle` when uniquely owned; when `all_runs`
    /// is true, collects all eligible runs in this directory in one lock pass.
    pub fn unpin_identity_pages_matching(
        &mut self,
        min_idle: Option<std::time::Duration>,
        all_runs: bool,
        out: &mut Vec<PageFile>,
    ) {
        if let (Some(store), Some(aliases)) = (
            Arc::get_mut(&mut self.store),
            Arc::get_mut(&mut self.fast_identities),
        ) {
            if let Some(index) = aliases.cold.as_mut() {
                store
                    .slots
                    .unpin_matching(&mut store.arena.slabs, index, min_idle, all_runs, out);
            }
        }
    }

    /// Live filter payload and its shared subset, counted once per backing
    /// allocation. Only inspect pointers and sizes of bounded run lists.
    pub fn identity_filter_bytes(
        &self,
        primary: Option<&PrimarySeriesAllocator>,
    ) -> (usize, usize) {
        let directory = self
            .fast_identities
            .cold
            .as_ref()
            .map_or(&[][..], |index| index.runs.as_slice());
        let mut unique = directory.iter().map(Run::filter_bytes).sum::<usize>();
        let mut shared = 0;
        if let Some(index) = primary.and_then(|allocator| allocator.flat.cold.as_ref()) {
            for run in &index.runs {
                if directory
                    .iter()
                    .any(|other| Arc::ptr_eq(&other.absent_filter.words, &run.absent_filter.words))
                {
                    shared += run.filter_bytes();
                } else {
                    unique += run.filter_bytes();
                }
            }
        }
        (unique, shared)
    }

    /// Live label payload and slot corrections not counted in `identity_buffers`.
    /// Excludes B-tree nodes and older versions held by readers.
    pub fn identity_mutation_bytes(&self) -> (usize, usize) {
        (
            self.delta.payload_bytes(),
            slot_patch_bytes(&self.store.slots),
        )
    }

    /// Capacity of current heap-backed payload buffers and the staged row count.
    /// B-tree overhead, readers of older generations and mapped pages are separate.
    pub fn identity_buffers(&self) -> (usize, usize) {
        let arena = &self.store.arena;
        let bytes = arena.heap_bytes_estimate()
            + page_buffers(&self.fast_identities.cold, &self.store.slots)
            + (arena.name_map.capacity() + arena.value_map.capacity()) * std::mem::size_of::<u32>()
            + self.store.slots.buffer_bytes()
            + self.fast_identities.table.capacity() * ALIAS;
        (bytes, self.delta.len())
    }
    pub fn paged_identities(&self) -> usize {
        sealed(&self.fast_identities.cold)
    }
    /// Encoded labels in the writable arena, excluding sealed runs, unused
    /// capacity and the separate reader overlay. O(1) during WAL replay.
    pub fn unpaged_label_bytes(&self) -> usize {
        self.store.arena.slabs.tail_bytes()
    }

    /// Approximate unsealed payload in this generation, not resident memory.
    /// Count encoded label tails, slots (including gap padding), corrections,
    /// aliases and pending edits. Charge one inline bucket per pending hash,
    /// excluding collision spill, tree overhead, dictionaries, spare capacity,
    /// filters and sealed pages. O(slots), without reading IDs or page files.
    pub fn unpaged_work_bytes(&self) -> usize {
        self.unpaged_label_bytes()
            + slot_payload_bytes(&self.store.slots, true)
            + self.fast_identities.table.len() * ALIAS
            + self.delta.payload_bytes()
            + self.delta_identities.len() * size_of::<(u64, IdentityBucket)>()
    }

    pub fn page_plan(&self, minimum: usize) -> Option<IdentityPagePlan> {
        self.page_plan_with_budget(minimum, None)
    }
    /// Allow an earlier re-cut only after both (new rows, reclaimable bytes).
    pub fn page_plan_with_budget(
        &self,
        minimum: usize,
        early_cut: Option<(usize, usize)>,
    ) -> Option<IdentityPagePlan> {
        eligible(
            &self.store.slots,
            &self.fast_identities.cold,
            minimum,
            early_cut,
            &self.store.arena.slabs,
            self.fast_identities.table.allocation_size(),
        )
        .then(|| {
            IdentityPagePlan(
                Base::Directory(DirectoryBase {
                    store: self.store.clone(),
                    aliases: self.fast_identities.clone(),
                }),
                0,
            )
        })
    }
}
impl PrimarySeriesAllocator {
    /// Prefer an off-lock fold when a generation is large or shared. Regular
    /// seals share the pending maps and must not change their visibility.
    pub fn can_detach_for_paging(&self) -> bool {
        self.frozen.is_empty() && self.pending.small()
    }

    pub fn unpin_identity_pages(&mut self) -> Option<PageFile> {
        if let Some(flat) = Arc::get_mut(&mut self.flat) {
            if let Some(index) = flat.cold.as_mut() {
                return flat.by_id.unpin(&mut flat.arena.slabs, index);
            }
        }
        None
    }

    pub fn unpin_identity_pages_matching(
        &mut self,
        min_idle: Option<std::time::Duration>,
        all_runs: bool,
        out: &mut Vec<PageFile>,
    ) {
        if let Some(flat) = Arc::get_mut(&mut self.flat) {
            if let Some(index) = flat.cold.as_mut() {
                flat.by_id
                    .unpin_matching(&mut flat.arena.slabs, index, min_idle, all_runs, out);
            }
        }
    }

    /// Payload budget of the overlays and the slot corrections. Shared keys
    /// count in each overlay until that overlay drains.
    pub fn identity_mutation_bytes(&self) -> (usize, usize) {
        (
            self.overlays().map(|part| part.payload_bytes()).sum(),
            slot_patch_bytes(&self.flat.by_id),
        )
    }

    /// Capacity of heap-backed label, slot and hash-table payloads plus overlay row count.
    pub fn identity_buffers(&self) -> (usize, usize) {
        let bytes = self.flat.arena.heap_bytes_estimate()
            + page_buffers(&self.flat.cold, &self.flat.by_id)
            + self.flat.by_id.buffer_bytes()
            + self.flat.identity_table.capacity() * std::mem::size_of::<FlatIdentityEntry>();
        (bytes, self.overlays().map(|part| part.by_id.len()).sum())
    }
    pub fn paged_identities(&self) -> usize {
        sealed(&self.flat.cold)
    }

    /// Approximate unsealed payload in this generation, not resident memory.
    /// Includes encoded tails, slot padding and patches, hot identities and
    /// every overlay. Shared keys count in each map that retains them.
    /// Excludes tree overhead, spare capacity, filters and sealed pages.
    /// O(slots + bounded overlays), without reading IDs or page files.
    pub fn unpaged_work_bytes(&self) -> usize {
        self.flat.arena.slabs.tail_bytes()
            + slot_payload_bytes(&self.flat.by_id, true)
            + self.flat.identity_table.len() * MAX_ENTRY
            + self
                .overlays()
                .map(|part| part.payload_bytes())
                .sum::<usize>()
    }

    pub fn page_plan(&self, minimum: usize) -> Option<IdentityPagePlan> {
        self.page_plan_with_budget(minimum, None)
    }
    /// Allow an earlier re-cut only after both (new rows, reclaimable bytes).
    pub fn page_plan_with_budget(
        &self,
        minimum: usize,
        early_cut: Option<(usize, usize)>,
    ) -> Option<IdentityPagePlan> {
        eligible(
            &self.flat.by_id,
            &self.flat.cold,
            minimum,
            early_cut,
            &self.flat.arena.slabs,
            self.flat.identity_table.allocation_size(),
        )
        .then(|| IdentityPagePlan(Base::Allocator(self.flat.clone()), 0))
    }
}
impl IdentityPagePlan {
    pub fn with_filter_budget(mut self, bytes: usize) -> Self {
        self.1 = bytes;
        self
    }

    /// Owner category for shared anonymous backing coalescing.
    pub fn page_kind(&self) -> PageKind {
        match &self.0 {
            Base::Directory(_) => PageKind::Directory,
            Base::Allocator(_) => PageKind::Allocator,
        }
    }

    /// Upper bound including stale bucket rows superseded in the hot index.
    pub fn image_bytes(&self) -> usize {
        match &self.0 {
            Base::Directory(base) => image_size(
                &base.store.arena.slabs,
                &base.store.slots,
                base.aliases.table.len(),
                Cut::plan(&base.store.slots, &base.aliases.cold, self.1),
                ALIAS,
            ),
            Base::Allocator(base) => image_size(
                &base.arena.slabs,
                &base.by_id,
                base.identity_table.len(),
                Cut::plan(&base.by_id, &base.cold, self.1),
                MAX_ENTRY,
            ),
        }
    }
    pub fn prepare(self, file: PageWriter) -> io::Result<PreparedIdentityPages> {
        file.preflight(self.image_bytes())?;
        let paged = match &self.0 {
            Base::Directory(base) => Base::Directory(base.page(file, self.1)?),
            Base::Allocator(base) => Base::Allocator(Arc::new(base.page(file, self.1)?)),
        };
        Ok(PreparedIdentityPages {
            original: self.0,
            paged,
        })
    }

    /// Coalesce multiple same-kind identity seals into one shared, page-aligned,
    /// read-only anonymous backing file (one FD for the entire batch).
    pub fn prepare_batch(
        plans: Vec<Self>,
        writer: PageWriter,
        kind: PageKind,
    ) -> io::Result<Vec<PreparedIdentityPages>> {
        if plans.is_empty() {
            return Ok(Vec::new());
        }
        let mut batch: SharedPageBatch = writer.into_shared_batch(kind)?;
        let ps = batch.page_size();
        let expected_total = plans.iter().fold(0usize, |acc, plan| {
            let aligned = acc.saturating_add(ps - 1) / ps * ps;
            aligned.saturating_add(plan.image_bytes())
        });
        batch.preflight_batch(expected_total)?;
        let mut staged = Vec::with_capacity(plans.len());
        for plan in plans {
            let entry_kind = plan.page_kind();
            let start = batch.begin_subrange()?;
            let parts = match &plan.0 {
                Base::Directory(base) => base.stage(batch.writer_mut(), start, plan.1)?,
                Base::Allocator(base) => base.stage(batch.writer_mut(), start, plan.1)?,
            };
            batch.finish_subrange_with_kind(start, entry_kind)?;
            staged.push((plan.0, parts));
        }
        let files = batch.seal()?;
        let mut out = Vec::with_capacity(staged.len());
        for ((original, parts), pages) in staged.into_iter().zip(files) {
            let paged = match &original {
                Base::Directory(base) => Base::Directory(base.finish_staged(parts, pages)),
                Base::Allocator(base) => {
                    Base::Allocator(Arc::new(base.finish_staged(parts, pages)))
                }
            };
            out.push(PreparedIdentityPages { original, paged });
        }
        Ok(out)
    }
}
impl Base {
    fn runs(&self) -> Option<&BucketPages> {
        match self {
            Self::Directory(base) => base.aliases.cold.as_ref(),
            Self::Allocator(base) => base.cold.as_ref(),
        }
    }
}

impl PreparedIdentityPages {
    /// Adjacent seals on a primary often describe the same labels. Only the
    /// sealed bitmap may be shared. Reservations, IDs, origins and the normal
    /// per-index filter allowance remain independent. Run before publication.
    pub fn reuse_directory_filter(&mut self, prior: &Self) {
        let (Base::Allocator(target), Base::Directory(source)) = (&mut self.paged, &prior.paged)
        else {
            return;
        };
        let Some(index) = source.aliases.cold.as_ref() else {
            return;
        };
        let source = &index.sealed().absent_filter;
        let Some(run) = Arc::get_mut(target)
            .and_then(|base| base.cold.as_mut())
            .and_then(|index| index.runs.last_mut())
        else {
            return;
        };
        let target = &mut run.absent_filter;
        if !source.words.is_empty()
            && target.probes == source.probes
            && target.words == source.words
        {
            target.words = Arc::clone(&source.words);
        }
    }

    /// Logical file lengths for a seal. Return the new file, previous
    /// inputs it replaces and previous files it keeps without rewriting.
    pub fn seal_bytes(&self) -> (u64, u64, u64) {
        let old = self.original.runs().map_or(0, BucketPages::file_bytes);
        let new = self.paged.runs().expect("prepared pages have a sealed run");
        let written = new.sealed().file_size();
        let kept = new.file_bytes() - written;
        (written as u64, (old - kept) as u64, kept as u64)
    }

    /// Discard stale work after reset or promotion. The original indexes are
    /// held until the caller drops this handle outside its exclusive lock.
    pub fn install(
        &self,
        dir: &mut Arc<ReplicaSeriesDirectory>,
        allocator: Option<&mut Arc<PrimarySeriesAllocator>>,
    ) -> bool {
        match (&self.original, &self.paged) {
            (Base::Directory(old), Base::Directory(new)) => {
                if !Arc::ptr_eq(&dir.store, &old.store)
                    || !Arc::ptr_eq(&dir.fast_identities, &old.aliases)
                {
                    return false;
                }
                // Detach a reader only after checking both generations. The
                // store and alias table are Arcs. Only the overlay maps can
                // be copied here. Leave a large racing overlay for an
                // off-lock fold rather than cloning it under the pool lock.
                if Arc::strong_count(dir) > 1 && dir.overlay_maps_full() {
                    return false;
                }
                let live = Arc::make_mut(dir);
                live.store = new.store.clone();
                live.fast_identities = new.aliases.clone();
                true
            }
            (Base::Allocator(old), Base::Allocator(new)) => {
                let Some(live) = allocator else {
                    return false;
                };
                if !Arc::ptr_eq(old, &live.flat) {
                    return false;
                }
                // Keep all reservations and slot maxima from this handle,
                // even if a writer extended it after the plan was captured.
                let target = if live.can_detach_for_paging() {
                    Arc::make_mut(live)
                } else if let Some(unique) = Arc::get_mut(live) {
                    unique
                } else {
                    return false;
                };
                target.flat = new.clone();
                true
            }
            _ => false,
        }
    }
}
#[cfg(test)]
#[path = "allocator_tests.rs"]
mod allocator_tests;

#[cfg(test)]
mod paging_tests {
    use super::*;
    use hourwing_faultfs::{Fs, RealFs};

    thread_local! {
        pub(super) static BUCKET_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub(super) static UNPIN_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    fn check_image(slabs: &LabelSlabs, slots: &DenseSlotTable, index: &BucketPages) {
        assert_eq!(index.runs.len(), 1);
        let run = index.sealed();
        assert_eq!(slabs.len(), run.sealed_slabs);
        assert_eq!(slabs.runs.len(), 1);
        assert!(slabs.tail.is_empty());
        let check = |expected| {
            for part in slabs
                .runs
                .iter()
                .map(|run| &run.bytes)
                .chain(slots.by_slot.iter().map(|col| &col.sections[0].bytes))
                .chain(slots.overflow.runs.iter().flatten().map(|run| &run.bytes))
                .chain([&run.data, &run.offsets])
            {
                let Slab::File(file, _) = part else {
                    panic!("unsealed range")
                };
                assert_eq!(file.try_is_touched(), Some(expected));
            }
        };
        check(false);
        // Only the sparse prefix acquires a view. Every other handle, including
        // the bucket data used as the trim probe, must see the same transition.
        let sparse = slots.overflow.runs[0].as_ref().unwrap();
        assert!(!sparse.bytes.is_empty());
        check(false);
        assert_eq!(word(&sparse.bytes, 0), sparse.ids.start().0);
        check(true);
    }

    fn check_cold_trim(dir: &mut ReplicaSeriesDirectory, alloc: &mut PrimarySeriesAllocator) {
        let before = UNPIN_VISITS.get();
        for _ in 0..2 {
            assert!(dir.unpin_identity_pages().is_none());
            assert!(alloc.unpin_identity_pages().is_none());
        }
        assert_eq!(UNPIN_VISITS.get(), before);
        check_image(
            &dir.store.arena.slabs,
            &dir.store.slots,
            dir.fast_identities.cold.as_ref().unwrap(),
        );
        check_image(
            &alloc.flat.arena.slabs,
            &alloc.flat.by_id,
            alloc.flat.cold.as_ref().unwrap(),
        );
        let reader = dir.definitions_snapshot();
        assert!(dir.unpin_identity_pages().is_none());
        assert_eq!(UNPIN_VISITS.get(), before);
        drop(reader);
        assert!(dir.unpin_identity_pages().is_some());
        assert!(alloc.unpin_identity_pages().is_some());
        assert!(UNPIN_VISITS.get() > before);
    }

    fn indexes() -> (Arc<ReplicaSeriesDirectory>, Arc<PrimarySeriesAllocator>) {
        let slots = SlotRange::new(1, 1).unwrap();
        (
            Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots)),
            Arc::new(
                PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                    .unwrap(),
            ),
        )
    }

    fn label_row(local: u64, wide: bool) -> SeriesDef {
        let mut host = format!("server-{local:04}-shared-suffix");
        if wide {
            host.push_str(&"x".repeat((64 << 10) + local as usize));
        }
        SeriesDef {
            series_id: SeriesId::encode(SlotId(1), local).unwrap(),
            scope_id: ScopeId(1),
            canonical_labels: vec![CanonicalLabel::new("host", host).unwrap()],
            first_origin: OriginSeq::new(Epoch(2), TabletSeq(local), 0),
        }
    }

    #[test]
    fn catalog_membership_checks_do_not_pin_old_slot_columns_or_sparse_rows() {
        let slots = SlotRange::new(1, 3).unwrap();
        let mut dir = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        let mut alloc = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let mut defs = Vec::new();
        for (slot, locals) in [
            (1, vec![1, 2, 5000, 9000]),
            (2, vec![1]),
            (3, vec![1, 8000]),
        ] {
            for local in locals {
                let mut def = label_row(u64::from(slot) * 10000 + local, false);
                def.series_id = SeriesId::encode(SlotId(slot), local).unwrap();
                Arc::make_mut(&mut dir).apply_series_def_ref(&def).unwrap();
                Arc::make_mut(&mut alloc)
                    .restore_existing_ref(&def)
                    .unwrap();
                defs.push(def);
            }
        }
        seal_indexes(&mut dir, &mut alloc, 1);
        let snapshot = dir.definitions_snapshot();
        let slots = &snapshot.store.slots;
        let sparse = slots.overflow.runs[0].as_ref().unwrap();
        assert_eq!(sparse.fences.len(), 2);
        let Slab::File(file, _) = &sparse.bytes else {
            panic!("expected page file")
        };
        for def in &defs {
            assert!(snapshot.contains_series(def.series_id));
        }
        for (slot, local) in [(1, 3), (1, 7000), (1, 9001), (2, 5000), (3, 7999)] {
            let id = SeriesId::encode(SlotId(slot), local).unwrap();
            assert!(!snapshot.contains_series(id));
            assert!(snapshot.get(id).is_none());
        }
        assert_eq!(file.try_is_touched(), Some(false));
        for def in defs {
            assert_eq!(snapshot.get(def.series_id), Some(def));
        }
    }

    #[test]
    fn pinned_directory_keeps_one_packed_label_set_per_id_and_preserves_visibility() {
        let (mut directory, _) = indexes();
        let before = directory.definitions_snapshot();
        let mut packed_bytes = 0;
        let rows = (1..=1024)
            .map(|local| {
                let mut row = label_row(local, false);
                row.canonical_labels
                    .insert(0, CanonicalLabel::new("__name__", "latency").unwrap());
                for index in 0..13 {
                    row.canonical_labels
                        .push(CanonicalLabel::new(format!("key_{index:02}"), "東京🌱").unwrap());
                }
                row
            })
            .collect::<Vec<_>>();
        for row in &rows {
            packed_bytes += encode_canonical_label_bytes(&row.canonical_labels).len();
            Arc::make_mut(&mut directory)
                .apply_series_def(row.clone())
                .unwrap();
        }
        let bytes = directory.identity_mutation_bytes().0;
        assert_eq!(directory.identity_buffers().1, rows.len());
        assert_eq!(
            bytes,
            packed_bytes + size_of::<PendingDefinition>() * rows.len()
        );
        assert!(
            bytes <= packed_bytes + 64 * rows.len(),
            "pending {bytes}, packed {packed_bytes}"
        );
        assert!(before.all_defs().next().is_none());
        let row = &rows[6];
        let watermark = ReadWatermark::new(Epoch(2), TabletSeq(7));
        assert!(directory.matches_metric_visible(
            row.series_id,
            row.scope_id,
            watermark,
            "latency"
        ));
        assert!(!directory.matches_metric_visible(
            rows[7].series_id,
            row.scope_id,
            watermark,
            "latency"
        ));
        assert_eq!(
            directory.visible_series_in_scope(row.scope_id, watermark),
            rows[..7]
        );
        let mut names = Vec::new();
        assert!(directory.visit_labels(row.series_id, |name, value| {
            names.push((name, value));
            names.len() < 3
        }));
        assert_eq!(names[2], ("key_00", "東京🌱"));
        assert_eq!(names.len(), 3);
        assert!(directory.has_exact_definition_at_or_earlier(row));
        let mut conflict = row.clone();
        conflict.canonical_labels[14].value.push('!');
        assert!(!directory.has_exact_definition_at_or_earlier(&conflict));
        assert!(Arc::make_mut(&mut directory)
            .apply_series_def(conflict)
            .is_err());
        assert!(!directory.has_label_aliases());
        let mut alias = row.clone();
        alias.series_id = SeriesId::encode(SlotId(1), 1025).unwrap();
        Arc::make_mut(&mut directory)
            .apply_series_def(alias.clone())
            .unwrap();
        assert!(directory.has_label_aliases());
        drop(before);
        let prepared =
            PreparedDirectoryFold::prepare(directory.clone(), 1, (8, 128 << 10), 4096, || {
                RealFs::default().page_writer(&std::env::temp_dir())
            })
            .unwrap();
        let reader = directory.definitions_snapshot();
        assert!(prepared.install(&mut directory).is_some());
        assert_eq!(directory.identity_mutation_bytes().0, 0);
        for expected in rows.into_iter().chain([alias]) {
            assert_eq!(reader.get(expected.series_id).as_ref(), Some(&expected));
            assert_eq!(directory.get(expected.series_id).as_ref(), Some(&expected));
        }
        assert!(reader.all_defs().eq(directory.all_defs()));
    }

    #[test]
    fn overlay_payload_is_charged_on_insert_replacement_and_drain() {
        let mut entries = DeltaDefinitionsMap::default();
        let definition = label_row(1, false);
        let label = &definition.canonical_labels[0];
        let initial = size_of::<PendingDefinition>() + label.name.len() + label.value.len() + 2;
        let key = definition.series_id;
        entries.insert(key, PendingDefinition::pack(&definition));
        assert_eq!(entries.payload_bytes(), initial);
        let mut frozen = entries.clone();
        entries.insert(key, PendingDefinition::pack(&label_row(1, true)));
        assert_eq!(entries.payload_bytes(), initial + (64 << 10) + 1);
        assert_eq!(frozen.payload_bytes(), initial);
        frozen.remove(&key);
        frozen.remove(&key);
        assert_eq!(frozen.payload_bytes(), 0);
        let drained = std::mem::take(&mut entries);
        assert_eq!(entries.payload_bytes(), 0);
        assert_eq!(drained.payload_bytes(), initial + (64 << 10) + 1);

        let mut slots = DenseSlotTable::new(SlotRange::new(1, 1).unwrap());
        assert_eq!(slot_patch_bytes(&slots), 0);
        slots.by_slot[0].tail.reserve(64);
        assert_eq!(slot_payload_bytes(&slots, true), 0);
        slots.overflow.hot.insert(key, CompactSeriesSlot::default());
        slots.by_slot[0]
            .changes
            .insert(0, CompactSeriesSlot::default());
        assert_eq!(
            slot_patch_bytes(&slots),
            size_of::<(SeriesId, CompactSeriesSlot)>() + size_of::<(usize, CompactSeriesSlot)>()
        );
        assert_eq!(slot_payload_bytes(&slots, true), slot_patch_bytes(&slots));
    }

    #[test]
    fn seal_defers_a_large_shared_overlay_that_arrived_during_preparation() {
        let (mut dir, _) = indexes();
        Arc::make_mut(&mut dir)
            .apply_series_def(label_row(1, false))
            .unwrap();
        let writer = RealFs::default()
            .page_writer(&std::env::temp_dir())
            .unwrap()
            .unwrap();
        let pages = dir.page_plan(1).unwrap().prepare(writer).unwrap();
        for local in 2..=513 {
            Arc::make_mut(&mut dir)
                .apply_series_def(label_row(local, false))
                .unwrap();
        }
        let reader = dir.clone();
        assert!(dir.needs_overlay_fold(512 << 10));
        assert!(!pages.install(&mut dir, None));
        assert!(Arc::ptr_eq(&dir, &reader));
        drop(reader);
        // An unshared owner can swap the base without copying either map.
        assert!(pages.install(&mut dir, None));
        drop(pages);
        assert_eq!(dir.identity_buffers().1, 512);
        Arc::get_mut(&mut dir).unwrap().flush_fast_index_if_unique();
        assert_eq!(dir.identity_mutation_bytes(), (0, 0));
        assert!(dir.all_defs().eq((1..=513).map(|id| label_row(id, false))));
    }

    #[test]
    fn rotating_readers_cannot_pin_the_next_overlay_forever() {
        let root = std::env::temp_dir();
        let fs = RealFs::default();
        let mut dir = Arc::new(ReplicaSeriesDirectory::new(
            TabletId(1),
            SlotRange::new(1, 1).unwrap(),
        ));
        let mut next_id = 1;
        for round in 0..8 {
            let reader = dir.clone();
            let before = next_id;
            for local in before..before + 512 {
                Arc::make_mut(&mut dir)
                    .apply_series_def(label_row(local, false))
                    .unwrap();
            }
            next_id += 512;
            Arc::make_mut(&mut dir).flush_fast_index_if_unique();
            assert!(dir.needs_overlay_fold(512 << 10));
            let fold =
                PreparedDirectoryFold::prepare(dir.clone(), 512, (1024, 512 << 10), 4096, || {
                    fs.page_writer(&root)
                })
                .unwrap();
            let in_progress = dir.clone();
            let cache = Arc::new(crate::label_cache::LabelCache::new(1 << 16));
            let version = in_progress
                .posting_version
                .current
                .get_or_init(|| cache.new_version());
            if round % 2 == 1 {
                Arc::make_mut(&mut dir)
                    .apply_series_def(label_row(next_id, false))
                    .unwrap();
                next_id += 1;
            }
            let held_at_install = dir.clone();
            assert!(fold.install(&mut dir).is_some());
            if round % 2 == 0 {
                assert!(std::ptr::eq(
                    dir.posting_version.current.get().unwrap(),
                    version
                ));
            } else {
                assert!(dir.posting_version.current.get().is_none());
                assert!(std::ptr::eq(
                    in_progress.posting_version.current.get().unwrap(),
                    version
                ));
            }
            assert!(dir.identity_buffers().1 <= 1);
            // The geometric seal may wait for one more batch, never a
            // third one at this minimum. Include any concurrently added ID.
            assert!(dir.paged_identities() > 0);
            assert!(dir.len() - dir.paged_identities() < 1024);
            assert_eq!(reader.len() as u64, before - 1);
            assert!(!reader.contains_series(label_row(before, false).series_id));
            assert_eq!(in_progress.len() as u64, before + 511);
            assert_eq!(held_at_install.len(), dir.len());
            assert_eq!(dir.len() as u64, next_id - 1);
            assert!(!dir.needs_overlay_fold(512 << 10));
        }
        for local in 1..next_id {
            let row = label_row(local, false);
            assert_eq!(dir.get(row.series_id), Some(row));
        }
        let mut alias = label_row(1, false);
        alias.series_id = SeriesId::encode(SlotId(1), next_id).unwrap();
        Arc::make_mut(&mut dir).apply_series_def(alias).unwrap();
        assert!(dir.has_label_aliases());
    }

    #[test]
    fn overlay_fold_handles_wide_rows_and_refuses_conflicting_updates() {
        let mut dir = Arc::new(ReplicaSeriesDirectory::new(
            TabletId(1),
            SlotRange::new(1, 1).unwrap(),
        ));
        let reader = dir.clone();
        for local in 1..=2 {
            Arc::make_mut(&mut dir)
                .apply_series_def(label_row(local, true))
                .unwrap();
        }
        assert!(dir.needs_overlay_fold(128 << 10));
        let charged = dir.identity_mutation_bytes().0;
        assert!(charged >= 128 << 10);
        let fold = PreparedDirectoryFold::prepare(dir.clone(), 1024, (2048, 128 << 10), 0, || {
            panic!("tiny fold should not cut a new image")
        })
        .unwrap();
        let mut earlier = label_row(2, true);
        earlier.first_origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        Arc::make_mut(&mut dir)
            .apply_series_def(earlier.clone())
            .unwrap();
        assert!(fold.install(&mut dir).is_none());
        assert_eq!(dir.identity_mutation_bytes().0, charged);
        assert_eq!(dir.get(earlier.series_id), Some(earlier.clone()));
        let fresh =
            PreparedDirectoryFold::prepare(dir.clone(), 1024, (2048, 128 << 10), 0, || Ok(None))
                .unwrap();
        assert_eq!(fresh.install(&mut dir), Some((0, 0, 0)));
        assert_eq!(dir.identity_mutation_bytes().0, 0);
        assert_eq!(dir.get(earlier.series_id), Some(earlier));
        assert_eq!(dir.identity_buffers().1, 0);
        assert!(reader.is_empty());
        let mut replacement = Arc::new(ReplicaSeriesDirectory::new(
            TabletId(1),
            SlotRange::new(1, 1).unwrap(),
        ));
        assert!(fresh.install(&mut replacement).is_none());
        assert!(replacement.is_empty());
    }

    fn seal_indexes(
        dir: &mut Arc<ReplicaSeriesDirectory>,
        alloc: &mut Arc<PrimarySeriesAllocator>,
        expected_runs: usize,
    ) {
        for (i, plan) in [dir.page_plan(1), alloc.page_plan(1)]
            .into_iter()
            .enumerate()
        {
            let plan = plan.unwrap();
            let estimate = plan.image_bytes();
            let file = RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap();
            let pages = plan.prepare(file).unwrap();
            let written = pages.seal_bytes().0 as usize;
            assert!(written <= estimate);
            assert_eq!(pages.seal_bytes().2 > 0, expected_runs > 1);
            if i == 0 {
                assert_eq!(written, estimate);
            }
            assert!(pages.install(dir, Some(alloc)));
        }
        for slabs in [&dir.store.arena.slabs, &alloc.flat.arena.slabs] {
            assert_eq!(slabs.runs.len(), expected_runs);
            assert_eq!(slabs.tail.capacity(), 0);
            assert_eq!(slabs.tail_bytes(), 0);
            assert_eq!(
                slabs.heap_bytes(),
                expected_runs * size_of::<SlabRun>()
                    + slabs
                        .runs
                        .iter()
                        .map(|run| size_of_val(&*run.ends))
                        .sum::<usize>()
            );
        }
    }

    #[test]
    fn unpaged_work_follows_the_current_tail_and_pinned_edits() {
        let (mut dir, mut alloc) = indexes();
        assert_eq!(dir.unpaged_work_bytes(), 0);
        assert_eq!(alloc.unpaged_work_bytes(), 0);
        let first = label_row(1, false);
        Arc::make_mut(&mut alloc)
            .restore_existing_ref(&first)
            .unwrap();
        Arc::make_mut(&mut dir).apply_series_def(first).unwrap();
        let old = (dir.clone(), alloc.clone());
        let second = label_row(2, false);
        Arc::make_mut(&mut alloc)
            .restore_existing_ref(&second)
            .unwrap();
        Arc::make_mut(&mut dir).apply_series_def(second).unwrap();

        let staged_dir = dir.delta.payload_bytes() + size_of::<(u64, IdentityBucket)>();
        let staged_alloc = alloc.pending.payload_bytes();
        assert!(dir.delta.payload_bytes() > 0 && staged_alloc > 0);
        assert_eq!(
            dir.unpaged_work_bytes(),
            old.0.unpaged_work_bytes() + staged_dir
        );
        assert_eq!(
            alloc.unpaged_work_bytes(),
            old.1.unpaged_work_bytes() + staged_alloc
        );

        // Sealing the pinned base leaves only the second row in the overlays.
        seal_indexes(&mut dir, &mut alloc, 1);
        assert_eq!(dir.unpaged_work_bytes(), staged_dir);
        assert_eq!(alloc.unpaged_work_bytes(), staged_alloc);
        Arc::make_mut(&mut dir).flush_fast_index_if_unique();
        Arc::make_mut(&mut alloc).flush_fast_index_if_unique();
        assert_eq!(
            dir.unpaged_work_bytes(),
            dir.unpaged_label_bytes() + SLOT + ALIAS
        );
        assert_eq!(
            alloc.unpaged_work_bytes(),
            alloc.flat.arena.slabs.tail_bytes() + SLOT + MAX_ENTRY
        );

        seal_indexes(&mut dir, &mut alloc, 1);
        assert_eq!(dir.unpaged_work_bytes(), 0);
        assert_eq!(alloc.unpaged_work_bytes(), 0);
        assert!(old.0.unpaged_work_bytes() > 0 && old.1.unpaged_work_bytes() > 0);
    }

    #[test]
    fn empty_alias_runs_keep_ids_without_allocating_rejection_filters() {
        let (mut directory, mut allocator) = indexes();
        let mut expected = Vec::new();
        let mut seal = |state: &mut Arc<ReplicaSeriesDirectory>| {
            let plan = state.page_plan(1).unwrap().with_filter_budget(4096);
            let file = RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap();
            let built = plan.prepare(file).unwrap();
            assert!(built.install(state, Some(&mut allocator)));
        };
        for local in 1..=128 {
            let def = label_row(local, false);
            Arc::make_mut(&mut directory)
                .apply_series_def_ref(&def)
                .unwrap();
            expected.push(def);
        }
        let before = directory.definitions_snapshot();
        seal(&mut directory);
        for local in 129..=160 {
            let mut def = label_row(local, false);
            if local == 129 {
                def.canonical_labels = expected[0].canonical_labels.clone();
            }
            Arc::make_mut(&mut directory)
                .apply_series_def_ref(&def)
                .unwrap();
            assert!(directory.has_label_aliases());
            expected.push(def);
            if local == 152 || local == 160 {
                seal(&mut directory);
                let runs = &directory.fast_identities.cold.as_ref().unwrap().runs;
                assert!(runs.len() >= 2);
                assert!(runs[0].filter_bytes() > 0);
                for suffix in &runs[1..] {
                    assert_eq!(suffix.data.len(), 0);
                    assert_eq!(suffix.filter_bytes(), 0);
                    assert!(suffix.bucket(17).is_empty());
                }
                assert!(directory.all_defs().eq(expected.iter().cloned()));
                assert!(before.all_defs().eq(expected[..128].iter().cloned()));
            }
        }
    }

    #[test]
    fn adjacent_identity_seals_share_only_identical_bitmaps() {
        let seal = |plan: Option<IdentityPagePlan>, budget| {
            let writer = RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap();
            plan.unwrap()
                .with_filter_budget(budget)
                .prepare(writer)
                .unwrap()
        };
        for (same_keys, budget, expected) in [
            (true, 4096, (512, 512)),
            (false, 4096, (1024, 0)),
            (true, 16, (520, 0)),
            (true, 0, (512, 0)),
        ] {
            let (mut directory, mut allocator) = indexes();
            let allocated = |local| {
                let mut def = label_row(local, false);
                if !same_keys {
                    def.canonical_labels = label_row(256 + local, false).canonical_labels;
                }
                // The bitmap must never supply an ID or origin.
                def.first_origin = OriginSeq::new(Epoch(4), TabletSeq(local + 1), 0);
                def
            };
            for local in 1..=256 {
                Arc::make_mut(&mut directory)
                    .apply_series_def(label_row(local, false))
                    .unwrap();
                Arc::make_mut(&mut allocator)
                    .restore_existing(allocated(local))
                    .unwrap();
            }
            let old = directory.definitions_snapshot();
            let left = seal(directory.page_plan(1), 4096);
            let mut right = seal(allocator.page_plan(1), budget);
            let charge = right.seal_bytes();
            right.reuse_directory_filter(&left);
            assert_eq!(right.seal_bytes(), charge);
            assert!(left.install(&mut directory, Some(&mut allocator)));
            assert!(right.install(&mut directory, Some(&mut allocator)));
            assert_eq!(directory.identity_filter_bytes(Some(&allocator)), expected);
            assert_eq!(directory.identity_filter_bytes(None), (512, 0));
            for local in 1..=256 {
                let key = label_row(local, false);
                assert_eq!(old.get(key.series_id).as_ref(), Some(&key));
                assert!(directory.has_exact_definition_at_or_earlier(&key));
                let def = allocated(local);
                assert_eq!(
                    allocator
                        .find_existing(def.scope_id, SlotId(1), &def.canonical_labels)
                        .unwrap(),
                    Some(def)
                );
            }
        }
    }

    #[test]
    fn both_identity_indexes_obey_a_smaller_filter_budget_on_the_next_seal() {
        let (mut directory, mut allocator) = indexes();
        let mut end = 0;
        for (added, budget, expected_runs) in [
            (256, 2048, 1),
            (64, 2048, 2),
            (16, 2048, 3),
            (8, 64, 1),
            (8, 0, 1),
            (8, 7, 2),
        ] {
            for local in end + 1..=end + added {
                let def = label_row(local, false);
                Arc::make_mut(&mut allocator)
                    .restore_existing_ref(&def)
                    .unwrap();
                Arc::make_mut(&mut directory).apply_series_def(def).unwrap();
            }
            end += added;
            let old = directory.definitions_snapshot();
            for plan in [directory.page_plan(1), allocator.page_plan(1)] {
                let file = RealFs::default()
                    .page_writer(&std::env::temp_dir())
                    .unwrap()
                    .unwrap();
                let plan = plan.unwrap().with_filter_budget(budget);
                let estimate = plan.image_bytes();
                let sealed = plan.prepare(file).unwrap();
                assert!(sealed.seal_bytes().0 <= estimate as u64);
                assert!(sealed.install(&mut directory, Some(&mut allocator)));
            }
            for index in [&directory.fast_identities.cold, &allocator.flat.cold] {
                let runs = &index.as_ref().unwrap().runs;
                assert_eq!(runs.len(), expected_runs);
                let bytes: usize = runs.iter().map(Run::filter_bytes).sum();
                assert!(bytes <= budget);
                assert_eq!(bytes == 0, budget < 8);
            }
            for local in 1..=end {
                let def = label_row(local, false);
                assert_eq!(old.get(def.series_id).as_ref(), Some(&def));
                assert!(directory.has_exact_definition_at_or_earlier(&def));
                assert_eq!(
                    allocator
                        .find_existing(def.scope_id, SlotId(1), &def.canonical_labels)
                        .unwrap()
                        .as_ref(),
                    Some(&def)
                );
            }
        }
    }

    #[test]
    fn sparse_backfills_merge_only_the_suffix_until_a_cold_id_changes() {
        let (mut dir, mut alloc) = indexes();
        let mut expected = BTreeMap::new();
        // ID 10 starts sparse. The dense-only second run crosses it, leaving
        // a hole. Later runs interleave with each other and the first run.
        let batches = [
            (
                std::iter::once(10)
                    .chain((1000..1118).step_by(2))
                    .collect::<Vec<_>>(),
                1,
            ),
            ((1..=9).chain(11..=17).collect(), 2),
            (vec![1001, 1005, 1009, 1013], 3),
            (vec![1003, 1007], 3),
        ];
        for (locals, runs) in batches {
            for local in locals {
                let row = label_row(local, false);
                Arc::make_mut(&mut alloc)
                    .restore_existing_ref(&row)
                    .unwrap();
                Arc::make_mut(&mut dir)
                    .apply_series_def(row.clone())
                    .unwrap();
                expected.insert(row.series_id, row);
            }
            let before = dir.definitions_snapshot();
            seal_indexes(&mut dir, &mut alloc, runs);
            assert!(before.all_defs().eq(expected.values().cloned()));
            assert!(dir.all_defs().eq(expected.values().cloned()));
            assert!(SortedPackedDefsIter::new(
                &alloc.flat.by_id,
                &alloc.flat.arena,
                &alloc.pending_by_id()
            )
            .eq(expected.values().cloned().map(|def| (def, true))));
        }
        for (slots, buckets) in [
            (&dir.store.slots, dir.fast_identities.cold.as_ref().unwrap()),
            (&alloc.flat.by_id, alloc.flat.cold.as_ref().unwrap()),
        ] {
            assert_eq!(slots.dense_holes, 1);
            let runs = &slots.overflow.runs;
            assert_eq!(runs.len(), 3);
            assert_eq!(runs[0].as_ref().unwrap().bytes.len(), 60 * SPARSE);
            assert!(runs[1].is_none());
            assert_eq!(runs[2].as_ref().unwrap().bytes.len(), 6 * SPARSE);
            for (i, sparse) in runs.iter().enumerate() {
                let range = |part: &Slab| match part {
                    Slab::File(_, span) => span.clone(),
                    Slab::Heap(_) => panic!("expected sealed file"),
                };
                let start = range(&slots.by_slot[0].sections[i].bytes).end;
                let end = range(&buckets.runs[i].data).start;
                assert_eq!(
                    sparse.as_ref().map(|run| range(&run.bytes)),
                    (start != end).then_some(start..end)
                );
            }
        }
        // All three files were read. Releasing one run must also forget
        // its own sparse view, including the run after the empty section.
        for _ in 0..3 {
            assert!(Arc::make_mut(&mut dir)
                .unpin_identity_pages()
                .unwrap()
                .unpin());
            assert!(Arc::make_mut(&mut alloc)
                .unpin_identity_pages()
                .unwrap()
                .unpin());
        }
        for row in expected.values() {
            assert_eq!(dir.get(row.series_id).as_ref(), Some(row));
            assert_eq!(alloc.get(row.series_id).as_ref(), Some(row));
        }
        // Correct twice under the dense hole and append enough rows that
        // geometry alone would otherwise keep the old prefix.
        for (local, seq) in [(10, 5), (10, 1), (1011, 1011), (1015, 1015)] {
            let mut row = label_row(local, false);
            row.first_origin = OriginSeq::new(Epoch(2), TabletSeq(seq), 0);
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&row)
                .unwrap();
            Arc::make_mut(&mut dir)
                .apply_series_def(row.clone())
                .unwrap();
            expected.insert(row.series_id, row);
        }
        assert_eq!(dir.store.slots.overflow.shadowed, 1);
        assert!(dir.all_defs().eq(expected.values().cloned()));
        seal_indexes(&mut dir, &mut alloc, 1);
        assert_eq!(dir.store.slots.overflow.shadowed, 0);
        assert!(dir.all_defs().eq(expected.values().cloned()));
        assert!(dir
            .visible_series_in_scope(ScopeId(1), ReadWatermark::new(Epoch(2), TabletSeq(5)))
            .iter()
            .eq(expected
                .values()
                .filter(|row| row.first_origin.tablet_seq <= 5)));
        for row in expected.values() {
            assert_eq!(alloc.get(row.series_id).as_ref(), Some(row));
            assert_eq!(
                alloc
                    .find_existing(row.scope_id, SlotId(1), &row.canonical_labels)
                    .unwrap()
                    .as_ref(),
                Some(row)
            );
        }
    }

    #[test]
    fn sparse_runs_stay_bounded_and_a_higher_alias_folds_colliding_keys() {
        let (mut dir, mut alloc) = indexes();
        let mut rows = Vec::new();
        let mut first_file = 0;
        for (added, count) in [
            (180, 1),
            (80, 2),
            (39, 3),
            (19, 4),
            (9, 5),
            (3, 6),
            (1, 6),
            (1, 1),
        ] {
            let alias = count == 1 && !rows.is_empty();
            for _ in 0..added {
                let mut row = label_row(500_000 + rows.len() as u64, false);
                if alias {
                    row.canonical_labels = label_row(500_000, false).canonical_labels;
                }
                let packed = encode_canonical_label_bytes(&row.canonical_labels);
                Arc::make_mut(&mut alloc).upsert_identity_and_def(
                    77,
                    packed.as_slice(),
                    &row,
                    true,
                );
                rows.push(row);
            }
            let plan = alloc.page_plan(1).unwrap();
            let estimate = plan.image_bytes();
            let file = RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap();
            let pages = plan.prepare(file).unwrap();
            let (written, replaced, kept) = pages.seal_bytes();
            assert!(written as usize <= estimate);
            if first_file == 0 {
                first_file = written;
            } else if alias {
                assert_eq!(kept, 0);
                assert!(replaced > first_file);
            } else {
                assert!(kept >= first_file);
                assert!(estimate < first_file as usize);
            }
            assert!(pages.install(&mut dir, Some(&mut alloc)));
            assert_eq!(alloc.flat.by_id.overflow.runs.len(), count);
            assert_eq!(alloc.flat.cold.as_ref().unwrap().runs.len(), count);
            for row in [&rows[0], rows.last().unwrap()] {
                assert_eq!(alloc.get(row.series_id).as_ref(), Some(row));
            }
        }
        for (i, row) in rows.iter().enumerate() {
            let packed = encode_canonical_label_bytes(&row.canonical_labels);
            let hit = alloc
                .lookup_packed_entry(77, row.scope_id, &packed)
                .unwrap();
            let latest = if i == 0 { rows.last().unwrap() } else { row };
            assert_eq!(hit.series_id, latest.series_id);
            assert_eq!(hit.first_origin, latest.first_origin);
            assert_eq!(alloc.get(row.series_id).as_ref(), Some(row));
        }
    }

    #[test]
    fn multi_megabyte_identities_leave_both_overlays_and_survive_paging() {
        let (mut dir, mut alloc) = indexes();
        let make = |local| {
            let mut row = label_row(local, false);
            row.canonical_labels = (0..128)
                .map(|index| {
                    CanonicalLabel::new(format!("label_{index:03}"), format!("{local:0>16384}"))
                        .unwrap()
                })
                .collect();
            assert!(encode_canonical_label_bytes(&row.canonical_labels).len() > 2 << 20);
            row
        };
        for local in 1..=2 {
            let row = make(local);
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&row)
                .unwrap();
            Arc::make_mut(&mut dir).apply_series_def(row).unwrap();
        }
        assert_eq!(dir.identity_buffers().1, 0);
        assert_eq!(alloc.identity_buffers().1, 0);
        seal_indexes(&mut dir, &mut alloc, 1);
        assert_eq!(dir.paged_identities(), 2);
        assert_eq!(alloc.paged_identities(), 2);
        for local in 1..=2 {
            let row = make(local);
            assert_eq!(dir.get(row.series_id).as_ref(), Some(&row));
            assert_eq!(alloc.get(row.series_id).as_ref(), Some(&row));
            let restored = alloc
                .find_existing(row.scope_id, row.series_id.slot(), &row.canonical_labels)
                .unwrap();
            assert_eq!(restored.as_ref(), Some(&row));
        }
    }

    #[test]
    fn wide_rows_do_not_wait_for_a_fixed_fraction_of_a_large_cold_index() {
        let (mut dir, mut alloc) = indexes();
        let wide = |id| {
            let mut row = label_row(id, false);
            row.canonical_labels = (0..8)
                .map(|position| {
                    let value = format!("{id:04}{}", "x".repeat(8188));
                    CanonicalLabel::new(format!("key{position}"), value).unwrap()
                })
                .collect();
            row
        };
        let append =
            |dir: &mut Arc<ReplicaSeriesDirectory>, alloc: &mut Arc<PrimarySeriesAllocator>, id| {
                let row = wide(id);
                Arc::make_mut(alloc).restore_existing_ref(&row).unwrap();
                Arc::make_mut(dir).apply_series_def(row).unwrap();
            };
        // 68 MiB per cold index. The old 1/32 rule would require more
        // than two MiB of new labels to make either index eligible.
        let prefix = 1088;
        for id in 1..=prefix {
            append(&mut dir, &mut alloc, id);
        }
        seal_indexes(&mut dir, &mut alloc, 1);
        let early = Some((6144, 192 << 10));
        for id in prefix + 1..prefix + 32 {
            append(&mut dir, &mut alloc, id);
        }
        assert!(dir.page_plan_with_budget(4096, early).is_none());
        assert!(alloc.page_plan_with_budget(4096, early).is_none());
        append(&mut dir, &mut alloc, prefix + 32);
        for plan in [
            dir.page_plan_with_budget(4096, early),
            alloc.page_plan_with_budget(4096, early),
        ] {
            let writer = RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap();
            let pages = plan.unwrap().prepare(writer).unwrap();
            let (written, replaced, kept) = pages.seal_bytes();
            assert!(kept >= 68 << 20 && written < 3 << 20 && replaced == 0);
            assert!(pages.install(&mut dir, Some(&mut alloc)));
        }
        assert_eq!(
            (dir.identity_buffers().1, alloc.identity_buffers().1),
            (0, 0)
        );
        for id in [1, prefix, prefix + 1, prefix + 32] {
            let row = wide(id);
            assert_eq!(dir.get(row.series_id).as_ref(), Some(&row));
            assert_eq!(alloc.get(row.series_id).as_ref(), Some(&row));
        }
    }

    #[test]
    fn cold_slab_growth_keeps_heap_and_trim_work_constant() {
        let (mut dir, mut alloc) = indexes();
        let mut baseline = None;
        let mut previous = 0;
        // One oversized record per slab. No dictionaries, filters or hot
        // buffers grow between measurements of the two public estimates.
        for total in [2, 12, 64] {
            for local in previous + 1..=total {
                let row = label_row(local, true);
                Arc::make_mut(&mut alloc)
                    .restore_existing_ref(&row)
                    .unwrap();
                Arc::make_mut(&mut dir).apply_series_def(row).unwrap();
            }
            seal_indexes(&mut dir, &mut alloc, 1);
            let buffers = (dir.identity_buffers(), alloc.identity_buffers());
            let base = *baseline.get_or_insert(buffers);
            // Each sealed slab adds only one cached u64 end offset (8 B/slab);
            // no dictionaries, filters or hot buffers grow between cuts.
            let expected_ends_delta = (total as usize - 2) * size_of::<u64>();
            assert_eq!(buffers.0, (base.0 .0 + expected_ends_delta, base.0 .1));
            assert_eq!(buffers.1, (base.1 .0 + expected_ends_delta, base.1 .1));
            for slabs in [&dir.store.arena.slabs, &alloc.flat.arena.slabs] {
                assert_eq!(slabs.len(), total as usize);
                let (ends, data) = slabs.runs[0].parts();
                assert_eq!(ends.len(), total as usize * 8);
                assert_eq!(word(ends, ends.len() - 8), data.len() as u64);
                assert!(data.len() > (total as usize) << 16);
            }
            let visits = UNPIN_VISITS.get();
            for mut page in [
                Arc::make_mut(&mut dir).unpin_identity_pages().unwrap(),
                Arc::make_mut(&mut alloc).unpin_identity_pages().unwrap(),
            ] {
                assert!(page.unpin());
            }
            // One slab range, one dense column, bucket data and bucket offsets.
            assert_eq!(UNPIN_VISITS.get() - visits, 2 * 4);
            for local in [1, previous + 1, total] {
                let row = label_row(local, true);
                assert_eq!(dir.get(row.series_id).as_ref(), Some(&row));
                assert_eq!(alloc.get(row.series_id).as_ref(), Some(&row));
            }
            previous = total;
        }
    }

    #[test]
    fn slab_coordinates_survive_suffix_merge_then_correction_and_alias_fold() {
        let (mut dir, mut alloc) = indexes();
        let row = |id| label_row(id, id % 4 == 3);
        let mut before_merge = None;
        for (first, last, runs) in [(1, 60, 1), (61, 76, 2), (77, 80, 3), (81, 84, 2)] {
            for local in first..=last {
                let def = row(local);
                Arc::make_mut(&mut alloc)
                    .restore_existing_ref(&def)
                    .unwrap();
                Arc::make_mut(&mut dir).apply_series_def(def).unwrap();
            }
            let literal = alloc.flat.by_id.get(row(first).series_id).unwrap();
            let shared = alloc.flat.by_id.get(row(first + 1).series_id).unwrap();
            assert_eq!(literal.offset(), 0);
            assert_eq!(literal.slab_idx(), shared.slab_idx());
            assert_ne!(shared.offset() & PackedArena::SHARED, 0);
            if last == 84 {
                before_merge = Some((dir.definitions_snapshot(), (*alloc).clone()));
            }
            seal_indexes(&mut dir, &mut alloc, runs);
            assert_eq!(
                alloc
                    .flat
                    .by_id
                    .get(row(first + 1).series_id)
                    .unwrap()
                    .arena_meta,
                shared.arena_meta
            );
        }
        let corrected_id = row(78).series_id;
        let shared = alloc.flat.by_id.get(corrected_id).unwrap();
        assert_ne!(shared.offset() & PackedArena::SHARED, 0);
        // The snapshots still see three runs and a tail. The live indexes
        // share only their first run and can independently release its view.
        let (old_dir, old_alloc) = before_merge.unwrap();
        for local in 1..=84 {
            let def = row(local);
            assert_eq!(old_dir.get(def.series_id).as_ref(), Some(&def));
            assert_eq!(old_alloc.get(def.series_id).as_ref(), Some(&def));
        }
        for mut page in [
            Arc::make_mut(&mut dir).unpin_identity_pages().unwrap(),
            Arc::make_mut(&mut alloc).unpin_identity_pages().unwrap(),
        ] {
            assert!(!page.unpin(), "old reader still pins the retained run");
        }
        let mut correction = row(78);
        correction.first_origin = OriginSeq::ZERO;
        let mut alias = row(85);
        alias.canonical_labels = row(2).canonical_labels;
        for def in [&correction, &alias] {
            Arc::make_mut(&mut alloc).restore_existing_ref(def).unwrap();
            Arc::make_mut(&mut dir)
                .apply_series_def(def.clone())
                .unwrap();
        }
        assert!(dir.has_label_aliases());
        assert!(alloc.flat.arena.slabs.tail.is_empty());
        seal_indexes(&mut dir, &mut alloc, 1);
        assert_eq!(
            alloc.flat.by_id.get(corrected_id).unwrap().arena_meta,
            shared.arena_meta
        );
        assert_eq!(old_dir.get(corrected_id), Some(row(78)));
        assert_eq!(old_alloc.get(corrected_id), Some(row(78)));
        assert!(old_dir.get(alias.series_id).is_none());
        assert!(old_alloc.get(alias.series_id).is_none());
        for local in 1..=85 {
            let def = match local {
                78 => correction.clone(),
                85 => alias.clone(),
                _ => row(local),
            };
            assert_eq!(dir.get(def.series_id).as_ref(), Some(&def));
            assert_eq!(alloc.get(def.series_id).as_ref(), Some(&def));
            let latest = if local == 2 { &alias } else { &def };
            assert_eq!(
                alloc
                    .find_existing(def.scope_id, SlotId(1), &def.canonical_labels)
                    .unwrap()
                    .as_ref(),
                Some(latest)
            );
        }
    }

    #[test]
    fn failed_preflight_leaves_the_cold_run_untouched_and_the_tail_retryable() {
        let (mut dir, mut alloc) = indexes();
        for local in 1..=6 {
            let def = label_row(local, true);
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&def)
                .unwrap();
            Arc::make_mut(&mut dir).apply_series_def(def).unwrap();
            if local == 2 {
                seal_indexes(&mut dir, &mut alloc, 1);
            }
        }
        let first = label_row(1, true);
        assert_eq!(dir.get(first.series_id).as_ref(), Some(&first));
        assert_eq!(alloc.get(first.series_id).as_ref(), Some(&first));
        for mut page in [
            Arc::make_mut(&mut dir).unpin_identity_pages().unwrap(),
            Arc::make_mut(&mut alloc).unpin_identity_pages().unwrap(),
        ] {
            assert!(page.unpin());
        }
        for plan in [dir.page_plan(1), alloc.page_plan(1)] {
            let fs = RealFs::default();
            let file = fs.page_writer(&std::env::temp_dir()).unwrap().unwrap();
            // Opening a missing directory invalidates this writer's session.
            assert!(fs.sync_dir(std::path::Path::new("")).is_err());
            assert!(plan.unwrap().prepare(file).is_err());
        }
        assert!(Arc::make_mut(&mut dir).unpin_identity_pages().is_none());
        assert!(Arc::make_mut(&mut alloc).unpin_identity_pages().is_none());
        for local in [1, 6] {
            let def = label_row(local, true);
            assert_eq!(dir.get(def.series_id).as_ref(), Some(&def));
            assert_eq!(alloc.get(def.series_id).as_ref(), Some(&def));
        }
        seal_indexes(&mut dir, &mut alloc, 1);
    }

    #[test]
    fn wide_tail_requires_payload_and_limits_rewrite_amplification() {
        let target = 192 << 10;
        // 2048 labels of 2 KiB span 4 MiB. Use synthetic lengths for the
        // previous image so the test never writes or allocates that image.
        let slab = 64 << 10;
        assert!(!wide_tail(15 * slab, target, 0));
        assert!(wide_tail(16 * slab, target, 0));
        assert!(wide_tail(24 * slab, target, 48 << 20));
        assert!(!wide_tail(24 * slab, target, (48 << 20) + 1));
        // The smallest node still retires 2 MiB of new payload, even if
        // its historical image has grown beyond the local memory target.
        for image in [128 << 20, 256 << 20, usize::MAX] {
            assert!(!wide_tail(31 * slab, target, image));
            assert!(wide_tail(32 * slab, target, image));
        }
        assert!(!wide_tail(64 * slab, (1 << 20) + 1, 0));
        assert!(!wide_tail(64 * slab, usize::MAX, 0));
        let mut empty = LabelSlabs::default();
        empty.push_slab(Vec::with_capacity(1 << 20));
        assert!(!wide_tail(empty.tail_bytes(), target, 0));
    }

    #[test]
    fn wide_first_slab_still_counts_after_128_smaller_slabs() {
        let (mut dir, mut alloc) = indexes();
        // A 1 MiB row followed by 128 separate 33 KiB rows. The last
        // 128 slabs alone are below the 5 MiB trigger in both encodings.
        let early = Some((1536, 1280 << 10));
        for local in 1..=129 {
            let (count, width) = if local == 1 { (64, 16384) } else { (3, 11264) };
            let mut row = label_row(local, false);
            row.canonical_labels = (0..count)
                .map(|i| {
                    CanonicalLabel::new(format!("key{i:02}"), format!("{local:0width$}")).unwrap()
                })
                .collect();
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&row)
                .unwrap();
            Arc::make_mut(&mut dir).apply_series_def(row).unwrap();
            if local >= 128 {
                assert!(dir.page_plan_with_budget(1024, early).is_some());
                assert!(alloc.page_plan_with_budget(1024, early).is_some());
            }
        }
        for slabs in [&dir.store.arena.slabs, &alloc.flat.arena.slabs] {
            assert_eq!(slabs.tail.len(), 129);
            assert_eq!(
                slabs.tail_bytes(),
                slabs.tail.iter().map(Slab::len).sum::<usize>()
            );
        }
        seal_indexes(&mut dir, &mut alloc, 1);
        assert!(dir.page_plan_with_budget(1024, early).is_none());
        assert!(alloc.page_plan_with_budget(1024, early).is_none());
    }

    #[test]
    fn wide_payload_seals_before_the_first_and_subsequent_row_floors() {
        let slots = SlotRange::new(1, 1).unwrap();
        let mut dir = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        let mut alloc = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let fs = RealFs::default();
        let def = |local| SeriesDef {
            series_id: SeriesId::encode(SlotId(1), local).unwrap(),
            scope_id: ScopeId(1),
            canonical_labels: vec![CanonicalLabel::new("path", format!("{local:08192}")).unwrap()],
            first_origin: OriginSeq::ZERO,
        };
        let budget = Some((1536, 128 << 10));
        for generation in 0..2 {
            for i in 1..=132 {
                let row = def(132 * generation + i);
                Arc::make_mut(&mut alloc)
                    .restore_existing_ref(&row)
                    .unwrap();
                Arc::make_mut(&mut dir).apply_series_def(row).unwrap();
                if i == 96 {
                    assert!(dir.page_plan_with_budget(1024, budget).is_none());
                    assert!(alloc.page_plan_with_budget(1024, budget).is_none());
                }
            }
            assert!(dir.page_plan(1024).is_none());
            assert!(alloc.page_plan(1024).is_none());
            for plan in [
                dir.page_plan_with_budget(1024, budget),
                alloc.page_plan_with_budget(1024, budget),
            ] {
                let writer = fs.page_writer(&std::env::temp_dir()).unwrap().unwrap();
                let pages = plan.unwrap().prepare(writer).unwrap();
                assert!(pages.install(&mut dir, Some(&mut alloc)));
            }
            assert!(dir.page_plan_with_budget(1024, budget).is_none());
            assert!(alloc.page_plan_with_budget(1024, budget).is_none());
            for local in [1, 132 * (generation + 1)] {
                let row = def(local);
                assert_eq!(dir.get(row.series_id).as_ref(), Some(&row));
                assert_eq!(alloc.get(row.series_id).as_ref(), Some(&row));
            }
        }
    }

    #[test]
    fn early_cut_requires_new_rows_and_reclaimable_bytes_in_both_indexes() {
        let slots = SlotRange::new(1, 1).unwrap();
        let mut dir = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        let mut alloc = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let writer = || {
            RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap()
        };
        let row = |local| SeriesDef {
            series_id: SeriesId::encode(SlotId(1), local).unwrap(),
            scope_id: ScopeId(1),
            canonical_labels: vec![CanonicalLabel::new("id", local.to_string()).unwrap()],
            first_origin: OriginSeq::ZERO,
        };
        // Include a sparse prefix in the image size estimate on the second cut.
        for local in (1..=23).chain([500_000]) {
            let def = row(local);
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&def)
                .unwrap();
            Arc::make_mut(&mut dir).apply_series_def(def).unwrap();
        }
        for plan in [dir.page_plan(4), alloc.page_plan(4)] {
            let pages = plan
                .unwrap()
                .with_filter_budget(4096)
                .prepare(writer())
                .unwrap();
            assert!(pages.install(&mut dir, Some(&mut alloc)));
        }
        // Measuring the sealed indexes must leave the filtered pages untouched.
        assert_eq!(dir.unpaged_work_bytes(), 0);
        assert_eq!(alloc.unpaged_work_bytes(), 0);
        check_cold_trim(
            Arc::get_mut(&mut dir).unwrap(),
            Arc::get_mut(&mut alloc).unwrap(),
        );
        // No pressure from the mapped base, dictionaries or filter, even at zero.
        for _ in 0..2 {
            assert!(dir.page_plan_with_budget(4, Some((0, 0))).is_none());
            assert!(alloc.page_plan_with_budget(4, Some((0, 0))).is_none());
        }
        for local in 24..=29 {
            let def = row(local);
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&def)
                .unwrap();
            Arc::make_mut(&mut dir).apply_series_def(def).unwrap();
        }
        // Six additions are below the ordinary eight-row threshold.
        let slabs = &dir.store.arena.slabs;
        let bytes = dir.store.slots.buffer_bytes()
            + dir.fast_identities.table.allocation_size()
            + slabs.tail.iter().map(Slab::capacity).sum::<usize>();
        assert!(dir.page_plan(4).is_none());
        assert!(alloc.page_plan(4).is_none());
        assert!(dir.page_plan_with_budget(4, Some((7, 1))).is_none());
        assert!(dir.page_plan_with_budget(4, Some((6, bytes + 1))).is_none());
        assert!(alloc
            .page_plan_with_budget(4, Some((6, usize::MAX)))
            .is_none());
        let plan = dir.page_plan_with_budget(4, Some((6, bytes))).unwrap();
        let estimate = plan.image_bytes();
        let pages = plan.prepare(writer()).unwrap();
        // A write racing the cut remains visible through the existing delta.
        Arc::make_mut(&mut dir).apply_series_def(row(30)).unwrap();
        assert!(pages.install(&mut dir, None));
        drop(pages);
        let cold = dir.fast_identities.cold.as_ref().unwrap();
        let Slab::File(_, offsets) = &cold.sealed().offsets else {
            unreachable!()
        };
        assert_eq!(estimate, offsets.end);
        assert_eq!(dir.get(row(30).series_id), Some(row(30)));
        Arc::make_mut(&mut dir).flush_fast_index_if_unique();
        assert!(dir.page_plan_with_budget(4, Some((6, 1))).is_none());
        let plan = alloc.page_plan_with_budget(4, Some((6, 1))).unwrap();
        let pages = plan.prepare(writer()).unwrap();
        assert!(pages.install(&mut dir, Some(&mut alloc)));
        drop(pages);
        for local in [1, 29, 500_000] {
            let def = row(local);
            assert_eq!(dir.get(def.series_id), Some(def.clone()));
            assert_eq!(alloc.get(def.series_id), Some(def));
        }
        for local in 31..=37 {
            Arc::make_mut(&mut dir)
                .apply_series_def(row(local))
                .unwrap();
        }
        assert!(dir
            .page_plan_with_budget(4, Some((9, usize::MAX)))
            .is_some());

        // With a budget, three 384 KiB labels clear the 1 MiB floor.
        // A larger target still needs the fourth. Without a budget the
        // ordinary eight-row cutoff remains unchanged.
        for local in 30..=33 {
            let mut def = row(local);
            def.canonical_labels[0]
                .value
                .push_str(&"x".repeat(384 << 10));
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&def)
                .unwrap();
            assert!(alloc.page_plan(4).is_none());
            assert_eq!(
                alloc
                    .page_plan_with_budget(4, Some((6, 192 << 10)))
                    .is_some(),
                local >= 32
            );
            assert_eq!(
                alloc
                    .page_plan_with_budget(4, Some((6, 320 << 10)))
                    .is_some(),
                local == 33
            );
        }
    }

    #[test]
    fn bucket_masks_cover_repeated_keys_empty_buckets_and_the_wide_trailer() {
        let last = u64::from(u32::MAX);
        for end in [last, last + 1, last + 17] {
            let mut offsets = BucketOffsets::new(4).unwrap();
            offsets.record(1, 0, 1);
            offsets.record(1, 48, 2);
            offsets.record(1, 96, 1);
            offsets.record(3, last - 16, u64::MAX);
            offsets.advance(4, end);
            if end == last {
                assert_eq!(
                    offsets.words,
                    [
                        0,
                        bucket_mask(1) | bucket_mask(2),
                        last - 16,
                        (last - 16) | bucket_mask(u64::MAX),
                        end
                    ]
                );
            } else {
                assert_eq!(offsets.words, [0, 0, last - 16, last - 16, end]);
            }
        }
        let mut offsets = BucketOffsets::new(4).unwrap();
        offsets.record(0, 0, u64::MAX);
        offsets.record(0, last + 1, 0);
        offsets.record(2, last + 49, 23);
        offsets.advance(4, last + 97);
        assert_eq!(
            offsets.words,
            [0, last + 49, last + 49, last + 97, last + 97]
        );
    }

    #[test]
    fn rejection_filter_has_no_false_negatives_at_any_capacity() {
        let hashes = (0..20_000u64).map(|id| id.wrapping_mul(0x9e3779b97f4a7c15));
        for budget in [0, 7, 8, 4096, 40_000] {
            let mut filter = FingerprintFilter::new(20_000, budget);
            let mut expected = vec![0u64; filter.words.len()];
            for fingerprint in hashes.clone() {
                for (word, mask) in
                    FingerprintFilter::positions(fingerprint, expected.len(), filter.probes)
                {
                    expected[word] |= mask;
                }
            }
            hashes.clone().for_each(filter.inserter());
            assert_eq!(&*filter.words, expected);
            assert!(size_of_val(&*filter.words) <= budget);
            assert!(hashes
                .clone()
                .all(|fingerprint| filter.may_contain(fingerprint)));
            if budget == 40_000 {
                assert!((1..1000).filter(|&fp| !filter.may_contain(fp)).count() > 900);
            }
        }
    }

    #[test]
    fn small_bloom_budget_keeps_rejecting_misses_on_large_runs() {
        let key = |ordinal: u64| xxhash_rust::xxh3::xxh3_64(&ordinal.to_le_bytes());
        for (bytes, expected) in [(0, 0), (5000, 1), (10_000, 3), (20_000, 6), (40_000, 7)] {
            let mut filter = FingerprintFilter::new(20_000, bytes);
            assert_eq!(filter.probes, expected);
            (0..20_000).map(key).for_each(filter.inserter());
            assert!((0..20_000).all(|ordinal| filter.may_contain(key(ordinal))));
            let rejected = (20_000..30_000)
                .filter(|&ordinal| !filter.may_contain(key(ordinal)))
                .count();
            if bytes == 0 {
                assert_eq!(rejected, 0);
            } else {
                // With two bits per row, seven probes would reject under 25%.
                assert!(rejected > 5500, "{bytes} bytes rejected {rejected}");
            }
        }
    }

    #[test]
    fn oversized_sort_is_rejected_before_allocation() {
        assert!(scratch::<[u8; 48]>(usize::MAX).is_err());
        assert!(scratch::<[u8; 48]>(SORT_LIMIT / 48 + 1).is_err());
        assert!(scratch::<[u8; 48]>(2000).is_ok());
    }
    #[test]
    fn oversized_bucket_passes_preserve_every_collision_in_key_order() {
        let rows = [
            (u64::MAX, 1),
            (3, 2),
            (3, 3),
            (5, 4),
            (3, 5),
            (0, 6),
            (u64::MAX - 1, 7),
            (3, 8),
        ];
        for limit in 1..=rows.len() {
            let mut written = Vec::new();
            visit_ordered(rows.into_iter(), limit, &|row| row.0, |row| {
                written.push(row);
                Ok(())
            })
            .unwrap();
            assert!(written.windows(2).all(|pair| pair[0].0 <= pair[1].0));
            written.sort_by_key(|row| row.1);
            assert_eq!(written, rows);
        }
    }
    #[test]
    fn one_late_correction_keeps_the_frozen_prefix_and_other_rows() {
        let mut column = Column {
            sections: vec![Section {
                end: 4096,
                bytes: Slab::Heap(vec![0; SLOT * 4096]),
            }],
            ..Column::default()
        };
        column.existing_mut(2049).origin_ordinal = 15;
        assert_eq!(column.changes.len(), 1);
        assert!(column.tail.is_empty());
        assert_eq!(column.prefix_len(), 4096);
        assert_eq!(column.get(2049).unwrap().origin_ordinal, 15);
        assert_eq!(column.get(2048).unwrap().origin_ordinal, 0);
    }

    type SealedAllocatorKey = (ScopeId, SeriesId, Vec<u8>);

    fn build_sealed_allocator_keys(
        count: u64,
    ) -> (
        Arc<ReplicaSeriesDirectory>,
        Arc<PrimarySeriesAllocator>,
        Vec<SealedAllocatorKey>,
    ) {
        let (mut dir, mut alloc) = indexes();
        let mut keys = Vec::with_capacity(count as usize);
        for local in 1..=count {
            let def = label_row(local, false);
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            Arc::make_mut(&mut dir).apply_series_def_ref(&def).unwrap();
            Arc::make_mut(&mut alloc)
                .restore_existing_ref(&def)
                .unwrap();
            keys.push((def.scope_id, def.series_id, packed));
        }
        seal_indexes(&mut dir, &mut alloc, 1);
        (dir, alloc, keys)
    }

    fn allocator_page_files(alloc: &PrimarySeriesAllocator) -> Vec<PageFile> {
        let mut files = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut push = |slab: &Slab| {
            if let Slab::File(file, _) = slab {
                assert_eq!(file.kind(), PageKind::Allocator);
                if let Some(id) = file.backing_id() {
                    if seen.insert((id, file.len())) {
                        files.push(file.clone());
                    }
                } else {
                    files.push(file.clone());
                }
            }
        };
        if let Some(cold) = &alloc.flat.cold {
            for run in &cold.runs {
                push(&run.data);
                push(&run.offsets);
            }
        }
        for run in &alloc.flat.arena.slabs.runs {
            push(&run.bytes);
        }
        for col in &alloc.flat.by_id.by_slot {
            for sec in &col.sections {
                push(&sec.bytes);
            }
        }
        for run in alloc.flat.by_id.overflow.runs.iter().flatten() {
            push(&run.bytes);
        }
        files
    }

    fn allocator_total_page_bytes(alloc: &PrimarySeriesAllocator) -> u64 {
        let files = allocator_page_files(alloc);
        assert!(
            !files.is_empty(),
            "sealed allocator must hold file-backed pages"
        );
        files.iter().map(|file| file.len() as u64).sum()
    }

    fn allocator_touched_bytes(alloc: &PrimarySeriesAllocator) -> u64 {
        let files = allocator_page_files(alloc);
        assert!(
            !files.is_empty(),
            "sealed allocator must hold file-backed pages"
        );
        files
            .iter()
            .filter(|file| {
                let fast = file.is_mapping_touched();
                assert_eq!(
                    file.try_is_touched(),
                    Some(fast),
                    "uncontended allocator mapping touched state should agree"
                );
                fast
            })
            .map(|file| file.len() as u64)
            .sum()
    }

    /// Finite hot budget covering `alloc`'s own page files plus current
    /// process-wide `PageKind::Allocator` mappings and headroom for concurrent
    /// sibling tests (such as `wide_rows` pinning ~68 MiB). Negative budget
    /// controls (`0`, `1`, and `own_bytes - 1`) remain tested independently.
    fn isolated_hot_budget(alloc: &PrimarySeriesAllocator) -> u64 {
        let own_bytes = allocator_total_page_bytes(alloc);
        PageFile::touched_bytes_by_kind(PageKind::Allocator)
            .saturating_add(own_bytes)
            .saturating_add(256 << 20)
    }

    /// Runs `helper_work` concurrently with `main_work` using one-way `mpsc`
    /// channels (never symmetric `Barrier`s) so a panic on either thread drops
    /// its sender, unblocks the peer immediately, and propagates via `join`
    /// without hanging or swallowing panics.
    fn run_concurrent_helper<T, H, M, R>(helper_work: H, main_work: M) -> (R, T)
    where
        T: Send + 'static,
        H: FnOnce() -> T + Send + 'static,
        M: FnOnce() -> R,
    {
        let (start_tx, start_rx) = std::sync::mpsc::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let handle = std::thread::spawn(move || {
            let _ = ready_tx.send(());
            if start_rx.recv().is_err() {
                return None;
            }
            Some(helper_work())
        });
        let _ = ready_rx.recv();
        let _ = start_tx.send(());
        let main_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(main_work));
        let helper_res = handle.join();
        match (main_res, helper_res) {
            (Ok(r), Ok(Some(t))) => (r, t),
            (Ok(_), Ok(None)) => panic!("concurrent helper exited before start signal"),
            (_, Err(panic_payload)) => std::panic::resume_unwind(panic_payload),
            (Err(main_panic), Ok(_)) => std::panic::resume_unwind(main_panic),
        }
    }

    fn verify_allocator_hot_and_cold_budget_lifecycle(
        dir: &Arc<ReplicaSeriesDirectory>,
        alloc: &mut Arc<PrimarySeriesAllocator>,
        keys: &[(ScopeId, SeriesId, Vec<u8>)],
    ) {
        let expected_page_bytes = allocator_total_page_bytes(alloc);
        assert!(expected_page_bytes > 0);
        assert_eq!(
            allocator_touched_bytes(alloc),
            0,
            "freshly sealed allocator must start unpinned"
        );

        // 1) Cold fallback (budget = 0): zero Allocator pinning, coalesced reads <= 4/lookup.
        let (before_cold_calls, before_cold_ok) = window::tests::allocator_copy_at_counts();
        let before_cold_global_ok = PageFile::metrics_snapshot()
            .kind(PageKind::Allocator)
            .copy_at_ok_total;
        for &(scope, expected_id, ref packed) in keys {
            let hit = alloc
                .find_existing_packed_shared_with_budget(
                    scope,
                    SlotId(1),
                    packed,
                    Some(TabletSeq(u64::MAX)),
                    dir,
                    0,
                )
                .unwrap();
            assert_eq!(hit.map(|(id, _, _)| id), Some(expected_id));
        }
        let (after_cold_calls, after_cold_ok) = window::tests::allocator_copy_at_counts();
        let after_cold_global_ok = PageFile::metrics_snapshot()
            .kind(PageKind::Allocator)
            .copy_at_ok_total;
        let cold_copy_calls = after_cold_calls - before_cold_calls;
        let cold_copy_ops = after_cold_ok - before_cold_ok;
        assert_eq!(
            allocator_touched_bytes(alloc),
            0,
            "cold fallback with budget=0 must not pin Allocator pages"
        );
        assert!(
            cold_copy_ops > 0,
            "cold fallback positive control must execute real FD-backed copy_at reads"
        );
        assert_eq!(
            cold_copy_calls, cold_copy_ops,
            "cold fallback must complete via FD-backed copy_at without falling back to pin"
        );
        assert!(
            after_cold_global_ok.saturating_sub(before_cold_global_ok) >= cold_copy_ops,
            "global copy_at_ok_total delta must cover this thread's FD-backed copy_at reads"
        );
        // With cached SlabRun.ends and coalesced matches_packed_cold, each lookup
        // does 1 offsets + 1 bucket + <=2 label copy_at (<= 4 total, down from 6-7).
        assert!(
            cold_copy_ops <= (keys.len() as u64) * 4,
            "expected <= 4 copy_at/lookup on cold path, got {cold_copy_ops} for {} keys",
            keys.len()
        );

        // Tight nonzero budgets smaller than the mapping must also stay cold.
        let (scope0, expected0, ref packed0) = keys[0];
        for tight_budget in [1u64, expected_page_bytes.saturating_sub(1)] {
            let (before_tight_calls, before_tight_ok) = window::tests::allocator_copy_at_counts();
            let tight_hit = alloc
                .find_existing_packed_shared_with_budget(
                    scope0,
                    SlotId(1),
                    packed0,
                    Some(TabletSeq(u64::MAX)),
                    dir,
                    tight_budget,
                )
                .unwrap();
            assert_eq!(tight_hit.map(|(id, _, _)| id), Some(expected0));
            let (after_tight_calls, after_tight_ok) = window::tests::allocator_copy_at_counts();
            assert_eq!(
                allocator_touched_bytes(alloc),
                0,
                "tight budget {tight_budget} smaller than mapping must not pin Allocator pages"
            );
            assert!(
                after_tight_ok > before_tight_ok
                    && after_tight_calls - before_tight_calls == after_tight_ok - before_tight_ok,
                "tight budget {tight_budget} lookup must stay on FD-backed cold copy_at path"
            );
        }

        // 2) Hot write budget: pins Allocator once and serves all lookups with 0 copy_at syscalls.
        let hot_budget = isolated_hot_budget(alloc);
        let (before_hot_calls, before_hot_ok) = window::tests::allocator_copy_at_counts();
        for &(scope, expected_id, ref packed) in keys {
            let hit = alloc
                .find_existing_packed_shared_with_budget(
                    scope,
                    SlotId(1),
                    packed,
                    Some(TabletSeq(u64::MAX)),
                    dir,
                    hot_budget,
                )
                .unwrap();
            assert_eq!(hit.map(|(id, _, _)| id), Some(expected_id));
        }
        let (after_hot_calls, after_hot_ok) = window::tests::allocator_copy_at_counts();
        assert_eq!(
            after_hot_calls - before_hot_calls,
            0,
            "hot write lookup within Allocator budget must perform 0 copy_at syscalls"
        );
        assert_eq!(after_hot_ok - before_hot_ok, 0);
        assert_eq!(
            allocator_touched_bytes(alloc),
            expected_page_bytes,
            "hot write lookup should pin Allocator mapping once"
        );

        // 3) Idle trim unpins the Allocator mapping cleanly back to cold.
        let mut candidates = Vec::new();
        Arc::get_mut(alloc).unwrap().unpin_identity_pages_matching(
            Some(std::time::Duration::ZERO),
            true,
            &mut candidates,
        );
        assert!(!candidates.is_empty());
        for mut page in candidates {
            assert!(page.unpin());
        }
        assert_eq!(
            allocator_touched_bytes(alloc),
            0,
            "idle unpin must release Allocator touched_bytes back to 0"
        );

        // 4) Post-unpin cold positive control confirms lookup returns to FD-backed copy_at.
        let (before_recheck_calls, before_recheck_ok) = window::tests::allocator_copy_at_counts();
        let recheck_hit = alloc
            .find_existing_packed_shared_with_budget(
                scope0,
                SlotId(1),
                packed0,
                Some(TabletSeq(u64::MAX)),
                dir,
                0,
            )
            .unwrap();
        assert_eq!(recheck_hit.map(|(id, _, _)| id), Some(expected0));
        let (after_recheck_calls, after_recheck_ok) = window::tests::allocator_copy_at_counts();
        assert_eq!(allocator_touched_bytes(alloc), 0);
        assert!(
            after_recheck_ok > before_recheck_ok
                && after_recheck_calls - before_recheck_calls
                    == after_recheck_ok - before_recheck_ok
        );
    }

    #[test]
    fn s1_allocator_hot_budget_zero_syscall_and_cold_coalesced_fallback() {
        let (dir, mut alloc, keys) = build_sealed_allocator_keys(512);
        verify_allocator_hot_and_cold_budget_lifecycle(&dir, &mut alloc, &keys);
    }

    #[test]
    fn s1_allocator_budget_observation_isolates_concurrent_allocator_drop_and_cold_reads() {
        let (dir1, mut alloc1, keys1) = build_sealed_allocator_keys(512);
        let (dir2, alloc2, keys2) = build_sealed_allocator_keys(512);
        let (dir3, alloc3, keys3) = build_sealed_allocator_keys(64);
        let expected_alloc1_bytes = allocator_total_page_bytes(&alloc1);

        // Pin alloc2 via real hot lookup so dropping it during alloc1's cold window
        // genuinely decrements global PageKind::Allocator touched_bytes.
        let (s2, expected2, ref p2) = keys2[0];
        let alloc2_hot_budget = isolated_hot_budget(&alloc2);
        assert_eq!(
            alloc2
                .find_existing_packed_shared_with_budget(
                    s2,
                    SlotId(1),
                    p2,
                    Some(TabletSeq(u64::MAX)),
                    &dir2,
                    alloc2_hot_budget,
                )
                .unwrap()
                .map(|(id, _, _)| id),
            Some(expected2)
        );
        assert!(allocator_touched_bytes(&alloc2) > 0);
        assert_eq!(allocator_touched_bytes(&alloc1), 0);

        // Interleaving 1: concurrent drop(alloc2) during alloc1 cold lookups.
        let before_drop_global = PageFile::metrics_snapshot()
            .kind(PageKind::Allocator)
            .drop_while_touched_total;
        let ((cold_copy_calls, cold_copy_ops), ()) = run_concurrent_helper(
            move || {
                drop(alloc2);
                drop(dir2);
            },
            || {
                let (before_cold_calls, before_cold_ok) = window::tests::allocator_copy_at_counts();
                for &(scope, expected_id, ref packed) in &keys1 {
                    let hit = alloc1
                        .find_existing_packed_shared_with_budget(
                            scope,
                            SlotId(1),
                            packed,
                            Some(TabletSeq(u64::MAX)),
                            &dir1,
                            0,
                        )
                        .unwrap();
                    assert_eq!(hit.map(|(id, _, _)| id), Some(expected_id));
                }
                let (after_cold_calls, after_cold_ok) = window::tests::allocator_copy_at_counts();
                (
                    after_cold_calls - before_cold_calls,
                    after_cold_ok - before_cold_ok,
                )
            },
        );
        let after_drop_global = PageFile::metrics_snapshot()
            .kind(PageKind::Allocator)
            .drop_while_touched_total;
        assert!(
            after_drop_global > before_drop_global,
            "concurrent helper must actually drop a touched Allocator mapping during cold window"
        );
        assert_eq!(allocator_touched_bytes(&alloc1), 0);
        assert!(cold_copy_ops > 0 && cold_copy_ops <= (keys1.len() as u64) * 4);
        assert_eq!(cold_copy_calls, cold_copy_ops);

        // Interleaving 2: concurrent cold reads on alloc3 during alloc1 hot lookups.
        let before_hot_global_copy = PageFile::metrics_snapshot()
            .kind(PageKind::Allocator)
            .copy_at_ok_total;
        let alloc1_hot_budget = isolated_hot_budget(&alloc1);
        let ((hot_copy_calls, hot_copy_ok), helper_copy_ok) = run_concurrent_helper(
            move || {
                let (h_before_calls, h_before_ok) = window::tests::allocator_copy_at_counts();
                for &(scope, expected_id, ref packed) in &keys3 {
                    let hit = alloc3
                        .find_existing_packed_shared_with_budget(
                            scope,
                            SlotId(1),
                            packed,
                            Some(TabletSeq(u64::MAX)),
                            &dir3,
                            0,
                        )
                        .unwrap();
                    assert_eq!(hit.map(|(id, _, _)| id), Some(expected_id));
                }
                let (h_after_calls, h_after_ok) = window::tests::allocator_copy_at_counts();
                let h_calls = h_after_calls - h_before_calls;
                let h_ok = h_after_ok - h_before_ok;
                assert!(h_ok > 0 && h_calls == h_ok);
                assert_eq!(allocator_touched_bytes(&alloc3), 0);
                h_ok
            },
            || {
                let (before_hot_calls, before_hot_ok) = window::tests::allocator_copy_at_counts();
                for &(scope, expected_id, ref packed) in &keys1 {
                    let hit = alloc1
                        .find_existing_packed_shared_with_budget(
                            scope,
                            SlotId(1),
                            packed,
                            Some(TabletSeq(u64::MAX)),
                            &dir1,
                            alloc1_hot_budget,
                        )
                        .unwrap();
                    assert_eq!(hit.map(|(id, _, _)| id), Some(expected_id));
                }
                let (after_hot_calls, after_hot_ok) = window::tests::allocator_copy_at_counts();
                (
                    after_hot_calls - before_hot_calls,
                    after_hot_ok - before_hot_ok,
                )
            },
        );
        let after_hot_global_copy = PageFile::metrics_snapshot()
            .kind(PageKind::Allocator)
            .copy_at_ok_total;
        assert!(
            after_hot_global_copy.saturating_sub(before_hot_global_copy) >= helper_copy_ok,
            "concurrent helper must actually increment global Allocator copy_at_ok_total"
        );
        assert_eq!(hot_copy_calls, 0);
        assert_eq!(hot_copy_ok, 0);
        assert_eq!(allocator_touched_bytes(&alloc1), expected_alloc1_bytes);

        // Interleaving 3: concurrent pin on alloc4 while unpinning alloc1.
        // Helper returns live (dir4, alloc4) via join so alloc4 stays pinned while
        // alloc1 is verified unpinned, without any post-work barrier that could deadlock.
        let (dir4, alloc4, keys4) = build_sealed_allocator_keys(64);
        let alloc4_hot_budget = isolated_hot_budget(&alloc4);
        let ((), (_dir4, alloc4_live)) = run_concurrent_helper(
            move || {
                let (s4, expected4, ref p4) = keys4[0];
                let hit = alloc4
                    .find_existing_packed_shared_with_budget(
                        s4,
                        SlotId(1),
                        p4,
                        Some(TabletSeq(u64::MAX)),
                        &dir4,
                        alloc4_hot_budget,
                    )
                    .unwrap();
                assert_eq!(hit.map(|(id, _, _)| id), Some(expected4));
                assert!(allocator_touched_bytes(&alloc4) > 0);
                (dir4, alloc4)
            },
            || {
                let mut candidates = Vec::new();
                Arc::get_mut(&mut alloc1)
                    .unwrap()
                    .unpin_identity_pages_matching(
                        Some(std::time::Duration::ZERO),
                        true,
                        &mut candidates,
                    );
                assert!(!candidates.is_empty());
                for mut page in candidates {
                    assert!(page.unpin());
                }
            },
        );
        assert!(
            allocator_touched_bytes(&alloc4_live) > 0,
            "concurrent alloc4 must remain pinned across alloc1 unpin check"
        );
        assert_eq!(allocator_touched_bytes(&alloc1), 0);
    }

    #[test]
    fn s1_allocator_helper_panic_propagates_and_hot_budget_survives_wide_pressure() {
        // 1) Bounded failure propagation: if a helper panics (e.g. an under-budget
        //    lookup fails to pin alloc4), run_concurrent_helper exits promptly and
        //    propagates the helper panic instead of hanging on a done barrier.
        let (dir_fail, alloc_fail, keys_fail) = build_sealed_allocator_keys(64);
        let propagated = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _ = run_concurrent_helper(
                move || {
                    let (s, expected, ref p) = keys_fail[0];
                    let hit = alloc_fail
                        .find_existing_packed_shared_with_budget(
                            s,
                            SlotId(1),
                            p,
                            Some(TabletSeq(u64::MAX)),
                            &dir_fail,
                            1, // intentionally smaller than mapping -> stays cold
                        )
                        .unwrap();
                    assert_eq!(hit.map(|(id, _, _)| id), Some(expected));
                    assert!(
                        allocator_touched_bytes(&alloc_fail) > 0,
                        "expected_helper_panic_unpinned_under_1b_budget"
                    );
                },
                || {},
            );
        }));
        let err = propagated.expect_err("helper assertion panic must propagate, not be swallowed");
        let msg = err
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| err.downcast_ref::<&str>().copied())
            .unwrap_or("");
        assert!(
            msg.contains("expected_helper_panic_unpinned_under_1b_budget"),
            "unexpected propagated panic payload: {msg:?}"
        );

        // 2) Same-condition positive regression under real >= 68 MiB wide_rows Allocator pressure:
        //    isolated_hot_budget still pins cleanly with 0 copy_at while 0 / 1 / len-1 stay cold.
        let (mut wide_dir, mut wide_alloc) = indexes();
        let wide = |id| {
            let mut row = label_row(id, false);
            row.canonical_labels = (0..8)
                .map(|position| {
                    let value = format!("{id:04}{}", "x".repeat(8188));
                    CanonicalLabel::new(format!("key{position}"), value).unwrap()
                })
                .collect();
            row
        };
        for id in 1..=1088u64 {
            let row = wide(id);
            Arc::make_mut(&mut wide_alloc)
                .restore_existing_ref(&row)
                .unwrap();
            Arc::make_mut(&mut wide_dir).apply_series_def(row).unwrap();
        }
        seal_indexes(&mut wide_dir, &mut wide_alloc, 1);
        let row1 = wide(1);
        assert_eq!(wide_alloc.get(row1.series_id).as_ref(), Some(&row1));
        assert!(
            PageFile::touched_bytes_by_kind(PageKind::Allocator) >= (64 << 20),
            "wide_rows fixture must push global Allocator touched_bytes >= 64 MiB"
        );

        let (dir_target, mut alloc_target, keys_target) = build_sealed_allocator_keys(512);
        verify_allocator_hot_and_cold_budget_lifecycle(
            &dir_target,
            &mut alloc_target,
            &keys_target,
        );
        drop((wide_dir, wide_alloc));
    }
}
