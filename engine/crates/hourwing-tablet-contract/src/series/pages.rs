// SPDX-License-Identifier: Apache-2.0
//! Immutable identity pages. Readers pin their generation through the ordinary
//! directory/allocator Arcs. A new write always goes to a mutable suffix or
//! overlay. Repacking does not change series IDs, origins or slot high waters.
use super::*;
use hourwing_faultfs::{PageFile, PageWriter};
use std::{
    io,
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
    pub(super) fn capacity(&self) -> usize {
        match self {
            Self::Heap(data) => data.capacity(),
            Self::File(..) => 0,
        }
    }
}

const SLOT: usize = 32;
const ENTRY: usize = 48;
const ALIAS: usize = 16;

#[inline]
fn word(data: &[u8], offset: usize) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&data[offset..offset + 8]);
    u64::from_le_bytes(bytes)
}

fn write_words(file: &mut PageWriter, words: &[u64]) -> io::Result<()> {
    for value in words {
        file.append(&value.to_le_bytes())?;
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

#[derive(Clone, Debug, Default)]
pub(super) struct Column {
    prefix: Option<Slab>,
    tail: Vec<CompactSeriesSlot>,
    changes: BTreeMap<usize, CompactSeriesSlot>,
}

impl Column {
    #[inline]
    fn prefix_len(&self) -> usize {
        self.prefix.as_ref().map_or(0, |p| p.len() / SLOT)
    }
    pub(super) fn len(&self) -> usize {
        self.prefix_len() + self.tail.len()
    }
    #[inline]
    pub(super) fn get(&self, index: usize) -> Option<CompactSeriesSlot> {
        let prefix = self.prefix_len();
        if index < prefix {
            if let Some(change) = self.changes.get(&index) {
                return Some(*change);
            }
            Some(CompactSeriesSlot::read_from(
                &self.prefix.as_ref()?[index * SLOT..],
            ))
        } else {
            self.tail.get(index - prefix).copied()
        }
    }
    pub(super) fn existing_mut(&mut self, index: usize) -> &mut CompactSeriesSlot {
        let prefix = self.prefix_len();
        if let Some(data) = self.prefix.as_ref().filter(|_| index < prefix) {
            return self
                .changes
                .entry(index)
                .or_insert_with(|| CompactSeriesSlot::read_from(&data[index * SLOT..]));
        }
        &mut self.tail[index - prefix]
    }
    pub(super) fn extend_to(&mut self, index: usize, entry: CompactSeriesSlot) {
        self.tail
            .resize(index - self.prefix_len(), CompactSeriesSlot::EMPTY);
        self.tail.push(entry);
    }
}

const SPARSE: usize = 8 + SLOT;
#[derive(Clone, Debug, Default)]
pub(super) struct SparseRows {
    prefix: Option<Slab>,
    hot: BTreeMap<SeriesId, CompactSeriesSlot>,
}
impl SparseRows {
    fn prefix(&self) -> &[u8] {
        self.prefix.as_deref().unwrap_or_default()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.hot.is_empty() && self.prefix.is_none()
    }
    fn sealed_entry(&self, id: SeriesId) -> Option<CompactSeriesSlot> {
        let data = self.prefix();
        let mut left = 0;
        let mut right = data.len() / SPARSE;
        while left < right {
            let middle = left + (right - left) / 2;
            let offset = middle * SPARSE;
            match word(data, offset).cmp(&id.0) {
                std::cmp::Ordering::Less => left = middle + 1,
                std::cmp::Ordering::Greater => right = middle,
                std::cmp::Ordering::Equal => {
                    return Some(CompactSeriesSlot::read_from(&data[offset + 8..]))
                }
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
        SparseIter {
            hot: self.hot.iter().peekable(),
            cold: self.prefix().chunks_exact(SPARSE).peekable(),
        }
    }
}

pub(super) struct SparseIter<'a> {
    hot: std::iter::Peekable<std::collections::btree_map::Iter<'a, SeriesId, CompactSeriesSlot>>,
    cold: std::iter::Peekable<std::slice::ChunksExact<'a, u8>>,
}

impl Iterator for SparseIter<'_> {
    type Item = (SeriesId, CompactSeriesSlot);
    fn next(&mut self) -> Option<Self::Item> {
        let first = self.hot.peek().map(|(&id, _)| id);
        if let Some(next) = self.cold.peek() {
            let id = SeriesId(word(next, 0));
            if first.is_none_or(|entry| entry > id) {
                return self
                    .cold
                    .next()
                    .map(|row| (id, CompactSeriesSlot::read_from(&row[8..])));
            }
            if first == Some(id) {
                self.cold.next();
            }
        }
        self.hot.next().map(|(&id, &row)| (id, row))
    }
}

/// Frozen sorted buckets store fingerprints for narrowing only. Equality
/// always checks scope plus the full label bytes, including on a hash collision.
#[derive(Clone, Debug)]
pub(super) struct BucketPages {
    data: Slab,
    offsets: Slab,
    shift: u32,
    sealed: usize,
}

impl BucketPages {
    #[inline]
    fn bucket(&self, fingerprint: u64) -> &[u8] {
        let pos = ((fingerprint >> self.shift) as usize) * 8;
        let start = word(&self.offsets, pos) as usize;
        let end = word(&self.offsets, pos + 8) as usize;
        &self.data[start..end]
    }

    pub(super) fn alias_matches(
        &self,
        fingerprint: u64,
        matches: impl Fn(&SeriesId) -> bool,
    ) -> bool {
        self.bucket(fingerprint)
            .chunks_exact(ALIAS)
            .any(|row| word(row, 0) == fingerprint && matches(&SeriesId(word(row, 8))))
    }
}

impl FlatIdentityEntry {
    fn read_from(data: &[u8]) -> Self {
        let slot = CompactSeriesSlot::read_from(&data[16..]);
        Self {
            fingerprint: word(data, 0),
            series_id: SeriesId(word(data, 8)),
            origin_epoch: slot.origin_epoch,
            origin_seq: slot.origin_seq,
            arena_meta: slot.arena_meta,
            scope_id: slot.scope_id,
            origin_ordinal: slot.origin_ordinal,
        }
    }
    fn store_in(&self, file: &mut PageWriter) -> io::Result<()> {
        write_words(file, &[self.fingerprint, self.series_id.0])?;
        CompactSeriesSlot {
            origin_epoch: self.origin_epoch,
            origin_seq: self.origin_seq,
            arena_meta: self.arena_meta,
            scope_id: self.scope_id,
            origin_ordinal: self.origin_ordinal,
        }
        .store_in(file)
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
                        .slice(entry.slab_idx(), entry.offset(), entry.len())
                        == packed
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
        self.cold
            .as_ref()?
            .bucket(fp)
            .chunks_exact(ENTRY)
            .filter(|row| word(row, 0) == fp)
            .map(FlatIdentityEntry::read_from)
            .find(|e| {
                e.scope_id == scope && self.arena.slice(e.slab_idx(), e.offset(), e.len()) == packed
            })
    }
}

struct Image {
    slabs: Vec<Slab>,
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
    slabs: &[Slab],
    slots: &DenseSlotTable,
    hot: usize,
    index: &Option<BucketPages>,
    width: usize,
) -> usize {
    let mut size = (buckets_for(slots.len) + 1) * 8;
    for slab in slabs {
        size = size.saturating_add(slab.len())
    }
    for column in &slots.by_slot {
        size = size.saturating_add(column.len().saturating_mul(SLOT));
    }
    size.saturating_add(slots.overflow.prefix().len())
        .saturating_add(slots.overflow.hot.len().saturating_mul(SPARSE))
        .saturating_add(hot.saturating_mul(width))
        .saturating_add(index.as_ref().map_or(0, |cold| cold.data.len()))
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

/// Serialize in one pass. The temporary sort covers only the writable table.
/// Old buckets are already sorted, so they can be merged as a stream.
fn build_image<T>(
    mut file: PageWriter,
    slabs: &[Slab],
    slots: &DenseSlotTable,
    hot: impl ExactSizeIterator<Item = T> + Clone,
    cold: impl Iterator<Item = T>,
    key: impl Fn(&T) -> u64,
    write_record: impl Fn(&T, &mut PageWriter) -> io::Result<()>,
) -> io::Result<Image> {
    let mut slab_ranges = scratch(slabs.len())?;
    for slab in slabs {
        let start = file.position();
        file.append(slab)?;
        slab_ranges.push(start..file.position());
    }
    let mut columns = scratch(slots.by_slot.len())?;
    for column in &slots.by_slot {
        let start = file.position();
        if let Some(data) = &column.prefix {
            let mut offset = 0;
            for (&index, slot) in &column.changes {
                file.append(&data[offset..index * SLOT])?;
                slot.store_in(&mut file)?;
                offset = (index + 1) * SLOT;
            }
            file.append(&data[offset..])?;
        }
        for slot in &column.tail {
            slot.store_in(&mut file)?;
        }
        columns.push(start..file.position());
    }
    let sparse_start = file.position();
    for (id, slot) in slots.overflow.iter() {
        file.append(&id.0.to_le_bytes())?;
        slot.store_in(&mut file)?;
    }
    let start = file.position();
    let buckets = buckets_for(slots.len);
    let shift = 64 - buckets.trailing_zeros();
    let mut offsets = scratch::<u64>(buckets + 1)?;
    let mut cold = cold.peekable();
    let mut emit = |row: T| -> io::Result<()> {
        let bucket = (key(&row) >> shift) as usize;
        offsets.resize(bucket + 1, (file.position() - start) as u64);
        write_record(&row, &mut file)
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
    let end = file.position();
    offsets.resize(buckets + 1, (end - start) as u64);
    write_words(&mut file, &offsets)?;
    let length = file.position();
    let pages = file.seal()?;
    let slice = |range| Slab::File(pages.clone(), range);
    let by_slot = columns
        .into_iter()
        .map(|range| Column {
            prefix: (!range.is_empty()).then(|| slice(range)),
            tail: Vec::new(),
            changes: BTreeMap::new(),
        })
        .collect();
    Ok(Image {
        slabs: slab_ranges.into_iter().map(slice).collect(),
        slots: DenseSlotTable {
            slot_start: slots.slot_start,
            by_slot,
            overflow: SparseRows {
                prefix: (sparse_start != start).then(|| slice(sparse_start..start)),
                hot: BTreeMap::new(),
            },
            len: slots.len,
        },
        buckets: BucketPages {
            data: slice(start..end),
            offsets: slice(end..length),
            shift,
            sealed: slots.len,
        },
    })
}

struct DirectoryBase {
    store: Arc<CompactSeriesStore>,
    aliases: Arc<FlatAliasIndex>,
}

impl DirectoryBase {
    fn page(&self, file: PageWriter) -> io::Result<Self> {
        let arena = &self.store.arena;
        let hot = self.aliases.table.iter().map(|(fp, id)| (*fp, id.0));
        let cold = self
            .aliases
            .cold
            .iter()
            .flat_map(|index| index.data.chunks_exact(ALIAS))
            .map(|row| (word(row, 0), word(row, 8)));
        let image = build_image(
            file,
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
    fn page(&self, file: PageWriter) -> io::Result<Self> {
        let hot = self.identity_table.iter().copied();
        let cold = self
            .cold
            .iter()
            .flat_map(|index| index.data.chunks_exact(ENTRY))
            .map(FlatIdentityEntry::read_from)
            .filter(|row| {
                !self.hot_contains(
                    row.fingerprint,
                    row.scope_id,
                    self.arena.slice(row.slab_idx(), row.offset(), row.len()),
                )
            });
        let image = build_image(
            file,
            &self.arena.slabs,
            &self.by_id,
            hot,
            cold,
            |row| row.fingerprint,
            FlatIdentityEntry::store_in,
        )?;
        Ok(Self {
            arena: PackedArena { slabs: image.slabs },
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
pub struct IdentityPagePlan(Base);
pub struct PreparedIdentityPages {
    original: Base,
    paged: Base,
}

impl DenseSlotTable {
    fn buffer_bytes(&self) -> usize {
        self.by_slot
            .iter()
            .map(|column| column.tail.capacity() * std::mem::size_of::<CompactSeriesSlot>())
            .sum()
    }
}

fn sealed(index: &Option<BucketPages>) -> usize {
    index.as_ref().map_or(0, |data| data.sealed)
}
fn eligible(slots: &DenseSlotTable, index: &Option<BucketPages>, minimum: usize) -> bool {
    let old = sealed(index);
    // Geometric compaction avoids rewriting a large cold base after every batch.
    slots.len.saturating_sub(old) >= minimum.max(1).max((old / 3).min(minimum.saturating_mul(4)))
        || (old > 0
            && slots
                .by_slot
                .iter()
                .map(|column| column.changes.len())
                .sum::<usize>()
                .saturating_add(slots.overflow.hot.len())
                >= minimum.max(1))
}
impl ReplicaSeriesDirectory {
    /// Capacity of current heap-backed payload buffers and the staged row count.
    /// B-tree overhead, readers of older generations and mapped pages are separate.
    pub fn identity_buffers(&self) -> (usize, usize) {
        let arena = &self.store.arena;
        let bytes = arena.heap_bytes_estimate()
            + (arena.name_map.capacity() + arena.value_map.capacity()) * std::mem::size_of::<u32>()
            + self.store.slots.buffer_bytes()
            + self.fast_identities.table.capacity() * ALIAS;
        (bytes, self.delta.len())
    }
    pub fn paged_identities(&self) -> usize {
        sealed(&self.fast_identities.cold)
    }
    pub fn page_plan(&self, minimum: usize) -> Option<IdentityPagePlan> {
        eligible(&self.store.slots, &self.fast_identities.cold, minimum).then(|| {
            IdentityPagePlan(Base::Directory(DirectoryBase {
                store: self.store.clone(),
                aliases: self.fast_identities.clone(),
            }))
        })
    }
}
impl PrimarySeriesAllocator {
    /// Capacity of heap-backed label, slot and hash-table payloads plus overlay row count.
    pub fn identity_buffers(&self) -> (usize, usize) {
        let bytes = self.flat.arena.heap_bytes_estimate()
            + self.flat.by_id.buffer_bytes()
            + self.flat.identity_table.capacity() * std::mem::size_of::<FlatIdentityEntry>();
        (bytes, self.delta_by_id.len())
    }
    pub fn paged_identities(&self) -> usize {
        sealed(&self.flat.cold)
    }
    pub fn page_plan(&self, minimum: usize) -> Option<IdentityPagePlan> {
        eligible(&self.flat.by_id, &self.flat.cold, minimum)
            .then(|| IdentityPagePlan(Base::Allocator(self.flat.clone())))
    }
}
impl IdentityPagePlan {
    /// Upper bound including stale bucket rows superseded in the hot index.
    pub fn image_bytes(&self) -> usize {
        match &self.0 {
            Base::Directory(base) => image_size(
                &base.store.arena.slabs,
                &base.store.slots,
                base.aliases.table.len(),
                &base.aliases.cold,
                ALIAS,
            ),
            Base::Allocator(base) => image_size(
                &base.arena.slabs,
                &base.by_id,
                base.identity_table.len(),
                &base.cold,
                ENTRY,
            ),
        }
    }
    pub fn prepare(self, file: PageWriter) -> io::Result<PreparedIdentityPages> {
        file.preflight(self.image_bytes())?;
        let paged = match &self.0 {
            Base::Directory(base) => Base::Directory(base.page(file)?),
            Base::Allocator(base) => Base::Allocator(Arc::new(base.page(file)?)),
        };
        Ok(PreparedIdentityPages {
            original: self.0,
            paged,
        })
    }
}
impl PreparedIdentityPages {
    /// Discard stale work after reset or promotion. The original indexes are
    /// held until the caller drops this handle outside its exclusive lock.
    pub fn install(
        &self,
        dir: &mut Arc<ReplicaSeriesDirectory>,
        allocator: Option<&mut Arc<PrimarySeriesAllocator>>,
    ) -> bool {
        match (&self.original, &self.paged) {
            (Base::Directory(old), Base::Directory(new)) => {
                let Some(live) = Arc::get_mut(dir) else {
                    return false;
                };
                if !Arc::ptr_eq(&live.store, &old.store)
                    || !Arc::ptr_eq(&live.fast_identities, &old.aliases)
                {
                    return false;
                }
                live.store = new.store.clone();
                live.fast_identities = new.aliases.clone();
                true
            }
            (Base::Allocator(old), Base::Allocator(new)) => {
                let Some(live) = allocator.and_then(Arc::get_mut) else {
                    return false;
                };
                if !Arc::ptr_eq(old, &live.flat) {
                    return false;
                }
                live.flat = new.clone();
                true
            }
            _ => false,
        }
    }
}
#[cfg(test)]
mod paging_tests {
    use super::*;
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
            prefix: Some(Slab::Heap(vec![0; SLOT * 4096])),
            ..Column::default()
        };
        column.existing_mut(2049).origin_ordinal = 15;
        assert_eq!(column.changes.len(), 1);
        assert!(column.tail.is_empty());
        assert_eq!(column.prefix_len(), 4096);
        assert_eq!(column.get(2049).unwrap().origin_ordinal, 15);
        assert_eq!(column.get(2048).unwrap().origin_ordinal, 0);
    }
}
