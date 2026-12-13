// SPDX-License-Identifier: Apache-2.0

//! Copy-on-write radix tree over the high 56 bits of SeriesId. A leaf covers a
//! fixed range of 256 IDs and can contain several independently checked frames.
//! The writer merges sorted dirty definitions with selected live leaf paths.

use super::super::*;
use super::files::{
    corrupt, BlockReader, FileKey, FileRef, OutputFiles, PackReaders, TARGET_RAW_BYTES,
};
use super::repack::{Batch, Rewrite};
use hourwing_tablet_contract::ids::SeriesId;
use hourwing_tablet_contract::series::validate_canonical_labels;

pub(super) const ROOT_DEPTH: u8 = 7;
const LEAF_BITS: u32 = 8;
const MAX_BRANCH_RAW: usize = 4 + 256 * 33;

pub(crate) type CatalogDefinitions<'a> = Box<dyn Iterator<Item = SeriesDef> + 'a>;

pub(crate) enum CatalogEdit<'a> {
    Upsert(CatalogDefinitions<'a>),
    Replace(CatalogDefinitions<'a>),
    Remove,
}

fn key(tablet: TabletId, depth: u8, prefix: u64) -> FileKey {
    FileKey {
        kind: depth,
        tablet,
        key: prefix,
    }
}

fn read_branch<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    reference: FileRef,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
) -> Result<BTreeMap<u8, FileRef>> {
    let mut input = readers.open(reference, key(tablet, depth, prefix))?;
    let raw = input.required(MAX_BRANCH_RAW)?;
    input.finish()?;
    let mut r = Reader::new(&raw);
    let count = r.u32_le().map_err(|_| corrupt("catalog branch count"))?;
    if count == 0 || count > 256 || r.remaining() != count as usize * 33 {
        return Err(corrupt("catalog branch count out of bounds"));
    }
    let mut children = BTreeMap::new();
    let mut previous = None;
    for _ in 0..count {
        let digit = r.u8().map_err(|_| corrupt("catalog branch digit"))?;
        if previous.is_some_and(|prior| prior >= digit) {
            return Err(corrupt("catalog branch keys out of order"));
        }
        children.insert(digit, FileRef::decode(&mut r, reference.pack.generation)?);
        previous = Some(digit);
    }
    Ok(children)
}

pub(super) fn last_bucket<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    mut reference: FileRef,
) -> Result<u64> {
    let mut prefix = 0;
    for depth in (1..=ROOT_DEPTH).rev() {
        let children = read_branch(readers, reference, tablet, depth, prefix)?;
        let (&digit, &last) = children
            .last_key_value()
            .ok_or(corrupt("empty catalog branch"))?;
        prefix = (prefix << 8) | u64::from(digit);
        reference = last;
    }
    Ok(prefix)
}

/// Seek to the first live bucket at or after `start`. A false return stops the
/// entire walk. The caller can probe frame lengths with the same reader cache.
pub(super) fn visit_leaf_refs<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    reference: FileRef,
    start: u64,
    visit: &mut impl FnMut(&mut PackReaders<'_, F>, u64, FileRef) -> Result<bool>,
) -> Result<bool> {
    if depth == 0 {
        return visit(readers, prefix, reference);
    }
    let first = if start >> (8 * depth) == prefix {
        (start >> (8 * (depth - 1))) as u8
    } else {
        0
    };
    let children = read_branch(readers, reference, tablet, depth, prefix)?;
    for (&digit, &child) in children.range(first..) {
        if !visit_leaf_refs(
            readers,
            tablet,
            depth - 1,
            (prefix << 8) | u64::from(digit),
            child,
            start,
            visit,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn leaf_raw_bytes<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    bucket: u64,
    reference: FileRef,
) -> Result<u64> {
    readers
        .open(reference, key(tablet, 0, bucket))?
        .leaf_raw_bytes()
}

struct LeafReader<F> {
    input: BlockReader<F>,
    raw: Vec<u8>,
    offset: usize,
    bucket: u64,
    previous: Option<SeriesId>,
}

impl<F: File> LeafReader<F> {
    fn new(input: BlockReader<F>, bucket: u64) -> Self {
        Self {
            input,
            raw: Vec::new(),
            offset: 0,
            bucket,
            previous: None,
        }
    }

    fn next_record<T>(
        &mut self,
        decode: impl FnOnce(&mut Reader<'_>) -> Result<(SeriesId, T)>,
    ) -> Result<Option<(&[u8], T)>> {
        if self.offset == self.raw.len() {
            // Drop the previous decoded frame before reading the next one.
            self.raw = Vec::new();
            let Some(raw) = self.input.frame(MAX_DECOMPRESSED_META_BYTES)? else {
                if self.previous.is_none() {
                    return Err(corrupt("empty catalog leaf"));
                }
                return Ok(None);
            };
            self.raw = raw;
            self.offset = 0;
        }
        let start = self.offset;
        let mut r = Reader::new(&self.raw[start..]);
        let (id, item) = decode(&mut r)?;
        if id.0 >> LEAF_BITS != self.bucket || self.previous.is_some_and(|prior| prior >= id) {
            return Err(corrupt(
                "catalog leaf IDs out of order or outside its range",
            ));
        }
        self.offset += r.pos();
        self.previous = Some(id);
        Ok(Some((&self.raw[start..self.offset], item)))
    }

    fn next_def(&mut self) -> Result<Option<SeriesDef>> {
        let row = self.next_record(|reader| {
            let def = SeriesDef::decode(reader)?;
            Ok((def.series_id, def))
        })?;
        Ok(row.map(|(_, def)| def))
    }

    fn next_encoded(&mut self) -> Result<Option<(&[u8], SeriesId)>> {
        self.next_record(|reader| {
            let id = SeriesDef::read_validated_id(reader)?;
            Ok((id, id))
        })
    }
}

struct SortedDefinitions<'a> {
    iter: CatalogDefinitions<'a>,
    next: Option<SeriesDef>,
    slots: SlotRange,
    rewrite: Rewrite,
}

impl<'a> SortedDefinitions<'a> {
    fn new(iter: CatalogDefinitions<'a>, slots: SlotRange, rewrite: Rewrite) -> Result<Self> {
        let mut defs = Self {
            iter,
            next: None,
            slots,
            rewrite,
        };
        defs.advance()?;
        Ok(defs)
    }

    fn advance(&mut self) -> Result<()> {
        let prior_id = self.next.as_ref().map(|p| p.series_id);
        self.next = self.iter.next();
        if let Some(def) = self.next.as_ref() {
            if prior_id.is_some_and(|p| p >= def.series_id) {
                return Err(ContractError::InvalidArgument(
                    "catalog definitions must be strictly ordered",
                ));
            }
            SeriesId::try_from_raw(def.series_id.0)?.validate_in_range(self.slots)?;
            validate_canonical_labels(&def.canonical_labels)?;
            if def.canonical_labels.len() > 512 {
                return Err(ContractError::InvalidArgument(
                    "catalog SeriesDef label count",
                ));
            }
        }
        Ok(())
    }

    fn next_bucket(&self) -> Option<u64> {
        let dirty = self.next.as_ref().map(|def| def.series_id.0 >> LEAF_BITS);
        let forced = self.rewrite.buckets.front().copied();
        match (dirty, forced) {
            (Some(a), Some(b)) => Some(a.min(b)),
            _ => dirty.or(forced),
        }
    }
}

fn uvarint_size(value: u64) -> usize {
    ((64 - value.leading_zeros()).max(1).div_ceil(7)) as usize
}

fn encoded_size(def: &SeriesDef) -> Result<usize> {
    let mut size = [
        u64::from(def.scope_id.0),
        def.series_id.0,
        def.first_origin.epoch,
        def.first_origin.tablet_seq,
        u64::from(def.first_origin.ordinal),
        def.canonical_labels.len() as u64,
    ]
    .into_iter()
    .map(uvarint_size)
    .sum::<usize>();
    for label in &def.canonical_labels {
        for field in [&label.name, &label.value] {
            size = size
                .checked_add(uvarint_size(field.len() as u64))
                .and_then(|size| size.checked_add(field.len()))
                .ok_or(ContractError::InvalidArgument(
                    "catalog definition size overflow",
                ))?;
        }
    }
    if size > MAX_DECOMPRESSED_META_BYTES {
        return Err(ContractError::InvalidArgument(
            "catalog definition exceeds frame limit",
        ));
    }
    Ok(size)
}

fn write_leaf<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    bucket: u64,
    previous: Option<FileRef>,
    dirty: &mut SortedDefinitions<'_>,
) -> Result<FileRef> {
    let leaf_key = key(tablet, 0, bucket);
    let mut old = previous
        .map(|reference| readers.open(reference, leaf_key))
        .transpose()?
        .map(|input| LeafReader::new(input, bucket));
    enum Row<'a> {
        Checked(&'a [u8]),
        Changed(&'a SeriesDef),
    }
    let mut output = files.create(leaf_key)?;
    let mut raw = Vec::new();
    let mut flushed = 0u64;
    let mut append = |row: Row<'_>| -> Result<()> {
        let size = match row {
            Row::Checked(bytes) => bytes.len(),
            Row::Changed(def) => encoded_size(def)?,
        };
        if !raw.is_empty() && raw.len() + size > TARGET_RAW_BYTES {
            output.frame(&raw)?;
            flushed += raw.len() as u64;
            raw = Vec::new();
        }
        match row {
            Row::Checked(bytes) => raw.extend_from_slice(bytes),
            Row::Changed(def) => def.encode(&mut raw),
        }
        Ok(())
    };

    if let Some(input) = old.as_mut() {
        // Validate every old definition, including records copied without
        // materializing their strings. Only equal IDs need an owned comparison.
        while let Some((bytes, id)) = input.next_encoded()? {
            while let Some(changed) = dirty.next.as_ref().filter(|def| def.series_id < id) {
                append(Row::Changed(changed))?;
                dirty.advance()?;
            }
            if let Some(changed) = dirty.next.as_ref().filter(|def| def.series_id == id) {
                let existing = SeriesDef::decode(&mut Reader::new(bytes))?;
                if existing.scope_id != changed.scope_id
                    || existing.canonical_labels != changed.canonical_labels
                {
                    return Err(ContractError::SeriesDefinitionConflict {
                        series_id: changed.series_id,
                        reason: "catalog upsert disagrees on scope or canonical labels",
                    });
                }
                if changed.first_origin < existing.first_origin {
                    append(Row::Changed(changed))?;
                } else {
                    append(Row::Checked(bytes))?;
                }
                dirty.advance()?;
            } else {
                append(Row::Checked(bytes))?;
            }
        }
    }
    while let Some(changed) = dirty
        .next
        .as_ref()
        .filter(|def| def.series_id.0 >> LEAF_BITS == bucket)
    {
        append(Row::Changed(changed))?;
        dirty.advance()?;
    }
    if !raw.is_empty() {
        output.frame(&raw)?;
    }
    let leaf = output.finish()?;
    Batch::record(
        &mut files.recent,
        (tablet, bucket),
        leaf,
        flushed + raw.len() as u64,
    );
    Ok(leaf)
}

fn put_subtree<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    previous: Option<FileRef>,
    dirty: &mut SortedDefinitions<'_>,
) -> Result<FileRef> {
    if let Some(reference) = previous {
        files.retire(reference)?;
    }
    if depth == 0 {
        // A dirty bucket can also be a repack candidate. Consume both heads
        // in one leaf merge, with just one retirement of the old reference.
        if dirty.rewrite.buckets.front() == Some(&prefix) {
            dirty.rewrite.buckets.pop_front();
        }
        return write_leaf(files, readers, tablet, prefix, previous, dirty);
    }
    let mut children = match previous {
        Some(reference) => read_branch(readers, reference, tablet, depth, prefix)?,
        None => BTreeMap::new(),
    };
    while let Some(bucket) = dirty
        .next_bucket()
        .filter(|bucket| *bucket >> (8 * depth) == prefix)
    {
        let child_prefix = bucket >> (8 * u32::from(depth - 1));
        let digit = child_prefix as u8;
        let child = put_subtree(
            files,
            readers,
            tablet,
            depth - 1,
            child_prefix,
            children.get(&digit).copied(),
            dirty,
        )?;
        children.insert(digit, child);
    }
    if dirty.rewrite.all {
        // All dirty keys under this prefix have already been merged. Stream
        // the remaining old children without materializing a list of leaves.
        for (&digit, child) in &mut children {
            if child.pack.generation != files.generation {
                *child = put_subtree(
                    files,
                    readers,
                    tablet,
                    depth - 1,
                    (prefix << 8) | u64::from(digit),
                    Some(*child),
                    dirty,
                )?;
            }
        }
    }
    let mut raw = Vec::with_capacity(4 + 33 * children.len());
    raw.extend_from_slice(&(children.len() as u32).to_le_bytes());
    for (digit, reference) in children {
        raw.push(digit);
        reference.encode(&mut raw);
    }
    let mut output = files.create(key(tablet, depth, prefix))?;
    output.frame(&raw)?;
    output.finish()
}

pub(super) fn edit<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    tablet: TabletId,
    slots: SlotRange,
    prior: Option<FileRef>,
    changes: CatalogDefinitions<'_>,
    rewrite: Rewrite,
) -> Result<Option<FileRef>> {
    let mut dirty = SortedDefinitions::new(changes, slots, rewrite)?;
    if dirty.next_bucket().is_none() && !dirty.rewrite.all {
        return Ok(prior);
    }
    let mut readers = PackReaders::new(files.fs, files.dir);
    put_subtree(
        files,
        &mut readers,
        tablet,
        ROOT_DEPTH,
        0,
        prior,
        &mut dirty,
    )
    .map(Some)
}

pub(super) fn visit_defs<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    reference: FileRef,
    visit: &mut impl FnMut(SeriesDef) -> Result<()>,
) -> Result<()> {
    if depth == 0 {
        let block = readers.open(reference, key(tablet, 0, prefix))?;
        let mut leaf = LeafReader::new(block, prefix);
        while let Some(def) = leaf.next_def()? {
            visit(def)?;
        }
    } else {
        for (digit, child) in read_branch(readers, reference, tablet, depth, prefix)? {
            visit_defs(
                readers,
                tablet,
                depth - 1,
                (prefix << 8) | u64::from(digit),
                child,
                visit,
            )?;
        }
    }
    Ok(())
}

/// Walk index references without decoding leaf payloads.
pub(super) fn visit_refs<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    reference: FileRef,
    visit: &mut impl FnMut(FileRef) -> Result<()>,
) -> Result<()> {
    visit(reference)?;
    if depth > 0 {
        for (digit, child) in read_branch(readers, reference, tablet, depth, prefix)? {
            visit_refs(
                readers,
                tablet,
                depth - 1,
                (prefix << 8) | u64::from(digit),
                child,
                visit,
            )?;
        }
    }
    Ok(())
}
