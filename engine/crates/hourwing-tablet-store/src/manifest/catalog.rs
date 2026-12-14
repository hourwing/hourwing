// SPDX-License-Identifier: Apache-2.0

//! Copy-on-write adaptive radix tree over the high 56 bits of SeriesId.
//!
//! Small subtrees at any depth (`<= adaptive_leaf_bytes` raw) collapse into a
//! single adaptive leaf (`kind = ADAPTIVE_LEAF_KIND_BASE + depth`) instead of
//! materializing a fixed 7-level branch chain. Once a subtree outgrows that
//! threshold it splits into an 8-bit branch node (`kind = depth`), down to
//! depth-0 leaves (`kind = 0`) covering 256 IDs each across independently
//! checked frames. Legacy fixed-depth V2 trees remain fully readable and
//! incrementally updatable.

use super::super::*;
use super::files::{
    corrupt, BlockReader, FileKey, FileRef, NodeKind, OutputFiles, PackReaders,
    ADAPTIVE_LEAF_KIND_BASE, TARGET_RAW_BYTES,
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct LeafRef {
    pub bucket: u64,
    pub depth: u8,
    pub prefix: u64,
    pub file: FileRef,
}

#[inline]
const fn bucket_shift(depth: u8) -> u32 {
    8 * depth as u32
}

#[inline]
const fn start_bucket(depth: u8, prefix: u64) -> u64 {
    prefix << bucket_shift(depth)
}

#[inline]
const fn max_bucket(depth: u8, prefix: u64) -> u64 {
    if depth == ROOT_DEPTH {
        (1u64 << 56) - 1
    } else {
        let shift = bucket_shift(depth);
        (prefix << shift) | ((1u64 << shift) - 1)
    }
}

#[inline]
const fn bucket_in_prefix(bucket: u64, depth: u8, prefix: u64) -> bool {
    (bucket >> bucket_shift(depth)) == prefix
}

#[inline]
const fn id_in_prefix(id: SeriesId, depth: u8, prefix: u64) -> bool {
    bucket_in_prefix(id.0 >> LEAF_BITS, depth, prefix)
}

#[inline]
fn branch_key(tablet: TabletId, depth: u8, prefix: u64) -> FileKey {
    FileKey {
        kind: depth,
        tablet,
        key: prefix,
    }
}

#[inline]
fn leaf_key(tablet: TabletId, depth: u8, prefix: u64) -> FileKey {
    FileKey {
        kind: if depth == 0 {
            0
        } else {
            ADAPTIVE_LEAF_KIND_BASE + depth
        },
        tablet,
        key: prefix,
    }
}

fn decode_branch<F: File>(
    mut input: BlockReader<F>,
    pack_generation: u64,
) -> Result<BTreeMap<u8, FileRef>> {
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
        children.insert(digit, FileRef::decode(&mut r, pack_generation)?);
        previous = Some(digit);
    }
    Ok(children)
}

fn write_branch<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    children: BTreeMap<u8, FileRef>,
) -> Result<FileRef> {
    let mut raw = Vec::with_capacity(4 + 33 * children.len());
    raw.extend_from_slice(&(children.len() as u32).to_le_bytes());
    for (digit, reference) in children {
        raw.push(digit);
        reference.encode(&mut raw);
    }
    let mut output = files.create(branch_key(tablet, depth, prefix))?;
    output.frame(&raw)?;
    output.finish()
}

pub(super) fn last_bucket<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    mut reference: FileRef,
) -> Result<u64> {
    let mut prefix = 0;
    for depth in (1..=ROOT_DEPTH).rev() {
        let (kind, input) = readers.open_catalog_node(reference, tablet, depth, prefix)?;
        match kind {
            NodeKind::Leaf => return Ok(start_bucket(depth, prefix)),
            NodeKind::Branch => {
                let children = decode_branch(input, reference.pack.generation)?;
                let (&digit, &last) = children
                    .last_key_value()
                    .ok_or(corrupt("empty catalog branch"))?;
                prefix = (prefix << 8) | u64::from(digit);
                reference = last;
            }
        }
    }
    Ok(prefix)
}

/// Seek to the first live leaf covering a bucket at or after `start`. A false
/// return stops the entire walk. The caller can probe frame lengths with the
/// same reader cache.
pub(super) fn visit_leaf_refs<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    reference: FileRef,
    start: u64,
    visit: &mut impl FnMut(&mut PackReaders<'_, F>, LeafRef) -> Result<bool>,
) -> Result<bool> {
    if depth == 0 {
        return visit(
            readers,
            LeafRef {
                bucket: prefix,
                depth: 0,
                prefix,
                file: reference,
            },
        );
    }
    let (kind, input) = readers.open_catalog_node(reference, tablet, depth, prefix)?;
    match kind {
        NodeKind::Leaf => {
            drop(input);
            if max_bucket(depth, prefix) < start {
                return Ok(true);
            }
            visit(
                readers,
                LeafRef {
                    bucket: start_bucket(depth, prefix),
                    depth,
                    prefix,
                    file: reference,
                },
            )
        }
        NodeKind::Branch => {
            let first = if bucket_in_prefix(start, depth, prefix) {
                (start >> bucket_shift(depth - 1)) as u8
            } else {
                0
            };
            let children = decode_branch(input, reference.pack.generation)?;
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
    }
}

pub(super) fn leaf_raw_bytes<F: Fs>(
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    leaf: LeafRef,
) -> Result<u64> {
    readers
        .open(leaf.file, leaf_key(tablet, leaf.depth, leaf.prefix))?
        .leaf_raw_bytes()
}

struct LeafReader<F> {
    input: BlockReader<F>,
    raw: Vec<u8>,
    offset: usize,
    depth: u8,
    prefix: u64,
    previous: Option<SeriesId>,
}

impl<F: File> LeafReader<F> {
    fn new(input: BlockReader<F>, depth: u8, prefix: u64) -> Self {
        Self {
            input,
            raw: Vec::new(),
            offset: 0,
            depth,
            prefix,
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
        if !id_in_prefix(id, self.depth, self.prefix)
            || self.previous.is_some_and(|prior| prior >= id)
        {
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

    fn has_dirty_in_prefix(&self, depth: u8, prefix: u64) -> bool {
        self.next
            .as_ref()
            .is_some_and(|def| id_in_prefix(def.series_id, depth, prefix))
    }

    fn consume_rewrites_in_prefix(&mut self, depth: u8, prefix: u64) {
        while self
            .rewrite
            .buckets
            .front()
            .is_some_and(|&bucket| bucket_in_prefix(bucket, depth, prefix))
        {
            self.rewrite.buckets.pop_front();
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

fn write_depth0_leaf<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    bucket: u64,
    previous: Option<FileRef>,
    dirty: &mut SortedDefinitions<'_>,
) -> Result<FileRef> {
    let key = leaf_key(tablet, 0, bucket);
    let mut old = previous
        .map(|reference| readers.open(reference, key))
        .transpose()?
        .map(|input| LeafReader::new(input, 0, bucket));
    enum Row<'a> {
        Checked(&'a [u8]),
        Changed(&'a SeriesDef),
    }
    let mut output = files.create(key)?;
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

/// Sorted merge of an optional old adaptive leaf and dirty definitions scoped
/// to `(depth, prefix)`. Validates every old record and resolves ID conflicts.
struct MergedLeafStream<'a, 'b, F: File> {
    old: Option<LeafReader<F>>,
    old_next: Option<SeriesId>,
    old_buf: Vec<u8>,
    dirty: &'a mut SortedDefinitions<'b>,
    depth: u8,
    prefix: u64,
}

impl<'a, 'b, F: File> MergedLeafStream<'a, 'b, F> {
    fn new(
        old: Option<LeafReader<F>>,
        dirty: &'a mut SortedDefinitions<'b>,
        depth: u8,
        prefix: u64,
    ) -> Self {
        Self {
            old,
            old_next: None,
            old_buf: Vec::new(),
            dirty,
            depth,
            prefix,
        }
    }

    fn ensure_old(&mut self) -> Result<()> {
        if self.old_next.is_none() {
            if let Some(reader) = self.old.as_mut() {
                if let Some((bytes, id)) = reader.next_encoded()? {
                    self.old_buf.clear();
                    self.old_buf.extend_from_slice(bytes);
                    self.old_next = Some(id);
                } else {
                    self.old = None;
                }
            }
        }
        Ok(())
    }

    fn next_into(&mut self, out: &mut Vec<u8>) -> Result<Option<SeriesId>> {
        self.ensure_old()?;
        let dirty_id = self
            .dirty
            .next
            .as_ref()
            .filter(|def| id_in_prefix(def.series_id, self.depth, self.prefix))
            .map(|def| def.series_id);
        match (self.old_next, dirty_id) {
            (None, None) => Ok(None),
            (Some(oid), None) => {
                out.extend_from_slice(&self.old_buf);
                self.old_next = None;
                Ok(Some(oid))
            }
            (None, Some(did)) => {
                let changed = self
                    .dirty
                    .next
                    .as_ref()
                    .ok_or(corrupt("missing dirty series definition"))?;
                encoded_size(changed)?;
                changed.encode(out);
                self.dirty.advance()?;
                Ok(Some(did))
            }
            (Some(oid), Some(did)) => {
                if did < oid {
                    let changed = self
                        .dirty
                        .next
                        .as_ref()
                        .ok_or(corrupt("missing dirty series definition"))?;
                    encoded_size(changed)?;
                    changed.encode(out);
                    self.dirty.advance()?;
                    Ok(Some(did))
                } else if oid < did {
                    out.extend_from_slice(&self.old_buf);
                    self.old_next = None;
                    Ok(Some(oid))
                } else {
                    let existing = SeriesDef::decode(&mut Reader::new(&self.old_buf))?;
                    let changed = self
                        .dirty
                        .next
                        .as_ref()
                        .ok_or(corrupt("missing dirty series definition"))?;
                    if existing.scope_id != changed.scope_id
                        || existing.canonical_labels != changed.canonical_labels
                    {
                        return Err(ContractError::SeriesDefinitionConflict {
                            series_id: changed.series_id,
                            reason: "catalog upsert disagrees on scope or canonical labels",
                        });
                    }
                    if changed.first_origin < existing.first_origin {
                        encoded_size(changed)?;
                        changed.encode(out);
                    } else {
                        out.extend_from_slice(&self.old_buf);
                    }
                    self.old_next = None;
                    self.dirty.advance()?;
                    Ok(Some(oid))
                }
            }
        }
    }
}

/// Depth of a single `SlotId` (`bucket_shift(5) == 40`, prefix == 16-bit slot).
/// At or below this depth, adaptive leaves collapse only a single depth-0 bucket
/// (<= 256 locals) so growing slots split immediately when local IDs cross 256
/// and freeze earlier depth-0 buckets instead of rewriting them on later cuts.
const SINGLE_SLOT_DEPTH: u8 = 5;

struct BufferedRecords {
    raw: Vec<u8>,
    spans: Vec<(SeriesId, usize, usize)>,
    cursor: usize,
    last_bucket: u64,
}

/// Bounded-memory replay stack over a [`MergedLeafStream`] allowing adaptive
/// leaves at any depth to spill smoothly into lower-depth children without
/// double-decoding or exceeding `ROOT_DEPTH * adaptive_leaf_bytes` memory.
struct SplitStream<'a, 'b, F: File> {
    stack: Vec<BufferedRecords>,
    tail: MergedLeafStream<'a, 'b, F>,
    peeked_id: Option<SeriesId>,
    peeked_bytes: Vec<u8>,
}

impl<'a, 'b, F: File> SplitStream<'a, 'b, F> {
    fn new(tail: MergedLeafStream<'a, 'b, F>) -> Self {
        Self {
            stack: Vec::new(),
            tail,
            peeked_id: None,
            peeked_bytes: Vec::new(),
        }
    }

    fn trim_stack(&mut self) {
        while self
            .stack
            .last()
            .is_some_and(|top| top.cursor >= top.spans.len())
        {
            self.stack.pop();
        }
    }

    fn peek_in(&mut self, depth: u8, prefix: u64) -> Result<Option<(SeriesId, usize)>> {
        self.trim_stack();
        if let Some(top) = self.stack.last() {
            let (id, start, end) = top.spans[top.cursor];
            return Ok(id_in_prefix(id, depth, prefix).then_some((id, end - start)));
        }
        if self.peeked_id.is_none() {
            self.peeked_bytes.clear();
            self.peeked_id = self.tail.next_into(&mut self.peeked_bytes)?;
        }
        Ok(self
            .peeked_id
            .filter(|&id| id_in_prefix(id, depth, prefix))
            .map(|id| (id, self.peeked_bytes.len())))
    }

    fn take_next(&mut self, out: &mut Vec<u8>) -> Result<Option<SeriesId>> {
        self.trim_stack();
        if let Some(top) = self.stack.last_mut() {
            let (id, start, end) = top.spans[top.cursor];
            top.cursor += 1;
            out.extend_from_slice(&top.raw[start..end]);
            if top.cursor >= top.spans.len() {
                self.stack.pop();
            }
            return Ok(Some(id));
        }
        if let Some(id) = self.peeked_id.take() {
            out.extend_from_slice(&self.peeked_bytes);
            self.peeked_bytes.clear();
            return Ok(Some(id));
        }
        self.tail.next_into(out)
    }

    fn top_spans_multiple_buckets(&mut self, depth: u8, prefix: u64) -> bool {
        self.trim_stack();
        let Some(top) = self.stack.last() else {
            return false;
        };
        let first_id = top.spans[top.cursor].0;
        if !id_in_prefix(first_id, depth, prefix) {
            return false;
        }
        let first_bucket = first_id.0 >> LEAF_BITS;
        if top.last_bucket != first_bucket && bucket_in_prefix(top.last_bucket, depth, prefix) {
            return true;
        }
        if let Some(pid) = self.peeked_id {
            if id_in_prefix(pid, depth, prefix) && (pid.0 >> LEAF_BITS) != first_bucket {
                return true;
            }
        }
        false
    }

    fn push_buffered(&mut self, raw: Vec<u8>, spans: Vec<(SeriesId, usize, usize)>) {
        if let Some(&(last_id, _, _)) = spans.last() {
            self.stack.push(BufferedRecords {
                raw,
                spans,
                cursor: 0,
                last_bucket: last_id.0 >> LEAF_BITS,
            });
        }
    }
}

fn write_buffered_leaf<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    raw: &[u8],
    spans: &[(SeriesId, usize, usize)],
) -> Result<FileRef> {
    let mut output = files.create(leaf_key(tablet, depth, prefix))?;
    if raw.len() <= TARGET_RAW_BYTES {
        output.frame(raw)?;
    } else {
        let mut frame_start = 0usize;
        let mut frame_end = 0usize;
        for &(_, start, end) in spans {
            let len = end - start;
            if frame_end > frame_start && (frame_end - frame_start) + len > TARGET_RAW_BYTES {
                output.frame(&raw[frame_start..frame_end])?;
                frame_start = start;
            }
            frame_end = end;
        }
        if frame_end > frame_start {
            output.frame(&raw[frame_start..frame_end])?;
        }
    }
    let leaf = output.finish()?;
    Batch::record(
        &mut files.recent,
        (tablet, start_bucket(depth, prefix)),
        leaf,
        raw.len() as u64,
    );
    Ok(leaf)
}

fn write_stream_subtree<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    stream: &mut SplitStream<'_, '_, F::File>,
    adaptive_leaf_bytes: usize,
) -> Result<FileRef> {
    if depth == 0 {
        let mut output = files.create(leaf_key(tablet, 0, prefix))?;
        let mut raw = Vec::new();
        let mut flushed = 0u64;
        while let Some((_, size)) = stream.peek_in(0, prefix)? {
            if !raw.is_empty() && raw.len() + size > TARGET_RAW_BYTES {
                output.frame(&raw)?;
                flushed += raw.len() as u64;
                raw = Vec::new();
            }
            let _ = stream.take_next(&mut raw)?;
        }
        if !raw.is_empty() {
            output.frame(&raw)?;
        }
        let leaf = output.finish()?;
        Batch::record(
            &mut files.recent,
            (tablet, prefix),
            leaf,
            flushed + raw.len() as u64,
        );
        return Ok(leaf);
    }

    let mut raw = Vec::new();
    let mut spans = Vec::new();
    let mut overflowed = false;
    if adaptive_leaf_bytes == 0
        || (depth <= SINGLE_SLOT_DEPTH && stream.top_spans_multiple_buckets(depth, prefix))
    {
        overflowed = true;
    } else {
        let mut first_bucket: Option<u64> = None;
        while let Some((id, size)) = stream.peek_in(depth, prefix)? {
            let bucket = id.0 >> LEAF_BITS;
            if depth <= SINGLE_SLOT_DEPTH && first_bucket.is_some_and(|first| first != bucket) {
                overflowed = true;
                break;
            }
            if raw.len() + size > adaptive_leaf_bytes {
                overflowed = true;
                break;
            }
            if first_bucket.is_none() {
                first_bucket = Some(bucket);
            }
            let start = raw.len();
            let Some(id) = stream.take_next(&mut raw)? else {
                return Err(corrupt("catalog merge stream ended unexpectedly"));
            };
            spans.push((id, start, raw.len()));
        }
    }

    if !overflowed {
        return write_buffered_leaf(files, tablet, depth, prefix, &raw, &spans);
    }

    // Subtree outgrew the adaptive leaf cap: remove any prior hint for this
    // collapsed node and split into children at `depth - 1`.
    Batch::retire_key(&mut files.recent, (tablet, start_bucket(depth, prefix)));
    stream.push_buffered(raw, spans);
    let mut children = BTreeMap::new();
    let child_shift = bucket_shift(depth - 1);
    while let Some((id, _)) = stream.peek_in(depth, prefix)? {
        let child_prefix = (id.0 >> LEAF_BITS) >> child_shift;
        let digit = child_prefix as u8;
        let child = write_stream_subtree(
            files,
            tablet,
            depth - 1,
            child_prefix,
            stream,
            adaptive_leaf_bytes,
        )?;
        children.insert(digit, child);
    }
    write_branch(files, tablet, depth, prefix, children)
}

#[allow(clippy::too_many_arguments)]
fn put_subtree<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    readers: &mut PackReaders<'_, F>,
    tablet: TabletId,
    depth: u8,
    prefix: u64,
    previous: Option<FileRef>,
    dirty: &mut SortedDefinitions<'_>,
    adaptive_leaf_bytes: usize,
) -> Result<FileRef> {
    if let Some(reference) = previous {
        files.retire(reference)?;
    }
    if depth == 0 {
        // A dirty bucket can also be a repack candidate. Consume both heads
        // in one leaf merge, with just one retirement of the old reference.
        dirty.consume_rewrites_in_prefix(0, prefix);
        return write_depth0_leaf(files, readers, tablet, prefix, previous, dirty);
    }

    let previous_branch = match previous {
        Some(reference) => {
            let (kind, input) = readers.open_catalog_node(reference, tablet, depth, prefix)?;
            match kind {
                NodeKind::Branch => Some(decode_branch(input, reference.pack.generation)?),
                NodeKind::Leaf => {
                    dirty.consume_rewrites_in_prefix(depth, prefix);
                    let tail = MergedLeafStream::new(
                        Some(LeafReader::new(input, depth, prefix)),
                        dirty,
                        depth,
                        prefix,
                    );
                    let mut stream = SplitStream::new(tail);
                    return write_stream_subtree(
                        files,
                        tablet,
                        depth,
                        prefix,
                        &mut stream,
                        adaptive_leaf_bytes,
                    );
                }
            }
        }
        None if adaptive_leaf_bytes > 0 => {
            dirty.consume_rewrites_in_prefix(depth, prefix);
            let tail = MergedLeafStream::new(None, dirty, depth, prefix);
            let mut stream = SplitStream::new(tail);
            return write_stream_subtree(
                files,
                tablet,
                depth,
                prefix,
                &mut stream,
                adaptive_leaf_bytes,
            );
        }
        None => Some(BTreeMap::new()),
    };

    let mut children = previous_branch.unwrap_or_default();
    let child_shift = bucket_shift(depth - 1);
    while let Some(bucket) = dirty
        .next_bucket()
        .filter(|bucket| bucket_in_prefix(*bucket, depth, prefix))
    {
        let child_prefix = bucket >> child_shift;
        let digit = child_prefix as u8;
        let existing_child = children.get(&digit).copied();
        if existing_child.is_none() && !dirty.has_dirty_in_prefix(depth - 1, child_prefix) {
            // Stale rewrite hint from an adaptive leaf that later split without
            // populating this digit: drop the obsolete hint cleanly.
            dirty.consume_rewrites_in_prefix(depth - 1, child_prefix);
            continue;
        }
        let child = put_subtree(
            files,
            readers,
            tablet,
            depth - 1,
            child_prefix,
            existing_child,
            dirty,
            adaptive_leaf_bytes,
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
                    adaptive_leaf_bytes,
                )?;
            }
        }
    }
    write_branch(files, tablet, depth, prefix, children)
}

pub(super) fn edit<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    tablet: TabletId,
    slots: SlotRange,
    prior: Option<FileRef>,
    changes: CatalogDefinitions<'_>,
    rewrite: Rewrite,
    adaptive_leaf_bytes: usize,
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
        adaptive_leaf_bytes,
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
    let (kind, input) = readers.open_catalog_node(reference, tablet, depth, prefix)?;
    match kind {
        NodeKind::Leaf => {
            let mut leaf = LeafReader::new(input, depth, prefix);
            while let Some(def) = leaf.next_def()? {
                visit(def)?;
            }
        }
        NodeKind::Branch => {
            for (digit, child) in decode_branch(input, reference.pack.generation)? {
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
        let (kind, input) = readers.open_catalog_node(reference, tablet, depth, prefix)?;
        if kind == NodeKind::Branch {
            for (digit, child) in decode_branch(input, reference.pack.generation)? {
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
    }
    Ok(())
}
