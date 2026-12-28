// SPDX-License-Identifier: Apache-2.0
//! Primary-only `SeriesId` allocation and secondary/learner backfill-safe `SeriesDef` verification (Contract Item 3, M1).

use crate::error::{ContractError, Result};
use crate::ids::{
    Epoch, OriginSeq, ReadWatermark, ScopeId, SeriesId, SlotId, SlotRange, TabletId, TabletSeq,
};
use crate::label_cache::{LabelCache, PostingVersions};
use crate::label_index::{LabelIndex, LabelIndexStats, LabelTerm};
use hourwing_encoding::varint::{put_len_bytes, put_uvarint, Reader};
use std::collections::BTreeMap;
use std::hash::BuildHasher;
use std::sync::{Arc, LazyLock};

pub mod entity;
pub mod otlp_entity;
mod overlay_map;
mod pages;
mod pending;
pub mod prom_entity;
pub(crate) use pages::FingerprintFilter;
use pages::{BucketPages, Column, LabelSlabs};
pub use pages::{
    IdentityPagePlan, PreparedAllocatorFold, PreparedDirectoryFold, PreparedIdentityPages,
};
use pending::AllocatorOverlay;

/// One canonical `(name, value)` UTF-8 label pair (`name` non-empty, `value` non-empty).
#[derive(
    Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct CanonicalLabel {
    pub name: String,
    pub value: String,
}

impl CanonicalLabel {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let value = value.into();
        validate_label(None, &name, &value)?;
        Ok(Self { name, value })
    }
}

const MAX_SERIES_LABELS: usize = 512;

fn validate_label(previous: Option<&str>, name: &str, value: &str) -> Result<()> {
    if name.is_empty() || value.is_empty() {
        return Err(ContractError::InvalidArgument(
            "canonical label name and value must be non-empty",
        ));
    }
    if previous.is_some_and(|prior| prior >= name) {
        return Err(ContractError::InvalidArgument(
            "canonical labels must be strictly sorted by unique name",
        ));
    }
    Ok(())
}

/// Validates that the labels fit a durable series definition and have unique, sorted names.
pub fn validate_canonical_labels(labels: &[CanonicalLabel]) -> Result<()> {
    validated_label_size(labels).map(|_| ())
}

fn validated_label_size(labels: &[CanonicalLabel]) -> Result<usize> {
    if labels.len() > MAX_SERIES_LABELS {
        return Err(ContractError::InvalidArgument(
            "series exceeds the label count limit",
        ));
    }
    if labels.is_empty() {
        return Err(ContractError::InvalidArgument(
            "series must contain at least one canonical label",
        ));
    }
    let mut previous = None;
    let mut packed_bytes = 0;
    for label in labels {
        validate_label(previous, &label.name, &label.value)?;
        packed_bytes += label.name.len() + label.value.len() + 2;
        previous = Some(label.name.as_str());
    }
    Ok(packed_bytes)
}

/// Appends deterministic `name 0xFF value 0xFF ...` packed bytes for `labels` to `out`.
pub fn encode_canonical_label_bytes_into(labels: &[CanonicalLabel], out: &mut Vec<u8>) {
    let cap: usize = labels
        .iter()
        .map(|l| l.name.len() + l.value.len() + 2)
        .sum();
    out.reserve(cap);
    for l in labels {
        out.extend_from_slice(l.name.as_bytes());
        out.push(0xff);
        out.extend_from_slice(l.value.as_bytes());
        out.push(0xff);
    }
}

/// Encodes canonical labels into deterministic `name 0xFF value 0xFF ...` bytes for slot routing.
pub fn encode_canonical_label_bytes(labels: &[CanonicalLabel]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_canonical_label_bytes_into(labels, &mut out);
    out
}

/// Decodes and validates packed canonical label bytes (`name 0xFF value 0xFF ...`) into `Vec<CanonicalLabel>`.
pub fn decode_packed_canonical_labels(packed: &[u8]) -> Result<Vec<CanonicalLabel>> {
    if packed.is_empty() || packed.last() != Some(&0xff) {
        return Err(ContractError::InvalidArgument(
            "packed canonical labels must be non-empty and 0xFF-terminated",
        ));
    }
    let body = &packed[..packed.len() - 1];
    let mut parts = body.split(|&b| b == 0xff);
    let mut labels = Vec::new();
    let mut prev_name: Option<&str> = None;
    while let Some(name_bytes) = parts.next() {
        if labels.len() == MAX_SERIES_LABELS {
            return Err(ContractError::InvalidArgument(
                "series exceeds the label count limit",
            ));
        }
        let Some(val_bytes) = parts.next() else {
            return Err(ContractError::InvalidArgument(
                "packed canonical labels has odd token count",
            ));
        };
        let name = std::str::from_utf8(name_bytes)
            .map_err(|_| ContractError::InvalidArgument("canonical label name must be UTF-8"))?;
        let value = std::str::from_utf8(val_bytes)
            .map_err(|_| ContractError::InvalidArgument("canonical label value must be UTF-8"))?;
        validate_label(prev_name, name, value)?;
        prev_name = Some(name);
        labels.push(CanonicalLabel {
            name: name.to_owned(),
            value: value.to_owned(),
        });
    }
    if labels.is_empty() {
        return Err(ContractError::InvalidArgument(
            "series must contain at least one canonical label",
        ));
    }
    Ok(labels)
}

/// Compares two `name 0xFF value 0xFF ...` packed label byte slices in the exact same
/// lexicographical order as `Vec<CanonicalLabel>::cmp`.
#[inline]
pub fn cmp_packed_canonical_labels(mut a: &[u8], mut b: &[u8]) -> std::cmp::Ordering {
    while let (Some(x), Some(y)) = (a.first_chunk::<8>(), b.first_chunk::<8>()) {
        if x != y {
            break;
        }
        a = &a[8..];
        b = &b[8..];
    }
    // End of input sorts before a separator, which sorts before every field byte.
    let rank = |&byte: &u8| byte.wrapping_add(1);
    a.iter().map(rank).cmp(b.iter().map(rank))
}

/// Process-local fast 64-bit fingerprint of `(scope, packed_canonical_labels)`.
#[inline]
pub fn fingerprint_packed_labels(scope: ScopeId, packed: &[u8]) -> u64 {
    static HASHER: LazyLock<foldhash::fast::RandomState> =
        LazyLock::new(foldhash::fast::RandomState::default);
    HASHER.hash_one((scope.0, packed))
}

fn with_packed_canonical_labels<R>(labels: &[CanonicalLabel], f: impl FnOnce(&[u8]) -> R) -> R {
    #[cfg(test)]
    LABEL_PACKS.with(|calls| calls.set(calls.get() + 1));
    let total: usize = labels
        .iter()
        .map(|l| l.name.len() + l.value.len() + 2)
        .sum();
    if total <= 1024 {
        let mut stack = [0u8; 1024];
        let mut pos = 0usize;
        for l in labels {
            let nb = l.name.as_bytes();
            stack[pos..pos + nb.len()].copy_from_slice(nb);
            pos += nb.len();
            stack[pos] = 0xff;
            pos += 1;
            let vb = l.value.as_bytes();
            stack[pos..pos + vb.len()].copy_from_slice(vb);
            pos += vb.len();
            stack[pos] = 0xff;
            pos += 1;
        }
        f(&stack[..pos])
    } else {
        let buf = encode_canonical_label_bytes(labels);
        f(&buf)
    }
}

fn packed_matches_labels(packed: &[u8], labels: &[CanonicalLabel]) -> bool {
    let mut pos = 0usize;
    for lbl in labels {
        let nb = lbl.name.as_bytes();
        let n_end = pos + nb.len();
        if packed.get(pos..n_end) != Some(nb) || packed.get(n_end) != Some(&0xff) {
            return false;
        }
        pos = n_end + 1;
        let vb = lbl.value.as_bytes();
        let v_end = pos + vb.len();
        if packed.get(pos..v_end) != Some(vb) || packed.get(v_end) != Some(&0xff) {
            return false;
        }
        pos = v_end + 1;
    }
    pos == packed.len()
}

fn fingerprint_canonical_labels(scope: ScopeId, labels: &[CanonicalLabel]) -> u64 {
    with_packed_canonical_labels(labels, |packed| fingerprint_packed_labels(scope, packed))
}

/// Primary-assigned series definition frame carried in WAL, replication batches, and logical slices.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SeriesDef {
    pub scope_id: ScopeId,
    pub series_id: SeriesId,
    pub canonical_labels: Vec<CanonicalLabel>,
    /// First `OriginSeq` at which this series became durable (governs discovery visibility under `ReadWatermark`).
    pub first_origin: OriginSeq,
}

impl SeriesDef {
    pub fn new(
        scope_id: ScopeId,
        series_id: SeriesId,
        canonical_labels: Vec<CanonicalLabel>,
        first_origin: OriginSeq,
    ) -> Result<Self> {
        validate_canonical_labels(&canonical_labels)?;
        SeriesId::try_from_raw(series_id.0)?;
        Ok(Self {
            scope_id,
            series_id,
            canonical_labels,
            first_origin,
        })
    }

    /// Compact varint wire/WAL encoding of a [`SeriesDef`].
    pub fn encode(&self, out: &mut Vec<u8>) {
        put_uvarint(out, u64::from(self.scope_id.0));
        put_uvarint(out, self.series_id.0);
        put_uvarint(out, self.first_origin.epoch);
        put_uvarint(out, self.first_origin.tablet_seq);
        put_uvarint(out, u64::from(self.first_origin.ordinal));
        put_uvarint(out, self.canonical_labels.len() as u64);
        for lbl in &self.canonical_labels {
            put_len_bytes(out, lbl.name.as_bytes());
            put_len_bytes(out, lbl.value.as_bytes());
        }
    }

    /// Bounds-checked varint decoding of a [`SeriesDef`].
    pub fn decode(r: &mut Reader<'_>) -> Result<Self> {
        let mut canonical_labels = Vec::new();
        let (scope_id, series_id, first_origin) =
            Self::read_fields(r, Some(&mut canonical_labels), |_, _| {})?;
        Ok(Self {
            scope_id,
            series_id,
            canonical_labels,
            first_origin,
        })
    }

    /// Advance over one complete definition and validate every field, including
    /// UTF-8 and canonical label order. No label strings need to be retained.
    pub fn read_validated_id(r: &mut Reader<'_>) -> Result<SeriesId> {
        Self::read_fields(r, None, |_, _| {}).map(|(_, id, _)| id)
    }

    /// Validate one encoded definition without allocating, returning the exact
    /// label count and string bytes needed by `decode` on the same input.
    pub fn read_validated_label_size(r: &mut Reader<'_>) -> Result<(usize, usize)> {
        let mut count = 0;
        let mut bytes = 0;
        Self::read_fields(r, None, |name, value| {
            count += 1;
            bytes += name.len() + value.len();
        })?;
        Ok((count, bytes))
    }

    fn read_fields(
        r: &mut Reader<'_>,
        mut labels: Option<&mut Vec<CanonicalLabel>>,
        mut visit: impl FnMut(&str, &str),
    ) -> Result<(ScopeId, SeriesId, OriginSeq)> {
        let scope_raw = u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("SeriesDef scope_id varint"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("SeriesDef scope_id overflow"))?;
        let sid_raw = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("SeriesDef series_id varint"))?;
        let epoch = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("SeriesDef origin.epoch varint"))?;
        let tablet_seq = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("SeriesDef origin.tablet_seq varint"))?;
        let ordinal = u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("SeriesDef origin.ordinal varint"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("SeriesDef origin.ordinal overflow"))?;
        let count = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("SeriesDef label_count varint"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("SeriesDef label_count overflow"))?;
        if !(1..=MAX_SERIES_LABELS).contains(&count) {
            return Err(ContractError::CorruptFormat(
                "SeriesDef label_count out of bounds",
            ));
        }
        if let Some(output) = &mut labels {
            output.reserve_exact(count);
        }
        let mut previous = None;
        for _ in 0..count {
            let name_bytes = r
                .len_bytes()
                .map_err(|_| ContractError::CorruptFormat("SeriesDef label name bytes"))?;
            let val_bytes = r
                .len_bytes()
                .map_err(|_| ContractError::CorruptFormat("SeriesDef label value bytes"))?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| ContractError::CorruptFormat("SeriesDef label name UTF-8"))?;
            let value = std::str::from_utf8(val_bytes)
                .map_err(|_| ContractError::CorruptFormat("SeriesDef label value UTF-8"))?;
            validate_label(previous, name, value)?;
            previous = Some(name);
            visit(name, value);
            if let Some(output) = &mut labels {
                output.push(CanonicalLabel {
                    name: name.to_owned(),
                    value: value.to_owned(),
                });
            }
        }
        Ok((
            ScopeId(scope_raw),
            SeriesId::try_from_raw(sid_raw)?,
            OriginSeq::new(Epoch(epoch), TabletSeq(tablet_seq), ordinal),
        ))
    }
}

/// IDs that share one identity fingerprint, kept in ascending order.
/// Almost every bucket holds a single ID, which stays inline.
#[derive(Clone, Debug, PartialEq, Eq)]
enum IdentityBucket {
    One(SeriesId),
    Many(Vec<SeriesId>),
}

impl IdentityBucket {
    fn ids(&self) -> &[SeriesId] {
        match self {
            Self::One(id) => std::slice::from_ref(id),
            Self::Many(ids) => ids,
        }
    }

    fn insert_id(&mut self, id: SeriesId) {
        let mut ids = self.ids().to_vec();
        match ids.binary_search(&id) {
            Ok(_) => return,
            Err(at) => ids.insert(at, id),
        }
        *self = Self::Many(ids);
    }
}

#[inline]
fn hash_str(s: &str) -> u64 {
    static HASHER: LazyLock<foldhash::fast::RandomState> =
        LazyLock::new(foldhash::fast::RandomState::default);
    HASHER.hash_one(s.as_bytes())
}

#[inline]
fn fast_uvarint(buf: &[u8], pos: &mut usize) -> Option<usize> {
    let b0 = *buf.get(*pos)?;
    *pos += 1;
    if b0 < 0x80 {
        return Some(usize::from(b0));
    }
    let mut val = u64::from(b0 & 0x7f);
    let mut shift = 7u32;
    loop {
        if shift >= 64 {
            return None;
        }
        let b = *buf.get(*pos)?;
        *pos += 1;
        val |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return usize::try_from(val).ok();
        }
        shift += 7;
    }
}

/// Bit-packed arena reference bounds shared by `CompactSeriesSlot` and `FlatIdentityEntry`.
// Wide records own their slab and start at zero. Their length reuses
// the offset field, leaving 28 bits for a slab number in both layouts.
// The normal layout also carries a shared-key bit and permits an empty
// append at the end of a full slab. The wide layout fits 512 pairs of
// 16 KiB names and values plus framing.
// These coordinates live only in memory and disposable page images.
const ARENA_SLAB_BITS: u32 = 28;
const ARENA_OFFSET_BITS: u32 = 18;
// Use the spare wide-layout bits for callers of the allocator API. Product
// requests are smaller. A key that cannot drain would pin all later changes.
const ARENA_LEN_BITS: u32 = 31;
const SHORT_LEN_BITS: u32 = 16;
const _: () = assert!(ARENA_SLAB_BITS + ARENA_OFFSET_BITS + SHORT_LEN_BITS == 62);
const _: () = assert!(ARENA_SLAB_BITS + ARENA_LEN_BITS <= 62);
const ARENA_MAX_SLAB: u32 = (1 << ARENA_SLAB_BITS) - 1;
const ARENA_MAX_OFFSET: u32 = (1 << ARENA_OFFSET_BITS) - 1;
const ARENA_MAX_LEN: u32 = (1 << ARENA_LEN_BITS) - 1;
const ARENA_WIDE_BIT: u64 = 1u64 << 62;
const ARENA_FLAG_BIT: u64 = 1u64 << 63;

#[inline]
fn pack_arena_meta(slab_idx: u32, offset: u32, len: u32, flag: bool) -> Option<u64> {
    if slab_idx > ARENA_MAX_SLAB || offset > ARENA_MAX_OFFSET || len > ARENA_MAX_LEN {
        return None;
    }
    let mut meta = u64::from(slab_idx);
    if len < 1 << SHORT_LEN_BITS {
        meta |= u64::from(offset) << ARENA_SLAB_BITS;
        meta |= u64::from(len) << (ARENA_SLAB_BITS + ARENA_OFFSET_BITS);
    } else if offset == 0 {
        meta |= ARENA_WIDE_BIT | (u64::from(len) << ARENA_SLAB_BITS);
    } else {
        return None;
    }
    if flag {
        meta |= ARENA_FLAG_BIT;
    }
    Some(meta)
}

#[inline]
const fn unpack_slab_idx(meta: u64) -> u32 {
    (meta & ARENA_MAX_SLAB as u64) as u32
}

#[inline]
const fn unpack_offset(meta: u64) -> u32 {
    if meta & ARENA_WIDE_BIT != 0 {
        0
    } else {
        ((meta >> ARENA_SLAB_BITS) & ARENA_MAX_OFFSET as u64) as u32
    }
}

#[inline]
const fn unpack_len(meta: u64) -> u32 {
    if meta & ARENA_WIDE_BIT != 0 {
        (meta >> ARENA_SLAB_BITS) as u32 & ARENA_MAX_LEN
    } else {
        (meta >> (ARENA_SLAB_BITS + ARENA_OFFSET_BITS)) as u16 as u32
    }
}

/// Dictionary-compressed slab arena storing canonical series label sets with zero per-string
/// heap allocations.
///
/// Record layout in each 64 KiB slab (larger records get their own slab):
/// - `label_count: uvarint`
/// - `label_count` pairs of `(name_token, value_token)`:
///   - `token & 1 == 0` => interned ID `token >> 1` into `name_str` / `value_str`
///   - `token & 1 == 1` => inline UTF-8 length `token >> 1`, followed by raw UTF-8 bytes
#[derive(Clone, Debug)]
struct CompactLabelArena {
    name_str: String,
    name_offsets: Vec<u32>,
    name_map: hashbrown::HashTable<u32>,
    value_str: String,
    value_offsets: Vec<u32>,
    value_map: hashbrown::HashTable<u32>,
    recent_values: Option<Box<[u32; 512]>>,
    slabs: LabelSlabs,
    scratch: Vec<u8>,
}

impl Default for CompactLabelArena {
    fn default() -> Self {
        Self {
            name_str: String::new(),
            name_offsets: vec![0],
            name_map: hashbrown::HashTable::new(),
            value_str: String::new(),
            value_offsets: vec![0],
            value_map: hashbrown::HashTable::new(),
            recent_values: None,
            slabs: LabelSlabs::default(),
            scratch: Vec::new(),
        }
    }
}

impl CompactLabelArena {
    const SLAB_BYTES: usize = 64 << 10;
    const MAX_INTERNED_NAMES: usize = 4_096;
    const MAX_INTERNED_VALUES: usize = 4_096;
    const MAX_DICTIONARY_BYTES: usize = 64 << 10;
    const EAGER_VALUES: usize = 32;
    const MAX_INTERNED_VALUE_LEN: usize = 128;

    #[inline]
    fn dict_str<'a>(buf: &'a str, offsets: &[u32], id: usize) -> Option<&'a str> {
        let start = *offsets.get(id)? as usize;
        let end = *offsets.get(id + 1)? as usize;
        buf.get(start..end)
    }

    fn intern_name(&mut self, s: &str) -> Option<u32> {
        let h = hash_str(s);
        let ns = &self.name_str;
        let no = &self.name_offsets;
        if let Some(&id) = self
            .name_map
            .find(h, |&id| Self::dict_str(ns, no, id as usize) == Some(s))
        {
            return Some(id);
        }
        let count = self.name_offsets.len().saturating_sub(1);
        if count >= Self::MAX_INTERNED_NAMES {
            return None;
        }
        let next_end = self.name_str.len().checked_add(s.len())?;
        if next_end > Self::MAX_DICTIONARY_BYTES {
            return None;
        }
        let next_end_u32 = u32::try_from(next_end).ok()?;
        let id = u32::try_from(count).ok()?;
        self.name_str.push_str(s);
        self.name_offsets.push(next_end_u32);
        let ns = &self.name_str;
        let no = &self.name_offsets;
        self.name_map.insert_unique(h, id, |&other| {
            Self::dict_str(ns, no, other as usize)
                .map(hash_str)
                .unwrap_or(0)
        });
        Some(id)
    }

    fn intern_value(&mut self, s: &str) -> Option<u32> {
        if s.len() > Self::MAX_INTERNED_VALUE_LEN {
            return None;
        }
        let h = hash_str(s);
        let vs = &self.value_str;
        let vo = &self.value_offsets;
        if let Some(&id) = self
            .value_map
            .find(h, |&id| Self::dict_str(vs, vo, id as usize) == Some(s))
        {
            return Some(id);
        }
        let count = self.value_offsets.len().saturating_sub(1);
        if count >= Self::MAX_INTERNED_VALUES {
            return None;
        }
        let next_end = self.value_str.len().checked_add(s.len())?;
        if next_end > Self::MAX_DICTIONARY_BYTES {
            return None;
        }
        // A stream of unique IDs should remain inline in the pageable slabs.
        // The sketch only controls admission. Even a collision inserts the
        // original bytes and never supplies a dictionary ID for a lookup.
        if count >= Self::EAGER_VALUES {
            let recent = self.recent_values.get_or_insert_with(|| Box::new([0; 512]));
            let slot = h as usize % recent.len();
            let tag = (h >> 32) as u32 | 1;
            if std::mem::replace(&mut recent[slot], tag) != tag {
                return None;
            }
        }
        let next_end_u32 = u32::try_from(next_end).ok()?;
        let id = u32::try_from(count).ok()?;
        self.value_str.push_str(s);
        self.value_offsets.push(next_end_u32);
        let vs = &self.value_str;
        let vo = &self.value_offsets;
        self.value_map.insert_unique(h, id, |&other| {
            Self::dict_str(vs, vo, other as usize)
                .map(hash_str)
                .unwrap_or(0)
        });
        Some(id)
    }

    fn push_scratch_into_slab(&mut self) -> Option<(u32, u32, u32)> {
        let len = self.scratch.len();
        if len > ARENA_MAX_LEN as usize {
            self.scratch = Vec::new();
            return None;
        }
        let last_idx = self.slabs.len().saturating_sub(1);
        if let Some(last) = self.slabs.writable() {
            let offset = last.len();
            if offset.saturating_add(len) <= Self::SLAB_BYTES
                && offset <= ARENA_MAX_OFFSET as usize
                && last_idx <= ARENA_MAX_SLAB as usize
            {
                last.extend_from_slice(&self.scratch);
                self.scratch.clear();
                if self.scratch.capacity() > 4096 {
                    self.scratch = Vec::new();
                }
                return Some((last_idx as u32, offset as u32, len as u32));
            }
        }
        let slab_idx = self.slabs.len();
        if slab_idx > ARENA_MAX_SLAB as usize {
            self.scratch = Vec::new();
            return None;
        }
        let mut slab = Vec::with_capacity(len.max(Self::SLAB_BYTES));
        slab.extend_from_slice(&self.scratch);
        self.slabs.push_slab(slab);
        self.scratch.clear();
        if self.scratch.capacity() > 4096 {
            self.scratch = Vec::new();
        }
        Some((slab_idx as u32, 0, len as u32))
    }

    fn push_labels(&mut self, labels: &[CanonicalLabel]) -> Option<(u32, u32, u32)> {
        self.push_pairs(
            labels.len(),
            labels
                .iter()
                .map(|label| (label.name.as_str(), label.value.as_str())),
        )
    }

    fn push_pairs<'a>(
        &mut self,
        count: usize,
        labels: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Option<(u32, u32, u32)> {
        self.scratch.clear();
        put_uvarint(&mut self.scratch, count as u64);
        for (name, value) in labels {
            let name_id = self.intern_name(name);
            let value_id = self.intern_value(value);
            match name_id {
                Some(id) => put_uvarint(&mut self.scratch, u64::from(id) << 1),
                None => {
                    put_uvarint(&mut self.scratch, ((name.len() as u64) << 1) | 1);
                    self.scratch.extend_from_slice(name.as_bytes());
                }
            }
            match value_id {
                Some(id) => put_uvarint(&mut self.scratch, u64::from(id) << 1),
                None => {
                    put_uvarint(&mut self.scratch, ((value.len() as u64) << 1) | 1);
                    self.scratch.extend_from_slice(value.as_bytes());
                }
            }
        }
        self.push_scratch_into_slab()
    }

    #[inline]
    fn record(&self, slab_idx: u32, offset: u32, len: u32) -> &[u8] {
        let start = offset as usize;
        let end = start + len as usize;
        self.slabs
            .get(slab_idx as usize)
            .and_then(|slab| slab.get(start..end))
            .unwrap_or(&[])
    }

    #[inline]
    fn next_bytes<'a>(
        dict_str: &'a str,
        dict_offsets: &[u32],
        rec: &'a [u8],
        pos: &mut usize,
    ) -> Option<&'a [u8]> {
        let tag = fast_uvarint(rec, pos)?;
        if (tag & 1) == 0 {
            let id = tag >> 1;
            let start = *dict_offsets.get(id)? as usize;
            let end = *dict_offsets.get(id + 1)? as usize;
            dict_str.as_bytes().get(start..end)
        } else {
            let len = tag >> 1;
            let end = pos.checked_add(len)?;
            let slice = rec.get(*pos..end)?;
            *pos = end;
            Some(slice)
        }
    }

    #[inline]
    fn next_str<'a>(
        dict_str: &'a str,
        dict_offsets: &[u32],
        rec: &'a [u8],
        pos: &mut usize,
    ) -> Option<&'a str> {
        let tag = fast_uvarint(rec, pos)?;
        if (tag & 1) == 0 {
            Self::dict_str(dict_str, dict_offsets, tag >> 1)
        } else {
            let len = tag >> 1;
            let end = pos.checked_add(len)?;
            let slice = rec.get(*pos..end)?;
            *pos = end;
            std::str::from_utf8(slice).ok()
        }
    }

    #[inline]
    fn eq_labels(&self, slab_idx: u32, offset: u32, len: u32, labels: &[CanonicalLabel]) -> bool {
        let rec = self.record(slab_idx, offset, len);
        let mut pos = 0usize;
        let Some(count) = fast_uvarint(rec, &mut pos) else {
            return false;
        };
        if count != labels.len() {
            return false;
        }
        for lbl in labels {
            let Some(nb) = Self::next_bytes(&self.name_str, &self.name_offsets, rec, &mut pos)
            else {
                return false;
            };
            if nb != lbl.name.as_bytes() {
                return false;
            }
            let Some(vb) = Self::next_bytes(&self.value_str, &self.value_offsets, rec, &mut pos)
            else {
                return false;
            };
            if vb != lbl.value.as_bytes() {
                return false;
            }
        }
        pos == rec.len()
    }

    #[inline]
    fn visit_labels<'a>(
        &'a self,
        slab_idx: u32,
        offset: u32,
        len: u32,
        mut f: impl FnMut(&'a str, &'a str) -> bool,
    ) {
        let rec = self.record(slab_idx, offset, len);
        let mut pos = 0usize;
        let Some(count) = fast_uvarint(rec, &mut pos) else {
            return;
        };
        for _ in 0..count {
            let Some(name) = Self::next_str(&self.name_str, &self.name_offsets, rec, &mut pos)
            else {
                return;
            };
            let Some(value) = Self::next_str(&self.value_str, &self.value_offsets, rec, &mut pos)
            else {
                return;
            };
            if !f(name, value) {
                return;
            }
        }
    }

    #[inline]
    fn label_value<'a>(
        &'a self,
        slab_idx: u32,
        offset: u32,
        len: u32,
        target: &str,
    ) -> Option<&'a str> {
        let rec = self.record(slab_idx, offset, len);
        let mut pos = 0usize;
        let count = fast_uvarint(rec, &mut pos)?;
        for _ in 0..count {
            let name = Self::next_str(&self.name_str, &self.name_offsets, rec, &mut pos)?;
            let value = Self::next_str(&self.value_str, &self.value_offsets, rec, &mut pos)?;
            match name.cmp(target) {
                std::cmp::Ordering::Equal => return Some(value),
                std::cmp::Ordering::Greater => return None,
                std::cmp::Ordering::Less => {}
            }
        }
        None
    }

    fn decode_labels(&self, slab_idx: u32, offset: u32, len: u32) -> Vec<CanonicalLabel> {
        let rec = self.record(slab_idx, offset, len);
        let mut pos = 0usize;
        let Some(count) = fast_uvarint(rec, &mut pos) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let Some(name) = Self::next_str(&self.name_str, &self.name_offsets, rec, &mut pos)
            else {
                break;
            };
            let Some(value) = Self::next_str(&self.value_str, &self.value_offsets, rec, &mut pos)
            else {
                break;
            };
            out.push(CanonicalLabel {
                name: name.to_owned(),
                value: value.to_owned(),
            });
        }
        out
    }

    fn heap_bytes_estimate(&self) -> usize {
        self.name_str.capacity()
            + self.name_offsets.capacity() * std::mem::size_of::<u32>()
            + self.value_str.capacity()
            + self.value_offsets.capacity() * std::mem::size_of::<u32>()
            + self
                .recent_values
                .as_deref()
                .map_or(0, std::mem::size_of_val)
            + self.slabs.heap_bytes()
            + self.scratch.capacity()
    }
}

/// Compact 32-byte per-series descriptor stored densely per slot.
///
/// Zero means a hole. A present slot has a nonempty encoded key. The
/// high bit marks durability independently for each ID, even when a
/// newer alias already owns the reverse label lookup.
#[derive(Clone, Copy, Debug, Default)]
struct CompactSeriesSlot {
    origin_epoch: u64,
    origin_seq: u64,
    arena_meta: u64,
    scope_id: ScopeId,
    origin_ordinal: u32,
}

const _: () = assert!(std::mem::size_of::<CompactSeriesSlot>() == 32);

impl CompactSeriesSlot {
    const EMPTY: Self = Self {
        origin_epoch: 0,
        origin_seq: 0,
        arena_meta: 0,
        scope_id: ScopeId(0),
        origin_ordinal: 0,
    };

    #[inline]
    fn new(
        scope_id: ScopeId,
        first_origin: OriginSeq,
        slab_idx: u32,
        offset: u32,
        len: u32,
    ) -> Option<Self> {
        let arena_meta = pack_arena_meta(slab_idx, offset, len, true)?;
        Some(Self {
            origin_epoch: first_origin.epoch,
            origin_seq: first_origin.tablet_seq,
            arena_meta,
            scope_id,
            origin_ordinal: first_origin.ordinal,
        })
    }

    #[inline]
    const fn is_present(self) -> bool {
        self.arena_meta != 0
    }

    #[inline]
    const fn durable(self) -> bool {
        (self.arena_meta & ARENA_FLAG_BIT) != 0
    }

    #[inline]
    fn with_durability(mut self, durable: bool) -> Self {
        debug_assert!(self.len() > 0);
        self.arena_meta = (self.arena_meta & !ARENA_FLAG_BIT) | (u64::from(durable) << 63);
        self
    }

    #[inline]
    const fn slab_idx(self) -> u32 {
        unpack_slab_idx(self.arena_meta)
    }

    #[inline]
    const fn offset(self) -> u32 {
        unpack_offset(self.arena_meta)
    }

    #[inline]
    const fn len(self) -> u32 {
        unpack_len(self.arena_meta)
    }

    #[inline]
    const fn first_origin(self) -> OriginSeq {
        OriginSeq {
            epoch: self.origin_epoch,
            tablet_seq: self.origin_seq,
            ordinal: self.origin_ordinal,
        }
    }

    #[inline]
    fn set_first_origin(&mut self, origin: OriginSeq) {
        self.origin_epoch = origin.epoch;
        self.origin_seq = origin.tablet_seq;
        self.origin_ordinal = origin.ordinal;
    }
}

/// Compact 48-byte entry in `FlatAllocatorStore::identity_table`.
///
/// `arena_meta` shares the exact same bit layout as `CompactSeriesSlot`, with bit 63 = `durable`.
#[derive(Clone, Copy, Debug)]
struct FlatIdentityEntry {
    fingerprint: u64,
    series_id: SeriesId,
    origin_epoch: u64,
    origin_seq: u64,
    arena_meta: u64,
    scope_id: ScopeId,
    origin_ordinal: u32,
}

const _: () = assert!(std::mem::size_of::<FlatIdentityEntry>() == 48);

impl FlatIdentityEntry {
    #[inline]
    fn pack_meta(slab_idx: u32, offset: u32, len: u32, durable: bool) -> Option<u64> {
        pack_arena_meta(slab_idx, offset, len, durable)
    }

    #[inline]
    const fn slab_idx(self) -> u32 {
        unpack_slab_idx(self.arena_meta)
    }

    #[inline]
    const fn offset(self) -> u32 {
        unpack_offset(self.arena_meta)
    }

    #[inline]
    const fn len(self) -> u32 {
        unpack_len(self.arena_meta)
    }

    #[inline]
    const fn durable(self) -> bool {
        (self.arena_meta & ARENA_FLAG_BIT) != 0
    }

    #[inline]
    fn set_durable(&mut self, durable: bool) {
        if durable {
            self.arena_meta |= ARENA_FLAG_BIT;
        } else {
            self.arena_meta &= !ARENA_FLAG_BIT;
        }
    }

    #[inline]
    const fn first_origin(self) -> OriginSeq {
        OriginSeq {
            epoch: self.origin_epoch,
            tablet_seq: self.origin_seq,
            ordinal: self.origin_ordinal,
        }
    }

    #[inline]
    fn set_first_origin(&mut self, origin: OriginSeq) {
        self.origin_epoch = origin.epoch;
        self.origin_seq = origin.tablet_seq;
        self.origin_ordinal = origin.ordinal;
    }
}

#[derive(Clone, Copy, Debug)]
struct IdentityHit {
    series_id: SeriesId,
    first_origin: OriginSeq,
    durable: bool,
}

// A few out-of-order definitions can still use the dense path. Bound holes
// across all slots, including the frozen prefixes, even for repeated strides.
const MAX_DENSE_HOLES: usize = (32 << 10) / std::mem::size_of::<CompactSeriesSlot>();

/// L1-resident per-slot fast metadata for O(1) verified-series checks without chasing
/// heap `Column` pointers or faulting paged sections.
///
/// Invariant: every `1 <= local <= dense_len` is present in `by_slot[slot_idx]` and
/// belongs to `ScopeId(uniform_scope)`. When `dense_len == 0` (empty, initial gap, or
/// mixed scopes overwritten in the prefix), lookups fall back to exact `Column` inspection.
#[derive(Clone, Copy, Debug, Default)]
struct SlotQuickMeta {
    dense_len: u32,
    uniform_scope: u32,
}

/// Dense per-slot `SeriesId -> CompactSeriesSlot` table with sparse `BTreeMap` overflow.
#[derive(Clone, Debug)]
struct DenseSlotTable {
    slot_start: u16,
    by_slot: Vec<Column>,
    quick: Vec<SlotQuickMeta>,
    overflow: pages::SparseRows,
    dense_holes: usize,
    /// Bound extra copying by exact reservations for gaps to one slot per row.
    gap_copies: usize,
    len: usize,
}

impl DenseSlotTable {
    fn new(slot_range: SlotRange) -> Self {
        let slots = usize::from(slot_range.len());
        Self {
            slot_start: slot_range.start,
            by_slot: vec![Column::default(); slots],
            quick: vec![SlotQuickMeta::default(); slots],
            overflow: pages::SparseRows::default(),
            dense_holes: 0,
            gap_copies: 0,
            len: 0,
        }
    }

    #[inline]
    fn get(&self, series_id: SeriesId) -> Option<CompactSeriesSlot> {
        self.lookup(series_id, Column::get)
    }

    #[inline]
    fn lookup(
        &self,
        series_id: SeriesId,
        read: impl FnOnce(&Column, usize) -> Option<CompactSeriesSlot>,
    ) -> Option<CompactSeriesSlot> {
        let slot_idx = usize::from(series_id.slot().0.wrapping_sub(self.slot_start));
        let local_idx = series_id
            .local()
            .checked_sub(1)
            .and_then(|v| usize::try_from(v).ok());
        if let (Some(slot_vec), Some(local_idx)) = (self.by_slot.get(slot_idx), local_idx) {
            if let Some(entry) = read(slot_vec, local_idx) {
                if entry.is_present() {
                    return Some(entry);
                }
            }
        }
        if self.overflow.is_empty() {
            None
        } else {
            self.overflow.get(&series_id)
        }
    }

    #[inline]
    fn get_mut(&mut self, series_id: SeriesId) -> Option<&mut CompactSeriesSlot> {
        let slot_idx = usize::from(series_id.slot().0.wrapping_sub(self.slot_start));
        let local_idx = series_id
            .local()
            .checked_sub(1)
            .and_then(|v| usize::try_from(v).ok());
        if let (Some(slot_vec), Some(local_idx)) = (self.by_slot.get_mut(slot_idx), local_idx) {
            if slot_vec
                .get(local_idx)
                .is_some_and(CompactSeriesSlot::is_present)
            {
                return Some(slot_vec.existing_mut(local_idx));
            }
        }
        if self.overflow.is_empty() {
            None
        } else {
            self.overflow.get_mut(&series_id)
        }
    }

    fn insert(&mut self, series_id: SeriesId, entry: CompactSeriesSlot) {
        let slot_idx = usize::from(series_id.slot().0.wrapping_sub(self.slot_start));
        let local = series_id.local();
        if let Some(existing) = self.get_mut(series_id) {
            *existing = entry;
            if let Some(q) = self.quick.get_mut(slot_idx) {
                if local <= u64::from(q.dense_len)
                    && (!entry.is_present() || entry.scope_id.0 != q.uniform_scope)
                {
                    q.dense_len = 0;
                }
            }
            return;
        }
        let local_idx = local.checked_sub(1).and_then(|v| usize::try_from(v).ok());
        if let (Some(slot_vec), Some(local_idx)) = (self.by_slot.get_mut(slot_idx), local_idx) {
            let end = slot_vec.len();
            if local_idx < end {
                // get_mut already handled replacements, including sparse rows
                // underneath holes in a subsequently extended dense column.
                *slot_vec.existing_mut(local_idx) = entry;
                if let Some(q) = self.quick.get_mut(slot_idx) {
                    if local <= u64::from(q.dense_len)
                        && (!entry.is_present() || entry.scope_id.0 != q.uniform_scope)
                    {
                        q.dense_len = 0;
                    }
                }
                self.dense_holes -= 1;
                self.len += 1;
                return;
            }
            let gap = local_idx - end;
            // Allow eight initial holes, then one more per four real rows.
            if gap == 0
                || (self.dense_holes.saturating_add(gap) <= MAX_DENSE_HOLES.min(8 + self.len / 4)
                    && slot_vec.pad_gap(gap, &mut self.gap_copies, self.len))
            {
                slot_vec.push(entry);
                if gap == 0 && entry.is_present() {
                    if let Some(q) = self.quick.get_mut(slot_idx) {
                        if end == 0 {
                            q.dense_len = 1;
                            q.uniform_scope = entry.scope_id.0;
                        } else if q.dense_len > 0
                            && local_idx == q.dense_len as usize
                            && q.uniform_scope == entry.scope_id.0
                            && q.dense_len < u32::MAX
                        {
                            q.dense_len += 1;
                        }
                    }
                }
                self.dense_holes += gap;
                self.len += 1;
                return;
            }
        }
        if self.overflow.insert(series_id, entry).is_none() {
            self.len += 1;
        }
    }
}

#[cfg(test)]
thread_local! {
    static SLOT_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static LABEL_PACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Compact series storage backing [`ReplicaSeriesDirectory`] and [`SeriesDefinitionsSnapshot`].
#[derive(Clone, Debug)]
struct CompactSeriesStore {
    slots: DenseSlotTable,
    arena: CompactLabelArena,
}

impl CompactSeriesStore {
    fn new(slot_range: SlotRange) -> Self {
        Self {
            slots: DenseSlotTable::new(slot_range),
            arena: CompactLabelArena::default(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.slots.len
    }

    #[inline]
    fn get_slot(&self, series_id: SeriesId) -> Option<CompactSeriesSlot> {
        #[cfg(test)]
        SLOT_CHECKS.with(|calls| calls.set(calls.get() + 1));
        self.slots.get(series_id)
    }

    #[inline]
    fn matches_identity(
        &self,
        delta: &DeltaDefinitionsMap,
        id: SeriesId,
        scope: ScopeId,
        labels: &[CanonicalLabel],
    ) -> bool {
        if let Some(existing) = delta.get(&id) {
            return existing.scope_id == scope && existing.matches(labels);
        }
        self.get_slot(id).is_some_and(|slot| {
            slot.scope_id == scope
                && self
                    .arena
                    .eq_labels(slot.slab_idx(), slot.offset(), slot.len(), labels)
        })
    }

    fn decode_def(&self, series_id: SeriesId, slot: CompactSeriesSlot) -> SeriesDef {
        SeriesDef {
            scope_id: slot.scope_id,
            series_id,
            canonical_labels: self
                .arena
                .decode_labels(slot.slab_idx(), slot.offset(), slot.len()),
            first_origin: slot.first_origin(),
        }
    }

    fn get(&self, series_id: SeriesId) -> Option<SeriesDef> {
        let slot = self.slots.get(series_id)?;
        Some(self.decode_def(series_id, slot))
    }

    fn upsert_def(&mut self, def: &SeriesDef) -> bool {
        self.upsert(def.series_id, def.scope_id, def.first_origin, |arena| {
            arena.push_labels(&def.canonical_labels)
        })
    }

    fn upsert_pending(&mut self, id: SeriesId, def: &PendingDefinition) -> bool {
        self.upsert(id, def.scope_id, def.first_origin, |arena| {
            arena.push_pairs(usize::from(def.label_count), def.pairs())
        })
    }

    fn upsert(
        &mut self,
        id: SeriesId,
        scope: ScopeId,
        origin: OriginSeq,
        push: impl FnOnce(&mut CompactLabelArena) -> Option<(u32, u32, u32)>,
    ) -> bool {
        if let Some(existing) = self.slots.get_mut(id) {
            if origin < existing.first_origin() {
                existing.set_first_origin(origin);
            }
            return true;
        }
        let Some((slab_idx, offset, len)) = push(&mut self.arena) else {
            return false;
        };
        let Some(slot) = CompactSeriesSlot::new(scope, origin, slab_idx, offset, len) else {
            return false;
        };
        self.slots.insert(id, slot);
        true
    }
}

struct DenseSlotsIter<'a> {
    slot_start: u16,
    by_slot: &'a [Column],
    slot_idx: usize,
    local_idx: usize,
}

impl<'a> DenseSlotsIter<'a> {
    fn new(table: &'a DenseSlotTable) -> Self {
        Self {
            slot_start: table.slot_start,
            by_slot: &table.by_slot,
            slot_idx: 0,
            local_idx: 0,
        }
    }
}

impl Iterator for DenseSlotsIter<'_> {
    type Item = (SeriesId, CompactSeriesSlot);

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(slot_vec) = self.by_slot.get(self.slot_idx) {
            while let Some(entry) = slot_vec.get(self.local_idx) {
                let local = (self.local_idx as u64) + 1;
                self.local_idx += 1;
                if entry.is_present() {
                    let slot_raw = self.slot_start + self.slot_idx as u16;
                    let id = SeriesId((u64::from(slot_raw) << SeriesId::LOCAL_BITS) | local);
                    return Some((id, entry));
                }
            }
            self.slot_idx += 1;
            self.local_idx = 0;
        }
        None
    }
}

/// Strictly ascending `SeriesId` iterator merging dense slots, overflow map, and staged delta.
struct SortedCompactDefsIter<'a> {
    arena: &'a CompactLabelArena,
    dense: std::iter::Peekable<DenseSlotsIter<'a>>,
    overflow: std::iter::Peekable<pages::SparseIter<'a>>,
    delta: std::iter::Peekable<std::collections::btree_map::Iter<'a, SeriesId, PendingDefinition>>,
}

impl<'a> SortedCompactDefsIter<'a> {
    fn new(
        table: &'a DenseSlotTable,
        arena: &'a CompactLabelArena,
        delta: &'a BTreeMap<SeriesId, PendingDefinition>,
    ) -> Self {
        Self {
            arena,
            dense: DenseSlotsIter::new(table).peekable(),
            overflow: table.overflow.iter().peekable(),
            delta: delta.iter().peekable(),
        }
    }
}

impl Iterator for SortedCompactDefsIter<'_> {
    type Item = SeriesDef;

    fn next(&mut self) -> Option<Self::Item> {
        let d_id = self.dense.peek().map(|&(id, _)| id);
        let o_id = self.overflow.peek().map(|(id, _)| *id);
        let dl_id = self.delta.peek().map(|(&id, _)| id);
        let min_id = [d_id, o_id, dl_id].into_iter().flatten().min()?;
        if dl_id == Some(min_id) {
            let (_, def) = self.delta.next()?;
            if d_id == Some(min_id) {
                self.dense.next();
            }
            if o_id == Some(min_id) {
                self.overflow.next();
            }
            return Some(def.decode(min_id));
        }
        if d_id == Some(min_id) {
            let (id, slot) = self.dense.next()?;
            return Some(SeriesDef {
                scope_id: slot.scope_id,
                series_id: id,
                canonical_labels: self.arena.decode_labels(
                    slot.slab_idx(),
                    slot.offset(),
                    slot.len(),
                ),
                first_origin: slot.first_origin(),
            });
        }
        let (id, slot) = self.overflow.next()?;
        Some(SeriesDef {
            scope_id: slot.scope_id,
            series_id: id,
            canonical_labels: self
                .arena
                .decode_labels(slot.slab_idx(), slot.offset(), slot.len()),
            first_origin: slot.first_origin(),
        })
    }
}

/// An allocator key can borrow either its ends or its interior from one
/// nearby literal. References stay inside the same slab and never form chains.
#[derive(Clone, Debug, Default)]
struct PackedArena {
    slabs: LabelSlabs,
    // Only the writable suffix needs an anchor. Sealed slabs are self-contained.
    anchor: std::ops::Range<usize>,
}

impl PackedArena {
    fn check_key_size(len: usize) -> Result<()> {
        if len > ARENA_MAX_LEN as usize {
            return Err(ContractError::InvalidArgument(
                "packed allocator label key exceeds the arena length limit",
            ));
        }
        Ok(())
    }

    const SLAB_BYTES: usize = 64 << 10;
    // Private to allocator coordinates. The stored length is always the logical
    // packed length, so mismatched lengths can be rejected before a page fault.
    const SHARED: u32 = 1 << (ARENA_OFFSET_BITS - 1);
    const WINDOW: usize = 4096;
    const HEADER: usize = 8;
    const COLD_READ: usize = 512;
    // A literal lending its ends always has nonzero length. Zero in that
    // field means the distance points straight at the borrowed middle and
    // the two literal ends follow the header, adjacent to each other.
    const BORROW_MIDDLE: usize = 0;

    #[inline]
    fn shared_fields(header: &[u8]) -> [usize; 4] {
        [0usize, 2, 4, 6].map(|i| u16::from_le_bytes([header[i], header[i + 1]]) as usize)
    }

    #[inline]
    fn append_header(slab: &mut Vec<u8>, fields: [usize; 4]) {
        // All four quantities fit inside WINDOW. Prefix and suffix are byte
        // ranges, so even a split within a UTF-8 code point is lossless.
        for value in fields {
            slab.extend_from_slice(&(value as u16).to_le_bytes());
        }
    }

    fn common_suffix(mut a: &[u8], mut b: &[u8]) -> usize {
        let end = a.len();
        // The interior can span hundreds of identical bytes. Compare whole
        // chunks before looking for the exact byte boundary.
        while let (Some((left, x)), Some((right, y))) =
            (a.split_last_chunk::<32>(), b.split_last_chunk::<32>())
        {
            if x != y {
                break;
            }
            a = left;
            b = right;
        }
        end - a.len()
            + a.iter()
                .rev()
                .zip(b.iter().rev())
                .take_while(|(x, y)| x == y)
                .count()
    }

    // When both the metric and a late label vary, align the boundaries
    // just before the last differing fields. Try only one match, and only
    // where it can beat both the literal and the existing two-end encoding.
    fn shared_middle(
        base: &[u8],
        packed: &[u8],
        prefix: usize,
        suffix: usize,
    ) -> Option<(usize, std::ops::Range<usize>)> {
        // Keep the header and both inline ends in one cold probe, with
        // one more for the contiguous borrowed bytes. Long keys keep the
        // original streaming path.
        if Self::HEADER + packed.len() > Self::COLD_READ {
            return None;
        }
        let minimum = (prefix + suffix).max(Self::HEADER);
        let boundary = |key: &[u8]| {
            let fields = key.get(minimum..key.len() - suffix)?;
            Some(minimum + fields.iter().rposition(|&b| b == 0xff)? + 1)
        };
        let base_end = boundary(base)?;
        let end = boundary(packed)?;
        let shared = Self::common_suffix(&base[..base_end], &packed[..end]);
        (shared > minimum).then_some((base_end - shared, end - shared..end))
    }

    fn append_shared(slab: &mut Vec<u8>, anchor: std::ops::Range<usize>, packed: &[u8]) -> bool {
        let distance = slab.len() - anchor.start;
        if packed.len() <= Self::HEADER || distance + packed.len() > Self::WINDOW {
            return false;
        }
        let base = &slab[anchor];
        let prefix = base.iter().zip(packed).take_while(|(a, b)| a == b).count();
        let suffix = Self::common_suffix(&base[prefix..], &packed[prefix..]);
        if let Some((from, middle)) = Self::shared_middle(base, packed, prefix, suffix) {
            let head = middle.start;
            let tail = packed.len() - middle.end;
            Self::append_header(slab, [distance - from, Self::BORROW_MIDDLE, head, tail]);
            slab.extend_from_slice(&packed[..head]);
            slab.extend_from_slice(&packed[middle.end..]);
        } else if prefix + suffix > Self::HEADER {
            let fields = [distance, base.len(), prefix, suffix];
            Self::append_header(slab, fields);
            slab.extend_from_slice(&packed[prefix..packed.len() - suffix]);
        } else {
            return false;
        }
        true
    }

    fn push(&mut self, packed: &[u8]) -> Option<(u32, u32, u32)> {
        let len = packed.len();
        if len > ARENA_MAX_LEN as usize {
            return None;
        }
        let last_idx = self.slabs.len().saturating_sub(1);
        if let Some(last) = self.slabs.writable() {
            let offset = last.len();
            if offset.saturating_add(len) <= Self::SLAB_BYTES
                && offset <= ARENA_MAX_OFFSET as usize
                && last_idx <= ARENA_MAX_SLAB as usize
            {
                if Self::append_shared(last, self.anchor.clone(), packed) {
                    return Some((last_idx as u32, offset as u32 | Self::SHARED, len as u32));
                }
                self.anchor = offset..offset + len;
                last.extend_from_slice(packed);
                return Some((last_idx as u32, offset as u32, len as u32));
            }
        }
        let slab_idx = self.slabs.len();
        if slab_idx > ARENA_MAX_SLAB as usize {
            return None;
        }
        let mut slab = Vec::with_capacity(len.max(Self::SLAB_BYTES));
        slab.extend_from_slice(packed);
        self.slabs.push_slab(slab);
        self.anchor = 0..len;
        Some((slab_idx as u32, 0, len as u32))
    }

    #[inline]
    fn parts_in_slab(slab: &[u8], offset: u32, len: u32) -> [&[u8]; 3] {
        let start = (offset & !Self::SHARED) as usize;
        if offset & Self::SHARED == 0 {
            return [&[], &slab[start..start + len as usize], &[]];
        }
        let [distance, anchor_len, prefix, suffix] = Self::shared_fields(&slab[start..]);
        let anchor = start - distance;
        let inline = start + Self::HEADER;
        let (base, end, middle) = if anchor_len == Self::BORROW_MIDDLE {
            (inline, inline + prefix + suffix, anchor)
        } else {
            (anchor, anchor + anchor_len, inline)
        };
        [
            &slab[base..base + prefix],
            &slab[middle..middle + (len as usize - prefix - suffix)],
            &slab[end - suffix..end],
        ]
    }

    #[inline]
    fn parts(&self, slab_idx: u32, offset: u32, len: u32) -> [&[u8]; 3] {
        Self::parts_in_slab(&self.slabs[slab_idx as usize], offset, len)
    }

    #[inline]
    fn matches(&self, slab_idx: u32, offset: u32, len: u32, packed: &[u8]) -> bool {
        self.matches_with_budget(slab_idx, offset, len, packed, 0)
    }

    #[inline]
    fn matches_with_budget(
        &self,
        slab_idx: u32,
        offset: u32,
        len: u32,
        packed: &[u8],
        kind_budget: u64,
    ) -> bool {
        if len as usize != packed.len() {
            return false;
        }
        if let Some(slab) = self.slabs.get_with_budget(slab_idx as usize, kind_budget) {
            let [prefix, middle, suffix] = Self::parts_in_slab(slab, offset, len);
            return packed
                .strip_prefix(prefix)
                .and_then(|rest| rest.strip_suffix(suffix))
                == Some(middle);
        }
        self.slabs
            .matches_packed_cold(slab_idx as usize, offset, packed)
    }

    #[inline]
    fn match_labels(
        &self,
        slab_idx: u32,
        offset: u32,
        len: u32,
        labels: &[CanonicalLabel],
        on_match: impl FnOnce(&[u8]),
    ) -> bool {
        // A shared row is three byte slices, possibly split inside a code point.
        // Cold slabs also use bounded positional reads so probes never pin an entire image.
        let checked = |packed: &[u8], matches: bool| {
            if matches {
                on_match(packed);
            }
            matches
        };
        if offset & Self::SHARED != 0 || !self.slabs.is_slab_hot(slab_idx as usize) {
            return with_packed_canonical_labels(labels, |packed| {
                checked(packed, self.matches(slab_idx, offset, len, packed))
            });
        }
        let packed = self.parts(slab_idx, offset, len)[1];
        checked(packed, packed_matches_labels(packed, labels))
    }

    fn decode_labels(&self, slab_idx: u32, offset: u32, len: u32) -> Vec<CanonicalLabel> {
        let parts = self.parts(slab_idx, offset, len);
        let joined;
        let packed = if offset & Self::SHARED != 0 {
            joined = parts.concat();
            joined.as_slice()
        } else {
            parts[1]
        };
        decode_packed_canonical_labels(packed).unwrap_or_default()
    }

    fn heap_bytes_estimate(&self) -> usize {
        self.slabs.heap_bytes()
    }
}

/// Strictly ascending `SeriesId` iterator for `PrimarySeriesAllocator::PartialEq`.
struct SortedPackedDefsIter<'a> {
    arena: &'a PackedArena,
    dense: std::iter::Peekable<DenseSlotsIter<'a>>,
    overflow: std::iter::Peekable<pages::SparseIter<'a>>,
    delta: std::iter::Peekable<std::collections::btree_map::Iter<'a, SeriesId, PendingDefinition>>,
}

impl<'a> SortedPackedDefsIter<'a> {
    fn new(
        table: &'a DenseSlotTable,
        arena: &'a PackedArena,
        delta: &'a BTreeMap<SeriesId, PendingDefinition>,
    ) -> Self {
        Self {
            arena,
            dense: DenseSlotsIter::new(table).peekable(),
            overflow: table.overflow.iter().peekable(),
            delta: delta.iter().peekable(),
        }
    }
}

impl Iterator for SortedPackedDefsIter<'_> {
    type Item = (SeriesDef, bool);

    fn next(&mut self) -> Option<Self::Item> {
        let d_id = self.dense.peek().map(|&(id, _)| id);
        let o_id = self.overflow.peek().map(|(id, _)| *id);
        let dl_id = self.delta.peek().map(|(&id, _)| id);
        let min_id = [d_id, o_id, dl_id].into_iter().flatten().min()?;
        if dl_id == Some(min_id) {
            let (_, def) = self.delta.next()?;
            if d_id == Some(min_id) {
                self.dense.next();
            }
            if o_id == Some(min_id) {
                self.overflow.next();
            }
            return Some((def.decode(min_id), def.durable));
        }
        let (id, slot) = if d_id == Some(min_id) {
            self.dense.next()?
        } else {
            self.overflow.next()?
        };
        Some((
            SeriesDef {
                scope_id: slot.scope_id,
                series_id: id,
                canonical_labels: self.arena.decode_labels(
                    slot.slab_idx(),
                    slot.offset(),
                    slot.len(),
                ),
                first_origin: slot.first_origin(),
            },
            slot.durable(),
        ))
    }
}

const _: () = assert!(PackedArena::SLAB_BYTES < PackedArena::SHARED as usize);
const _: () = assert!(PackedArena::SLAB_BYTES <= 1 << SHORT_LEN_BITS);
const _: () = assert!(CompactLabelArena::SLAB_BYTES <= 1 << SHORT_LEN_BITS);
const _: () = assert!(CompactLabelArena::SLAB_BYTES <= ARENA_MAX_OFFSET as usize);
const _: () = assert!(PackedArena::WINDOW <= u16::MAX as usize);

/// The identity hash table and dense `by_id` index share one [`PackedArena`].
#[derive(Clone, Debug)]
struct FlatAllocatorStore {
    identity_table: hashbrown::HashTable<FlatIdentityEntry>,
    cold: Option<BucketPages>,
    by_id: DenseSlotTable,
    arena: PackedArena,
}

impl FlatAllocatorStore {
    fn new(slot_range: SlotRange) -> Self {
        Self {
            identity_table: hashbrown::HashTable::new(),
            cold: None,
            by_id: DenseSlotTable::new(slot_range),
            arena: PackedArena::default(),
        }
    }

    #[inline]
    fn find_with_budget(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
        hot_budget: u64,
    ) -> Option<IdentityHit> {
        let arena = &self.arena;
        self.identity_table
            .find(fingerprint, |e| {
                e.fingerprint == fingerprint
                    && e.scope_id == scope_id
                    && arena.matches_with_budget(
                        e.slab_idx(),
                        e.offset(),
                        e.len(),
                        packed,
                        hot_budget,
                    )
            })
            .copied()
            .or_else(|| self.cold_identity_with_budget(fingerprint, scope_id, packed, hot_budget))
            .map(|e| IdentityHit {
                series_id: e.series_id,
                first_origin: e.first_origin(),
                durable: e.durable(),
            })
    }

    #[inline]
    fn get_def(&self, series_id: SeriesId) -> Option<SeriesDef> {
        let slot = self.by_id.get(series_id)?;
        Some(SeriesDef {
            scope_id: slot.scope_id,
            series_id,
            canonical_labels: self
                .arena
                .decode_labels(slot.slab_idx(), slot.offset(), slot.len()),
            first_origin: slot.first_origin(),
        })
    }

    /// Inserts or updates `(scope_id, packed)` in `identity_table`, reusing existing arena bytes
    /// when `series_id` or `(scope_id, packed)` is already stored. Also updates `by_id` if
    /// `update_by_id` is `true`.
    #[allow(clippy::too_many_arguments)]
    fn upsert_identity(
        &mut self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
        series_id: SeriesId,
        first_origin: OriginSeq,
        durable: bool,
        update_by_id: bool,
    ) -> bool {
        // A rare correction or a higher alias shadows a sealed row. Preserve
        // its original coordinates and first-origin rules in the writable table.
        if self.cold.is_some() && !self.hot_contains(fingerprint, scope_id, packed) {
            if let Some(previous) = self.cold_identity(fingerprint, scope_id, packed) {
                self.cold
                    .as_mut()
                    .expect("found sealed key")
                    .record_shadow();
                self.identity_table
                    .insert_unique(fingerprint, previous, |e| e.fingerprint);
            }
        }
        let arena = &self.arena;
        if let Some(existing) = self.identity_table.find_mut(fingerprint, |e| {
            e.fingerprint == fingerprint
                && e.scope_id == scope_id
                && arena.matches(e.slab_idx(), e.offset(), e.len(), packed)
        }) {
            let (slab_idx, offset, len) = (existing.slab_idx(), existing.offset(), existing.len());
            if series_id > existing.series_id {
                existing.series_id = series_id;
                existing.set_first_origin(first_origin);
                existing.set_durable(durable);
            } else if series_id == existing.series_id {
                if durable {
                    if !existing.durable() || first_origin < existing.first_origin() {
                        existing.set_first_origin(first_origin);
                    }
                    existing.set_durable(true);
                } else if !existing.durable() && first_origin < existing.first_origin() {
                    existing.set_first_origin(first_origin);
                }
            }
            if update_by_id {
                let Some(slot) =
                    CompactSeriesSlot::new(scope_id, first_origin, slab_idx, offset, len)
                else {
                    return false;
                };
                self.by_id.insert(series_id, slot.with_durability(durable));
            }
            return true;
        }
        self.insert_missing(
            fingerprint,
            scope_id,
            packed,
            IdentityHit {
                series_id,
                first_origin,
                durable,
            },
            update_by_id,
        )
    }

    /// Called only after an exact lookup against this generation found
    /// no matching scope and packed labels. Collisions remain separate.
    fn insert_missing(
        &mut self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
        value: IdentityHit,
        update_by_id: bool,
    ) -> bool {
        let IdentityHit {
            series_id,
            first_origin,
            durable,
        } = value;
        let coords = if let Some(existing_slot) = self.by_id.get(series_id) {
            if existing_slot.scope_id == scope_id
                && self.arena.matches(
                    existing_slot.slab_idx(),
                    existing_slot.offset(),
                    existing_slot.len(),
                    packed,
                )
            {
                Some((
                    existing_slot.slab_idx(),
                    existing_slot.offset(),
                    existing_slot.len(),
                ))
            } else {
                self.arena.push(packed)
            }
        } else {
            self.arena.push(packed)
        };
        let Some((slab_idx, offset, len)) = coords else {
            return false;
        };
        let Some(arena_meta) = FlatIdentityEntry::pack_meta(slab_idx, offset, len, durable) else {
            return false;
        };
        self.identity_table.insert_unique(
            fingerprint,
            FlatIdentityEntry {
                fingerprint,
                series_id,
                origin_epoch: first_origin.epoch,
                origin_seq: first_origin.tablet_seq,
                arena_meta,
                scope_id,
                origin_ordinal: first_origin.ordinal,
            },
            |e| e.fingerprint,
        );
        if update_by_id {
            let Some(slot) = CompactSeriesSlot::new(scope_id, first_origin, slab_idx, offset, len)
            else {
                return false;
            };
            self.by_id.insert(series_id, slot.with_durability(durable));
        }
        true
    }

    fn upsert_by_id_def(&mut self, id: SeriesId, def: &PendingDefinition) -> bool {
        if let Some(existing) = self.by_id.get_mut(id) {
            existing.set_first_origin(def.first_origin);
            *existing = existing.with_durability(def.durable);
            return true;
        }
        let Some((slab_idx, offset, len)) = self.arena.push(&def.packed) else {
            return false;
        };
        let Some(slot) =
            CompactSeriesSlot::new(def.scope_id, def.first_origin, slab_idx, offset, len)
        else {
            return false;
        };
        self.by_id.insert(id, slot.with_durability(def.durable));
        true
    }
}

/// Only the canonical bytes are shared. Two IDs for the same labels may
/// have different origins and only the newest one owns the lookup entry.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingDefinition {
    scope_id: ScopeId,
    label_count: u16,
    durable: bool,
    first_origin: OriginSeq,
    packed: Arc<[u8]>,
}

impl PendingDefinition {
    fn from_validated(def: &SeriesDef, packed: Arc<[u8]>, durable: bool) -> Self {
        Self {
            durable,
            scope_id: def.scope_id,
            first_origin: def.first_origin,
            label_count: u16::try_from(def.canonical_labels.len()).expect("validated label count"),
            packed,
        }
    }

    fn pack(def: &SeriesDef) -> Self {
        with_packed_canonical_labels(&def.canonical_labels, |bytes| {
            Self::from_validated(def, Arc::from(bytes), true)
        })
    }

    // Only validated canonical pairs enter the overlay. UTF-8 cannot
    // contain the 0xff separator, even inside a multi-byte codepoint.
    fn pairs(&self) -> impl Iterator<Item = (&str, &str)> {
        let mut fields = self.packed.split(|&byte| byte == 0xff);
        (0..self.label_count).map(move |_| {
            let mut next = || {
                std::str::from_utf8(fields.next().expect("packed field")).expect("validated UTF-8")
            };
            (next(), next())
        })
    }

    fn matches(&self, labels: &[CanonicalLabel]) -> bool {
        usize::from(self.label_count) == labels.len() && packed_matches_labels(&self.packed, labels)
    }

    fn decode(&self, series_id: SeriesId) -> SeriesDef {
        SeriesDef {
            scope_id: self.scope_id,
            series_id,
            canonical_labels: decode_packed_canonical_labels(&self.packed)
                .expect("pending labels are validated before insertion"),
            first_origin: self.first_origin,
        }
    }
}

#[derive(Clone, Debug)]
struct DeltaIdentityEntry {
    scope_id: ScopeId,
    series_id: SeriesId,
    first_origin: OriginSeq,
    durable: bool,
    /// Only a new reservation that has not attempted a flat insert can
    /// carry a full-key miss through an immutable overlay prefix.
    absent_from_base: bool,
    packed: Arc<[u8]>,
}

// Keep the common singleton inline. Spill only when distinct keys share a fingerprint.
type DeltaIdentityBucket = smallvec::SmallVec<[DeltaIdentityEntry; 1]>;
type DeltaIdentityMap = overlay_map::OverlayMap<u64, DeltaIdentityBucket>;
type DeltaDefinitionsMap = overlay_map::OverlayMap<SeriesId, PendingDefinition>;

/// Compact fingerprint and ID index tracking registered `(scope, canonical_labels)` identities
/// to detect M2 label aliases (`ReplicaSeriesDirectory::has_label_aliases`) without the memory
/// overhead of a full `OrdMap<u64, IdentityBucket>`.
#[derive(Clone, Debug, Default)]
struct FlatAliasIndex {
    table: hashbrown::HashTable<(u64, SeriesId)>,
    cold: Option<BucketPages>,
}

impl FlatAliasIndex {
    fn contains_matching_identity(
        &self,
        store: &CompactSeriesStore,
        delta: &DeltaDefinitionsMap,
        fingerprint: u64,
        def: &SeriesDef,
        pending: Option<&IdentityBucket>,
    ) -> bool {
        let matches = |&existing_id: &SeriesId| {
            store.matches_identity(delta, existing_id, def.scope_id, &def.canonical_labels)
        };
        pending.is_some_and(|bucket| bucket.ids().iter().any(matches))
            || self
                .table
                .find(fingerprint, |(fp, id)| *fp == fingerprint && matches(id))
                .is_some()
            || self
                .cold
                .as_ref()
                .is_some_and(|index| index.alias_matches(fingerprint, matches))
    }

    fn insert(&mut self, fingerprint: u64, series_id: SeriesId) {
        // The definition can be in an overlay while a read view pins its
        // store. Store its fingerprint independently of the base generation.
        self.table
            .insert_unique(fingerprint, (fingerprint, series_id), |row| row.0);
    }
}

/// Primary-only `SeriesId` allocator seeded from per-slot `max_local_id` on promotion (D2 rules 2 & 3).
#[derive(Clone, Debug)]
pub struct PrimarySeriesAllocator {
    tablet_id: TabletId,
    slot_range: SlotRange,
    /// Dense per-slot `max_local_id` indexed by `slot - slot_range.start`.
    max_local_by_offset: Vec<u64>,
    /// Unified flat identity + `by_id` index mutated in place when unshared (`Arc::strong_count == 1`).
    flat: Arc<FlatAllocatorStore>,
    pending: Arc<AllocatorOverlay>,
    frozen: Vec<Arc<AllocatorOverlay>>,
}

impl PartialEq for PrimarySeriesAllocator {
    fn eq(&self, other: &Self) -> bool {
        if self.tablet_id != other.tablet_id
            || self.slot_range != other.slot_range
            || self.max_local_by_offset != other.max_local_by_offset
        {
            return false;
        }
        let left = self.pending_by_id();
        let right = other.pending_by_id();
        if Arc::ptr_eq(&self.flat, &other.flat) && left == right {
            return true;
        }
        SortedPackedDefsIter::new(&self.flat.by_id, &self.flat.arena, &left).eq(
            SortedPackedDefsIter::new(&other.flat.by_id, &other.flat.arena, &right),
        )
    }
}

impl Eq for PrimarySeriesAllocator {}

impl PrimarySeriesAllocator {
    /// Initializes a primary allocator for `slot_range` from persisted per-slot `max_local_id`s.
    pub fn from_max_local_ids(
        tablet_id: TabletId,
        slot_range: SlotRange,
        seeded_max_locals: &BTreeMap<SlotId, u64>,
    ) -> Result<Self> {
        let mut max_local_by_offset = vec![0u64; usize::from(slot_range.len())];
        for (&slot, &max_local) in seeded_max_locals {
            if !slot_range.contains(slot) {
                return Err(ContractError::SlotOutOfRange {
                    slot,
                    expected: slot_range,
                });
            }
            if max_local > SeriesId::MAX_LOCAL_ID {
                return Err(ContractError::InvalidSeriesId(max_local));
            }
            let idx = usize::from(slot.0 - slot_range.start);
            max_local_by_offset[idx] = max_local;
        }
        Ok(Self {
            tablet_id,
            slot_range,
            max_local_by_offset,
            flat: Arc::new(FlatAllocatorStore::new(slot_range)),
            pending: Arc::default(),
            frozen: Vec::new(),
        })
    }

    #[inline]
    fn lookup_packed_entry(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
    ) -> Option<IdentityHit> {
        self.lookup_packed_entry_with_budget(fingerprint, scope_id, packed, 0)
    }

    #[inline]
    fn lookup_packed_entry_with_budget(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
        hot_budget: u64,
    ) -> Option<IdentityHit> {
        self.pending
            .find(fingerprint, scope_id, packed)
            .or_else(|| self.base_hit_with_budget(fingerprint, scope_id, packed, hot_budget))
    }

    fn upsert_identity_delta(
        &mut self,
        fingerprint: u64,
        scope_id: ScopeId,
        key: impl AsRef<[u8]> + Into<Arc<[u8]>>,
        series_id: SeriesId,
        first_origin: OriginSeq,
        durable: bool,
    ) -> Arc<[u8]> {
        let packed = key.as_ref();
        let updated = self.edits().identities.modify(&fingerprint, |entries| {
            let existing = entries
                .iter_mut()
                .find(|e| e.scope_id == scope_id && e.packed.as_ref() == packed)?;
            if series_id > existing.series_id {
                existing.absent_from_base = false;
                existing.series_id = series_id;
                existing.first_origin = first_origin;
                existing.durable = durable;
            } else if series_id == existing.series_id {
                if durable {
                    if !existing.durable || first_origin < existing.first_origin {
                        existing.first_origin = first_origin;
                    }
                    existing.durable = true;
                } else if !existing.durable && first_origin < existing.first_origin {
                    existing.first_origin = first_origin;
                }
            }
            Some(existing.packed.clone())
        });
        if let Some(Some(labels)) = updated {
            return labels;
        }
        let labels = key.into();
        let packed = labels.as_ref();
        let mut entry = DeltaIdentityEntry {
            scope_id,
            series_id,
            first_origin,
            durable,
            absent_from_base: false,
            packed: labels.clone(),
        };
        if let Some(base) = self.base_hit(fingerprint, scope_id, packed) {
            if series_id < base.series_id {
                return labels;
            }
            if series_id == base.series_id {
                let next_origin = if durable {
                    if !base.durable || first_origin < base.first_origin {
                        first_origin
                    } else {
                        base.first_origin
                    }
                } else if !base.durable && first_origin < base.first_origin {
                    first_origin
                } else {
                    base.first_origin
                };
                let next_durable = base.durable || durable;
                if next_origin == base.first_origin && next_durable == base.durable {
                    return labels;
                }
                entry.first_origin = next_origin;
                entry.durable = next_durable;
            }
        }
        self.edits().identities.append_new(fingerprint, entry);
        labels
    }

    #[cfg(test)]
    fn upsert_identity(
        &mut self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
        series_id: SeriesId,
        first_origin: OriginSeq,
        durable: bool,
    ) {
        self.flush_fast_index_if_unique();
        if let Some(flat) = self.writable_flat() {
            if flat.upsert_identity(
                fingerprint,
                scope_id,
                packed,
                series_id,
                first_origin,
                durable,
                false,
            ) {
                return;
            }
        }
        self.upsert_identity_delta(
            fingerprint,
            scope_id,
            packed,
            series_id,
            first_origin,
            durable,
        );
    }

    fn upsert_identity_and_def(
        &mut self,
        fingerprint: u64,
        packed: impl AsRef<[u8]> + Into<Arc<[u8]>>,
        def: &SeriesDef,
        durable: bool,
    ) {
        self.flush_fast_index_if_unique();
        if let Some(flat) = self.writable_flat() {
            if flat.upsert_identity(
                fingerprint,
                def.scope_id,
                packed.as_ref(),
                def.series_id,
                def.first_origin,
                durable,
                true,
            ) {
                return;
            }
        }
        let packed = self.upsert_identity_delta(
            fingerprint,
            def.scope_id,
            packed,
            def.series_id,
            def.first_origin,
            durable,
        );
        self.edits().by_id.insert(
            def.series_id,
            PendingDefinition::from_validated(def, packed, durable),
        );
    }

    #[inline]
    pub const fn tablet_id(&self) -> TabletId {
        self.tablet_id
    }

    #[inline]
    pub const fn slot_range(&self) -> SlotRange {
        self.slot_range
    }

    /// Returns the current persisted `max_local_id` for `slot` (`0` if no series allocated yet).
    pub fn max_local_id(&self, slot: SlotId) -> Result<u64> {
        if !self.slot_range.contains(slot) {
            return Err(ContractError::SlotOutOfRange {
                slot,
                expected: self.slot_range,
            });
        }
        Ok(self.max_local_by_offset[usize::from(slot.0 - self.slot_range.start)])
    }

    /// Exports non-zero per-slot `max_local_id` map for Manifest persistence.
    pub fn export_max_local_ids(&self) -> BTreeMap<SlotId, u64> {
        let mut out = BTreeMap::new();
        for (offset, &max_local) in self.max_local_by_offset.iter().enumerate() {
            if max_local > 0 {
                let slot = SlotId(self.slot_range.start + offset as u16);
                out.insert(slot, max_local);
            }
        }
        out
    }

    /// Looks up an existing identity without allocating or copying the input labels.
    pub fn find_existing(
        &self,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: &[CanonicalLabel],
    ) -> Result<Option<SeriesDef>> {
        let (_, definition) = self.lookup_identity(scope_id, slot, canonical_labels)?;
        Ok(definition)
    }

    fn lookup_identity(
        &self,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: &[CanonicalLabel],
    ) -> Result<(u64, Option<SeriesDef>)> {
        if !self.slot_range.contains(slot) {
            return Err(ContractError::SlotOutOfRange {
                slot,
                expected: self.slot_range,
            });
        }
        PackedArena::check_key_size(validated_label_size(canonical_labels)?)?;
        let (fingerprint, hit) = with_packed_canonical_labels(canonical_labels, |packed| {
            let fp = fingerprint_packed_labels(scope_id, packed);
            let hit = self.lookup_packed_entry(fp, scope_id, packed);
            (fp, hit)
        });
        let definition = hit
            .map(|h| {
                self.get(h.series_id).ok_or(ContractError::UnknownSeriesId {
                    tablet_id: self.tablet_id,
                    scope_id,
                    series_id: h.series_id,
                })
            })
            .transpose()?;
        Ok((fingerprint, definition))
    }

    /// Resolves an existing `SeriesId` or allocates `max_local_id[slot] + 1` on the primary.
    ///
    /// Returns `(SeriesDef, newly_allocated)`. When `target_is_backfilling` is `true`, callers
    /// should attach `SeriesDef` inline whenever the target replica may not yet hold it (M1).
    pub fn get_or_allocate(
        &mut self,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        origin: OriginSeq,
    ) -> Result<(SeriesDef, bool)> {
        let (fingerprint, existing) = self.lookup_identity(scope_id, slot, &canonical_labels)?;
        if let Some(def) = existing {
            return Ok((def, false));
        }

        self.allocate_missing(scope_id, slot, canonical_labels, origin, fingerprint)
    }

    /// Resolve against a shared allocator, copying its state only for a new
    /// reservation. A caller may prefer the durable definition on a hit.
    pub fn get_or_allocate_shared(
        allocator: &mut Arc<Self>,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        origin: OriginSeq,
        resolve_hit: impl FnOnce(&SeriesDef) -> SeriesDef,
    ) -> Result<(SeriesDef, bool)> {
        Self::resolve_or_allocate_shared(
            allocator,
            scope_id,
            slot,
            canonical_labels,
            origin,
            resolve_hit,
            |def| def,
        )
    }

    /// Resolve against a shared allocator without cloning the full [`SeriesDef`]
    /// on a hit when the caller only needs its ID or metadata.
    pub fn resolve_or_allocate_shared<T>(
        allocator: &mut Arc<Self>,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        origin: OriginSeq,
        on_hit: impl FnOnce(&SeriesDef) -> T,
        on_allocated: impl FnOnce(SeriesDef) -> T,
    ) -> Result<(T, bool)> {
        let (fingerprint, existing) =
            allocator.lookup_identity(scope_id, slot, &canonical_labels)?;
        if let Some(def) = existing {
            return Ok((on_hit(&def), false));
        }
        let (def, fresh) = Arc::make_mut(allocator).allocate_missing(
            scope_id,
            slot,
            canonical_labels,
            origin,
            fingerprint,
        )?;
        Ok((on_allocated(def), fresh))
    }

    /// Resolve an exact packed key without allocating. A hit can be a pending
    /// reservation. The caller must still check the durable directory.
    pub fn lookup_reserved_id(&self, scope: ScopeId, packed: &[u8]) -> Option<SeriesId> {
        self.lookup_packed_entry(fingerprint_packed_labels(scope, packed), scope, packed)
            .map(|hit| hit.series_id)
    }

    /// Read-only fast write-path lookup using packed canonical label bytes.
    ///
    /// Returns `Ok(Some((series_id, first_origin, maybe_def)))` if the series already exists
    /// (and can be resolved without mutating `self`), or `Ok(None)` if it must be allocated
    /// under an exclusive pool lock.
    pub fn find_existing_packed_shared(
        &self,
        scope_id: ScopeId,
        slot: SlotId,
        packed_labels: &[u8],
        omit_def_if_committed_le: Option<TabletSeq>,
        directory: &ReplicaSeriesDirectory,
    ) -> Result<Option<(SeriesId, OriginSeq, Option<SeriesDef>)>> {
        self.find_existing_packed_shared_with_budget(
            scope_id,
            slot,
            packed_labels,
            omit_def_if_committed_le,
            directory,
            0,
        )
    }

    /// Hot write-path lookup with an independent `PageKind::Allocator` resident
    /// mapping budget (`allocator_hot_budget`). When non-zero and within budget,
    /// pins the allocator's existing `Mmap` once and reads directly without
    /// positional `pread()` syscalls; falls back to bounded cold reads when
    /// `allocator_hot_budget == 0` or the allocator budget is saturated.
    pub fn find_existing_packed_shared_with_budget(
        &self,
        scope_id: ScopeId,
        slot: SlotId,
        packed_labels: &[u8],
        omit_def_if_committed_le: Option<TabletSeq>,
        directory: &ReplicaSeriesDirectory,
        allocator_hot_budget: u64,
    ) -> Result<Option<(SeriesId, OriginSeq, Option<SeriesDef>)>> {
        if !self.slot_range.contains(slot) {
            return Err(ContractError::SlotOutOfRange {
                slot,
                expected: self.slot_range,
            });
        }
        PackedArena::check_key_size(packed_labels.len())?;
        let fingerprint = fingerprint_packed_labels(scope_id, packed_labels);
        let Some(hit) = self.lookup_packed_entry_with_budget(
            fingerprint,
            scope_id,
            packed_labels,
            allocator_hot_budget,
        ) else {
            return Ok(None);
        };
        if hit.durable {
            let need_def = hit.first_origin == OriginSeq::ZERO
                || omit_def_if_committed_le
                    .is_none_or(|committed| hit.first_origin.tablet_seq > committed.0);
            let def = if need_def {
                Some(
                    directory
                        .get(hit.series_id)
                        .or_else(|| self.get(hit.series_id))
                        .ok_or(ContractError::UnknownSeriesId {
                            tablet_id: self.tablet_id,
                            scope_id,
                            series_id: hit.series_id,
                        })?,
                )
            } else {
                None
            };
            return Ok(Some((hit.series_id, hit.first_origin, def)));
        }
        let Some(durable) = directory.get(hit.series_id) else {
            let reserved = self
                .get(hit.series_id)
                .ok_or(ContractError::UnknownSeriesId {
                    tablet_id: self.tablet_id,
                    scope_id,
                    series_id: hit.series_id,
                })?;
            return Ok(Some((hit.series_id, reserved.first_origin, Some(reserved))));
        };
        let need_def = durable.first_origin == OriginSeq::ZERO
            || omit_def_if_committed_le
                .is_none_or(|committed| durable.first_origin.tablet_seq > committed.0);
        let series_id = durable.series_id;
        let first_origin = durable.first_origin;
        Ok(Some((series_id, first_origin, need_def.then_some(durable))))
    }

    /// Fast write-path lookup/allocation using packed canonical label bytes (`name \xFF value \xFF ...`).
    ///
    /// On a durable warm hit whose origin is already covered by `omit_def_if_committed_le`,
    /// performs a single O(1) hash probe and zero-allocation label comparison without decoding
    /// labels, touching `SeriesDef`, or looking up `ReplicaSeriesDirectory`.
    pub fn resolve_or_allocate_packed_shared(
        allocator: &mut Arc<Self>,
        scope_id: ScopeId,
        slot: SlotId,
        packed_labels: &[u8],
        origin: OriginSeq,
        omit_def_if_committed_le: Option<TabletSeq>,
        directory: &ReplicaSeriesDirectory,
    ) -> Result<(SeriesId, OriginSeq, Option<SeriesDef>, bool)> {
        Self::resolve_or_allocate_packed_shared_with_budget(
            allocator,
            scope_id,
            slot,
            packed_labels,
            origin,
            omit_def_if_committed_le,
            directory,
            0,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn resolve_or_allocate_packed_shared_with_budget(
        allocator: &mut Arc<Self>,
        scope_id: ScopeId,
        slot: SlotId,
        packed_labels: &[u8],
        origin: OriginSeq,
        omit_def_if_committed_le: Option<TabletSeq>,
        directory: &ReplicaSeriesDirectory,
        allocator_hot_budget: u64,
    ) -> Result<(SeriesId, OriginSeq, Option<SeriesDef>, bool)> {
        if !allocator.slot_range.contains(slot) {
            return Err(ContractError::SlotOutOfRange {
                slot,
                expected: allocator.slot_range,
            });
        }
        PackedArena::check_key_size(packed_labels.len())?;
        let fingerprint = fingerprint_packed_labels(scope_id, packed_labels);
        if let Some(hit) = allocator.lookup_packed_entry_with_budget(
            fingerprint,
            scope_id,
            packed_labels,
            allocator_hot_budget,
        ) {
            if hit.durable {
                let need_def = hit.first_origin == OriginSeq::ZERO
                    || omit_def_if_committed_le
                        .is_none_or(|committed| hit.first_origin.tablet_seq > committed.0);
                let def = if need_def {
                    Some(
                        directory
                            .get(hit.series_id)
                            .or_else(|| allocator.get(hit.series_id))
                            .ok_or(ContractError::UnknownSeriesId {
                                tablet_id: allocator.tablet_id,
                                scope_id,
                                series_id: hit.series_id,
                            })?,
                    )
                } else {
                    None
                };
                return Ok((hit.series_id, hit.first_origin, def, false));
            }
            let Some(durable) = directory.get(hit.series_id) else {
                // The reservation's sequence may fall below the commit cut
                // without its definition ever reaching the durable directory.
                let reserved =
                    allocator
                        .get(hit.series_id)
                        .ok_or(ContractError::UnknownSeriesId {
                            tablet_id: allocator.tablet_id,
                            scope_id,
                            series_id: hit.series_id,
                        })?;
                return Ok((hit.series_id, reserved.first_origin, Some(reserved), false));
            };
            let need_def = durable.first_origin == OriginSeq::ZERO
                || omit_def_if_committed_le
                    .is_none_or(|committed| durable.first_origin.tablet_seq > committed.0);
            let series_id = durable.series_id;
            let first_origin = durable.first_origin;
            return Ok((series_id, first_origin, need_def.then_some(durable), false));
        }

        let canonical_labels = decode_packed_canonical_labels(packed_labels)?;
        let (def, fresh) = Arc::make_mut(allocator).allocate_missing_with_packed(
            scope_id,
            slot,
            canonical_labels,
            packed_labels,
            origin,
            fingerprint,
        )?;
        Ok((def.series_id, def.first_origin, Some(def), fresh))
    }

    fn allocate_missing(
        &mut self,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        origin: OriginSeq,
        fingerprint: u64,
    ) -> Result<(SeriesDef, bool)> {
        let packed = encode_canonical_label_bytes(&canonical_labels);
        self.allocate_missing_with_packed(
            scope_id,
            slot,
            canonical_labels,
            &packed,
            origin,
            fingerprint,
        )
    }

    fn allocate_missing_with_packed(
        &mut self,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        packed: &[u8],
        origin: OriginSeq,
        fingerprint: u64,
    ) -> Result<(SeriesDef, bool)> {
        let idx = usize::from(slot.0 - self.slot_range.start);
        let next_local = self.max_local_by_offset[idx]
            .checked_add(1)
            .ok_or(ContractError::InvalidSeriesId(u64::MAX))?;
        let series_id = SeriesId::encode(slot, next_local)?;
        let def = SeriesDef {
            scope_id,
            series_id,
            canonical_labels,
            first_origin: origin,
        };
        self.max_local_by_offset[idx] = next_local;
        // Both allocation entry points already checked all overlays and
        // sealed runs under this exclusive borrow. Draining cannot introduce
        // new keys, so avoid faulting the same cold buckets a second time.
        self.flush_fast_index_if_unique();
        let reserved = IdentityHit {
            series_id,
            first_origin: origin,
            durable: false,
        };
        let inserted = self
            .writable_flat()
            .map(|flat| flat.insert_missing(fingerprint, scope_id, packed, reserved, true));
        if inserted != Some(true) {
            let edits = self.edits();
            let labels = Arc::<[u8]>::from(packed);
            edits.identities.append_new(
                fingerprint,
                DeltaIdentityEntry {
                    scope_id,
                    series_id,
                    first_origin: origin,
                    durable: false,
                    absent_from_base: inserted.is_none(),
                    packed: labels.clone(),
                },
            );
            edits.by_id.insert(
                series_id,
                PendingDefinition::from_validated(&def, labels, false),
            );
        }
        Ok((def, true))
    }

    /// Validates a restoration and reports whether it would change the allocator.
    pub fn needs_restore(&self, def: &SeriesDef) -> Result<bool> {
        def.series_id.validate_in_range(self.slot_range)?;
        PackedArena::check_key_size(validated_label_size(&def.canonical_labels)?)?;
        self.needs_validated_restore(def, self.pending_definition(def.series_id), |_| {})
    }

    fn needs_validated_restore(
        &self,
        def: &SeriesDef,
        pending: Option<&PendingDefinition>,
        on_flat_restore: impl FnOnce(&[u8]),
    ) -> Result<bool> {
        if let Some(existing) = pending {
            if existing.scope_id != def.scope_id || !existing.matches(&def.canonical_labels) {
                return Err(ContractError::SeriesDefinitionConflict {
                    series_id: def.series_id,
                    reason: "same SeriesId mapped to different (scope_id, canonical_labels)",
                });
            }
            return Ok(!existing.durable || def.first_origin < existing.first_origin);
        }
        let Some(slot) = self.flat.by_id.get(def.series_id) else {
            return Ok(true);
        };
        let restore = !slot.durable() || def.first_origin < slot.first_origin();
        if slot.scope_id != def.scope_id
            || !self.flat.arena.match_labels(
                slot.slab_idx(),
                slot.offset(),
                slot.len(),
                &def.canonical_labels,
                |packed| {
                    if restore {
                        on_flat_restore(packed);
                    }
                },
            )
        {
            return Err(ContractError::SeriesDefinitionConflict {
                series_id: def.series_id,
                reason: "same SeriesId mapped to different (scope_id, canonical_labels)",
            });
        }
        Ok(restore)
    }

    /// Restores an already-durable `SeriesDef` during WAL/Part recovery, promotion, or M2 historical backfill.
    ///
    /// Enforces Invariant 4 (`SeriesId -> (scope_id, canonical_labels)` uniqueness): if the same `SeriesId`
    /// maps to different `(scope_id, canonical_labels)`, fails closed with `SeriesDefinitionConflict`.
    /// If M2 temporary `NodeDown` caused a new generation `SeriesId` to be allocated for the same
    /// `(scope_id, canonical_labels)` before older historical slices finished backfilling, `by_id`
    /// retains both `SeriesId`s while `identity_table` binds to the highest (latest active) `SeriesId`.
    pub fn restore_existing(&mut self, def: SeriesDef) -> Result<()> {
        self.restore_existing_ref(&def)
    }

    /// Restores an already-durable `&SeriesDef` without moving or cloning its labels when stored compactly.
    pub fn restore_existing_ref(&mut self, def: &SeriesDef) -> Result<()> {
        if self.needs_restore(def)? {
            self.bind_restored_definition(def);
        }
        Ok(())
    }

    /// Publishes the first durable definition for a previously unregistered ID.
    /// The caller must establish that the durable directory had no entry for the ID.
    pub fn publish_reserved_definition(&mut self, def: &SeriesDef) -> Result<()> {
        self.restore_existing_ref(def)
    }

    fn bind_restored_definition(&mut self, def: &SeriesDef) {
        with_packed_canonical_labels(&def.canonical_labels, |packed| {
            let fingerprint = fingerprint_packed_labels(def.scope_id, packed);
            self.bind_validated(def, fingerprint, packed);
        });
    }

    fn bind_validated(
        &mut self,
        def: &SeriesDef,
        fingerprint: u64,
        packed: impl AsRef<[u8]> + Into<Arc<[u8]>>,
    ) {
        let idx = usize::from(def.series_id.slot().0 - self.slot_range.start);
        self.max_local_by_offset[idx] = self.max_local_by_offset[idx].max(def.series_id.local());
        self.upsert_identity_and_def(fingerprint, packed, def, true);
    }

    pub fn get(&self, series_id: SeriesId) -> Option<SeriesDef> {
        if let Some(d) = self.pending_definition(series_id) {
            return Some(d.decode(series_id));
        }
        self.flat.get_def(series_id)
    }
}

/// Result of validating an incoming identity against a replica directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefinitionChange {
    /// New identity above the local high water for its slot.
    Appended,
    /// New identity in a gap at or below the high water.
    Backfilled,
    /// Same labels with an earlier first origin.
    EarlierOrigin,
    /// An existing definition already covers this origin.
    Unchanged,
}

impl DefinitionChange {
    fn correction(def: &SeriesDef, current: OriginSeq) -> Result<Self> {
        if ReplicaSeriesDirectory::replaces_origin(def, current)? {
            Ok(Self::EarlierOrigin)
        } else {
            Ok(Self::Unchanged)
        }
    }

    pub fn inserted(self) -> bool {
        matches!(self, Self::Appended | Self::Backfilled)
    }

    pub fn changed(self) -> bool {
        self != Self::Unchanged
    }
}

/// Secondary / Learner series directory enforcing idempotent `SeriesDef` checks and M1 unknown-series rejection.
#[derive(Clone, Debug)]
pub struct ReplicaSeriesDirectory {
    tablet_id: TabletId,
    slot_range: SlotRange,
    store: Arc<CompactSeriesStore>,
    delta: DeltaDefinitionsMap,
    fast_identities: Arc<FlatAliasIndex>,
    delta_identities: BTreeMap<u64, IdentityBucket>,
    has_aliases: bool,
    /// Conservative first-origin ceiling. Replacing an origin with an older
    /// one can leave it high. A lower cut still checks the visible definitions.
    definition_seq_ceiling: u64,
    max_local_by_slot: Arc<BTreeMap<SlotId, u64>>,
    /// Shared by every clone, so it may hold series a clone never published.
    label_index: Arc<LabelIndex>,
    /// Branch-local invalidation also covers backfills and ID reuse after an aborted batch.
    posting_version: PostingVersions,
}

impl PartialEq for ReplicaSeriesDirectory {
    fn eq(&self, other: &Self) -> bool {
        if self.tablet_id != other.tablet_id
            || self.slot_range != other.slot_range
            || self.has_aliases != other.has_aliases
            || self.max_local_by_slot != other.max_local_by_slot
            || self.len() != other.len()
        {
            return false;
        }
        if Arc::ptr_eq(&self.store, &other.store) && self.delta == other.delta {
            return true;
        }
        self.all_defs().eq(other.all_defs())
    }
}

impl Eq for ReplicaSeriesDirectory {}

impl ReplicaSeriesDirectory {
    pub fn new(tablet_id: TabletId, slot_range: SlotRange) -> Self {
        Self::with_label_cache(tablet_id, slot_range, None)
    }

    pub fn with_label_cache(
        tablet_id: TabletId,
        slot_range: SlotRange,
        cache: Option<Arc<LabelCache>>,
    ) -> Self {
        Self {
            tablet_id,
            slot_range,
            store: Arc::new(CompactSeriesStore::new(slot_range)),
            delta: DeltaDefinitionsMap::default(),
            fast_identities: Arc::new(FlatAliasIndex::default()),
            delta_identities: BTreeMap::new(),
            has_aliases: false,
            definition_seq_ceiling: 0,
            max_local_by_slot: Arc::new(BTreeMap::new()),
            label_index: Arc::new(LabelIndex::with_cache(cache)),
            posting_version: PostingVersions::default(),
        }
    }

    /// Number of registered series definitions in this directory.
    pub fn len(&self) -> usize {
        if self.delta.is_empty() {
            return self.store.len();
        }
        let extra = self
            .delta
            .keys()
            .filter(|id| self.store.get_slot(**id).is_none())
            .count();
        self.store.len() + extra
    }

    pub fn is_empty(&self) -> bool {
        self.store.len() == 0 && self.delta.is_empty()
    }

    /// O(1) presence check without decoding labels.
    #[inline]
    pub fn contains_series(&self, series_id: SeriesId) -> bool {
        if !self.delta.is_empty() && self.delta.contains_key(&series_id) {
            return true;
        }
        self.store.get_slot(series_id).is_some()
    }

    // A lexicographically earlier epoch can still have a later sequence. A single
    // first_origin must be visible at both cuts, including when a page is staged.
    fn no_later(first: OriginSeq, second: OriginSeq) -> bool {
        first.tablet_seq <= second.tablet_seq && first <= second
    }

    fn replaces_origin(def: &SeriesDef, current: OriginSeq) -> Result<bool> {
        if Self::no_later(current, def.first_origin) {
            return Ok(false);
        }
        if Self::no_later(def.first_origin, current) {
            return Ok(true);
        }
        Err(ContractError::SeriesDefinitionConflict {
            series_id: def.series_id,
            reason: "first origins disagree on epoch and sequence order",
        })
    }

    /// Zero-allocation check that `def` is already durably present with identical
    /// `(scope_id, canonical_labels)` and an equal or earlier `first_origin`.
    pub fn has_exact_definition_at_or_earlier(&self, def: &SeriesDef) -> bool {
        if !self.delta.is_empty() {
            if let Some(existing) = self.delta.get(&def.series_id) {
                return existing.scope_id == def.scope_id
                    && Self::no_later(existing.first_origin, def.first_origin)
                    && existing.matches(&def.canonical_labels);
            }
        }
        self.store.get_slot(def.series_id).is_some_and(|slot| {
            slot.scope_id == def.scope_id
                && Self::no_later(slot.first_origin(), def.first_origin)
                && self.store.arena.eq_labels(
                    slot.slab_idx(),
                    slot.offset(),
                    slot.len(),
                    &def.canonical_labels,
                )
        })
    }

    /// Zero-allocation check used by rate scans: verifies `series_id` is in `scope_id`,
    /// visible at `watermark`, and has `__name__ == metric`.
    pub fn matches_metric_visible(
        &self,
        series_id: SeriesId,
        scope_id: ScopeId,
        watermark: ReadWatermark,
        metric: &str,
    ) -> bool {
        if !self.delta.is_empty() {
            if let Some(existing) = self.delta.get(&series_id) {
                return existing.scope_id == scope_id
                    && existing.first_origin.is_visible_at(watermark)
                    && existing
                        .pairs()
                        .any(|(name, value)| name == "__name__" && value == metric);
            }
        }
        self.store.get_slot(series_id).is_some_and(|slot| {
            slot.scope_id == scope_id
                && slot.first_origin().is_visible_at(watermark)
                && self.store.arena.label_value(
                    slot.slab_idx(),
                    slot.offset(),
                    slot.len(),
                    "__name__",
                ) == Some(metric)
        })
    }

    /// Zero-allocation visitor over canonical `(name, value)` slices borrowed directly from
    /// this directory. Returns `false` if `series_id` is absent.
    pub fn visit_labels<'a>(
        &'a self,
        series_id: SeriesId,
        mut f: impl FnMut(&'a str, &'a str) -> bool,
    ) -> bool {
        if !self.delta.is_empty() {
            if let Some(existing) = self.delta.get(&series_id) {
                for (name, value) in existing.pairs() {
                    if !f(name, value) {
                        break;
                    }
                }
                return true;
            }
        }
        let Some(slot) = self.store.get_slot(series_id) else {
            return false;
        };
        self.store
            .arena
            .visit_labels(slot.slab_idx(), slot.offset(), slot.len(), f);
        true
    }

    /// Drains any staged delta entries into the compact store and flat index if no snapshot shares them.
    pub fn flush_fast_index_if_unique(&mut self) {
        if !self.delta.is_empty() {
            if let Some(store) = Arc::get_mut(&mut self.store) {
                let delta = std::mem::take(&mut self.delta);
                for (sid, def) in delta {
                    if !store.upsert_pending(sid, &def) {
                        self.delta.insert(sid, def);
                    }
                }
            }
        }
        if !self.delta_identities.is_empty() {
            if let Some(table) = Arc::get_mut(&mut self.fast_identities) {
                let delta = std::mem::take(&mut self.delta_identities);
                if !self.has_aliases {
                    for (fp, bucket) in delta {
                        for &sid in bucket.ids() {
                            table.insert(fp, sid);
                        }
                    }
                }
            }
        }
    }

    #[cfg(test)]
    fn has_matching_identity(
        &self,
        id: SeriesId,
        scope: ScopeId,
        labels: &[CanonicalLabel],
    ) -> bool {
        self.store.matches_identity(&self.delta, id, scope, labels)
    }

    fn record_identity_with_fingerprint(&mut self, fingerprint: u64, def: &SeriesDef) {
        use std::collections::btree_map::Entry;

        if self.has_aliases {
            return;
        }
        // Reuse the tree position after the full-key and sealed-page checks.
        // An unshared directory with no edits never needs a tree entry.
        let entry = if self.delta_identities.is_empty() {
            None
        } else {
            Some(self.delta_identities.entry(fingerprint))
        };
        let pending = match &entry {
            Some(Entry::Occupied(bucket)) => Some(bucket.get()),
            _ => None,
        };
        if self.fast_identities.contains_matching_identity(
            &self.store,
            &self.delta,
            fingerprint,
            def,
            pending,
        ) {
            self.has_aliases = true;
            return;
        }
        if let Some(table) = Arc::get_mut(&mut self.fast_identities) {
            if entry.is_some() {
                for (fp, bucket) in std::mem::take(&mut self.delta_identities) {
                    for &sid in bucket.ids() {
                        table.insert(fp, sid);
                    }
                }
            }
            table.insert(fingerprint, def.series_id);
        } else {
            match entry {
                Some(Entry::Occupied(mut slot)) => slot.get_mut().insert_id(def.series_id),
                Some(Entry::Vacant(slot)) => {
                    slot.insert(IdentityBucket::One(def.series_id));
                }
                None => {
                    self.delta_identities
                        .insert(fingerprint, IdentityBucket::One(def.series_id));
                }
            }
        }
    }

    fn insert_definition(&mut self, def: &SeriesDef, packed: Option<Arc<[u8]>>) {
        self.definition_seq_ceiling = self.definition_seq_ceiling.max(def.first_origin.tablet_seq);
        if !self.delta.is_empty() {
            if let Some(store) = Arc::get_mut(&mut self.store) {
                let delta = std::mem::take(&mut self.delta);
                for (sid, pending) in delta {
                    if !store.upsert_pending(sid, &pending) {
                        self.delta.insert(sid, pending);
                    }
                }
            }
        }
        if let Some(store) = Arc::get_mut(&mut self.store) {
            if store.upsert_def(def) {
                self.delta.remove(&def.series_id);
                return;
            }
        }
        let entry = match packed {
            Some(bytes) => PendingDefinition::from_validated(def, bytes, true),
            None => PendingDefinition::pack(def),
        };
        self.delta.insert(def.series_id, entry);
    }

    /// Applies a `SeriesDef` idempotently (D2 rule 6, M1, M2, Invariant 4).
    ///
    /// - Exact duplicate `(SeriesId, ScopeId, canonical_labels)`: succeeds (keeping the earliest `first_origin`).
    /// - Conflicting `ScopeId` or `canonical_labels` for an existing `SeriesId`: fail-closed `SeriesDefinitionConflict`.
    /// - Distinct `SeriesId` for the same `(ScopeId, canonical_labels)` (M2 `NodeDown` re-allocation followed
    ///   by historical backfill): retains both `SeriesId -> SeriesDef` entries (merged by labels
    ///   at query time) and records `has_label_aliases() == true`.
    pub fn apply_series_def(&mut self, def: SeriesDef) -> Result<()> {
        self.apply_series_def_ref(&def)
    }

    /// Keep the caller's definition for its WAL frame. Store only a
    /// packed copy while a reader pins the base directory.
    pub fn apply_series_def_ref(&mut self, def: &SeriesDef) -> Result<()> {
        let change = self.classify_definition(def)?;
        self.install_definition(def, change, None);
        Ok(())
    }

    /// Validate against the current view before a copy-on-write mutation.
    /// A duplicate with an unchanged origin keeps all shared pages and
    /// overlays pinned by the same Arc.
    pub fn apply_shared_definition(
        self: &mut Arc<Self>,
        def: &SeriesDef,
    ) -> Result<DefinitionChange> {
        self.apply_wal_definition(def, None)
    }

    /// Stage a WAL definition in the directory and optional primary allocator.
    /// Check both views before changing either one. Only label bytes may be
    /// shared with a reservation. The WAL supplies the new origin.
    pub fn apply_wal_definition(
        self: &mut Arc<Self>,
        def: &SeriesDef,
        allocator: Option<&mut Arc<PrimarySeriesAllocator>>,
    ) -> Result<DefinitionChange> {
        let change = self.classify_definition(def)?;
        let mut key = None;
        if let Some(primary) = allocator {
            if primary.tablet_id != self.tablet_id || primary.slot_range != self.slot_range {
                return Err(ContractError::InvalidArgument(
                    "allocator does not belong to this tablet",
                ));
            }
            let pending = primary.pending_definition(def.series_id);
            let mut matched = None;
            if primary.needs_validated_restore(def, pending, |bytes| {
                matched = Some(Arc::from(bytes));
            })? {
                let packed = matched
                    .or_else(|| pending.map(|entry| Arc::clone(&entry.packed)))
                    .unwrap_or_else(|| PendingDefinition::pack(def).packed);
                let fingerprint = fingerprint_packed_labels(def.scope_id, &packed);
                Arc::make_mut(primary).bind_validated(def, fingerprint, Arc::clone(&packed));
                key = Some((fingerprint, packed));
            }
        }
        if change.changed() {
            Arc::make_mut(self).install_definition(def, change, key);
        }
        Ok(change)
    }

    fn classify_definition(&self, def: &SeriesDef) -> Result<DefinitionChange> {
        def.series_id.validate_in_range(self.slot_range)?;
        PackedArena::check_key_size(validated_label_size(&def.canonical_labels)?)?;

        let id = def.series_id;
        // The high water includes unsealed entries. A gap below it can
        // still be empty, so only a strictly higher ID avoids both probes.
        if id.local() > self.max_local_by_slot.get(&id.slot()).copied().unwrap_or(0) {
            return Ok(DefinitionChange::Appended);
        }
        if !self.delta.is_empty() {
            if let Some(existing) = self.delta.get(&def.series_id) {
                if existing.scope_id != def.scope_id || !existing.matches(&def.canonical_labels) {
                    return Err(ContractError::SeriesDefinitionConflict {
                        series_id: def.series_id,
                        reason: "duplicate SeriesDef disagrees on scope_id or canonical_labels",
                    });
                }
                return DefinitionChange::correction(def, existing.first_origin);
            }
        }
        if let Some(slot) = self.store.get_slot(def.series_id) {
            if slot.scope_id != def.scope_id
                || !self.store.arena.eq_labels(
                    slot.slab_idx(),
                    slot.offset(),
                    slot.len(),
                    &def.canonical_labels,
                )
            {
                return Err(ContractError::SeriesDefinitionConflict {
                    series_id: def.series_id,
                    reason: "duplicate SeriesDef disagrees on scope_id or canonical_labels",
                });
            }
            return DefinitionChange::correction(def, slot.first_origin());
        }

        Ok(DefinitionChange::Backfilled)
    }

    fn install_definition(
        &mut self,
        def: &SeriesDef,
        change: DefinitionChange,
        mut key: Option<(u64, Arc<[u8]>)>,
    ) {
        match change {
            DefinitionChange::Unchanged => return,
            DefinitionChange::EarlierOrigin => {
                self.insert_definition(def, key.map(|(_, bytes)| bytes));
                return;
            }
            DefinitionChange::Appended => {
                Arc::make_mut(&mut self.max_local_by_slot)
                    .insert(def.series_id.slot(), def.series_id.local());
            }
            DefinitionChange::Backfilled => {}
        }
        if !self.has_aliases {
            // A pinned store must keep a packed copy. Hash that same copy
            // instead of packing all labels again when installing the ID.
            if key.is_none() && Arc::get_mut(&mut self.store).is_none() {
                let packed = PendingDefinition::pack(def).packed;
                key = Some((fingerprint_packed_labels(def.scope_id, &packed), packed));
            }
            let fingerprint = key.as_ref().map_or_else(
                || fingerprint_canonical_labels(def.scope_id, &def.canonical_labels),
                |(fingerprint, _)| *fingerprint,
            );
            self.record_identity_with_fingerprint(fingerprint, def);
        }
        self.posting_version.advance();
        if let Some(cache) = &self.label_index.cache {
            cache.record_labels(
                self.tablet_id,
                def.scope_id,
                &def.canonical_labels,
                &mut self.posting_version,
            );
        }
        self.label_index
            .insert(def.scope_id, def.series_id, &def.canonical_labels);
        self.insert_definition(def, key.map(|(_, bytes)| bytes));
    }

    /// Fast O(1) check that `series_id` is durably known under `scope_id` (M1 fail-closed).
    #[inline]
    pub fn verify_known_series(&self, scope_id: ScopeId, series_id: SeriesId) -> Result<()> {
        self.known_series_origin(scope_id, series_id).map(|_| ())
    }

    /// Returns a slot-caching cursor for verifying sorted batches of `SeriesId`s
    /// under one `scope_id` with minimal repeated per-slot bounds/prefix checks.
    #[inline]
    pub fn known_series_verifier(&self, scope_id: ScopeId) -> KnownSeriesVerifier<'_> {
        KnownSeriesVerifier {
            dir: self,
            scope_id,
            slot_start: self.slot_range.start,
            quick: if self.delta.is_empty() {
                &self.store.slots.quick
            } else {
                &[]
            },
            slot_len: self.store.slots.by_slot.len(),
            has_delta: !self.delta.is_empty(),
            cached_slot_idx: usize::MAX,
            cached_prefix: 0,
            cached_tail: &[],
        }
    }

    /// A resend that introduces an earlier origin would create a directory
    /// correction, even if both peers already have this physical ID.
    pub fn covers_series_origin(&self, scope: ScopeId, id: SeriesId, proposed: OriginSeq) -> bool {
        self.known_series_origin(scope, id)
            .is_ok_and(|stored| Self::no_later(stored, proposed))
    }

    /// Return the first visible version without decoding a paged label set.
    #[inline]
    pub fn known_series_origin(&self, scope_id: ScopeId, series_id: SeriesId) -> Result<OriginSeq> {
        series_id.validate_in_range(self.slot_range)?;
        let stored = || {
            self.store
                .get_slot(series_id)
                .map(|slot| (slot.scope_id, slot.first_origin()))
        };
        let found = if !self.delta.is_empty() {
            self.delta
                .get(&series_id)
                .map(|def| (def.scope_id, def.first_origin))
                .or_else(stored)
        } else {
            stored()
        };
        match found {
            Some((registered, origin)) if registered == scope_id => Ok(origin),
            Some(_) => Err(ContractError::SeriesDefinitionConflict {
                series_id,
                reason: "sample scope_id does not match registered SeriesDef.scope_id",
            }),
            None => Err(ContractError::UnknownSeriesId {
                tablet_id: self.tablet_id,
                scope_id,
                series_id,
            }),
        }
    }

    /// Verifies that `series_id` is durably known under `scope_id` before accepting a sample (M1 fail-closed).
    pub fn require_known_series(
        &self,
        scope_id: ScopeId,
        series_id: SeriesId,
    ) -> Result<SeriesDef> {
        series_id.validate_in_range(self.slot_range)?;
        match self.get(series_id) {
            Some(def) if def.scope_id == scope_id => Ok(def),
            Some(_) => Err(ContractError::SeriesDefinitionConflict {
                series_id,
                reason: "sample scope_id does not match registered SeriesDef.scope_id",
            }),
            None => Err(ContractError::UnknownSeriesId {
                tablet_id: self.tablet_id,
                scope_id,
                series_id,
            }),
        }
    }

    /// Returns all series in `scope_id` visible at `watermark` (`first_origin.is_visible_at(watermark)`).
    /// Filters by `scope_id` and `first_origin` before decoding canonical labels.
    pub fn visible_series_in_scope(
        &self,
        scope_id: ScopeId,
        watermark: ReadWatermark,
    ) -> Vec<SeriesDef> {
        self.visible_in_scope(
            scope_id,
            watermark,
            |id, slot| self.store.decode_def(id, slot),
            |id, def| def.decode(id),
        )
        .collect()
    }

    /// Ascending visible IDs and their first origins, without decoding or copying labels.
    pub fn visible_series_ids_in_scope(
        &self,
        scope_id: ScopeId,
        watermark: ReadWatermark,
    ) -> impl Iterator<Item = (SeriesId, OriginSeq)> + '_ {
        self.visible_in_scope(
            scope_id,
            watermark,
            |id, slot| (id, slot.first_origin()),
            |id, def| (id, def.first_origin),
        )
    }

    fn visible_in_scope<'a, T>(
        &'a self,
        scope_id: ScopeId,
        watermark: ReadWatermark,
        compact: impl Fn(SeriesId, CompactSeriesSlot) -> T + 'a,
        pending: impl Fn(SeriesId, &PendingDefinition) -> T + 'a,
    ) -> impl Iterator<Item = T> + 'a {
        let mut dense = DenseSlotsIter::new(&self.store.slots).peekable();
        let mut overflow = self.store.slots.overflow.iter().peekable();
        let mut delta = self.delta.iter().peekable();
        std::iter::from_fn(move || loop {
            let d_id = dense.peek().map(|&(id, _)| id);
            let o_id = overflow.peek().map(|(id, _)| *id);
            let dl_id = delta.peek().map(|(&id, _)| id);
            let min_id = [d_id, o_id, dl_id].into_iter().flatten().min()?;
            if dl_id == Some(min_id) {
                let (_, def) = delta.next()?;
                if d_id == Some(min_id) {
                    dense.next();
                }
                if o_id == Some(min_id) {
                    overflow.next();
                }
                if def.scope_id == scope_id && def.first_origin.is_visible_at(watermark) {
                    return Some(pending(min_id, def));
                }
            } else {
                let (id, slot) = if d_id == Some(min_id) {
                    dense.next()?
                } else {
                    overflow.next()?
                };
                if slot.scope_id == scope_id && slot.first_origin().is_visible_at(watermark) {
                    return Some(compact(id, slot));
                }
            }
        })
    }

    pub fn max_local_by_slot(&self) -> &BTreeMap<SlotId, u64> {
        &self.max_local_by_slot
    }

    /// Check a returning replica's retained prefix directly on identity metadata.
    /// Staged definitions shadow both dense and overflow slots just as in all_defs.
    pub fn has_definition_after(&self, cut: TabletSeq) -> bool {
        // A clean handoff need not fault the cold directory into memory.
        if cut.0 >= self.definition_seq_ceiling {
            return false;
        }
        self.delta
            .values()
            .any(|def| def.first_origin.tablet_seq > cut.0)
            || DenseSlotsIter::new(&self.store.slots)
                .chain(self.store.slots.overflow.iter())
                .any(|(id, slot)| {
                    slot.first_origin().tablet_seq > cut.0 && !self.delta.contains_key(&id)
                })
    }

    pub fn get(&self, series_id: SeriesId) -> Option<SeriesDef> {
        if !self.delta.is_empty() {
            if let Some(d) = self.delta.get(&series_id) {
                return Some(d.decode(series_id));
            }
        }
        self.store.get(series_id)
    }

    /// Whether one (scope, canonical labels) is registered under multiple IDs.
    pub fn has_label_aliases(&self) -> bool {
        self.has_aliases
    }

    /// Sorted, deduplicated candidates for an exact `__name__` lookup, with
    /// capacity at most `max_ids` (up to 8192). A shared index may include
    /// unpublished IDs. Recheck each ID against this snapshot and watermark.
    /// `None` requires an unfiltered scan, including on a paged cache miss.
    pub fn bounded_metric_candidates(
        &self,
        scope: ScopeId,
        metric: &str,
        max_ids: usize,
    ) -> Option<Vec<SeriesId>> {
        self.bounded_metric_candidates_for_bounds(scope, metric, max_ids, None)
    }

    pub fn bounded_metric_candidates_for_bounds(
        &self,
        scope: ScopeId,
        metric: &str,
        max_ids: usize,
        bounds: Option<&crate::parts::SlotLocalBounds>,
    ) -> Option<Vec<SeriesId>> {
        let max_ids = max_ids.min(8192);
        self.label_index
            .bounded_metric_candidates_for_bounds(scope, metric.as_bytes(), max_ids, bounds, || {
                let terms = [vec![LabelTerm::Require {
                    name: b"__name__",
                    values: crate::label_index::ValueSelector::Exact(metric.as_bytes()),
                }]];
                self.cached_candidates(scope, &terms, max_ids, true, || {
                    self.paged_identities() == 0
                })
            })
            .filter(|ids| ids.capacity() <= max_ids)
    }

    /// A small superset for a required, nonempty exact label. Never scan the
    /// directory or return a prefix on a miss. A shared index can also contain
    /// queued or newer IDs, so callers must still check all labels and visibility.
    pub fn narrow_exact_candidates(
        &self,
        scope: ScopeId,
        name: &str,
        value: &str,
    ) -> Option<Vec<SeriesId>> {
        self.narrow_exact_candidates_for_bounds(scope, name, value, None)
    }

    pub fn narrow_exact_candidates_for_bounds(
        &self,
        scope: ScopeId,
        name: &str,
        value: &str,
        bounds: Option<&crate::parts::SlotLocalBounds>,
    ) -> Option<Vec<SeriesId>> {
        const LIMIT: usize = 128;
        if value.is_empty() {
            return None; // An absent label also matches the empty string.
        }
        let terms = [vec![LabelTerm::Require {
            name: name.as_bytes(),
            values: crate::label_index::ValueSelector::Exact(value.as_bytes()),
        }]];
        self.label_index
            .candidates_if_bounds(scope, &terms, bounds, |count| count <= LIMIT)
            .or_else(|| self.cached_candidates(scope, &terms, LIMIT, true, || false))
            .filter(|ids| ids.capacity() <= LIMIT)
    }

    /// Ascending candidate IDs in `scope` for the disjunction of `clauses`: a superset of the
    /// series whose labels satisfy them. `None` when a clause cannot be restricted.
    pub fn label_candidates(
        &self,
        scope_id: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
    ) -> Option<Vec<SeriesId>> {
        self.label_candidates_with_scan_check(scope_id, clauses, || true)
    }

    /// Always use a resident candidate set. On a cache miss, a caller
    /// with a cheaper exact fallback may decline to scan all definitions.
    pub fn label_candidates_with_scan_check(
        &self,
        scope_id: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        allow_scan: impl FnOnce() -> bool,
    ) -> Option<Vec<SeriesId>> {
        if let Some(ids) = self.label_index.candidates(scope_id, clauses) {
            return Some(ids);
        }
        self.cached_candidates(scope_id, clauses, usize::MAX, false, allow_scan)
    }

    /// Choose between label candidates and the caller's complete time-window
    /// scan. Counts are cost hints only. A rejected posting is never a prefix
    /// or an empty result. Count pinned rows without re-entering the index.
    pub fn label_candidates_for_window(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        window_rows: impl FnOnce() -> usize,
    ) -> Option<Vec<SeriesId>> {
        self.label_candidates_for_window_bounds(scope, clauses, None, window_rows)
    }

    pub fn label_candidates_for_window_bounds(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        bounds: Option<&crate::parts::SlotLocalBounds>,
        window_rows: impl FnOnce() -> usize,
    ) -> Option<Vec<SeriesId>> {
        // Keep small/selective hits cheap. Require a fourfold advantage
        // before trading a resident posting for a merge of time indexes.
        const FLOOR: usize = 128;
        let rows = std::cell::LazyCell::new(window_rows);
        let limit = || (*rows).saturating_mul(4).max(FLOOR);
        let mut oversized = false;
        let hit = self
            .label_index
            .candidates_if_bounds(scope, clauses, bounds, |count| {
                oversized = count > FLOOR && count > limit();
                !oversized
            });
        if hit.is_some() || oversized {
            return hit;
        }
        // Also bound copies of versioned hot postings. On a cold miss keep
        // the existing margin against the number of paged definitions.
        self.cached_candidates(scope, clauses, limit(), false, || {
            let sealed = self.paged_identities();
            sealed == 0 || *rows > sealed / 4
        })
    }

    fn cached_candidates(
        &self,
        scope_id: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        limit: usize,
        reserve_exact: bool,
        allow_scan: impl FnOnce() -> bool,
    ) -> Option<Vec<SeriesId>> {
        let cache = self.label_index.cache.as_ref()?;
        if cache.rejects_labels(self.tablet_id, scope_id, clauses) {
            return Some(Vec::new());
        }
        cache.candidates(
            &self.posting_version,
            self.tablet_id,
            scope_id,
            clauses,
            limit,
            |name, value, max| {
                if allow_scan() {
                    let mut inspected = 0;
                    let ids = self.exact_posting(
                        scope_id,
                        name,
                        value,
                        max,
                        reserve_exact,
                        &mut inspected,
                    );
                    cache.record_inspected(inspected);
                    ids
                } else {
                    None
                }
            },
        )
    }

    fn exact_posting(
        &self,
        scope: ScopeId,
        name: &[u8],
        value: &[u8],
        max: usize,
        bounded: bool,
        inspected: &mut u64,
    ) -> Option<Vec<SeriesId>> {
        let name = std::str::from_utf8(name).ok()?;
        let mut ids = Vec::new();
        // Reserve the bounded scan's buffer once, only on its first match.
        // General lookups may have a very large cache allowance and grow lazily.
        let mut add = |id| {
            if ids.len() == max {
                return None;
            }
            if bounded && ids.is_empty() {
                ids.try_reserve_exact(max).ok()?;
            }
            ids.push(id);
            Some(())
        };
        let slots = &self.store.slots;
        let dense = DenseSlotsIter::new(slots);
        let sparse = slots.overflow.iter();
        for (id, slot) in dense.chain(sparse) {
            *inspected += 1;
            // An earlier origin can shadow a frozen ID. Count it only in
            // the overlay below, before enforcing the posting size limit.
            if slot.scope_id == scope
                && !self.delta.contains_key(&id)
                && self
                    .store
                    .arena
                    .label_value(slot.slab_idx(), slot.offset(), slot.len(), name)
                    .is_some_and(|found| found.as_bytes() == value)
            {
                add(id)?;
            }
        }
        for (&id, def) in self.delta.iter() {
            *inspected += 1;
            if def.scope_id == scope
                && def
                    .pairs()
                    .any(|(key, text)| key == name && text.as_bytes() == value)
            {
                add(id)?;
            }
        }
        if !self.delta.is_empty() || !slots.overflow.is_empty() {
            ids.sort_unstable();
            ids.dedup();
        }
        Some(ids)
    }

    pub fn label_index_stats(&self) -> LabelIndexStats {
        self.label_index.stats()
    }

    pub fn label_index_demoted(&self) -> bool {
        self.label_index.is_demoted()
    }

    /// Pin a sealed generation without blocking a writer. Build its optional
    /// acceleration page outside all storage locks.
    pub fn label_page_plan(&self) -> Option<crate::label_index::LabelPagePlan> {
        self.label_index.page_plan()
    }

    /// Adjust only the next rollover. Never change an assigned ordinal.
    pub fn tune_label_generation(&self, tablet_share: usize) {
        self.label_index.tune_generation(tablet_share);
    }

    /// Adjust the next rollover and assign a deterministic per-tablet stagger
    /// phase applied once on generation 2 (leaving generation 1 full-sized).
    pub fn tune_label_generation_for_tablet(&self, tablet_share: usize, tablet_id: TabletId) {
        self.label_index
            .tune_generation_for_tablet(tablet_share, tablet_id.0);
    }

    /// Candidate for the pool's existing out-of-lock scratch page trimming.
    pub fn label_page_to_trim(&self) -> Option<hourwing_faultfs::PageFile> {
        self.label_index.page_to_trim()
    }

    /// Collect touched label page files matching `min_idle`; when `all_images`
    /// is true, visits every paged label image in this directory.
    pub fn label_pages_to_trim_matching(
        &self,
        min_idle: Option<std::time::Duration>,
        all_images: bool,
        out: &mut Vec<hourwing_faultfs::PageFile>,
    ) {
        self.label_index
            .pages_to_trim_matching(min_idle, all_images, out);
    }

    /// Iterates all definitions in strictly ascending `SeriesId` order.
    pub fn all_defs(&self) -> impl Iterator<Item = SeriesDef> + '_ {
        SortedCompactDefsIter::new(&self.store.slots, &self.store.arena, &self.delta)
    }

    /// Captures an O(1) immutable snapshot of `SeriesId -> SeriesDef` entries without retaining
    /// references to the directory's mutable write-path alias index.
    pub fn definitions_snapshot(&self) -> SeriesDefinitionsSnapshot {
        SeriesDefinitionsSnapshot {
            store: Arc::clone(&self.store),
            delta: self.delta.clone(),
        }
    }
}

/// Immutable O(1) CoW snapshot of a [`ReplicaSeriesDirectory`]'s `SeriesId -> SeriesDef` map.
/// Slot-caching cursor for verifying sorted batches of `SeriesId`s under a single `ScopeId`.
pub struct KnownSeriesVerifier<'a> {
    dir: &'a ReplicaSeriesDirectory,
    scope_id: ScopeId,
    slot_start: u16,
    quick: &'a [SlotQuickMeta],
    slot_len: usize,
    has_delta: bool,
    cached_slot_idx: usize,
    cached_prefix: usize,
    cached_tail: &'a [CompactSeriesSlot],
}

impl KnownSeriesVerifier<'_> {
    #[inline]
    pub fn verify(&mut self, series_id: SeriesId) -> Result<()> {
        let slot_idx = usize::from(series_id.slot().0.wrapping_sub(self.slot_start));
        let local = series_id.local();
        if let Some(&q) = self.quick.get(slot_idx) {
            if local != 0 && local <= u64::from(q.dense_len) && q.uniform_scope == self.scope_id.0 {
                #[cfg(test)]
                SLOT_CHECKS.with(|calls| calls.set(calls.get() + 1));
                return Ok(());
            }
        }
        if !self.has_delta
            && local != 0
            && local <= SeriesId::MAX_LOCAL_ID
            && slot_idx < self.slot_len
        {
            if slot_idx != self.cached_slot_idx {
                let (prefix, tail) = self.dir.store.slots.by_slot[slot_idx].tail_slice();
                self.cached_slot_idx = slot_idx;
                self.cached_prefix = prefix;
                self.cached_tail = tail;
            }
            if let Ok(local_idx) = usize::try_from(local - 1) {
                if local_idx >= self.cached_prefix {
                    if let Some(slot) = self.cached_tail.get(local_idx - self.cached_prefix) {
                        if slot.is_present() {
                            #[cfg(test)]
                            SLOT_CHECKS.with(|calls| calls.set(calls.get() + 1));
                            return if slot.scope_id == self.scope_id {
                                Ok(())
                            } else {
                                Err(ContractError::SeriesDefinitionConflict {
                                    series_id,
                                    reason: "sample scope_id does not match registered SeriesDef.scope_id",
                                })
                            };
                        }
                    }
                }
            }
        }
        self.dir.verify_known_series(self.scope_id, series_id)
    }
}

#[derive(Clone, Debug)]
pub struct SeriesDefinitionsSnapshot {
    store: Arc<CompactSeriesStore>,
    delta: DeltaDefinitionsMap,
}

impl SeriesDefinitionsSnapshot {
    #[inline]
    pub fn contains_series(&self, series_id: SeriesId) -> bool {
        if !self.delta.is_empty() && self.delta.contains_key(&series_id) {
            return true;
        }
        self.store.slots.lookup(series_id, Column::point).is_some()
    }

    pub fn get(&self, series_id: SeriesId) -> Option<SeriesDef> {
        if !self.delta.is_empty() {
            if let Some(d) = self.delta.get(&series_id) {
                return Some(d.decode(series_id));
            }
        }
        let slot = self.store.slots.lookup(series_id, Column::point)?;
        Some(self.store.decode_def(series_id, slot))
    }

    pub fn all_defs(&self) -> impl Iterator<Item = SeriesDef> + '_ {
        SortedCompactDefsIter::new(&self.store.slots, &self.store.arena, &self.delta)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arena_covers_full_width_pairs_and_disjoint_flag_bits() {
        let length = MAX_SERIES_LABELS as u32 * (2 * 16_384 + 2);
        let offset = PackedArena::SHARED | (PackedArena::SLAB_BYTES as u32 - 1);
        for flag in [false, true] {
            for index in [0, (1 << 20) - 1, 1 << 20, 100_000_000, ARENA_MAX_SLAB] {
                for (at, bytes) in [
                    (offset, 1),
                    (ARENA_MAX_OFFSET, 0),
                    (1, 65_535),
                    (0, 65_536),
                    (0, length),
                    (0, 32 << 20),
                    (0, ARENA_MAX_LEN),
                ] {
                    let meta = pack_arena_meta(index, at, bytes, flag).unwrap();
                    assert_eq!(unpack_slab_idx(meta), index);
                    assert_eq!(unpack_offset(meta), at);
                    assert_eq!(unpack_len(meta), bytes);
                    assert_eq!(meta & ARENA_FLAG_BIT != 0, flag);
                }
            }
        }
        assert!(pack_arena_meta(ARENA_MAX_SLAB + 1, 0, 0, false).is_none());
        assert!(pack_arena_meta(0, ARENA_MAX_OFFSET + 1, 0, false).is_none());
        assert!(pack_arena_meta(0, 1, 65_536, true).is_none());
        assert!(pack_arena_meta(0, 0, ARENA_MAX_LEN + 1, false).is_none());
        assert!(PackedArena::check_key_size(ARENA_MAX_LEN as usize).is_ok());
        assert!(PackedArena::check_key_size(ARENA_MAX_LEN as usize + 1).is_err());
    }

    #[test]
    fn validated_ids_consume_one_record_and_reject_invalid_unmaterialized_labels() {
        let mut definition = SeriesDef::new(
            ScopeId(u32::MAX),
            SeriesId::encode(SlotId(37), 99).unwrap(),
            sample_labels("occupancy", "東京"),
            OriginSeq::new(Epoch(u64::MAX), TabletSeq(u64::MAX), u32::MAX),
        )
        .unwrap();
        let mut bytes = Vec::new();
        definition.encode(&mut bytes);
        let size = bytes.len();
        for end in 0..size {
            assert!(SeriesDef::read_validated_id(&mut Reader::new(&bytes[..end])).is_err());
        }
        bytes.extend_from_within(..);
        let mut reader = Reader::new(&bytes);
        assert_eq!(
            SeriesDef::read_validated_id(&mut reader).unwrap(),
            definition.series_id
        );
        assert_eq!(reader.pos(), size);
        assert_eq!(SeriesDef::decode(&mut reader).unwrap(), definition);
        assert!(reader.is_empty());
        bytes[size - 1] = 0xff;
        assert!(SeriesDef::read_validated_id(&mut Reader::new(&bytes)).is_err());
        let invalid = |row: &SeriesDef| {
            let mut encoded = Vec::new();
            row.encode(&mut encoded);
            assert!(SeriesDef::read_validated_id(&mut Reader::new(&encoded)).is_err());
            assert!(SeriesDef::decode(&mut Reader::new(&encoded)).is_err());
        };
        definition.canonical_labels.reverse();
        invalid(&definition);
        definition.canonical_labels[1].name = definition.canonical_labels[0].name.clone();
        invalid(&definition);
        definition.canonical_labels.truncate(1);
        definition.canonical_labels[0].value.clear();
        invalid(&definition);
        definition.canonical_labels.clear();
        invalid(&definition);
        definition.canonical_labels = sample_labels("valid", "value");
        definition.series_id = SeriesId(0);
        invalid(&definition);
    }

    #[test]
    fn packed_and_structured_definitions_obey_the_wal_label_limit() {
        let labels: Vec<_> = (0..=512)
            .map(|label| CanonicalLabel::new(format!("key{label:03}"), "v").unwrap())
            .collect();
        let define = |labels: &[CanonicalLabel]| {
            SeriesDef::new(
                ScopeId(2),
                SeriesId::encode(SlotId(0), 1).unwrap(),
                labels.to_vec(),
                OriginSeq::ZERO,
            )
        };
        let valid = &labels[..512];
        let definition = define(valid).unwrap();
        let mut bytes = Vec::new();
        definition.encode(&mut bytes);
        assert_eq!(
            SeriesDef::decode(&mut Reader::new(&bytes)).unwrap(),
            definition
        );
        assert_eq!(
            decode_packed_canonical_labels(&encode_canonical_label_bytes(valid)).unwrap(),
            valid
        );
        assert!(define(&labels).is_err());
        assert_eq!(
            SeriesDef::read_validated_id(&mut Reader::new(&bytes)).unwrap(),
            definition.series_id
        );
        let mut oversized = definition;
        oversized.canonical_labels = labels.clone();
        let mut wire = Vec::new();
        oversized.encode(&mut wire);
        assert!(SeriesDef::read_validated_id(&mut Reader::new(&wire)).is_err());
        assert!(decode_packed_canonical_labels(&encode_canonical_label_bytes(&labels)).is_err());
    }

    fn sample_labels(metric: &str, host: &str) -> Vec<CanonicalLabel> {
        vec![
            CanonicalLabel::new("__name__", metric).expect("label"),
            CanonicalLabel::new("host", host).expect("label"),
        ]
    }

    fn cold_definition(local: u64, scope: u32, host: &str) -> SeriesDef {
        SeriesDef {
            series_id: SeriesId::encode(SlotId(3), local).unwrap(),
            scope_id: ScopeId(scope),
            canonical_labels: sample_labels("cpu_total", host),
            first_origin: OriginSeq::new(Epoch(1), TabletSeq(local), 0),
        }
    }

    fn exact_label<'a>(name: &'a [u8], value: &'a [u8]) -> LabelTerm<'a> {
        LabelTerm::Require {
            name,
            values: crate::ValueSelector::Exact(value),
        }
    }

    fn write_pages(plan: IdentityPagePlan) -> PreparedIdentityPages {
        use hourwing_faultfs::{Fs, RealFs};
        let writer = RealFs::default()
            .page_writer(&std::env::temp_dir())
            .unwrap()
            .unwrap();
        plan.prepare(writer).unwrap()
    }

    #[test]
    fn shared_definition_install_distinguishes_new_high_holes_and_corrections() {
        let slots = SlotRange::new(1, 8).unwrap();
        let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        for id in 1..=128 {
            let def = cold_definition(id, 1, &format!("h{id}"));
            Arc::make_mut(&mut directory).apply_series_def(def).unwrap();
        }
        let pages = write_pages(directory.page_plan(1).unwrap());
        assert!(pages.install(&mut directory, None));
        let pinned = directory.clone();
        let high = cold_definition(50_000, 1, "new-high");
        SLOT_CHECKS.with(|calls| calls.set(0));
        assert_eq!(
            directory.apply_shared_definition(&high).unwrap(),
            DefinitionChange::Appended
        );
        assert_eq!(SLOT_CHECKS.with(std::cell::Cell::get), 0);
        let hole = cold_definition(8_000, 2, "in-gap");
        assert_eq!(
            directory.apply_shared_definition(&hole).unwrap(),
            DefinitionChange::Backfilled
        );
        assert_eq!(directory.max_local_by_slot()[&SlotId(3)], 50_000);
        assert!(!pinned.contains_series(high.series_id));
        assert!(!pinned.contains_series(hole.series_id));
        let prior = directory.clone();
        for def in [&high, &hole, &cold_definition(88, 1, "h88")] {
            assert_eq!(
                directory.apply_shared_definition(def).unwrap(),
                DefinitionChange::Unchanged
            );
            for conflict in [
                cold_definition(def.series_id.local(), def.scope_id.0, "other"),
                cold_definition(def.series_id.local(), 42, "other"),
            ] {
                assert!(matches!(
                    directory.apply_shared_definition(&conflict),
                    Err(ContractError::SeriesDefinitionConflict { .. })
                ));
            }
        }
        assert!(Arc::ptr_eq(&prior, &directory));
        let mut earlier = hole.clone();
        earlier.first_origin = OriginSeq::new(Epoch(1), TabletSeq(17), 0);
        assert_eq!(
            directory.apply_shared_definition(&earlier).unwrap(),
            DefinitionChange::EarlierOrigin
        );
        assert_eq!(directory.get(hole.series_id), Some(earlier));
        assert_eq!(prior.get(hole.series_id), Some(hole));
        let alias = cold_definition(50_001, 1, "new-high");
        assert_eq!(
            directory.apply_shared_definition(&alias).unwrap(),
            DefinitionChange::Appended
        );
        assert!(directory.has_label_aliases());
        assert!(!prior.has_label_aliases());
        assert_eq!(directory.get(high.series_id), Some(high));
        assert_eq!(directory.get(alias.series_id), Some(alias));
        let before = directory.clone();
        let mut invalid = cold_definition(50_002, 1, "invalid");
        invalid.canonical_labels.reverse();
        assert!(directory.apply_shared_definition(&invalid).is_err());
        assert!(Arc::ptr_eq(&before, &directory));
        assert_eq!(directory.max_local_by_slot()[&SlotId(3)], 50_001);
    }

    #[test]
    fn identity_pages_round_trip_deltas_sparse_rows_and_pinned_generations() {
        let slots = SlotRange::new(1, 8).unwrap();
        let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        let mut allocator = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let mut expected = Vec::new();
        for id in 1..=5000 {
            let row = cold_definition(id, u32::MAX, &format!("host-{id:06}-{}", "x".repeat(64)));
            Arc::make_mut(&mut directory)
                .apply_series_def(row.clone())
                .unwrap();
            Arc::make_mut(&mut allocator)
                .restore_existing_ref(&row)
                .unwrap();
            expected.push(row);
        }
        let before = directory.definitions_snapshot();
        let index = write_pages(directory.page_plan(1000).unwrap());
        let lookup = write_pages(allocator.page_plan(1000).unwrap());
        let pin = directory.clone();
        let extra = cold_definition(5002, 8, "received-while-building");
        Arc::make_mut(&mut directory)
            .apply_series_def(extra.clone())
            .unwrap();
        Arc::make_mut(&mut allocator)
            .restore_existing_ref(&extra)
            .unwrap();
        let with_delta = directory.clone();
        assert!(index.install(&mut directory, Some(&mut allocator)));
        assert_eq!(pin.paged_identities(), 0);
        assert_eq!(with_delta.paged_identities(), 0);
        assert!(!pin.contains_series(extra.series_id));
        assert_eq!(with_delta.get(extra.series_id).as_ref(), Some(&extra));
        assert_eq!(
            directory.identity_mutation_bytes(),
            with_delta.identity_mutation_bytes()
        );
        assert_eq!(directory, with_delta);
        drop((pin, with_delta));
        assert!(lookup.install(&mut directory, Some(&mut allocator)));
        drop((lookup, index));
        assert_eq!(directory.paged_identities(), 5000);
        assert_eq!(allocator.paged_identities(), 5000);
        assert_eq!(before.all_defs().collect::<Vec<_>>(), expected);
        expected.push(extra);
        let pinned = directory.definitions_snapshot();
        for id in 5003..=7200 {
            let row = cold_definition(id, 2, &format!("suffix-{id}"));
            Arc::make_mut(&mut directory)
                .apply_series_def(row.clone())
                .unwrap();
            Arc::make_mut(&mut allocator)
                .restore_existing_ref(&row)
                .unwrap();
            expected.push(row);
        }
        assert_eq!(pinned.all_defs().count(), 5001);
        drop(pinned);
        let sparse = cold_definition(500_000, 2, "sparse");
        let mut correction = expected[0].clone();
        correction.first_origin = OriginSeq::ZERO;
        expected[0] = correction.clone();
        for row in [&sparse, &correction] {
            Arc::make_mut(&mut directory)
                .apply_series_def(row.clone())
                .unwrap();
            Arc::make_mut(&mut allocator)
                .restore_existing_ref(row)
                .unwrap();
        }
        expected.push(sparse);
        Arc::make_mut(&mut directory).flush_fast_index_if_unique();
        Arc::make_mut(&mut allocator).flush_fast_index_if_unique();
        for plan in [
            directory.page_plan(1).unwrap(),
            allocator.page_plan(1).unwrap(),
        ] {
            assert!(write_pages(plan).install(&mut directory, Some(&mut allocator)));
        }
        assert_eq!(directory.all_defs().collect::<Vec<_>>(), expected);
        for row in &expected {
            assert_eq!(directory.get(row.series_id).as_ref(), Some(row));
            assert_eq!(
                allocator
                    .find_existing(row.scope_id, row.series_id.slot(), &row.canonical_labels)
                    .unwrap()
                    .as_ref(),
                Some(row)
            );
        }
        assert!(Arc::make_mut(&mut directory)
            .apply_series_def(cold_definition(1, 1, "conflict"))
            .is_err());
        let alias = SeriesDef {
            series_id: SeriesId::encode(SlotId(3), 5001).unwrap(),
            ..expected[4].clone()
        };
        Arc::make_mut(&mut directory)
            .apply_series_def(alias.clone())
            .unwrap();
        assert!(directory.has_label_aliases());
        Arc::make_mut(&mut allocator)
            .restore_existing_ref(&alias)
            .unwrap();
        assert_eq!(
            allocator
                .find_existing(alias.scope_id, SlotId(3), &alias.canonical_labels)
                .unwrap(),
            Some(alias)
        );
    }

    #[test]
    fn alias_index_can_page_while_the_definition_is_still_in_an_overlay() {
        let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(3), SlotRange::ALL));
        let first = cold_definition(1, 3, "first");
        let pending = cold_definition(2, 3, "pending");
        Arc::make_mut(&mut directory)
            .apply_series_def(first.clone())
            .unwrap();
        let pinned = directory.definitions_snapshot();
        Arc::make_mut(&mut directory)
            .apply_series_def(pending.clone())
            .unwrap();
        assert!(directory.delta.contains_key(&pending.series_id));
        assert!(write_pages(directory.page_plan(1).unwrap()).install(&mut directory, None));
        assert_eq!(pinned.get(first.series_id), Some(first));
        assert!(pinned.get(pending.series_id).is_none());
        Arc::make_mut(&mut directory).flush_fast_index_if_unique();
        assert_eq!(directory.get(pending.series_id).as_ref(), Some(&pending));
        Arc::make_mut(&mut directory)
            .apply_series_def(cold_definition(3, 3, "pending"))
            .unwrap();
        assert!(directory.has_label_aliases());
    }

    #[test]
    fn stale_page_plan_cannot_replace_another_branch_or_resurrect_a_demoted_primary() {
        let slots = SlotRange::new(1, 8).unwrap();
        let mut original = ReplicaSeriesDirectory::new(TabletId(1), slots);
        let mut allocator =
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap();
        let row = cold_definition(1, 3, "old");
        original.apply_series_def(row.clone()).unwrap();
        allocator.restore_existing(row).unwrap();
        let dir_plan = write_pages(original.page_plan(1).unwrap());
        let alloc_plan = write_pages(allocator.page_plan(1).unwrap());
        let mut replacement = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        let row = cold_definition(1, 3, "new");
        Arc::make_mut(&mut replacement)
            .apply_series_def(row.clone())
            .unwrap();
        assert!(!dir_plan.install(&mut replacement, None));
        assert!(!alloc_plan.install(&mut replacement, None));
        assert_eq!(replacement.get(row.series_id), Some(row));
    }

    #[test]
    fn frozen_lookup_verifies_all_packed_bytes_and_scope_for_colliding_fingerprints() {
        let slots = SlotRange::new(1, 8).unwrap();
        let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        let mut allocator = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let collision = u64::MAX;
        let rows = [
            cold_definition(1, 2, "a"),
            cold_definition(2, 2, "b"),
            cold_definition(3, 3, "a"),
        ];
        for row in &rows {
            let packed = encode_canonical_label_bytes(&row.canonical_labels);
            Arc::make_mut(&mut allocator).upsert_identity_and_def(
                collision,
                packed.as_slice(),
                row,
                true,
            );
        }
        let pages = write_pages(allocator.page_plan(1).unwrap());
        assert!(pages.install(&mut directory, Some(&mut allocator)));
        drop(pages);
        for row in &rows {
            let packed = encode_canonical_label_bytes(&row.canonical_labels);
            assert_eq!(
                allocator
                    .lookup_packed_entry(collision, row.scope_id, &packed)
                    .unwrap()
                    .series_id,
                row.series_id
            );
        }
        assert!(allocator
            .lookup_packed_entry(collision, ScopeId(2), b"unrelated")
            .is_none());
    }

    #[test]
    fn narrow_exact_never_returns_a_prefix_or_filters_absent_labels() {
        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        let scope = ScopeId(1);
        for local in 1..=128 {
            dir.apply_series_def(cold_definition(local, 1, "many"))
                .unwrap();
        }
        assert_eq!(
            dir.narrow_exact_candidates(scope, "host", "many")
                .unwrap()
                .len(),
            128
        );
        dir.apply_series_def(cold_definition(129, 1, "many"))
            .unwrap();
        assert!(dir.narrow_exact_candidates(scope, "host", "many").is_none());
        assert!(dir.narrow_exact_candidates(scope, "unset", "").is_none());
        let one = cold_definition(130, 1, "only");
        dir.apply_series_def(one.clone()).unwrap();
        assert_eq!(
            dir.narrow_exact_candidates(scope, "host", "only").unwrap(),
            [one.series_id]
        );
        assert!(dir
            .narrow_exact_candidates(ScopeId(2), "host", "only")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn bounded_metric_eager_empty_and_shared_snapshot_candidates() {
        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        let scope = ScopeId(1);
        let first = cold_definition(2, 1, "old");
        let second = cold_definition(1, 1, "new");
        dir.apply_series_def(first.clone()).unwrap();
        for metric in ["", "unknown"] {
            let empty = dir.bounded_metric_candidates(scope, metric, 0).unwrap();
            assert!(empty.is_empty());
            assert_eq!(empty.capacity(), 0);
        }
        assert_eq!(dir.bounded_metric_candidates(scope, "cpu_total", 0), None);
        let one = dir
            .bounded_metric_candidates(scope, "cpu_total", 1)
            .unwrap();
        assert_eq!(one, [first.series_id]);
        assert_eq!(one.capacity(), 1);

        let old = dir.clone();
        dir.apply_series_def(second.clone()).unwrap();
        assert_eq!(old.bounded_metric_candidates(scope, "cpu_total", 1), None);
        let ids = old
            .bounded_metric_candidates(scope, "cpu_total", 2)
            .unwrap();
        assert_eq!(ids, [second.series_id, first.series_id]);
        let cut = ReadWatermark::new(Epoch(1), TabletSeq(2));
        assert!(!old.matches_metric_visible(second.series_id, scope, cut, "cpu_total"));
        assert!(dir.matches_metric_visible(second.series_id, scope, cut, "cpu_total"));
    }

    #[test]
    fn bounded_metric_cold_limit_never_caches_a_prefix_and_paged_misses_do_not_scan() {
        let budget = 16 << 10;
        let cache = Arc::new(LabelCache::new(budget));
        assert!(cache.resize(0, budget * 3 / 4));
        let mut dir = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        let scope = ScopeId(1);
        let read = |dir: &ReplicaSeriesDirectory, limit| {
            dir.bounded_metric_candidates(scope, "cpu_total", limit)
        };
        let mut expected = Vec::new();
        for n in 1..=5 {
            let row = cold_definition(n, 1, &format!("host-{n}"));
            expected.push(row.series_id);
            dir.apply_series_def(row).unwrap();
        }
        let other = cold_definition(6, 2, "other");
        dir.apply_series_def(other.clone()).unwrap();
        assert_eq!(cache.stats().demotions, 1);
        assert!(cache.resize(budget * 3 / 4, 0));
        assert_eq!(read(&dir, 3), None);
        let refused = cache.stats();
        assert_eq!((refused.inspected_definitions, refused.hot_bytes), (4, 0));
        assert_eq!((refused.misses, refused.scans), (1, 1));
        let full = read(&dir, 5).unwrap();
        assert_eq!(full, expected);
        assert!(full.capacity() <= 5);

        let mut old = Arc::new(dir.clone());
        assert!(write_pages(old.page_plan(1).unwrap()).install(&mut old, None));
        assert!(old.paged_identities() > 0);
        let warm = cache.stats();
        assert_eq!(read(&old, 4), None);
        let hit = read(&old, 5).unwrap();
        assert_eq!(hit, expected);
        assert!(hit.capacity() <= 5);
        assert_eq!(
            old.bounded_metric_candidates(ScopeId(2), "cpu_total", 1),
            None
        );
        let after = cache.stats();
        assert_eq!(after.hits - warm.hits, 2);
        assert_eq!(after.misses - warm.misses, 1);
        assert_eq!(after.inspected_definitions, warm.inspected_definitions);
        assert_eq!(after.hot_bytes, warm.hot_bytes);

        let added = cold_definition(7, 1, "new");
        dir.apply_series_def(added.clone()).unwrap();
        assert_eq!(read(&dir, 5), None);
        assert_eq!(read(&old, 5), Some(expected.clone()));
        expected.push(added.series_id);
        assert_eq!(read(&dir, 6), Some(expected));
        let terms = [vec![exact_label(b"__name__", b"cpu_total")]];
        assert_eq!(
            old.label_candidates(ScopeId(2), &terms),
            Some(vec![other.series_id])
        );
        let one = old
            .bounded_metric_candidates(ScopeId(2), "cpu_total", 1)
            .unwrap();
        assert_eq!(one, [other.series_id]);
        assert_eq!(one.capacity(), 1);
    }

    #[test]
    fn evicted_posting_refills_across_snapshots_then_forks_on_a_lower_alias() {
        let budget = 1 << 20;
        let cache = Arc::new(LabelCache::new(budget));
        let mut dir = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        // Each key fits alone. B evicts A, but two versions of A fit together.
        let stats = cache.stats();
        let limit = budget / 4 - stats.metric_filter_bytes - stats.label_filter_bytes;
        let a = "a".repeat(8192);
        let b = "b".repeat(limit - a.len() / 2);
        let first = cold_definition(2, 2, &a);
        let other = cold_definition(12000, 2, &b);
        // Demote the eager index, then release the reservation before any lookup.
        assert!(cache.resize(0, budget * 3 / 4));
        dir.apply_series_def_ref(&first).unwrap();
        assert!(cache.resize(budget * 3 / 4, 0));

        let read = |view: &ReplicaSeriesDirectory, host: &str, scan| {
            let ids = view.label_candidates_with_scan_check(
                first.scope_id,
                &[vec![exact_label(b"host", host.as_bytes())]],
                || scan,
            );
            assert!(cache.stats().hot_bytes <= limit);
            ids
        };
        let check_a = |view: &ReplicaSeriesDirectory, scan| {
            let expected: Vec<_> = view
                .all_defs()
                .filter(|def| def.scope_id == first.scope_id)
                .filter(|def| {
                    def.canonical_labels
                        .iter()
                        .any(|label| label.name == "host" && label.value == a)
                })
                .map(|def| def.series_id)
                .collect();
            assert_eq!(read(view, &a, scan), Some(expected));
        };
        check_a(&dir, true);
        let old = dir.clone();
        dir.apply_series_def_ref(&other).unwrap();
        check_a(&dir, false);
        assert_eq!(read(&dir, &b, true), Some(vec![other.series_id]));
        assert_eq!(cache.stats().evictions, 1);
        assert_eq!(read(&old, &a, false), None);
        assert_eq!(read(&dir, &a, false), None);

        // Only the new branch may scan. The pinned snapshot must hit its refill.
        check_a(&dir, true);
        check_a(&old, false);
        let alias = cold_definition(1, 2, &a);
        dir.apply_series_def_ref(&alias).unwrap();
        assert!(dir.has_label_aliases());
        assert_eq!(read(&dir, &a, false), None);
        check_a(&dir, true);
        check_a(&old, false);
        assert_eq!(
            read(&dir, &a, false),
            Some(vec![alias.series_id, first.series_id])
        );
    }

    #[test]
    fn generations_keep_old_views_and_durable_ids_across_backfill_and_replay() {
        use hourwing_faultfs::{Fs, RealFs};
        let new_directory = |rows| {
            let directory = ReplicaSeriesDirectory::with_label_cache(
                TabletId(1),
                SlotRange::new(0, 127).unwrap(),
                Some(Arc::new(LabelCache::new(4 << 20))),
            );
            directory.label_index.set_generation_rows(rows);
            Arc::new(directory)
        };
        let mut current = new_directory(2);
        let a = cold_definition(8, 2, "a");
        let another = cold_definition(9, 3, "a");
        let b = cold_definition(10, 2, "b");
        let alias = cold_definition(3, 2, "a");
        for def in [&a, &another] {
            current.apply_wal_definition(def, None).unwrap();
        }
        let pinned = current.clone();
        let terms = [vec![exact_label(b"host", b"a")]];
        let read = |dir: &ReplicaSeriesDirectory| {
            dir.label_candidates(ScopeId(2), &terms)
                .unwrap()
                .into_iter()
                .filter_map(|id| dir.get(id))
                .filter(|def| {
                    def.scope_id == ScopeId(2) && def.canonical_labels == a.canonical_labels
                })
                .collect::<Vec<_>>()
        };
        let before = pinned.label_candidates(ScopeId(2), &terms).unwrap();
        let mut discarded = current.clone();
        discarded
            .apply_shared_definition(&cold_definition(10, 2, "a"))
            .unwrap();
        drop(discarded);
        current.apply_shared_definition(&b).unwrap();
        assert_eq!(
            current.apply_shared_definition(&alias).unwrap(),
            DefinitionChange::Backfilled
        );
        // Retire both the original generation and the generation shared
        // with the discarded branch before correcting the original ID.
        while let Some(plan) = current.label_page_plan() {
            let file = RealFs::default()
                .page_writer(&std::env::temp_dir())
                .unwrap()
                .unwrap();
            assert!(plan.publish(file).unwrap());
        }
        assert_eq!(pinned.label_index_stats().paged_series, 4);
        let mut earlier = a.clone();
        earlier.first_origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        assert_eq!(
            current.apply_shared_definition(&earlier).unwrap(),
            DefinitionChange::EarlierOrigin
        );
        assert_eq!(
            current.apply_shared_definition(&a).unwrap(),
            DefinitionChange::Unchanged
        );
        assert_eq!(before, [a.series_id]);
        assert_eq!(read(&pinned), [a.clone()]);
        assert_eq!(pinned.get(b.series_id), None);
        assert!(current.has_label_aliases());
        assert_eq!(read(&current), [alias, earlier]);
        assert_eq!(current.get(b.series_id), Some(b));
        // Replay only committed definitions in durable ID order, with different
        // generation boundaries. No persisted definition depends on an ordinal.
        let mut replay = new_directory(1);
        for def in current.all_defs() {
            let mut bytes = Vec::new();
            def.encode(&mut bytes);
            let decoded = SeriesDef::decode(&mut Reader::new(&bytes)).unwrap();
            replay.apply_wal_definition(&decoded, None).unwrap();
        }
        assert!(current.all_defs().eq(replay.all_defs()));
        assert_eq!(replay.label_index_stats().paged_series, 0);
        assert_eq!(read(&current), read(&replay));
        assert_eq!(
            replay.label_candidates(ScopeId(3), &terms),
            Some(vec![another.series_id])
        );
    }

    #[test]
    fn window_bounds_cover_eager_and_cached_postings_without_filling_a_prefix() {
        let scope = ScopeId(2);
        let terms = [vec![exact_label(b"__name__", b"cpu_total")]];
        for eager in [true, false] {
            let cache = Arc::new(LabelCache::new(if eager { 4 << 20 } else { 32 << 10 }));
            let mut dir = ReplicaSeriesDirectory::with_label_cache(
                TabletId(1),
                SlotRange::new(0, 127).unwrap(),
                Some(cache.clone()),
            );
            dir.label_index.set_generation_rows(100);
            for i in 1..=400 {
                dir.apply_series_def(cold_definition(i, 2, &format!("host-{i:080}")))
                    .unwrap();
            }
            assert_eq!(cache.stats().demotions, u64::from(!eager));
            let narrow = || dir.label_candidates_for_window(scope, &terms, || 99);
            assert_eq!(narrow(), None);
            assert_eq!(cache.stats().hot_bytes, 0);
            if eager {
                assert_eq!(cache.stats().inspected_definitions, 0);
                assert_eq!(
                    dir.label_candidates_for_window(
                        scope,
                        &[vec![exact_label(
                            b"host",
                            format!("host-{:080}", 1).as_bytes()
                        )]],
                        || panic!("small posting counted the window")
                    ),
                    Some(vec![SeriesId::encode(SlotId(3), 1).unwrap()])
                );
            }
            let full: Vec<_> = dir.all_defs().map(|d| d.series_id).collect();
            assert_eq!(
                dir.label_candidates_for_window(scope, &terms, || 100),
                Some(full.clone())
            );
            let inspected = cache.stats().inspected_definitions;
            assert_eq!(narrow(), None);
            assert_eq!(cache.stats().inspected_definitions, inspected);
            assert_eq!(dir.label_candidates(scope, &terms), Some(full));
        }
    }

    #[test]
    fn cold_postings_isolate_aborted_branches_sparse_ids_and_old_snapshots() {
        let cache = Arc::new(LabelCache::new(4096));
        let mut dir = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        for local in 1..=40 {
            dir.apply_series_def(cold_definition(
                local,
                2,
                &format!("historical-pod-{local:064}"),
            ))
            .unwrap();
        }
        let sparse = cold_definition(12000, 2, "match");
        dir.apply_series_def(sparse.clone()).unwrap();
        dir.apply_series_def(cold_definition(41, 3, "match"))
            .unwrap();
        assert_eq!(cache.stats().demotions, 1);
        let query = || {
            vec![vec![
                exact_label(b"__name__", b"cpu_total"),
                exact_label(b"host", b"match"),
            ]]
        };
        let read = |directory: &ReplicaSeriesDirectory| {
            directory.label_candidates(ScopeId(2), &query()).unwrap()
        };
        assert_eq!(read(&dir), vec![sparse.series_id]);
        assert_eq!(read(&dir), vec![sparse.series_id]);
        assert_eq!(cache.stats().hits, 1);
        let pinned = dir.clone();
        let first_charge = cache.stats().hot_bytes;
        assert!(first_charge > 0);
        let mut discarded = dir.clone();
        discarded
            .apply_series_def(cold_definition(42, 2, "other"))
            .unwrap();
        assert_eq!(read(&discarded), vec![sparse.series_id]);
        assert_eq!(cache.stats().hot_bytes, first_charge * 2);
        drop(discarded);
        assert_eq!(cache.stats().hot_bytes, first_charge);
        let newest = cold_definition(42, 2, "match");
        dir.apply_series_def(newest.clone()).unwrap();
        assert_eq!(read(&dir), vec![newest.series_id, sparse.series_id]);
        assert_eq!(read(&pinned), vec![sparse.series_id]);
        assert_eq!(
            dir.label_candidates(ScopeId(3), &query()).unwrap(),
            vec![cold_definition(41, 3, "match").series_id]
        );
        let held = cache.stats().hot_bytes;
        drop(pinned);
        assert_eq!(cache.stats().hot_bytes, held - first_charge);
        dir.flush_fast_index_if_unique();
        assert_eq!(read(&dir), vec![newest.series_id, sparse.series_id]);
        assert!(cache.stats().evictions > 0);
        assert!(cache.stats().hot_bytes <= cache.stats().budget / 4);
        for local in 43..=100 {
            dir.apply_series_def(cold_definition(local, 2, "unrelated"))
                .unwrap();
            assert_eq!(cache.stats().hot_bytes, 0);
            assert_eq!(read(&dir), vec![newest.series_id, sparse.series_id]);
        }
        drop(dir);
        assert_eq!(cache.stats().hot_bytes, 0);
    }

    #[test]
    fn unrelated_appends_preserve_exact_postings_but_aliases_fork_only_their_branch() {
        let budget = 1 << 20;
        let cache = Arc::new(LabelCache::new(budget));
        let mut dir = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        // Force demotion before the first read, without depending on index sizes.
        assert!(cache.resize(0, budget * 3 / 4));
        let left = cold_definition(1, 2, "left");
        let right = cold_definition(2, 2, "right");
        dir.apply_series_def(left.clone()).unwrap();
        assert!(cache.resize(budget * 3 / 4, 0));
        dir.apply_series_def(right.clone()).unwrap();
        let read = |view: &ReplicaSeriesDirectory, value: &[u8], scan| {
            view.label_candidates_with_scan_check(
                ScopeId(2),
                &[vec![exact_label(b"host", value)]],
                || scan,
            )
        };
        let a = Some(vec![left.series_id]);
        let b = Some(vec![right.series_id]);
        assert_eq!(read(&dir, b"left", true), a);
        assert_eq!(read(&dir, b"right", true), b);
        let warm = cache.stats();
        assert!(warm.hot_bytes > 0);
        let pinned = dir.clone();
        dir.apply_series_def(cold_definition(3, 3, "left")).unwrap();
        for local in 4..=1024 {
            dir.apply_series_def(cold_definition(local, 2, &format!("other-{local}")))
                .unwrap();
            if local % 128 == 0 {
                // Even the time-pruned path can still use a complete hot posting.
                assert_eq!(read(&dir, b"left", false), a);
                assert_eq!(read(&dir, b"right", true), b);
            }
        }
        assert_eq!(
            cache.stats().inspected_definitions,
            warm.inspected_definitions
        );
        assert_eq!(cache.stats().hot_bytes, warm.hot_bytes);

        // A discarded branch and the live one assign the same sparse ID differently.
        let mut discarded = dir.clone();
        let high = cold_definition(12000, 2, "left");
        discarded.apply_series_def(high.clone()).unwrap();
        assert_eq!(read(&discarded, b"left", false), None);
        assert_eq!(
            read(&discarded, b"left", true),
            Some(vec![left.series_id, high.series_id])
        );
        dir.apply_series_def(cold_definition(12000, 2, "right"))
            .unwrap();
        assert_eq!(
            read(&dir, b"right", true),
            Some(vec![right.series_id, high.series_id])
        );
        // Refilling the invalidated most recent key must not evict the surviving one.
        assert_eq!(read(&dir, b"left", false), a);
        let low = cold_definition(1025, 2, "left");
        dir.apply_series_def(low.clone()).unwrap();
        assert_eq!(
            read(&dir, b"left", true),
            Some(vec![left.series_id, low.series_id])
        );
        assert_eq!(read(&pinned, b"left", false), a);
        assert_eq!(read(&pinned, b"right", false), b);
    }

    #[test]
    fn old_label_miss_skips_cold_scans_until_the_tablet_publishes_a_match() {
        let budget = 1 << 20;
        let cache = Arc::new(LabelCache::new(budget));
        assert!(cache.resize(0, budget * 3 / 4));
        let mut directories = (1..=32)
            .map(|tablet| {
                let mut directory = ReplicaSeriesDirectory::with_label_cache(
                    TabletId(tablet),
                    SlotRange::new(0, 127).unwrap(),
                    Some(cache.clone()),
                );
                let mut row = cold_definition(1, 3, "common");
                row.canonical_labels.truncate(1);
                assert_eq!(row.canonical_labels[0].name, "__name__");
                directory.apply_series_def(row).unwrap();
                directory
            })
            .collect::<Vec<_>>();
        assert_eq!(cache.stats().demotions, 32);
        assert!(cache.resize(budget * 3 / 4, 0));
        let query = || vec![vec![exact_label(b"host", b"needle")]];
        let scope = ScopeId(3);
        for directory in &directories {
            assert_eq!(
                directory
                    .label_candidates_with_scan_check(scope, &query(), || panic!("miss scanned")),
                Some(Vec::new())
            );
        }
        let baseline = cache.stats();
        assert_eq!(baseline.label_rejects, 32);
        assert_eq!(baseline.inspected_definitions, 0);
        let before = directories[0].clone();
        let needle = cold_definition(2, 3, "needle");
        directories[0].apply_series_def(needle.clone()).unwrap();
        let mut scans = 0;
        for (index, directory) in directories.iter().enumerate() {
            let result = directory.label_candidates_with_scan_check(scope, &query(), || {
                scans += 1;
                true
            });
            let expected = if index == 0 {
                vec![needle.series_id]
            } else {
                vec![]
            };
            assert_eq!(result, Some(expected));
        }
        let filled = cache.stats();
        assert_eq!(scans + filled.label_rejects - baseline.label_rejects, 32);
        assert_eq!(filled.inspected_definitions, scans + 1);
        assert_eq!(
            directories[0].label_candidates(scope, &query()),
            Some(vec![needle.series_id])
        );
        assert_eq!(
            cache.stats().inspected_definitions,
            filled.inspected_definitions
        );
        assert_eq!(before.label_candidates(scope, &query()), Some(Vec::new()));
        assert_eq!(
            directories[0].label_candidates(ScopeId(4), &query()),
            Some(Vec::new())
        );
        let mut discarded = directories[1].clone();
        discarded.apply_series_def(needle.clone()).unwrap();
        drop(discarded);
        assert_eq!(
            directories[1].label_candidates(scope, &query()),
            Some(Vec::new())
        );
        directories[1].apply_series_def(needle.clone()).unwrap();
        assert_eq!(
            directories[1].label_candidates(scope, &query()),
            Some(vec![needle.series_id])
        );
        let stats = cache.stats();
        assert!(
            stats.eager_bytes
                + stats.metric_filter_bytes
                + stats.label_filter_bytes
                + stats.hot_bytes
                <= budget
        );
    }

    #[test]
    fn demoted_index_rejects_unknown_metrics_without_scanning_history() {
        let cache = Arc::new(LabelCache::new(8192));
        let mut directory = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        let scope = ScopeId(2);
        for local in 1..=128 {
            // Distinct host labels force demotion even when repeated
            // values fit in the packed postings representation.
            let host = if local == 1 {
                "common".to_owned()
            } else {
                format!("host-{local:064}")
            };
            directory
                .apply_series_def(cold_definition(local, scope.0, &host))
                .unwrap();
        }
        assert_eq!(cache.stats().demotions, 1);
        let before = cache.stats();
        let mut scans = 0;
        let mut skipped = None;
        for index in 0..64 {
            let metric = format!("missing_{index}");
            let candidates = directory.label_candidates_with_scan_check(
                scope,
                &[vec![
                    exact_label(b"__name__", metric.as_bytes()),
                    exact_label(b"host", b"common"),
                ]],
                || {
                    scans += 1;
                    false
                },
            );
            if candidates == Some(Vec::new()) {
                skipped = Some(metric);
            }
        }
        let after = cache.stats();
        assert_eq!(after.metric_rejects + scans, 64);
        assert_eq!(after.metric_filter_bytes, before.metric_filter_bytes);
        assert_eq!(after.hot_bytes, 0);
        let metric = skipped.expect("some negative lookups should skip the fallback");
        let query = || vec![exact_label(b"__name__", metric.as_bytes())];
        assert!(directory
            .label_candidates(
                scope,
                &[query(), vec![exact_label(b"__name__", b"cpu_total")],]
            )
            .is_none());
        let mut added = cold_definition(129, scope.0, "unique");
        added.canonical_labels = sample_labels(&metric, "unique");
        directory.apply_series_def(added.clone()).unwrap();
        assert_eq!(
            directory.label_candidates(scope, &[query()]),
            Some(vec![added.series_id])
        );
        assert_eq!(cache.stats().metric_rejects, after.metric_rejects);
    }

    #[test]
    fn cold_posting_counts_shadowed_dense_and_sparse_ids_once_at_the_limit() {
        // The hot quarter holds the key "host=x" and exactly two IDs.
        let cache = Arc::new(LabelCache::new(4 * (256 + 5 + 2 * size_of::<SeriesId>())));
        let mut dir = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        let rows = [cold_definition(1, 1, "x"), cold_definition(1 << 31, 1, "x")];
        for def in &rows {
            dir.apply_series_def(def.clone()).unwrap();
        }
        let pinned = dir.clone();
        for def in &rows {
            let mut earlier = def.clone();
            earlier.first_origin = OriginSeq::ZERO;
            dir.apply_series_def(earlier).unwrap();
        }
        assert_eq!(dir.delta.len(), 2);
        let terms = [vec![exact_label(b"host", b"x")]];
        let read = |dir: &ReplicaSeriesDirectory| dir.label_candidates(ScopeId(1), &terms);
        let expected = Some(vec![rows[0].series_id, rows[1].series_id]);
        assert_eq!(read(&dir), expected);
        assert_eq!(read(&pinned), expected);
        assert_eq!(cache.stats().hits, 1);
        dir.apply_series_def(cold_definition(2, 1, "x")).unwrap();
        assert_eq!(read(&dir), None);
        assert_eq!(read(&pinned), expected);
    }

    #[test]
    fn cold_postings_never_truncate_or_narrow_a_disjunction() {
        let cache = Arc::new(LabelCache::new(2048));
        let mut dir = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        for local in 1..=64 {
            dir.apply_series_def(cold_definition(local, 1, "popular"))
                .unwrap();
        }
        let scope = ScopeId(1);
        assert!(dir
            .label_candidates(scope, &[vec![exact_label(b"host", b"popular")]])
            .is_none());
        assert!(dir
            .label_candidates(
                scope,
                &[
                    vec![exact_label(b"host", b"other")],
                    vec![exact_label(b"host", b"popular")]
                ]
            )
            .is_none());
        assert!(dir
            .label_candidates(
                scope,
                &[vec![LabelTerm::Exclude {
                    name: b"host",
                    value: b"other"
                }]]
            )
            .is_none());
        assert_eq!(cache.stats().scans, 3);
        assert_eq!(cache.stats().hot_bytes, 0);
        assert_eq!(
            dir.label_candidates(scope, &[vec![exact_label(b"host", b"other")]]),
            Some(vec![])
        );
        dir.apply_series_def(cold_definition(65, 1, "other"))
            .unwrap();
        assert_eq!(
            dir.label_candidates(scope, &[vec![exact_label(b"host", b"other")]]),
            Some(vec![cold_definition(65, 1, "other").series_id])
        );
    }

    #[test]
    fn label_memory_is_shared_by_tablets_and_released_with_last_pinned_copy() {
        let cache = Arc::new(LabelCache::new(8192));
        let build = |tablet| {
            ReplicaSeriesDirectory::with_label_cache(
                TabletId(tablet),
                SlotRange::new(0, 127).unwrap(),
                Some(cache.clone()),
            )
        };
        let mut first = build(1);
        for local in 1..=20 {
            first
                .apply_series_def(cold_definition(local, 1, "a"))
                .unwrap();
        }
        let before = cache.stats().eager_bytes;
        assert!(before > 0);
        let pinned = first.clone();
        drop(first);
        let mut second = build(2);
        for local in 1..=20 {
            second
                .apply_series_def(cold_definition(local, 1, "b"))
                .unwrap();
        }
        assert!(cache.stats().eager_bytes <= 6144);
        drop(second);
        assert_eq!(cache.stats().eager_bytes, before);
        drop(pinned);
        assert_eq!(cache.stats().eager_bytes, 0);
    }

    #[test]
    fn staged_series_indexes_share_roots_and_preserve_old_snapshot() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<PrimarySeriesAllocator>();
        assert_send_sync::<ReplicaSeriesDirectory>();

        let tablet = TabletId(1);
        let slots = SlotRange::new(0, 127).unwrap();
        let slot = SlotId(5);
        let scope = ScopeId(2);
        let origin = OriginSeq::new(Epoch(2), TabletSeq(10), 0);
        let older = OriginSeq::new(Epoch(1), TabletSeq(5), 0);
        let mut allocator =
            PrimarySeriesAllocator::from_max_local_ids(tablet, slots, &BTreeMap::new()).unwrap();
        let mut directory = ReplicaSeriesDirectory::new(tablet, slots);
        for local in (1..=256).rev() {
            let id = SeriesId::encode(slot, local).unwrap();
            let def =
                SeriesDef::new(scope, id, sample_labels("up", &local.to_string()), origin).unwrap();
            allocator.restore_existing(def.clone()).unwrap();
            directory.apply_series_def(def).unwrap();
        }

        let mut staged_allocator = allocator.clone();
        let mut staged_directory = directory.clone();
        assert!(Arc::ptr_eq(&allocator.flat, &staged_allocator.flat));
        assert!(Arc::ptr_eq(&directory.store, &staged_directory.store));
        assert!(Arc::ptr_eq(
            &directory.fast_identities,
            &staged_directory.fast_identities
        ));

        let corrected_id = SeriesId::encode(slot, 128).unwrap();
        let original = directory.get(corrected_id).unwrap();
        staged_directory.apply_series_def(original.clone()).unwrap();
        staged_allocator.restore_existing(original.clone()).unwrap();
        assert!(Arc::ptr_eq(&directory.store, &staged_directory.store));
        assert!(Arc::ptr_eq(&allocator.flat, &staged_allocator.flat));
        assert!(staged_directory.delta.is_empty());
        assert!(staged_allocator.pending.by_id.is_empty());

        let mut correction = original.clone();
        correction.first_origin = older;
        staged_directory
            .apply_series_def(correction.clone())
            .unwrap();
        staged_allocator.restore_existing(correction).unwrap();
        assert_eq!(directory.get(corrected_id).unwrap().first_origin, origin);
        assert_eq!(allocator.get(corrected_id).unwrap().first_origin, origin);
        assert_eq!(
            staged_directory.get(corrected_id).unwrap().first_origin,
            older
        );
        assert_eq!(
            staged_allocator.get(corrected_id).unwrap().first_origin,
            older
        );

        let (new_def, fresh) = staged_allocator
            .get_or_allocate(scope, slot, sample_labels("up", "new"), origin)
            .unwrap();
        assert!(fresh);
        assert_eq!(new_def.series_id.local(), 257);
        let new_id = new_def.series_id;
        staged_directory.apply_series_def(new_def).unwrap();
        assert!(allocator.get(new_id).is_none());
        assert!(directory.get(new_id).is_none());
        let unchanged_id = SeriesId::encode(slot, 129).unwrap();
        assert_eq!(
            allocator.get(unchanged_id).unwrap(),
            staged_allocator.get(unchanged_id).unwrap()
        );
        assert_eq!(
            directory.get(unchanged_id).unwrap(),
            staged_directory.get(unchanged_id).unwrap()
        );
        assert!(Arc::ptr_eq(&directory.store, &staged_directory.store));
        assert!(Arc::ptr_eq(&allocator.flat, &staged_allocator.flat));
        assert!(staged_directory
            .all_defs()
            .map(|def| def.series_id.local())
            .eq(1..=257));
        assert_eq!(staged_directory.len(), 257);

        // Once original snapshots drop, flushing drains staged deltas into compact stores.
        drop(allocator);
        drop(directory);
        staged_allocator.flush_fast_index_if_unique();
        staged_directory.flush_fast_index_if_unique();
        assert!(staged_allocator.pending.identities.is_empty());
        assert!(staged_allocator.pending.by_id.is_empty());
        assert!(staged_directory.delta.is_empty());
        assert!(staged_directory.delta_identities.is_empty());
        assert_eq!(
            staged_directory.get(corrected_id).unwrap().first_origin,
            older
        );
        assert_eq!(
            staged_allocator.get(corrected_id).unwrap().first_origin,
            older
        );
        assert!(staged_directory
            .all_defs()
            .map(|def| def.series_id.local())
            .eq(1..=257));
    }

    #[test]
    fn clean_handoff_skips_cold_pages_but_a_lower_cut_checks_corrections() {
        let slots = SlotRange::new(1, 8).unwrap();
        let mut directory = Arc::new(ReplicaSeriesDirectory::new(TabletId(1), slots));
        for id in 1..=32 {
            Arc::make_mut(&mut directory)
                .apply_series_def(cold_definition(id, 2, &format!("h{id}")))
                .unwrap();
        }
        let image = write_pages(directory.page_plan(1).unwrap());
        assert!(image.install(&mut directory, None));
        drop(image);
        let live = Arc::get_mut(&mut directory).unwrap();
        assert!(!live.has_definition_after(TabletSeq(32)));
        assert!(live.unpin_identity_pages().is_none());
        assert!(live.has_definition_after(TabletSeq(31)));
        // §4A cold short-read path reads 32 B slots via positional copy_at
        // without pinning the entire directory mapping.
        assert!(live.unpin_identity_pages().is_none());

        let pinned = directory.clone();
        let mut corrected = cold_definition(32, 2, "h32");
        corrected.first_origin = OriginSeq::new(Epoch(1), TabletSeq(10), 1);
        Arc::make_mut(&mut directory)
            .apply_series_def(corrected)
            .unwrap();
        assert!(pinned.has_definition_after(TabletSeq(31)));
        assert!(!directory.has_definition_after(TabletSeq(31)));
        let mut late = cold_definition(1 << 31, 2, "sparse");
        late.first_origin = OriginSeq::new(Epoch(2), TabletSeq(99), 0);
        Arc::make_mut(&mut directory)
            .apply_series_def(late)
            .unwrap();
        assert!(directory.has_definition_after(TabletSeq(98)));
        assert!(!directory.has_definition_after(TabletSeq(99)));
        assert!(!pinned.has_definition_after(TabletSeq(98)));
    }

    #[test]
    fn retained_prefix_uses_the_visible_origin_even_for_staged_overrides() {
        let mut directory =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 63).unwrap());
        let mut original = cold_definition(1, 1, "a");
        original.first_origin = OriginSeq::new(Epoch(1), TabletSeq(40), 0);
        directory.apply_series_def(original).unwrap();
        let pinned = directory.clone();
        directory
            .apply_series_def(cold_definition(1, 1, "a"))
            .unwrap();
        directory
            .apply_series_def(cold_definition(2, 1, "b"))
            .unwrap();
        directory
            .apply_series_def(cold_definition(1 << 31, 1, "c"))
            .unwrap();
        for snapshot in [&directory, &pinned] {
            for cut in [0, 1, 2, 39, 40, 1 << 31] {
                assert_eq!(
                    snapshot.has_definition_after(TabletSeq(cut)),
                    snapshot
                        .all_defs()
                        .any(|def| def.first_origin.tablet_seq > cut)
                );
            }
        }
        drop(pinned);
        directory.flush_fast_index_if_unique();
        assert!(directory.has_definition_after(TabletSeq(40)));
        assert!(!directory.has_definition_after(TabletSeq(1 << 31)));
    }

    #[test]
    fn restoring_registered_zero_preserves_the_earliest_origin_in_either_order() {
        let slots = SlotRange::new(0, 63).unwrap();
        let id = SeriesId::encode(SlotId(1), 1).unwrap();
        let zero =
            SeriesDef::new(ScopeId(2), id, sample_labels("up", "n1"), OriginSeq::ZERO).unwrap();
        let later = SeriesDef {
            first_origin: OriginSeq::new(Epoch(1), TabletSeq::FIRST, 0),
            ..zero.clone()
        };
        for definitions in [[&zero, &later], [&later, &zero]] {
            let mut allocator =
                PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                    .unwrap();
            for definition in definitions {
                allocator.restore_existing_ref(definition).unwrap();
            }
            assert_eq!(allocator.get(id).as_ref(), Some(&zero));
        }
    }

    #[test]
    fn identity_fingerprint_collisions_preserve_scope_labels_and_highest_alias() {
        let slots = SlotRange::new(0, 127).expect("range");
        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), slots);
        let mut alloc =
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .expect("alloc");
        let make_def = |scope, local, host| {
            SeriesDef::new(
                ScopeId(scope),
                SeriesId::encode(SlotId(5), local).expect("id"),
                sample_labels("up", host),
                OriginSeq::new(Epoch(1), TabletSeq(local), 0),
            )
            .expect("definition")
        };
        let old = make_def(2, 1, "n1");
        let other_labels = make_def(2, 2, "n2");
        let other_scope = make_def(3, 3, "n1");
        let latest = make_def(2, 4, "n1");
        let collision = 42;

        // Pre-reserve so all 4 colliding definitions stay in the same forced hash bucket.
        if let Some(table) = Arc::get_mut(&mut dir.fast_identities) {
            table.table = hashbrown::HashTable::with_capacity(16);
        }
        // Force all definitions into the same bucket without changing production hashing.
        for def in [&old, &other_labels, &other_scope] {
            dir.record_identity_with_fingerprint(collision, def);
            dir.insert_definition(def, None);
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            alloc.upsert_identity_and_def(collision, packed.as_slice(), def, true);
        }
        assert!(!dir.has_label_aliases());
        assert!(alloc
            .lookup_packed_entry(
                collision,
                ScopeId(2),
                &encode_canonical_label_bytes(&sample_labels("up", "missing")),
            )
            .is_none());

        dir.record_identity_with_fingerprint(collision, &latest);
        dir.insert_definition(&latest, None);
        let latest_packed = encode_canonical_label_bytes(&latest.canonical_labels);
        alloc.upsert_identity_and_def(collision, latest_packed.as_slice(), &latest, true);

        assert!(dir.has_label_aliases());
        assert_eq!(dir.get(old.series_id), Some(old.clone()));
        for def in [&latest, &other_labels, &other_scope] {
            let packed = encode_canonical_label_bytes(&def.canonical_labels);
            let hit = alloc
                .lookup_packed_entry(collision, def.scope_id, &packed)
                .expect("colliding lookup hit");
            assert_eq!(hit.series_id, def.series_id);
            assert!(dir.verify_known_series(def.scope_id, def.series_id).is_ok());
        }
        // Verify sparse local_id overflow path in DenseSlotTable.
        let sparse_id = SeriesId::encode(SlotId(5), 500_000).expect("sparse id");
        let sparse_def = SeriesDef::new(
            ScopeId(u32::MAX),
            sparse_id,
            sample_labels("up", "sparse"),
            OriginSeq::new(Epoch(1), TabletSeq(5), 0),
        )
        .expect("sparse def");
        dir.apply_series_def(sparse_def.clone())
            .expect("apply sparse");
        assert!(dir
            .verify_known_series(ScopeId(u32::MAX), sparse_id)
            .is_ok());
        assert!(dir.verify_known_series(ScopeId(2), sparse_id).is_err());
        assert_eq!(dir.get(sparse_id), Some(sparse_def));
    }

    #[test]
    fn pinned_alias_buckets_survive_collisions_release_and_paging() {
        let mut dir = Arc::new(ReplicaSeriesDirectory::new(
            TabletId(1),
            SlotRange::new(3, 3).unwrap(),
        ));
        // Only the fingerprint is synthetic. Install the real packed labels.
        let insert = |dir: &mut Arc<ReplicaSeriesDirectory>, fp, def: &SeriesDef| {
            let change = dir.classify_definition(def).unwrap();
            let key = (fp, PendingDefinition::pack(def).packed);
            Arc::make_mut(dir).install_definition(def, change, Some(key));
        };
        let pinned = dir.clone();
        let first = cold_definition(1, 2, "a");
        let other = cold_definition(2, 2, "b");
        let collision = 42;
        insert(&mut dir, collision, &first);
        insert(&mut dir, 99, &cold_definition(3, 2, "c"));
        insert(&mut dir, collision, &other);
        assert!(!dir.has_label_aliases());
        assert_eq!(dir.delta_identities.len(), 2);
        assert_eq!(
            dir.delta_identities[&collision].ids(),
            &[first.series_id, other.series_id]
        );
        assert!(pinned.is_empty());
        let mut branch = dir.clone();
        insert(&mut branch, collision, &cold_definition(4, 2, "b"));
        assert!(branch.has_label_aliases());
        drop(branch);
        drop(pinned);

        // The next write must drain both buckets and still distinguish scopes.
        insert(&mut dir, collision, &cold_definition(4, 3, "a"));
        assert!(!dir.has_label_aliases());
        assert!(dir.delta_identities.is_empty());
        assert_eq!(dir.fast_identities.table.len(), 4);
        assert!(write_pages(dir.page_plan(1).unwrap()).install(&mut dir, None));
        assert_eq!(dir.paged_identities(), 4);

        // A nonmatching pending bucket must not hide an alias in a sealed run.
        let sealed = dir.clone();
        let later = cold_definition(5, 2, "d");
        insert(&mut dir, collision, &later);
        assert!(!dir.has_label_aliases());
        insert(&mut dir, collision, &cold_definition(6, 2, "b"));
        assert!(dir.has_label_aliases());
        assert!(!sealed.has_label_aliases());
        assert_eq!(sealed.get(other.series_id), Some(other));
        assert!(!sealed.contains_series(later.series_id));
    }

    #[test]
    fn shared_allocator_reserves_a_miss_in_a_colliding_bucket() {
        let slots = SlotRange::new(0, 127).unwrap();
        let scope = ScopeId(2);
        let slot = SlotId(5);
        let labels = sample_labels("up", "missing");
        let occupied = SeriesDef::new(
            scope,
            SeriesId::encode(slot, 1).unwrap(),
            sample_labels("up", "occupied"),
            OriginSeq::ZERO,
        )
        .unwrap();
        let mut allocator =
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap();
        allocator.restore_existing(occupied.clone()).unwrap();
        // Arrange a second member of this bucket with different full labels.
        let fingerprint = fingerprint_canonical_labels(scope, &labels);
        let occupied_packed = encode_canonical_label_bytes(&occupied.canonical_labels);
        allocator.upsert_identity(
            fingerprint,
            scope,
            &occupied_packed,
            occupied.series_id,
            OriginSeq::ZERO,
            true,
        );
        let before = Arc::new(allocator);
        let mut staged = before.clone();
        let (def, fresh) = PrimarySeriesAllocator::get_or_allocate_shared(
            &mut staged,
            scope,
            slot,
            labels.clone(),
            OriginSeq::ZERO,
            |_| panic!("the colliding entry is a different identity"),
        )
        .unwrap();
        assert!(fresh);
        assert_eq!(def.series_id.local(), 2);
        assert!(before.get(def.series_id).is_none());
        assert_eq!(staged.get(occupied.series_id), Some(occupied));

        let snapshot = staged.clone();
        let (known, fresh) = PrimarySeriesAllocator::get_or_allocate_shared(
            &mut staged,
            scope,
            slot,
            labels,
            OriginSeq::ZERO,
            SeriesDef::clone,
        )
        .unwrap();
        assert!(!fresh);
        assert_eq!(known, def);
        assert!(Arc::ptr_eq(&snapshot, &staged));
    }

    #[test]
    fn primary_allocator_inherits_max_local_id_and_deduplicates_per_scope() {
        let range = SlotRange::new(0, 127).expect("range");
        let mut seeded = BTreeMap::new();
        seeded.insert(SlotId(10), 41);

        let mut alloc =
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), range, &seeded).expect("init");
        let origin = OriginSeq::new(Epoch(2), TabletSeq(100), 0);

        let (def1, fresh1) = alloc
            .get_or_allocate(ScopeId(2), SlotId(10), sample_labels("up", "n1"), origin)
            .expect("alloc 1");
        assert!(fresh1);
        assert_eq!(def1.series_id.slot(), SlotId(10));
        assert_eq!(def1.series_id.local(), 42);

        // Repeat same (scope_id, labels) -> returns existing SeriesId without advancing local
        let (def_same, fresh_same) = alloc
            .get_or_allocate(ScopeId(2), SlotId(10), sample_labels("up", "n1"), origin)
            .expect("repeat");
        assert!(!fresh_same);
        assert_eq!(def_same.series_id, def1.series_id);

        // Identical labels under a DIFFERENT scope_id MUST receive a distinct SeriesId (Spec §3.3 ①)
        let (def_other_scope, fresh_other) = alloc
            .get_or_allocate(ScopeId(3), SlotId(10), sample_labels("up", "n1"), origin)
            .expect("other scope");
        assert!(fresh_other);
        assert_ne!(def_other_scope.series_id, def1.series_id);
        assert_eq!(def_other_scope.series_id.local(), 43);
    }

    #[test]
    fn directory_rejects_incomparable_first_origins_in_either_install_order() {
        let range = SlotRange::new(0, 127).unwrap();
        let sid = SeriesId::encode(SlotId(5), 1).unwrap();
        let first = SeriesDef::new(
            ScopeId(2),
            sid,
            sample_labels("http_requests_total", "web-1"),
            OriginSeq::new(Epoch(1), TabletSeq(2), 0),
        )
        .unwrap();
        let second = SeriesDef {
            first_origin: OriginSeq::new(Epoch(2), TabletSeq(1), 0),
            ..first.clone()
        };
        for (existing, incoming) in [(&first, &second), (&second, &first)] {
            for pin in [false, true] {
                let mut dir = ReplicaSeriesDirectory::new(TabletId(1), range);
                let _pinned = pin.then(|| dir.clone());
                dir.apply_series_def(existing.clone()).unwrap();
                assert!(!dir.has_exact_definition_at_or_earlier(incoming));
                assert!(matches!(
                    dir.apply_series_def(incoming.clone()),
                    Err(ContractError::SeriesDefinitionConflict { .. })
                ));
                assert_eq!(
                    dir.known_series_origin(ScopeId(2), sid).unwrap(),
                    existing.first_origin
                );
            }
        }
    }

    #[test]
    fn replica_directory_verifies_idempotent_defs_and_rejects_conflicts_or_unknown_samples() {
        let range = SlotRange::new(0, 127).expect("range");
        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), range);
        let sid = SeriesId::encode(SlotId(5), 1).expect("sid");

        // Sample arriving before SeriesDef during backfill without inline def -> UnknownSeriesId
        assert_eq!(
            dir.require_known_series(ScopeId(2), sid),
            Err(ContractError::UnknownSeriesId {
                tablet_id: TabletId(1),
                scope_id: ScopeId(2),
                series_id: sid,
            })
        );

        let def_new = SeriesDef::new(
            ScopeId(2),
            sid,
            sample_labels("http_requests_total", "web-1"),
            OriginSeq::new(Epoch(2), TabletSeq(50), 0),
        )
        .expect("def");
        dir.apply_series_def(def_new.clone()).expect("apply def");
        assert!(dir.require_known_series(ScopeId(2), sid).is_ok());

        // Exact duplicate SeriesDef from backfill slice (with earlier first_origin) -> idempotent OK & updates earliest origin
        let def_backfill = SeriesDef::new(
            ScopeId(2),
            sid,
            sample_labels("http_requests_total", "web-1"),
            OriginSeq::new(Epoch(1), TabletSeq(5), 0),
        )
        .expect("backfill def");
        dir.apply_series_def(def_backfill).expect("idempotent");
        assert!(!dir.has_label_aliases());
        assert_eq!(
            dir.get(sid).expect("exists").first_origin,
            OriginSeq::new(Epoch(1), TabletSeq(5), 0)
        );

        // Conflicting labels on same SeriesId -> fail-closed SeriesDefinitionConflict
        let conflicting = SeriesDef::new(
            ScopeId(2),
            sid,
            sample_labels("http_requests_total", "TAMPERED"),
            OriginSeq::new(Epoch(2), TabletSeq(51), 0),
        )
        .expect("conflicting def");
        assert!(matches!(
            dir.apply_series_def(conflicting),
            Err(ContractError::SeriesDefinitionConflict { series_id, .. }) if series_id == sid
        ));
    }

    #[test]
    fn series_def_varint_codec_roundtrip() {
        let sid = SeriesId::encode(SlotId(7), 999).expect("sid");
        let def = SeriesDef::new(
            ScopeId(4),
            sid,
            sample_labels("disk_bytes", "db-0"),
            OriginSeq::new(Epoch(3), TabletSeq(42), 2),
        )
        .expect("def");
        let mut buf = Vec::new();
        def.encode(&mut buf);
        let mut reader = Reader::new(&buf);
        let decoded = SeriesDef::decode(&mut reader).expect("decode");
        assert_eq!(decoded, def);
        assert!(reader.is_empty());
    }

    #[test]
    fn m2_reallocated_series_id_coexists_with_later_backfilled_historical_series_def() {
        let range = SlotRange::new(0, 127).expect("range");
        let labels = sample_labels("cpu_seconds_total", "node-9");
        let sid_old = SeriesId::encode(SlotId(5), 1).expect("sid_old");
        let sid_new = SeriesId::encode(SlotId(5), 2).expect("sid_new");

        // C promoted during M2 while B was NodeDown (seeded max_local[5] = 1), allocated sid_new = 2
        let mut seeded = BTreeMap::new();
        seeded.insert(SlotId(5), 1);
        let mut alloc =
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), range, &seeded).expect("alloc");
        let (allocated_new, fresh) = alloc
            .get_or_allocate(
                ScopeId(2),
                SlotId(5),
                labels.clone(),
                OriginSeq::new(Epoch(3), TabletSeq(11), 0),
            )
            .expect("alloc new");
        assert!(fresh);
        assert_eq!(allocated_new.series_id, sid_new);

        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), range);
        dir.apply_series_def(allocated_new.clone())
            .expect("apply sid_new");
        assert!(!dir.has_label_aliases());

        // Later B recovers and backfills historical slice containing sid_old = 1 with identical (ScopeId(2), labels)
        let def_old = SeriesDef::new(
            ScopeId(2),
            sid_old,
            labels.clone(),
            OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        )
        .expect("def_old");
        dir.apply_series_def(def_old.clone())
            .expect("historical sid_old coexists cleanly");
        assert!(dir.has_label_aliases());
        alloc
            .restore_existing(def_old)
            .expect("restore sid_old into allocator");
        let earlier_origin = OriginSeq::new(Epoch(3), TabletSeq(10), 0);
        alloc
            .restore_existing(SeriesDef {
                first_origin: earlier_origin,
                ..allocated_new
            })
            .expect("restore earliest origin for sid_new");

        // Both sid_old and sid_new remain valid and visible in ReplicaSeriesDirectory!
        assert!(dir.require_known_series(ScopeId(2), sid_old).is_ok());
        assert!(dir.require_known_series(ScopeId(2), sid_new).is_ok());
        assert_eq!(
            dir.visible_series_in_scope(ScopeId(2), ReadWatermark::new(Epoch(3), TabletSeq(11)))
                .len(),
            2
        );

        // Subsequent get_or_allocate on C binds to the latest generation sid_new (local = 2) without allocating local = 3!
        let (reused, fresh_again) = alloc
            .get_or_allocate(
                ScopeId(2),
                SlotId(5),
                labels,
                OriginSeq::new(Epoch(3), TabletSeq(12), 0),
            )
            .expect("reuse latest");
        assert!(!fresh_again);
        assert_eq!(reused.series_id, sid_new);
        assert_eq!(reused.first_origin, earlier_origin);
        assert_eq!(alloc.max_local_id(SlotId(5)).expect("slot high-water"), 2);

        // Invariant 4 still strictly enforced: mapping sid_old to different labels MUST fail-closed!
        let bad_conflict = SeriesDef::new(
            ScopeId(2),
            sid_old,
            sample_labels("cpu_seconds_total", "WRONG_HOST"),
            OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        )
        .expect("bad");
        assert!(matches!(
            dir.apply_series_def(bad_conflict.clone()),
            Err(ContractError::SeriesDefinitionConflict { series_id, .. }) if series_id == sid_old
        ));
        assert!(matches!(
            alloc.restore_existing(bad_conflict),
            Err(ContractError::SeriesDefinitionConflict { series_id, .. }) if series_id == sid_old
        ));
    }

    #[test]
    fn packed_byte_order_matches_split_fields_for_arbitrary_bytes() {
        fn reference(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
            a.split(|&x| x == 0xff).cmp(b.split(|&x| x == 0xff))
        }

        let mut a = [0xff; 16];
        let mut b = a;
        for x in 0..=u8::MAX {
            a[11] = x;
            for y in 0..=u8::MAX {
                b[11] = y;
                assert_eq!(cmp_packed_canonical_labels(&a, &b), reference(&a, &b));
            }
        }

        // Exercise every alignment, including missing and repeated separators.
        let mut inputs = Vec::new();
        for n in 0..=24 {
            for suffix in [
                b"".as_slice(),
                b"\xff",
                b"\xff\xff",
                b"\0",
                b"\xfe",
                b"a\xffb",
            ] {
                let mut bytes = vec![b'a'; n];
                bytes.extend_from_slice(suffix);
                inputs.push(bytes);
            }
        }
        for a in &inputs {
            for b in &inputs {
                assert_eq!(
                    cmp_packed_canonical_labels(a, b),
                    reference(a, b),
                    "{a:?} vs {b:?}"
                );
            }
        }
        let mut expected = inputs.clone();
        expected.sort_unstable_by(|a, b| reference(a, b));
        inputs.sort_unstable_by(|a, b| cmp_packed_canonical_labels(a, b));
        assert_eq!(inputs, expected);
    }

    #[test]
    fn packed_labels_roundtrip_sort_order_and_fast_indexes_match_canonical() {
        let sets = [
            sample_labels("a", "1"),
            sample_labels("a", "10"),
            sample_labels("a", "2"),
            sample_labels("ab", "1"),
            vec![CanonicalLabel::new("__name__", "a").unwrap()],
            vec![
                CanonicalLabel::new("__name__", "a").unwrap(),
                CanonicalLabel::new("host", "1").unwrap(),
                CanonicalLabel::new("zone", "z").unwrap(),
            ],
        ];
        let packed: Vec<Vec<u8>> = sets
            .iter()
            .map(|s| encode_canonical_label_bytes(s))
            .collect();
        for (orig, bytes) in sets.iter().zip(&packed) {
            assert_eq!(decode_packed_canonical_labels(bytes).unwrap(), *orig);
        }
        for i in 0..sets.len() {
            for j in 0..sets.len() {
                assert_eq!(
                    cmp_packed_canonical_labels(&packed[i], &packed[j]),
                    sets[i].cmp(&sets[j]),
                    "mismatch comparing {i} vs {j}"
                );
            }
        }
        // Invalid packed inputs must fail closed.
        assert!(decode_packed_canonical_labels(b"").is_err());
        assert!(decode_packed_canonical_labels(b"__name__\xffup").is_err());
        assert!(decode_packed_canonical_labels(b"__name__\xff").is_err());
        assert!(decode_packed_canonical_labels(b"b\xff1\xffa\xff2\xff").is_err());
        assert!(decode_packed_canonical_labels(b"a\xff1\xffa\xff2\xff").is_err());

        // Exercise cold reservation -> staged clone -> publish -> flush -> warm hit without directory lookup.
        let slots = SlotRange::new(0, 127).unwrap();
        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), slots);
        let mut alloc = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let scope = ScopeId(3);
        let slot = SlotId(5);
        let snap = Arc::clone(&alloc);
        let (sid, orig, def, fresh) = PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
            &mut alloc,
            scope,
            slot,
            &packed[0],
            OriginSeq::ZERO,
            Some(TabletSeq(10)),
            &dir,
        )
        .unwrap();
        assert!(fresh);
        assert_eq!(orig, OriginSeq::ZERO);
        let mut def = def.unwrap();
        assert_eq!(def.series_id, sid);
        assert!(snap.get(sid).is_none());

        // Publish into directory and allocator while snap still exists (stays in delta).
        let durable_origin = OriginSeq::new(Epoch(1), TabletSeq(4), 0);
        def.first_origin = durable_origin;
        dir.apply_series_def(def.clone()).unwrap();
        assert!(dir.verify_known_series(scope, sid).is_ok());
        assert!(dir.verify_known_series(ScopeId(99), sid).is_err());
        Arc::make_mut(&mut alloc)
            .publish_reserved_definition(&def)
            .unwrap();
        drop(snap);
        Arc::make_mut(&mut alloc).flush_fast_index_if_unique();
        assert!(alloc.pending.identities.is_empty());
        assert!(alloc.pending.by_id.is_empty());

        // Warm hit covered by committed watermark omits SeriesDef.
        let (sid2, orig2, def2, fresh2) =
            PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
                &mut alloc,
                scope,
                slot,
                &packed[0],
                OriginSeq::ZERO,
                Some(TabletSeq(4)),
                &dir,
            )
            .unwrap();
        assert!(!fresh2);
        assert_eq!(sid2, sid);
        assert_eq!(orig2, durable_origin);
        assert!(def2.is_none());

        // Warm hit NOT covered by committed watermark still returns SeriesDef.
        let (_, _, def3, fresh3) = PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
            &mut alloc,
            scope,
            slot,
            &packed[0],
            OriginSeq::ZERO,
            Some(TabletSeq(3)),
            &dir,
        )
        .unwrap();
        assert!(!fresh3);
        assert_eq!(def3.unwrap().first_origin, durable_origin);
    }

    #[test]
    fn compact_arena_keeps_high_cardinality_series_under_160_bytes_each() {
        let slots = SlotRange::new(0, 127).unwrap();
        let scope = ScopeId(2);
        let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), slots);
        let mut alloc = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(TabletId(1), slots, &BTreeMap::new())
                .unwrap(),
        );
        let total = 10_000usize;
        for i in 0..total {
            let slot = SlotId((i % 128) as u16);
            let labels = vec![
                CanonicalLabel::new("__name__", "http_requests_total").unwrap(),
                CanonicalLabel::new("app", format!("svc-{}", i % 16)).unwrap(),
                CanonicalLabel::new("cluster", format!("c-{}", i % 4)).unwrap(),
                CanonicalLabel::new("dc", format!("dc-{}", i % 3)).unwrap(),
                CanonicalLabel::new("env", "prod").unwrap(),
                CanonicalLabel::new("host", format!("node-{:04}", i % 250)).unwrap(),
                CanonicalLabel::new(
                    "instance",
                    format!("10.2.{}.{}:9100", (i / 256) % 256, i % 256),
                )
                .unwrap(),
                CanonicalLabel::new("job", format!("job-{}", i % 8)).unwrap(),
                CanonicalLabel::new("namespace", format!("ns-{}", i % 20)).unwrap(),
                CanonicalLabel::new("pod", format!("pod-worker-{i:06}")).unwrap(),
                CanonicalLabel::new("region", format!("ap-{}", i % 2)).unwrap(),
                CanonicalLabel::new("tier", "frontend").unwrap(),
            ];
            let packed = encode_canonical_label_bytes(&labels);
            let (sid, _, def, fresh) = PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
                &mut alloc,
                scope,
                slot,
                &packed,
                OriginSeq::ZERO,
                None,
                &dir,
            )
            .unwrap();
            assert!(fresh);
            let mut def = def.unwrap();
            def.first_origin = origin;
            dir.apply_series_def(def.clone()).unwrap();
            Arc::make_mut(&mut alloc)
                .publish_reserved_definition(&def)
                .unwrap();
            assert!(dir.contains_series(sid));
            assert!(dir.has_exact_definition_at_or_earlier(&def));
        }
        assert_eq!(dir.len(), total);
        let dir_arena_bytes = dir.store.arena.heap_bytes_estimate();
        let alloc_arena_bytes = alloc.flat.arena.heap_bytes_estimate();
        assert!(
            dir_arena_bytes / total < 120,
            "expected compact directory arena < 120 B/series, got {} B/series ({dir_arena_bytes} B total)",
            dir_arena_bytes / total
        );
        assert!(
            alloc_arena_bytes / total < 260,
            "expected packed allocator arena < 260 B/series, got {} B/series ({alloc_arena_bytes} B total)",
            alloc_arena_bytes / total
        );

        // Verify exact roundtrip, zero-alloc label visiting, and metric visibility match.
        let sample_id = SeriesId::encode(SlotId(7), 50).unwrap();
        let decoded = dir.get(sample_id).unwrap();
        assert_eq!(alloc.get(sample_id).as_ref(), Some(&decoded));
        let mut visited = Vec::new();
        assert!(dir.visit_labels(sample_id, |k, v| {
            visited.push(CanonicalLabel::new(k, v).unwrap());
            true
        }));
        assert_eq!(visited, decoded.canonical_labels);
        assert!(dir.matches_metric_visible(
            sample_id,
            scope,
            ReadWatermark::new(Epoch(1), TabletSeq(1)),
            "http_requests_total",
        ));
        assert!(!dir.matches_metric_visible(
            sample_id,
            scope,
            ReadWatermark::new(Epoch(1), TabletSeq(1)),
            "other_metric",
        ));
    }
}
