// SPDX-License-Identifier: Apache-2.0
//! Multi-scope generational `Head` with `(scope_id, time_window)` eviction and hash-partitioned
//! persistent cold identity index (`HWIDIDX1` / `HWIDMAN1`).
//!
//! Implements `engine/DESIGN.md` §3.1–§3.3 and `product-partitioning-and-adaptive-compaction.md`
//! §6.2 item 1:
//! - Active series per `scope_id` live in compact 64 KiB byte arenas (`strings` and `label_sets`),
//!   `u32` symbol IDs, `(name_sym, val_sym)` pair IDs, dense `head_ref` records carrying
//!   `SeriesId = [slot:16][local:48]`, `label_hash = xxh3_64(canonical_bytes)`, and
//!   `last_active_ts_ms: i64`, plus hot `RoaringBitmap` postings.
//! - `rotate_and_evict_before(cutoff_ts_ms)` flushes inactive series (`last_active_ts_ms < cutoff_ts_ms`)
//!   into `64` or `256` hash-partitioned `HWIDIDX1` files (`sync_all` -> `sync_dir` ->
//!   `atomic_replace` `HWIDMAN1` -> reclaim superseded files + `sync_dir`), then rebuilds fresh
//!   compact arenas, hash tables, and hot postings strictly from surviving active series so
//!   `resident_memory_bytes()` tracks active cardinality rather than cumulative historical churn.
//! - `resolve_or_allocate` probes at most **one** `HWIDIDX1` hash partition via `pread` on a hot
//!   miss (reading `0` bytes from all other partitions), recovering the exact original `SeriesId`
//!   when a previously evicted series returns, and allocating `max_local_id[slot] + 1` only when
//!   both hot and cold indices miss.

#![forbid(unsafe_code)]

use crate::error::{Error, Result};
use crate::labels::{canonicalize, decode as decode_labels, encode_borrowed, Label};
use crate::query::{Matcher, Op};
use hashbrown::HashTable;
use hourwing_encoding::varint::{put_varint, Reader};
use hourwing_faultfs::{
    protocol::{atomic_replace, ensure_dir_durable, stabilize_manifest},
    read_exact_at, write_all_at, File, Fs, Open,
};
use hourwing_tablet_contract::{ScopeId, SeriesId, SlotId, SlotRange, SLOTS_PER_GROUP};
use parking_lot::RwLock;
use roaring::RoaringBitmap;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use xxhash_rust::xxh3::{xxh3_128, xxh3_64};

/// Header magic for a hash-partitioned cold identity segment (`8` bytes).
pub const COLD_ID_INDEX_MAGIC: &[u8; 8] = b"HWIDIDX1";
/// Footer magic for a hash-partitioned cold identity segment (`8` bytes).
pub const COLD_ID_INDEX_FOOTER_MAGIC: &[u8; 8] = b"HWIDIDF1";
/// Header magic for the cold identity manifest (`8` bytes).
pub const COLD_ID_MANIFEST_MAGIC: &[u8; 8] = b"HWIDMAN1";
/// Footer magic for the cold identity manifest (`8` bytes).
pub const COLD_ID_MANIFEST_FOOTER_MAGIC: &[u8; 8] = b"HWIDMNF1";

const FORMAT_VERSION_V1: u32 = 1;
const MANIFEST_FILE_NAME: &str = "MANIFEST";
const MANIFEST_TMP_PREFIX: &str = "MANIFEST.tmp.";
const PART_FILE_PREFIX: &str = "idpart-";
const PART_FILE_SUFFIX: &str = ".idx";

/// Standard chunk capacity (`64 KiB`) for string and label-set byte arenas (`DESIGN.md` §3.1).
pub const ARENA_CHUNK_BYTES: usize = 64 * 1024;
const COLD_ENTRIES_PER_BLOCK: usize = 64;
const IDX_HEADER_LEN: usize = 32;
const IDX_FOOTER_LEN: usize = 32;
const IDX_SPARSE_ENTRY_LEN: usize = 28;
const MAX_CANONICAL_ENTRY_BYTES: usize = 16 * 1024 * 1024;

/// Configuration for [`GenerationalHead`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenerationalHeadConfig {
    /// Number of cold hash partitions (`64` or `256`).
    pub partition_count: usize,
    /// Slot range `[start, end_inclusive]` owned by this tablet.
    pub slot_range: SlotRange,
}

impl Default for GenerationalHeadConfig {
    fn default() -> Self {
        Self {
            partition_count: 64,
            slot_range: SlotRange::ALL,
        }
    }
}

impl GenerationalHeadConfig {
    fn validate(self) -> Result<()> {
        if self.partition_count != 64 && self.partition_count != 256 {
            return Err(Error::invalid(format!(
                "GenerationalHead partition_count must be 64 or 256, got {}",
                self.partition_count
            )));
        }
        if self.slot_range.start > self.slot_range.end_inclusive
            || self.slot_range.end_inclusive >= SLOTS_PER_GROUP
        {
            return Err(Error::invalid(
                "invalid SlotRange in GenerationalHeadConfig",
            ));
        }
        Ok(())
    }
}

/// How [`GenerationalHead::resolve_or_allocate`] satisfied a series lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionSource {
    /// Found in the active in-memory generation (`0` disk I/O).
    HotHit,
    /// Found in the single matching `HWIDIDX1` cold partition via `pread` and reloaded into the hot generation.
    ColdRecovered { partition_id: u16 },
    /// Missed both hot memory and the target `HWIDIDX1` partition; allocated `max_local_id[slot] + 1`.
    NewlyAllocated { partition_id: u16 },
}

/// Outcome of resolving or registering a canonical label set in [`GenerationalHead`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeriesResolution {
    pub scope_id: u32,
    pub head_ref: u32,
    pub series_id: SeriesId,
    pub label_hash: u64,
    pub source: ResolutionSource,
}

/// Summary returned by [`GenerationalHead::rotate_and_evict_before`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvictionReport {
    pub generation: u64,
    pub cutoff_ts_ms: i64,
    pub evicted_series: usize,
    pub retained_active_series: usize,
    pub touched_partitions: usize,
    pub resident_bytes_before: usize,
    pub resident_bytes_after: usize,
}

/// Owned canonical `(name, value)` label list decoded from an active generation.
pub type OwnedLabels = Vec<(Vec<u8>, Vec<u8>)>;

/// Exported active postings term `(label_name, label_value, matching_series_ids)` for sealing into `HWTPOST1`.
#[derive(Clone, Debug, PartialEq)]
pub struct ExportedScopePostings {
    pub scope_id: u32,
    /// Sorted active `SeriesId`s in `[0..series_ids.len())` matching the dense `RoaringBitmap` ordinals.
    pub series_ids: Vec<SeriesId>,
    /// `(label_name, label_value, dense_ordinal_bitmap)`.
    pub terms: Vec<(Vec<u8>, Vec<u8>, RoaringBitmap)>,
}

/// Computes the deterministic canonical byte encoding and `xxh3_64` hash for an already-canonical label slice.
pub fn encode_and_hash_canonical(labels: &[Label<'_>], buf: &mut Vec<u8>) -> u64 {
    buf.clear();
    encode_borrowed(labels, buf);
    xxh3_64(buf)
}

/// Maps `label_hash` deterministically into `0..partition_count` (`partition_count` in `{64, 256}`).
#[inline]
pub fn partition_for_hash(label_hash: u64, partition_count: usize) -> usize {
    let mixed = label_hash.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56;
    (mixed as usize) & (partition_count - 1)
}

fn default_slot_for_scope(
    scope_id: ScopeId,
    canonical_bytes: &[u8],
    slot_range: SlotRange,
) -> SlotId {
    let mut key = Vec::with_capacity(4 + canonical_bytes.len());
    key.extend_from_slice(&scope_id.0.to_le_bytes());
    key.extend_from_slice(canonical_bytes);
    let h = xxh3_128(&key);
    let span = u128::from(slot_range.len());
    let offset = (h % span) as u16;
    SlotId(slot_range.start + offset)
}

#[inline]
fn pair_hash(name: u32, value: u32) -> u64 {
    let x = (u64::from(name) << 32) | u64::from(value);
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SpanRef {
    chunk_idx: u32,
    offset: u32,
    len: u32,
}

/// Safe `64 KiB` chunked byte arena with zero per-item heap allocation and exact memory accounting.
#[derive(Debug, Default)]
struct ChunkedArena64K {
    chunks: Vec<Vec<u8>>,
}

impl ChunkedArena64K {
    fn new() -> Self {
        Self { chunks: Vec::new() }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<SpanRef> {
        let len_u32 =
            u32::try_from(bytes.len()).map_err(|_| Error::invalid("arena slice exceeds u32"))?;
        if bytes.is_empty() {
            return Ok(SpanRef {
                chunk_idx: 0,
                offset: 0,
                len: 0,
            });
        }
        let can_fit_last = self
            .chunks
            .last()
            .is_some_and(|c| c.len() + bytes.len() <= c.capacity());
        if !can_fit_last {
            let cap = ARENA_CHUNK_BYTES.max(bytes.len());
            self.chunks.push(Vec::with_capacity(cap));
        }
        let chunk_idx = u32::try_from(self.chunks.len().saturating_sub(1))
            .map_err(|_| Error::invalid("arena chunk count exceeds u32"))?;
        let chunk = self
            .chunks
            .last_mut()
            .ok_or_else(|| Error::corrupt("missing arena chunk after allocation"))?;
        let offset = u32::try_from(chunk.len())
            .map_err(|_| Error::invalid("arena chunk offset exceeds u32"))?;
        chunk.extend_from_slice(bytes);
        Ok(SpanRef {
            chunk_idx,
            offset,
            len: len_u32,
        })
    }

    #[inline]
    fn get(&self, span: SpanRef) -> Result<&[u8]> {
        if span.len == 0 {
            return Ok(&[]);
        }
        let chunk = self
            .chunks
            .get(span.chunk_idx as usize)
            .ok_or_else(|| Error::corrupt("arena chunk index out of bounds"))?;
        let start = span.offset as usize;
        let end = start
            .checked_add(span.len as usize)
            .ok_or_else(|| Error::corrupt("arena span overflow"))?;
        chunk
            .get(start..end)
            .ok_or_else(|| Error::corrupt("arena span out of bounds"))
    }

    fn shrink_outer(&mut self) {
        self.chunks.shrink_to_fit();
    }

    fn resident_bytes(&self) -> usize {
        self.chunks.capacity() * std::mem::size_of::<Vec<u8>>()
            + self.chunks.iter().map(Vec::capacity).sum::<usize>()
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveSeriesRecord {
    series_id: SeriesId,
    label_hash: u64,
    labels_span: SpanRef,
    last_active_ts_ms: i64,
}

/// Per-`scope_id` active generation holding interned symbols, pairs, compact series records, and hot postings.
#[derive(Debug)]
struct ScopeGeneration {
    strings: ChunkedArena64K,
    syms: Vec<SpanRef>,
    sym_index: HashTable<u32>,
    pairs: Vec<[u32; 2]>,
    pair_index: HashTable<u32>,
    name_values: BTreeMap<u32, Vec<u32>>,
    label_sets: ChunkedArena64K,
    records: Vec<ActiveSeriesRecord>,
    series_by_hash: HashTable<u32>,
    series_by_id: HashTable<u32>,
    postings: Vec<RoaringBitmap>,
}

impl ScopeGeneration {
    fn new() -> Self {
        Self {
            strings: ChunkedArena64K::new(),
            syms: Vec::new(),
            sym_index: HashTable::new(),
            pairs: Vec::new(),
            pair_index: HashTable::new(),
            name_values: BTreeMap::new(),
            label_sets: ChunkedArena64K::new(),
            records: Vec::new(),
            series_by_hash: HashTable::new(),
            series_by_id: HashTable::new(),
            postings: Vec::new(),
        }
    }

    fn with_expected_series(expected_series: usize) -> Self {
        Self {
            strings: ChunkedArena64K::new(),
            syms: Vec::new(),
            sym_index: HashTable::new(),
            pairs: Vec::new(),
            pair_index: HashTable::new(),
            name_values: BTreeMap::new(),
            label_sets: ChunkedArena64K::new(),
            records: Vec::with_capacity(expected_series),
            series_by_hash: HashTable::with_capacity(expected_series),
            series_by_id: HashTable::with_capacity(expected_series),
            postings: Vec::new(),
        }
    }

    fn shrink_compact(&mut self) {
        self.strings.shrink_outer();
        self.syms.shrink_to_fit();
        self.sym_index.shrink_to_fit(|&sym| {
            self.syms
                .get(sym as usize)
                .and_then(|&sp| self.strings.get(sp).ok())
                .map_or(0, xxh3_64)
        });
        self.pairs.shrink_to_fit();
        self.pair_index.shrink_to_fit(|&p| {
            self.pairs
                .get(p as usize)
                .map_or(0, |&[n, v]| pair_hash(n, v))
        });
        for vals in self.name_values.values_mut() {
            vals.shrink_to_fit();
        }
        self.label_sets.shrink_outer();
        self.records.shrink_to_fit();
        self.series_by_hash
            .shrink_to_fit(|&hr| self.records.get(hr as usize).map_or(0, |r| r.label_hash));
        self.series_by_id.shrink_to_fit(|&hr| {
            self.records
                .get(hr as usize)
                .map_or(0, |r| xxh3_64(&r.series_id.0.to_le_bytes()))
        });
        self.postings.shrink_to_fit();
    }

    fn resident_bytes(&self) -> usize {
        let name_values_bytes: usize = self
            .name_values
            .values()
            .map(|v| {
                std::mem::size_of::<u32>()
                    + std::mem::size_of::<Vec<u32>>()
                    + v.capacity() * std::mem::size_of::<u32>()
            })
            .sum();
        let postings_bytes: usize = self.postings.capacity() * std::mem::size_of::<RoaringBitmap>()
            + self
                .postings
                .iter()
                .map(RoaringBitmap::serialized_size)
                .sum::<usize>();

        self.strings.resident_bytes()
            + self.syms.capacity() * std::mem::size_of::<SpanRef>()
            + self.sym_index.allocation_size()
            + self.pairs.capacity() * std::mem::size_of::<[u32; 2]>()
            + self.pair_index.allocation_size()
            + name_values_bytes
            + self.label_sets.resident_bytes()
            + self.records.capacity() * std::mem::size_of::<ActiveSeriesRecord>()
            + self.series_by_hash.allocation_size()
            + self.series_by_id.allocation_size()
            + postings_bytes
    }

    #[inline]
    fn sym_bytes(&self, sym: u32) -> Result<&[u8]> {
        let span = *self
            .syms
            .get(sym as usize)
            .ok_or_else(|| Error::corrupt("symbol ID out of range"))?;
        self.strings.get(span)
    }

    #[inline]
    fn pair(&self, pair_id: u32) -> Result<[u32; 2]> {
        self.pairs
            .get(pair_id as usize)
            .copied()
            .ok_or_else(|| Error::corrupt("pair ID out of range"))
    }

    fn intern_sym(&mut self, bytes: &[u8]) -> Result<u32> {
        let h = xxh3_64(bytes);
        let syms_ref = &self.syms;
        let strings_ref = &self.strings;
        if let Some(&sym) = self.sym_index.find(h, |&s| {
            syms_ref
                .get(s as usize)
                .and_then(|&sp| strings_ref.get(sp).ok())
                .is_some_and(|b| b == bytes)
        }) {
            return Ok(sym);
        }
        let span = self.strings.push(bytes)?;
        let sym = u32::try_from(self.syms.len())
            .map_err(|_| Error::invalid("symbol table exceeds u32::MAX"))?;
        self.syms.push(span);
        let syms_ref = &self.syms;
        let strings_ref = &self.strings;
        self.sym_index.insert_unique(h, sym, |&s| {
            syms_ref
                .get(s as usize)
                .and_then(|&sp| strings_ref.get(sp).ok())
                .map_or(0, xxh3_64)
        });
        Ok(sym)
    }

    fn find_sym(&self, bytes: &[u8]) -> Option<u32> {
        let h = xxh3_64(bytes);
        self.sym_index
            .find(h, |&s| self.sym_bytes(s).is_ok_and(|b| b == bytes))
            .copied()
    }

    fn intern_pair(&mut self, name_sym: u32, val_sym: u32) -> Result<u32> {
        let h = pair_hash(name_sym, val_sym);
        let pairs_ref = &self.pairs;
        if let Some(&p) = self.pair_index.find(h, |&p| {
            pairs_ref.get(p as usize) == Some(&[name_sym, val_sym])
        }) {
            return Ok(p);
        }
        let pair_id = u32::try_from(self.pairs.len())
            .map_err(|_| Error::invalid("pair table exceeds u32::MAX"))?;
        self.pairs.push([name_sym, val_sym]);
        self.postings.push(RoaringBitmap::new());
        self.name_values.entry(name_sym).or_default().push(pair_id);
        let pairs_ref = &self.pairs;
        self.pair_index.insert_unique(h, pair_id, |&p| {
            pairs_ref
                .get(p as usize)
                .map_or(0, |&[n, v]| pair_hash(n, v))
        });
        Ok(pair_id)
    }

    fn find_pair(&self, name: &[u8], value: &[u8]) -> Option<u32> {
        let ns = self.find_sym(name)?;
        let vs = self.find_sym(value)?;
        let h = pair_hash(ns, vs);
        self.pair_index
            .find(h, |&p| self.pairs.get(p as usize) == Some(&[ns, vs]))
            .copied()
    }

    fn matches_labels(&self, rec: &ActiveSeriesRecord, labels: &[Label<'_>]) -> Result<bool> {
        let enc = self.label_sets.get(rec.labels_span)?;
        let mut r = Reader::new(enc);
        let mut prev = 0i64;
        for &(n, v) in labels {
            if r.is_empty() {
                return Ok(false);
            }
            prev = prev
                .checked_add(r.varint()?)
                .ok_or_else(|| Error::corrupt("pair delta overflow"))?;
            let pid = u32::try_from(prev).map_err(|_| Error::corrupt("negative pair ID"))?;
            let [ns, vs] = self.pair(pid)?;
            if self.sym_bytes(ns)? != n || self.sym_bytes(vs)? != v {
                return Ok(false);
            }
        }
        Ok(r.is_empty())
    }

    fn decode_labels_owned(&self, rec: &ActiveSeriesRecord) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let enc = self.label_sets.get(rec.labels_span)?;
        let mut r = Reader::new(enc);
        let mut prev = 0i64;
        let mut out = Vec::new();
        while !r.is_empty() {
            prev = prev
                .checked_add(r.varint()?)
                .ok_or_else(|| Error::corrupt("pair delta overflow"))?;
            let pid = u32::try_from(prev).map_err(|_| Error::corrupt("negative pair ID"))?;
            let [ns, vs] = self.pair(pid)?;
            out.push((self.sym_bytes(ns)?.to_vec(), self.sym_bytes(vs)?.to_vec()));
        }
        Ok(out)
    }

    fn find_hot(&self, labels: &[Label<'_>], label_hash: u64) -> Result<Option<(u32, SeriesId)>> {
        let mut corrupt_err: Option<Error> = None;
        let found = self
            .series_by_hash
            .find(label_hash, |&hr| {
                let Some(rec) = self.records.get(hr as usize) else {
                    corrupt_err = Some(Error::corrupt("head_ref out of bounds"));
                    return false;
                };
                if rec.label_hash != label_hash {
                    return false;
                }
                match self.matches_labels(rec, labels) {
                    Ok(ok) => ok,
                    Err(e) => {
                        corrupt_err = Some(e);
                        false
                    }
                }
            })
            .copied();
        if let Some(e) = corrupt_err {
            return Err(e);
        }
        Ok(found.and_then(|hr| self.records.get(hr as usize).map(|r| (hr, r.series_id))))
    }

    fn find_by_series_id(&self, series_id: SeriesId) -> Option<u32> {
        let id_hash = xxh3_64(&series_id.0.to_le_bytes());
        self.series_by_id
            .find(id_hash, |&hr| {
                self.records
                    .get(hr as usize)
                    .is_some_and(|r| r.series_id == series_id)
            })
            .copied()
    }

    fn touch_activity(&mut self, head_ref: u32, sample_ts_ms: i64) -> Result<()> {
        let rec = self
            .records
            .get_mut(head_ref as usize)
            .ok_or_else(|| Error::corrupt("head_ref out of bounds on touch"))?;
        if sample_ts_ms > rec.last_active_ts_ms {
            rec.last_active_ts_ms = sample_ts_ms;
        }
        Ok(())
    }

    fn insert_active(
        &mut self,
        series_id: SeriesId,
        label_hash: u64,
        labels: &[Label<'_>],
        last_active_ts_ms: i64,
    ) -> Result<u32> {
        let mut pair_ids = Vec::with_capacity(labels.len());
        for &(n, v) in labels {
            let ns = self.intern_sym(n)?;
            let vs = self.intern_sym(v)?;
            let pid = self.intern_pair(ns, vs)?;
            pair_ids.push(pid);
        }

        let mut enc = Vec::with_capacity(pair_ids.len() * 2);
        let mut prev = 0i64;
        for &pid in &pair_ids {
            put_varint(&mut enc, i64::from(pid) - prev);
            prev = i64::from(pid);
        }
        let labels_span = self.label_sets.push(&enc)?;
        let head_ref = u32::try_from(self.records.len())
            .map_err(|_| Error::invalid("active series count in scope exceeds u32::MAX"))?;
        self.records.push(ActiveSeriesRecord {
            series_id,
            label_hash,
            labels_span,
            last_active_ts_ms,
        });

        for &pid in &pair_ids {
            let bm = self
                .postings
                .get_mut(pid as usize)
                .ok_or_else(|| Error::corrupt("missing posting slot for pair"))?;
            bm.insert(head_ref);
        }

        let records_ref = &self.records;
        self.series_by_hash
            .insert_unique(label_hash, head_ref, |&hr| {
                records_ref.get(hr as usize).map_or(0, |r| r.label_hash)
            });
        let id_hash = xxh3_64(&series_id.0.to_le_bytes());
        self.series_by_id.insert_unique(id_hash, head_ref, |&hr| {
            records_ref
                .get(hr as usize)
                .map_or(0, |r| xxh3_64(&r.series_id.0.to_le_bytes()))
        });
        Ok(head_ref)
    }

    fn all_bitmap(&self) -> RoaringBitmap {
        let mut bm = RoaringBitmap::new();
        let n = u32::try_from(self.records.len()).unwrap_or(u32::MAX);
        if n > 0 {
            bm.insert_range(0..n);
        }
        bm
    }

    fn union_matching_values(
        &self,
        name: &[u8],
        mut pred: impl FnMut(&[u8]) -> bool,
    ) -> Result<RoaringBitmap> {
        let mut acc = RoaringBitmap::new();
        let Some(ns) = self.find_sym(name) else {
            return Ok(acc);
        };
        let Some(pids) = self.name_values.get(&ns) else {
            return Ok(acc);
        };
        for &pid in pids {
            let [_, vs] = self.pair(pid)?;
            if pred(self.sym_bytes(vs)?) {
                if let Some(bm) = self.postings.get(pid as usize) {
                    acc |= bm;
                }
            }
        }
        Ok(acc)
    }

    fn select_head_refs(&self, matchers: &[Matcher]) -> Result<RoaringBitmap> {
        if !matchers.iter().any(|m| !m.matches(b"")) {
            return Err(Error::invalid(
                "selector must contain a matcher that does not match the empty string",
            ));
        }
        let mut sets: Vec<(bool, RoaringBitmap)> = Vec::with_capacity(matchers.len());
        for m in matchers {
            if m.matches(b"") {
                let without = match m.op {
                    Op::Ne => self
                        .find_pair(&m.name, &m.value)
                        .and_then(|p| self.postings.get(p as usize).cloned())
                        .unwrap_or_default(),
                    _ => self.union_matching_values(&m.name, |v| !m.matches(v))?,
                };
                sets.push((false, without));
            } else {
                let with = match m.op {
                    Op::Eq => self
                        .find_pair(&m.name, &m.value)
                        .and_then(|p| self.postings.get(p as usize).cloned())
                        .unwrap_or_default(),
                    _ => self.union_matching_values(&m.name, |v| m.matches(v))?,
                };
                sets.push((true, with));
            }
        }
        sets.sort_by_key(|(pos, b)| (!*pos, b.len()));
        let mut acc: Option<RoaringBitmap> = None;
        for (positive, b) in sets {
            acc = Some(match (acc, positive) {
                (None, true) => b,
                (Some(a), true) => a & b,
                (Some(a), false) => a - b,
                (None, false) => self.all_bitmap() - b,
            });
            if acc.as_ref().is_some_and(RoaringBitmap::is_empty) {
                break;
            }
        }
        Ok(acc.unwrap_or_else(|| self.all_bitmap()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ColdPartitionMeta {
    file_gen: u64,
    file_size: u64,
    entry_count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ColdIdentityEntry {
    label_hash: u64,
    scope_id: u32,
    series_id: SeriesId,
    canonical_bytes: Vec<u8>,
}

impl ColdIdentityEntry {
    fn sort_key(&self) -> (u64, u32, &[u8]) {
        (self.label_hash, self.scope_id, &self.canonical_bytes)
    }
}

#[derive(Debug)]
struct State {
    scopes: BTreeMap<u32, ScopeGeneration>,
    max_local_by_slot: BTreeMap<u16, u64>,
    partition_files: BTreeMap<u16, ColdPartitionMeta>,
    manifest_gen: u64,
    last_cutoff_ts_ms: Option<i64>,
    failed: Option<Arc<str>>,
}

/// Multi-scope generational `Head` backed by hash-partitioned `HWIDIDX1` cold identity segments.
pub struct GenerationalHead<F: Fs> {
    fs: F,
    dir: PathBuf,
    cfg: GenerationalHeadConfig,
    state: RwLock<State>,
}

impl<F: Fs> GenerationalHead<F> {
    /// Opens or initializes a [`GenerationalHead`] in `dir`, validating `HWIDMAN1` and every
    /// referenced `HWIDIDX1` partition segment, re-establishing durability barriers, and cleaning
    /// up any unreferenced temporary or superseded partition files.
    pub fn open(fs: F, dir: &Path, cfg: GenerationalHeadConfig) -> Result<Self> {
        cfg.validate()?;
        ensure_dir_durable(&fs, dir)
            .map_err(|e| Error::io(format!("ensure GenerationalHead dir {}", dir.display()), e))?;

        let entries = fs
            .read_dir(dir)
            .map_err(|e| Error::io(format!("list GenerationalHead dir {}", dir.display()), e))?;

        let mut has_manifest = false;
        let mut dir_files = Vec::with_capacity(entries.len());
        for entry in entries {
            let name = entry
                .path
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| Error::corrupt("non-UTF-8 file in GenerationalHead dir"))?
                .to_string();
            if name == MANIFEST_FILE_NAME {
                has_manifest = true;
            } else if !is_recognised_cold_file(&name) {
                return Err(Error::corrupt(format!(
                    "unrecognised file in GenerationalHead dir: {}",
                    entry.path.display()
                )));
            }
            dir_files.push((name, entry.path));
        }

        let (manifest_gen, last_cutoff_ts_ms, max_local_by_slot, partition_files) = if has_manifest
        {
            let manifest_path = dir.join(MANIFEST_FILE_NAME);
            let parsed = read_cold_manifest(&fs, &manifest_path, cfg.partition_count)?;
            stabilize_manifest(&fs, &manifest_path).map_err(|e| {
                Error::io(
                    format!(
                        "stabilize GenerationalHead manifest {}",
                        manifest_path.display()
                    ),
                    e,
                )
            })?;

            let mut referenced_names = BTreeSet::new();
            referenced_names.insert(MANIFEST_FILE_NAME.to_string());
            for (&part_id, meta) in &parsed.partition_files {
                let fname = part_file_name(part_id, meta.file_gen);
                let fpath = dir.join(&fname);
                let file = fs.open(&fpath, Open::READ).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        Error::corrupt(format!(
                            "missing referenced cold partition {}",
                            fpath.display()
                        ))
                    } else {
                        Error::io(format!("open cold partition {}", fpath.display()), e)
                    }
                })?;
                validate_partition_file(
                    &file,
                    part_id,
                    cfg.partition_count as u16,
                    meta.file_size,
                    meta.entry_count,
                )?;
                file.sync_all().map_err(|e| {
                    Error::io(format!("sync cold partition {}", fpath.display()), e)
                })?;
                referenced_names.insert(fname);
            }

            let mut unlinked_any = false;
            for (name, path) in &dir_files {
                if !referenced_names.contains(name) {
                    fs.unlink(path).map_err(|e| {
                        Error::io(format!("remove orphan cold file {}", path.display()), e)
                    })?;
                    unlinked_any = true;
                }
            }
            if unlinked_any {
                fs.sync_dir(dir).map_err(|e| {
                    Error::io(
                        format!("sync GenerationalHead dir after cleanup {}", dir.display()),
                        e,
                    )
                })?;
            }

            (
                parsed.generation,
                parsed.last_cutoff_ts_ms,
                parsed.max_local_by_slot,
                parsed.partition_files,
            )
        } else {
            let mut unlinked_any = false;
            for (_, path) in &dir_files {
                fs.unlink(path).map_err(|e| {
                    Error::io(format!("remove pre-manifest orphan {}", path.display()), e)
                })?;
                unlinked_any = true;
            }
            if unlinked_any {
                fs.sync_dir(dir).map_err(|e| {
                    Error::io(format!("sync GenerationalHead dir {}", dir.display()), e)
                })?;
            }
            (0, None, BTreeMap::new(), BTreeMap::new())
        };

        Ok(Self {
            fs,
            dir: dir.to_path_buf(),
            cfg,
            state: RwLock::new(State {
                scopes: BTreeMap::new(),
                max_local_by_slot,
                partition_files,
                manifest_gen,
                last_cutoff_ts_ms,
                failed: None,
            }),
        })
    }

    /// Configuration of this [`GenerationalHead`].
    pub fn config(&self) -> GenerationalHeadConfig {
        self.cfg
    }

    /// Current committed `HWIDMAN1` generation (`0` if no cold flush has occurred yet).
    pub fn manifest_generation(&self) -> u64 {
        self.state.read().manifest_gen
    }

    /// Last `cutoff_ts_ms` persisted via [`Self::rotate_and_evict_before`], if any.
    pub fn last_cutoff_ts_ms(&self) -> Option<i64> {
        self.state.read().last_cutoff_ts_ms
    }

    /// Total number of active resident series across all `scope_id`s.
    pub fn active_series_count(&self) -> usize {
        self.state
            .read()
            .scopes
            .values()
            .map(|s| s.records.len())
            .sum()
    }

    /// Number of active resident series in `scope_id`.
    pub fn scope_active_series_count(&self, scope_id: u32) -> usize {
        self.state
            .read()
            .scopes
            .get(&scope_id)
            .map_or(0, |s| s.records.len())
    }

    /// Total cold series entries stored across all on-disk `HWIDIDX1` partitions.
    pub fn cold_indexed_series_count(&self) -> u64 {
        self.state
            .read()
            .partition_files
            .values()
            .map(|m| m.entry_count)
            .sum()
    }

    /// Highest allocated 48-bit `local_id` for `slot` (`0` if `slot` has never allocated a series).
    pub fn max_local_id(&self, slot: SlotId) -> u64 {
        self.state
            .read()
            .max_local_by_slot
            .get(&slot.0)
            .copied()
            .unwrap_or(0)
    }

    /// Exact heap memory footprint (`bytes`) of all resident structures across active generations
    /// and bounded slot/partition metadata.
    pub fn resident_memory_bytes(&self) -> usize {
        let st = self.state.read();
        let scopes_bytes: usize = st
            .scopes
            .values()
            .map(|sg| {
                std::mem::size_of::<u32>()
                    + std::mem::size_of::<ScopeGeneration>()
                    + sg.resident_bytes()
            })
            .sum();
        let slots_bytes =
            st.max_local_by_slot.len() * (std::mem::size_of::<u16>() + std::mem::size_of::<u64>());
        let parts_bytes = st.partition_files.len()
            * (std::mem::size_of::<u16>() + std::mem::size_of::<ColdPartitionMeta>());
        scopes_bytes + slots_bytes + parts_bytes
    }

    /// Resolves `raw_labels` in `scope_id`:
    /// 1. Checks the resident hot generation (updating `last_active_ts_ms` on hit);
    /// 2. On hot miss, probes **only** the single target `HWIDIDX1` hash partition via `pread`,
    ///    recovering the exact original `SeriesId` if previously evicted;
    /// 3. On cold miss, allocates `max_local_id[slot] + 1` in `slot_override` (or deterministic
    ///    scope-routed slot within `cfg.slot_range`).
    pub fn resolve_or_allocate(
        &self,
        scope_id: u32,
        slot_override: Option<SlotId>,
        raw_labels: &[Label<'_>],
        sample_ts_ms: i64,
    ) -> Result<SeriesResolution> {
        if let Some(slot) = slot_override {
            if !self.cfg.slot_range.contains(slot) {
                return Err(Error::invalid(format!(
                    "slot {} outside tablet slot_range {}..={}",
                    slot.0, self.cfg.slot_range.start, self.cfg.slot_range.end_inclusive
                )));
            }
        }

        let mut canon: Vec<Label<'_>> = raw_labels.to_vec();
        canonicalize(&mut canon)?;
        let mut canonical_bytes = Vec::with_capacity(canon.len() * 24);
        let label_hash = encode_and_hash_canonical(&canon, &mut canonical_bytes);
        let part_idx = partition_for_hash(label_hash, self.cfg.partition_count);
        let part_id = part_idx as u16;

        // Fast path: check under shared read lock first; if present and timestamp already covers
        // `sample_ts_ms`, zero write lock is needed!
        {
            let st = self.state.read();
            if let Some(f) = &st.failed {
                return Err(Error::Failed(f.clone()));
            }
            if let Some(sg) = st.scopes.get(&scope_id) {
                if let Some((hr, sid)) = sg.find_hot(&canon, label_hash)? {
                    let cur_ts = sg
                        .records
                        .get(hr as usize)
                        .map_or(i64::MIN, |r| r.last_active_ts_ms);
                    if sample_ts_ms <= cur_ts {
                        return Ok(SeriesResolution {
                            scope_id,
                            head_ref: hr,
                            series_id: sid,
                            label_hash,
                            source: ResolutionSource::HotHit,
                        });
                    }
                }
            }
        }

        // Write lock path: re-check hot table; if absent, snapshot the single partition metadata
        // (if any) so we can perform `pread` on that partition file.
        let mut st = self.state.write();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        if let Some(sg) = st.scopes.get_mut(&scope_id) {
            if let Some((hr, sid)) = sg.find_hot(&canon, label_hash)? {
                sg.touch_activity(hr, sample_ts_ms)?;
                return Ok(SeriesResolution {
                    scope_id,
                    head_ref: hr,
                    series_id: sid,
                    label_hash,
                    source: ResolutionSource::HotHit,
                });
            }
        }

        let cold_hit = if let Some(&pmeta) = st.partition_files.get(&part_id) {
            let ppath = self.dir.join(part_file_name(part_id, pmeta.file_gen));
            probe_single_cold_partition(
                &self.fs,
                &ppath,
                part_id,
                self.cfg.partition_count as u16,
                pmeta,
                scope_id,
                label_hash,
                &canonical_bytes,
            )?
        } else {
            None
        };

        let (series_id, source) = match cold_hit {
            Some(recovered_sid) => {
                let slot = recovered_sid.slot();
                let entry = st.max_local_by_slot.entry(slot.0).or_insert(0);
                if recovered_sid.local() > *entry {
                    *entry = recovered_sid.local();
                }
                (
                    recovered_sid,
                    ResolutionSource::ColdRecovered {
                        partition_id: part_id,
                    },
                )
            }
            None => {
                let slot = slot_override.unwrap_or_else(|| {
                    default_slot_for_scope(ScopeId(scope_id), &canonical_bytes, self.cfg.slot_range)
                });
                let prev_local = st.max_local_by_slot.get(&slot.0).copied().unwrap_or(0);
                let next_local = prev_local
                    .checked_add(1)
                    .ok_or_else(|| Error::invalid("local series_id u64 overflow"))?;
                let sid = SeriesId::encode(slot, next_local)
                    .map_err(|e| Error::invalid(e.to_string()))?;
                st.max_local_by_slot.insert(slot.0, next_local);
                (
                    sid,
                    ResolutionSource::NewlyAllocated {
                        partition_id: part_id,
                    },
                )
            }
        };

        let sg = st
            .scopes
            .entry(scope_id)
            .or_insert_with(ScopeGeneration::new);
        let head_ref = sg.insert_active(series_id, label_hash, &canon, sample_ts_ms)?;

        Ok(SeriesResolution {
            scope_id,
            head_ref,
            series_id,
            label_hash,
            source,
        })
    }

    /// Registers a series with an already-assigned `SeriesId` (e.g. WAL replay or Secondary replica
    /// applying Primary-allocated definitions), enforcing idempotence and advancing `max_local_id[slot]`.
    pub fn register_known_series(
        &self,
        scope_id: u32,
        series_id: SeriesId,
        raw_labels: &[Label<'_>],
        sample_ts_ms: i64,
    ) -> Result<SeriesResolution> {
        series_id
            .validate_in_range(self.cfg.slot_range)
            .map_err(|e| Error::invalid(e.to_string()))?;

        let mut canon: Vec<Label<'_>> = raw_labels.to_vec();
        canonicalize(&mut canon)?;
        let mut canonical_bytes = Vec::with_capacity(canon.len() * 24);
        let label_hash = encode_and_hash_canonical(&canon, &mut canonical_bytes);
        let part_id = partition_for_hash(label_hash, self.cfg.partition_count) as u16;

        let mut st = self.state.write();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }

        let slot = series_id.slot();
        let entry = st.max_local_by_slot.entry(slot.0).or_insert(0);
        if series_id.local() > *entry {
            *entry = series_id.local();
        }

        let sg = st
            .scopes
            .entry(scope_id)
            .or_insert_with(ScopeGeneration::new);
        if let Some((hr, existing_sid)) = sg.find_hot(&canon, label_hash)? {
            if existing_sid != series_id {
                return Err(Error::invalid(format!(
                    "conflicting SeriesId {} vs existing {} for identical labels in scope {scope_id}",
                    series_id.0, existing_sid.0
                )));
            }
            sg.touch_activity(hr, sample_ts_ms)?;
            return Ok(SeriesResolution {
                scope_id,
                head_ref: hr,
                series_id,
                label_hash,
                source: ResolutionSource::HotHit,
            });
        }
        if sg.find_by_series_id(series_id).is_some() {
            return Err(Error::invalid(format!(
                "duplicate SeriesId {} with different labels in scope {scope_id}",
                series_id.0
            )));
        }

        let head_ref = sg.insert_active(series_id, label_hash, &canon, sample_ts_ms)?;
        Ok(SeriesResolution {
            scope_id,
            head_ref,
            series_id,
            label_hash,
            source: ResolutionSource::NewlyAllocated {
                partition_id: part_id,
            },
        })
    }

    /// Updates `last_active_ts_ms` in O(1) for an already-resident `SeriesId`.
    pub fn record_activity(&self, scope_id: u32, series_id: SeriesId, sample_ts_ms: i64) -> bool {
        let mut st = self.state.write();
        if st.failed.is_some() {
            return false;
        }
        let Some(sg) = st.scopes.get_mut(&scope_id) else {
            return false;
        };
        let Some(hr) = sg.find_by_series_id(series_id) else {
            return false;
        };
        sg.touch_activity(hr, sample_ts_ms).is_ok()
    }

    /// Decodes canonical `(name, value)` labels for `(scope_id, head_ref)`.
    pub fn labels_of(&self, scope_id: u32, head_ref: u32) -> Result<OwnedLabels> {
        let st = self.state.read();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        let sg = st
            .scopes
            .get(&scope_id)
            .ok_or_else(|| Error::invalid(format!("unknown scope_id {scope_id}")))?;
        let rec = sg
            .records
            .get(head_ref as usize)
            .ok_or_else(|| Error::invalid(format!("head_ref {head_ref} out of range")))?;
        sg.decode_labels_owned(rec)
    }

    /// Decodes canonical `(name, value)` labels for an active `series_id` in `scope_id`.
    pub fn labels_by_series_id(
        &self,
        scope_id: u32,
        series_id: SeriesId,
    ) -> Result<Option<OwnedLabels>> {
        let st = self.state.read();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        let Some(sg) = st.scopes.get(&scope_id) else {
            return Ok(None);
        };
        let Some(hr) = sg.find_by_series_id(series_id) else {
            return Ok(None);
        };
        let rec = sg
            .records
            .get(hr as usize)
            .ok_or_else(|| Error::corrupt("head_ref out of bounds"))?;
        sg.decode_labels_owned(rec).map(Some)
    }

    /// Evaluates Prometheus matchers against the hot resident postings of `scope_id`, returning
    /// sorted matching `SeriesId`s (`scope_id`-isolated).
    pub fn select_hot_series(&self, scope_id: u32, matchers: &[Matcher]) -> Result<Vec<SeriesId>> {
        let st = self.state.read();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        if !matchers.iter().any(|m| !m.matches(b"")) {
            return Err(Error::invalid(
                "selector must contain a matcher that does not match the empty string",
            ));
        }
        let Some(sg) = st.scopes.get(&scope_id) else {
            return Ok(Vec::new());
        };
        let refs = sg.select_head_refs(matchers)?;
        let mut out = Vec::with_capacity(refs.len() as usize);
        for hr in refs {
            let rec = sg
                .records
                .get(hr as usize)
                .ok_or_else(|| Error::corrupt("selected head_ref out of range"))?;
            out.push(rec.series_id);
        }
        out.sort_unstable();
        Ok(out)
    }

    /// Exports `scope_id`'s current active postings remapped onto sorted `SeriesId` ordinals
    /// (`0..series_ids.len()`), ready to seal into an immutable `HWTPOST1` window segment.
    pub fn export_scope_postings(&self, scope_id: u32) -> Result<ExportedScopePostings> {
        let st = self.state.read();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }
        let Some(sg) = st.scopes.get(&scope_id) else {
            return Ok(ExportedScopePostings {
                scope_id,
                series_ids: Vec::new(),
                terms: Vec::new(),
            });
        };

        let mut head_to_sid: Vec<(u32, SeriesId)> = sg
            .records
            .iter()
            .enumerate()
            .map(|(idx, r)| (idx as u32, r.series_id))
            .collect();
        head_to_sid.sort_unstable_by_key(|&(_, sid)| sid);

        let mut remap = vec![0u32; sg.records.len()];
        let mut series_ids = Vec::with_capacity(head_to_sid.len());
        for (dense_ord, &(hr, sid)) in head_to_sid.iter().enumerate() {
            remap[hr as usize] = dense_ord as u32;
            series_ids.push(sid);
        }

        let mut terms = Vec::with_capacity(sg.pairs.len());
        for (pid, &[ns, vs]) in sg.pairs.iter().enumerate() {
            let Some(src_bm) = sg.postings.get(pid) else {
                continue;
            };
            if src_bm.is_empty() {
                continue;
            }
            let mut remapped = RoaringBitmap::new();
            for hr in src_bm {
                if let Some(&ord) = remap.get(hr as usize) {
                    remapped.insert(ord);
                }
            }
            if !remapped.is_empty() {
                terms.push((
                    sg.sym_bytes(ns)?.to_vec(),
                    sg.sym_bytes(vs)?.to_vec(),
                    remapped,
                ));
            }
        }
        terms.sort_unstable_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));

        Ok(ExportedScopePostings {
            scope_id,
            series_ids,
            terms,
        })
    }

    /// Evicts all series with `last_active_ts_ms < cutoff_ts_ms` across all `scope_id`s:
    /// 1. Flushes evicted identities into hash-partitioned `HWIDIDX1` files (`sync_all`), syncs `dir`,
    ///    atomically publishes `HWIDMAN1` (`MANIFEST`), and unlinks superseded partition files + `sync_dir`;
    /// 2. Rebuilds fresh compact 64 KiB arenas, symbol/pair tables, hash tables, and hot `RoaringBitmap`
    ///    postings containing **only** surviving active series (`last_active_ts_ms >= cutoff_ts_ms`),
    ///    releasing all retired series memory immediately.
    pub fn rotate_and_evict_before(&self, cutoff_ts_ms: i64) -> Result<EvictionReport> {
        let resident_bytes_before = self.resident_memory_bytes();
        let mut st = self.state.write();
        if let Some(f) = &st.failed {
            return Err(Error::Failed(f.clone()));
        }

        // Partition evicted vs surviving series across all active scopes without mutating `st` yet,
        // so an I/O error during cold publication leaves in-memory state consistent prior to fail-stop.
        let mut evicted_by_part: BTreeMap<u16, Vec<ColdIdentityEntry>> = BTreeMap::new();
        let mut rebuilt_scopes: BTreeMap<u32, ScopeGeneration> = BTreeMap::new();
        let mut evicted_series = 0usize;
        let mut retained_active_series = 0usize;

        for (&scope_id, sg) in &st.scopes {
            let surviving_count = sg
                .records
                .iter()
                .filter(|r| r.last_active_ts_ms >= cutoff_ts_ms)
                .count();
            let mut next_sg = if surviving_count > 0 {
                Some(ScopeGeneration::with_expected_series(surviving_count))
            } else {
                None
            };

            for rec in &sg.records {
                let owned_labels = sg.decode_labels_owned(rec)?;
                let borrowed: Vec<Label<'_>> = owned_labels
                    .iter()
                    .map(|(n, v)| (n.as_slice(), v.as_slice()))
                    .collect();
                if rec.last_active_ts_ms < cutoff_ts_ms {
                    let mut canonical_bytes = Vec::with_capacity(borrowed.len() * 24);
                    let computed_hash = encode_and_hash_canonical(&borrowed, &mut canonical_bytes);
                    debug_assert_eq!(computed_hash, rec.label_hash);
                    let part_id =
                        partition_for_hash(rec.label_hash, self.cfg.partition_count) as u16;
                    evicted_by_part
                        .entry(part_id)
                        .or_default()
                        .push(ColdIdentityEntry {
                            label_hash: rec.label_hash,
                            scope_id,
                            series_id: rec.series_id,
                            canonical_bytes,
                        });
                    evicted_series += 1;
                } else if let Some(ref mut dst) = next_sg {
                    dst.insert_active(
                        rec.series_id,
                        rec.label_hash,
                        &borrowed,
                        rec.last_active_ts_ms,
                    )?;
                    retained_active_series += 1;
                }
            }

            if let Some(mut dst) = next_sg {
                dst.shrink_compact();
                rebuilt_scopes.insert(scope_id, dst);
            }
        }

        let next_gen = st
            .manifest_gen
            .checked_add(1)
            .ok_or_else(|| Error::corrupt("HWIDMAN1 generation u64 overflow"))?;
        let new_cutoff = st
            .last_cutoff_ts_ms
            .map_or(cutoff_ts_ms, |prev| prev.max(cutoff_ts_ms));

        let mut next_partitions = st.partition_files.clone();
        let mut superseded_paths: Vec<PathBuf> = Vec::new();
        let mut touched_partitions = 0usize;

        // Write and `sync_all` every updated `HWIDIDX1` partition segment before touching `MANIFEST`.
        let io_publish = (|| -> Result<()> {
            for (part_id, mut new_entries) in evicted_by_part {
                let mut combined = if let Some(&old_meta) = st.partition_files.get(&part_id) {
                    let old_path = self.dir.join(part_file_name(part_id, old_meta.file_gen));
                    read_all_partition_entries(
                        &self.fs,
                        &old_path,
                        part_id,
                        self.cfg.partition_count as u16,
                        old_meta,
                    )?
                } else {
                    Vec::new()
                };

                let prev_len = combined.len();
                combined.append(&mut new_entries);
                combined.sort_unstable_by(|a, b| a.sort_key().cmp(&b.sort_key()));

                // Deduplicate identical `(label_hash, scope_id, canonical_bytes)` across re-evictions,
                // rejecting impossible `SeriesId` conflicts.
                let mut deduped: Vec<ColdIdentityEntry> = Vec::with_capacity(combined.len());
                for item in combined {
                    if let Some(last) = deduped.last() {
                        if last.sort_key() == item.sort_key() {
                            if last.series_id != item.series_id {
                                return Err(Error::corrupt(format!(
                                    "conflicting cold SeriesId {} vs {} in partition {part_id}",
                                    last.series_id.0, item.series_id.0
                                )));
                            }
                            continue;
                        }
                    }
                    deduped.push(item);
                }

                if st.partition_files.contains_key(&part_id) && deduped.len() == prev_len {
                    // Every evicted series in this partition was already recorded in `HWIDIDX1`.
                    continue;
                }

                let new_fname = part_file_name(part_id, next_gen);
                let new_fpath = self.dir.join(&new_fname);
                let file_size = write_partition_file(
                    &self.fs,
                    &new_fpath,
                    part_id,
                    self.cfg.partition_count as u16,
                    &deduped,
                )?;
                if let Some(old_meta) = st.partition_files.get(&part_id) {
                    superseded_paths
                        .push(self.dir.join(part_file_name(part_id, old_meta.file_gen)));
                }
                next_partitions.insert(
                    part_id,
                    ColdPartitionMeta {
                        file_gen: next_gen,
                        file_size,
                        entry_count: deduped.len() as u64,
                    },
                );
                touched_partitions += 1;
            }

            if touched_partitions > 0 || evicted_series > 0 || st.manifest_gen == 0 {
                if touched_partitions > 0 {
                    self.fs.sync_dir(&self.dir).map_err(|e| {
                        Error::io(
                            format!(
                                "sync GenerationalHead dir before manifest {}",
                                self.dir.display()
                            ),
                            e,
                        )
                    })?;
                }
                let man_bytes = encode_cold_manifest(
                    self.cfg.partition_count as u16,
                    next_gen,
                    new_cutoff,
                    &st.max_local_by_slot,
                    &next_partitions,
                );
                let tmp_path = self
                    .dir
                    .join(format!("{MANIFEST_TMP_PREFIX}{next_gen:016x}"));
                let dst_path = self.dir.join(MANIFEST_FILE_NAME);
                atomic_replace(&self.fs, &tmp_path, &dst_path, &man_bytes).map_err(|e| {
                    Error::io(
                        format!(
                            "atomic_replace GenerationalHead manifest {}",
                            dst_path.display()
                        ),
                        e,
                    )
                })?;

                if !superseded_paths.is_empty() {
                    for old_p in &superseded_paths {
                        self.fs.unlink(old_p).map_err(|e| {
                            Error::io(
                                format!("unlink superseded partition {}", old_p.display()),
                                e,
                            )
                        })?;
                    }
                    self.fs.sync_dir(&self.dir).map_err(|e| {
                        Error::io(
                            format!(
                                "sync GenerationalHead dir after unlinking old partitions {}",
                                self.dir.display()
                            ),
                            e,
                        )
                    })?;
                }
            }
            Ok(())
        })();

        if let Err(err) = io_publish {
            let msg: Arc<str> = err.to_string().into();
            st.failed = Some(msg);
            return Err(err);
        }

        // Swap in the compacted generations, immediately dropping all retired arenas & bitmaps.
        st.scopes = rebuilt_scopes;
        if touched_partitions > 0 || evicted_series > 0 || st.manifest_gen == 0 {
            st.partition_files = next_partitions;
            st.manifest_gen = next_gen;
            st.last_cutoff_ts_ms = Some(new_cutoff);
        }
        let effective_gen = st.manifest_gen;
        drop(st);

        let resident_bytes_after = self.resident_memory_bytes();
        Ok(EvictionReport {
            generation: effective_gen,
            cutoff_ts_ms,
            evicted_series,
            retained_active_series,
            touched_partitions,
            resident_bytes_before,
            resident_bytes_after,
        })
    }
}

fn part_file_name(part_id: u16, file_gen: u64) -> String {
    format!("{PART_FILE_PREFIX}{part_id:03}-{file_gen:016x}{PART_FILE_SUFFIX}")
}

fn is_recognised_cold_file(name: &str) -> bool {
    if let Some(hex) = name.strip_prefix(MANIFEST_TMP_PREFIX) {
        return hex.len() == 16 && hex.bytes().all(|b| b.is_ascii_hexdigit());
    }
    let Some(mid) = name
        .strip_prefix(PART_FILE_PREFIX)
        .and_then(|s| s.strip_suffix(PART_FILE_SUFFIX))
    else {
        return false;
    };
    let Some((p_str, g_str)) = mid.split_once('-') else {
        return false;
    };
    p_str.len() == 3
        && p_str.bytes().all(|b| b.is_ascii_digit())
        && g_str.len() == 16
        && g_str.bytes().all(|b| b.is_ascii_hexdigit())
}

fn read_u16_le(b: &[u8], at: usize) -> Result<u16> {
    let sub = b
        .get(at..at + 2)
        .ok_or_else(|| Error::corrupt("truncated u16"))?;
    let mut arr = [0u8; 2];
    arr.copy_from_slice(sub);
    Ok(u16::from_le_bytes(arr))
}

fn read_u32_le(b: &[u8], at: usize) -> Result<u32> {
    let sub = b
        .get(at..at + 4)
        .ok_or_else(|| Error::corrupt("truncated u32"))?;
    let mut arr = [0u8; 4];
    arr.copy_from_slice(sub);
    Ok(u32::from_le_bytes(arr))
}

fn read_u64_le(b: &[u8], at: usize) -> Result<u64> {
    let sub = b
        .get(at..at + 8)
        .ok_or_else(|| Error::corrupt("truncated u64"))?;
    let mut arr = [0u8; 8];
    arr.copy_from_slice(sub);
    Ok(u64::from_le_bytes(arr))
}

fn read_i64_le(b: &[u8], at: usize) -> Result<i64> {
    let sub = b
        .get(at..at + 8)
        .ok_or_else(|| Error::corrupt("truncated i64"))?;
    let mut arr = [0u8; 8];
    arr.copy_from_slice(sub);
    Ok(i64::from_le_bytes(arr))
}

struct ParsedColdManifest {
    generation: u64,
    last_cutoff_ts_ms: Option<i64>,
    max_local_by_slot: BTreeMap<u16, u64>,
    partition_files: BTreeMap<u16, ColdPartitionMeta>,
}

fn encode_cold_manifest(
    partition_count: u16,
    generation: u64,
    last_cutoff_ts_ms: i64,
    max_local_by_slot: &BTreeMap<u16, u64>,
    partition_files: &BTreeMap<u16, ColdPartitionMeta>,
) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(64 + max_local_by_slot.len() * 10 + partition_files.len() * 26);
    out.extend_from_slice(COLD_ID_MANIFEST_MAGIC);
    out.extend_from_slice(&FORMAT_VERSION_V1.to_le_bytes());
    out.extend_from_slice(&partition_count.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&generation.to_le_bytes());
    out.extend_from_slice(&last_cutoff_ts_ms.to_le_bytes());

    out.extend_from_slice(&(max_local_by_slot.len() as u32).to_le_bytes());
    for (&slot, &max_local) in max_local_by_slot {
        out.extend_from_slice(&slot.to_le_bytes());
        out.extend_from_slice(&max_local.to_le_bytes());
    }

    out.extend_from_slice(&(partition_files.len() as u32).to_le_bytes());
    for (&part_id, meta) in partition_files {
        out.extend_from_slice(&part_id.to_le_bytes());
        out.extend_from_slice(&meta.file_gen.to_le_bytes());
        out.extend_from_slice(&meta.file_size.to_le_bytes());
        out.extend_from_slice(&meta.entry_count.to_le_bytes());
    }

    out.extend_from_slice(COLD_ID_MANIFEST_FOOTER_MAGIC);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn read_cold_manifest<F: Fs>(
    fs: &F,
    path: &Path,
    expected_partition_count: usize,
) -> Result<ParsedColdManifest> {
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| Error::io(format!("open cold manifest {}", path.display()), e))?;
    let len = file
        .metadata()
        .map_err(|e| Error::io(format!("stat cold manifest {}", path.display()), e))?
        .len;
    let len = usize::try_from(len).map_err(|_| Error::corrupt("cold manifest too large"))?;
    if len < 52 {
        return Err(Error::corrupt(
            "cold manifest shorter than minimum header+footer",
        ));
    }
    let mut buf = vec![0u8; len];
    read_exact_at(&file, &mut buf, 0)
        .map_err(|e| Error::io(format!("read cold manifest {}", path.display()), e))?;

    if buf.get(0..8) != Some(COLD_ID_MANIFEST_MAGIC.as_slice()) {
        return Err(Error::corrupt("bad HWIDMAN1 header magic"));
    }
    if buf.get(len - 12..len - 4) != Some(COLD_ID_MANIFEST_FOOTER_MAGIC.as_slice()) {
        return Err(Error::corrupt("bad HWIDMNF1 footer magic"));
    }
    let stored_crc = read_u32_le(&buf, len - 4)?;
    if crc32c::crc32c(&buf[..len - 4]) != stored_crc {
        return Err(Error::corrupt("HWIDMAN1 checksum mismatch"));
    }

    let version = read_u32_le(&buf, 8)?;
    if version != FORMAT_VERSION_V1 {
        return Err(Error::corrupt(format!(
            "unsupported HWIDMAN1 version {version}"
        )));
    }
    let part_count = read_u16_le(&buf, 12)? as usize;
    let reserved = read_u16_le(&buf, 14)?;
    if reserved != 0 || part_count != expected_partition_count {
        return Err(Error::corrupt(format!(
            "HWIDMAN1 partition_count {part_count} != expected {expected_partition_count}"
        )));
    }
    let generation = read_u64_le(&buf, 16)?;
    if generation == 0 {
        return Err(Error::corrupt("HWIDMAN1 generation cannot be 0"));
    }
    let last_cutoff = read_i64_le(&buf, 24)?;

    let body_end = len - 12;
    let mut pos = 32usize;
    let slot_count = read_u32_le(&buf, pos)? as usize;
    pos += 4;
    if slot_count > SLOTS_PER_GROUP as usize || pos + slot_count * 10 > body_end {
        return Err(Error::corrupt("HWIDMAN1 slot table out of bounds"));
    }
    let mut max_local_by_slot = BTreeMap::new();
    let mut prev_slot: Option<u16> = None;
    for _ in 0..slot_count {
        let slot = read_u16_le(&buf, pos)?;
        let max_local = read_u64_le(&buf, pos + 2)?;
        pos += 10;
        if slot >= SLOTS_PER_GROUP || max_local == 0 || max_local > SeriesId::MAX_LOCAL_ID {
            return Err(Error::corrupt("invalid slot watermark in HWIDMAN1"));
        }
        if prev_slot.is_some_and(|p| slot <= p) {
            return Err(Error::corrupt("unsorted slot watermarks in HWIDMAN1"));
        }
        prev_slot = Some(slot);
        max_local_by_slot.insert(slot, max_local);
    }

    if pos + 4 > body_end {
        return Err(Error::corrupt("truncated HWIDMAN1 partition count"));
    }
    let present_parts = read_u32_le(&buf, pos)? as usize;
    pos += 4;
    if present_parts > part_count || pos + present_parts * 26 != body_end {
        return Err(Error::corrupt("HWIDMAN1 partition table length mismatch"));
    }
    let mut partition_files = BTreeMap::new();
    let mut prev_part: Option<u16> = None;
    for _ in 0..present_parts {
        let pid = read_u16_le(&buf, pos)?;
        let file_gen = read_u64_le(&buf, pos + 2)?;
        let file_size = read_u64_le(&buf, pos + 10)?;
        let entry_count = read_u64_le(&buf, pos + 18)?;
        pos += 26;
        if usize::from(pid) >= part_count || file_gen == 0 || entry_count == 0 {
            return Err(Error::corrupt("invalid partition descriptor in HWIDMAN1"));
        }
        if prev_part.is_some_and(|p| pid <= p) {
            return Err(Error::corrupt("unsorted partition descriptors in HWIDMAN1"));
        }
        prev_part = Some(pid);
        partition_files.insert(
            pid,
            ColdPartitionMeta {
                file_gen,
                file_size,
                entry_count,
            },
        );
    }

    Ok(ParsedColdManifest {
        generation,
        last_cutoff_ts_ms: Some(last_cutoff),
        max_local_by_slot,
        partition_files,
    })
}

#[derive(Clone, Copy, Debug)]
struct SparseBlockMeta {
    min_hash: u64,
    max_hash: u64,
    block_offset: u64,
    block_len: u32,
}

fn write_partition_file<F: Fs>(
    fs: &F,
    path: &Path,
    partition_id: u16,
    partition_count: u16,
    entries: &[ColdIdentityEntry],
) -> Result<u64> {
    let entry_count = u32::try_from(entries.len())
        .map_err(|_| Error::invalid("cold partition entry count exceeds u32::MAX"))?;
    let block_count = entries.len().div_ceil(COLD_ENTRIES_PER_BLOCK) as u32;

    let mut hdr = [0u8; IDX_HEADER_LEN];
    hdr[0..8].copy_from_slice(COLD_ID_INDEX_MAGIC);
    hdr[8..12].copy_from_slice(&FORMAT_VERSION_V1.to_le_bytes());
    hdr[12..14].copy_from_slice(&partition_id.to_le_bytes());
    hdr[14..16].copy_from_slice(&partition_count.to_le_bytes());
    hdr[16..20].copy_from_slice(&entry_count.to_le_bytes());
    hdr[20..24].copy_from_slice(&block_count.to_le_bytes());
    hdr[24..28].copy_from_slice(&0u32.to_le_bytes());
    let hdr_crc = crc32c::crc32c(&hdr[0..28]);
    hdr[28..32].copy_from_slice(&hdr_crc.to_le_bytes());

    let mut buf = Vec::with_capacity(IDX_HEADER_LEN + entries.len() * 48 + IDX_FOOTER_LEN);
    buf.extend_from_slice(&hdr);

    let mut sparse = Vec::with_capacity(block_count as usize);
    let mut block_buf = Vec::new();
    for chunk in entries.chunks(COLD_ENTRIES_PER_BLOCK) {
        block_buf.clear();
        let min_hash = chunk.first().map_or(0, |e| e.label_hash);
        let max_hash = chunk.last().map_or(0, |e| e.label_hash);
        let block_offset = buf.len() as u64;

        block_buf.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        for e in chunk {
            let clen = u32::try_from(e.canonical_bytes.len())
                .map_err(|_| Error::invalid("canonical label bytes exceed u32"))?;
            block_buf.extend_from_slice(&e.label_hash.to_le_bytes());
            block_buf.extend_from_slice(&e.scope_id.to_le_bytes());
            block_buf.extend_from_slice(&e.series_id.0.to_le_bytes());
            block_buf.extend_from_slice(&clen.to_le_bytes());
            block_buf.extend_from_slice(&e.canonical_bytes);
        }
        let bcrc = crc32c::crc32c(&block_buf);
        block_buf.extend_from_slice(&bcrc.to_le_bytes());
        let block_len = u32::try_from(block_buf.len())
            .map_err(|_| Error::invalid("cold partition block exceeds u32::MAX"))?;
        buf.extend_from_slice(&block_buf);

        sparse.push(SparseBlockMeta {
            min_hash,
            max_hash,
            block_offset,
            block_len,
        });
    }

    let index_offset = buf.len() as u64;
    let mut index_raw = Vec::with_capacity(sparse.len() * IDX_SPARSE_ENTRY_LEN);
    for sb in &sparse {
        index_raw.extend_from_slice(&sb.min_hash.to_le_bytes());
        index_raw.extend_from_slice(&sb.max_hash.to_le_bytes());
        index_raw.extend_from_slice(&sb.block_offset.to_le_bytes());
        index_raw.extend_from_slice(&sb.block_len.to_le_bytes());
    }
    let index_crc = crc32c::crc32c(&index_raw);
    buf.extend_from_slice(&index_raw);
    buf.extend_from_slice(&index_crc.to_le_bytes());

    let mut footer = [0u8; IDX_FOOTER_LEN];
    footer[0..8].copy_from_slice(&index_offset.to_le_bytes());
    footer[8..16].copy_from_slice(&(entries.len() as u64).to_le_bytes());
    footer[16..24].copy_from_slice(COLD_ID_INDEX_FOOTER_MAGIC);
    footer[24..28].copy_from_slice(&0u32.to_le_bytes());
    let fcrc = crc32c::crc32c(&footer[0..28]);
    footer[28..32].copy_from_slice(&fcrc.to_le_bytes());
    buf.extend_from_slice(&footer);

    let file = fs
        .open(path, Open::NEW)
        .map_err(|e| Error::io(format!("create cold partition {}", path.display()), e))?;
    write_all_at(&file, &buf, 0)
        .map_err(|e| Error::io(format!("write cold partition {}", path.display()), e))?;
    file.sync_all()
        .map_err(|e| Error::io(format!("sync cold partition {}", path.display()), e))?;
    Ok(buf.len() as u64)
}

fn read_partition_directory<Fl: File>(
    file: &Fl,
    expected_partition_id: u16,
    expected_partition_count: u16,
    expected_size: u64,
    expected_entries: u64,
) -> Result<Vec<SparseBlockMeta>> {
    let actual_size = file
        .metadata()
        .map_err(|e| Error::io("stat HWIDIDX1 partition", e))?
        .len;
    if actual_size != expected_size {
        return Err(Error::corrupt(format!(
            "HWIDIDX1 size {actual_size} != manifest size {expected_size}"
        )));
    }
    if actual_size < (IDX_HEADER_LEN + 4 + IDX_FOOTER_LEN) as u64 {
        return Err(Error::corrupt("HWIDIDX1 file too short"));
    }

    let mut hdr = [0u8; IDX_HEADER_LEN];
    read_exact_at(file, &mut hdr, 0).map_err(|e| Error::io("read HWIDIDX1 header", e))?;
    if &hdr[0..8] != COLD_ID_INDEX_MAGIC {
        return Err(Error::corrupt("bad HWIDIDX1 header magic"));
    }
    if read_u32_le(&hdr, 28)? != crc32c::crc32c(&hdr[0..28]) {
        return Err(Error::corrupt("HWIDIDX1 header checksum mismatch"));
    }
    let ver = read_u32_le(&hdr, 8)?;
    let pid = read_u16_le(&hdr, 12)?;
    let pcount = read_u16_le(&hdr, 14)?;
    let hdr_entries = u64::from(read_u32_le(&hdr, 16)?);
    let block_count = read_u32_le(&hdr, 20)? as usize;
    let reserved = read_u32_le(&hdr, 24)?;
    if ver != FORMAT_VERSION_V1
        || reserved != 0
        || pid != expected_partition_id
        || pcount != expected_partition_count
        || hdr_entries != expected_entries
    {
        return Err(Error::corrupt("HWIDIDX1 header metadata mismatch"));
    }

    let footer_at = actual_size - IDX_FOOTER_LEN as u64;
    let mut footer = [0u8; IDX_FOOTER_LEN];
    read_exact_at(file, &mut footer, footer_at)
        .map_err(|e| Error::io("read HWIDIDX1 footer", e))?;
    if &footer[16..24] != COLD_ID_INDEX_FOOTER_MAGIC || read_u32_le(&footer, 24)? != 0 {
        return Err(Error::corrupt("bad HWIDIDF1 footer magic"));
    }
    if read_u32_le(&footer, 28)? != crc32c::crc32c(&footer[0..28]) {
        return Err(Error::corrupt("HWIDIDF1 footer checksum mismatch"));
    }
    let index_offset = read_u64_le(&footer, 0)?;
    let footer_entries = read_u64_le(&footer, 8)?;
    if footer_entries != expected_entries {
        return Err(Error::corrupt("HWIDIDF1 entry_count mismatch"));
    }

    let index_bytes_with_crc = block_count
        .checked_mul(IDX_SPARSE_ENTRY_LEN)
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| Error::corrupt("HWIDIDX1 sparse index overflow"))?;
    if index_offset < IDX_HEADER_LEN as u64
        || index_offset.checked_add(index_bytes_with_crc as u64) != Some(footer_at)
    {
        return Err(Error::corrupt(
            "HWIDIDX1 sparse index offset/length mismatch",
        ));
    }

    let mut idx_buf = vec![0u8; index_bytes_with_crc];
    read_exact_at(file, &mut idx_buf, index_offset)
        .map_err(|e| Error::io("read HWIDIDX1 sparse index", e))?;
    let idx_crc = read_u32_le(&idx_buf, index_bytes_with_crc - 4)?;
    if crc32c::crc32c(&idx_buf[..index_bytes_with_crc - 4]) != idx_crc {
        return Err(Error::corrupt("HWIDIDX1 sparse index checksum mismatch"));
    }

    let mut blocks = Vec::with_capacity(block_count);
    let mut expected_block_off = IDX_HEADER_LEN as u64;
    let mut prev_max_hash: Option<u64> = None;
    for i in 0..block_count {
        let base = i * IDX_SPARSE_ENTRY_LEN;
        let min_hash = read_u64_le(&idx_buf, base)?;
        let max_hash = read_u64_le(&idx_buf, base + 8)?;
        let block_offset = read_u64_le(&idx_buf, base + 16)?;
        let block_len = read_u32_le(&idx_buf, base + 24)?;
        if min_hash > max_hash || block_len < 8 || block_offset != expected_block_off {
            return Err(Error::corrupt("invalid HWIDIDX1 sparse block bounds"));
        }
        if prev_max_hash.is_some_and(|pm| min_hash < pm) {
            return Err(Error::corrupt("unsorted HWIDIDX1 sparse block hashes"));
        }
        prev_max_hash = Some(max_hash);
        expected_block_off = expected_block_off
            .checked_add(u64::from(block_len))
            .ok_or_else(|| Error::corrupt("HWIDIDX1 block offset overflow"))?;
        blocks.push(SparseBlockMeta {
            min_hash,
            max_hash,
            block_offset,
            block_len,
        });
    }
    if expected_block_off != index_offset {
        return Err(Error::corrupt("HWIDIDX1 blocks do not end at index_offset"));
    }
    Ok(blocks)
}

fn validate_partition_file<Fl: File>(
    file: &Fl,
    expected_partition_id: u16,
    expected_partition_count: u16,
    expected_size: u64,
    expected_entries: u64,
) -> Result<()> {
    let blocks = read_partition_directory(
        file,
        expected_partition_id,
        expected_partition_count,
        expected_size,
        expected_entries,
    )?;
    let mut seen_entries = 0u64;
    let mut block_buf = Vec::new();
    for sb in &blocks {
        block_buf.resize(sb.block_len as usize, 0);
        read_exact_at(file, &mut block_buf, sb.block_offset)
            .map_err(|e| Error::io("read HWIDIDX1 block", e))?;
        let n = decode_and_verify_block(&block_buf, |_, _, _, _| Ok(false))?.0;
        seen_entries += u64::from(n);
    }
    if seen_entries != expected_entries {
        return Err(Error::corrupt("HWIDIDX1 block entry count sum mismatch"));
    }
    Ok(())
}

fn decode_and_verify_block(
    block_buf: &[u8],
    mut visit: impl FnMut(u64, u32, SeriesId, &[u8]) -> Result<bool>,
) -> Result<(u32, bool)> {
    if block_buf.len() < 8 {
        return Err(Error::corrupt("HWIDIDX1 block too short"));
    }
    let payload_end = block_buf.len() - 4;
    let stored_crc = read_u32_le(block_buf, payload_end)?;
    if crc32c::crc32c(&block_buf[..payload_end]) != stored_crc {
        return Err(Error::corrupt("HWIDIDX1 data block checksum mismatch"));
    }
    let count = read_u32_le(block_buf, 0)?;
    let mut pos = 4usize;
    let mut stopped_early = false;
    let mut decode_scratch = Vec::new();
    for _ in 0..count {
        if pos + 24 > payload_end {
            return Err(Error::corrupt("truncated entry header in HWIDIDX1 block"));
        }
        let lhash = read_u64_le(block_buf, pos)?;
        let scope_id = read_u32_le(block_buf, pos + 8)?;
        let raw_sid = read_u64_le(block_buf, pos + 12)?;
        let clen = read_u32_le(block_buf, pos + 20)? as usize;
        pos += 24;
        if clen == 0 || clen > MAX_CANONICAL_ENTRY_BYTES || pos + clen > payload_end {
            return Err(Error::corrupt("invalid canonical_len in HWIDIDX1 block"));
        }
        let sid = SeriesId::try_from_raw(raw_sid)
            .map_err(|_| Error::corrupt("invalid SeriesId in HWIDIDX1 block"))?;
        let cbytes = &block_buf[pos..pos + clen];
        pos += clen;

        let mut r = Reader::new(cbytes);
        decode_labels(&mut r, &mut decode_scratch)?;
        if !r.is_empty() || xxh3_64(cbytes) != lhash {
            return Err(Error::corrupt(
                "corrupt canonical label payload in HWIDIDX1 block",
            ));
        }

        if !stopped_early && visit(lhash, scope_id, sid, cbytes)? {
            stopped_early = true;
        }
    }
    if pos != payload_end {
        return Err(Error::corrupt("trailing bytes in HWIDIDX1 block"));
    }
    Ok((count, stopped_early))
}

#[allow(clippy::too_many_arguments)]
fn probe_single_cold_partition<F: Fs>(
    fs: &F,
    path: &Path,
    partition_id: u16,
    partition_count: u16,
    meta: ColdPartitionMeta,
    target_scope_id: u32,
    target_hash: u64,
    target_canonical_bytes: &[u8],
) -> Result<Option<SeriesId>> {
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| Error::io(format!("open HWIDIDX1 partition {}", path.display()), e))?;
    let blocks = read_partition_directory(
        &file,
        partition_id,
        partition_count,
        meta.file_size,
        meta.entry_count,
    )?;

    // Binary-search sparse block directory: skip all blocks with `max_hash < target_hash`
    // and stop as soon as `min_hash > target_hash`.
    let start_idx = blocks.partition_point(|b| b.max_hash < target_hash);
    let mut block_buf = Vec::new();
    let mut matched: Option<SeriesId> = None;

    for sb in &blocks[start_idx..] {
        if sb.min_hash > target_hash {
            break;
        }
        block_buf.resize(sb.block_len as usize, 0);
        read_exact_at(&file, &mut block_buf, sb.block_offset)
            .map_err(|e| Error::io(format!("pread HWIDIDX1 block {}", path.display()), e))?;
        decode_and_verify_block(&block_buf, |lhash, scope_id, sid, cbytes| {
            if lhash == target_hash
                && scope_id == target_scope_id
                && cbytes == target_canonical_bytes
            {
                matched = Some(sid);
                return Ok(true);
            }
            Ok(false)
        })?;
        if matched.is_some() {
            return Ok(matched);
        }
    }
    Ok(None)
}

fn read_all_partition_entries<F: Fs>(
    fs: &F,
    path: &Path,
    partition_id: u16,
    partition_count: u16,
    meta: ColdPartitionMeta,
) -> Result<Vec<ColdIdentityEntry>> {
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| Error::io(format!("open HWIDIDX1 {}", path.display()), e))?;
    let blocks = read_partition_directory(
        &file,
        partition_id,
        partition_count,
        meta.file_size,
        meta.entry_count,
    )?;
    let mut out = Vec::with_capacity(meta.entry_count as usize);
    let mut block_buf = Vec::new();
    for sb in &blocks {
        block_buf.resize(sb.block_len as usize, 0);
        read_exact_at(&file, &mut block_buf, sb.block_offset)
            .map_err(|e| Error::io(format!("read HWIDIDX1 block {}", path.display()), e))?;
        decode_and_verify_block(&block_buf, |lhash, scope_id, sid, cbytes| {
            out.push(ColdIdentityEntry {
                label_hash: lhash,
                scope_id,
                series_id: sid,
                canonical_bytes: cbytes.to_vec(),
            });
            Ok(false)
        })?;
    }
    Ok(out)
}
