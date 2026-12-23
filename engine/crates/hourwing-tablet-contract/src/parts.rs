// SPDX-License-Identifier: Apache-2.0
//! L0 multi-scope segmented parts (`HWTBL0P1`) and L1+ single-scope adaptive compaction contract (Contract Item 7, §5.1–§5.5, H4).

use crate::coverage::TimeRange;
use crate::error::{ContractError, Result};
use crate::format::{L0_PART_MAGIC, PART_MAGIC};
use crate::ids::{OriginSeq, ReadWatermark, ScopeId, SeriesId, TabletId};
use roaring::{RoaringBitmap, RoaringTreemap};
use std::borrow::Cow;
use std::mem::size_of;
use std::sync::{Arc, Weak};

mod bounds;
pub use bounds::{
    BoundsPageBacking, BoundsSealCounts, SeriesTimeBatch, SeriesTimeIndex, SeriesTimeRepackBatch,
    SeriesTimeSharedPack, SeriesTimeView, SlotLocalBounds,
};

/// Automatic hysteresis tier for a `ScopeId` based on 7-day 2h-window p95 active series (Spec §5.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ScopeTier {
    /// `< 200k` active series (`T_max` up to 7 days).
    Small,
    /// `200k ..= 2M` active series (`T_max = 1 day`).
    Medium,
    /// `> 2M` active series (`T_max = 2h .. 1 day`, hash-split when `U > S_max`).
    Large,
}

/// Builders and short-lived readers use Roaring. Catalogs can share the ID
/// column of the immutable time index, including its transition to pages.
#[derive(Clone, Debug)]
pub struct SeriesIdBitmap(Arc<IdSet>);

#[derive(Clone, Debug)]
enum IdSet {
    Tree(RoaringTreemap),
    Indexed(SeriesTimeIndex),
}

/// Process-local identity of a verified bitmap and time index. Equality never
/// reads a row. Weak keeps the allocation address unique across COW and reuse
/// without retaining a catalog's index or its scratch mappings.
#[derive(Debug)]
pub struct SeriesIndexStamp {
    ids: Weak<IdSet>,
    // None means the bitmap already identifies the bounds. Some(Weak::new())
    // denotes separate empty bounds and must not hit a shared nonempty index.
    independent: Option<Weak<bounds::IndexData>>,
}

impl PartialEq for SeriesIndexStamp {
    fn eq(&self, other: &Self) -> bool {
        self.ids.ptr_eq(&other.ids)
            && match (&self.independent, &other.independent) {
                (None, None) => true,
                (Some(a), Some(b)) => a.ptr_eq(b),
                _ => false,
            }
    }
}

impl Eq for SeriesIndexStamp {}

impl SeriesIndexStamp {
    /// Estimate the Arc allocations held by Weak, including both counters.
    /// The handles are inline in the stamp. Nested payloads drop with the last
    /// strong owner, so the charge stays the same from admission to eviction.
    pub fn retained_bytes(&self) -> usize {
        let mut bytes = size_of::<([usize; 2], IdSet)>();
        if self
            .independent
            .as_ref()
            .is_some_and(|w| !w.ptr_eq(&Weak::new()))
        {
            bytes += size_of::<([usize; 2], bounds::IndexData)>();
        }
        bytes
    }
}

impl Default for SeriesIdBitmap {
    fn default() -> Self {
        Self::from(RoaringTreemap::new())
    }
}

impl PartialEq for SeriesIdBitmap {
    fn eq(&self, other: &Self) -> bool {
        if Arc::ptr_eq(&self.0, &other.0) {
            return true;
        }
        match (&*self.0, &*other.0) {
            (IdSet::Tree(a), IdSet::Tree(b)) => a == b,
            _ => self.len() == other.len() && self.iter().eq(other.iter()),
        }
    }
}

impl Eq for SeriesIdBitmap {}

impl From<RoaringTreemap> for SeriesIdBitmap {
    fn from(bitmap: RoaringTreemap) -> Self {
        Self(Arc::new(IdSet::Tree(bitmap)))
    }
}

// Roaring 0.10 checks the individual arrays and bitsets, but accepts repeated
// container keys and overwrites duplicate partitions. Iteration and point
// lookup can then disagree. Check the framing before allocating the tree.
fn check_roaring_layout(mut input: &[u8]) -> Option<()> {
    fn take<'a>(input: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
        let (head, tail) = input.split_at_checked(len)?;
        *input = tail;
        Some(head)
    }
    fn word(input: &mut &[u8]) -> Option<u32> {
        Some(u32::from_le_bytes(take(input, 4)?.try_into().ok()?))
    }
    fn short(input: &mut &[u8]) -> Option<u16> {
        Some(u16::from_le_bytes(take(input, 2)?.try_into().ok()?))
    }

    let partitions = u64::from_le_bytes(take(&mut input, 8)?.try_into().ok()?);
    let mut previous_partition = None;
    for _ in 0..partitions {
        let partition = word(&mut input)?;
        if previous_partition.is_some_and(|prev| prev >= partition) {
            return None;
        }
        previous_partition = Some(partition);

        // Portable Roaring offsets are relative to the bitmap cookie. The
        // writer emits the no-run format. Also accept valid run containers.
        let start = input.len();
        let cookie = word(&mut input)?;
        let (count, runs) = match cookie {
            12346 => (word(&mut input)? as usize, None),
            n if n as u16 == 12347 => {
                let count = (n >> 16) as usize + 1;
                (count, Some(take(&mut input, count.div_ceil(8))?))
            }
            _ => return None,
        };
        if count > 1 << 16 {
            return None;
        }
        let mut headers = take(&mut input, count * 4)?;
        let mut offsets = if runs.is_none() || count >= 4 {
            take(&mut input, count * 4)?
        } else {
            &[]
        };
        let mut previous_key = None;
        for i in 0..count {
            let key = short(&mut headers)?;
            if previous_key.is_some_and(|prev| prev >= key) {
                return None;
            }
            previous_key = Some(key);
            let cardinality = usize::from(short(&mut headers)?) + 1;
            if !offsets.is_empty() && word(&mut offsets)? as usize != start - input.len() {
                return None;
            }
            if runs.is_some_and(|flags| flags[i / 8] & (1 << (i % 8)) != 0) {
                let mut previous_end = None;
                let mut total = 0;
                for _ in 0..short(&mut input)? {
                    let first = short(&mut input)?;
                    let delta = short(&mut input)?;
                    if previous_end.is_some_and(|end| end >= first) {
                        return None;
                    }
                    previous_end = Some(first.checked_add(delta)?);
                    total += usize::from(delta) + 1;
                }
                if total != cardinality {
                    return None;
                }
            } else {
                take(
                    &mut input,
                    if cardinality <= 4096 {
                        cardinality * 2
                    } else {
                        8192
                    },
                )?;
            }
        }
    }
    input.is_empty().then_some(())
}

/// Decode one length-delimited Roaring payload. The caller validates the
/// SeriesIds directly or compares them with validated time-index rows.
pub fn decode_roaring_treemap(raw: &[u8]) -> Result<RoaringTreemap> {
    check_roaring_layout(raw).ok_or(ContractError::CorruptFormat(
        "invalid RoaringTreemap layout",
    ))?;
    RoaringTreemap::deserialize_from(raw)
        .map_err(|_| ContractError::CorruptFormat("corrupt RoaringTreemap"))
}

impl SeriesIdBitmap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Check exact membership and order, independent of timestamps.
    pub fn verify_index(&self, index: &SeriesTimeIndex) -> Result<()> {
        if !self.shares_index(index)
            && (self.len() != index.len() as u64 || !self.iter().eq(index.ids()))
        {
            return Err(ContractError::CorruptFormat(
                "series bitmap and time bounds have different IDs",
            ));
        }
        Ok(())
    }

    /// Only discard the tree after proving exact equality, including order.
    /// Call before handing the index to the pager.
    pub fn share_index(&mut self, index: &SeriesTimeIndex) -> Result<()> {
        self.verify_index(index)?;
        if !index.is_empty() && !self.shares_index(index) {
            self.0 = Arc::new(IdSet::Indexed(index.clone()));
        }
        Ok(())
    }

    pub fn shares_index(&self, index: &SeriesTimeIndex) -> bool {
        matches!(&*self.0, IdSet::Indexed(ids) if ids.shares_storage(index))
    }

    pub fn index_stamp(&self, index: &SeriesTimeIndex) -> SeriesIndexStamp {
        SeriesIndexStamp {
            ids: Arc::downgrade(&self.0),
            independent: (!self.shares_index(index)).then(|| index.weak_data()),
        }
    }

    /// Ascending raw IDs. A scan pins the index once and reads only IDs.
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        let (tree, indexed) = match &*self.0 {
            IdSet::Tree(tree) => (Some(tree.iter()), None),
            IdSet::Indexed(index) => (None, Some(index.ids())),
        };
        tree.into_iter()
            .flatten()
            .chain(indexed.into_iter().flatten())
    }

    /// The wire format always uses Roaring. Do not cache the reconstructed tree.
    pub fn as_roaring(&self) -> Cow<'_, RoaringTreemap> {
        match &*self.0 {
            IdSet::Tree(tree) => Cow::Borrowed(tree),
            IdSet::Indexed(index) => Cow::Owned(index.ids().collect()),
        }
    }

    pub fn insert(&mut self, series_id: SeriesId) -> bool {
        let set = Arc::make_mut(&mut self.0);
        match set {
            IdSet::Tree(tree) => tree.insert(series_id.0),
            IdSet::Indexed(index) => {
                let view = index.view();
                if view.lookup(series_id).is_some() {
                    return false;
                }
                let mut tree: RoaringTreemap = view.into_ids().collect();
                let added = tree.insert(series_id.0);
                *set = IdSet::Tree(tree);
                added
            }
        }
    }

    #[inline]
    pub fn contains(&self, series_id: SeriesId) -> bool {
        match &*self.0 {
            IdSet::Tree(tree) => tree.contains(series_id.0),
            IdSet::Indexed(index) => index.contains_id(series_id),
        }
    }

    #[inline]
    pub fn len(&self) -> u64 {
        match &*self.0 {
            IdSet::Tree(tree) => tree.len(),
            IdSet::Indexed(index) => index.len() as u64,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        match &*self.0 {
            IdSet::Tree(tree) => tree.is_empty(),
            IdSet::Indexed(index) => index.is_empty(),
        }
    }

    /// Projects the lower 32 bits for a specific upper 32-bit key `([slot:16][local_hi:16])` into a `RoaringBitmap`.
    pub fn bucket_bitmap(&self, upper_u32: u32) -> RoaringBitmap {
        let mut bm = RoaringBitmap::new();
        let prefix = u64::from(upper_u32) << 32;
        let end = prefix | u64::from(u32::MAX);
        for raw in self.iter() {
            if raw < prefix {
                continue;
            }
            if raw > end {
                break;
            }
            bm.insert(raw as u32);
        }
        bm
    }

    /// Stream a catalog's IDs straight into the working union.
    fn union_into(&self, acc: &mut RoaringTreemap) {
        match &*self.0 {
            IdSet::Tree(tree) => *acc |= tree,
            IdSet::Indexed(index) => acc.extend(index.ids()),
        }
    }

    /// Computes exact union cardinality `U = |∪ series(Mi)|` across candidate parts (§5.3).
    pub fn union_cardinality<'a>(bitmaps: impl IntoIterator<Item = &'a Self>) -> u64 {
        let mut acc = RoaringTreemap::new();
        for bm in bitmaps {
            bm.union_into(&mut acc);
        }
        acc.len()
    }

    /// Returns whether `self` and `other` share at least `min_overlap` series IDs,
    /// using a zero-allocation sorted two-pointer scan with early exit.
    pub fn overlap_at_least(&self, other: &Self, min_overlap: u64) -> bool {
        if min_overlap == 0 {
            return true;
        }
        let (a_len, b_len) = (self.len(), other.len());
        if a_len < min_overlap || b_len < min_overlap {
            return false;
        }
        let mut a = self.iter();
        let mut b = other.iter();
        let (mut cur_a, mut cur_b) = (a.next(), b.next());
        let mut shared = 0u64;
        let (mut rem_a, mut rem_b) = (a_len, b_len);
        while let (Some(va), Some(vb)) = (cur_a, cur_b) {
            match va.cmp(&vb) {
                std::cmp::Ordering::Equal => {
                    shared += 1;
                    if shared >= min_overlap {
                        return true;
                    }
                    rem_a -= 1;
                    rem_b -= 1;
                    cur_a = a.next();
                    cur_b = b.next();
                }
                std::cmp::Ordering::Less => {
                    rem_a -= 1;
                    if shared + rem_a < min_overlap {
                        return false;
                    }
                    cur_a = a.next();
                }
                std::cmp::Ordering::Greater => {
                    rem_b -= 1;
                    if shared + rem_b < min_overlap {
                        return false;
                    }
                    cur_b = b.next();
                }
            }
        }
        false
    }
}

/// Per-series `[min_ts, max_ts]` index entry inside a part section for narrow-window `MAX_SERIES` pruning (§5.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeriesTimeBounds {
    pub series_id: SeriesId,
    pub time_range: TimeRange,
}

/// Origin extrema are lexicographic. Across epochs the last origin does not
/// bound every sequence, e.g. (1, 2) precedes (2, 1). Only a single epoch
/// lets the maximum prove both components of the read watermark at once.
#[inline]
pub const fn origin_bounds_fully_visible(
    min: OriginSeq,
    max: OriginSeq,
    watermark: ReadWatermark,
) -> bool {
    min.epoch == max.epoch && max.is_visible_at(watermark)
}

/// Isolated per-`ScopeId` section inside an L0 checkpoint file (`HWTBL0P1`, Spec §5.1 / H4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct L0ScopeSection {
    pub scope_id: ScopeId,
    pub page_offset: u64,
    pub page_len: u64,
    pub index_offset: u64,
    pub index_len: u64,
    pub exemplar_offset: u64,
    pub exemplar_len: u64,
    pub exemplar_count: u64,
    pub series_bitmap: SeriesIdBitmap,
    pub series_time_bounds: SeriesTimeIndex,
    pub section_time_range: TimeRange,
    pub sample_count: u64,
    pub min_origin: OriginSeq,
    pub max_origin: OriginSeq,
}

impl L0ScopeSection {
    /// Returns true when the section bounds alone prove every row is visible.
    #[inline]
    pub const fn is_fully_visible_at(&self, watermark: ReadWatermark) -> bool {
        origin_bounds_fully_visible(self.min_origin, self.max_origin, watermark)
    }

    /// Counts ONLY series that actually have samples overlapping `query_window` (`[start - lookback, end]`, §5.4).
    pub fn active_series_in_window(&self, query_window: TimeRange) -> usize {
        self.series_time_bounds
            .iter()
            .filter(|b| b.time_range.intersect(query_window).is_some())
            .count()
    }
}

/// Metadata of a checkpoint-generated L0 part holding strictly ascending, isolated `L0ScopeSection`s (`HWTBL0P1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct L0PartMeta {
    pub part_id: u64,
    pub tablet_id: TabletId,
    pub magic: [u8; 8],
    pub sections: Vec<L0ScopeSection>,
}

impl L0PartMeta {
    pub fn new(part_id: u64, tablet_id: TabletId, sections: Vec<L0ScopeSection>) -> Result<Self> {
        let meta = Self {
            part_id,
            tablet_id,
            magic: *L0_PART_MAGIC,
            sections,
        };
        meta.validate()?;
        Ok(meta)
    }

    /// Enforces H4 / §5.1 invariants: `HWTBL0P1` magic, non-empty sections, strictly ascending `scope_id`,
    /// non-overlapping byte ranges across different `scope_id` sections, and matching `series_bitmap` counts.
    pub fn validate(&self) -> Result<()> {
        if &self.magic != L0_PART_MAGIC {
            return Err(ContractError::CorruptFormat("L0PartMeta magic != HWTBL0P1"));
        }
        if !self.tablet_id.is_valid() || self.sections.is_empty() {
            return Err(ContractError::CrossScopePartViolation(
                "L0 part requires valid tablet_id and at least one scope section",
            ));
        }
        let mut byte_spans: Vec<(u64, u64)> = Vec::with_capacity(self.sections.len() * 3);
        for (idx, sec) in self.sections.iter().enumerate() {
            if idx > 0 && self.sections[idx - 1].scope_id >= sec.scope_id {
                return Err(ContractError::CrossScopePartViolation(
                    "L0ScopeSections must be sorted by strictly ascending scope_id without duplicates",
                ));
            }
            if sec.sample_count == 0 && sec.exemplar_count == 0 {
                return Err(ContractError::CrossScopePartViolation(
                    "L0ScopeSection must contain at least one sample or exemplar",
                ));
            }
            if sec.sample_count > 0 && sec.series_bitmap.is_empty() {
                return Err(ContractError::CrossScopePartViolation(
                    "L0ScopeSection with samples must contain at least one series",
                ));
            }
            if sec.sample_count == 0 && (!sec.series_bitmap.is_empty() || sec.page_len != 0) {
                return Err(ContractError::CrossScopePartViolation(
                    "exemplar-only L0ScopeSection must have empty series_bitmap and zero page_len",
                ));
            }
            if (sec.exemplar_count == 0) != (sec.exemplar_len == 0) {
                return Err(ContractError::CorruptFormat(
                    "L0ScopeSection exemplar_count and exemplar_len disagree",
                ));
            }
            if sec.min_origin > sec.max_origin {
                return Err(ContractError::CorruptFormat(
                    "L0ScopeSection min_origin > max_origin",
                ));
            }
            if sec.page_len > 0 {
                let end = sec
                    .page_offset
                    .checked_add(sec.page_len)
                    .ok_or(ContractError::CorruptFormat("L0 page range overflow"))?;
                byte_spans.push((sec.page_offset, end));
            }
            if sec.index_len > 0 {
                let end = sec
                    .index_offset
                    .checked_add(sec.index_len)
                    .ok_or(ContractError::CorruptFormat("L0 index range overflow"))?;
                byte_spans.push((sec.index_offset, end));
            }
            if sec.exemplar_len > 0 {
                let end = sec
                    .exemplar_offset
                    .checked_add(sec.exemplar_len)
                    .ok_or(ContractError::CorruptFormat("L0 exemplar range overflow"))?;
                byte_spans.push((sec.exemplar_offset, end));
            }
        }
        byte_spans.sort_unstable_by_key(|&(s, _)| s);
        for pair in byte_spans.windows(2) {
            if pair[0].1 > pair[1].0 {
                return Err(ContractError::CrossScopePartViolation(
                    "L0ScopeSection byte ranges overlap across sections",
                ));
            }
        }
        Ok(())
    }

    /// Binary-searches the isolated section for `scope_id` without touching any other tenant's metadata.
    pub fn section_for_scope(&self, scope_id: ScopeId) -> Option<&L0ScopeSection> {
        self.sections
            .binary_search_by_key(&scope_id, |s| s.scope_id)
            .ok()
            .map(|i| &self.sections[i])
    }
}

/// Metadata of an L1+ immutable part strictly bound to a single `(tablet_id, scope_id, time_window)` (`HWPART01`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SingleScopePartMeta {
    pub part_id: u64,
    /// Compaction level (`>= 1`; level `0` uses [`L0PartMeta`]).
    pub level: u8,
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub magic: [u8; 8],
    pub time_window: TimeRange,
    /// Hash-split shard `(shard_idx, fanout_pow2)` (`(0, 0)` when unsplit; `2^fanout_pow2` shards when split).
    pub hash_shard: (u16, u8),
    pub series_bitmap: SeriesIdBitmap,
    pub series_time_bounds: SeriesTimeIndex,
    pub sample_count: u64,
    pub exemplar_count: u64,
    pub min_origin: OriginSeq,
    pub max_origin: OriginSeq,
}

impl SingleScopePartMeta {
    pub fn validate(&self) -> Result<()> {
        if self.level == 0 {
            return Err(ContractError::CrossScopePartViolation(
                "SingleScopePartMeta requires level >= 1",
            ));
        }
        if &self.magic != PART_MAGIC {
            return Err(ContractError::CorruptFormat(
                "SingleScopePartMeta magic != HWPART01",
            ));
        }
        if !self.tablet_id.is_valid() {
            return Err(ContractError::InvalidArgument("tablet_id must be >= 1"));
        }
        let (idx, pow2) = self.hash_shard;
        if pow2 >= 16 || idx >= (1u16 << pow2) {
            return Err(ContractError::InvalidArgument("invalid hash_shard tuple"));
        }
        if self.sample_count == 0 && self.exemplar_count == 0 {
            return Err(ContractError::CorruptFormat(
                "SingleScopePartMeta requires at least one sample or exemplar",
            ));
        }
        if self.sample_count == 0 && !self.series_bitmap.is_empty() {
            return Err(ContractError::CorruptFormat(
                "exemplar-only SingleScopePartMeta must have empty series_bitmap",
            ));
        }
        if self.min_origin > self.max_origin {
            return Err(ContractError::CorruptFormat(
                "SingleScopePartMeta min_origin > max_origin",
            ));
        }
        Ok(())
    }

    /// Returns true when the part bounds alone prove every row is visible.
    #[inline]
    pub const fn is_fully_visible_at(&self, watermark: ReadWatermark) -> bool {
        origin_bounds_fully_visible(self.min_origin, self.max_origin, watermark)
    }

    /// Counts ONLY series with samples inside `query_window` for `MAX_SERIES` enforcement (§5.4).
    pub fn active_series_in_window(&self, query_window: TimeRange) -> usize {
        self.series_time_bounds
            .iter()
            .filter(|b| b.time_range.intersect(query_window).is_some())
            .count()
    }
}

/// Threshold parameters for adaptive union-cardinality compaction & hash-splitting (§5.2–§5.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionPolicy {
    pub tier: ScopeTier,
    /// Maximum union series `S_max(tier)` allowed in a single merged part.
    pub s_max: u64,
    /// Maximum series amplification `A_max` expressed in basis points (`10_000 = 1.0x`, e.g. `30_000 = 3.0x`).
    pub a_max_bps: u64,
    /// Maximum total samples `samples_max` in a merged part.
    pub samples_max: u64,
    /// Maximum time span `T_max(tier)` in milliseconds.
    pub t_max_ms: i64,
}

/// Decision returned by [`evaluate_compaction`] on candidate single-scope parts (§5.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionDecision {
    /// Merge all candidates into one part (`U <= S_max && a <= A_max && S <= samples_max && T <= T_max`).
    Merge {
        union_series: u64,
        amplification_bps: u64,
        total_samples: u64,
        span_ms: i64,
    },
    /// Stop cross-window merge because amplification `a`, `samples_max`, or `T_max` would exceed bounds.
    HoldSeparate {
        union_series: u64,
        amplification_bps: u64,
    },
    /// Split into `2^fanout_pow2` hash-partitioned parts because `U > S_max`.
    HashSplit { union_series: u64, fanout_pow2: u8 },
}

/// Evaluates candidate L1+ parts strictly belonging to the same `(tablet_id, scope_id)` (§5.3).
pub fn evaluate_compaction(
    candidates: &[SingleScopePartMeta],
    mean_window_active_series_w: u64,
    policy: CompactionPolicy,
) -> Result<CompactionDecision> {
    let (first, rest) = candidates
        .split_first()
        .ok_or(ContractError::InvalidArgument(
            "compaction requires at least one candidate part",
        ))?;
    let mut window = CompactionWindow::new(first)?;
    for part in rest {
        window.push(part)?;
    }
    Ok(window.evaluate(mean_window_active_series_w, policy))
}

/// Exact union for a growing run of parts. Each new candidate is validated
/// once, without cloning earlier bitmaps or rebuilding the previous union.
pub struct CompactionWindow {
    tablet_id: TabletId,
    scope_id: ScopeId,
    series: RoaringTreemap,
    min_ts: i64,
    max_ts: i64,
    total_samples: u64,
}

impl CompactionWindow {
    pub fn new(first: &SingleScopePartMeta) -> Result<Self> {
        let mut window = Self {
            tablet_id: first.tablet_id,
            scope_id: first.scope_id,
            series: RoaringTreemap::new(),
            min_ts: first.time_window.min_ts,
            max_ts: first.time_window.max_ts,
            total_samples: 0,
        };
        window.push(first)?;
        Ok(window)
    }

    pub fn push(&mut self, part: &SingleScopePartMeta) -> Result<()> {
        part.validate()?;
        if part.tablet_id != self.tablet_id || part.scope_id != self.scope_id {
            return Err(ContractError::CrossScopePartViolation(
                "cannot evaluate or merge parts across different tablet_id or scope_id",
            ));
        }
        part.series_bitmap.union_into(&mut self.series);
        self.min_ts = self.min_ts.min(part.time_window.min_ts);
        self.max_ts = self.max_ts.max(part.time_window.max_ts);
        self.total_samples = self.total_samples.saturating_add(part.sample_count);
        Ok(())
    }

    pub fn evaluate(
        &self,
        mean_window_active_series_w: u64,
        policy: CompactionPolicy,
    ) -> CompactionDecision {
        let union_series = self.series.len();
        let total_samples = self.total_samples;
        let (min_ts, max_ts) = (self.min_ts, self.max_ts);
        let w = mean_window_active_series_w.max(1);
        let amplification_bps =
            ((u128::from(union_series) * 10_000u128).div_ceil(u128::from(w))) as u64;
        let span_ms = max_ts.saturating_sub(min_ts).saturating_add(1);

        if union_series > policy.s_max {
            let s_max = policy.s_max.max(1);
            let needed_shards = union_series.div_ceil(s_max).next_power_of_two();
            let fanout_pow2 = (needed_shards.trailing_zeros() as u8).clamp(1, 15);
            return CompactionDecision::HashSplit {
                union_series,
                fanout_pow2,
            };
        }

        if amplification_bps <= policy.a_max_bps
            && total_samples <= policy.samples_max
            && span_ms <= policy.t_max_ms
        {
            CompactionDecision::Merge {
                union_series,
                amplification_bps,
                total_samples,
                span_ms,
            }
        } else {
            CompactionDecision::HoldSeparate {
                union_series,
                amplification_bps,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{Epoch, SlotId, TabletSeq};

    fn encoded_ids(ids: impl IntoIterator<Item = u64>) -> Vec<u8> {
        let tree: RoaringTreemap = ids.into_iter().collect();
        let mut bytes = Vec::new();
        tree.serialize_into(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn duplicate_container_keys_can_pass_an_ordered_id_comparison() {
        let mut bytes = encoded_ids([1, (1 << 16) + 2]);
        // Treemap count + partition key + bitmap header + first descriptor.
        // Give the second singleton the first container's key, leaving both
        // offsets and the two sorted low words intact.
        let second = 8 + 4 + 8 + 4;
        bytes[second..second + 2].copy_from_slice(&0u16.to_le_bytes());
        // Demonstrate the 0.10 reader discrepancy. A stricter future reader
        // may reject this directly.
        if let Ok(tree) = RoaringTreemap::deserialize_from(bytes.as_slice()) {
            assert!(tree.iter().eq([1, 2]));
            assert!(!tree.contains(1) || !tree.contains(2));
        }
        assert!(matches!(
            decode_roaring_treemap(&bytes),
            Err(ContractError::CorruptFormat(_))
        ));
    }

    #[test]
    fn rejects_overwritten_partitions_disordered_keys_offsets_and_trailing_bytes() {
        let mut partitions = encoded_ids([1, (1 << 32) + 2]);
        let second = encoded_ids([1]).len();
        partitions[second..second + 4].copy_from_slice(&0u32.to_le_bytes());
        assert!(decode_roaring_treemap(&partitions).is_err());

        let mut disordered = encoded_ids([(1 << 16) + 1, (2 << 16) + 2]);
        disordered[24..26].copy_from_slice(&0u16.to_le_bytes());
        assert!(decode_roaring_treemap(&disordered).is_err());
        let mut offset = encoded_ids([1]);
        offset[24] ^= 1;
        assert!(decode_roaring_treemap(&offset).is_err());
        let mut trailing = encoded_ids([1]);
        trailing.push(0);
        assert!(decode_roaring_treemap(&trailing).is_err());
    }

    #[test]
    fn accepts_writer_arrays_bitsets_full_containers_and_distinct_partitions() {
        let empty = encoded_ids([]);
        assert!(decode_roaring_treemap(&empty).unwrap().is_empty());
        let ids = (1..=4096)
            .chain((1 << 16)..(1 << 16) + 4097)
            .chain((2 << 16)..(3 << 16))
            .chain([
                (1 << 32) + 1,
                SeriesId::encode(SlotId(4095), SeriesId::MAX_LOCAL_ID)
                    .unwrap()
                    .0,
            ]);
        let bytes = encoded_ids(ids.clone());
        let decoded = decode_roaring_treemap(&bytes).unwrap();
        assert!(decoded.iter().eq(ids));
        for n in [0, 7, 12, 16, 23, bytes.len() - 1] {
            assert!(decode_roaring_treemap(&bytes[..n]).is_err());
        }
    }

    #[test]
    fn portable_run_layout_checks_cardinality_and_range() {
        let mut raw = 1u64.to_le_bytes().to_vec();
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(&12347u32.to_le_bytes());
        raw.push(1); // One run container, no offset table.
        for word in [0u16, 1, 1, 1, 1] {
            raw.extend_from_slice(&word.to_le_bytes());
        }
        let decoded = decode_roaring_treemap(&raw).unwrap();
        assert!(decoded.iter().eq([1, 2]));
        raw[19] = 2;
        assert!(decode_roaring_treemap(&raw).is_err());
        raw[19] = 1;
        raw[23..25].copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(decode_roaring_treemap(&raw).is_err());
    }

    #[test]
    fn index_stamp_does_not_pin_a_shared_catalog_or_follow_cow() {
        let mut section = make_section(1, 0, 1);
        section
            .series_bitmap
            .share_index(&section.series_time_bounds)
            .unwrap();
        let stamp = section
            .series_bitmap
            .index_stamp(&section.series_time_bounds);
        assert!(stamp.independent.is_none());
        let charge = stamp.retained_bytes();
        assert!(charge >= size_of::<IdSet>() + 2 * size_of::<usize>());
        let empty = section
            .series_bitmap
            .index_stamp(&SeriesTimeIndex::default());
        assert_ne!(stamp, empty);
        assert_eq!(charge, empty.retained_bytes());
        let mut writer = section.clone();
        assert_eq!(
            stamp,
            writer.series_bitmap.index_stamp(&writer.series_time_bounds)
        );
        writer.series_bitmap.insert(SeriesId(3));
        assert_ne!(
            stamp,
            writer.series_bitmap.index_stamp(&writer.series_time_bounds)
        );
        drop(section);
        assert!(stamp.ids.upgrade().is_none());
        assert_eq!(stamp.retained_bytes(), charge);
    }

    #[test]
    fn independent_stamp_tracks_allocation_even_for_zero_payload_bounds() {
        let section = make_section(1, 0, 1);
        let bitmap = section.series_bitmap;
        let bounds = section.series_time_bounds;
        assert_eq!(bounds.packed_bytes(), 0);
        let stamp = bitmap.index_stamp(&bounds);
        let charge = stamp.retained_bytes();
        assert_eq!(stamp, bitmap.index_stamp(&bounds.clone()));
        let rows: Vec<_> = bounds.iter().collect();
        drop(bounds);
        assert!(stamp.independent.as_ref().unwrap().upgrade().is_none());
        assert_eq!(stamp.retained_bytes(), charge);
        // Rebuilding identical rows cannot revive the expired cache identity.
        assert_ne!(stamp, bitmap.index_stamp(&rows.into()));
    }

    fn make_section(scope: u32, offset: u64, sid_local: u64) -> L0ScopeSection {
        let sid = SeriesId::encode(SlotId(1), sid_local).expect("sid");
        let mut bm = SeriesIdBitmap::new();
        bm.insert(sid);
        let tr = TimeRange::inclusive(1_000, 2_000).expect("tr");
        L0ScopeSection {
            scope_id: ScopeId(scope),
            page_offset: offset,
            page_len: 128,
            index_offset: offset + 128,
            index_len: 64,
            exemplar_offset: 0,
            exemplar_len: 0,
            exemplar_count: 0,
            series_bitmap: bm,
            series_time_bounds: vec![SeriesTimeBounds {
                series_id: sid,
                time_range: tr,
            }]
            .into(),
            section_time_range: tr,
            sample_count: 10,
            min_origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            max_origin: OriginSeq::new(Epoch(1), TabletSeq(5), 0),
        }
    }

    #[test]
    fn section_visibility_requires_a_single_epoch_and_both_watermark_components() {
        let mut section = make_section(2, 0, 1);
        let wm = |epoch, seq| ReadWatermark::new(Epoch(epoch), TabletSeq(seq));
        assert!(section.is_fully_visible_at(wm(1, 5)));
        assert!(section.is_fully_visible_at(wm(2, 5)));
        assert!(!section.is_fully_visible_at(wm(2, 4)));

        section.min_origin = OriginSeq::new(Epoch(1), TabletSeq(2), 0);
        section.max_origin = OriginSeq::new(Epoch(2), TabletSeq(1), 0);
        assert!(!section.is_fully_visible_at(wm(2, 1)));
        assert!(!section.is_fully_visible_at(wm(1, 2)));
        // Even increasing endpoints can surround an earlier epoch's higher sequence.
        section.max_origin = OriginSeq::new(Epoch(2), TabletSeq(5), 0);
        assert!(!section.is_fully_visible_at(wm(2, 5)));
        section.min_origin = OriginSeq::new(Epoch(2), TabletSeq(1), 0);
        assert!(!section.is_fully_visible_at(wm(1, 5)));
        assert!(section.is_fully_visible_at(wm(2, 5)));
    }

    #[test]
    fn catalog_ids_require_exact_order_and_ignore_time_in_set_equality() {
        let ids = [SeriesId(1), SeriesId(3), SeriesId((1 << 32) + 2)];
        let bounds = |ids: &[SeriesId], ts| {
            SeriesTimeIndex::from(
                ids.iter()
                    .map(|&series_id| SeriesTimeBounds {
                        series_id,
                        time_range: TimeRange::inclusive(ts, ts).unwrap(),
                    })
                    .collect::<Vec<_>>(),
            )
        };
        let mut hot = SeriesIdBitmap::new();
        for id in ids {
            hot.insert(id);
        }
        let mut copy = hot.clone();
        for bad in [
            &ids[..2],
            &[ids[0], SeriesId(2), ids[2]],
            &[ids[0], ids[0], ids[2]],
            &[ids[2], ids[1], ids[0]],
        ] {
            assert!(matches!(
                copy.share_index(&bounds(bad, 0)),
                Err(ContractError::CorruptFormat(_))
            ));
            assert!(Arc::ptr_eq(&copy.0, &hot.0));
        }
        let index = bounds(&ids, 1);
        copy.share_index(&index).unwrap();
        assert!(copy.shares_index(&index));
        assert_eq!(copy, hot);
        assert!(!copy.contains(SeriesId(2)));
        for key in [0, 1, 2] {
            assert_eq!(copy.bucket_bitmap(key), hot.bucket_bitmap(key));
        }
        let different_times = bounds(&ids, 2);
        hot.share_index(&different_times).unwrap();
        assert!(!copy.shares_index(&different_times));
        assert_eq!(copy, hot);
    }

    #[test]
    fn series_bitmap_metadata_clones_share_until_each_writer_detaches() {
        let snapshot = make_section(2, 0, 1);
        let mut left = snapshot.clone();
        let mut right = snapshot.clone();
        let original = &snapshot.series_bitmap;
        let first = SeriesId::encode(SlotId(1), 1).unwrap();
        let same_bucket = SeriesId::encode(SlotId(1), 2).unwrap();
        let last = SeriesId::encode(SlotId(4095), SeriesId::MAX_LOCAL_ID).unwrap();
        assert!(Arc::ptr_eq(&original.0, &left.series_bitmap.0));
        assert!(Arc::ptr_eq(&original.0, &right.series_bitmap.0));

        assert!(left.series_bitmap.insert(same_bucket));
        assert!(!left.series_bitmap.insert(same_bucket));
        assert!(!Arc::ptr_eq(&original.0, &left.series_bitmap.0));
        assert!(Arc::ptr_eq(&original.0, &right.series_bitmap.0));
        assert!(right.series_bitmap.insert(last));
        assert!(!Arc::ptr_eq(&original.0, &right.series_bitmap.0));

        assert_eq!(original, &make_section(2, 0, 1).series_bitmap);
        assert!(original.contains(first));
        assert!(!original.contains(same_bucket));
        assert!(!original.contains(last));
        assert!(left.series_bitmap.contains(first));
        assert!(!left.series_bitmap.contains(last));
        assert!(right.series_bitmap.contains(first));
        assert!(!right.series_bitmap.contains(same_bucket));
        let bitmaps = [original, &left.series_bitmap, &right.series_bitmap];
        assert_eq!(SeriesIdBitmap::union_cardinality(bitmaps), 3);
    }

    #[test]
    fn l0_part_enforces_ascending_isolated_scopes_and_rejects_overlap_or_duplicates() {
        let s2 = make_section(2, 0, 1);
        let s5 = make_section(5, 256, 2);
        let l0 = L0PartMeta::new(1, TabletId(1), vec![s2.clone(), s5.clone()]).expect("valid l0");
        assert!(l0.section_for_scope(ScopeId(2)).is_some());
        assert!(l0.section_for_scope(ScopeId(5)).is_some());
        assert!(l0.section_for_scope(ScopeId(3)).is_none());

        // Out-of-order scopes -> rejected
        assert!(matches!(
            L0PartMeta::new(2, TabletId(1), vec![s5, s2]),
            Err(ContractError::CrossScopePartViolation(_))
        ));

        // Overlapping byte ranges -> rejected
        let s_overlap_a = make_section(2, 0, 1);
        let s_overlap_b = make_section(3, 100, 2); // overlaps 0..192
        assert!(matches!(
            L0PartMeta::new(3, TabletId(1), vec![s_overlap_a, s_overlap_b]),
            Err(ContractError::CrossScopePartViolation(_))
        ));
    }

    #[test]
    fn adaptive_compaction_merges_stable_holds_high_churn_and_splits_oversized_parts() {
        let policy = CompactionPolicy {
            tier: ScopeTier::Small,
            s_max: 100,
            a_max_bps: 20_000, // 2.0x
            samples_max: 100_000,
            t_max_ms: 86_400_000,
        };

        let make_l1 = |part_id: u64,
                       scope: ScopeId,
                       locals: std::ops::RangeInclusive<u64>,
                       t0: i64,
                       t1: i64| {
            let mut bm = SeriesIdBitmap::new();
            let mut bounds = Vec::new();
            let tr = TimeRange::inclusive(t0, t1).expect("tr");
            for l in locals {
                let sid = SeriesId::encode(SlotId(2), l).expect("sid");
                bm.insert(sid);
                bounds.push(SeriesTimeBounds {
                    series_id: sid,
                    time_range: tr,
                });
            }
            SingleScopePartMeta {
                part_id,
                level: 1,
                tablet_id: TabletId(1),
                scope_id: scope,
                magic: *PART_MAGIC,
                time_window: tr,
                hash_shard: (0, 0),
                series_bitmap: bm,
                series_time_bounds: bounds.into(),
                sample_count: 500,
                exemplar_count: 0,
                min_origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                max_origin: OriginSeq::new(Epoch(1), TabletSeq(10), 0),
            }
        };

        // 1) Cross-scope merge attempt -> strictly rejected!
        let p_s2 = make_l1(1, ScopeId(2), 1..=20, 0, 1000);
        let p_s3 = make_l1(2, ScopeId(3), 1..=20, 1001, 2000);
        assert!(matches!(
            evaluate_compaction(&[p_s2.clone(), p_s3], 20, policy),
            Err(ContractError::CrossScopePartViolation(_))
        ));

        // 2) Stable scope: same 20 series across windows -> U = 20, W = 20, a = 1.0x -> Merge!
        let p_s2_w2 = make_l1(3, ScopeId(2), 1..=20, 1001, 2000);
        assert!(matches!(
            evaluate_compaction(&[p_s2.clone(), p_s2_w2], 20, policy),
            Ok(CompactionDecision::Merge {
                union_series: 20,
                amplification_bps: 10_000,
                ..
            })
        ));

        // 3) High-churn scope: 3 disjoint windows of 20 series -> U = 60, W = 20, a = 3.0x > 2.0x -> HoldSeparate!
        let p_c2 = make_l1(4, ScopeId(2), 21..=40, 1001, 2000);
        let p_c3 = make_l1(5, ScopeId(2), 41..=60, 2001, 3000);
        assert_eq!(
            evaluate_compaction(&[p_s2, p_c2, p_c3], 20, policy),
            Ok(CompactionDecision::HoldSeparate {
                union_series: 60,
                amplification_bps: 30_000,
            })
        );

        // 4) Oversized U = 250 > S_max (100) -> HashSplit into 2^2 = 4 shards!
        let p_big = make_l1(6, ScopeId(2), 1..=250, 0, 1000);
        assert_eq!(
            evaluate_compaction(&[p_big], 250, policy),
            Ok(CompactionDecision::HashSplit {
                union_series: 250,
                fanout_pow2: 2,
            })
        );
    }
}
