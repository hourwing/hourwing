// SPDX-License-Identifier: Apache-2.0
//! L0 multi-scope segmented parts (`HWTBL0P1`) and L1+ single-scope adaptive compaction contract (Contract Item 7, §5.1–§5.5, H4).

use crate::coverage::TimeRange;
use crate::error::{ContractError, Result};
use crate::format::{L0_PART_MAGIC, PART_MAGIC};
use crate::ids::{OriginSeq, ReadWatermark, ScopeId, SeriesId, TabletId};
use roaring::{RoaringBitmap, RoaringTreemap};
use std::borrow::Cow;
use std::sync::Arc;

mod bounds;
pub use bounds::{SeriesTimeBatch, SeriesTimeIndex, SeriesTimeView};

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
        let mut byte_spans: Vec<(u64, u64)> = Vec::with_capacity(self.sections.len() * 2);
        for (idx, sec) in self.sections.iter().enumerate() {
            if idx > 0 && self.sections[idx - 1].scope_id >= sec.scope_id {
                return Err(ContractError::CrossScopePartViolation(
                    "L0ScopeSections must be sorted by strictly ascending scope_id without duplicates",
                ));
            }
            if sec.series_bitmap.is_empty() || sec.sample_count == 0 {
                return Err(ContractError::CrossScopePartViolation(
                    "L0ScopeSection must contain at least one series and sample",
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
