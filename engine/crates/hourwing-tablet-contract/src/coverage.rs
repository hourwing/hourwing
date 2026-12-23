// SPDX-License-Identifier: Apache-2.0
//! Logical coverage manifest (`CoverageManifest`), interval coalescing, and M2 secondary-fault gap classification.

use crate::error::{ContractError, Result};
use crate::ids::{Epoch, NodeId, ScopeGroupId, ScopeId, SeriesId, SlotRange, TabletId, TabletSeq};

/// Lexicographic page position. A timestamp may occur at several read cuts.
pub type BackfillKey = (ScopeId, SeriesId, i64, u64, u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BackfillCursor {
    pub window: TimeRange,
    pub after: BackfillKey,
}

/// Inclusive sequence interval `[start, end_inclusive]` (`1 <= start <= end_inclusive`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeqRange {
    pub start: TabletSeq,
    pub end_inclusive: TabletSeq,
}

impl SeqRange {
    pub fn new(start: TabletSeq, end_inclusive: TabletSeq) -> Result<Self> {
        if start == TabletSeq::ZERO || start > end_inclusive {
            return Err(ContractError::InvalidArgument(
                "SeqRange requires 1 <= start <= end_inclusive",
            ));
        }
        Ok(Self {
            start,
            end_inclusive,
        })
    }

    #[inline]
    pub const fn single(seq: TabletSeq) -> Result<Self> {
        if seq.0 == 0 {
            return Err(ContractError::InvalidArgument("SeqRange requires seq >= 1"));
        }
        Ok(Self {
            start: seq,
            end_inclusive: seq,
        })
    }
}

/// Inclusive millisecond timestamp interval `[min_ts, max_ts]` (`min_ts <= max_ts`).
///
/// A half-open millisecond segment `[t0, t1)` (`t0 < t1`) maps losslessly to `[t0, t1 - 1]`,
/// so adjacent segments `[t0, t1)` + `[t1, t2)` automatically coalesce into `[t0, t2 - 1]`.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct TimeRange {
    pub min_ts: i64,
    pub max_ts: i64,
}

impl TimeRange {
    pub fn inclusive(min_ts: i64, max_ts: i64) -> Result<Self> {
        if min_ts > max_ts {
            return Err(ContractError::InvalidArgument(
                "TimeRange::inclusive requires min_ts <= max_ts",
            ));
        }
        Ok(Self { min_ts, max_ts })
    }

    /// Converts half-open millisecond window `[start_ts, end_exclusive_ts)` into inclusive `[start_ts, end_exclusive_ts - 1]`.
    pub fn half_open(start_ts: i64, end_exclusive_ts: i64) -> Result<Self> {
        if start_ts >= end_exclusive_ts {
            return Err(ContractError::InvalidArgument(
                "TimeRange::half_open requires start_ts < end_exclusive_ts",
            ));
        }
        Ok(Self {
            min_ts: start_ts,
            max_ts: end_exclusive_ts - 1,
        })
    }

    #[inline]
    pub const fn contains_range(self, sub: Self) -> bool {
        self.min_ts <= sub.min_ts && sub.max_ts <= self.max_ts
    }

    #[inline]
    pub fn intersect(self, other: Self) -> Option<Self> {
        let lo = self.min_ts.max(other.min_ts);
        let hi = self.max_ts.min(other.max_ts);
        if lo <= hi {
            Some(Self {
                min_ts: lo,
                max_ts: hi,
            })
        } else {
            None
        }
    }
}

fn insert_coalesced_time_range(ranges: &mut Vec<TimeRange>, tr: TimeRange) {
    if let Some(last) = ranges.last_mut() {
        let tr_min = i128::from(tr.min_ts);
        let last_max = i128::from(last.max_ts);
        if tr_min > last_max + 1 {
            ranges.push(tr);
            return;
        }
        if tr.min_ts >= last.min_ts {
            last.max_ts = last.max_ts.max(tr.max_ts);
            return;
        }
    } else {
        ranges.push(tr);
        return;
    }

    let tr_min = i128::from(tr.min_ts);
    let start_idx = ranges.partition_point(|r| i128::from(r.max_ts) + 1 < tr_min);
    let mut merged = tr;
    let mut end_idx = start_idx;
    while end_idx < ranges.len()
        && i128::from(ranges[end_idx].min_ts) <= i128::from(merged.max_ts) + 1
    {
        merged.min_ts = merged.min_ts.min(ranges[end_idx].min_ts);
        merged.max_ts = merged.max_ts.max(ranges[end_idx].max_ts);
        end_idx += 1;
    }
    if start_idx == end_idx {
        ranges.insert(start_idx, merged);
    } else {
        ranges[start_idx] = merged;
        if end_idx > start_idx + 1 {
            ranges.drain(start_idx + 1..end_idx);
        }
    }
}

fn time_range_subtract_len(set: &[TimeRange], cut: TimeRange) -> usize {
    let Some(&last) = set.last() else {
        return 0;
    };
    if cut.min_ts > last.max_ts {
        return set.len();
    }
    if last.min_ts < cut.min_ts && cut.max_ts < last.max_ts {
        return set.len() + 1;
    }
    let cut_min = i128::from(cut.min_ts);
    let cut_max = i128::from(cut.max_ts);
    let start = set.partition_point(|r| i128::from(r.max_ts) < cut_min);
    let mut end = start;
    let mut removed = 0usize;
    let mut added = 0usize;
    while end < set.len() && i128::from(set[end].min_ts) <= cut_max {
        let cur = set[end];
        removed += 1;
        if i128::from(cur.min_ts) < cut_min {
            added += 1;
        }
        if i128::from(cur.max_ts) > cut_max {
            added += 1;
        }
        end += 1;
    }
    set.len() - removed + added
}

fn subtract_time_range(set: &mut Vec<TimeRange>, cut: TimeRange) {
    let Some(last) = set.last_mut() else {
        return;
    };
    if cut.min_ts > last.max_ts {
        return;
    }
    // In ascending order each interior window splits only the remaining tail.
    // Strict containment also makes both endpoint adjustments overflow-free.
    if last.min_ts < cut.min_ts && cut.max_ts < last.max_ts {
        let max_ts = last.max_ts;
        last.max_ts = cut.min_ts - 1;
        set.push(TimeRange {
            min_ts: cut.max_ts + 1,
            max_ts,
        });
        return;
    }
    let mut next = Vec::with_capacity(set.len() + 1);
    let cut_min = i128::from(cut.min_ts);
    let cut_max = i128::from(cut.max_ts);
    for cur in set.drain(..) {
        let cur_min = i128::from(cur.min_ts);
        let cur_max = i128::from(cur.max_ts);
        if cur_max < cut_min || cur_min > cut_max {
            next.push(cur);
            continue;
        }
        if cur_min < cut_min {
            next.push(TimeRange {
                min_ts: cur.min_ts,
                max_ts: (cut_min - 1) as i64,
            });
        }
        if cur_max > cut_max {
            next.push(TimeRange {
                min_ts: (cut_max + 1) as i64,
                max_ts: cur.max_ts,
            });
        }
    }
    *set = next;
}

fn intersect_time_set(set: &[TimeRange], query: TimeRange) -> Vec<TimeRange> {
    set.iter().filter_map(|r| r.intersect(query)).collect()
}

fn seq_range_insert_len(ranges: &[SeqRange], sr: SeqRange) -> usize {
    let Some(&last) = ranges.last() else {
        return 1;
    };
    let sr_start = u128::from(sr.start.0);
    let last_end = u128::from(last.end_inclusive.0);
    if sr_start > last_end + 1 {
        return ranges.len() + 1;
    }
    if sr.start >= last.start {
        return ranges.len();
    }
    let start_idx = ranges.partition_point(|r| u128::from(r.end_inclusive.0) + 1 < sr_start);
    let mut merged_end = u128::from(sr.end_inclusive.0);
    let mut end_idx = start_idx;
    while end_idx < ranges.len() && u128::from(ranges[end_idx].start.0) <= merged_end + 1 {
        merged_end = merged_end.max(u128::from(ranges[end_idx].end_inclusive.0));
        end_idx += 1;
    }
    ranges.len() - (end_idx - start_idx) + 1
}

fn insert_coalesced_seq_range(ranges: &mut Vec<SeqRange>, sr: SeqRange) {
    if let Some(last) = ranges.last_mut() {
        let sr_start = u128::from(sr.start.0);
        let last_end = u128::from(last.end_inclusive.0);
        if sr_start > last_end + 1 {
            ranges.push(sr);
            return;
        }
        if sr.start >= last.start {
            if sr.end_inclusive > last.end_inclusive {
                last.end_inclusive = sr.end_inclusive;
            }
            return;
        }
    } else {
        ranges.push(sr);
        return;
    }

    let sr_start = u128::from(sr.start.0);
    let start_idx = ranges.partition_point(|r| u128::from(r.end_inclusive.0) + 1 < sr_start);
    let mut merged = sr;
    let mut end_idx = start_idx;
    while end_idx < ranges.len()
        && u128::from(ranges[end_idx].start.0) <= u128::from(merged.end_inclusive.0) + 1
    {
        if ranges[end_idx].start < merged.start {
            merged.start = ranges[end_idx].start;
        }
        if ranges[end_idx].end_inclusive > merged.end_inclusive {
            merged.end_inclusive = ranges[end_idx].end_inclusive;
        }
        end_idx += 1;
    }
    if start_idx == end_idx {
        ranges.insert(start_idx, merged);
    } else {
        ranges[start_idx] = merged;
        if end_idx > start_idx + 1 {
            ranges.drain(start_idx + 1..end_idx);
        }
    }
}

fn seq_range_subtract_len(set: &[SeqRange], cut: SeqRange) -> usize {
    let Some(&last) = set.last() else {
        return 0;
    };
    if cut.start > last.end_inclusive {
        return set.len();
    }
    if last.start < cut.start && cut.end_inclusive < last.end_inclusive {
        return set.len() + 1;
    }
    let start = set.partition_point(|r| r.end_inclusive < cut.start);
    let mut end = start;
    let mut removed = 0usize;
    let mut added = 0usize;
    while end < set.len() && set[end].start <= cut.end_inclusive {
        let cur = set[end];
        removed += 1;
        if cur.start < cut.start {
            added += 1;
        }
        if cur.end_inclusive > cut.end_inclusive {
            added += 1;
        }
        end += 1;
    }
    set.len() - removed + added
}

fn subtract_seq_range(set: &mut Vec<SeqRange>, cut: SeqRange) {
    let Some(last) = set.last_mut() else {
        return;
    };
    // Sorted replay can trim the prefix once, then splits the tail until
    // foreground writes start beyond the historical cut.
    if cut.start > last.end_inclusive {
        return;
    }
    if last.start < cut.start && cut.end_inclusive < last.end_inclusive {
        let end_inclusive = last.end_inclusive;
        last.end_inclusive = TabletSeq(cut.start.0 - 1);
        set.push(SeqRange {
            start: TabletSeq(cut.end_inclusive.0 + 1),
            end_inclusive,
        });
        return;
    }
    let mut next = Vec::with_capacity(set.len() + 1);
    for cur in set.drain(..) {
        if cur.end_inclusive < cut.start || cur.start > cut.end_inclusive {
            next.push(cur);
            continue;
        }
        if cur.start < cut.start {
            next.push(SeqRange {
                start: cur.start,
                end_inclusive: TabletSeq(cut.start.0 - 1),
            });
        }
        if cur.end_inclusive > cut.end_inclusive {
            next.push(SeqRange {
                start: TabletSeq(cut.end_inclusive.0 + 1),
                end_inclusive: cur.end_inclusive,
            });
        }
    }
    *set = next;
}

fn intersect_seq_set(set: &[SeqRange], query: SeqRange) -> Vec<SeqRange> {
    let mut out = Vec::new();
    for r in set {
        let lo = r.start.max(query.start);
        let hi = r.end_inclusive.min(query.end_inclusive);
        if lo <= hi {
            out.push(SeqRange {
                start: lo,
                end_inclusive: hi,
            });
        }
    }
    out
}

/// Health and persistence disposition of the historical backfill source replica `B` (D2 rule 4, M2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackfillSourceState {
    /// Replica has no unbackfilled historical gaps.
    NoneNeeded,
    /// Authoritative source peer `B` is reachable; router can fall back to `B` for missing slices.
    PeerHealthy { source_node: NodeId },
    /// `B` is temporarily unreachable (`DOWN`); control plane preserves `B`'s tablet data and forbids GC.
    PeerTemporarilyOffline { source_node: NodeId },
    /// Operator explicitly confirmed `B`'s disk is permanently destroyed; unbackfilled range is permanently lost.
    PermanentDataLossConfirmed {
        source_node: NodeId,
        lost_epoch: Epoch,
    },
}

/// Actionable classification attached to a [`CoverageGap`] (M2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GapDisposition {
    /// Local replica is still backfilling, but source peer `source_node` is healthy and can serve fallback reads.
    RepairInProgressCanFallback { source_node: NodeId },
    /// Source peer `source_node` is temporarily offline; fail-closed 503 with retryable gap details, preserve `B`'s disk.
    PeerTemporarilyOffline { source_node: NodeId },
    /// Operator confirmed permanent disk loss on `source_node`; report exact lost logical coordinates.
    PermanentDataLoss {
        source_node: NodeId,
        lost_epoch: Epoch,
        lost_seq_ranges: Vec<SeqRange>,
        lost_time_ranges: Vec<TimeRange>,
    },
}

/// Structured logical coverage gap reported on fail-closed reads (D7 / D8 / M2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoverageGap {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub missing_seq_ranges: Vec<SeqRange>,
    pub missing_time_ranges: Vec<TimeRange>,
    pub disposition: GapDisposition,
}

/// Result of checking a replica's [`CoverageManifest`] for `[query_start, query_end]` at `required_seq`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoverageCheck {
    /// Replica holds complete data and index coverage for the requested window up to `required_seq`.
    Complete,
    /// Replica's `committed_seq` has not yet reached `required_seq`.
    WatermarkLagging {
        committed_seq: TabletSeq,
        required_seq: TabletSeq,
    },
    /// Query window intersects unbackfilled historical slices.
    Gap(CoverageGap),
}

/// Milestone summary emitted to the control plane when an epoch switch or backfill segment completes (D1 / D8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoverageMilestone {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub committed_seq: TabletSeq,
    pub remaining_pending_time_ranges: Vec<TimeRange>,
    pub fully_caught_up: bool,
}

/// Per-tablet logical coverage manifest replacing physical-part-seq `ReadGap` (Contract Item 6, D8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoverageManifest {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub epoch: Epoch,
    pub committed_seq: TabletSeq,
    covered_seqs: Vec<SeqRange>,
    covered_time_ranges: Vec<TimeRange>,
    pending_seq_ranges: Vec<SeqRange>,
    pending_time_ranges: Vec<TimeRange>,
    /// Set when historical time bounds could not be narrowed (`ROADMAP.md` missing-range rule).
    unknown_time_bounds_pending: bool,
    cursor: Option<BackfillCursor>,
    backfill_source: BackfillSourceState,
}

impl CoverageManifest {
    /// Positive time hints already include gaps between samples of a single commit.
    /// Keep a few disjoint hints for diagnostics without tracking every scrape forever.
    /// Completion is proved by sequence coverage and the independent, exact pending sets.
    pub const MAX_COVERED_TIME_RANGES: usize = 16;
    /// Maximum exact `pending_time_ranges` intervals accepted by the manifest decoder.
    pub const MAX_PENDING_TIME_RANGES: usize = 1 << 20;
    /// Maximum `covered_seqs` or `pending_seq_ranges` intervals accepted by the manifest decoder.
    pub const MAX_SEQ_RANGES: usize = 1 << 20;

    /// Creates an empty/complete manifest for a fresh replica with no missing historical slices.
    pub fn new_full(
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
    ) -> Self {
        Self {
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            committed_seq: TabletSeq::ZERO,
            covered_seqs: Vec::new(),
            covered_time_ranges: Vec::new(),
            pending_seq_ranges: Vec::new(),
            pending_time_ranges: Vec::new(),
            unknown_time_bounds_pending: false,
            cursor: None,
            backfill_source: BackfillSourceState::NoneNeeded,
        }
    }

    /// Enrolls a new secondary `C` at `epoch` that immediately accepts new writes `> backfill_cut_seq`
    /// while backfilling `1..=backfill_cut_seq` in the background from `source_node` (D2 rule 4, D8).
    pub fn new_enrolling_with_backfill(
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        backfill_cut_seq: TabletSeq,
        historical_time_range: Option<TimeRange>,
        source_node: NodeId,
    ) -> Result<Self> {
        if !source_node.is_valid() {
            return Err(ContractError::InvalidArgument(
                "backfill source_node must be valid",
            ));
        }
        if backfill_cut_seq == TabletSeq::ZERO {
            return Ok(Self::new_full(scope_group, tablet_id, slot_range, epoch));
        }
        let pending_seq = SeqRange::new(TabletSeq::FIRST, backfill_cut_seq)?;
        let (pending_time_ranges, unknown_time_bounds_pending) = match historical_time_range {
            Some(tr) => (vec![tr], false),
            None => (Vec::new(), true),
        };
        Ok(Self {
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            committed_seq: backfill_cut_seq,
            covered_seqs: Vec::new(),
            covered_time_ranges: Vec::new(),
            pending_seq_ranges: vec![pending_seq],
            pending_time_ranges,
            unknown_time_bounds_pending,
            cursor: None,
            backfill_source: BackfillSourceState::PeerHealthy { source_node },
        })
    }

    #[inline]
    pub fn covered_seqs(&self) -> &[SeqRange] {
        &self.covered_seqs
    }

    /// Conservative bounds for held samples. Never infer completion from these hints.
    #[inline]
    pub fn covered_time_ranges(&self) -> &[TimeRange] {
        &self.covered_time_ranges
    }

    #[inline]
    pub fn pending_seq_ranges(&self) -> &[SeqRange] {
        &self.pending_seq_ranges
    }

    #[inline]
    pub fn pending_time_ranges(&self) -> &[TimeRange] {
        &self.pending_time_ranges
    }

    #[inline]
    pub const fn backfill_source(&self) -> BackfillSourceState {
        self.backfill_source
    }

    /// Returns `true` iff all historical backfill obligations have been durably installed.
    #[inline]
    pub fn is_fully_caught_up(&self) -> bool {
        self.pending_seq_ranges.is_empty()
            && self.pending_time_ranges.is_empty()
            && !self.unknown_time_bounds_pending
    }

    /// Records newly committed foreground writes `seq_range` (and optional sample `[min_ts, max_ts]`).
    pub fn record_committed_write(
        &mut self,
        seq_range: SeqRange,
        sample_time_range: Option<TimeRange>,
    ) -> Result<()> {
        if seq_range_subtract_len(&self.pending_seq_ranges, seq_range) > Self::MAX_SEQ_RANGES
            || seq_range_insert_len(&self.covered_seqs, seq_range) > Self::MAX_SEQ_RANGES
        {
            return Err(ContractError::InvalidArgument(
                "CoverageManifest SeqRange count exceeds manifest limit",
            ));
        }
        if seq_range.end_inclusive > self.committed_seq {
            self.committed_seq = seq_range.end_inclusive;
        }
        subtract_seq_range(&mut self.pending_seq_ranges, seq_range);
        insert_coalesced_seq_range(&mut self.covered_seqs, seq_range);

        if let Some(tr) = sample_time_range {
            self.record_committed_time_range(tr);
        }
        Ok(())
    }

    /// Returns `true` iff every sequence in `query` is already accounted for in `covered_seqs ∪ pending_seq_ranges`.
    pub fn is_seq_range_accounted(&self, query: SeqRange) -> bool {
        let mut rem = vec![query];
        for c in &self.covered_seqs {
            subtract_seq_range(&mut rem, *c);
        }
        for p in &self.pending_seq_ranges {
            subtract_seq_range(&mut rem, *p);
        }
        rem.is_empty()
    }

    pub fn backfill_cursor(&self) -> Option<BackfillCursor> {
        self.cursor
    }

    pub fn record_backfill_page(&mut self, next: BackfillCursor) -> Result<CoverageMilestone> {
        let pending = self
            .pending_time_ranges
            .first()
            .copied()
            .unwrap_or(Self::ALL_TIME);
        let (_, series, timestamp, epoch, seq) = next.after;
        if self.pending_seq_ranges.is_empty()
            || epoch == 0
            || epoch > self.epoch.0
            || seq == 0
            || seq > self.committed_seq.0
            || next.window.min_ts != pending.min_ts
            || !pending.contains_range(next.window)
            || !(next.window.min_ts..=next.window.max_ts).contains(&timestamp)
            || !self.slot_range.contains(series.slot())
            || self
                .cursor
                .is_some_and(|old| old.window != next.window || old.after >= next.after)
        {
            return Err(ContractError::InvalidArgument("invalid backfill cursor"));
        }
        self.cursor = Some(next);
        Ok(self.milestone())
    }

    /// Atomically installs a verified historical backfill slice covering `time_range` (and optional `seq_range`).
    ///
    /// Once all `pending_time_ranges` of a time-partitioned historical backfill are installed,
    /// the historical `pending_seq_ranges` obligation is complete and coalesces with foreground `covered_seqs`.
    pub fn install_backfill_slice(
        &mut self,
        seq_range: Option<SeqRange>,
        time_range: TimeRange,
    ) -> Result<CoverageMilestone> {
        TimeRange::inclusive(time_range.min_ts, time_range.max_ts)?;
        self.apply_backfill_slice(seq_range, time_range)?;
        Ok(self.milestone())
    }

    /// Installs a verified time window just like `install_backfill_slice(None, window)`,
    /// without copying the entire pending set into a milestone during replay.
    pub fn install_backfill_window(&mut self, window: TimeRange) -> Result<()> {
        TimeRange::inclusive(window.min_ts, window.max_ts)?;
        self.apply_backfill_slice(None, window)
    }

    fn apply_backfill_slice(
        &mut self,
        seq_range: Option<SeqRange>,
        time_range: TimeRange,
    ) -> Result<()> {
        let next_pending_seqs =
            seq_range.map(|sr| seq_range_subtract_len(&self.pending_seq_ranges, sr));
        let completes_all_pending_seqs = next_pending_seqs == Some(0);
        let next_pending_times = if completes_all_pending_seqs {
            0
        } else {
            time_range_subtract_len(&self.pending_time_ranges, time_range)
        };
        if next_pending_times > Self::MAX_PENDING_TIME_RANGES {
            return Err(ContractError::InvalidArgument(
                "CoverageManifest pending_time_ranges count exceeds manifest limit",
            ));
        }
        if let Some(sr) = seq_range {
            if next_pending_seqs.is_some_and(|n| n > Self::MAX_SEQ_RANGES)
                || seq_range_insert_len(&self.covered_seqs, sr) > Self::MAX_SEQ_RANGES
            {
                return Err(ContractError::InvalidArgument(
                    "CoverageManifest SeqRange count exceeds manifest limit",
                ));
            }
        } else if !self.unknown_time_bounds_pending
            && next_pending_times == 0
            && !self.pending_seq_ranges.is_empty()
            && self.covered_seqs.len() + self.pending_seq_ranges.len() > Self::MAX_SEQ_RANGES
        {
            let mut merged = self.covered_seqs.clone();
            for &completed in &self.pending_seq_ranges {
                insert_coalesced_seq_range(&mut merged, completed);
            }
            if merged.len() > Self::MAX_SEQ_RANGES {
                return Err(ContractError::InvalidArgument(
                    "CoverageManifest SeqRange count exceeds manifest limit",
                ));
            }
        }

        self.cursor = None;
        subtract_time_range(&mut self.pending_time_ranges, time_range);
        self.record_committed_time_range(time_range);

        if let Some(sr) = seq_range {
            if sr.end_inclusive > self.committed_seq {
                self.committed_seq = sr.end_inclusive;
            }
            subtract_seq_range(&mut self.pending_seq_ranges, sr);
            insert_coalesced_seq_range(&mut self.covered_seqs, sr);
            if self.pending_seq_ranges.is_empty() {
                self.unknown_time_bounds_pending = false;
                self.pending_time_ranges.clear();
            }
        } else if !self.unknown_time_bounds_pending && self.pending_time_ranges.is_empty() {
            for completed in self.pending_seq_ranges.drain(..) {
                insert_coalesced_seq_range(&mut self.covered_seqs, completed);
            }
        }

        if self.is_fully_caught_up() {
            self.backfill_source = BackfillSourceState::NoneNeeded;
        }
        Ok(())
    }

    fn milestone(&self) -> CoverageMilestone {
        CoverageMilestone {
            scope_group: self.scope_group,
            tablet_id: self.tablet_id,
            epoch: self.epoch,
            committed_seq: self.committed_seq,
            remaining_pending_time_ranges: self.pending_time_ranges.clone(),
            fully_caught_up: self.is_fully_caught_up(),
        }
    }

    /// The whole time axis, used as the pending time range of a sequence range whose rows may
    /// have any timestamp. Installing time windows shrinks it durably, so an interrupted copy
    /// resumes where it stopped, and the sequence range completes with the last window.
    pub const ALL_TIME: TimeRange = TimeRange {
        min_ts: i64::MIN,
        max_ts: i64::MAX,
    };

    /// Re-enrolls a returning replica as a backfilling secondary at `epoch` and `cut`. Its own
    /// rows through `keep` stay covered, including those above its old commit point
    /// `local_committed`; `(keep, cut]` becomes pending over all time, to be copied from
    /// `source_node`. Ranges it was still missing stay pending.
    pub fn rejoin(
        &self,
        epoch: Epoch,
        local_committed: TabletSeq,
        keep: TabletSeq,
        cut: TabletSeq,
        source_node: NodeId,
    ) -> Result<Self> {
        if !epoch.is_nonzero() || epoch < self.epoch || keep > cut {
            return Err(ContractError::InvalidArgument(
                "rejoin requires a newer epoch and keep <= cut",
            ));
        }
        let mut next = self.clone();
        next.cursor = None;
        next.epoch = epoch;
        next.committed_seq = cut;
        if keep > local_committed {
            let kept = SeqRange::new(TabletSeq(local_committed.0 + 1), keep)?;
            subtract_seq_range(&mut next.pending_seq_ranges, kept);
            insert_coalesced_seq_range(&mut next.covered_seqs, kept);
        }
        if cut > keep {
            let missing = SeqRange::new(TabletSeq(keep.0 + 1), cut)?;
            subtract_seq_range(&mut next.covered_seqs, missing);
            insert_coalesced_seq_range(&mut next.pending_seq_ranges, missing);
            next.pending_time_ranges = vec![Self::ALL_TIME];
            next.unknown_time_bounds_pending = false;
        }
        if next.covered_seqs.len() > Self::MAX_SEQ_RANGES
            || next.pending_seq_ranges.len() > Self::MAX_SEQ_RANGES
            || next.pending_time_ranges.len() > Self::MAX_PENDING_TIME_RANGES
        {
            return Err(ContractError::InvalidArgument(
                "CoverageManifest interval count exceeds manifest limit",
            ));
        }
        next.backfill_source = if next.is_fully_caught_up() {
            BackfillSourceState::NoneNeeded
        } else {
            if !source_node.is_valid() {
                return Err(ContractError::InvalidArgument(
                    "backfill source_node must be valid",
                ));
            }
            BackfillSourceState::PeerHealthy { source_node }
        };
        Ok(next)
    }

    /// Widen only the positive time hints. In particular, foreground commits may
    /// straddle an entire pending window without filling any of its history.
    pub fn record_committed_time_range(&mut self, time_range: TimeRange) {
        let hints = &mut self.covered_time_ranges;
        insert_coalesced_time_range(hints, time_range);
        if hints.len() > Self::MAX_COVERED_TIME_RANGES {
            hints[0].max_ts = hints[hints.len() - 1].max_ts;
            hints.truncate(1);
        }
    }

    /// The earliest and latest covered timestamps, if any.
    pub fn covered_time_bounds(&self) -> Option<TimeRange> {
        Some(TimeRange {
            min_ts: self.covered_time_ranges.first()?.min_ts,
            max_ts: self.covered_time_ranges.last()?.max_ts,
        })
    }

    /// Updates the status of backfill source peer `B` during secondary-fault handling (M2).
    pub fn set_backfill_source_state(&mut self, state: BackfillSourceState) {
        if !self.is_fully_caught_up() {
            self.backfill_source = state;
        }
    }

    /// Advances `self.epoch` monotonically for an incumbent replica surviving reconfiguration (M1-G4).
    pub fn advance_epoch(&mut self, new_epoch: Epoch) -> Result<()> {
        if !new_epoch.is_nonzero() || new_epoch < self.epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch: new_epoch,
                fenced_epoch: self.epoch,
            });
        }
        self.epoch = new_epoch;
        Ok(())
    }

    /// Evaluates whether `[query_range.min_ts, query_range.max_ts]` is completely covered at `required_seq`.
    pub fn evaluate_query(&self, required_seq: TabletSeq, query_range: TimeRange) -> CoverageCheck {
        if self.committed_seq < required_seq {
            return CoverageCheck::WatermarkLagging {
                committed_seq: self.committed_seq,
                required_seq,
            };
        }
        if self.is_fully_caught_up() {
            return CoverageCheck::Complete;
        }

        let missing_time_ranges = if self.unknown_time_bounds_pending {
            vec![query_range]
        } else {
            intersect_time_set(&self.pending_time_ranges, query_range)
        };

        if missing_time_ranges.is_empty() {
            return CoverageCheck::Complete;
        }

        let disposition = match self.backfill_source {
            BackfillSourceState::PeerHealthy { source_node } => {
                GapDisposition::RepairInProgressCanFallback { source_node }
            }
            BackfillSourceState::NoneNeeded => GapDisposition::RepairInProgressCanFallback {
                source_node: NodeId::INVALID,
            },
            BackfillSourceState::PeerTemporarilyOffline { source_node } => {
                GapDisposition::PeerTemporarilyOffline { source_node }
            }
            BackfillSourceState::PermanentDataLossConfirmed {
                source_node,
                lost_epoch,
            } => GapDisposition::PermanentDataLoss {
                source_node,
                lost_epoch,
                lost_seq_ranges: self.pending_seq_ranges.clone(),
                lost_time_ranges: if self.unknown_time_bounds_pending {
                    vec![query_range]
                } else {
                    self.pending_time_ranges.clone()
                },
            },
        };

        CoverageCheck::Gap(CoverageGap {
            scope_group: self.scope_group,
            tablet_id: self.tablet_id,
            epoch: self.epoch,
            missing_seq_ranges: self.pending_seq_ranges.clone(),
            missing_time_ranges,
            disposition,
        })
    }

    /// Fail-closed gate for serving a query directly from this replica without further peer fallback.
    pub fn require_local_query_complete(
        &self,
        required_seq: TabletSeq,
        query_range: TimeRange,
    ) -> Result<()> {
        match self.evaluate_query(required_seq, query_range) {
            CoverageCheck::Complete => Ok(()),
            CoverageCheck::WatermarkLagging {
                committed_seq,
                required_seq,
            } => Err(ContractError::ReadWatermarkNotReached {
                tablet_id: self.tablet_id,
                committed_seq,
                required_seq,
            }),
            CoverageCheck::Gap(gap) => Err(ContractError::CoverageGap(Box::new(gap))),
        }
    }

    /// Returns `true` iff `self.covered_seqs` completely covers `[seq_range.start, seq_range.end_inclusive]`.
    pub fn covered_seqs_contains(&self, seq_range: SeqRange) -> bool {
        self.covered_seqs
            .iter()
            .any(|c| c.start <= seq_range.start && seq_range.end_inclusive <= c.end_inclusive)
    }

    /// Verifies that this replica itself holds complete, gap-free coverage for `(seq_range, time_range)`
    /// before exporting a logical slice (R2-DEF-2).
    ///
    /// Prevents a `Backfilling` or `RetainedSource` replica from exporting a phantom 0-sample slice
    /// over its own unbackfilled `pending_seq_ranges` / `pending_time_ranges` holes.
    pub fn ensure_slice_exportable(
        &self,
        seq_range: SeqRange,
        time_range: TimeRange,
    ) -> Result<()> {
        if self.committed_seq < seq_range.end_inclusive {
            return Err(ContractError::ReadWatermarkNotReached {
                tablet_id: self.tablet_id,
                committed_seq: self.committed_seq,
                required_seq: seq_range.end_inclusive,
            });
        }

        let mut missing_seqs = intersect_seq_set(&self.pending_seq_ranges, seq_range);
        if !self.covered_seqs_contains(seq_range) && missing_seqs.is_empty() {
            let mut uncovered = vec![seq_range];
            for covered in &self.covered_seqs {
                subtract_seq_range(&mut uncovered, *covered);
            }
            missing_seqs = uncovered;
        }

        let missing_times = if self.unknown_time_bounds_pending {
            vec![time_range]
        } else {
            intersect_time_set(&self.pending_time_ranges, time_range)
        };

        if missing_seqs.is_empty() && missing_times.is_empty() {
            return Ok(());
        }

        let disposition = match self.backfill_source {
            BackfillSourceState::PeerHealthy { source_node } => {
                GapDisposition::RepairInProgressCanFallback { source_node }
            }
            BackfillSourceState::NoneNeeded => GapDisposition::RepairInProgressCanFallback {
                source_node: NodeId::INVALID,
            },
            BackfillSourceState::PeerTemporarilyOffline { source_node } => {
                GapDisposition::PeerTemporarilyOffline { source_node }
            }
            BackfillSourceState::PermanentDataLossConfirmed {
                source_node,
                lost_epoch,
            } => GapDisposition::PermanentDataLoss {
                source_node,
                lost_epoch,
                lost_seq_ranges: missing_seqs.clone(),
                lost_time_ranges: missing_times.clone(),
            },
        };

        Err(ContractError::CoverageGap(Box::new(CoverageGap {
            scope_group: self.scope_group,
            tablet_id: self.tablet_id,
            epoch: self.epoch,
            missing_seq_ranges: missing_seqs,
            missing_time_ranges: missing_times,
            disposition,
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_tail_splits_and_out_of_order_cuts_preserve_exact_membership() {
        let mut times = vec![CoverageManifest::ALL_TIME];
        let mut seqs = vec![SeqRange::new(TabletSeq::FIRST, TabletSeq(u64::MAX)).unwrap()];
        let mut remaining = [true; 16];
        // Split the tail twice, revisit the head, span several gaps, then
        // trim the suffix and remove an already completed range.
        for (lo, hi) in [(3, 4), (8, 9), (1, 1), (2, 6), (11, 15), (13, 14), (0, 10)] {
            remaining[lo..=hi].fill(false);
            let timestamp = |i: usize| {
                if i == 15 {
                    i64::MAX
                } else {
                    i64::MIN + i as i64
                }
            };
            let sequence = |i: usize| {
                if i == 15 {
                    TabletSeq(u64::MAX)
                } else {
                    TabletSeq(1 + i as u64)
                }
            };
            subtract_time_range(
                &mut times,
                TimeRange::inclusive(timestamp(lo), timestamp(hi)).unwrap(),
            );
            subtract_seq_range(
                &mut seqs,
                SeqRange::new(sequence(lo), sequence(hi)).unwrap(),
            );
            for (i, &missing) in remaining.iter().enumerate() {
                assert_eq!(
                    times
                        .iter()
                        .any(|r| (r.min_ts..=r.max_ts).contains(&timestamp(i))),
                    missing
                );
                assert_eq!(
                    seqs.iter()
                        .any(|r| (r.start..=r.end_inclusive).contains(&sequence(i))),
                    missing
                );
            }
        }
        assert!(times.is_empty() && seqs.is_empty());
    }

    #[test]
    fn replay_window_rejects_inverted_bounds_before_mutating_history() {
        let mut cm = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Epoch(1),
            TabletSeq(3),
            Some(CoverageManifest::ALL_TIME),
            NodeId(2),
        )
        .unwrap();
        let original = cm.clone();
        assert!(cm
            .install_backfill_window(TimeRange {
                min_ts: 1,
                max_ts: -1
            })
            .is_err());
        assert_eq!(cm, original);
        cm.install_backfill_window(CoverageManifest::ALL_TIME)
            .unwrap();
        assert!(cm.is_fully_caught_up());
        assert_eq!(cm.backfill_source(), BackfillSourceState::NoneNeeded);
        assert_eq!(
            cm.covered_seqs(),
            &[SeqRange::new(TabletSeq::FIRST, TabletSeq(3)).unwrap()]
        );
    }

    #[test]
    fn foreground_time_hints_are_bounded_even_while_history_is_missing() {
        let history = TimeRange::inclusive(-500, 500).unwrap();
        let mut manifest = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(7),
            SlotRange::new(0, 127).unwrap(),
            Epoch(2),
            TabletSeq(1),
            Some(history),
            NodeId(2),
        )
        .unwrap();
        let middle = TimeRange::inclusive(-10, 10).unwrap();
        manifest.install_backfill_slice(None, middle).unwrap();
        let holes = manifest.pending_time_ranges().to_vec();
        assert_eq!(holes.len(), 2);
        for seq in 2..=20_000 {
            let ts = seq as i64 * 5_000;
            manifest
                .record_committed_write(
                    SeqRange::single(TabletSeq(seq)).unwrap(),
                    Some(TimeRange::inclusive(ts, ts).unwrap()),
                )
                .unwrap();
            assert!(
                manifest.covered_time_ranges().len() <= CoverageManifest::MAX_COVERED_TIME_RANGES
            );
        }
        manifest.record_committed_time_range(TimeRange::inclusive(i64::MIN, i64::MIN).unwrap());
        let committed = manifest.committed_seq;
        assert_eq!(
            manifest.covered_time_bounds(),
            Some(TimeRange::inclusive(i64::MIN, 100_000_000).unwrap())
        );
        assert_eq!(manifest.pending_time_ranges(), holes);
        assert!(matches!(
            manifest.evaluate_query(committed, middle),
            CoverageCheck::Complete
        ));
        let CoverageCheck::Gap(gap) = manifest.evaluate_query(committed, history) else {
            panic!("foreground hints hid missing history");
        };
        assert_eq!(gap.missing_time_ranges, holes);
        let first_seq = SeqRange::single(TabletSeq(1)).unwrap();
        assert!(manifest
            .ensure_slice_exportable(first_seq, history)
            .is_err());
        for hole in holes {
            manifest.install_backfill_slice(None, hole).unwrap();
        }
        assert!(manifest.is_fully_caught_up());
        manifest
            .ensure_slice_exportable(first_seq, history)
            .unwrap();
    }

    #[test]
    fn progressive_backfill_coalesces_segments_and_reports_exact_missing_subintervals() {
        // Historical range [1000, 4000) split into [1000, 2000), [2000, 3000), [3000, 4000),
        // while new foreground writes cover [4000, 5000].
        let range = SlotRange::new(0, 127).expect("slot range");
        let hist = TimeRange::half_open(1_000, 4_000).expect("hist");
        let mut manifest = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(7),
            range,
            Epoch(2),
            TabletSeq(100),
            Some(hist),
            NodeId(2),
        )
        .expect("enrolling manifest");

        // Foreground writes 101..=120 covering [4000, 5000]
        manifest
            .record_committed_write(
                SeqRange::new(TabletSeq(101), TabletSeq(120)).expect("seqs"),
                Some(TimeRange::inclusive(4_000, 5_000).expect("fg time")),
            )
            .expect("record fg");

        // Query purely in foreground [4100, 4900] succeeds immediately!
        assert_eq!(
            manifest.evaluate_query(
                TabletSeq(120),
                TimeRange::inclusive(4_100, 4_900).expect("q_fg")
            ),
            CoverageCheck::Complete
        );

        // Install outer segments [1000, 2000) and [3000, 4000), leaving middle hole [2000, 3000) = [2000, 2999]
        let m1 = manifest
            .install_backfill_slice(None, TimeRange::half_open(1_000, 2_000).expect("s1"))
            .expect("install s1");
        assert!(!m1.fully_caught_up);

        let m3 = manifest
            .install_backfill_slice(None, TimeRange::half_open(3_000, 4_000).expect("s3"))
            .expect("install s3");
        assert!(!m3.fully_caught_up);
        // [3000, 3999] + [4000, 5000] already coalesced into [3000, 5000]!
        assert_eq!(
            manifest.covered_time_ranges(),
            &[
                TimeRange {
                    min_ts: 1_000,
                    max_ts: 1_999
                },
                TimeRange {
                    min_ts: 3_000,
                    max_ts: 5_000
                },
            ]
        );

        // Query spanning [1500, 3500] reports ONLY the exact missing middle interval [2000, 2999]!
        let q_span = TimeRange::inclusive(1_500, 3_500).expect("q_span");
        match manifest.evaluate_query(TabletSeq(120), q_span) {
            CoverageCheck::Gap(gap) => {
                assert_eq!(
                    gap.missing_time_ranges,
                    vec![TimeRange {
                        min_ts: 2_000,
                        max_ts: 2_999
                    }]
                );
                assert_eq!(
                    gap.disposition,
                    GapDisposition::RepairInProgressCanFallback {
                        source_node: NodeId(2)
                    }
                );
            }
            other => panic!("expected Gap, got {other:?}"),
        }

        // M2 secondary fault: source peer B goes temporarily offline -> PeerTemporarilyOffline
        manifest.set_backfill_source_state(BackfillSourceState::PeerTemporarilyOffline {
            source_node: NodeId(2),
        });
        match manifest.require_local_query_complete(TabletSeq(120), q_span) {
            Err(ContractError::CoverageGap(gap)) => {
                assert_eq!(
                    gap.disposition,
                    GapDisposition::PeerTemporarilyOffline {
                        source_node: NodeId(2)
                    }
                );
            }
            other => panic!("expected PeerTemporarilyOffline gap error, got {other:?}"),
        }

        // Source peer B recovers, installs missing [2000, 3000) -> all intervals coalesce into [1000, 5000] & seqs [1..=120]!
        manifest.set_backfill_source_state(BackfillSourceState::PeerHealthy {
            source_node: NodeId(2),
        });
        let m2 = manifest
            .install_backfill_slice(None, TimeRange::half_open(2_000, 3_000).expect("s2"))
            .expect("install s2");
        assert!(m2.fully_caught_up);
        assert!(manifest.is_fully_caught_up());
        assert_eq!(
            manifest.covered_time_ranges(),
            &[TimeRange {
                min_ts: 1_000,
                max_ts: 5_000
            }]
        );
        assert_eq!(
            manifest.covered_seqs(),
            &[SeqRange {
                start: TabletSeq(1),
                end_inclusive: TabletSeq(120),
            }]
        );
        assert!(manifest
            .require_local_query_complete(TabletSeq(120), q_span)
            .is_ok());
    }

    #[test]
    fn permanent_data_loss_only_announced_upon_explicit_confirmation() {
        let range = SlotRange::new(0, 127).expect("range");
        let hist = TimeRange::half_open(10_000, 20_000).expect("hist");
        let mut manifest = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId(1),
            TabletId(3),
            range,
            Epoch(4),
            TabletSeq(50),
            Some(hist),
            NodeId(1),
        )
        .expect("manifest");

        manifest.set_backfill_source_state(BackfillSourceState::PermanentDataLossConfirmed {
            source_node: NodeId(1),
            lost_epoch: Epoch(3),
        });

        let query = TimeRange::inclusive(15_000, 18_000).expect("q");
        match manifest.require_local_query_complete(TabletSeq(50), query) {
            Err(ContractError::CoverageGap(gap)) => {
                assert_eq!(
                    gap.disposition,
                    GapDisposition::PermanentDataLoss {
                        source_node: NodeId(1),
                        lost_epoch: Epoch(3),
                        lost_seq_ranges: vec![SeqRange {
                            start: TabletSeq(1),
                            end_inclusive: TabletSeq(50),
                        }],
                        lost_time_ranges: vec![TimeRange {
                            min_ts: 10_000,
                            max_ts: 19_999,
                        }],
                    }
                );
            }
            other => panic!("expected PermanentDataLoss, got {other:?}"),
        }
    }

    #[test]
    fn coalesced_time_and_seq_inserts_handle_many_disjoint_and_out_of_order_merges() {
        let mut times = Vec::new();
        for i in 0..50_000_i64 {
            let ts = i * 1_000;
            insert_coalesced_time_range(
                &mut times,
                TimeRange {
                    min_ts: ts,
                    max_ts: ts,
                },
            );
        }
        assert_eq!(times.len(), 50_000);
        // Merge a bridge spanning 10..20 inclusive out of order.
        insert_coalesced_time_range(
            &mut times,
            TimeRange {
                min_ts: 10_000,
                max_ts: 20_000,
            },
        );
        assert_eq!(times.len(), 50_000 - 10);
        assert_eq!(
            times[10],
            TimeRange {
                min_ts: 10_000,
                max_ts: 20_000
            }
        );
        // Touching adjacent range at head.
        insert_coalesced_time_range(
            &mut times,
            TimeRange {
                min_ts: -5,
                max_ts: -1,
            },
        );
        assert_eq!(
            times[0],
            TimeRange {
                min_ts: -5,
                max_ts: 0
            }
        );

        let mut seqs = Vec::new();
        for i in 0..10_000_u64 {
            let s = i * 2 + 1;
            insert_coalesced_seq_range(
                &mut seqs,
                SeqRange {
                    start: TabletSeq(s),
                    end_inclusive: TabletSeq(s),
                },
            );
        }
        assert_eq!(seqs.len(), 10_000);
        insert_coalesced_seq_range(
            &mut seqs,
            SeqRange {
                start: TabletSeq(2),
                end_inclusive: TabletSeq(10),
            },
        );
        assert_eq!(
            seqs[0],
            SeqRange {
                start: TabletSeq(1),
                end_inclusive: TabletSeq(11)
            }
        );
    }
}
