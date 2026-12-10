// SPDX-License-Identifier: Apache-2.0
//! Logical coverage manifest (`CoverageManifest`), interval coalescing, and M2 secondary-fault gap classification.

use crate::error::{ContractError, Result};
use crate::ids::{Epoch, NodeId, ScopeGroupId, SlotRange, TabletId, TabletSeq};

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

fn coalesce_time_ranges(ranges: &mut Vec<TimeRange>) {
    if ranges.len() <= 1 {
        return;
    }
    ranges.sort_unstable_by_key(|r| (r.min_ts, r.max_ts));
    let mut merged: Vec<TimeRange> = Vec::with_capacity(ranges.len());
    for r in ranges.drain(..) {
        if let Some(last) = merged.last_mut() {
            if i128::from(last.max_ts) + 1 >= i128::from(r.min_ts) {
                last.max_ts = last.max_ts.max(r.max_ts);
                continue;
            }
        }
        merged.push(r);
    }
    *ranges = merged;
}

fn subtract_time_range(set: &mut Vec<TimeRange>, cut: TimeRange) {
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

fn coalesce_seq_ranges(ranges: &mut Vec<SeqRange>) {
    if ranges.len() <= 1 {
        return;
    }
    ranges.sort_unstable_by_key(|r| (r.start, r.end_inclusive));
    let mut merged: Vec<SeqRange> = Vec::with_capacity(ranges.len());
    for r in ranges.drain(..) {
        if let Some(last) = merged.last_mut() {
            if u128::from(last.end_inclusive.0) + 1 >= u128::from(r.start.0) {
                if r.end_inclusive > last.end_inclusive {
                    last.end_inclusive = r.end_inclusive;
                }
                continue;
            }
        }
        merged.push(r);
    }
    *ranges = merged;
}

fn subtract_seq_range(set: &mut Vec<SeqRange>, cut: SeqRange) {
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
    backfill_source: BackfillSourceState,
}

impl CoverageManifest {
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
            backfill_source: BackfillSourceState::PeerHealthy { source_node },
        })
    }

    #[inline]
    pub fn covered_seqs(&self) -> &[SeqRange] {
        &self.covered_seqs
    }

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
        if seq_range.end_inclusive > self.committed_seq {
            self.committed_seq = seq_range.end_inclusive;
        }
        subtract_seq_range(&mut self.pending_seq_ranges, seq_range);
        self.covered_seqs.push(seq_range);
        coalesce_seq_ranges(&mut self.covered_seqs);

        if let Some(tr) = sample_time_range {
            self.covered_time_ranges.push(tr);
            coalesce_time_ranges(&mut self.covered_time_ranges);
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

    /// Atomically installs a verified historical backfill slice covering `time_range` (and optional `seq_range`).
    ///
    /// Once all `pending_time_ranges` of a time-partitioned historical backfill are installed,
    /// the historical `pending_seq_ranges` obligation is complete and coalesces with foreground `covered_seqs`.
    pub fn install_backfill_slice(
        &mut self,
        seq_range: Option<SeqRange>,
        time_range: TimeRange,
    ) -> Result<CoverageMilestone> {
        subtract_time_range(&mut self.pending_time_ranges, time_range);
        self.covered_time_ranges.push(time_range);
        coalesce_time_ranges(&mut self.covered_time_ranges);

        if let Some(sr) = seq_range {
            if sr.end_inclusive > self.committed_seq {
                self.committed_seq = sr.end_inclusive;
            }
            subtract_seq_range(&mut self.pending_seq_ranges, sr);
            self.covered_seqs.push(sr);
            coalesce_seq_ranges(&mut self.covered_seqs);
            if self.pending_seq_ranges.is_empty() {
                self.unknown_time_bounds_pending = false;
                self.pending_time_ranges.clear();
            }
        } else if !self.unknown_time_bounds_pending && self.pending_time_ranges.is_empty() {
            for completed in self.pending_seq_ranges.drain(..) {
                self.covered_seqs.push(completed);
            }
            coalesce_seq_ranges(&mut self.covered_seqs);
        }

        if self.is_fully_caught_up() {
            self.backfill_source = BackfillSourceState::NoneNeeded;
        }

        Ok(CoverageMilestone {
            scope_group: self.scope_group,
            tablet_id: self.tablet_id,
            epoch: self.epoch,
            committed_seq: self.committed_seq,
            remaining_pending_time_ranges: self.pending_time_ranges.clone(),
            fully_caught_up: self.is_fully_caught_up(),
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
}
