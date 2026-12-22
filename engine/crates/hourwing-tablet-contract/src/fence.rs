// SPDX-License-Identifier: Apache-2.0
//! Epoch fencing (`TabletFenceState`), roll-forward promotion, divergent/clean rejoin disposition
//! (`RejoinDisposition`, DEF-1 / DEF-3 / DEF-7), and shared-WAL `checkpoint_cut_seq` tracking.

use crate::error::{ContractError, Result};
use crate::ids::{
    Epoch, ReadWatermark, SeriesId, SlotId, SlotRange, TabletId, TabletSeq, MAX_LOCAL_SERIES_ID,
};
use crate::series::PrimarySeriesAllocator;
use std::collections::BTreeMap;

/// Enrolled role of a local tablet replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TabletRole {
    Primary,
    Secondary,
    Learner,
    /// Read-only historical donor retained until the active `(Primary, Secondary)` pair verifies
    /// complete dual-replica coverage (used for D5.5 pending-GC migration sources, M1-G2 clean
    /// reconnecting replicas, and DEF-1 prefix-clamped divergent donors).
    RetainedSource,
    /// Quarantined replica (e.g., fenced old primary or detected divergence awaiting wipe & Learner rebuild).
    FencedIsolate,
}

impl TabletRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "Primary",
            Self::Secondary => "Secondary",
            Self::Learner => "Learner",
            Self::RetainedSource => "RetainedSource",
            Self::FencedIsolate => "FencedIsolate",
        }
    }
}

/// Contiguous sequence span `[start_seq, end_seq]` written under one `epoch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EpochSeqSpan {
    pub epoch: Epoch,
    pub start_seq: TabletSeq,
    pub end_seq: TabletSeq,
}

impl EpochSeqSpan {
    pub fn new(epoch: Epoch, start_seq: TabletSeq, end_seq: TabletSeq) -> Result<Self> {
        if !epoch.is_nonzero() || start_seq == TabletSeq::ZERO || start_seq > end_seq {
            return Err(ContractError::InvalidArgument(
                "EpochSeqSpan requires epoch >= 1 and 1 <= start_seq <= end_seq",
            ));
        }
        Ok(Self {
            epoch,
            start_seq,
            end_seq,
        })
    }
}

const ZERO_EPOCH_SPAN: EpochSeqSpan = EpochSeqSpan {
    epoch: Epoch::ZERO,
    start_seq: TabletSeq::ZERO,
    end_seq: TabletSeq::ZERO,
};

#[derive(Clone, Debug)]
enum LineageSpans {
    Inline([EpochSeqSpan; 2], u8),
    Heap(Vec<EpochSeqSpan>),
}

impl Default for LineageSpans {
    fn default() -> Self {
        Self::Inline([ZERO_EPOCH_SPAN; 2], 0)
    }
}

impl PartialEq for LineageSpans {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for LineageSpans {}

impl LineageSpans {
    const fn empty() -> Self {
        Self::Inline([ZERO_EPOCH_SPAN; 2], 0)
    }

    fn from_vec(spans: Vec<EpochSeqSpan>) -> Self {
        match spans.as_slice() {
            [] => Self::empty(),
            [a] => Self::Inline([*a, ZERO_EPOCH_SPAN], 1),
            [a, b] => Self::Inline([*a, *b], 2),
            _ => Self::Heap(spans),
        }
    }

    #[inline]
    fn as_slice(&self) -> &[EpochSeqSpan] {
        match self {
            Self::Inline(arr, len) => &arr[..usize::from(*len)],
            Self::Heap(v) => v.as_slice(),
        }
    }

    #[inline]
    fn last(&self) -> Option<&EpochSeqSpan> {
        self.as_slice().last()
    }

    #[inline]
    fn last_mut(&mut self) -> Option<&mut EpochSeqSpan> {
        match self {
            Self::Inline(arr, len) => {
                let n = usize::from(*len);
                if n == 0 {
                    None
                } else {
                    Some(&mut arr[n - 1])
                }
            }
            Self::Heap(v) => v.last_mut(),
        }
    }

    fn push(&mut self, span: EpochSeqSpan) {
        match self {
            Self::Inline(arr, len) => {
                let n = usize::from(*len);
                if n < 2 {
                    arr[n] = span;
                    *len += 1;
                } else {
                    let mut v = Vec::with_capacity(4);
                    v.extend_from_slice(&arr[..2]);
                    v.push(span);
                    *self = Self::Heap(v);
                }
            }
            Self::Heap(v) => v.push(span),
        }
    }
}

/// Contiguous `(tablet_seq -> originating epoch)` lineage of `(base_seq + 1)..=durable_seq` persisted in Manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineageHistory {
    base_seq: TabletSeq,
    spans: LineageSpans,
    /// Optional cumulative cryptographic digest at `durable_seq` for extra defense-in-depth.
    pub prefix_digest: Option<[u8; 32]>,
}

impl LineageHistory {
    /// Maximum contiguous epoch spans accepted by the manifest decoder.
    pub const MAX_SPANS: usize = 1 << 20;

    pub fn new() -> Self {
        Self::default()
    }

    /// Initializes lineage for a new secondary/learner enrolling immediately after `backfill_cut_seq` (D2 rule 4).
    pub const fn starting_after(backfill_cut_seq: TabletSeq) -> Self {
        Self {
            base_seq: backfill_cut_seq,
            spans: LineageSpans::empty(),
            prefix_digest: None,
        }
    }

    /// Constructs a validated lineage from pre-built contiguous non-decreasing `EpochSeqSpan`s.
    pub fn from_spans(base_seq: TabletSeq, spans: Vec<EpochSeqSpan>) -> Result<Self> {
        if spans.len() > Self::MAX_SPANS {
            return Err(ContractError::InvalidArgument(
                "LineageHistory span count exceeds manifest limit",
            ));
        }
        let mut expected_start = base_seq;
        let mut prev_epoch = Epoch::ZERO;
        for sp in &spans {
            if !sp.epoch.is_nonzero()
                || sp.start_seq == TabletSeq::ZERO
                || sp.start_seq > sp.end_seq
            {
                return Err(ContractError::InvalidArgument("invalid EpochSeqSpan"));
            }
            let next = expected_start.checked_next()?;
            if sp.start_seq != next || sp.epoch < prev_epoch {
                return Err(ContractError::InvalidArgument(
                    "EpochSeqSpans must be contiguous and non-decreasing in epoch",
                ));
            }
            expected_start = sp.end_seq;
            prev_epoch = sp.epoch;
        }
        Ok(Self {
            base_seq,
            spans: LineageSpans::from_vec(spans),
            prefix_digest: None,
        })
    }

    #[inline]
    pub const fn base_seq(&self) -> TabletSeq {
        self.base_seq
    }

    #[inline]
    pub fn spans(&self) -> &[EpochSeqSpan] {
        self.spans.as_slice()
    }

    pub fn durable_seq(&self) -> TabletSeq {
        self.spans.last().map_or(self.base_seq, |s| s.end_seq)
    }

    /// Appends the next contiguous `seq` under `epoch`.
    pub fn record_seq(&mut self, epoch: Epoch, seq: TabletSeq) -> Result<()> {
        if !epoch.is_nonzero() {
            return Err(ContractError::InvalidArgument(
                "lineage requires epoch >= 1",
            ));
        }
        let expected = self.durable_seq().checked_next()?;
        if seq != expected {
            return Err(ContractError::InvalidArgument(
                "lineage requires contiguous seq = durable_seq + 1",
            ));
        }
        if let Some(last) = self.spans.last_mut() {
            if last.epoch > epoch {
                return Err(ContractError::InvalidArgument(
                    "lineage epoch cannot move backwards",
                ));
            }
            if last.epoch == epoch {
                last.end_seq = seq;
                return Ok(());
            }
        }
        if self.spans.as_slice().len() >= Self::MAX_SPANS {
            return Err(ContractError::InvalidArgument(
                "LineageHistory span count exceeds manifest limit",
            ));
        }
        self.spans.push(EpochSeqSpan {
            epoch,
            start_seq: seq,
            end_seq: seq,
        });
        Ok(())
    }

    /// Looks up the originating `Epoch` for `seq` (`base_seq < seq <= durable_seq`).
    pub fn epoch_of(&self, seq: TabletSeq) -> Option<Epoch> {
        // Imports can validate thousands of receipts against the same
        // contiguous history. Avoid a full scan for each one.
        if seq <= self.base_seq {
            return None;
        }
        let spans = self.spans.as_slice();
        let index = spans.partition_point(|span| span.end_seq < seq);
        spans.get(index).map(|span| span.epoch)
    }
}

/// Exact cause why a rejoining replica diverged from the authoritative committed history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DivergenceReason {
    /// Local replica holds sequences beyond the authoritative durable tip.
    LocalAheadOfAuthoritative {
        local_durable_seq: TabletSeq,
        authoritative_durable_seq: TabletSeq,
    },
    /// At `first_divergent_seq`, local replica recorded a different `epoch` (e.g., isolated old primary tail).
    EpochMismatchAtSeq {
        first_divergent_seq: TabletSeq,
        local_epoch: Epoch,
        authoritative_epoch: Epoch,
    },
    /// Cumulative prefix digest at equal `durable_seq` disagrees.
    PrefixDigestMismatch,
}

/// Verdict of comparing a rejoining replica's local lineage against the authoritative replica (D2 rule 3, H2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineageVerdict {
    /// Local replica is a clean prefix of authoritative history and may catch up from `catchup_from_seq`.
    CleanPrefix { catchup_from_seq: TabletSeq },
    /// Local replica holds divergent uncommitted history; cannot be truncated in place.
    DivergentRequiresRebuild { reason: DivergenceReason },
}

/// Evaluates whether `local` is a valid prefix of `authoritative` or diverged (H2, overflow-safe at `u64::MAX` per DEF-7).
pub fn evaluate_lineage(local: &LineageHistory, authoritative: &LineageHistory) -> LineageVerdict {
    let local_end = local.durable_seq();
    let auth_end = authoritative.durable_seq();

    // Compare span-by-span first so an epoch mismatch inside `1..=min(local_end, auth_end)`
    // reports the exact `first_divergent_seq` even when `local_end > auth_end`.
    for l_span in local.spans.as_slice() {
        let mut cursor = l_span.start_seq.0;
        loop {
            let probe = TabletSeq(cursor);
            let Some(a_span) = authoritative
                .spans
                .as_slice()
                .iter()
                .find(|s| s.start_seq <= probe && probe <= s.end_seq)
            else {
                return LineageVerdict::DivergentRequiresRebuild {
                    reason: DivergenceReason::LocalAheadOfAuthoritative {
                        local_durable_seq: local_end,
                        authoritative_durable_seq: auth_end,
                    },
                };
            };
            if a_span.epoch != l_span.epoch {
                return LineageVerdict::DivergentRequiresRebuild {
                    reason: DivergenceReason::EpochMismatchAtSeq {
                        first_divergent_seq: probe,
                        local_epoch: l_span.epoch,
                        authoritative_epoch: a_span.epoch,
                    },
                };
            }
            let overlap_end = a_span.end_seq.0.min(l_span.end_seq.0);
            if overlap_end == l_span.end_seq.0 {
                break;
            }
            // Safe: `overlap_end < l_span.end_seq.0 <= u64::MAX`, so `+ 1` can never overflow `u64` (DEF-7).
            cursor = overlap_end + 1;
        }
    }

    if local_end > auth_end {
        return LineageVerdict::DivergentRequiresRebuild {
            reason: DivergenceReason::LocalAheadOfAuthoritative {
                local_durable_seq: local_end,
                authoritative_durable_seq: auth_end,
            },
        };
    }

    if local_end == auth_end {
        if let (Some(ld), Some(ad)) = (local.prefix_digest, authoritative.prefix_digest) {
            if ld != ad {
                return LineageVerdict::DivergentRequiresRebuild {
                    reason: DivergenceReason::PrefixDigestMismatch,
                };
            }
        }
    }

    LineageVerdict::CleanPrefix {
        catchup_from_seq: TabletSeq(local_end.0.saturating_add(1)),
    }
}

/// Pure protocol calculation of the longest common `(last_common_epoch, last_common_seq)` prefix
/// shared between `local` and `authoritative` without any external oracle (DEF-1, DEF-7 & R2-DEF-1).
///
/// Supports both genesis replicas (`local.base_seq == 0`) and non-genesis replicas enrolled via
/// `Backfilling` / `Learner` migration (`local.base_seq > 0`, seeding `last_common` from
/// `authoritative.epoch_of(local.base_seq)` and extending across matching `local.spans`).
/// Returns `None` if `authoritative.base_seq != 0`, `local.base_seq > authoritative.durable_seq()`,
/// `seq = 1` already diverged on a genesis replica, or `PrefixDigestMismatch` occurred.
pub fn longest_common_prefix_watermark(
    local: &LineageHistory,
    authoritative: &LineageHistory,
) -> Option<ReadWatermark> {
    if authoritative.base_seq != TabletSeq::ZERO || local.base_seq > authoritative.durable_seq() {
        return None;
    }
    if local.durable_seq() == authoritative.durable_seq() {
        if let (Some(ld), Some(ad)) = (local.prefix_digest, authoritative.prefix_digest) {
            if ld != ad {
                return None;
            }
        }
    }

    let mut last_common: Option<ReadWatermark> = if local.base_seq > TabletSeq::ZERO {
        let base_epoch = authoritative.epoch_of(local.base_seq)?;
        Some(ReadWatermark::new(base_epoch, local.base_seq))
    } else {
        None
    };

    'outer: for l_span in local.spans.as_slice() {
        let mut cursor = l_span.start_seq.0;
        loop {
            let probe = TabletSeq(cursor);
            let Some(a_span) = authoritative
                .spans
                .as_slice()
                .iter()
                .find(|s| s.start_seq <= probe && probe <= s.end_seq)
            else {
                break 'outer;
            };
            if a_span.epoch != l_span.epoch {
                break 'outer;
            }
            let overlap_end = a_span.end_seq.0.min(l_span.end_seq.0);
            last_common = Some(ReadWatermark::new(l_span.epoch, TabletSeq(overlap_end)));
            if overlap_end == l_span.end_seq.0 {
                break;
            }
            cursor = overlap_end + 1;
        }
    }
    last_common
}

/// Control-plane & storage action for a reconnecting old replica (M1-G2 TLC + DEF-1 GC barrier).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejoinDisposition {
    /// Local lineage diverged AND either the active pair already verified full dual-replica coverage
    /// (`active_pair_fully_covered == true`) OR the longest common prefix is empty (`last_common_seq == 0`):
    /// wipe entire local tablet and rebuild as `Learner` (H2).
    WipeAndRebuildAsLearner { reason: DivergenceReason },
    /// Local lineage diverged above `clamp_watermark`, **but** `!active_pair_fully_covered` AND
    /// `local` shares a non-empty committed prefix `1..=clamp_watermark.committed_seq` (DEF-1):
    /// MUST retain in [`TabletRole::RetainedSource`] with `donor_clamp = Some(clamp_watermark)` so a
    /// single permanent disk failure on the active pair never destroys the only surviving copy of
    /// `1..=clamp_watermark.committed_seq`, while strictly forbidding export of the divergent tail!
    /// Once `active_pair_fully_covered` becomes `true`, wipe and rebuild as `Learner`.
    RetainClampedPrefixDonor {
        clamp_watermark: ReadWatermark,
        reason: DivergenceReason,
    },
    /// Local lineage is a clean prefix while `!active_pair_fully_covered`:
    /// retain in [`TabletRole::RetainedSource`] (`donor_clamp = None`) as read-only historical donor.
    RetainAsReadOnlyDonor { catchup_from_seq: TabletSeq },
    /// Local lineage is a clean prefix AND `active_pair_fully_covered == true`:
    /// safe either to catch up from `catchup_from_seq` or physically retire & reclaim disk.
    SafeToRetireOrCatchUp { catchup_from_seq: TabletSeq },
}

/// Decides how to handle a rejoining replica given its lineage and whether the active replica pair
/// has verified complete dual-replica historical coverage (D2 rule 3/4, D5 step 5, M1-G2 + DEF-1).
pub fn decide_rejoin_disposition(
    local: &LineageHistory,
    authoritative: &LineageHistory,
    active_pair_fully_covered: bool,
) -> RejoinDisposition {
    match evaluate_lineage(local, authoritative) {
        LineageVerdict::DivergentRequiresRebuild { reason } => {
            if !active_pair_fully_covered {
                if let Some(clamp_watermark) = longest_common_prefix_watermark(local, authoritative)
                {
                    return RejoinDisposition::RetainClampedPrefixDonor {
                        clamp_watermark,
                        reason,
                    };
                }
            }
            RejoinDisposition::WipeAndRebuildAsLearner { reason }
        }
        LineageVerdict::CleanPrefix { catchup_from_seq } => {
            if active_pair_fully_covered {
                RejoinDisposition::SafeToRetireOrCatchUp { catchup_from_seq }
            } else {
                RejoinDisposition::RetainAsReadOnlyDonor { catchup_from_seq }
            }
        }
    }
}

/// Per-tablet durable fence, sequence, promotion roll-forward, `donor_clamp`, and `max_local_id` state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletFenceState {
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub fenced_epoch: Epoch,
    pub installed_epoch: Epoch,
    pub role: TabletRole,
    pub durable_seq: TabletSeq,
    pub committed_seq: TabletSeq,
    pub checkpoint_cut_seq: TabletSeq,
    /// Optional prefix watermark clamp when serving as a DEF-1 divergent `RetainedSource` donor.
    pub donor_clamp: Option<ReadWatermark>,
    pub max_local_by_slot: BTreeMap<SlotId, u64>,
    pub lineage: LineageHistory,
}

impl TabletFenceState {
    pub fn new(
        tablet_id: TabletId,
        slot_range: SlotRange,
        initial_epoch: Epoch,
        role: TabletRole,
    ) -> Result<Self> {
        if !tablet_id.is_valid() || !initial_epoch.is_nonzero() {
            return Err(ContractError::InvalidArgument(
                "tablet_id and initial_epoch must be >= 1",
            ));
        }
        Ok(Self {
            tablet_id,
            slot_range,
            fenced_epoch: initial_epoch,
            installed_epoch: initial_epoch,
            role,
            durable_seq: TabletSeq::ZERO,
            committed_seq: TabletSeq::ZERO,
            checkpoint_cut_seq: TabletSeq::ZERO,
            donor_clamp: None,
            max_local_by_slot: BTreeMap::new(),
            lineage: LineageHistory::new(),
        })
    }

    /// Enrolls a `Backfilling` secondary at `epoch` starting foreground writes immediately after `backfill_cut_seq`,
    /// synchronously inheriting and validating the primary's per-slot `max_local_by_slot` (M1-G2 TLC refinement).
    pub fn new_backfilling_secondary(
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        backfill_cut_seq: TabletSeq,
        primary_max_local_by_slot: BTreeMap<SlotId, u64>,
    ) -> Result<Self> {
        if !tablet_id.is_valid() || !epoch.is_nonzero() {
            return Err(ContractError::InvalidArgument(
                "tablet_id and epoch must be >= 1",
            ));
        }
        for (&slot, &local) in &primary_max_local_by_slot {
            if !slot_range.contains(slot) {
                return Err(ContractError::SlotOutOfRange {
                    slot,
                    expected: slot_range,
                });
            }
            if local == 0 || local > MAX_LOCAL_SERIES_ID {
                return Err(ContractError::InvalidSeriesId(
                    (u64::from(slot.0) << SeriesId::LOCAL_BITS) | (local & SeriesId::LOCAL_MASK),
                ));
            }
        }
        Ok(Self {
            tablet_id,
            slot_range,
            fenced_epoch: epoch,
            installed_epoch: epoch,
            role: TabletRole::Secondary,
            durable_seq: backfill_cut_seq,
            committed_seq: backfill_cut_seq,
            checkpoint_cut_seq: backfill_cut_seq,
            donor_clamp: None,
            max_local_by_slot: primary_max_local_by_slot,
            lineage: LineageHistory::starting_after(backfill_cut_seq),
        })
    }

    /// Clones scalar fence fields and lineage while leaving `max_local_by_slot` empty.
    /// Used by WAL staging to accumulate only new slot high-water deltas without cloning
    /// thousands of per-slot entries under the storage pool lock.
    #[inline]
    pub fn clone_without_slot_maxima(&self) -> Self {
        Self {
            tablet_id: self.tablet_id,
            slot_range: self.slot_range,
            fenced_epoch: self.fenced_epoch,
            installed_epoch: self.installed_epoch,
            role: self.role,
            durable_seq: self.durable_seq,
            committed_seq: self.committed_seq,
            checkpoint_cut_seq: self.checkpoint_cut_seq,
            donor_clamp: self.donor_clamp,
            max_local_by_slot: BTreeMap::new(),
            lineage: self.lineage.clone(),
        }
    }

    /// Transitions an outgoing migration source, clean old replica (`donor_clamp = None`), or DEF-1
    /// prefix-clamped divergent replica (`donor_clamp = Some(clamp_wm)`) into [`TabletRole::RetainedSource`].
    pub fn mark_retained_source(
        &mut self,
        min_fenced_epoch: Epoch,
        donor_clamp: Option<ReadWatermark>,
    ) -> Result<()> {
        if let Some(clamp) = donor_clamp {
            if !clamp.epoch.is_nonzero()
                || clamp.committed_seq == TabletSeq::ZERO
                || clamp.committed_seq > self.durable_seq
            {
                return Err(ContractError::InvalidArgument(
                    "donor_clamp requires epoch >= 1 and 1 <= committed_seq <= durable_seq",
                ));
            }
            if let Some(recorded_epoch) = self.lineage.epoch_of(clamp.committed_seq) {
                if recorded_epoch != clamp.epoch {
                    return Err(ContractError::InvalidArgument(
                        "donor_clamp epoch mismatches local lineage at clamp committed_seq",
                    ));
                }
            }
        }
        self.fence_tablet(min_fenced_epoch)?;
        self.role = TabletRole::RetainedSource;
        self.donor_clamp = donor_clamp;
        Ok(())
    }

    /// Raises `fenced_epoch = max(fenced_epoch, min_epoch)`.
    ///
    /// If `min_epoch > installed_epoch` and this replica is not already a `RetainedSource`,
    /// transitions it to `TabletRole::FencedIsolate`.
    pub fn fence_tablet(&mut self, min_epoch: Epoch) -> Result<Epoch> {
        if !min_epoch.is_nonzero() {
            return Err(ContractError::InvalidArgument(
                "fence min_epoch must be >= 1",
            ));
        }
        if min_epoch > self.fenced_epoch {
            self.fenced_epoch = min_epoch;
        }
        if self.fenced_epoch > self.installed_epoch && self.role != TabletRole::RetainedSource {
            self.role = TabletRole::FencedIsolate;
        }
        Ok(self.fenced_epoch)
    }

    /// Rejects any request/frame whose `request_epoch < fenced_epoch` (`ContractError::StaleEpoch`).
    #[inline]
    pub fn check_epoch(&self, request_epoch: Epoch) -> Result<()> {
        if request_epoch < self.fenced_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch,
                fenced_epoch: self.fenced_epoch,
            });
        }
        Ok(())
    }

    /// Appends the next contiguous `tablet_seq = durable_seq + 1` in `epoch` (`origin_epoch == epoch`).
    pub fn record_durable_write(
        &mut self,
        epoch: Epoch,
        seq: TabletSeq,
        updated_slot_locals: &[(SlotId, u64)],
    ) -> Result<()> {
        self.record_durable_write_with_origin_epoch(epoch, epoch, seq, updated_slot_locals)
    }

    /// Appends the next contiguous `tablet_seq = durable_seq + 1` authorized under `request_epoch`,
    /// recording `origin_epoch` (`1 <= origin_epoch <= request_epoch`) in [`LineageHistory`] so an
    /// incumbent `Primary` replacing a failed `Secondary` can replicate its uncommitted old-epoch
    /// tail without rewriting `OriginSeq` or causing lineage divergence (M1-G4).
    pub fn record_durable_write_with_origin_epoch(
        &mut self,
        request_epoch: Epoch,
        origin_epoch: Epoch,
        seq: TabletSeq,
        updated_slot_locals: &[(SlotId, u64)],
    ) -> Result<()> {
        self.check_epoch(request_epoch)?;
        if matches!(
            self.role,
            TabletRole::FencedIsolate | TabletRole::RetainedSource
        ) {
            return Err(ContractError::RoleMismatch {
                tablet_id: self.tablet_id,
                expected: "Primary|Secondary|Learner",
                actual: self.role.as_str(),
            });
        }
        if request_epoch != self.installed_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch,
                fenced_epoch: self.fenced_epoch,
            });
        }
        if !origin_epoch.is_nonzero() || origin_epoch > request_epoch {
            return Err(ContractError::CorruptFormat(
                "origin_epoch must satisfy 1 <= origin_epoch <= request_epoch",
            ));
        }
        if let Some(last_span) = self.lineage.spans().last() {
            if origin_epoch < last_span.epoch {
                return Err(ContractError::CorruptFormat(
                    "origin_epoch cannot regress below last lineage span epoch",
                ));
            }
        }
        let expected = self.durable_seq.checked_next()?;
        if seq != expected {
            return Err(ContractError::NonContiguousTabletSeq {
                tablet_id: self.tablet_id,
                expected_next: expected,
                actual: seq,
            });
        }
        for &(slot, _) in updated_slot_locals {
            if !self.slot_range.contains(slot) {
                return Err(ContractError::SlotOutOfRange {
                    slot,
                    expected: self.slot_range,
                });
            }
        }
        self.lineage.record_seq(origin_epoch, seq)?;
        for &(slot, local) in updated_slot_locals {
            let cur = self.max_local_by_slot.entry(slot).or_insert(0);
            *cur = (*cur).max(local);
        }
        self.durable_seq = seq;
        Ok(())
    }

    /// Fast path for publishing a contiguous primary durable sequence range
    /// `(self.durable_seq + 1)..=durable_seq` under `epoch` with no slot maxima updates.
    #[inline]
    pub fn advance_primary_durable_seq_fast(
        &mut self,
        epoch: Epoch,
        durable_seq: TabletSeq,
    ) -> Result<()> {
        if self.role == TabletRole::Primary
            && epoch.is_nonzero()
            && epoch == self.installed_epoch
            && epoch == self.fenced_epoch
            && durable_seq > self.durable_seq
        {
            if let Some(last) = self.lineage.spans.last_mut() {
                if last.epoch == epoch && last.end_seq == self.durable_seq {
                    last.end_seq = durable_seq;
                    self.durable_seq = durable_seq;
                    return Ok(());
                }
            }
        }
        while self.durable_seq < durable_seq {
            let next = self.durable_seq.checked_next()?;
            self.record_durable_write(epoch, next, &[])?;
        }
        Ok(())
    }

    /// Advances `committed_seq` monotonically up to `min(new_committed_seq, durable_seq)`.
    pub fn advance_committed_seq(&mut self, new_committed_seq: TabletSeq) -> TabletSeq {
        let clamped = new_committed_seq.min(self.durable_seq);
        if clamped > self.committed_seq {
            self.committed_seq = clamped;
        }
        self.committed_seq
    }

    /// Advances `checkpoint_cut_seq` after a durable L0 part + `HWTBMAN1` manifest barrier.
    pub fn advance_checkpoint_cut(&mut self, cut_seq: TabletSeq) -> Result<TabletSeq> {
        if cut_seq > self.durable_seq {
            return Err(ContractError::InvalidArgument(
                "checkpoint_cut_seq cannot exceed durable_seq",
            ));
        }
        if cut_seq > self.checkpoint_cut_seq {
            self.checkpoint_cut_seq = cut_seq;
        }
        Ok(self.checkpoint_cut_seq)
    }

    /// Advances `fenced_epoch` and `installed_epoch` to `new_epoch` on an incumbent `Primary` or `Secondary`
    /// surviving a peer replacement reconfiguration without changing its role, `durable_seq`, `committed_seq`,
    /// `lineage`, or `max_local_by_slot` (M1-G4).
    pub fn advance_incumbent_epoch(&mut self, new_epoch: Epoch) -> Result<()> {
        if !matches!(self.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(ContractError::RoleMismatch {
                tablet_id: self.tablet_id,
                expected: "Primary|Secondary",
                actual: self.role.as_str(),
            });
        }
        if new_epoch < self.fenced_epoch || new_epoch <= self.installed_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch: new_epoch,
                fenced_epoch: self
                    .fenced_epoch
                    .max(Epoch(self.installed_epoch.0.saturating_add(1))),
            });
        }
        self.fenced_epoch = new_epoch;
        self.installed_epoch = new_epoch;
        Ok(())
    }

    /// Promotes a caught-up `Learner` replica to voting `Secondary` in `epoch` (D5 step 4 / R3-DEF-2).
    pub fn promote_learner_to_secondary(&mut self, epoch: Epoch) -> Result<()> {
        if self.role != TabletRole::Learner {
            return Err(ContractError::RoleMismatch {
                tablet_id: self.tablet_id,
                expected: TabletRole::Learner.as_str(),
                actual: self.role.as_str(),
            });
        }
        if !epoch.is_nonzero() || epoch < self.fenced_epoch || epoch < self.installed_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch: epoch,
                fenced_epoch: self.fenced_epoch.max(self.installed_epoch),
            });
        }
        self.fenced_epoch = epoch;
        self.installed_epoch = epoch;
        self.role = TabletRole::Secondary;
        self.donor_clamp = None;
        Ok(())
    }

    /// Promotes a surviving `Secondary` replica to `Primary` in `new_epoch`, rolling forward `1..=durable_seq`
    /// (`committed_seq = durable_seq`) and seeding a fresh [`PrimarySeriesAllocator`] (D2 rule 3, DEF-3).
    ///
    /// Strictly rejects `Learner`, `FencedIsolate`, `RetainedSource`, and `Primary`.
    pub fn promote_to_primary(&mut self, new_epoch: Epoch) -> Result<PrimarySeriesAllocator> {
        if self.role != TabletRole::Secondary {
            return Err(ContractError::RoleMismatch {
                tablet_id: self.tablet_id,
                expected: TabletRole::Secondary.as_str(),
                actual: self.role.as_str(),
            });
        }
        if new_epoch < self.fenced_epoch || new_epoch <= self.installed_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: self.tablet_id,
                request_epoch: new_epoch,
                fenced_epoch: self
                    .fenced_epoch
                    .max(Epoch(self.installed_epoch.0.saturating_add(1))),
            });
        }
        self.fenced_epoch = new_epoch;
        self.installed_epoch = new_epoch;
        self.role = TabletRole::Primary;
        self.donor_clamp = None;
        // Roll-forward: every locally durable contiguous entry becomes authoritative committed history!
        self.committed_seq = self.durable_seq;
        PrimarySeriesAllocator::from_max_local_ids(
            self.tablet_id,
            self.slot_range,
            &self.max_local_by_slot,
        )
    }
}

/// Summary of one closed shared-WAL segment for safe reclamation decisions (D12).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalSegmentSpan {
    pub segment_seq: u64,
    /// Highest `tablet_seq` written inside this WAL segment for each tablet that touched it.
    pub per_tablet_max_seq: BTreeMap<TabletId, TabletSeq>,
}

/// Tracks per-tablet `checkpoint_cut_seq` across a node's active tablets to compute safe WAL segment reclamation (D12).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeWalCheckpointTracker {
    active_cuts: BTreeMap<TabletId, TabletSeq>,
}

impl NodeWalCheckpointTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an active tablet (initial `checkpoint_cut_seq` may be `0`).
    pub fn upsert_tablet_cut(&mut self, tablet_id: TabletId, cut_seq: TabletSeq) -> Result<()> {
        if !tablet_id.is_valid() {
            return Err(ContractError::InvalidArgument("tablet_id must be >= 1"));
        }
        let entry = self.active_cuts.entry(tablet_id).or_insert(TabletSeq::ZERO);
        if cut_seq > *entry {
            *entry = cut_seq;
        }
        Ok(())
    }

    /// Immediately unregisters a physically reclaimed, migrated-out, or divergent-wiped tablet so it never blocks WAL GC (D12).
    ///
    /// Note: tablets in [`TabletRole::RetainedSource`] MUST stay registered until dual-replica coverage
    /// verification authorizes physical reclamation (`unregister_tablet`).
    pub fn unregister_tablet(&mut self, tablet_id: TabletId) -> bool {
        self.active_cuts.remove(&tablet_id).is_some()
    }

    /// Alias for [`Self::unregister_tablet`].
    pub fn remove_tablet(&mut self, tablet_id: TabletId) -> bool {
        self.unregister_tablet(tablet_id)
    }

    /// Returns `(slowest_tablet_id, min_checkpoint_cut_seq)` across all active tablets on the node.
    pub fn min_active_checkpoint_cut(&self) -> Option<(TabletId, TabletSeq)> {
        self.active_cuts
            .iter()
            .min_by_key(|(&tid, &cut)| (cut, tid))
            .map(|(&tid, &cut)| (tid, cut))
    }

    /// Returns `true` iff every active tablet referenced in `segment` has `checkpoint_cut_seq >= seg_max_seq`.
    pub fn can_reclaim_closed_segment(&self, segment: &WalSegmentSpan) -> bool {
        self.covers_tablet_sequences(&segment.per_tablet_max_seq)
    }

    /// Test only the per-tablet cuts. Reclamation also requires a closed
    /// segment and a durable manifest covering its last node LSN.
    pub fn covers_tablet_sequences(&self, maxima: &BTreeMap<TabletId, TabletSeq>) -> bool {
        for (&tablet_id, &seg_max_seq) in maxima {
            if let Some(&active_cut) = self.active_cuts.get(&tablet_id) {
                if active_cut < seg_max_seq {
                    return false;
                }
            }
        }
        true
    }

    /// Filters closed WAL segments and returns the segment numbers safe to `unlink`.
    pub fn reclaimable_segments(&self, closed_segments: &[WalSegmentSpan]) -> Vec<u64> {
        closed_segments
            .iter()
            .filter(|seg| self.can_reclaim_closed_segment(seg))
            .map(|seg| seg.segment_seq)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fence_blocks_stale_epochs_and_only_secondary_can_promote_with_roll_forward() {
        let range = SlotRange::new(0, 127).expect("range");

        // 1) Old Primary fenced to Epoch 2 becomes FencedIsolate -> blocks Epoch 1 AND forbids promote_to_primary!
        let mut old_p =
            TabletFenceState::new(TabletId(9), range, Epoch(1), TabletRole::Primary).expect("p");
        old_p.fence_tablet(Epoch(2)).expect("fence");
        assert_eq!(old_p.role, TabletRole::FencedIsolate);
        assert_eq!(
            old_p.check_epoch(Epoch(1)),
            Err(ContractError::StaleEpoch {
                tablet_id: TabletId(9),
                request_epoch: Epoch(1),
                fenced_epoch: Epoch(2),
            })
        );
        assert_eq!(
            old_p.promote_to_primary(Epoch(2)),
            Err(ContractError::RoleMismatch {
                tablet_id: TabletId(9),
                expected: "Secondary",
                actual: "FencedIsolate",
            })
        );

        // Learner and RetainedSource are also forbidden from direct promotion (DEF-3)
        let mut learner =
            TabletFenceState::new(TabletId(9), range, Epoch(1), TabletRole::Learner).expect("l");
        assert!(matches!(
            learner.promote_to_primary(Epoch(2)),
            Err(ContractError::RoleMismatch {
                actual: "Learner",
                ..
            })
        ));

        // 2) Surviving Secondary promotes directly to Primary in Epoch 2, rolling forward durable prefix 1..=2!
        let mut sec = TabletFenceState::new(TabletId(9), range, Epoch(1), TabletRole::Secondary)
            .expect("sec");
        sec.record_durable_write(Epoch(1), TabletSeq(1), &[(SlotId(3), 7)])
            .expect("w1");
        sec.record_durable_write(Epoch(1), TabletSeq(2), &[(SlotId(3), 8)])
            .expect("w2");
        sec.advance_committed_seq(TabletSeq(1));

        assert_eq!(
            sec.record_durable_write(Epoch(1), TabletSeq(4), &[]),
            Err(ContractError::NonContiguousTabletSeq {
                tablet_id: TabletId(9),
                expected_next: TabletSeq(3),
                actual: TabletSeq(4),
            })
        );

        let mut alloc = sec.promote_to_primary(Epoch(2)).expect("promote");
        assert_eq!(sec.role, TabletRole::Primary);
        assert_eq!(sec.fenced_epoch, Epoch(2));
        assert_eq!(sec.committed_seq, TabletSeq(2));
        assert_eq!(alloc.max_local_id(SlotId(3)), Ok(8));

        let labels = vec![crate::series::CanonicalLabel::new("__name__", "m").expect("l")];
        let (def, _) = alloc
            .get_or_allocate(
                crate::ids::ScopeId(2),
                SlotId(3),
                labels,
                crate::ids::OriginSeq::new(Epoch(2), TabletSeq(3), 0),
            )
            .expect("alloc");
        assert_eq!(def.series_id.local(), 9);
    }

    #[test]
    fn lineage_lookup_matches_all_boundaries_with_a_compacted_prefix() {
        let start = TabletSeq(17);
        let mut history = LineageHistory::starting_after(start);
        assert_eq!(history.epoch_of(start), None);
        assert_eq!(history.epoch_of(TabletSeq(18)), None);
        for seq in 18..=1024 {
            history.record_seq(Epoch(seq / 3), TabletSeq(seq)).unwrap();
        }
        for seq in 0..=1025 {
            assert_eq!(
                history.epoch_of(TabletSeq(seq)),
                (18..=1024).contains(&seq).then_some(Epoch(seq / 3))
            );
        }
        let last = TabletSeq(u64::MAX);
        let mut history = LineageHistory::starting_after(TabletSeq(u64::MAX - 1));
        history.record_seq(Epoch(2), last).unwrap();
        assert_eq!(history.epoch_of(last), Some(Epoch(2)));
    }

    #[test]
    fn lineage_detects_divergent_old_primary_and_handles_u64_max_without_overflow() {
        let mut old_primary = LineageHistory::new();
        for s in 1..=3 {
            old_primary.record_seq(Epoch(1), TabletSeq(s)).expect("p");
        }

        let mut new_primary = LineageHistory::new();
        new_primary.record_seq(Epoch(1), TabletSeq(1)).expect("s1");
        new_primary.record_seq(Epoch(1), TabletSeq(2)).expect("s2");
        new_primary.record_seq(Epoch(2), TabletSeq(3)).expect("s3");
        new_primary.record_seq(Epoch(2), TabletSeq(4)).expect("s4");

        assert_eq!(
            evaluate_lineage(&old_primary, &new_primary),
            LineageVerdict::DivergentRequiresRebuild {
                reason: DivergenceReason::EpochMismatchAtSeq {
                    first_divergent_seq: TabletSeq(3),
                    local_epoch: Epoch(1),
                    authoritative_epoch: Epoch(2),
                },
            }
        );
        assert_eq!(
            longest_common_prefix_watermark(&old_primary, &new_primary),
            Some(ReadWatermark::new(Epoch(1), TabletSeq(2)))
        );

        // DEF-7: Verify u64::MAX span boundary in evaluate_lineage & longest_common_prefix_watermark never overflows!
        let max_auth = LineageHistory::from_spans(
            TabletSeq::ZERO,
            vec![
                EpochSeqSpan::new(Epoch(1), TabletSeq(1), TabletSeq(100)).expect("sp1"),
                EpochSeqSpan::new(Epoch(2), TabletSeq(101), TabletSeq(u64::MAX)).expect("sp2"),
            ],
        )
        .expect("max_auth");
        let max_local = max_auth.clone();
        assert_eq!(
            evaluate_lineage(&max_local, &max_auth),
            LineageVerdict::CleanPrefix {
                catchup_from_seq: TabletSeq(u64::MAX),
            }
        );
        assert_eq!(
            longest_common_prefix_watermark(&max_local, &max_auth),
            Some(ReadWatermark::new(Epoch(2), TabletSeq(u64::MAX)))
        );
    }

    #[test]
    fn shared_wal_reclamation_respects_min_cut_and_migrated_tablet_immediately_unblocks() {
        let mut tracker = NodeWalCheckpointTracker::new();
        tracker
            .upsert_tablet_cut(TabletId(1), TabletSeq(100))
            .expect("t1");
        tracker
            .upsert_tablet_cut(TabletId(2), TabletSeq(10))
            .expect("t2");

        let mut seg1_map = BTreeMap::new();
        seg1_map.insert(TabletId(1), TabletSeq(50));
        seg1_map.insert(TabletId(2), TabletSeq(25));
        let seg1 = WalSegmentSpan {
            segment_seq: 1,
            per_tablet_max_seq: seg1_map,
        };

        let mut seg0_map = BTreeMap::new();
        seg0_map.insert(TabletId(1), TabletSeq(20));
        seg0_map.insert(TabletId(2), TabletSeq(10));
        let seg0 = WalSegmentSpan {
            segment_seq: 0,
            per_tablet_max_seq: seg0_map,
        };

        assert_eq!(
            tracker.reclaimable_segments(&[seg0.clone(), seg1.clone()]),
            vec![0]
        );
        assert!(tracker.unregister_tablet(TabletId(2)));
        assert_eq!(tracker.reclaimable_segments(&[seg0, seg1]), vec![0, 1]);
    }

    #[test]
    fn rejoin_disposition_retains_clamped_divergent_and_clean_donors_until_active_pair_covered() {
        let mut old_clean = LineageHistory::new();
        old_clean.record_seq(Epoch(1), TabletSeq(1)).expect("s1");
        old_clean.record_seq(Epoch(1), TabletSeq(2)).expect("s2");

        let mut old_divergent = old_clean.clone();
        old_divergent
            .record_seq(Epoch(1), TabletSeq(3))
            .expect("s3_div");

        let mut authoritative = LineageHistory::new();
        authoritative
            .record_seq(Epoch(1), TabletSeq(1))
            .expect("a1");
        authoritative
            .record_seq(Epoch(1), TabletSeq(2))
            .expect("a2");
        authoritative
            .record_seq(Epoch(2), TabletSeq(3))
            .expect("a3");

        // 1) DEF-1 CRITICAL: Divergent replica when !active_pair_fully_covered AND common prefix 1..=2 exists
        //    -> MUST return RetainClampedPrefixDonor clamped at (Epoch(1), TabletSeq(2)), NOT WipeAndRebuildAsLearner!
        assert_eq!(
            decide_rejoin_disposition(&old_divergent, &authoritative, false),
            RejoinDisposition::RetainClampedPrefixDonor {
                clamp_watermark: ReadWatermark::new(Epoch(1), TabletSeq(2)),
                reason: DivergenceReason::EpochMismatchAtSeq {
                    first_divergent_seq: TabletSeq(3),
                    local_epoch: Epoch(1),
                    authoritative_epoch: Epoch(2),
                },
            }
        );

        // Once active_pair_fully_covered == true -> Divergent replica returns WipeAndRebuildAsLearner!
        assert_eq!(
            decide_rejoin_disposition(&old_divergent, &authoritative, true),
            RejoinDisposition::WipeAndRebuildAsLearner {
                reason: DivergenceReason::EpochMismatchAtSeq {
                    first_divergent_seq: TabletSeq(3),
                    local_epoch: Epoch(1),
                    authoritative_epoch: Epoch(2),
                },
            }
        );

        // Divergent at very first seq=1 (empty common prefix) -> immediately WipeAndRebuildAsLearner even when !covered!
        let mut diverged_at_1 = LineageHistory::new();
        diverged_at_1
            .record_seq(Epoch(1), TabletSeq(1))
            .expect("d1");
        let mut auth_e2_from_1 = LineageHistory::new();
        auth_e2_from_1
            .record_seq(Epoch(2), TabletSeq(1))
            .expect("e2_1");
        assert_eq!(
            decide_rejoin_disposition(&diverged_at_1, &auth_e2_from_1, false),
            RejoinDisposition::WipeAndRebuildAsLearner {
                reason: DivergenceReason::EpochMismatchAtSeq {
                    first_divergent_seq: TabletSeq(1),
                    local_epoch: Epoch(1),
                    authoritative_epoch: Epoch(2),
                },
            }
        );

        // 2) Clean prefix while !active_pair_fully_covered -> RetainAsReadOnlyDonor
        assert_eq!(
            decide_rejoin_disposition(&old_clean, &authoritative, false),
            RejoinDisposition::RetainAsReadOnlyDonor {
                catchup_from_seq: TabletSeq(3),
            }
        );

        // Verify RetainedSource keeps WAL checkpoint_cut_seq barrier active until explicit unregister_tablet
        let range = SlotRange::new(0, 127).expect("range");
        let mut donor =
            TabletFenceState::new(TabletId(7), range, Epoch(1), TabletRole::Secondary).expect("d");
        donor
            .record_durable_write(Epoch(1), TabletSeq(1), &[])
            .expect("w1");
        donor
            .mark_retained_source(Epoch(2), Some(ReadWatermark::new(Epoch(1), TabletSeq(1))))
            .expect("retained");
        assert_eq!(donor.role, TabletRole::RetainedSource);
        assert_eq!(
            donor.donor_clamp,
            Some(ReadWatermark::new(Epoch(1), TabletSeq(1)))
        );
        assert!(matches!(
            donor.record_durable_write(Epoch(2), TabletSeq(2), &[]),
            Err(ContractError::RoleMismatch { .. })
        ));

        // 3) Clean prefix when active_pair_fully_covered == true -> SafeToRetireOrCatchUp
        assert_eq!(
            decide_rejoin_disposition(&old_clean, &authoritative, true),
            RejoinDisposition::SafeToRetireOrCatchUp {
                catchup_from_seq: TabletSeq(3),
            }
        );
    }

    #[test]
    fn backfilling_secondary_inherits_max_local_id_preventing_m2_promotion_collision() {
        let range = SlotRange::new(128, 255).expect("range");

        let mut bad_zero = BTreeMap::new();
        bad_zero.insert(SlotId(130), 0);
        assert!(matches!(
            TabletFenceState::new_backfilling_secondary(
                TabletId(3),
                range,
                Epoch(2),
                TabletSeq(50),
                bad_zero
            ),
            Err(ContractError::InvalidSeriesId(_))
        ));

        let mut bad_slot = BTreeMap::new();
        bad_slot.insert(SlotId(10), 5);
        assert!(matches!(
            TabletFenceState::new_backfilling_secondary(
                TabletId(3),
                range,
                Epoch(2),
                TabletSeq(50),
                bad_slot
            ),
            Err(ContractError::SlotOutOfRange { .. })
        ));

        let mut primary_max_locals = BTreeMap::new();
        primary_max_locals.insert(SlotId(140), 900);

        let mut sec_c = TabletFenceState::new_backfilling_secondary(
            TabletId(3),
            range,
            Epoch(2),
            TabletSeq(50),
            primary_max_locals,
        )
        .expect("backfilling sec");
        assert_eq!(sec_c.durable_seq, TabletSeq(50));
        assert_eq!(sec_c.committed_seq, TabletSeq(50));
        assert_eq!(sec_c.checkpoint_cut_seq, TabletSeq(50));

        sec_c
            .record_durable_write(Epoch(2), TabletSeq(51), &[])
            .expect("fg write 51");

        let mut alloc = sec_c.promote_to_primary(Epoch(3)).expect("promote C");
        assert_eq!(sec_c.committed_seq, TabletSeq(51));
        assert_eq!(alloc.max_local_id(SlotId(140)), Ok(900));

        let labels = vec![crate::series::CanonicalLabel::new("__name__", "req_total").expect("l")];
        let (new_def, fresh) = alloc
            .get_or_allocate(
                crate::ids::ScopeId(2),
                SlotId(140),
                labels,
                crate::ids::OriginSeq::new(Epoch(3), TabletSeq(52), 0),
            )
            .expect("alloc on C");
        assert!(fresh);
        assert_eq!(new_def.series_id.local(), 901);
    }

    #[test]
    fn r2_def1_non_genesis_replica_with_nonzero_base_seq_computes_clamped_prefix_donor() {
        // Authoritative history: Epoch 1 (1..=6), Epoch 2 (7..=10), Epoch 3 (11..=11), Epoch 4 (12..=13)
        let authoritative = LineageHistory::from_spans(
            TabletSeq::ZERO,
            vec![
                EpochSeqSpan::new(Epoch(1), TabletSeq(1), TabletSeq(6)).expect("e1"),
                EpochSeqSpan::new(Epoch(2), TabletSeq(7), TabletSeq(10)).expect("e2"),
                EpochSeqSpan::new(Epoch(3), TabletSeq(11), TabletSeq(11)).expect("e3"),
                EpochSeqSpan::new(Epoch(4), TabletSeq(12), TabletSeq(13)).expect("e4"),
            ],
        )
        .expect("auth");

        // Case A: Non-genesis replica enrolled at base_seq = 10, promoted to Epoch 3, committed seq = 11,
        // and wrote uncommitted divergent tail (Epoch(3), seq = 12) before crashing!
        let mut non_genesis_a = LineageHistory::starting_after(TabletSeq(10));
        non_genesis_a
            .record_seq(Epoch(3), TabletSeq(11))
            .expect("11");
        non_genesis_a
            .record_seq(Epoch(3), TabletSeq(12))
            .expect("12_div");

        assert_eq!(
            decide_rejoin_disposition(&non_genesis_a, &authoritative, false),
            RejoinDisposition::RetainClampedPrefixDonor {
                clamp_watermark: ReadWatermark::new(Epoch(3), TabletSeq(11)),
                reason: DivergenceReason::EpochMismatchAtSeq {
                    first_divergent_seq: TabletSeq(12),
                    local_epoch: Epoch(3),
                    authoritative_epoch: Epoch(4),
                },
            }
        );

        // Case B: Non-genesis replica enrolled at base_seq = 10 that diverged immediately at seq = 11
        // (e.g., wrote uncommitted (Epoch(2), 11) while authoritative has (Epoch(3), 11))
        // -> clamp_watermark falls back cleanly to (Epoch_of_10 = Epoch(2), Seq(10))!
        let mut non_genesis_b = LineageHistory::starting_after(TabletSeq(10));
        non_genesis_b
            .record_seq(Epoch(2), TabletSeq(11))
            .expect("11_stale_epoch");

        assert_eq!(
            decide_rejoin_disposition(&non_genesis_b, &authoritative, false),
            RejoinDisposition::RetainClampedPrefixDonor {
                clamp_watermark: ReadWatermark::new(Epoch(2), TabletSeq(10)),
                reason: DivergenceReason::EpochMismatchAtSeq {
                    first_divergent_seq: TabletSeq(11),
                    local_epoch: Epoch(2),
                    authoritative_epoch: Epoch(3),
                },
            }
        );
    }
}
