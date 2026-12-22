// SPDX-License-Identifier: Apache-2.0
//! Adaptive union-cardinality compaction (`U`, amplification `a`), `L0 -> L1` per-scope splitting,
//! oversized `2^k` deterministic hash splitting, and `1.2x` / `0.5x` hysteresis `ScopeTierClassifier`
//! (Spec §5.1–§5.5, H4, M3).

use crate::codec::{compact_exemplar_versions, sample_buffer, sort_sample_rows, SamplePageScratch};
use crate::l0_part::L0PartReader;
use crate::l1_part::{
    hash_shard_for_series, write_l1_part_file_with_exemplars, write_l1_rows_with_exemplars,
    L1PartBuildParams, L1PartReader, L1Rows,
};
use hourwing_faultfs::{Fs, Open};
use hourwing_tablet_contract::engine::{TimedExemplar, TimedSample};
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::ids::{ReadWatermark, ScopeId, SeriesId, TabletId};
use hourwing_tablet_contract::parts::{
    CompactionDecision, CompactionPolicy, CompactionWindow, L0PartMeta, ScopeTier,
    SingleScopePartMeta,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::{Path, PathBuf};

/// Maximum 2-hour window observations retained per `ScopeId` (`7 days * 12 windows/day = 84`).
pub const MAX_TIER_HISTORY_WINDOWS: usize = 84;
/// Default Small -> Medium reference active series threshold (`200,000`, Spec §5.2).
pub const DEFAULT_SMALL_MEDIUM_SERIES: u64 = 200_000;
/// Default Medium -> Large reference active series threshold (`2,000,000`, Spec §5.2).
pub const DEFAULT_MEDIUM_LARGE_SERIES: u64 = 2_000_000;

/// Canonical file name for an L0 multi-scope part (`l0-<part_id:016x>.part`).
#[inline]
pub fn l0_part_filename(part_id: u64) -> String {
    format!("l0-{part_id:016x}.part")
}

/// Canonical file name for an L1+ single-scope part (`l1-<part_id:016x>.part`).
#[inline]
pub fn l1_part_filename(part_id: u64) -> String {
    format!("l1-{part_id:016x}.part")
}

/// Threshold configuration for [`ScopeTierClassifier`] (Spec §5.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScopeTierConfig {
    pub small_to_medium_series: u64,
    pub medium_to_large_series: u64,
    pub history_windows: usize,
}

impl Default for ScopeTierConfig {
    fn default() -> Self {
        Self {
            small_to_medium_series: DEFAULT_SMALL_MEDIUM_SERIES,
            medium_to_large_series: DEFAULT_MEDIUM_LARGE_SERIES,
            history_windows: MAX_TIER_HISTORY_WINDOWS,
        }
    }
}

impl ScopeTierConfig {
    pub fn validate(self) -> Result<()> {
        if self.small_to_medium_series == 0
            || self.medium_to_large_series <= self.small_to_medium_series
            || self.history_windows == 0
        {
            return Err(ContractError::InvalidArgument(
                "ScopeTierConfig requires 0 < small_to_medium_series < medium_to_large_series and history_windows >= 1",
            ));
        }
        Ok(())
    }

    /// Pure hysteresis state transition:
    /// - Upgrade requires strictly exceeding `1.2x` of the boundary (`val * 10 > threshold * 12`).
    /// - Downgrade requires strictly falling below `0.5x` of the boundary (`val * 10 < threshold * 5`).
    pub const fn classify_with_hysteresis(
        self,
        current: Option<ScopeTier>,
        p95_active_series: u64,
    ) -> ScopeTier {
        let v10 = (p95_active_series as u128) * 10;
        let sm_up10 = (self.small_to_medium_series as u128) * 12;
        let sm_down10 = (self.small_to_medium_series as u128) * 5;
        let ml_up10 = (self.medium_to_large_series as u128) * 12;
        let ml_down10 = (self.medium_to_large_series as u128) * 5;

        match current {
            None => {
                if p95_active_series < self.small_to_medium_series {
                    ScopeTier::Small
                } else if p95_active_series <= self.medium_to_large_series {
                    ScopeTier::Medium
                } else {
                    ScopeTier::Large
                }
            }
            Some(ScopeTier::Small) => {
                if v10 > ml_up10 {
                    ScopeTier::Large
                } else if v10 > sm_up10 {
                    ScopeTier::Medium
                } else {
                    ScopeTier::Small
                }
            }
            Some(ScopeTier::Medium) => {
                if v10 > ml_up10 {
                    ScopeTier::Large
                } else if v10 < sm_down10 {
                    ScopeTier::Small
                } else {
                    ScopeTier::Medium
                }
            }
            Some(ScopeTier::Large) => {
                if v10 < sm_down10 {
                    ScopeTier::Small
                } else if v10 < ml_down10 {
                    ScopeTier::Medium
                } else {
                    ScopeTier::Large
                }
            }
        }
    }

    /// Returns the default [`CompactionPolicy`] for `tier` scaled to `self` (Spec §5.2–§5.3).
    pub const fn default_policy_for_tier(self, tier: ScopeTier) -> CompactionPolicy {
        match tier {
            ScopeTier::Small => CompactionPolicy {
                tier: ScopeTier::Small,
                s_max: self.small_to_medium_series.saturating_mul(6) / 5, // 1.2x Small ceiling
                a_max_bps: 30_000,                                        // 3.0x
                samples_max: 50_000_000,
                t_max_ms: 7 * 86_400_000, // 7 days
            },
            ScopeTier::Medium => CompactionPolicy {
                tier: ScopeTier::Medium,
                s_max: self.medium_to_large_series.saturating_mul(6) / 5, // 1.2x Medium ceiling
                a_max_bps: 25_000,                                        // 2.5x
                samples_max: 100_000_000,
                t_max_ms: 86_400_000, // 1 day
            },
            ScopeTier::Large => CompactionPolicy {
                tier: ScopeTier::Large,
                s_max: self.medium_to_large_series / 2, // split oversized parts into 2^k shards
                a_max_bps: 20_000,                      // 2.0x
                samples_max: 100_000_000,
                t_max_ms: 2 * 3_600_000, // 2 hours
            },
        }
    }
}

#[derive(Clone, Debug, Default)]
struct ScopeWindowStats {
    tier: Option<ScopeTier>,
    windows: VecDeque<u64>,
}

/// Per-node / per-tablet automatic `ScopeId` tier classifier with `1.2x` / `0.5x` hysteresis (§5.2).
#[derive(Clone, Debug)]
pub struct ScopeTierClassifier {
    config: ScopeTierConfig,
    by_scope: BTreeMap<ScopeId, ScopeWindowStats>,
}

impl ScopeTierClassifier {
    pub fn new(config: ScopeTierConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            by_scope: BTreeMap::new(),
        })
    }

    #[inline]
    pub const fn config(&self) -> ScopeTierConfig {
        self.config
    }

    /// Records a 2-hour base window active series observation and returns the updated [`ScopeTier`].
    pub fn observe_window(&mut self, scope_id: ScopeId, active_series: u64) -> ScopeTier {
        let stats = self.by_scope.entry(scope_id).or_default();
        if stats.windows.len() >= self.config.history_windows {
            stats.windows.pop_front();
        }
        stats.windows.push_back(active_series);
        let p95 = Self::compute_p95(&stats.windows);
        let next_tier = self.config.classify_with_hysteresis(stats.tier, p95);
        stats.tier = Some(next_tier);
        next_tier
    }

    /// Directly evaluates a `p95` observation against `scope_id`'s current tier with `1.2x`/`0.5x` hysteresis.
    pub fn update_from_p95(&mut self, scope_id: ScopeId, p95_active_series: u64) -> ScopeTier {
        let stats = self.by_scope.entry(scope_id).or_default();
        let next_tier = self
            .config
            .classify_with_hysteresis(stats.tier, p95_active_series);
        stats.tier = Some(next_tier);
        next_tier
    }

    pub fn tier_of(&self, scope_id: ScopeId) -> ScopeTier {
        self.by_scope
            .get(&scope_id)
            .and_then(|s| s.tier)
            .unwrap_or(ScopeTier::Small)
    }

    pub fn p95_active_series(&self, scope_id: ScopeId) -> Option<u64> {
        let stats = self.by_scope.get(&scope_id)?;
        if stats.windows.is_empty() {
            return None;
        }
        Some(Self::compute_p95(&stats.windows))
    }

    /// Returns the mean 2-hour window active series `W` (`>= 1` when non-empty) used in `a = U / W` (§5.3).
    pub fn mean_window_active_series_w(&self, scope_id: ScopeId) -> Option<u64> {
        let stats = self.by_scope.get(&scope_id)?;
        if stats.windows.is_empty() {
            return None;
        }
        let sum: u128 = stats.windows.iter().map(|&v| u128::from(v)).sum();
        let mean = sum.div_ceil(stats.windows.len() as u128) as u64;
        Some(mean.max(1))
    }

    pub fn policy_for_scope(&self, scope_id: ScopeId) -> CompactionPolicy {
        self.config.default_policy_for_tier(self.tier_of(scope_id))
    }

    fn compute_p95(windows: &VecDeque<u64>) -> u64 {
        if windows.is_empty() {
            return 0;
        }
        let mut sorted: Vec<u64> = windows.iter().copied().collect();
        sorted.sort_unstable();
        let idx = (sorted.len() * 95).div_ceil(100).saturating_sub(1);
        sorted[idx]
    }
}

/// Deduplicates samples sharing the same `(SeriesId, timestamp_ms)` by strict lexicographic `OriginSeq`
/// Last-Write-Wins (M3 / Contract Item 4), while preserving uncommitted tail safety when `committed_watermark`
/// is supplied (Contract Item 2).
pub fn dedup_samples_lww(
    mut samples: Vec<TimedSample>,
    committed_watermark: Option<ReadWatermark>,
) -> Vec<TimedSample> {
    if samples.len() <= 1 {
        return samples;
    }
    sort_sample_rows(&mut samples, |s| (s.series_id, s.timestamp_ms, s.origin));

    let mut write_idx = 0usize;
    let mut i = 0usize;
    let len = samples.len();
    while i < len {
        let sid = samples[i].series_id;
        let ts = samples[i].timestamp_ms;
        let mut j = i + 1;
        while j < len && samples[j].series_id == sid && samples[j].timestamp_ms == ts {
            j += 1;
        }
        match committed_watermark {
            None => {
                // Group is sorted by ascending `OriginSeq`; the last element is the exact LWW winner.
                let winner = j - 1;
                if write_idx != winner {
                    samples.swap(write_idx, winner);
                }
                write_idx += 1;
            }
            Some(wm) => {
                // Keep the single LWW winner at or below `wm` (so committed reads never lose data to
                // an uncommitted overwrite) plus any distinct uncommitted versions above `wm`.
                let mut best_visible: Option<usize> = None;
                for (k, s) in samples[i..j].iter().enumerate() {
                    if s.origin.is_visible_at(wm) {
                        best_visible = Some(i + k);
                    }
                }
                if let Some(vis) = best_visible {
                    if write_idx != vis {
                        samples.swap(write_idx, vis);
                    }
                    write_idx += 1;
                }
                for k in i..j {
                    if Some(k) == best_visible {
                        continue;
                    }
                    let origin = samples[k].origin;
                    if !origin.is_visible_at(wm) && (k + 1 == j || samples[k + 1].origin != origin)
                    {
                        if write_idx != k {
                            samples.swap(write_idx, k);
                        }
                        write_idx += 1;
                    }
                }
            }
        }
        i = j;
    }
    samples.truncate(write_idx);
    samples
}

/// A later enrollment cut or donor clamp can select any earlier sequence.
/// Only ordinals of the same point in the same (epoch, sequence) are always
/// visible together. Put the winning ordinal first so dedup keeps its entire
/// row, including the value and start timestamp. The result is still sorted
/// by (series, timestamp, origin) for the part encoder.
fn compact_versions(mut samples: Vec<TimedSample>) -> Vec<TimedSample> {
    compact_versions_in_windows(&mut samples, None);
    samples
}

/// A checked single-window batch, in the same input order as a split with
/// one more L0. The in-memory rows must come last even on exact origin ties.
pub(crate) fn fold_l0_checkpoint<F: Fs>(
    fs: &F,
    dir: &Path,
    tablet: TabletId,
    parts: &BTreeMap<u64, L0PartMeta>,
    scope: ScopeId,
    checkpoint: Vec<TimedSample>,
    checkpoint_exemplars: Vec<TimedExemplar>,
) -> Result<(Vec<TimedSample>, Vec<TimedExemplar>)> {
    let counts = parts
        .values()
        .flat_map(|p| p.sections.iter().map(|s| s.sample_count));
    let mut rows = sample_buffer(counts.chain([checkpoint.len() as u64]))?;
    let mut exemplars = Vec::new();
    let mut scratch = SamplePageScratch::default();
    for (&id, part) in parts {
        let path = dir.join(l0_part_filename(id));
        let reader = open_l0_input(fs, &path, tablet)?;
        // A missing scope would otherwise be a successful empty read. Never
        // retire an input whose directory disagrees with the planned batch.
        match (part.sections.as_slice(), reader.section_summaries()) {
            ([planned], [actual])
                if reader.part_id() == id
                    && actual.scope_id == scope
                    && planned.scope_id == scope
                    && actual.sample_count == planned.sample_count
                    && actual.exemplar_count == planned.exemplar_count
                    && actual.section_time_range == planned.section_time_range
                    && actual.min_origin == planned.min_origin
                    && actual.max_origin == planned.max_origin => {}
            _ => return Err(ContractError::CorruptFormat("L0 checkpoint input changed")),
        }
        reader.read_all_scope_samples_into(scope, &mut rows, &mut scratch)?;
        if part.sections[0].exemplar_count > 0 {
            reader.visit_scope_exemplars(scope, |ex| {
                exemplars.push(ex);
                Ok(())
            })?;
        }
    }
    drop(scratch);
    rows.extend(checkpoint);
    exemplars.extend(checkpoint_exemplars);
    Ok((compact_versions(rows), compact_exemplar_versions(exemplars)))
}

/// Sort once, grouping the newest window last, and return its start after
/// deduplication. All versions of a point share the same window. The usual
/// single-window path keeps the original sort key and skips the boundary search.
fn compact_versions_in_windows(samples: &mut Vec<TimedSample>, recent_start: Option<i64>) -> usize {
    if let Some(start) = recent_start {
        compact_by_window(samples, |ts| ts >= start);
        samples.partition_point(|s| s.timestamp_ms < start)
    } else {
        compact_by_window(samples, |_| ());
        samples.len()
    }
}

fn compact_by_window<K: Ord>(samples: &mut Vec<TimedSample>, window: impl Fn(i64) -> K) {
    let version = |s: &TimedSample| {
        (
            s.series_id,
            s.timestamp_ms,
            s.origin.epoch,
            s.origin.tablet_seq,
        )
    };
    sort_sample_rows(samples, |s| {
        (window(s.timestamp_ms), version(s), s.origin.ordinal)
    });
    samples.dedup_by(|later, kept| {
        if version(later) != version(kept) {
            return false;
        }
        std::mem::swap(kept, later);
        true
    });
}

// At most six scans for older boundaries per mixed scope and sixteen extra
// files held until publication per split. The first two outputs of each
// scope never consume this budget, even when earlier scopes exhausted it.
const MAX_WINDOWS_PER_SCOPE: usize = 8;
const MAX_EXTRA_WINDOWS_PER_SPLIT: usize = 16;

/// Peel windows from the newest occupied timestamp, skipping arbitrary gaps.
/// Keep one slot for the entire oldest remainder, even if it exceeds T_max.
/// Only mixed scopes enter here. Boundaries and ranges are per window, never
/// per sample. Return ranges in part ID order after ordinal deduplication.
fn compact_mixed_windows(
    samples: &mut Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
    earliest: i64,
    recent_start: i64,
    span: i64,
    extra: &mut usize,
) -> Vec<(std::ops::Range<usize>, Vec<TimedExemplar>)> {
    let limit = (MAX_WINDOWS_PER_SCOPE - 2).min(*extra);
    let mut starts = Vec::with_capacity(1 + limit);
    starts.push(recent_start);
    let mut start = recent_start;
    for _ in 0..limit {
        // Even the widest possible remainder fits in one more window.
        if earliest >= start.saturating_sub(span) {
            break;
        }
        let latest = samples
            .iter()
            .map(|s| s.timestamp_ms)
            .chain(exemplars.iter().map(|e| e.timestamp_ms))
            .filter(|&ts| ts < start)
            .max();
        let Some(latest) = latest else {
            break;
        };
        start = latest.saturating_sub(span - 1);
        if earliest >= start {
            break;
        }
        starts.push(start);
    }

    let num_buckets = starts.len() + 1;
    let mut sample_ranges = Vec::with_capacity(num_buckets);
    if starts.len() == 1 {
        let split = compact_versions_in_windows(samples, Some(recent_start));
        sample_ranges.push(0..split);
        sample_ranges.push(split..samples.len());
    } else {
        starts.reverse();
        // Bucket zero includes the oldest remainder. Every comparison uses
        // at most seven boundaries, even for timestamps at opposite i64 ends.
        compact_by_window(samples, |ts| starts.partition_point(|&lower| lower <= ts));
        let mut offset = 0;
        for &lower in &starts {
            let end = offset + samples[offset..].partition_point(|s| s.timestamp_ms < lower);
            sample_ranges.push(offset..end);
            offset = end;
        }
        sample_ranges.push(offset..samples.len());
    }
    let mut ex_buckets: Vec<Vec<TimedExemplar>> = vec![Vec::new(); num_buckets];
    for ex in exemplars {
        let idx = starts.partition_point(|&lower| lower <= ex.timestamp_ms);
        ex_buckets[idx].push(ex);
    }
    let mut buckets: Vec<(std::ops::Range<usize>, Vec<TimedExemplar>)> = sample_ranges
        .into_iter()
        .zip(ex_buckets)
        .filter(|(r, ex)| !r.is_empty() || !ex.is_empty())
        .collect();
    *extra -= buckets.len().saturating_sub(2);
    // Largest first, newest first on ties, including the original two-window case.
    buckets.sort_unstable_by_key(|(r, ex)| std::cmp::Reverse((r.len() + ex.len(), r.start)));
    buckets
}

/// Splits and merges 1..N `HWTBL0P1` L0 multi-scope files of the same `TabletId` into isolated
/// per-`ScopeId` `HWPART01` L1 files on `fs` (Spec §5.1 / H4).
///
/// Retains every sequence version regardless of the caller's current commit watermark.
/// Each output file is written and `sync_all()`d in `dir`, but neither `MANIFEST` nor old L0 files
/// are touched here so the caller can execute the atomic `MANIFEST` publication barrier cleanly.
pub fn split_l0_parts_to_l1<F: Fs>(
    fs: &F,
    dir: &Path,
    tablet_id: TabletId,
    l0_paths: &[PathBuf],
    next_part_id: &mut u64,
    _committed_watermark: Option<ReadWatermark>,
    zstd_level: i32,
) -> Result<Vec<(PathBuf, SingleScopePartMeta)>> {
    split_l0_parts_to_l1_with_writer(
        fs,
        dir,
        tablet_id,
        l0_paths,
        next_part_id,
        |_| None,
        zstd_level,
        |path, params, samples, exemplars| {
            write_l1_rows_with_exemplars(fs, path, params, samples, exemplars)
        },
    )
}

fn open_l0_input<F: Fs>(fs: &F, path: &Path, tablet_id: TabletId) -> Result<L0PartReader<F::File>> {
    let file = fs
        .open(path, Open::READ)
        .map_err(|e| ContractError::StorageIo(format!("open L0 input {}: {e}", path.display())))?;
    let reader = L0PartReader::open(file)?;
    if reader.tablet_id() != tablet_id {
        return Err(ContractError::CrossScopePartViolation(
            "cannot split L0 parts belonging to different tablets",
        ));
    }
    Ok(reader)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn split_l0_parts_to_l1_with_writer<F: Fs>(
    fs: &F,
    dir: &Path,
    tablet_id: TabletId,
    l0_paths: &[PathBuf],
    next_part_id: &mut u64,
    merge_span: impl Fn(ScopeId) -> Option<i64>,
    zstd_level: i32,
    mut write_part: impl FnMut(
        &Path,
        L1PartBuildParams,
        L1Rows<'_>,
        Vec<TimedExemplar>,
    ) -> Result<SingleScopePartMeta>,
) -> Result<Vec<(PathBuf, SingleScopePartMeta)>> {
    if !tablet_id.is_valid() || l0_paths.is_empty() {
        return Err(ContractError::InvalidArgument(
            "split_l0_parts_to_l1 requires valid tablet_id and at least one L0 path",
        ));
    }

    let mut readers = Vec::with_capacity(l0_paths.len());
    let mut scopes = BTreeSet::new();

    for path in l0_paths {
        let reader = open_l0_input(fs, path, tablet_id)?;
        for sec in reader.section_summaries() {
            scopes.insert(sec.scope_id);
        }
        readers.push(reader);
    }

    readers.sort_unstable_by_key(L0PartReader::part_id);
    let mut outputs = Vec::with_capacity(scopes.len());
    let mut extra = MAX_EXTRA_WINDOWS_PER_SPLIT;
    for scope_id in scopes {
        let mut combined = sample_buffer(
            readers
                .iter()
                .filter_map(|r| r.summary_for_scope(scope_id).map(|s| s.sample_count)),
        )?;
        let mut combined_exemplars = Vec::new();
        let mut scratch = SamplePageScratch::default();
        for reader in &readers {
            reader.read_all_scope_samples_into(scope_id, &mut combined, &mut scratch)?;
            if reader
                .summary_for_scope(scope_id)
                .is_some_and(|s| s.exemplar_count > 0)
            {
                reader.visit_scope_exemplars(scope_id, |ex| {
                    combined_exemplars.push(ex);
                    Ok(())
                })?;
            }
        }
        drop(scratch);
        if combined.is_empty() && combined_exemplars.is_empty() {
            continue;
        }
        // A mixed hot/backfill part wider than T_max cannot participate in
        // any ordinary merge. Use section summaries to skip the common path.
        let mixed = merge_span(scope_id).and_then(|span| {
            let ranges = readers.iter().filter_map(|reader| {
                reader
                    .summary_for_scope(scope_id)
                    .map(|summary| summary.section_time_range)
            });
            let latest = ranges.clone().map(|range| range.max_ts).max()?;
            let earliest = ranges.map(|range| range.min_ts).min()?;
            let span = span.max(1);
            let recent_start = latest.saturating_sub(span - 1);
            (earliest < recent_start).then_some((earliest, recent_start, span))
        });
        let mut emit = |rows: L1Rows<'_>, exemplars: Vec<TimedExemplar>| -> Result<()> {
            let part_id = *next_part_id;
            *next_part_id = next_part_id
                .checked_add(1)
                .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
            let out_path = dir.join(l1_part_filename(part_id));
            let meta = write_part(
                &out_path,
                L1PartBuildParams {
                    part_id,
                    level: 1,
                    tablet_id,
                    scope_id,
                    hash_shard: (0, 0),
                    zstd_level,
                },
                rows,
                exemplars,
            )?;
            outputs.push((out_path, meta));
            Ok(())
        };
        if let Some((earliest, recent_start, span)) = mixed {
            let buckets = compact_mixed_windows(
                &mut combined,
                combined_exemplars,
                earliest,
                recent_start,
                span,
                &mut extra,
            );
            for (range, exemplars) in buckets {
                emit(L1Rows::Window(&mut combined[range]), exemplars)?;
            }
        } else {
            emit(
                L1Rows::Owned(compact_versions(combined)),
                compact_exemplar_versions(combined_exemplars),
            )?;
        }
    }

    Ok(outputs)
}

/// Outcome of executing adaptive union compaction on candidate `HWPART01` parts (§5.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactionExecution {
    /// Candidate parts were kept separate because amplification `a`, `samples_max`, or `T_max` exceeded bounds.
    HeldSeparate {
        union_series: u64,
        amplification_bps: u64,
    },
    /// Candidate parts were merged into a single higher-level `HWPART01` part.
    Merged {
        decision: CompactionDecision,
        output: (PathBuf, SingleScopePartMeta),
    },
    /// Candidate part(s) exceeded `S_max` and were deterministically hash-split into `2^fanout_pow2` disjoint shards.
    HashSplit {
        fanout_pow2: u8,
        union_series: u64,
        outputs: Vec<(PathBuf, SingleScopePartMeta)>,
    },
}

/// An L0 file is read after all L1 files. Moving its later exact tie to
/// L1 is safe only when no older copy can remain in L0. The section
/// bounds are conservative even for files mixing multiple epochs.
pub(crate) fn l0_may_tie(older: &L0PartMeta, later: &L0PartMeta) -> bool {
    later.sections.iter().any(|right| {
        let Some(left) = older.section_for_scope(right.scope_id) else {
            return false;
        };
        if left.max_origin < right.min_origin
            || right.max_origin < left.min_origin
            || left
                .section_time_range
                .intersect(right.section_time_range)
                .is_none()
        {
            return false;
        }
        if left.exemplar_count > 0 && right.exemplar_count > 0 {
            return true;
        }
        let (short, long) = if left.series_bitmap.len() < right.series_bitmap.len() {
            (&left.series_bitmap, &right.series_bitmap)
        } else {
            (&right.series_bitmap, &left.series_bitmap)
        };
        let mut other = long.iter().peekable();
        short.iter().any(|id| {
            while other.peek().is_some_and(|&next| next < id) {
                other.next();
            }
            other.peek() == Some(&id)
        })
    })
}

/// Evaluates a [`CompactionWindow`] on `candidates` and executes either `Merge`, `HoldSeparate`,
/// or `HashSplit` into `2^k` disjoint `HWPART01` files on `fs` (Spec §5.3, M3).
/// Both rewrites preserve earlier sequence cuts even for fully committed inputs.
/// This standalone encoder takes a complete input set. Use
/// [`crate::PersistentTabletPool::compact_l1_parts`] for a partial rewrite
/// so that exact ties in surviving files keep their precedence.
#[allow(clippy::too_many_arguments)]
pub fn execute_l1_compaction<F: Fs>(
    fs: &F,
    dir: &Path,
    candidates: &[(PathBuf, SingleScopePartMeta)],
    mean_window_active_series_w: u64,
    policy: CompactionPolicy,
    next_part_id: &mut u64,
    _committed_watermark: Option<ReadWatermark>,
    zstd_level: i32,
) -> Result<CompactionExecution> {
    execute_l1_compaction_with_writer(
        fs,
        dir,
        candidates,
        mean_window_active_series_w,
        policy,
        next_part_id,
        None,
        zstd_level,
        |path, params, samples, exemplars| {
            write_l1_part_file_with_exemplars(fs, path, params, samples, exemplars)
        },
    )
}

/// A replacement gets a fresh part ID. Do not let it outrank a later file
/// left outside the merge. Only rows with an identical origin, series and
/// timestamp can be affected, and those rows share every visibility cut.
/// Both ordinary (disjoint origin) and disjoint historical runs skip I/O.
fn preserve_later_ties<F: Fs>(
    fs: &F,
    dir: &Path,
    input: &SingleScopePartMeta,
    rows: &mut [TimedSample],
    live: &BTreeMap<u64, SingleScopePartMeta>,
    ordered: &[&(PathBuf, SingleScopePartMeta)],
) -> Result<()> {
    let key = |sample: &TimedSample| (sample.series_id, sample.timestamp_ms, sample.origin);
    let mut buffer = Vec::new();
    for (&id, other) in live.range((Excluded(input.part_id), Unbounded)) {
        if input.scope_id != other.scope_id
            || input.max_origin < other.min_origin
            || input.min_origin > other.max_origin
            || input.time_window.intersect(other.time_window).is_none()
            || ordered
                .binary_search_by_key(&id, |(_, part)| part.part_id)
                .is_ok()
        {
            continue;
        }
        let bounds = other.series_time_bounds.view();
        if !rows.iter().any(|row| {
            (other.min_origin..=other.max_origin).contains(&row.origin)
                && bounds
                    .lookup(row.series_id)
                    .is_some_and(|range| (range.min_ts..=range.max_ts).contains(&row.timestamp_ms))
        }) {
            continue;
        }
        drop(bounds);
        let file = fs
            .open(&dir.join(l1_part_filename(id)), Open::READ)
            .map_err(|e| ContractError::StorageIo(format!("open overlapping L1 {id}: {e}")))?;
        let reader = L1PartReader::open(file)?;
        let meta = reader.meta();
        if meta.part_id != id
            || meta.tablet_id != input.tablet_id
            || meta.scope_id != input.scope_id
        {
            return Err(ContractError::CorruptFormat(
                "overlapping L1 disagrees with catalog",
            ));
        }
        for page in reader.pages() {
            if page.min_origin > input.max_origin
                || page.max_origin < input.min_origin
                || !page.overlaps_time(input.time_window)
            {
                continue;
            }
            // Part rows are ordered by the full key. The last duplicate
            // is the one retained by compact_versions.
            for winner in reader.read_page(page, &mut buffer)? {
                let end = rows.partition_point(|row| key(row) <= key(&winner));
                if let Some(row) = rows[..end].last_mut() {
                    if key(row) == key(&winner) {
                        *row = winner;
                    }
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_l1_compaction_with_writer<F: Fs>(
    fs: &F,
    dir: &Path,
    candidates: &[(PathBuf, SingleScopePartMeta)],
    mean_window_active_series_w: u64,
    policy: CompactionPolicy,
    next_part_id: &mut u64,
    live: Option<&BTreeMap<u64, SingleScopePartMeta>>,
    zstd_level: i32,
    mut write_part: impl FnMut(
        &Path,
        L1PartBuildParams,
        Vec<TimedSample>,
        Vec<TimedExemplar>,
    ) -> Result<SingleScopePartMeta>,
) -> Result<CompactionExecution> {
    let Some(((_, first), rest)) = candidates.split_first() else {
        return Err(ContractError::InvalidArgument(
            "execute_l1_compaction requires at least one candidate",
        ));
    };
    let tablet_id = first.tablet_id;
    let scope_id = first.scope_id;
    let mut max_level = first.level;
    let mut preserve_shard = first.hash_shard;
    // Use the same evaluation as evaluate_compaction without cloning the
    // candidates' bitmaps. Drop the union before decoding any samples.
    let decision = {
        let mut window = CompactionWindow::new(first)?;
        for (_, meta) in rest {
            window.push(meta)?;
            max_level = max_level.max(meta.level);
            if meta.hash_shard != first.hash_shard {
                preserve_shard = (0, 0);
            }
        }
        window.evaluate(mean_window_active_series_w, policy)
    };

    // Both rewrite paths append directly to one vector. Keep the readers
    // short-lived and release page scratch before sorting and encoding.
    let read_inputs = |kind: &str| -> Result<(Vec<TimedSample>, Vec<TimedExemplar>)> {
        let mut all_samples = sample_buffer(candidates.iter().map(|(_, m)| m.sample_count))?;
        let mut all_exemplars = Vec::new();
        let mut scratch = SamplePageScratch::default();
        // The planner ranks time windows. Decode in the same order as a
        // full read so a later part still wins an exact origin tie.
        let mut ordered: Vec<_> = candidates.iter().collect();
        ordered.sort_unstable_by_key(|(_, meta)| meta.part_id);
        for &(path, expected_meta) in &ordered {
            let file = fs.open(path, Open::READ).map_err(|e| {
                ContractError::StorageIo(format!("open L1 {kind} {}: {e}", path.display()))
            })?;
            let reader = L1PartReader::open(file)?;
            if reader.meta().tablet_id != tablet_id || reader.meta().scope_id != scope_id {
                return Err(ContractError::CrossScopePartViolation(
                    "on-disk L1 part metadata disagrees on (tablet_id, scope_id)",
                ));
            }
            if reader.meta().part_id != expected_meta.part_id {
                return Err(ContractError::CorruptFormat(
                    "on-disk L1 part_id mismatches manifest",
                ));
            }
            let first_row = all_samples.len();
            reader.read_all_samples_into(&mut all_samples, &mut scratch)?;
            if reader.meta().exemplar_count > 0 {
                reader.visit_exemplars(|ex| {
                    all_exemplars.push(ex);
                    Ok(())
                })?;
            }
            drop(reader);
            if let Some(parts) = live {
                preserve_later_ties(
                    fs,
                    dir,
                    expected_meta,
                    &mut all_samples[first_row..],
                    parts,
                    &ordered,
                )?;
            }
        }
        Ok((all_samples, all_exemplars))
    };

    match decision {
        CompactionDecision::HoldSeparate {
            union_series,
            amplification_bps,
        } => Ok(CompactionExecution::HeldSeparate {
            union_series,
            amplification_bps,
        }),
        CompactionDecision::Merge { .. } => {
            let next_level = max_level.saturating_add(1);
            let (raw_samples, raw_exemplars) = read_inputs("input")?;
            let merged = compact_versions(raw_samples);
            let merged_exemplars = compact_exemplar_versions(raw_exemplars);
            let part_id = *next_part_id;
            *next_part_id = next_part_id
                .checked_add(1)
                .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
            let out_path = dir.join(l1_part_filename(part_id));
            let out_meta = write_part(
                &out_path,
                L1PartBuildParams {
                    part_id,
                    level: next_level,
                    tablet_id,
                    scope_id,
                    hash_shard: preserve_shard,
                    zstd_level,
                },
                merged,
                merged_exemplars,
            )?;

            Ok(CompactionExecution::Merged {
                decision,
                output: (out_path, out_meta),
            })
        }
        CompactionDecision::HashSplit {
            union_series,
            fanout_pow2,
        } => {
            let out_level = max_level.max(1);
            let (raw_samples, raw_exemplars) = read_inputs("split input")?;
            let merged = compact_versions(raw_samples);
            let merged_exemplars = compact_exemplar_versions(raw_exemplars);
            let shard_count = 1usize << fanout_pow2;
            let mut buckets: Vec<Vec<TimedSample>> = vec![Vec::new(); shard_count];
            for sample in merged {
                let idx = usize::from(hash_shard_for_series(sample.series_id, fanout_pow2));
                buckets[idx].push(sample);
            }
            let mut ex_buckets: Vec<Vec<TimedExemplar>> = vec![Vec::new(); shard_count];
            for ex in merged_exemplars {
                let idx = usize::from(hash_shard_for_series(ex.series_id, fanout_pow2));
                ex_buckets[idx].push(ex);
            }

            let mut outputs = Vec::with_capacity(shard_count);
            for (idx, (bucket, ex_bucket)) in buckets.into_iter().zip(ex_buckets).enumerate() {
                if bucket.is_empty() && ex_bucket.is_empty() {
                    continue;
                }
                let part_id = *next_part_id;
                *next_part_id = next_part_id
                    .checked_add(1)
                    .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
                let out_path = dir.join(l1_part_filename(part_id));
                let out_meta = write_part(
                    &out_path,
                    L1PartBuildParams {
                        part_id,
                        level: out_level,
                        tablet_id,
                        scope_id,
                        hash_shard: (idx as u16, fanout_pow2),
                        zstd_level,
                    },
                    bucket,
                    ex_bucket,
                )?;
                outputs.push((out_path, out_meta));
            }

            // Defense-in-depth invariant check: shards are strictly pairwise disjoint in SeriesId!
            let mut seen = roaring::RoaringTreemap::new();
            for (_, m) in &outputs {
                if !m.series_bitmap.iter().all(|id| seen.insert(id)) {
                    return Err(ContractError::CorruptFormat(
                        "hash-split shards produced overlapping SeriesIds",
                    ));
                }
            }
            if seen.len() != union_series {
                return Err(ContractError::CorruptFormat(
                    "hash-split union series cardinality mismatch",
                ));
            }

            Ok(CompactionExecution::HashSplit {
                fanout_pow2,
                union_series,
                outputs,
            })
        }
    }
}

/// Priority-ordered compaction task selected by [`plan_next_compaction`] (Spec §5.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactionTask {
    /// Priority 1: Split a single oversized L1+ part whose `series_bitmap.len() > S_max`.
    OversizedSplit {
        scope_id: ScopeId,
        part_id: u64,
        fanout_pow2: u8,
    },
    /// Priority 2: Split multi-scope `HWTBL0P1` L0 checkpoint file(s) into per-scope `HWPART01` L1 files.
    SplitL0ToL1 { l0_part_ids: Vec<u64> },
    /// Priority 3: Merge parts for a `scope_id` exceeding `max_parts_per_scope`.
    PartCountPressureMerge {
        scope_id: ScopeId,
        candidate_part_ids: Vec<u64>,
    },
    /// Priority 4: Regular adaptive union merge of `>= min_merge_width` parts for `scope_id`.
    RegularUnionMerge {
        scope_id: ScopeId,
        candidate_part_ids: Vec<u64>,
    },
}

/// Configuration for the §5.5 4-tier priority compaction planner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionPlannerConfig {
    pub max_l0_batch: usize,
    pub max_parts_per_scope: usize,
    pub min_merge_width: usize,
    pub max_merge_width: usize,
}

impl Default for CompactionPlannerConfig {
    fn default() -> Self {
        Self {
            max_l0_batch: 8,
            max_parts_per_scope: 8,
            min_merge_width: 2,
            max_merge_width: 8,
        }
    }
}

/// Selects the highest-priority compaction task for one tablet following Spec §5.5:
/// ① Oversized `U > S_max` split -> ② L0 multi-scope split -> ③ File-count-exceeded merge -> ④ Regular union merge.
pub fn plan_next_compaction(
    l0_parts: &[L0PartMeta],
    l1_parts: &[SingleScopePartMeta],
    classifier: &ScopeTierClassifier,
    policy_override: Option<CompactionPolicy>,
    planner_cfg: CompactionPlannerConfig,
) -> Result<Option<CompactionTask>> {
    let l0: Vec<_> = l0_parts.iter().collect();
    let l1: Vec<_> = l1_parts.iter().collect();
    plan_compaction_from_refs(
        &l0,
        &l1,
        classifier,
        policy_override,
        planner_cfg,
        None,
        MergeRequest {
            after_scope: None,
            turn: MergeTurn::Normal,
        },
    )
}

pub(crate) struct MergeRequest {
    pub(crate) after_scope: Option<ScopeId>,
    pub(crate) turn: MergeTurn,
}

pub(crate) fn plan_compaction_from_refs(
    l0_parts: &[&L0PartMeta],
    l1_parts: &[&SingleScopePartMeta],
    classifier: &ScopeTierClassifier,
    policy_override: Option<CompactionPolicy>,
    planner_cfg: CompactionPlannerConfig,
    max_part_span_ms: Option<i64>,
    request: MergeRequest,
) -> Result<Option<CompactionTask>> {
    plan_compaction_with_windows(
        l0_parts,
        l1_parts,
        classifier,
        policy_override,
        planner_cfg,
        max_part_span_ms,
        request,
        false,
        |_| None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_compaction_with_windows(
    l0_parts: &[&L0PartMeta],
    l1_parts: &[&SingleScopePartMeta],
    classifier: &ScopeTierClassifier,
    policy_override: Option<CompactionPolicy>,
    planner_cfg: CompactionPlannerConfig,
    max_part_span_ms: Option<i64>,
    request: MergeRequest,
    per_tablet_only: bool,
    tablet_w: impl Fn(ScopeId) -> Option<u64>,
) -> Result<Option<CompactionTask>> {
    let policy_for = |scope_id: ScopeId| -> CompactionPolicy {
        let mut policy = policy_override.unwrap_or_else(|| classifier.policy_for_scope(scope_id));
        if let Some(cap) = max_part_span_ms {
            policy.t_max_ms = policy.t_max_ms.min(cap.max(1));
        }
        policy
    };

    // Priority 1: Oversized single L1+ part (`U > S_max`) not already split at or above required fanout.
    for part in l1_parts {
        let policy = policy_for(part.scope_id);
        let u = part.series_bitmap.len();
        if u > policy.s_max {
            let s_max = policy.s_max.max(1);
            let needed_shards = u.div_ceil(s_max).next_power_of_two();
            let fanout_pow2 = (needed_shards.trailing_zeros() as u8).clamp(1, 15);
            if part.hash_shard.1 < fanout_pow2 {
                return Ok(Some(CompactionTask::OversizedSplit {
                    scope_id: part.scope_id,
                    part_id: part.part_id,
                    fanout_pow2,
                }));
            }
        }
    }

    // Priority 2: L0 multi-scope checkpoint files -> split per ScopeId.
    if !l0_parts.is_empty() {
        let take = planner_cfg.max_l0_batch.max(1).min(l0_parts.len());
        let ids = l0_parts[..take].iter().map(|p| p.part_id).collect();
        return Ok(Some(CompactionTask::SplitL0ToL1 { l0_part_ids: ids }));
    }

    plan_l1_merge_with_windows(
        l1_parts,
        classifier,
        policy_override,
        planner_cfg,
        max_part_span_ms,
        request.after_scope,
        request.turn,
        per_tablet_only,
        tablet_w,
    )
}

/// One growing, time-sorted planner run. Execution still needs the exact
/// cardinality in its public decision, whereas planning only needs a yes/no.
struct MergeProbe {
    total_samples: u64,
    max_ts: i64,
    lower: u64,
    upper: u64,
    // Exact union and the number of leading parts it already includes.
    exact: Option<(CompactionWindow, usize)>,
}

impl MergeProbe {
    fn new(first: &SingleScopePartMeta) -> Result<Self> {
        first.validate()?;
        let count = first.series_bitmap.len();
        Ok(Self {
            total_samples: first.sample_count,
            max_ts: first.time_window.max_ts,
            lower: count,
            upper: count,
            exact: None,
        })
    }

    fn push(&mut self, first: &SingleScopePartMeta, part: &SingleScopePartMeta) -> Result<()> {
        // Keep CompactionWindow::push's validation order even below min_merge_width.
        part.validate()?;
        if part.tablet_id != first.tablet_id || part.scope_id != first.scope_id {
            return Err(ContractError::CrossScopePartViolation(
                "cannot evaluate or merge parts across different tablet_id or scope_id",
            ));
        }
        self.total_samples = self.total_samples.saturating_add(part.sample_count);
        self.max_ts = self.max_ts.max(part.time_window.max_ts);
        let count = part.series_bitmap.len();
        self.lower = self.lower.max(count);
        self.upper = self.upper.saturating_add(count);
        Ok(())
    }

    fn can_merge(
        &mut self,
        run: &[&SingleScopePartMeta],
        w: u64,
        policy: CompactionPolicy,
    ) -> Result<bool> {
        // Within one shard the first part has the minimum timestamp.
        let span = self
            .max_ts
            .saturating_sub(run[0].time_window.min_ts)
            .saturating_add(1);
        if self.total_samples > policy.samples_max
            || span > policy.t_max_ms
            || self.lower > policy.s_max
        {
            return Ok(false);
        }
        // ceil(U * 10_000 / W) <= A iff U * 10_000 <= A * W.
        let denominator = u128::from(w.max(1));
        let budget = u128::from(policy.a_max_bps) * denominator;
        let scaled_upper = u128::from(self.upper) * 10_000;
        if self.upper <= policy.s_max && scaled_upper <= budget {
            return Ok(true);
        }
        // evaluate casts the quotient to u64. Defer to it if that can wrap.
        if u128::from(self.lower) * 10_000 > budget
            && scaled_upper <= u128::from(u64::MAX) * denominator
        {
            return Ok(false);
        }

        // Only an ambiguous interval needs IDs. Reuse the exact prefix even
        // if later extensions were decided from bounds alone.
        let (window, included) = match self.exact {
            Some(ref mut pair) => pair,
            None => self.exact.insert((CompactionWindow::new(run[0])?, 1)),
        };
        for part in &run[*included..] {
            window.push(part)?;
        }
        *included = run.len();
        let CompactionDecision::Merge { union_series, .. } = window.evaluate(w, policy) else {
            return Ok(false);
        };
        self.lower = union_series;
        self.upper = union_series;
        Ok(true)
    }
}

/// Only online turns with an arriving small checkpoint use a reduced
/// rewrite budget. A skipped pair remains in the manifest until a later
/// visit. Offline planning, idle drains and full L0 batches use the
/// ordinary policy.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum MergeTurn {
    Normal,
    Writing(u64),
    Spare(u64),
}

impl MergeTurn {
    fn rows(self) -> Option<u64> {
        match self {
            Self::Normal => None,
            Self::Writing(limit) | Self::Spare(limit) => Some(limit),
        }
    }
}

/// Base window for per-(tablet, scope) active series cardinality `W`
/// (matching `store_pool::online::activity::PERIOD`). Parts within one
/// base window measure steady series count without snowballing across
/// cross-window merges.
pub(crate) const BASE_WINDOW_MS: i64 = 15 * 60 * 1000;
pub(crate) const MAX_TABLET_SCOPE_WINDOWS: usize = 8;

#[inline]
pub(crate) fn is_base_window_part(meta: &SingleScopePartMeta) -> bool {
    meta.time_window
        .max_ts
        .saturating_sub(meta.time_window.min_ts)
        < BASE_WINDOW_MS
}

/// Derives a stateless per-`(tablet, scope)` base-window cardinality `W`
/// directly from base-window L1 parts (`span < BASE_WINDOW_MS`), using the
/// same per-bucket max and latest-8-bucket ceiling mean as `OnlineMaintenance`'s
/// tracked window history, with zero heap allocation.
pub(crate) fn derive_base_window_w_iter<'a>(
    parts: impl IntoIterator<Item = &'a SingleScopePartMeta>,
) -> Option<u64> {
    let mut buckets = [(0i64, 0u64); MAX_TABLET_SCOPE_WINDOWS];
    let mut len = 0usize;
    for part in parts {
        if !is_base_window_part(part) {
            continue;
        }
        let series = part.series_bitmap.len().max(1);
        let bucket = part.time_window.min_ts.div_euclid(BASE_WINDOW_MS);
        if let Some(slot) = buckets[..len].iter_mut().find(|(b, _)| *b == bucket) {
            slot.1 = slot.1.max(series);
            continue;
        }
        if len < MAX_TABLET_SCOPE_WINDOWS {
            buckets[len] = (bucket, series);
            len += 1;
        } else if let Some((min_idx, &(oldest, _))) =
            buckets.iter().enumerate().min_by_key(|(_, &(b, _))| b)
        {
            if bucket > oldest {
                buckets[min_idx] = (bucket, series);
            }
        }
    }
    if len == 0 {
        return None;
    }
    let sum: u128 = buckets[..len].iter().map(|&(_, v)| u128::from(v)).sum();
    Some(sum.div_ceil(len as u128).max(1) as u64)
}

pub(crate) fn derive_base_window_w(scope_parts: &[&SingleScopePartMeta]) -> Option<u64> {
    derive_base_window_w_iter(scope_parts.iter().copied())
}

/// Resolves the `(W, policy)` pair shared by L1 merge planning and execution.
/// When `per_tablet_only` is true (online maintenance on a shared multi-tablet
/// node), `classifier`'s node-level window history is ignored for `W` so a
/// single tablet's union `U` is always compared against its own base window.
/// When `tablet_w` is unavailable (for example because the bounded
/// `(tablet, scope)` tracker was saturated by >4096 active combinations),
/// derive a stateless fallback `W` from any base-window L1 parts currently in
/// `scope_parts` so untracked combinations retain the scope's full compaction
/// budget and provable part-count bound. Only when no base-window part is
/// present (e.g. immediately after restart with already-compacted multi-window
/// parts) restrict `a_max_bps` to `1.0x` of the largest input part so
/// overlapping steady parts still merge while disjoint merged parts stay split.
pub(crate) fn resolve_merge_budget(
    classifier: &ScopeTierClassifier,
    scope_id: ScopeId,
    mut policy: CompactionPolicy,
    scope_parts: &[&SingleScopePartMeta],
    tablet_w: Option<u64>,
    per_tablet_only: bool,
) -> (u64, CompactionPolicy) {
    if let Some(w) = tablet_w {
        return (w.max(1), policy);
    }
    if per_tablet_only {
        if let Some(w) = derive_base_window_w(scope_parts) {
            return (w.max(1), policy);
        }
        let max_series = scope_parts
            .iter()
            .map(|p| p.series_bitmap.len())
            .max()
            .unwrap_or(1)
            .max(1);
        policy.a_max_bps = policy.a_max_bps.min(10_000);
        return (max_series, policy);
    }
    let avg_part_series = if scope_parts.is_empty() {
        1
    } else {
        let total: u64 = scope_parts.iter().map(|p| p.series_bitmap.len()).sum();
        (total / scope_parts.len() as u64).max(1)
    };
    let w = classifier
        .mean_window_active_series_w(scope_id)
        .unwrap_or(avg_part_series)
        .max(1);
    (w, policy)
}

#[allow(dead_code)]
pub(crate) fn plan_l1_merge_from_refs(
    l1_parts: &[&SingleScopePartMeta],
    classifier: &ScopeTierClassifier,
    policy_override: Option<CompactionPolicy>,
    planner_cfg: CompactionPlannerConfig,
    max_part_span_ms: Option<i64>,
    after_scope: Option<ScopeId>,
    turn: MergeTurn,
) -> Result<Option<CompactionTask>> {
    plan_l1_merge_with_windows(
        l1_parts,
        classifier,
        policy_override,
        planner_cfg,
        max_part_span_ms,
        after_scope,
        turn,
        false,
        |_| None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_l1_merge_with_windows(
    l1_parts: &[&SingleScopePartMeta],
    classifier: &ScopeTierClassifier,
    policy_override: Option<CompactionPolicy>,
    planner_cfg: CompactionPlannerConfig,
    max_part_span_ms: Option<i64>,
    after_scope: Option<ScopeId>,
    turn: MergeTurn,
    per_tablet_only: bool,
    tablet_w: impl Fn(ScopeId) -> Option<u64>,
) -> Result<Option<CompactionTask>> {
    // Spare turns only combine balanced runs in pressured scopes.
    let spare = matches!(turn, MergeTurn::Spare(_));
    let row_limit = turn.rows();
    // Group L1+ parts by `(scope_id, hash_shard)` sorted by `(min_ts, max_ts, part_id)`.
    let mut by_scope: BTreeMap<ScopeId, Vec<&SingleScopePartMeta>> = BTreeMap::new();
    for p in l1_parts {
        by_scope.entry(p.scope_id).or_default().push(*p);
    }
    for parts in by_scope.values_mut() {
        if spare && parts.len() <= planner_cfg.max_parts_per_scope {
            continue;
        }
        parts.sort_by_key(|p| {
            (
                p.hash_shard,
                p.time_window.min_ts,
                p.time_window.max_ts,
                p.part_id,
            )
        });
    }

    let find_mergeable_run = |scope_id: ScopeId,
                              parts: &[&SingleScopePartMeta]|
     -> Result<Option<Vec<u64>>> {
        let min_w = planner_cfg.min_merge_width.max(2);
        let max_w = planner_cfg.max_merge_width.max(min_w);
        if parts.len() < min_w {
            return Ok(None);
        }
        let mut policy = policy_override.unwrap_or_else(|| classifier.policy_for_scope(scope_id));
        if let Some(limit) = row_limit {
            policy.samples_max = policy.samples_max.min(limit);
        }
        if let Some(cap) = max_part_span_ms {
            policy.t_max_ms = policy.t_max_ms.min(cap.max(1));
        }
        let (w, policy) = resolve_merge_budget(
            classifier,
            scope_id,
            policy,
            parts,
            tablet_w(scope_id),
            per_tablet_only,
        );

        // Stop repeatedly rewriting a large historical part for a small
        // trailing batch. Preserve age order among balanced runs. If file
        // count requires progress, remember the smallest legal fallback.
        //
        // On online multi-tablet nodes (`per_tablet_only`), also avoid fusing
        // two substantial disjoint churn waves (`< 25%` overlap) into one L1
        // part: merging disjoint waves yields zero delta compression while
        // interleaving retired series into active-window data pages and bounds.
        // Under file-count pressure (`> max_parts_per_scope`), older retired
        // disjoint runs may still coalesce as long as they stay strictly
        // isolated from the active tail generation.
        const CHURN_COHESION_MIN_SERIES: u64 = 256;
        let parts_cohesive = |a: &SingleScopePartMeta, b: &SingleScopePartMeta| -> bool {
            let (a_len, b_len) = (a.series_bitmap.len(), b.series_bitmap.len());
            let max_series = a_len.max(b_len);
            if max_series < CHURN_COHESION_MIN_SERIES {
                return true;
            }
            let min_series = a_len.min(b_len);
            let min_overlap = (min_series / 4).max(1);
            a.series_bitmap
                .overlap_at_least(&b.series_bitmap, min_overlap)
        };
        let pressure = parts.len() > planner_cfg.max_parts_per_scope;
        let active_tail = if per_tablet_only {
            parts.len().checked_sub(1)
        } else {
            None
        };
        let mut disjoint_balanced: Option<(usize, usize)> = None;
        let mut fallback: Option<(u64, usize, usize)> = None;
        let ids =
            |start: usize, end: usize| parts[start..end].iter().map(|part| part.part_id).collect();
        for start in 0..=parts.len() - min_w {
            let first = parts[start];
            if row_limit.is_some_and(|limit| first.sample_count > limit) {
                continue;
            }
            let mut window = MergeProbe::new(first)?;
            let mut largest = first.sample_count;
            let mut cohesive = true;
            let mut balanced = None;
            let mut local_disjoint_balanced = None;
            let upper = start.saturating_add(max_w).min(parts.len());
            for (offset, &part) in parts[start + 1..upper].iter().enumerate() {
                if part.hash_shard != first.hash_shard
                    || row_limit.is_some_and(|limit| part.sample_count > limit)
                {
                    break;
                }
                let end = start + offset + 2;
                if per_tablet_only
                    && cohesive
                    && (!parts_cohesive(parts[end - 2], part) || !parts_cohesive(first, part))
                {
                    cohesive = false;
                }
                if per_tablet_only && !cohesive {
                    if !pressure || balanced.is_some() {
                        break;
                    }
                    let touches_active_tail = active_tail.is_some_and(|tail_idx| {
                        end > tail_idx || parts_cohesive(part, parts[tail_idx])
                    });
                    if touches_active_tail {
                        break;
                    }
                }
                window.push(first, part)?;
                largest = largest.max(part.sample_count);
                if end - start < min_w {
                    continue;
                }
                if !window.can_merge(&parts[start..end], w, policy)? {
                    break;
                }
                let total_samples = window.total_samples;
                let rest = total_samples.saturating_sub(largest);
                if largest <= rest.saturating_mul(2) {
                    if cohesive {
                        balanced = Some(end);
                    } else {
                        local_disjoint_balanced = Some(end);
                    }
                } else if pressure
                    && !spare
                    && fallback.is_none_or(|(cost, _, _)| total_samples < cost)
                {
                    fallback = Some((total_samples, start, end));
                }
            }
            if let Some(end) = balanced {
                return Ok(Some(ids(start, end)));
            }
            if let (None, Some(end)) = (disjoint_balanced, local_disjoint_balanced) {
                disjoint_balanced = Some((start, end));
            }
        }
        if let Some((start, end)) = disjoint_balanced {
            return Ok(Some(ids(start, end)));
        }
        Ok(fallback.map(|(_, start, end)| ids(start, end)))
    };

    // Resume after the last successful merge on this tablet, wrapping once
    // within each priority. The cursor scope may have disappeared meanwhile.
    let scopes = by_scope
        .range((after_scope.map_or(Unbounded, Excluded), Unbounded))
        .chain(after_scope.into_iter().flat_map(|id| by_scope.range(..=id)));
    // Priority 3: Scope exceeding `max_parts_per_scope`.
    for (&scope_id, parts) in scopes.clone() {
        if parts.len() > planner_cfg.max_parts_per_scope {
            if let Some(ids) = find_mergeable_run(scope_id, parts)? {
                return Ok(Some(CompactionTask::PartCountPressureMerge {
                    scope_id,
                    candidate_part_ids: ids,
                }));
            }
        }
    }

    if spare {
        return Ok(None);
    }

    // Priority 4: Regular adaptive union merge.
    for (&scope_id, parts) in scopes {
        if parts.len() > planner_cfg.max_parts_per_scope {
            continue;
        }
        if let Some(ids) = find_mergeable_run(scope_id, parts)? {
            return Ok(Some(CompactionTask::RegularUnionMerge {
                scope_id,
                candidate_part_ids: ids,
            }));
        }
    }

    Ok(None)
}

/// Convenience helper returning all distinct `SeriesId`s in `part_metas` overlapping `window`.
pub fn active_series_across_parts(
    parts: &[SingleScopePartMeta],
    query_window: hourwing_tablet_contract::coverage::TimeRange,
) -> BTreeSet<SeriesId> {
    let mut set = BTreeSet::new();
    for p in parts {
        if p.time_window.intersect(query_window).is_none() {
            continue;
        }
        for b in p.series_time_bounds.iter() {
            if b.time_range.intersect(query_window).is_some() {
                set.insert(b.series_id);
            }
        }
    }
    set
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_tablet_contract::coverage::TimeRange;
    use hourwing_tablet_contract::format::PART_MAGIC;
    use hourwing_tablet_contract::ids::{Epoch, OriginSeq, SlotId, TabletSeq};
    use hourwing_tablet_contract::parts::{L0ScopeSection, SeriesIdBitmap, SeriesTimeBounds};

    fn synth_l1(part_id: u64, scope: ScopeId, count: u64, t0: i64, t1: i64) -> SingleScopePartMeta {
        let mut bm = SeriesIdBitmap::new();
        let mut bounds = Vec::new();
        let tr = TimeRange::inclusive(t0, t1).expect("tr");
        for i in 1..=count {
            let sid = SeriesId::encode(SlotId(1), i).expect("sid");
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
            sample_count: count,
            exemplar_count: 0,
            min_origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            max_origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
        }
    }

    #[test]
    fn merge_probe_matches_eager_union_and_skips_decidable_prefixes() {
        let part = |id: u64, ids: &[u64]| {
            let mut p = synth_l1(id, ScopeId(2), 0, id as i64, id as i64);
            let mut bounds = Vec::new();
            for &raw in ids {
                let series_id = SeriesId(raw);
                p.series_bitmap.insert(series_id);
                bounds.push(SeriesTimeBounds {
                    series_id,
                    time_range: p.time_window,
                });
            }
            p.sample_count = ids.len() as u64;
            p.series_time_bounds = bounds.into();
            p.series_bitmap.share_index(&p.series_time_bounds).unwrap();
            p
        };
        let parts = [
            part(1, &[1, 2, 3]),
            part(2, &[1, 2, 3]),
            part(3, &[4]),
            part(4, &[1, 5]),
            part(5, &[6]),
        ];
        let refs: Vec<_> = parts.iter().collect();
        let compare = |w, policy: CompactionPolicy, min_width| {
            let mut eager = CompactionWindow::new(refs[0]).unwrap();
            let mut probe = MergeProbe::new(refs[0]).unwrap();
            let mut scanned = Vec::new();
            for end in 2..=refs.len() {
                eager.push(refs[end - 1]).unwrap();
                probe.push(refs[0], refs[end - 1]).unwrap();
                if end < min_width {
                    continue;
                }
                let expected = eager.evaluate(w, policy);
                let merge = probe.can_merge(&refs[..end], w, policy).unwrap();
                assert_eq!(
                    merge,
                    matches!(expected, CompactionDecision::Merge { .. }),
                    "prefix={end}, w={w}, policy={policy:?}"
                );
                scanned.push(probe.exact.as_ref().map_or(0, |(_, n)| *n));
                let CompactionDecision::Merge { total_samples, .. } = expected else {
                    break;
                };
                assert_eq!(probe.total_samples, total_samples);
            }
            scanned
        };
        let policy = CompactionPolicy {
            tier: ScopeTier::Small,
            s_max: 10,
            a_max_bps: 10_000,
            samples_max: 10,
            t_max_ms: 5,
        };
        assert_eq!(compare(10, policy, 2), [0, 0, 0, 0]);
        assert_eq!(compare(2, policy, 2), [0]);
        // Exact U=3, then U<=4 suffices, then catch up the skipped and new parts.
        assert_eq!(compare(5, policy, 2), [2, 2, 4, 5]);
        for w in [0, 3, u64::MAX] {
            for s_max in [2, 3, 5, 10] {
                for a_max_bps in [9_999, 10_000, 16_666, 16_667, u64::MAX] {
                    let limits = CompactionPolicy {
                        s_max,
                        a_max_bps,
                        ..policy
                    };
                    compare(w, limits, 2);
                    compare(w, limits, 3);
                }
            }
        }
        let mut limited = policy;
        limited.samples_max = 5;
        assert_eq!(compare(5, limited, 2), [0]);
        limited = policy;
        limited.t_max_ms = 1;
        assert_eq!(compare(5, limited, 2), [0]);

        // All prefixes here are balanced and the first pair fits. Compare
        // the actual plan with the longest exact prefix, including its order.
        let scope_id = ScopeId(2);
        for w in 3..=6 {
            let mut classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
            classifier.observe_window(scope_id, w);
            let mut eager = CompactionWindow::new(refs[0]).unwrap();
            let mut candidate_part_ids = vec![refs[0].part_id];
            for part in &refs[1..] {
                eager.push(part).unwrap();
                if !matches!(eager.evaluate(w, policy), CompactionDecision::Merge { .. }) {
                    break;
                }
                candidate_part_ids.push(part.part_id);
            }
            let plan =
                plan_next_compaction(&[], &parts, &classifier, Some(policy), Default::default());
            assert_eq!(
                plan,
                Ok(Some(CompactionTask::RegularUnionMerge {
                    scope_id,
                    candidate_part_ids
                }))
            );
        }
    }

    #[test]
    fn merge_probe_preserves_validation_before_the_first_policy_check() {
        let classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
        let cfg = CompactionPlannerConfig {
            min_merge_width: 3,
            ..Default::default()
        };
        let mut first = synth_l1(1, ScopeId(2), 1, 0, 1);
        first.sample_count = u64::MAX;
        let second = synth_l1(2, ScopeId(2), 1, 2, 3);
        let mut last = synth_l1(3, ScopeId(2), 1, 4, 5);
        last.tablet_id = TabletId(2);
        for level in [0, 1] {
            last.level = level;
            let mut eager = CompactionWindow::new(&first).unwrap();
            eager.push(&second).unwrap();
            let expected = eager.push(&last).unwrap_err();
            // The sample budget already fails, but the third part still needs
            // validation, including metadata errors before cross-tablet errors.
            let plan = plan_l1_merge_from_refs(
                &[&last, &second, &first],
                &classifier,
                None,
                cfg,
                None,
                None,
                MergeTurn::Normal,
            );
            assert_eq!(plan, Err(expected));
        }
    }

    #[test]
    fn extra_merges_wrap_between_pressured_scopes_and_respect_rewrite_cost() {
        let classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
        let cfg = CompactionPlannerConfig {
            max_parts_per_scope: 2,
            ..Default::default()
        };
        let mut parts = Vec::new();
        for (scope, sizes) in [
            (2, [1, 1, 1]),
            (4, [1, 4, 16]),
            (6, [5, 5, 5]),
            (8, [1, 1, 1]),
        ] {
            for rows in sizes {
                let id = parts.len() as u64 + 1;
                let mut part = synth_l1(id, ScopeId(scope), 1, id as i64, id as i64);
                part.sample_count = rows;
                parts.push(part);
            }
        }
        let refs: Vec<_> = parts.iter().collect();
        let pick = |after, budget: Option<u64>| match plan_l1_merge_from_refs(
            &refs,
            &classifier,
            None,
            cfg,
            None,
            Some(ScopeId(after)),
            budget.map_or(MergeTurn::Normal, MergeTurn::Spare),
        )
        .unwrap()
        .unwrap()
        {
            CompactionTask::PartCountPressureMerge { scope_id, .. } => scope_id.0,
            _ => panic!("expected a pressure merge"),
        };
        // Scope 4 needs the normal unbalanced fallback, 6 exceeds the extra budget.
        assert_eq!(pick(2, Some(8)), 8);
        assert_eq!(pick(8, Some(8)), 2);
        assert_eq!(pick(2, None), 4);
        assert_eq!(pick(4, None), 6);
        // Two balanced parts at the threshold can wait for a normal turn.
        assert!(plan_l1_merge_from_refs(
            &refs[..2],
            &classifier,
            None,
            cfg,
            None,
            None,
            MergeTurn::Spare(8)
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn an_active_turn_caps_all_inputs_and_a_quiet_turn_catches_up() {
        let classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
        let cfg = CompactionPlannerConfig {
            max_merge_width: 2,
            max_parts_per_scope: 2,
            ..Default::default()
        };
        let scope = ScopeId(7);
        let parts: Vec<_> = [7, 6, 3, 5]
            .into_iter()
            .enumerate()
            .map(|(index, rows)| {
                let mut part = synth_l1(index as u64 + 1, scope, 1, index as i64, index as i64);
                part.sample_count = rows;
                part
            })
            .collect();
        let refs: Vec<_> = parts.iter().collect();
        let pick = |start, end, turn| {
            plan_l1_merge_from_refs(&refs[start..end], &classifier, None, cfg, None, None, turn)
                .unwrap()
        };
        // Each input fits individually. Only the newest pair fits together.
        // Even pressure fallback must respect the total row cap.
        let writing = MergeTurn::Writing(8);
        assert!(pick(0, 3, writing).is_none());
        assert!(matches!(
            pick(0, 4, writing),
            Some(CompactionTask::PartCountPressureMerge { candidate_part_ids, .. })
                if candidate_part_ids == [3, 4]
        ));
        // A scheduled turn still handles scopes at the file count threshold.
        assert!(pick(2, 4, MergeTurn::Spare(8)).is_none());
        assert!(matches!(
            pick(2, 4, writing),
            Some(CompactionTask::RegularUnionMerge { candidate_part_ids, .. })
                if candidate_part_ids == [3, 4]
        ));
        assert!(matches!(
            pick(0, 4, MergeTurn::Normal),
            Some(CompactionTask::PartCountPressureMerge { candidate_part_ids, .. })
                if candidate_part_ids == [1, 2]
        ));
    }

    #[test]
    fn l1_planner_defers_large_history_until_the_tail_can_pay_for_the_rewrite() {
        let classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
        let mut cfg = CompactionPlannerConfig::default();
        let scope = ScopeId(2);
        let mut oldest = synth_l1(1, scope, 5, 0, 100);
        oldest.sample_count = 1000;
        let mut middle = synth_l1(2, scope, 5, 200, 300);
        middle.sample_count = 40;
        let mut newest = synth_l1(3, scope, 5, 400, 500);
        newest.sample_count = 30;
        let plan = |parts: &[&SingleScopePartMeta], cfg| {
            plan_l1_merge_from_refs(parts, &classifier, None, cfg, None, None, MergeTurn::Normal)
                .unwrap()
        };
        assert!(plan(&[&oldest, &middle], cfg).is_none());
        assert!(matches!(
            plan(&[&newest, &oldest, &middle], cfg),
            Some(CompactionTask::RegularUnionMerge {candidate_part_ids, ..})
                if candidate_part_ids == [2,3]
        ));
        cfg.max_parts_per_scope = 2;
        newest.sample_count = 5;
        assert!(matches!(
            plan(&[&newest, &oldest, &middle], cfg),
            Some(CompactionTask::PartCountPressureMerge {candidate_part_ids, ..})
                if candidate_part_ids == [2,3]
        ));
        newest.hash_shard = (1, 1);
        assert!(matches!(
            plan(&[&newest, &oldest, &middle], cfg),
            Some(CompactionTask::PartCountPressureMerge {candidate_part_ids, ..})
                if candidate_part_ids == [1,2]
        ));
        middle.hash_shard = (0, 1);
        assert!(plan(&[&newest, &oldest, &middle], cfg).is_none());
    }

    #[test]
    fn planner_prioritizes_oversized_split_then_l0_split_then_pressure_then_regular_merge() {
        let clf = ScopeTierClassifier::new(ScopeTierConfig::default()).expect("clf");
        let policy = CompactionPolicy {
            tier: ScopeTier::Small,
            s_max: 50,
            a_max_bps: 30_000,
            samples_max: 100_000,
            t_max_ms: 86_400_000,
        };
        let cfg = CompactionPlannerConfig {
            max_l0_batch: 4,
            max_parts_per_scope: 2,
            min_merge_width: 2,
            max_merge_width: 4,
        };

        let sid = SeriesId::encode(SlotId(1), 1).expect("sid");
        let mut bm = SeriesIdBitmap::new();
        bm.insert(sid);
        let tr = TimeRange::inclusive(0, 100).expect("tr");
        let l0 = L0PartMeta::new(
            10,
            TabletId(1),
            vec![L0ScopeSection {
                scope_id: ScopeId(2),
                page_offset: 0,
                page_len: 32,
                index_offset: 32,
                index_len: 32,
                exemplar_offset: 64,
                exemplar_len: 0,
                exemplar_count: 0,
                series_bitmap: bm,
                series_time_bounds: vec![SeriesTimeBounds {
                    series_id: sid,
                    time_range: tr,
                }]
                .into(),
                section_time_range: tr,
                sample_count: 1,
                min_origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                max_origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            }],
        )
        .expect("l0");

        let oversized = synth_l1(1, ScopeId(2), 120, 0, 1000);
        let p1 = synth_l1(2, ScopeId(3), 10, 0, 1000);
        let p2 = synth_l1(3, ScopeId(3), 10, 1001, 2000);
        let p3 = synth_l1(4, ScopeId(3), 10, 2001, 3000);

        // 1) Oversized > S_max wins even when L0 parts are waiting!
        assert_eq!(
            plan_next_compaction(
                std::slice::from_ref(&l0),
                &[oversized, p1.clone(), p2.clone(), p3.clone()],
                &clf,
                Some(policy),
                cfg
            )
            .expect("p1"),
            Some(CompactionTask::OversizedSplit {
                scope_id: ScopeId(2),
                part_id: 1,
                fanout_pow2: 2,
            })
        );

        // 2) Without oversized parts, L0 split wins over L1 merges!
        assert_eq!(
            plan_next_compaction(
                std::slice::from_ref(&l0),
                &[p1.clone(), p2.clone(), p3.clone()],
                &clf,
                Some(policy),
                cfg
            )
            .expect("p2"),
            Some(CompactionTask::SplitL0ToL1 {
                l0_part_ids: vec![10],
            })
        );

        // 3) Without L0 parts, 3 parts > max_parts_per_scope (2) triggers PartCountPressureMerge!
        assert!(matches!(
            plan_next_compaction(&[], &[p1.clone(), p2.clone(), p3], &clf, Some(policy), cfg)
                .expect("p3"),
            Some(CompactionTask::PartCountPressureMerge {
                scope_id: ScopeId(3),
                ..
            })
        ));

        // 4) With 2 parts <= max_parts_per_scope (2), triggers RegularUnionMerge!
        assert!(matches!(
            plan_next_compaction(&[], &[p1, p2], &clf, Some(policy), cfg).expect("p4"),
            Some(CompactionTask::RegularUnionMerge {
                scope_id: ScopeId(3),
                ..
            })
        ));
    }

    #[test]
    fn time_window_split_keeps_point_versions_sorted_and_has_a_hard_copy_limit() {
        use hourwing_tablet_contract::SampleValue;
        let row = |local, timestamp_ms, seq| TimedSample {
            series_id: SeriesId::encode(SlotId(1), local).unwrap(),
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(seq as f64),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        };
        let mut input = vec![
            row(1, 9, 1),
            row(1, 9, 2),
            row(1, 10, 3),
            row(2, 1, 4),
            row(2, 10, 5),
            row(3, 1, 6),
        ];
        let base = input.as_ptr();
        let split = compact_versions_in_windows(&mut input, Some(10));
        assert_eq!(input.as_ptr(), base);
        let (older, recent) = input.split_at(split);
        assert_eq!(recent, [row(1, 10, 3), row(2, 10, 5)]);
        assert_eq!(
            older,
            [row(1, 9, 1), row(1, 9, 2), row(2, 1, 4), row(3, 1, 6)]
        );
        input.truncate(split);
        let split = compact_versions_in_windows(&mut input, Some(2));
        let (older, recent) = input.split_at(split);
        assert_eq!(older, [row(2, 1, 4), row(3, 1, 6)]);
        assert_eq!(recent, [row(1, 9, 1), row(1, 9, 2)]);
        assert_eq!(compact_versions_in_windows(&mut input, Some(i64::MIN)), 0);
        assert_eq!(compact_versions_in_windows(&mut input, Some(i64::MAX)), 4);

        let mut large: Vec<_> = (1..=65_537)
            .flat_map(|id| [row(id, 1, 1), row(id, 2, 2)])
            .collect();
        let base = large.as_ptr();
        let split = compact_versions_in_windows(&mut large, Some(2));
        assert_eq!(large.as_ptr(), base);
        assert_eq!(large.len(), 131_074);
        assert_eq!(split, 65_537);
        for (idx, (older, recent)) in large[..split].iter().zip(&large[split..]).enumerate() {
            let id = idx as u64 + 1;
            assert_eq!(*older, row(id, 1, 1));
            assert_eq!(*recent, row(id, 2, 2));
        }
        large.pop();
        let split = compact_versions_in_windows(&mut large, Some(2));
        assert_eq!(large.as_ptr(), base);
        assert_eq!(large.len() - split, 65_536);
        assert!(large[..split].iter().all(|sample| sample.timestamp_ms == 1));
        assert!(large[split..].iter().all(|sample| sample.timestamp_ms == 2));

        large.truncate(split);
        large.push(row(1, i64::MAX, 3));
        assert_eq!(
            compact_versions_in_windows(&mut large, Some(i64::MAX)),
            split
        );
        assert_eq!(large[split], row(1, i64::MAX, 3));
        large.clear();
        assert_eq!(compact_versions_in_windows(&mut large, Some(0)), 0);

        let mut edges = vec![row(1, 0, 1), row(2, i64::MIN, 2), row(1, i64::MAX, 3)];
        assert_eq!(
            compact_versions_in_windows(&mut edges, Some(i64::MIN + 1)),
            1
        );
        assert_eq!(
            edges,
            [row(2, i64::MIN, 2), row(1, 0, 1), row(1, i64::MAX, 3)]
        );
        assert_eq!(compact_versions_in_windows(&mut edges, None), 3);
        assert_eq!(
            edges,
            [row(1, 0, 1), row(1, i64::MAX, 3), row(2, i64::MIN, 2)]
        );
    }

    fn window_row(local: u64, timestamp_ms: i64, seq: u64, ordinal: u32) -> TimedSample {
        TimedSample {
            series_id: SeriesId::encode(SlotId(1), local).unwrap(),
            timestamp_ms,
            start_timestamp_ms: i64::from(ordinal),
            value: hourwing_tablet_contract::SampleValue::Float(seq as f64 + f64::from(ordinal)),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), ordinal),
        }
    }

    #[test]
    fn sparse_windows_skip_gaps_and_keep_inclusive_edges_in_place() {
        let (lo, hi) = (i64::MIN, i64::MAX);
        let row = |ts| window_row(1, ts, 1, 0);
        let mut rows = vec![
            row(0),
            row(hi),
            row(lo),
            row(hi - 3),
            row(lo + 1),
            row(hi - 2),
            row(-2),
            row(hi - 5),
            row(0),
        ];
        let base = rows.as_ptr();
        let mut extra = MAX_EXTRA_WINDOWS_PER_SPLIT;
        let ranges = compact_mixed_windows(&mut rows, Vec::new(), lo, hi - 2, 3, &mut extra);
        assert_eq!(rows.as_ptr(), base);
        assert_eq!(ranges.len(), 4);
        assert_eq!(extra, MAX_EXTRA_WINDOWS_PER_SPLIT - 2);
        for ((range, _), (a, b)) in
            ranges
                .into_iter()
                .zip([(hi - 2, hi), (hi - 5, hi - 3), (-2, 0), (lo, lo + 1)])
        {
            assert_eq!(rows[range], [row(a), row(b)]);
        }
    }

    #[test]
    fn mixed_windows_bound_files_per_scope_and_across_the_split() {
        use crate::l0_part::write_l0_part_file;
        use hourwing_faultfs::CrashFs;

        let fs = CrashFs::new();
        let dir = Path::new("/");
        let tablet = TabletId(1);
        let path = dir.join(l0_part_filename(1));
        let count = MAX_WINDOWS_PER_SCOPE as i64 + 3;
        let rows: Vec<_> = (0..count).rev().map(|ts| window_row(1, ts, 1, 0)).collect();
        let mut sections: BTreeMap<_, _> = (2..=5).map(|id| (ScopeId(id), rows.clone())).collect();
        sections.insert(ScopeId(6), vec![window_row(2, 1, 1, 0)]);
        write_l0_part_file(&fs, &path, 1, tablet, sections, 1).unwrap();
        let mut next = 2;
        let parts = split_l0_parts_to_l1_with_writer(
            &fs,
            dir,
            tablet,
            &[path],
            &mut next,
            |_| Some(1),
            1,
            |path, params, rows, exemplars| {
                assert_eq!(
                    matches!(&rows, L1Rows::Owned(_)),
                    params.scope_id == ScopeId(6)
                );
                write_l1_rows_with_exemplars(&fs, path, params, rows, exemplars)
            },
        )
        .unwrap();
        assert_eq!(parts.len(), 4 * 2 + MAX_EXTRA_WINDOWS_PER_SPLIT + 1);
        assert_eq!(next, 2 + parts.len() as u64);
        // The last mixed scope gets the original two outputs, larger (older) first.
        for (id, expected) in [(2, 8), (3, 8), (4, 6), (5, 2)] {
            let group: Vec<_> = parts
                .iter()
                .filter(|(_, m)| m.scope_id == ScopeId(id))
                .collect();
            assert_eq!(group.len(), expected);
            let oldest_end = count - expected as i64;
            assert_eq!(
                group[0].1.time_window,
                TimeRange::inclusive(0, oldest_end).unwrap()
            );
            let mut recovered = Vec::new();
            for (index, (path, meta)) in group.into_iter().enumerate() {
                if index > 0 {
                    let ts = count - index as i64;
                    assert_eq!(meta.time_window, TimeRange::inclusive(ts, ts).unwrap());
                }
                let reader = L1PartReader::open(fs.open(path, Open::READ).unwrap()).unwrap();
                recovered.extend(reader.read_all_samples().unwrap());
            }
            recovered.sort_unstable_by_key(|s| std::cmp::Reverse(s.timestamp_ms));
            assert_eq!(recovered, rows);
        }
    }

    #[test]
    fn mixed_backfills_recover_historical_cuts_and_allow_ordinary_merges() {
        use crate::l0_part::write_l0_part_file;
        use hourwing_faultfs::CrashFs;

        let fs = CrashFs::new();
        let dir = Path::new("/");
        let tablet = TabletId(1);
        let scope = ScopeId(2);
        let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
        let span = policy.t_max_ms;
        let day = 86_400_000_i64;
        let ends = [30 * day, 20 * day, 10 * day];
        let inputs = [dir.join(l0_part_filename(1)), dir.join(l0_part_filename(2))];
        let base = ends
            .into_iter()
            .flat_map(|ts| [window_row(2, ts - span + 1, 1, 0), window_row(1, ts, 1, 0)])
            .collect();
        let updates = ends
            .into_iter()
            .flat_map(|ts| [window_row(1, ts, 2, 0), window_row(1, ts, 1, 3)])
            .collect();
        for (id, path, rows) in [(1, &inputs[0], base), (2, &inputs[1], updates)] {
            write_l0_part_file(&fs, path, id, tablet, BTreeMap::from([(scope, rows)]), 1).unwrap();
        }
        let mut next = 3;
        let parts = split_l0_parts_to_l1_with_writer(
            &fs,
            dir,
            tablet,
            &inputs,
            &mut next,
            |_| Some(span),
            1,
            |path, params, rows, exemplars| {
                assert!(matches!(&rows, L1Rows::Window(_)));
                write_l1_rows_with_exemplars(&fs, path, params, rows, exemplars)
            },
        )
        .unwrap();
        assert_eq!(parts.len(), ends.len());
        fs.sync_dir(dir).unwrap();
        let restored = fs.crash_image().recover();
        for ((path, meta), ts) in parts.iter().zip(ends) {
            let start = ts - span + 1;
            assert_eq!(meta.time_window, TimeRange::inclusive(start, ts).unwrap());
            let reader = L1PartReader::open(restored.open(path, Open::READ).unwrap()).unwrap();
            assert_eq!(
                reader.read_all_samples().unwrap(),
                [
                    window_row(1, ts, 1, 3),
                    window_row(1, ts, 2, 0),
                    window_row(2, start, 1, 0),
                ]
            );
            for (seq, ordinal) in [(1, 3), (2, 0)] {
                let expected = window_row(1, ts, seq, ordinal);
                let cut = ReadWatermark::new(Epoch(1), TabletSeq(seq));
                assert_eq!(
                    reader
                        .query_series(expected.series_id, cut, meta.time_window)
                        .unwrap(),
                    [expected]
                );
            }
            let peer = synth_l1(next, scope, 2, start, ts);
            let mut probe = MergeProbe::new(meta).unwrap();
            probe.push(meta, &peer).unwrap();
            assert!(probe.can_merge(&[meta, &peer], 2, policy).unwrap());
        }
    }

    #[test]
    fn large_window_split_round_trips_both_sides_and_historical_cuts() {
        use crate::l0_part::write_l0_part_file;
        use hourwing_faultfs::CrashFs;
        use hourwing_tablet_contract::SampleValue;

        const WIDTH: i64 = 65_537;
        let fs = CrashFs::new();
        let dir = Path::new("/");
        let tablet = TabletId(1);
        let scope = ScopeId(2);
        let sid = SeriesId::encode(SlotId(1), 1).unwrap();
        let row = |timestamp_ms, seq, ordinal| TimedSample {
            series_id: sid,
            timestamp_ms,
            start_timestamp_ms: i64::from(ordinal),
            value: SampleValue::Float(seq as f64 + f64::from(ordinal)),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), ordinal),
        };
        // Each side is still over the old copy limit after ordinal dedup.
        let inputs = [dir.join(l0_part_filename(1)), dir.join(l0_part_filename(2))];
        let base = (1..=2 * WIDTH).map(|ts| row(ts, 1, 0)).collect();
        let updates = [WIDTH, WIDTH + 1]
            .into_iter()
            .flat_map(|ts| [row(ts, 1, 2), row(ts, 2, 0)])
            .collect();
        for (id, path, rows) in [(1, &inputs[0], base), (2, &inputs[1], updates)] {
            write_l0_part_file(&fs, path, id, tablet, BTreeMap::from([(scope, rows)]), 1).unwrap();
        }

        let mut next = 3;
        let parts = split_l0_parts_to_l1_with_writer(
            &fs,
            dir,
            tablet,
            &inputs,
            &mut next,
            |_| Some(WIDTH),
            1,
            |path, params, rows, exemplars| {
                assert!(matches!(&rows, L1Rows::Window(_)));
                write_l1_rows_with_exemplars(&fs, path, params, rows, exemplars)
            },
        )
        .unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(next, 5);
        for ((path, meta), (start, end, point)) in parts
            .iter()
            .zip([(WIDTH + 1, 2 * WIDTH, WIDTH + 1), (1, WIDTH, WIDTH)])
        {
            assert_eq!(meta.time_window, TimeRange::inclusive(start, end).unwrap());
            assert_eq!(meta.sample_count, WIDTH as u64 + 1);
            let reader = L1PartReader::open(fs.open(path, Open::READ).unwrap()).unwrap();
            let all = reader.read_all_samples().unwrap();
            let expected = (start..=end).flat_map(|ts| {
                let updated = ts == point;
                std::iter::once(row(ts, 1, if updated { 2 } else { 0 }))
                    .chain(updated.then(|| row(ts, 2, 0)))
            });
            assert!(all.into_iter().eq(expected));
            let range = TimeRange::inclusive(point, point).unwrap();
            for (seq, ordinal) in [(1, 2), (2, 0)] {
                let cut = ReadWatermark::new(Epoch(1), TabletSeq(seq));
                assert_eq!(
                    reader.query_series(sid, cut, range).unwrap(),
                    [row(point, seq, ordinal)]
                );
            }
        }
    }

    #[test]
    fn compaction_appends_inputs_and_preserves_versions_across_both_rewrites() {
        use crate::l0_part::write_l0_part_file;
        use hourwing_faultfs::CrashFs;
        use hourwing_tablet_contract::SampleValue;

        let fs = CrashFs::new();
        let dir = Path::new("/");
        let tablet = TabletId(1);
        let scope = ScopeId(2);
        let cut = Some(ReadWatermark::new(Epoch(2), TabletSeq(9)));
        let row = |sid, epoch, seq, ordinal, start| TimedSample {
            series_id: SeriesId::encode(SlotId(1), sid).unwrap(),
            timestamp_ms: 100,
            start_timestamp_ms: start,
            value: SampleValue::Float(start as f64),
            origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), ordinal),
        };
        let mut inputs = Vec::new();
        let mut catalog = BTreeMap::new();
        for (id, rows) in [
            (1, vec![row(1, 1, 1, 0, 10), row(1, 1, 2, 0, 20)]),
            (2, vec![row(1, 1, 1, 1, 11), row(1, 2, 2, 0, 30)]),
        ] {
            let path = dir.join(l0_part_filename(id));
            let meta =
                write_l0_part_file(&fs, &path, id, tablet, BTreeMap::from([(scope, rows)]), -3)
                    .unwrap();
            catalog.insert(id, meta);
            inputs.push(path);
        }
        // The last exact tie wins across disk and memory, including its
        // start time. A lower ordinal arriving later cannot replace it.
        let (folded, folded_ex) = fold_l0_checkpoint(
            &fs,
            dir,
            tablet,
            &catalog,
            scope,
            vec![
                row(1, 1, 1, 1, 12),
                row(1, 1, 1, 1, 13),
                row(1, 1, 1, 0, 14),
            ],
            Vec::new(),
        )
        .unwrap();
        assert!(folded_ex.is_empty());
        assert_eq!(
            folded,
            [
                row(1, 1, 1, 1, 13),
                row(1, 1, 2, 0, 20),
                row(1, 2, 2, 0, 30),
            ]
        );
        let read = |path: &Path| {
            L1PartReader::open(fs.open(path, Open::READ).unwrap())
                .unwrap()
                .read_all_samples()
                .unwrap()
        };
        let mut next = 3;
        let mut parts = split_l0_parts_to_l1(&fs, dir, tablet, &inputs, &mut next, cut, 1).unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(
            read(&parts[0].0),
            [
                row(1, 1, 1, 1, 11),
                row(1, 1, 2, 0, 20),
                row(1, 2, 2, 0, 30)
            ]
        );
        let path = dir.join(l1_part_filename(next));
        let params = L1PartBuildParams {
            part_id: next,
            level: 1,
            tablet_id: tablet,
            scope_id: scope,
            hash_shard: (0, 0),
            zstd_level: 1,
        };
        next += 1;
        let rows = vec![row(1, 1, 2, 3, 23), row(2, 1, 2, 0, 40)];
        let meta = crate::l1_part::write_l1_part_file(&fs, &path, params, rows).unwrap();
        parts.push((path, meta));
        let expected = [
            row(1, 1, 1, 1, 11),
            row(1, 1, 2, 3, 23),
            row(1, 2, 2, 0, 30),
            row(2, 1, 2, 0, 40),
        ];
        let mut policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
        let merged = execute_l1_compaction(&fs, dir, &parts, 2, policy, &mut next, cut, 1).unwrap();
        let CompactionExecution::Merged { output, .. } = merged else {
            panic!("expected merge");
        };
        assert_eq!(read(&output.0), expected);
        policy.s_max = 1;
        let split = execute_l1_compaction(&fs, dir, &parts, 2, policy, &mut next, cut, 1).unwrap();
        let CompactionExecution::HashSplit { outputs, .. } = split else {
            panic!("expected hash split");
        };
        let mut actual: Vec<_> = outputs.iter().flat_map(|(path, _)| read(path)).collect();
        actual.sort_unstable_by_key(|s| (s.series_id, s.origin));
        assert_eq!(actual, expected);
    }

    #[test]
    fn compaction_keeps_one_complete_winner_per_epoch_and_sequence() {
        let id = SeriesId::encode(SlotId(1), 1).unwrap();
        let row = |epoch, seq, ordinal, start| TimedSample {
            series_id: id,
            timestamp_ms: 100,
            start_timestamp_ms: start,
            value: hourwing_tablet_contract::SampleValue::Float(start as f64),
            origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), ordinal),
        };
        let input = vec![
            row(2, 2, 0, 30),
            row(1, 1, 2, 12),
            row(1, 2, 0, 20),
            row(1, 1, 0, 10),
            row(1, 1, 2, 12),
            row(1, 1, 1, 11),
        ];
        let expected = vec![row(1, 1, 2, 12), row(1, 2, 0, 20), row(2, 2, 0, 30)];
        let compacted = compact_versions(input);
        assert_eq!(compacted, expected);
        assert_eq!(compact_versions(compacted), expected);
    }

    #[test]
    fn merging_two_ordered_parts_keeps_every_field_of_the_last_exact_tie() {
        let left: Vec<_> = (1..=256).map(|id| window_row(id, 100, 7, 2)).collect();
        let mut right = left.clone();
        for row in &mut right {
            row.start_timestamp_ms = 42;
            row.value = hourwing_tablet_contract::SampleValue::Float(29.0);
        }
        let input = left.into_iter().chain(right.iter().cloned()).collect();
        assert_eq!(compact_versions(input), right);
    }

    #[test]
    fn compaction_preserves_the_last_exact_tie_while_versions_remain_clampable() {
        use hourwing_tablet_contract::SampleValue;
        let mut rows = Vec::new();
        for index in 0..4099 {
            let mut row = window_row(
                1 + (index % 7),
                ((index * 13) % 43) as i64,
                1 + index % 5,
                0,
            );
            row.value = SampleValue::Float(index as f64);
            rows.push(row);
        }
        let mut reference = rows.clone();
        reference.sort_by_key(|row| (row.series_id, row.timestamp_ms, row.origin));
        let mut sorted = rows;
        sort_sample_rows(&mut sorted, |row| {
            (row.series_id, row.timestamp_ms, row.origin)
        });
        assert_eq!(sorted, reference);
        let mut older = window_row(1, 10, 1, 0);
        let mut newer = window_row(1, 10, 2, 0);
        let mut later_ordinal = window_row(1, 10, 2, 1);
        let mut input = vec![later_ordinal.clone(), newer.clone(), older.clone()];
        older.value = SampleValue::Float(17.0);
        newer.value = SampleValue::Float(18.0);
        later_ordinal.value = SampleValue::Float(19.0);
        input.extend([older.clone(), later_ordinal.clone(), newer.clone()]);
        let wm = ReadWatermark::new(Epoch(1), TabletSeq(1));
        assert_eq!(
            dedup_samples_lww(input.clone(), Some(wm)),
            [older.clone(), newer, later_ordinal.clone()]
        );
        assert_eq!(compact_versions(input), [older, later_ordinal]);
    }

    #[test]
    fn dedup_samples_lww_inplace_preserves_lww_and_uncommitted_tail() {
        use hourwing_tablet_contract::SampleValue;
        let s1 = SeriesId::encode(SlotId(1), 1).expect("s1");
        let s2 = SeriesId::encode(SlotId(1), 2).expect("s2");
        let row = |sid: SeriesId, ts: i64, seq: u64, v: f64| TimedSample {
            series_id: sid,
            timestamp_ms: ts,
            start_timestamp_ms: 0,
            value: SampleValue::Float(v),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        };
        let input = vec![
            row(s2, 200, 3, 20.0),
            row(s1, 100, 5, 50.0),
            row(s1, 100, 2, 20.0),
            row(s1, 100, 1, 10.0),
            row(s1, 100, 4, 40.0),
            row(s1, 100, 5, 50.0),
            row(s1, 150, 2, 15.0),
        ];

        let no_wm = dedup_samples_lww(input.clone(), None);
        assert_eq!(no_wm.len(), 3);
        assert_eq!(no_wm[0], row(s1, 100, 5, 50.0));
        assert_eq!(no_wm[1], row(s1, 150, 2, 15.0));
        assert_eq!(no_wm[2], row(s2, 200, 3, 20.0));

        let wm = ReadWatermark::new(Epoch(1), TabletSeq(2));
        let with_wm = dedup_samples_lww(input, Some(wm));
        assert_eq!(
            with_wm,
            vec![
                row(s1, 100, 2, 20.0),
                row(s1, 100, 4, 40.0),
                row(s1, 100, 5, 50.0),
                row(s1, 150, 2, 15.0),
                row(s2, 200, 3, 20.0),
            ]
        );
    }

    #[test]
    fn online_churn_cohesion_keeps_active_wave_isolated_from_disjoint_retired_waves() {
        let classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
        let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Large);
        let cfg = CompactionPlannerConfig {
            min_merge_width: 2,
            max_merge_width: 4,
            max_parts_per_scope: 3,
            max_l0_batch: 4,
        };
        let make_wave = |part_id: u64, base_local: u64, min_ts: i64| {
            let tr = TimeRange::inclusive(min_ts, min_ts + 60_000).unwrap();
            let mut bm = SeriesIdBitmap::new();
            let mut bounds = Vec::with_capacity(300);
            for i in 0..300 {
                let sid = SeriesId::encode(SlotId(1), base_local + i).unwrap();
                bm.insert(sid);
                bounds.push(SeriesTimeBounds {
                    series_id: sid,
                    time_range: tr,
                });
            }
            SingleScopePartMeta {
                part_id,
                tablet_id: TabletId(1),
                scope_id: ScopeId(1),
                magic: *PART_MAGIC,
                level: 1,
                hash_shard: (0, 0),
                time_window: tr,
                min_origin: OriginSeq::new(Epoch(1), TabletSeq(part_id), 0),
                max_origin: OriginSeq::new(Epoch(1), TabletSeq(part_id), 0),
                series_bitmap: bm,
                series_time_bounds: bounds.into(),
                sample_count: 300,
                exemplar_count: 0,
            }
        };

        // Two disjoint same-day waves (30 min apart) below pressure must NOT merge even though
        // U = 600 <= 2.0 * W (300) and span < 2h.
        let r0 = make_wave(1, 1, 1_000_000);
        let a0 = make_wave(2, 10_001, 2_800_000);
        let task = plan_l1_merge_with_windows(
            &[&r0, &a0],
            &classifier,
            Some(policy),
            cfg,
            None,
            None,
            MergeTurn::Normal,
            true,
            |_| Some(300),
        )
        .unwrap();
        assert_eq!(task, None);

        // Two active parts sharing the same series cohort DO merge immediately ahead of
        // any older disjoint pressure merge.
        let r1 = make_wave(3, 1_001, 1_600_000);
        let r2 = make_wave(4, 2_001, 2_200_000);
        let a1 = make_wave(5, 10_001, 3_400_000);
        let task = plan_l1_merge_with_windows(
            &[&r0, &r1, &r2, &a0, &a1],
            &classifier,
            Some(policy),
            cfg,
            None,
            None,
            MergeTurn::Normal,
            true,
            |_| Some(300),
        )
        .unwrap();
        assert_eq!(
            task,
            Some(CompactionTask::PartCountPressureMerge {
                scope_id: ScopeId(1),
                candidate_part_ids: vec![2, 5],
            })
        );

        // Once active is already consolidated (len = 4 > max_parts_per_scope = 3),
        // pressure coalesces the oldest retired pair (r0 + r1), never touching a0.
        let task = plan_l1_merge_with_windows(
            &[&r0, &r1, &r2, &a0],
            &classifier,
            Some(policy),
            cfg,
            None,
            None,
            MergeTurn::Normal,
            true,
            |_| Some(300),
        )
        .unwrap();
        assert_eq!(
            task,
            Some(CompactionTask::PartCountPressureMerge {
                scope_id: ScopeId(1),
                candidate_part_ids: vec![1, 3],
            })
        );

        // Even a small initial active flush (< 256 series, e.g. from an early WAL rotation)
        // must NOT merge into a large disjoint retired wave, yet must merge with the next
        // overlapping active flush.
        let make_small_active = |part_id: u64, min_ts: i64| {
            let tr = TimeRange::inclusive(min_ts, min_ts + 15_000).unwrap();
            let mut bm = SeriesIdBitmap::new();
            let mut bounds = Vec::with_capacity(64);
            for i in 0..64 {
                let sid = SeriesId::encode(SlotId(1), 10_001 + i).unwrap();
                bm.insert(sid);
                bounds.push(SeriesTimeBounds {
                    series_id: sid,
                    time_range: tr,
                });
            }
            SingleScopePartMeta {
                part_id,
                tablet_id: TabletId(1),
                scope_id: ScopeId(1),
                magic: *PART_MAGIC,
                level: 1,
                hash_shard: (0, 0),
                time_window: tr,
                min_origin: OriginSeq::new(Epoch(1), TabletSeq(part_id), 0),
                max_origin: OriginSeq::new(Epoch(1), TabletSeq(part_id), 0),
                series_bitmap: bm,
                series_time_bounds: bounds.into(),
                sample_count: 160,
                exemplar_count: 0,
            }
        };
        let a_small = make_small_active(6, 2_750_000);
        let task = plan_l1_merge_with_windows(
            &[&r2, &a_small],
            &classifier,
            Some(policy),
            cfg,
            None,
            None,
            MergeTurn::Normal,
            true,
            |_| Some(300),
        )
        .unwrap();
        assert_eq!(task, None);
        let task = plan_l1_merge_with_windows(
            &[&r2, &a_small, &a0],
            &classifier,
            Some(policy),
            cfg,
            None,
            None,
            MergeTurn::Normal,
            true,
            |_| Some(300),
        )
        .unwrap();
        assert_eq!(
            task,
            Some(CompactionTask::RegularUnionMerge {
                scope_id: ScopeId(1),
                candidate_part_ids: vec![6, 2],
            })
        );
    }

    #[test]
    fn resolve_merge_budget_derives_stateless_base_window_without_breaking_restart_guard() {
        let classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
        let small = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
        let scope = ScopeId(7);

        // 10 base-window parts across buckets 0..10 (plus a larger same-bucket duplicate in bucket 9).
        // Only the latest 8 buckets (2..=9) count: counts 120, 130, 140, 150, 160, 170, 180, 200 -> mean 157.
        let mut parts = Vec::new();
        for b in 0..10i64 {
            let t0 = b * BASE_WINDOW_MS + 1_000;
            parts.push(synth_l1(
                (b + 1) as u64,
                scope,
                100 + (b as u64) * 10,
                t0,
                t0 + 60_000,
            ));
        }
        // Duplicate in bucket 9 with higher series count takes max (200 instead of 190).
        let b9_t0 = 9 * BASE_WINDOW_MS + 2_000;
        parts.push(synth_l1(11, scope, 200, b9_t0, b9_t0 + 60_000));
        // Wide already-compacted part (span >= BASE_WINDOW_MS) is ignored by base-window derivation.
        parts.push(synth_l1(12, scope, 500, 0, 2 * BASE_WINDOW_MS));
        let refs: Vec<&SingleScopePartMeta> = parts.iter().collect();

        // Untracked (`tablet_w = None`) with base-window parts derives W = ceil(1250 / 8) = 157
        // and preserves the scope's full `a_max_bps` (30_000).
        let (w, policy) = resolve_merge_budget(&classifier, scope, small, &refs, None, true);
        assert_eq!(w, 157);
        assert_eq!(policy.a_max_bps, small.a_max_bps);

        // Tracked (`tablet_w = Some`) always takes precedence unchanged.
        let (w_tracked, policy_tracked) =
            resolve_merge_budget(&classifier, scope, small, &refs, Some(99), true);
        assert_eq!(w_tracked, 99);
        assert_eq!(policy_tracked.a_max_bps, small.a_max_bps);

        // When only already-compacted multi-window parts remain (post-restart), keep 1.0x cap.
        let wide_a = synth_l1(20, scope, 60, 0, 2 * BASE_WINDOW_MS);
        let wide_b = synth_l1(21, scope, 60, 3 * BASE_WINDOW_MS, 5 * BASE_WINDOW_MS);
        let (w_wide, policy_wide) =
            resolve_merge_budget(&classifier, scope, small, &[&wide_a, &wide_b], None, true);
        assert_eq!(w_wide, 60);
        assert_eq!(policy_wide.a_max_bps, 10_000);
    }

    #[test]
    fn untracked_scope_fallback_window_preserves_churn_cohesion_guard() {
        let classifier = ScopeTierClassifier::new(ScopeTierConfig::default()).unwrap();
        let large = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Large);
        let cfg = CompactionPlannerConfig {
            min_merge_width: 2,
            max_merge_width: 4,
            max_parts_per_scope: 3,
            max_l0_batch: 4,
        };
        let make_part = |part_id: u64, base_local: u64, count: u64, min_ts: i64| {
            let tr = TimeRange::inclusive(min_ts, min_ts + 60_000).unwrap();
            let mut bm = SeriesIdBitmap::new();
            let mut bounds = Vec::with_capacity(count as usize);
            for i in 0..count {
                let sid = SeriesId::encode(SlotId(1), base_local + i).unwrap();
                bm.insert(sid);
                bounds.push(SeriesTimeBounds {
                    series_id: sid,
                    time_range: tr,
                });
            }
            SingleScopePartMeta {
                part_id,
                tablet_id: TabletId(1),
                scope_id: ScopeId(1),
                magic: *PART_MAGIC,
                level: 1,
                hash_shard: (0, 0),
                time_window: tr,
                min_origin: OriginSeq::new(Epoch(1), TabletSeq(part_id), 0),
                max_origin: OriginSeq::new(Epoch(1), TabletSeq(part_id), 0),
                series_bitmap: bm,
                series_time_bounds: bounds.into(),
                sample_count: count,
                exemplar_count: 0,
            }
        };

        // Disjoint waves still refuse to fuse below pressure even when `tablet_w` is None.
        let r0 = make_part(1, 1, 300, 1_000_000);
        let a0 = make_part(2, 10_001, 300, 2_800_000);
        let task = plan_l1_merge_with_windows(
            &[&r0, &a0],
            &classifier,
            Some(large),
            cfg,
            None,
            None,
            MergeTurn::Normal,
            true,
            |_| None,
        )
        .unwrap();
        assert_eq!(task, None);

        // Two cohesive parts with 1% churn merge via fallback base window when `tablet_w` is None.
        let m0 = make_part(3, 1, 100, 1_000_000);
        let m1 = make_part(4, 2, 100, 1_000_000 + BASE_WINDOW_MS);
        let task = plan_l1_merge_with_windows(
            &[&m0, &m1],
            &classifier,
            Some(large),
            cfg,
            None,
            None,
            MergeTurn::Normal,
            true,
            |_| None,
        )
        .unwrap();
        assert_eq!(
            task,
            Some(CompactionTask::RegularUnionMerge {
                scope_id: ScopeId(1),
                candidate_part_ids: vec![3, 4],
            })
        );
    }
}
