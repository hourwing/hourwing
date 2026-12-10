// SPDX-License-Identifier: Apache-2.0
//! Adaptive union-cardinality compaction (`U`, amplification `a`), `L0 -> L1` per-scope splitting,
//! oversized `2^k` deterministic hash splitting, and `1.2x` / `0.5x` hysteresis `ScopeTierClassifier`
//! (Spec §5.1–§5.5, H4, M3).

use crate::l0_part::L0PartReader;
use crate::l1_part::{hash_shard_for_series, write_l1_part_file, L1PartBuildParams, L1PartReader};
use hourwing_faultfs::{Fs, Open};
use hourwing_tablet_contract::engine::TimedSample;
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::ids::{ReadWatermark, ScopeId, SeriesId, TabletId};
use hourwing_tablet_contract::parts::{
    evaluate_compaction, CompactionDecision, CompactionPolicy, L0PartMeta, ScopeTier,
    SingleScopePartMeta,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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
    samples.sort_unstable_by(|a, b| {
        a.series_id
            .cmp(&b.series_id)
            .then_with(|| a.timestamp_ms.cmp(&b.timestamp_ms))
            .then_with(|| a.origin.cmp(&b.origin))
    });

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
                let mut prev_uncommitted_origin = None;
                for k in i..j {
                    if Some(k) == best_visible {
                        continue;
                    }
                    let origin = samples[k].origin;
                    if !origin.is_visible_at(wm) && prev_uncommitted_origin != Some(origin) {
                        prev_uncommitted_origin = Some(origin);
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

/// Splits and merges 1..N `HWTBL0P1` L0 multi-scope files of the same `TabletId` into isolated
/// per-`ScopeId` `HWPART01` L1 files on `fs` (Spec §5.1 / H4).
///
/// Each output file is written and `sync_all()`d in `dir`, but neither `MANIFEST` nor old L0 files
/// are touched here so the caller can execute the atomic `MANIFEST` publication barrier cleanly.
pub fn split_l0_parts_to_l1<F: Fs>(
    fs: &F,
    dir: &Path,
    tablet_id: TabletId,
    l0_paths: &[PathBuf],
    next_part_id: &mut u64,
    committed_watermark: Option<ReadWatermark>,
    zstd_level: i32,
) -> Result<Vec<(PathBuf, SingleScopePartMeta)>> {
    if !tablet_id.is_valid() || l0_paths.is_empty() {
        return Err(ContractError::InvalidArgument(
            "split_l0_parts_to_l1 requires valid tablet_id and at least one L0 path",
        ));
    }

    let mut readers = Vec::with_capacity(l0_paths.len());
    let mut scopes = BTreeSet::new();

    for path in l0_paths {
        let file = fs.open(path, Open::READ).map_err(|e| {
            ContractError::StorageIo(format!("open L0 input {}: {e}", path.display()))
        })?;
        let reader = L0PartReader::open(file)?;
        if reader.tablet_id() != tablet_id {
            return Err(ContractError::CrossScopePartViolation(
                "cannot split L0 parts belonging to different tablets",
            ));
        }
        for sec in reader.section_summaries() {
            scopes.insert(sec.scope_id);
        }
        readers.push(reader);
    }

    let mut outputs = Vec::with_capacity(scopes.len());
    for scope_id in scopes {
        let mut combined = Vec::new();
        for reader in &readers {
            let rows = reader.read_all_scope_samples(scope_id)?;
            combined.extend(rows);
        }
        let merged = dedup_samples_lww(combined, committed_watermark);
        if merged.is_empty() {
            continue;
        }
        let part_id = *next_part_id;
        *next_part_id = next_part_id
            .checked_add(1)
            .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
        let out_path = dir.join(l1_part_filename(part_id));
        let meta = write_l1_part_file(
            fs,
            &out_path,
            L1PartBuildParams {
                part_id,
                level: 1,
                tablet_id,
                scope_id,
                hash_shard: (0, 0),
                zstd_level,
            },
            merged,
        )?;
        outputs.push((out_path, meta));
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

/// Evaluates [`evaluate_compaction`] on `candidates` and executes either `Merge`, `HoldSeparate`,
/// or `HashSplit` into `2^k` disjoint `HWPART01` files on `fs` (Spec §5.3, M3).
#[allow(clippy::too_many_arguments)]
pub fn execute_l1_compaction<F: Fs>(
    fs: &F,
    dir: &Path,
    candidates: &[(PathBuf, SingleScopePartMeta)],
    mean_window_active_series_w: u64,
    policy: CompactionPolicy,
    next_part_id: &mut u64,
    committed_watermark: Option<ReadWatermark>,
    zstd_level: i32,
) -> Result<CompactionExecution> {
    if candidates.is_empty() {
        return Err(ContractError::InvalidArgument(
            "execute_l1_compaction requires at least one candidate",
        ));
    }
    let metas: Vec<SingleScopePartMeta> = candidates.iter().map(|(_, m)| m.clone()).collect();
    let decision = evaluate_compaction(&metas, mean_window_active_series_w, policy)?;

    match decision {
        CompactionDecision::HoldSeparate {
            union_series,
            amplification_bps,
        } => Ok(CompactionExecution::HeldSeparate {
            union_series,
            amplification_bps,
        }),
        CompactionDecision::Merge { .. } => {
            let tablet_id = metas[0].tablet_id;
            let scope_id = metas[0].scope_id;
            let max_level = metas.iter().map(|m| m.level).max().unwrap_or(1);
            let next_level = max_level.saturating_add(1);
            let common_shard = metas[0].hash_shard;
            let preserve_shard = if metas.iter().all(|m| m.hash_shard == common_shard) {
                common_shard
            } else {
                (0, 0)
            };

            let mut all_samples = Vec::new();
            for (path, expected_meta) in candidates {
                let file = fs.open(path, Open::READ).map_err(|e| {
                    ContractError::StorageIo(format!("open L1 input {}: {e}", path.display()))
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
                all_samples.extend(reader.read_all_samples()?);
            }

            let merged = dedup_samples_lww(all_samples, committed_watermark);
            let part_id = *next_part_id;
            *next_part_id = next_part_id
                .checked_add(1)
                .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
            let out_path = dir.join(l1_part_filename(part_id));
            let out_meta = write_l1_part_file(
                fs,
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
            let tablet_id = metas[0].tablet_id;
            let scope_id = metas[0].scope_id;
            let out_level = metas.iter().map(|m| m.level).max().unwrap_or(1).max(1);

            let mut all_samples = Vec::new();
            for (path, expected_meta) in candidates {
                let file = fs.open(path, Open::READ).map_err(|e| {
                    ContractError::StorageIo(format!("open L1 split input {}: {e}", path.display()))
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
                all_samples.extend(reader.read_all_samples()?);
            }

            let merged = dedup_samples_lww(all_samples, committed_watermark);
            let shard_count = 1usize << fanout_pow2;
            let mut buckets: Vec<Vec<TimedSample>> = vec![Vec::new(); shard_count];
            for sample in merged {
                let idx = usize::from(hash_shard_for_series(sample.series_id, fanout_pow2));
                buckets[idx].push(sample);
            }

            let mut outputs = Vec::with_capacity(shard_count);
            for (idx, bucket) in buckets.into_iter().enumerate() {
                if bucket.is_empty() {
                    continue;
                }
                let part_id = *next_part_id;
                *next_part_id = next_part_id
                    .checked_add(1)
                    .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
                let out_path = dir.join(l1_part_filename(part_id));
                let out_meta = write_l1_part_file(
                    fs,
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
                )?;
                outputs.push((out_path, out_meta));
            }

            // Defense-in-depth invariant check: shards are strictly pairwise disjoint in SeriesId!
            let mut seen = roaring::RoaringTreemap::new();
            for (_, m) in &outputs {
                let overlap = &seen & &m.series_bitmap.0;
                if !overlap.is_empty() {
                    return Err(ContractError::CorruptFormat(
                        "hash-split shards produced overlapping SeriesIds",
                    ));
                }
                seen |= &m.series_bitmap.0;
            }
            if committed_watermark.is_none() && seen.len() != union_series {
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
    plan_compaction_from_refs(&l0, &l1, classifier, policy_override, planner_cfg, None)
}

pub(crate) fn plan_compaction_from_refs(
    l0_parts: &[&L0PartMeta],
    l1_parts: &[&SingleScopePartMeta],
    classifier: &ScopeTierClassifier,
    policy_override: Option<CompactionPolicy>,
    planner_cfg: CompactionPlannerConfig,
    max_part_span_ms: Option<i64>,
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

    plan_l1_merge_from_refs(
        l1_parts,
        classifier,
        policy_override,
        planner_cfg,
        max_part_span_ms,
    )
}

pub(crate) fn plan_l1_merge_from_refs(
    l1_parts: &[&SingleScopePartMeta],
    classifier: &ScopeTierClassifier,
    policy_override: Option<CompactionPolicy>,
    planner_cfg: CompactionPlannerConfig,
    max_part_span_ms: Option<i64>,
) -> Result<Option<CompactionTask>> {
    // Group L1+ parts by `(scope_id, hash_shard)` sorted by `(min_ts, max_ts, part_id)`.
    let mut by_scope: BTreeMap<ScopeId, Vec<&SingleScopePartMeta>> = BTreeMap::new();
    for p in l1_parts {
        by_scope.entry(p.scope_id).or_default().push(*p);
    }
    for parts in by_scope.values_mut() {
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
        if let Some(cap) = max_part_span_ms {
            policy.t_max_ms = policy.t_max_ms.min(cap.max(1));
        }
        let avg_part_series = {
            let total: u64 = parts.iter().map(|p| p.series_bitmap.len()).sum();
            (total / parts.len() as u64).max(1)
        };
        let w = classifier
            .mean_window_active_series_w(scope_id)
            .unwrap_or(avg_part_series);

        for start in 0..parts.len() {
            let shard = parts[start].hash_shard;
            let mut window: Vec<SingleScopePartMeta> = Vec::new();
            let mut best_ids: Option<Vec<u64>> = None;
            for cand in &parts[start..] {
                if cand.hash_shard != shard || window.len() >= max_w {
                    break;
                }
                window.push((*cand).clone());
                if window.len() >= min_w {
                    if let CompactionDecision::Merge { .. } =
                        evaluate_compaction(&window, w, policy)?
                    {
                        best_ids = Some(window.iter().map(|p| p.part_id).collect());
                    } else {
                        break;
                    }
                }
            }
            if best_ids.is_some() {
                return Ok(best_ids);
            }
        }
        Ok(None)
    };

    // Priority 3: Scope exceeding `max_parts_per_scope`.
    for (&scope_id, parts) in &by_scope {
        if parts.len() > planner_cfg.max_parts_per_scope {
            if let Some(ids) = find_mergeable_run(scope_id, parts)? {
                return Ok(Some(CompactionTask::PartCountPressureMerge {
                    scope_id,
                    candidate_part_ids: ids,
                }));
            }
        }
    }

    // Priority 4: Regular adaptive union merge.
    for (&scope_id, parts) in &by_scope {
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
        for b in &p.series_time_bounds {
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
            series_time_bounds: bounds,
            sample_count: count,
            min_origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            max_origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
        }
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
                series_bitmap: bm,
                series_time_bounds: vec![SeriesTimeBounds {
                    series_id: sid,
                    time_range: tr,
                }],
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
}
