// SPDX-License-Identifier: Apache-2.0
//! Opt-in single-series reads over sealed L1+ only. The sample planner does
//! not cover exemplars. Pair its generation with an interval index of all
//! exemplar-bearing parts, including mixed parts with unrelated sample IDs.
//! No staging, L0, background work, or changes to the normal read path.
pub mod batch;
pub mod entity;

use super::{ColdIndexBudget, ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget};
use crate::l1_part::{
    cold::{ArchivedPart, ColdTier, PartObjects},
    tiered_read::{L1Window, L1WindowReader, WindowLimits},
};
use crate::{PersistentTabletPool, SharedPoolLock, WindowQueryError};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    Clock, ContractError, SeriesId, SingleScopePartMeta, TimeRange, TimedExemplar, TimedSample,
};
use std::collections::BTreeMap;
use std::mem::size_of;
use std::path::Path;

/// A projection outside the pool's trusted root requires a verified receipt
/// for every selected part, even for a local hit. Equal metadata alone cannot
/// distinguish two projections containing different values.
pub struct ColdWindowSource<'a, S> {
    pub local_root: &'a Path,
    pub tier: &'a ColdTier<S>,
    pub receipts: &'a BTreeMap<u64, ArchivedPart>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ColdWindowError {
    Index(ColdIndexError),
    Read(WindowQueryError),
}

impl From<ColdIndexError> for ColdWindowError {
    fn from(error: ColdIndexError) -> Self {
        Self::Index(error)
    }
}

impl From<ContractError> for ColdWindowError {
    fn from(error: ContractError) -> Self {
        Self::Read(error.into())
    }
}

/// Only this series is covered, even when the selected files contain others.
#[derive(Debug, PartialEq)]
pub struct ColdSeriesWindow {
    pub series_id: SeriesId,
    pub samples: Vec<TimedSample>,
    pub exemplars: Vec<TimedExemplar>,
    pub access: ColdWindowAccess,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdWindowAccess {
    /// Sample planner visits plus exemplar header visits. A mixed part can
    /// cost two visits but only one candidate and one read.
    pub examined_parts: usize,
    pub index_blocks: usize,
    pub unverified_parts: usize,
    /// Extra parts required because the sample plan cannot exclude exemplars.
    pub exemplar_additions: usize,
    /// Trusted original files verified by allow_archive before reading.
    /// The reader's local and archived counts below exclude this step.
    pub archive_bindings: usize,
    pub touched_parts: usize,
    pub decoded_pages: usize,
    pub local_parts: usize,
    /// Includes hits in the shared object cache, as does backfill_bytes.
    pub archived_parts: usize,
    pub backfill_bytes: usize,
}

#[derive(Debug)]
struct ExemplarPart {
    meta: SingleScopePartMeta,
    // Sorted by start. A long part can end after many later, shorter parts.
    max_end_through_here: i64,
}

/// One exact tablet, tenant, committed cut and catalog generation. Drop and
/// rebuild on `StaleIndex`. The supplement shares immutable per-part indexes.
#[derive(Debug)]
pub struct ColdWindowIndex {
    samples: ColdL1Index,
    exemplars: Vec<ExemplarPart>,
    bytes: usize,
}

// Select the columns for one read without copying or changing the index.
// A sample-only plan cannot supply a complete exemplar result.
pub(in crate::store_pool) struct WindowRead<'a> {
    index: &'a ColdWindowIndex,
    include_exemplars: bool,
}

impl<C: Clock> PersistentTabletPool<RealFs, C> {
    /// The sample builder checks the entire tablet's part count before we
    /// request a shallow catalog copy. The same immutable pool borrow covers
    /// both steps. No full catalog is copied on a query.
    pub fn build_cold_window_index(
        &self,
        scope: ColdL1Scope,
        budget: ColdIndexBudget,
    ) -> Result<ColdWindowIndex, ColdIndexError> {
        let samples = self.build_cold_l1_index(scope, budget)?;
        let mut left = budget
            .max_index_bytes
            .checked_sub(samples.bytes())
            .and_then(|n| n.checked_sub(size_of::<ColdWindowIndex>() - size_of::<ColdL1Index>()))
            .ok_or(ColdIndexError::BuildBudget)?;
        let catalog = self.l1_parts(scope.tablet_id)?;
        let relevant = catalog
            .iter()
            .filter(|p| p.scope_id == scope.scope_id && p.exemplar_count != 0);
        let mut count = 0;
        for part in relevant.clone() {
            if part.tablet_id != scope.tablet_id {
                return Err(ContractError::CorruptFormat("wrong exemplar tablet").into());
            }
            part.validate()?;
            TimeRange::inclusive(part.time_window.min_ts, part.time_window.max_ts)?;
            let bounds = &part.series_time_bounds;
            // Charge shared storage too. A stale supplement can otherwise
            // keep a large mixed part's series index alive after replacement.
            left = left
                .checked_sub(part.series_bitmap.index_stamp(bounds).retained_bytes())
                .and_then(|n| n.checked_sub(bounds.header_bytes()))
                .and_then(|n| n.checked_sub(bounds.packed_bytes()))
                .ok_or(ColdIndexError::BuildBudget)?;
            count += 1;
        }
        let max_entries = left / size_of::<ExemplarPart>();
        if count > max_entries {
            return Err(ColdIndexError::BuildBudget);
        }
        let mut exemplars = Vec::new();
        exemplars
            .try_reserve_exact(count)
            .map_err(|_| ColdIndexError::BuildBudget)?;
        if exemplars.capacity() > max_entries {
            return Err(ColdIndexError::BuildBudget);
        }
        left -= exemplars.capacity() * size_of::<ExemplarPart>();
        exemplars.extend(relevant.map(|part| ExemplarPart {
            meta: part.clone(),
            max_end_through_here: part.time_window.max_ts,
        }));
        exemplars.sort_unstable_by_key(|p| p.meta.time_window.min_ts);
        let mut end = i64::MIN;
        for part in &mut exemplars {
            end = end.max(part.meta.time_window.max_ts);
            part.max_end_through_here = end;
        }
        Ok(ColdWindowIndex {
            samples,
            exemplars,
            bytes: budget.max_index_bytes - left,
        })
    }
}

impl ColdWindowIndex {
    pub(in crate::store_pool) fn with_exemplars(&self) -> WindowRead<'_> {
        WindowRead {
            index: self,
            include_exemplars: true,
        }
    }

    pub(in crate::store_pool) fn samples_only(&self) -> WindowRead<'_> {
        WindowRead {
            index: self,
            include_exemplars: false,
        }
    }

    /// Accounted bytes including shared exemplar index headers and packed
    /// payload. Excludes allocator overhead and the temporary catalog copy.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    fn exemplar_headers(&self, range: TimeRange) -> &[ExemplarPart] {
        let stop = self
            .exemplars
            .partition_point(|p| p.meta.time_window.min_ts <= range.max_ts);
        let prefix = &self.exemplars[..stop];
        let start = prefix.partition_point(|p| p.max_end_through_here < range.min_ts);
        &prefix[start..]
    }

    /// Snapshot exactly one authorized request under the pool lock. Use
    /// the same request as both grant and read, never exposing the reduced
    /// catalog or the reader as an all-series view. Reader limits apply to
    /// all rows in selected parts before discarding other series.
    pub fn query_series<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        budget: ColdQueryBudget,
        limits: WindowLimits,
    ) -> Result<ColdSeriesWindow, ColdWindowError> {
        self.query_series_inner(pool, series, request, source, (budget, limits), true)
    }

    /// Like [`Self::query_series`] for one-off scans with existing receipts.
    /// Archived hits reuse the cache. Misses verify the object without
    /// retaining it. Both count toward the backfill limit. The tier's read
    /// budget can still evict idle entries or reject a read.
    pub fn query_series_no_admit<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        budget: ColdQueryBudget,
        limits: WindowLimits,
    ) -> Result<ColdSeriesWindow, ColdWindowError> {
        self.query_series_inner(pool, series, request, source, (budget, limits), false)
    }

    fn query_series_inner<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        (budget, limits): (ColdQueryBudget, WindowLimits),
        admit_on_miss: bool,
    ) -> Result<ColdSeriesWindow, ColdWindowError> {
        let (root, catalog, mut access) = {
            let guard = pool.lock_exclusive();
            let (parts, access) = self.with_exemplars().select::<C>(
                &guard,
                series,
                request,
                budget,
                limits.max_parts,
            )?;
            (guard.root().to_owned(), parts, access)
        };

        // All file verification and object I/O run after releasing the lock.
        // Missing trusted originals during binding fail the entire read.
        let mut reader =
            L1WindowReader::new(source.local_root, source.tier, &catalog, request, limits)?;
        for part in &catalog {
            if let Some(receipt) = source.receipts.get(&part.part_id) {
                reader.allow_archive(&root, part.part_id, receipt)?;
                access.archive_bindings += 1;
            } else if source.local_root != root.as_path() {
                return Err(ContractError::InvalidArgument("unbound L1 projection part").into());
            }
        }
        let mut result = if admit_on_miss {
            reader.query_window(request)
        } else {
            reader.query_window_no_admit(request)
        }
        .map_err(ColdWindowError::Read)?;
        access.touched_parts = result.samples.touched_parts;
        access.decoded_pages = result.samples.decoded_pages;
        access.local_parts = result.local_parts;
        access.archived_parts = result.archived_parts;
        access.backfill_bytes = result.backfill_bytes;
        Ok(ColdSeriesWindow {
            series_id: series,
            samples: result
                .samples
                .series_samples
                .remove(&series)
                .unwrap_or_default(),
            exemplars: result.exemplars.remove(&series).unwrap_or_default(),
            access,
        })
    }
}

impl WindowRead<'_> {
    fn select<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        budget: ColdQueryBudget,
        max_parts: usize,
    ) -> Result<(Vec<SingleScopePartMeta>, ColdWindowAccess), ColdWindowError> {
        let scope = ColdL1Scope {
            tablet_id: request.tablet_id,
            scope_id: request.scope_id,
            watermark: request.watermark,
        };
        // Revalidate the live catalog, directory generation, series definition,
        // fence and coverage even for empty windows and zero probe budgets.
        let plan = pool.select_cold_l1_parts(
            scope,
            series,
            request.range,
            Some(&self.index.samples),
            budget,
        )?;
        // Keep the entire live sample plan, including header-only candidates
        // when the series probes did not fit. Only the supplement is optional.
        let extra = if self.include_exemplars {
            self.index.exemplar_headers(request.range)
        } else {
            &[]
        };
        let examined_parts = plan
            .examined_parts
            .checked_add(extra.len())
            .filter(|&n| n <= budget.max_examined_parts)
            .ok_or(ColdIndexError::QueryBudget)?;
        let mut access = ColdWindowAccess {
            examined_parts,
            index_blocks: plan.index_blocks,
            unverified_parts: plan.unverified_parts,
            ..Default::default()
        };
        let cap = plan
            .parts
            .len()
            .saturating_add(extra.len())
            .min(budget.max_candidates)
            .min(max_parts);
        let mut parts = Vec::new();
        parts
            .try_reserve_exact(cap)
            .map_err(|_| ColdIndexError::QueryBudget)?;
        let mut include = |part: &SingleScopePartMeta| -> Result<(), ColdWindowError> {
            if parts.len() == budget.max_candidates {
                return Err(ColdIndexError::QueryBudget.into());
            }
            if parts.len() == max_parts {
                return Err(ContractError::InvalidArgument("L1 window part limit").into());
            }
            parts.push(part.clone());
            Ok(())
        };
        for part in &plan.parts {
            if overlaps(part, request) {
                include(part)?;
            }
        }
        for entry in extra {
            let part = &entry.meta;
            if overlaps(part, request)
                && plan
                    .parts
                    .binary_search_by_key(&part.part_id, |p| p.part_id)
                    .is_err()
            {
                include(part)?;
                access.exemplar_additions += 1;
            }
        }
        Ok((parts, access))
    }
}

// Match L1WindowReader's grant before binding any receipt. The first
// sequence does not bound later epochs, which may restart at a lower value.
fn overlaps(part: &SingleScopePartMeta, request: L1Window) -> bool {
    let min = part.min_origin;
    part.time_window.intersect(request.range).is_some()
        && (min.is_visible_at(request.watermark)
            || (min.epoch < part.max_origin.epoch && min.epoch < request.watermark.epoch.0))
}
