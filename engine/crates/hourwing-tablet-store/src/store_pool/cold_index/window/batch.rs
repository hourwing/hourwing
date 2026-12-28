// SPDX-License-Identifier: Apache-2.0
//! Explicit multi-series estimates and reads of archived L1+ at one committed cut.
//! Retained originals prove the bindings. Only objects supply the rows.

use super::{
    Clock, ColdIndexError, ColdQueryBudget, ColdWindowAccess, ColdWindowError, ColdWindowIndex,
    ColdWindowSource, ContractError, L1Window, L1WindowReader, PartObjects, PersistentTabletPool,
    RealFs, SeriesId, SharedPoolLock, SingleScopePartMeta, TimeRange, TimedExemplar, TimedSample,
    WindowLimits, WindowRead,
};
use crate::store_pool::cold_index::estimate::ColdL1PartEstimate;
use crate::{l1_part_filename, L1_FOOTER_LEN};
use std::collections::BTreeMap;

/// Bound the number of directory lookups even for an entirely empty window.
pub const MAX_BATCH_SERIES: usize = 16;

#[derive(Clone, Copy, Debug)]
pub struct ColdBatchLimits {
    /// Request count, capped at [`MAX_BATCH_SERIES`]. Independent of the
    /// ordinary reader's quota on series with visible samples.
    pub max_series: usize,
    /// Shared across selections, including repeated references to a part.
    pub query: ColdQueryBudget,
    /// Applied once to the union, including rows of unrequested series.
    pub window: WindowLimits,
}

#[derive(Debug, PartialEq)]
pub struct ColdBatchSeries {
    pub series_id: SeriesId,
    pub samples: Vec<TimedSample>,
    pub exemplars: Vec<TimedExemplar>,
}

#[derive(Debug, PartialEq)]
pub struct ColdBatchWindow {
    /// One entry per requested ID, in request order, including empty results.
    pub series: Vec<ColdBatchSeries>,
    /// Total references charged to max_candidates before merging by part ID.
    pub candidates: usize,
    /// Planner counters sum all selections. Bindings and reader counters
    /// describe the single read of the merged catalog.
    pub access: ColdWindowAccess,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ColdBatchEstimate {
    /// One retained original per physical candidate, in ascending part ID order.
    pub parts: Vec<ColdL1PartEstimate>,
    /// Encoded bytes for one copy of each part, including exemplar-only parts.
    pub unique_bytes: usize,
    /// Series-part references before merging, including exemplar additions.
    pub candidates: usize,
    /// Actual work of one selection. Unverified parts and exemplar additions
    /// count references before merging. Binding and read counters stay zero.
    pub access: ColdWindowAccess,
}

impl ColdWindowIndex {
    /// Preview the sealed L1+ candidates of [`Self::query_batch`] using the
    /// same independent grants, live pool, request order and probe allowance.
    /// Each unique part costs one local metadata lookup. No body is opened,
    /// receipt recovered or object fetched. Any failure rejects the batch.
    ///
    /// The union bounds one uncached phase. Recovery and query can each
    /// transfer that union. A candidate need not contain a matching row.
    /// The reader must still revalidate the snapshot, bindings and contents,
    /// and enforce decoded payload and visible-series limits.
    pub fn estimate_batch<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        limits: ColdBatchLimits,
    ) -> Result<ColdBatchEstimate, ColdWindowError> {
        self.with_exemplars()
            .estimate_batch(pool, grants, series, request, limits)
    }
}

impl WindowRead<'_> {
    pub(in crate::store_pool::cold_index) fn estimate_batch<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        limits: ColdBatchLimits,
    ) -> Result<ColdBatchEstimate, ColdWindowError> {
        common_grant(grants, series, request, limits.max_series)?;
        let (mut catalog, access) = self.select_batch(pool, series, request, limits)?;
        let candidates = merge_batch(&mut catalog)?;
        let window = limits.window;
        if catalog.len() > window.max_parts {
            return Err(ContractError::InvalidArgument("L1 window part limit").into());
        }
        let mut parts = Vec::new();
        parts
            .try_reserve_exact(catalog.len())
            .map_err(|_| ColdIndexError::QueryBudget)?;
        let mut rows = window.max_selected_rows;
        let mut remaining = window.max_backfill_bytes;
        for part in catalog {
            rows = rows
                .checked_sub(part.sample_count)
                .and_then(|n| n.checked_sub(part.exemplar_count))
                .ok_or(ContractError::InvalidArgument("L1 window row limit"))?;
            let part_id = part.part_id;
            let path = pool.root().join(l1_part_filename(part_id));
            // Match recovery's regular-file check without opening or pinning it.
            let meta = std::fs::symlink_metadata(path).map_err(|err| {
                ContractError::StorageIo(format!("stat cold window part {part_id}: {err}"))
            })?;
            if !meta.is_file() || meta.len() < L1_FOOTER_LEN as u64 {
                return Err(ContractError::CorruptFormat("invalid cold window source").into());
            }
            let bytes = usize::try_from(meta.len()).map_err(|_| ColdIndexError::QueryBudget)?;
            if bytes > window.max_part_bytes {
                return Err(ContractError::InvalidArgument("L1 window part byte limit").into());
            }
            remaining = remaining
                .checked_sub(bytes)
                .ok_or(ContractError::InvalidArgument("L1 window backfill limit"))?;
            parts.push(ColdL1PartEstimate { part_id, bytes });
        }
        Ok(ColdBatchEstimate {
            parts,
            unique_bytes: window.max_backfill_bytes - remaining,
            candidates,
            access,
        })
    }
}

impl ColdWindowIndex {
    /// Read sealed L1+ only. The trusted caller supplies independent grants
    /// for this index from its access policy, never from the requested IDs.
    /// Every ID must cover the requested range on the exact route and cut.
    /// Empty lists and repeated IDs are errors.
    ///
    /// Use a separate empty projection, a receipt per candidate and a tier
    /// with cache statistics enabled and zero cache capacity. A local hit or
    /// a cached copy could otherwise hide a missing or damaged object.
    pub fn query_batch<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        limits: ColdBatchLimits,
    ) -> Result<ColdBatchWindow, ColdWindowError> {
        self.with_exemplars()
            .query_batch::<C, S>(pool, grants, series, request, source, limits)
    }
}

impl WindowRead<'_> {
    pub(in crate::store_pool) fn query_batch<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        limits: ColdBatchLimits,
    ) -> Result<ColdBatchWindow, ColdWindowError> {
        let grant = common_grant(grants, series, request, limits.max_series)?;
        let (root, mut catalog, mut access) = {
            let guard = pool.lock_exclusive();
            let (parts, access) = self.select_batch::<C>(&guard, series, request, limits)?;
            (guard.root().to_owned(), parts, access)
        };

        let candidates = merge_batch(&mut catalog)?;
        require_archive_projection(source.local_root, source.tier)?;
        let mut reader = L1WindowReader::new(
            source.local_root,
            source.tier,
            &catalog,
            grant,
            limits.window,
        )?;
        for part in &catalog {
            let Some(receipt) = source.receipts.get(&part.part_id) else {
                return Err(ContractError::InvalidArgument("unbound cold batch part").into());
            };
            reader.allow_archive(&root, part.part_id, receipt)?;
            access.archive_bindings += 1;
        }
        let mut result = reader
            .query_window(request)
            .map_err(ColdWindowError::Read)?;
        // The ordinary reader prefers a local file even if it appears after
        // planning. Do not mistake that race for a verified archive read.
        if result.local_parts != 0 || result.archived_parts != catalog.len() {
            return Err(ContractError::StorageIo("incomplete cold batch".into()).into());
        }
        access.touched_parts = result.samples.touched_parts;
        access.decoded_pages = result.samples.decoded_pages;
        access.archived_parts = result.archived_parts;
        access.backfill_bytes = result.backfill_bytes;
        let series = series
            .iter()
            .map(|&series_id| ColdBatchSeries {
                series_id,
                samples: result
                    .samples
                    .series_samples
                    .remove(&series_id)
                    .unwrap_or_default(),
                // Mixed parts still pay the full reader budget and pass all
                // integrity checks. Never forward a partial exemplar column.
                exemplars: if self.include_exemplars {
                    result.exemplars.remove(&series_id).unwrap_or_default()
                } else {
                    Vec::new()
                },
            })
            .collect();
        Ok(ColdBatchWindow {
            series,
            candidates,
            access,
        })
    }

    pub(in crate::store_pool::cold_index) fn select_batch<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        series: &[SeriesId],
        request: L1Window,
        limits: ColdBatchLimits,
    ) -> Result<(Vec<SingleScopePartMeta>, ColdWindowAccess), ColdWindowError> {
        let mut left = limits.query;
        let mut catalog = Vec::new();
        let mut access = ColdWindowAccess::default();
        for &id in series {
            // select checks the live generation, directory, fence and coverage
            // for every ID, even with zero probes or no surviving candidates.
            let (parts, cost) = self.select(pool, id, request, left, limits.window.max_parts)?;
            left.max_examined_parts = left
                .max_examined_parts
                .checked_sub(cost.examined_parts)
                .ok_or(ColdIndexError::QueryBudget)?;
            left.max_index_blocks = left
                .max_index_blocks
                .checked_sub(cost.index_blocks)
                .ok_or(ColdIndexError::QueryBudget)?;
            left.max_candidates = left
                .max_candidates
                .checked_sub(parts.len())
                .ok_or(ColdIndexError::QueryBudget)?;
            // Both counts are bounded by the charged header visits.
            access.unverified_parts += cost.unverified_parts;
            access.exemplar_additions += cost.exemplar_additions;
            catalog
                .try_reserve_exact(parts.len())
                .map_err(|_| ColdIndexError::QueryBudget)?;
            catalog.extend(parts);
        }
        access.examined_parts = limits.query.max_examined_parts - left.max_examined_parts;
        access.index_blocks = limits.query.max_index_blocks - left.max_index_blocks;
        Ok((catalog, access))
    }
}

// Keep the ordinary merge order, including exact origin ties. Never
// resolve disagreeing identities by picking one of the two entries.
pub(in crate::store_pool::cold_index) fn merge_batch(
    catalog: &mut Vec<SingleScopePartMeta>,
) -> Result<usize, ContractError> {
    let candidates = catalog.len();
    catalog.sort_unstable_by_key(|part| part.part_id);
    if catalog
        .windows(2)
        .any(|pair| pair[0].part_id == pair[1].part_id && pair[0] != pair[1])
    {
        return Err(ContractError::CorruptFormat("conflicting cold batch parts"));
    }
    catalog.dedup_by_key(|part| part.part_id);
    Ok(candidates)
}

pub(in crate::store_pool::cold_index) fn common_grant(
    grants: &BTreeMap<SeriesId, L1Window>,
    series: &[SeriesId],
    request: L1Window,
    max_series: usize,
) -> Result<L1Window, ContractError> {
    if series.len() > max_series.min(MAX_BATCH_SERIES) {
        return Err(ContractError::InvalidArgument("cold batch series limit"));
    }
    TimeRange::inclusive(request.range.min_ts, request.range.max_ts)?;
    let denied = || ContractError::InvalidArgument("cold batch outside series grant");
    let mut common: Option<L1Window> = None;
    for (i, id) in series.iter().enumerate() {
        if series[..i].contains(id) {
            return Err(ContractError::InvalidArgument("duplicate cold batch ID"));
        }
        let mut grant = *grants.get(id).ok_or_else(denied)?;
        if grant.tablet_id != request.tablet_id
            || grant.scope_id != request.scope_id
            || grant.watermark != request.watermark
            || !grant.range.contains_range(request.range)
        {
            return Err(denied());
        }
        if let Some(previous) = common {
            grant.range = grant.range.intersect(previous.range).ok_or_else(denied)?;
        }
        common = Some(grant);
    }
    common.ok_or(ContractError::InvalidArgument("empty cold batch"))
}

pub(in crate::store_pool::cold_index) fn require_archive_projection<S: PartObjects>(
    local_root: &std::path::Path,
    tier: &super::ColdTier<S>,
) -> Result<(), ContractError> {
    if tier.cache_stats().is_none_or(|s| s.budget_bytes != 0) {
        return Err(ContractError::InvalidArgument(
            "cold batch requires verified zero cache capacity",
        ));
    }
    let mut entries = std::fs::read_dir(local_root)
        .map_err(|err| ContractError::StorageIo(format!("cold batch projection: {err}")))?;
    if entries.next().is_some() {
        return Err(ContractError::InvalidArgument(
            "cold batch requires an empty projection",
        ));
    }
    Ok(())
}
