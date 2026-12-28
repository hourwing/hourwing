// SPDX-License-Identifier: Apache-2.0
//! Opt-in planning in a fixed, local L1+ sample catalog.
//! Build once with [`PersistentTabletPool::build_cold_l1_index`], then call
//! [`PersistentTabletPool::select_cold_l1_parts`] for one series or
//! [`ColdL1Index::estimate_batch`] for the encoded size of a sample union.
//! Both planners use the live catalog without opening parts. The estimate
//! also checks local file lengths.
//!
//! The caller supplies an authorized route and read cut. A candidate only means
//! "open this part". Readers must still check the file identity, apply the same
//! series, window and watermark, and merge in catalog order. This is not a
//! complete tablet read (no staging, L0, exemplars or remote fallback).

use super::{
    Clock, ContractError, DiskTabletState, Fs, PersistentTabletPool, ReadWatermark, ScopeId,
    SeriesId, SingleScopePartMeta, TabletId, TabletRole, TimeRange,
};
use crate::l1_part::hash_shard_for_series;
use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::{Arc, Weak};

pub mod estimate;
mod partitions;
pub mod receipts;
pub mod window;
use partitions::Entry;

#[cfg(test)]
mod tests;

/// Read domain. The cut is exact. A lagging replica cannot silently lower it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdL1Scope {
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub watermark: ReadWatermark,
}

#[derive(Clone, Copy, Debug)]
pub struct ColdIndexBudget {
    /// Maximum size of the source tablet catalog, including other tenants.
    pub max_catalog_parts: usize,
    /// Upper bound on [`ColdL1Index::bytes`].
    pub max_index_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct ColdQueryBudget {
    /// Hard limit on part headers visited after the partition search.
    pub max_examined_parts: usize,
    /// Limit on time-index blocks admitted across all point probes. An
    /// independent bitmap costs one extra probe. Zero uses headers only.
    pub max_index_blocks: usize,
    /// Hard limit on output references, including conservative candidates.
    pub max_candidates: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ColdIndexError {
    Storage(ContractError),
    /// Wrong read domain, replaced catalog or reset series directory.
    StaleIndex,
    BuildBudget,
    QueryBudget,
}

impl From<ContractError> for ColdIndexError {
    fn from(error: ContractError) -> Self {
        Self::Storage(error)
    }
}

type Result<T> = std::result::Result<T, ColdIndexError>;
type Catalog = BTreeMap<u64, SingleScopePartMeta>;

/// Bound to a process-local catalog generation. Weak prevents address reuse
/// (also across Arc::make_mut), without keeping old parts or scratch files alive.
#[derive(Debug)]
pub struct ColdL1Index {
    scope: ColdL1Scope,
    directory_reset_gen: u64,
    catalog: Weak<Catalog>,
    entries: Vec<Entry>,
}

impl ColdL1Index {
    // Charge the inline object and the Arc allocation retained by Weak. The
    // catalog's nodes and series payloads belong to the live pool and drop
    // with its last strong reference.
    const FIXED_BYTES: usize = size_of::<Self>() + size_of::<([usize; 2], Catalog)>();

    /// Accounted bytes, excluding allocator overhead.
    pub fn bytes(&self) -> usize {
        Self::FIXED_BYTES + self.entries.capacity() * size_of::<Entry>()
    }

    pub fn part_count(&self) -> usize {
        self.entries.len()
    }
}

/// Borrows the live catalog, so the pool cannot replace it under this plan.
#[derive(Debug, Default)]
pub struct ColdL1Candidates<'a> {
    /// Ascending part IDs preserve the ordinary L1 order for exact origin ties.
    pub parts: Vec<&'a SingleScopePartMeta>,
    pub examined_parts: usize,
    /// A conservative charge for view pins, not physical I/O.
    pub index_blocks: usize,
    /// Included on header evidence alone because a series probe was unavailable.
    pub unverified_parts: usize,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    fn cold_l1_state(&self, scope: ColdL1Scope) -> Result<&DiskTabletState> {
        self.check_not_poisoned()?;
        let tablet_id = scope.tablet_id;
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let fence = &state.fence;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(ContractError::RoleMismatch {
                tablet_id,
                expected: "Primary or Secondary",
                actual: fence.role.as_str(),
            }
            .into());
        }
        let cut = scope.watermark;
        fence.check_epoch(cut.epoch)?;
        if cut.epoch != fence.installed_epoch || cut.epoch != fence.fenced_epoch {
            return Err(ContractError::InvalidArgument("cold L1 epoch not installed").into());
        }
        if cut.committed_seq > fence.committed_seq {
            return Err(ContractError::ReadWatermarkNotReached {
                tablet_id,
                committed_seq: fence.committed_seq,
                required_seq: cut.committed_seq,
            }
            .into());
        }
        Ok(state)
    }

    /// Index just the headers in the requested scope. Check the catalog limit
    /// before the counting pass and the byte limit before any allocation.
    pub fn build_cold_l1_index(
        &self,
        scope: ColdL1Scope,
        budget: ColdIndexBudget,
    ) -> Result<ColdL1Index> {
        let state = self.cold_l1_state(scope)?;
        let catalog = &state.l1_parts;
        if catalog.len() > budget.max_catalog_parts {
            return Err(ColdIndexError::BuildBudget);
        }
        let available = budget
            .max_index_bytes
            .checked_sub(ColdL1Index::FIXED_BYTES)
            .ok_or(ColdIndexError::BuildBudget)?;
        let parts = catalog
            .iter()
            .filter(|(_, part)| part.scope_id == scope.scope_id && part.sample_count != 0);
        let count = parts.clone().count();
        let max_entries = available / size_of::<Entry>();
        if count > max_entries {
            return Err(ColdIndexError::BuildBudget);
        }
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|_| ColdIndexError::BuildBudget)?;
        if entries.capacity() > max_entries {
            return Err(ColdIndexError::BuildBudget);
        }
        for (&id, part) in parts {
            check_header(scope.tablet_id, id, part)?;
            entries.push(Entry::new(id, part.time_window));
        }
        entries.sort_unstable();
        Ok(ColdL1Index {
            scope,
            directory_reset_gen: state.directory_reset_gen,
            catalog: Arc::downgrade(catalog),
            entries,
        })
    }

    /// Without an index, visit the catalog under the same authorization and
    /// work limits. An old or mismatched index is an error, never an empty hit.
    /// Hard budget failures discard the whole plan before any caller sees it.
    pub fn select_cold_l1_parts<'a>(
        &'a self,
        scope: ColdL1Scope,
        series: SeriesId,
        window: TimeRange,
        index: Option<&ColdL1Index>,
        budget: ColdQueryBudget,
    ) -> Result<ColdL1Candidates<'a>> {
        let state = self.cold_l1_state(scope)?;
        TimeRange::inclusive(window.min_ts, window.max_ts)?;
        if let Some(index) = index {
            if index.scope != scope
                || index.directory_reset_gen != state.directory_reset_gen
                || !index.catalog.ptr_eq(&Arc::downgrade(&state.l1_parts))
            {
                return Err(ColdIndexError::StaleIndex);
            }
        }
        // Do not use part membership as proof that an ID belongs to this
        // tenant or that its definition is visible at the requested cut.
        if !state
            .directory
            .known_series_origin(scope.scope_id, series)
            .is_ok_and(|origin| origin.is_visible_at(scope.watermark))
        {
            return Err(ContractError::UnknownSeriesId {
                tablet_id: scope.tablet_id,
                scope_id: scope.scope_id,
                series_id: series,
            }
            .into());
        }
        state
            .coverage
            .require_local_query_complete(scope.watermark.committed_seq, window)?;

        let mut result = ColdL1Candidates::default();
        let mut visit = |id: u64, part: &'a SingleScopePartMeta| -> Result<()> {
            if result.examined_parts == budget.max_examined_parts {
                return Err(ColdIndexError::QueryBudget);
            }
            result.examined_parts += 1;
            if part.scope_id != scope.scope_id || part.sample_count == 0 {
                return Ok(());
            }
            check_header(scope.tablet_id, id, part)?;
            if part.time_window.intersect(window).is_none() || entirely_newer(part, scope.watermark)
            {
                return Ok(());
            }
            let (shard, power) = part.hash_shard;
            if power != 0 && hash_shard_for_series(series, power) != shard {
                return Ok(());
            }
            match series_overlap(
                part,
                series,
                window,
                &mut result.index_blocks,
                budget.max_index_blocks,
            ) {
                Some(false) => return Ok(()),
                None => result.unverified_parts += 1,
                Some(true) => {}
            }
            if result.parts.len() == budget.max_candidates {
                return Err(ColdIndexError::QueryBudget);
            }
            let len = result.parts.len();
            if len == result.parts.capacity() {
                let more = len.max(4).min(budget.max_candidates - len);
                result
                    .parts
                    .try_reserve_exact(more)
                    .map_err(|_| ColdIndexError::QueryBudget)?;
            }
            result.parts.push(part);
            Ok(())
        };
        if let Some(index) = index {
            partitions::visit(&index.entries, window, |id| {
                let part = state.l1_parts.get(&id).ok_or(ColdIndexError::StaleIndex)?;
                visit(id, part)
            })?;
            result.parts.sort_unstable_by_key(|part| part.part_id);
        } else {
            if state.l1_parts.len() > budget.max_examined_parts {
                return Err(ColdIndexError::QueryBudget);
            }
            for (&id, part) in state.l1_parts.iter() {
                visit(id, part)?;
            }
        }
        Ok(result)
    }
}

fn check_header(tablet: TabletId, id: u64, part: &SingleScopePartMeta) -> Result<()> {
    if id != part.part_id
        || tablet != part.tablet_id
        || part.time_window.min_ts > part.time_window.max_ts
    {
        return Err(ContractError::CorruptFormat("invalid cold L1 catalog entry").into());
    }
    part.validate()?;
    Ok(())
}

// Origin extrema are lexicographic. Only within a single epoch does the
// minimum origin also bound every row's sequence from below.
fn entirely_newer(part: &SingleScopePartMeta, cut: ReadWatermark) -> bool {
    part.min_origin.epoch > cut.epoch.0
        || (part.min_origin.epoch == part.max_origin.epoch
            && part.min_origin.tablet_seq > cut.committed_seq.0)
}

/// None means the part is still needed. The immutable shared ID column was
/// verified at publication. For separate indexes, keep conflicting evidence.
fn series_overlap(
    part: &SingleScopePartMeta,
    series: SeriesId,
    window: TimeRange,
    charged: &mut usize,
    max_index_blocks: usize,
) -> Option<bool> {
    let bitmap = &part.series_bitmap;
    let bounds = &part.series_time_bounds;
    if bounds.is_empty() || bitmap.is_empty() {
        return None;
    }
    let shared = bitmap.shares_index(bounds);
    // view() may briefly pin one run per block. Charge before pinning, and
    // release the view before inspecting the next part.
    let blocks = bounds.block_count().checked_add(usize::from(!shared))?;
    let next = charged.checked_add(blocks)?;
    if next > max_index_blocks {
        return None;
    }
    *charged = next;
    let range = bounds.view().lookup(series);
    if (!shared && bitmap.contains(series) != range.is_some())
        || range.is_some_and(|r| r.min_ts > r.max_ts || !part.time_window.contains_range(r))
    {
        return None;
    }
    Some(range.is_some_and(|range| range.intersect(window).is_some()))
}
