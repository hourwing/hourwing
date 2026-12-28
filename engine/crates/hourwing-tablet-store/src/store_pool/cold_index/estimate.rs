// SPDX-License-Identifier: Apache-2.0
//! Metadata-only cost of a batch of sealed L1+ sample selections.

use super::window::batch::{common_grant, merge_batch};
use super::{
    Clock, ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget, ContractError, Fs,
    PersistentTabletPool, Result, SeriesId,
};
use crate::l1_part::tiered_read::L1Window;
use crate::{l1_part_filename, L1_FOOTER_LEN};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug)]
pub struct ColdL1EstimateBudget {
    /// Also subject to [`super::window::batch::MAX_BATCH_SERIES`].
    pub max_series: usize,
    /// Shared in request order. Repeated candidates count before merging.
    pub query: ColdQueryBudget,
    /// Bounds both the output length and the number of file metadata checks.
    pub max_unique_parts: usize,
    /// Total encoded size of the unique candidates, including local hits.
    pub max_unique_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdL1PartEstimate {
    pub part_id: u64,
    /// Length of the retained original at planning time.
    pub bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ColdL1Estimate {
    /// One entry and one metadata lookup per candidate in ascending part ID order.
    pub parts: Vec<ColdL1PartEstimate>,
    /// Sum of `parts[*].bytes` for one full copy of each candidate.
    pub unique_bytes: usize,
    /// Series-part references before deduplication.
    pub candidates: usize,
    /// References included on header evidence alone, also before deduplication.
    pub unverified_candidates: usize,
    /// Actual header visits across all series, including misses.
    pub examined_parts: usize,
    /// Index blocks charged by the probes, independent of physical I/O.
    pub index_blocks: usize,
}

impl ColdL1Index {
    /// Preview the union of [`PersistentTabletPool::select_cold_l1_parts`]
    /// for distinct IDs in one authorized window. Supply independent policy
    /// grants covering the range on this exact tablet, scope and cut. A short
    /// probe allowance retains uncertain candidates. Any hard limit, stale
    /// index or missing local metadata rejects the entire batch.
    ///
    /// The byte upper bound covers one copy of each sample candidate for
    /// this snapshot, request order and probe budget. It excludes staging,
    /// L0 and any extra parts needed for exemplars. No part body is opened
    /// and no object GET is issued. Actual transfers depend on the read path.
    /// Readers must still revalidate the snapshot, bindings and file contents.
    pub fn estimate_batch<F: Fs, C: Clock>(
        &self,
        pool: &PersistentTabletPool<F, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        budget: ColdL1EstimateBudget,
    ) -> Result<ColdL1Estimate> {
        common_grant(grants, series, request, budget.max_series)?;
        let scope = ColdL1Scope {
            tablet_id: request.tablet_id,
            scope_id: request.scope_id,
            watermark: request.watermark,
        };
        let mut left = budget.query;
        let mut catalog = Vec::new();
        let mut unverified_candidates = 0;
        for &id in series {
            // Validate every ID against the same live pool, even on a miss.
            let plan = pool.select_cold_l1_parts(scope, id, request.range, Some(self), left)?;
            left.max_examined_parts = left
                .max_examined_parts
                .checked_sub(plan.examined_parts)
                .ok_or(ColdIndexError::QueryBudget)?;
            left.max_index_blocks = left
                .max_index_blocks
                .checked_sub(plan.index_blocks)
                .ok_or(ColdIndexError::QueryBudget)?;
            left.max_candidates = left
                .max_candidates
                .checked_sub(plan.parts.len())
                .ok_or(ColdIndexError::QueryBudget)?;
            // A subset of the references charged above. The shallow copies
            // share the catalog's immutable bitmap and time index.
            unverified_candidates += plan.unverified_parts;
            catalog
                .try_reserve_exact(plan.parts.len())
                .map_err(|_| ColdIndexError::QueryBudget)?;
            catalog.extend(plan.parts.into_iter().cloned());
        }
        let candidates = merge_batch(&mut catalog)?;
        if catalog.len() > budget.max_unique_parts {
            return Err(ColdIndexError::QueryBudget);
        }
        let mut parts = Vec::new();
        parts
            .try_reserve_exact(catalog.len())
            .map_err(|_| ColdIndexError::QueryBudget)?;
        let mut left_bytes = budget.max_unique_bytes;
        for part in catalog {
            let part_id = part.part_id;
            let path = pool.root().join(l1_part_filename(part_id));
            let stat = pool.fs().metadata(&path).map_err(|err| {
                ContractError::StorageIo(format!("stat cold L1 part {part_id}: {err}"))
            })?;
            if stat.is_dir || stat.len < L1_FOOTER_LEN as u64 {
                return Err(ContractError::CorruptFormat("invalid cold L1 original").into());
            }
            let bytes = usize::try_from(stat.len).map_err(|_| ColdIndexError::QueryBudget)?;
            left_bytes = left_bytes
                .checked_sub(bytes)
                .ok_or(ColdIndexError::QueryBudget)?;
            parts.push(ColdL1PartEstimate { part_id, bytes });
        }
        Ok(ColdL1Estimate {
            parts,
            unique_bytes: budget.max_unique_bytes - left_bytes,
            candidates,
            unverified_candidates,
            examined_parts: budget.query.max_examined_parts - left.max_examined_parts,
            index_blocks: budget.query.max_index_blocks - left.max_index_blocks,
        })
    }
}
