// SPDX-License-Identifier: Apache-2.0
//! Restart reads of a single authorized batch. The live window index is built
//! after reopening the pool. Only this call owns the recovered receipts.

mod preflight;
pub use preflight::BatchReceiptEstimate;

use super::{
    admit, check_pins, counters, local_error, recover, ArchiveBudget, Clock, ColdIndexError,
    ColdL1Scope, ColdQueryBudget, ColdWindowSource, ContractError, L1Window, ObjectReads,
    PartObjects, PersistentTabletPool, RealFs, ReceiptSource, Result, SeriesId, SharedPoolLock,
};
use crate::store_pool::cold_index::window::{
    batch::{
        common_grant, merge_batch, require_archive_projection, ColdBatchLimits, ColdBatchWindow,
    },
    ColdWindowAccess, ColdWindowIndex, WindowRead,
};
use crate::store_pool::cold_index::Catalog;
use hourwing_tablet_contract::TimeRange;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, Weak};

#[derive(Clone, Copy, Debug)]
pub struct BatchReceiptLimits {
    /// The ordinary batch limits. Each selection shares its probe allowance
    /// across IDs. The reader charges the entire union once, before filtering.
    pub batch: ColdBatchLimits,
    /// Hard aggregate limits. Reserve one full selection for each scheduler
    /// check as well as the initial plan, ordinary read and final validation.
    pub total: ColdQueryBudget,
    /// Charge the pool-wide L1 count per scheduler check, even when the
    /// scheduler looks up just one part.
    pub max_snapshot_parts: usize,
    /// Independent maximum number and total encoded bytes of restart GETs.
    /// Each unique part also holds one original descriptor across both phases.
    pub recovery: ArchiveBudget,
}

/// Conservative admission charges, not measured planner visits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchReceiptWork {
    /// Three full selections plus two reserved per unique part. The two
    /// recovery checks reuse the original selection under the live lock.
    pub selections: usize,
    pub examined_parts: usize,
    pub index_blocks: usize,
    /// Includes every reference to shared parts before merging.
    pub candidates: usize,
    /// Conservative charge for whole catalogs, separate from indexed probes.
    pub snapshot_parts: usize,
}

#[derive(Debug, PartialEq)]
pub struct RecoveredBatchWindow {
    /// Ordinary batch result, with the reader's own single selection counters.
    pub window: ColdBatchWindow,
    pub work: BatchReceiptWork,
    pub recovery: ObjectReads,
    pub query: ObjectReads,
}

impl BatchReceiptLimits {
    fn selection_limits(self) -> ColdBatchLimits {
        // Bound even the first selection before its actual costs are known.
        // Keep the same probe ceiling on every pass: running out of probes
        // changes the conservative set of parts the reader must verify.
        let mut batch = self.batch;
        batch.query.max_examined_parts = batch
            .query
            .max_examined_parts
            .min(self.total.max_examined_parts);
        batch.query.max_index_blocks = batch
            .query
            .max_index_blocks
            .min(self.total.max_index_blocks);
        batch.query.max_candidates = batch.query.max_candidates.min(self.total.max_candidates);
        batch
    }

    fn check_probes(self, batch: ColdBatchLimits, plan: ColdWindowAccess) -> Result<()> {
        // A hard total must not quietly disable a probe that query_batch
        // would use to exclude a part. Only an explicit per-pass allowance
        // may opt into a wider header-only selection.
        if batch.query.max_index_blocks < self.batch.query.max_index_blocks
            && plan.unverified_parts != 0
        {
            return Err(ColdIndexError::QueryBudget.into());
        }
        Ok(())
    }

    fn charge(
        self,
        access: ColdWindowAccess,
        candidates: usize,
        unique: usize,
        pool_parts: u64,
    ) -> Result<(BatchReceiptWork, usize)> {
        if unique > self.recovery.parts || unique > self.batch.window.max_parts {
            return Err(ColdIndexError::QueryBudget.into());
        }
        // Keep the original 2P + 3 upper bound. The 2P actual try-locks
        // must all be checked, even though none reruns the planner.
        let snapshots = unique.checked_mul(2).ok_or(ColdIndexError::QueryBudget)?;
        let selections = snapshots
            .checked_add(3)
            .ok_or(ColdIndexError::QueryBudget)?;
        let charge = |count: usize, times: usize, limit: usize| {
            count
                .checked_mul(times)
                .filter(|&n| n <= limit)
                .ok_or(ColdIndexError::QueryBudget)
        };
        let pool_parts = usize::try_from(pool_parts).map_err(|_| ColdIndexError::QueryBudget)?;
        let work = BatchReceiptWork {
            selections,
            examined_parts: charge(
                access.examined_parts,
                selections,
                self.total.max_examined_parts,
            )?,
            index_blocks: charge(access.index_blocks, selections, self.total.max_index_blocks)?,
            candidates: charge(candidates, selections, self.total.max_candidates)?,
            snapshot_parts: charge(pool_parts, snapshots, self.max_snapshot_parts)?,
        };
        Ok((work, snapshots))
    }
}

// Captured under the very same guard as select_batch. With the same request,
// index, columns and probe limits, only the immutable L1 catalog determines
// the parts. Weak detects replacement and Arc::make_mut without
// retaining the catalog. The live read permissions still need a fresh check.
struct RecoveryCheck<'a> {
    scope: ColdL1Scope,
    range: TimeRange,
    series: &'a [SeriesId],
    directory_reset_gen: u64,
    catalog: Weak<Catalog>,
}

impl RecoveryCheck<'_> {
    fn validate<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
    ) -> std::result::Result<(), ColdIndexError> {
        // Match the live checks in select_cold_l1_parts, including its
        // storage error mapping. The role, fence and cut apply to every ID.
        let scope = self.scope;
        let state = pool.cold_l1_state(scope)?;
        if state.directory_reset_gen != self.directory_reset_gen
            || !self.catalog.ptr_eq(&Arc::downgrade(&state.l1_parts))
        {
            return Err(ColdIndexError::StaleIndex);
        }
        // A directory may grow without a reset. Check even IDs with no
        // matches, using only the in-memory scope and origin of each ID.
        for &series_id in self.series {
            if !state
                .directory
                .known_series_origin(scope.scope_id, series_id)
                .is_ok_and(|origin| origin.is_visible_at(scope.watermark))
            {
                return Err(ContractError::UnknownSeriesId {
                    tablet_id: scope.tablet_id,
                    scope_id: scope.scope_id,
                    series_id,
                }
                .into());
            }
        }
        state
            .coverage
            .require_local_query_complete(scope.watermark.committed_seq, self.range)?;
        Ok(())
    }
}

fn directory(path: &Path) -> Result<(u64, u64)> {
    let meta = fs::metadata(path).map_err(local_error)?;
    Ok((meta.dev(), meta.ino()))
}

impl ColdWindowIndex {
    /// Blocking, opt-in reads of sealed L1+ only. Build the index from the
    /// reopened pool. Supply grants from an independent policy, an exclusive
    /// stats-enabled tier with zero cache capacity and a separate empty root.
    /// Each selected part incurs one uncached recovery GET and one reader GET.
    /// No upload, repair, partial result or reusable receipt is produced.
    /// See [`Self::query_batch_with_receipts_and_total_limit`] to cap both
    /// phases together in addition to their individual limits.
    pub fn query_batch_with_receipts<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ReceiptSource<'_, S>,
        limits: BatchReceiptLimits,
    ) -> Result<RecoveredBatchWindow> {
        self.query_batch_with_receipts_and_total_limit(
            pool, grants, series, request, source, limits, None,
        )
    }

    /// Like [`Self::query_batch_with_receipts`], with an optional ceiling on
    /// combined GETs and encoded bytes. Each physical part costs one GET and
    /// its pinned length per phase, including parts with only exemplars.
    /// Exceeding either ceiling rejects the batch before the first GET.
    /// No preview is needed. [`BatchReceiptLimits::total`] still limits
    /// planning work independently.
    #[allow(clippy::too_many_arguments)]
    pub fn query_batch_with_receipts_and_total_limit<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ReceiptSource<'_, S>,
        limits: BatchReceiptLimits,
        max_total: Option<ObjectReads>,
    ) -> Result<RecoveredBatchWindow> {
        self.with_exemplars()
            .read_batch_with_receipts(pool, grants, series, request, source, limits, max_total)
    }

    /// Like [`Self::query_batch_with_receipts_and_total_limit`], returning
    /// samples in request order with empty exemplar lists. Skip only the
    /// exemplar supplement. Unverified sample candidates stay in the plan,
    /// and mixed parts still incur full verification and all row and byte
    /// charges. `max_total` caps both uncached phases together before any GET.
    #[allow(clippy::too_many_arguments)]
    pub fn query_batch_samples_only_with_receipts<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ReceiptSource<'_, S>,
        limits: BatchReceiptLimits,
        max_total: Option<ObjectReads>,
    ) -> Result<RecoveredBatchWindow> {
        self.samples_only()
            .read_batch_with_receipts(pool, grants, series, request, source, limits, max_total)
    }
}

impl WindowRead<'_> {
    // Keep one column selection for admission, the reader and the final check.
    #[allow(clippy::too_many_arguments)]
    fn read_batch_with_receipts<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ReceiptSource<'_, S>,
        limits: BatchReceiptLimits,
        max_total: Option<ObjectReads>,
    ) -> Result<RecoveredBatchWindow> {
        let batch = limits.selection_limits();
        common_grant(grants, series, request, batch.max_series)?;
        let (root, manifest, pool_parts, mut parts, plan, recovery_check) = {
            let guard = pool.lock_exclusive();
            let (parts, access) = self.select_batch::<C>(&guard, series, request, batch)?;
            let scope = ColdL1Scope {
                tablet_id: request.tablet_id,
                scope_id: request.scope_id,
                watermark: request.watermark,
            };
            let state = guard.cold_l1_state(scope)?;
            let check = RecoveryCheck {
                scope,
                range: request.range,
                series,
                directory_reset_gen: state.directory_reset_gen,
                catalog: Arc::downgrade(&state.l1_parts),
            };
            (
                guard.root().to_owned(),
                guard.manifest_seq(),
                guard.part_and_retry_counts().1,
                parts,
                access,
                check,
            )
        };
        limits.check_probes(batch, plan)?;
        let candidates = merge_batch(&mut parts)?;
        let (work, snapshots) = limits.charge(plan, candidates, parts.len(), pool_parts)?;
        let mut rows = batch.window.max_selected_rows;
        for part in &parts {
            rows = rows
                .checked_sub(part.sample_count)
                .and_then(|n| n.checked_sub(part.exemplar_count))
                .ok_or(ContractError::InvalidArgument("L1 window row limit"))?;
        }
        require_archive_projection(source.local_root, source.tier)?;
        let projection = directory(source.local_root)?;
        if projection == directory(&root)? {
            return Err(ContractError::InvalidArgument(
                "cold batch requires a separate projection",
            )
            .into());
        }
        let before = counters(source.tier)?;
        let pins = admit(&root, &parts, limits.recovery, batch.window)?;
        // admit already checked the sum for overflow against recovery.bytes.
        let bytes: usize = pins.iter().map(|pin| pin.stamp.bytes).sum();
        if bytes > batch.window.max_backfill_bytes {
            return Err(ContractError::InvalidArgument("L1 window backfill limit").into());
        }
        if let Some(limit) = max_total {
            let (_, total) = preflight::phase_and_total(parts.len(), bytes)?;
            if total.gets > limit.gets || total.bytes > limit.bytes {
                return Err(ColdIndexError::QueryBudget.into());
            }
        }

        let check_pool = |guard: &PersistentTabletPool<RealFs, C>| -> Result<()> {
            if guard.root() != root.as_path() || guard.manifest_seq() != manifest {
                return Err(ColdIndexError::StaleIndex.into());
            }
            Ok(())
        };
        let remaining = Cell::new(snapshots);
        let (receipts, recovery) =
            recover(pool, source.tier, request, &root, &parts, &pins, |guard| {
                remaining.set(
                    remaining
                        .get()
                        .checked_sub(1)
                        .ok_or(ColdIndexError::QueryBudget)?,
                );
                check_pool(guard)?;
                common_grant(grants, series, request, batch.max_series)?;
                recovery_check.validate(guard)?;
                Ok(())
            })?;
        if remaining.get() != 0 || receipts.len() != parts.len() || counters(source.tier)? != before
        {
            return Err(ColdIndexError::StaleIndex.into());
        }

        let window = self.query_batch(
            pool,
            grants,
            series,
            request,
            ColdWindowSource {
                local_root: source.local_root,
                tier: source.tier,
                receipts: &receipts,
            },
            batch,
        )?;
        let after = counters(source.tier)?;
        let query = ObjectReads {
            gets: after.object_gets - before.object_gets,
            bytes: after.fetched_bytes - before.fetched_bytes,
        };
        // query_batch requires a binding by ID for every part. Equal counts
        // prove the reverse inclusion too, even for exemplar-only parts.
        let access = window.access;
        if window.candidates != candidates
            || access.examined_parts != plan.examined_parts
            || access.index_blocks != plan.index_blocks
            || access.unverified_parts != plan.unverified_parts
            || access.exemplar_additions != plan.exemplar_additions
            || access.archive_bindings != receipts.len()
            || access.touched_parts != parts.len()
            || access.archived_parts != parts.len()
            || access.backfill_bytes != bytes
            || query != recovery
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        check_pins(&root, &parts, &pins)?;
        require_archive_projection(source.local_root, source.tier)?;
        if directory(source.local_root)? != projection {
            return Err(ColdIndexError::StaleIndex.into());
        }
        // Independently reselect after the last reader GET, even on a miss.
        {
            let guard = pool.lock_exclusive();
            check_pool(&guard)?;
            let (live, access) = self.select_batch::<C>(&guard, series, request, batch)?;
            if live.len() != candidates || access != plan {
                return Err(ColdIndexError::StaleIndex.into());
            }
        }
        Ok(RecoveredBatchWindow {
            window,
            work,
            recovery,
            query,
        })
    }
}
