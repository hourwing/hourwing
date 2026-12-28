// SPDX-License-Identifier: Apache-2.0

mod recovery_page;
mod recovery_round;

use super::{
    ArchiveBudget, ArchiveRoutes, ArchiveScheduler, ColdTier, PartObjects, SharedPoolLock,
};
use crate::l1_part::cold::ArchivedPart;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    Clock, ContractError, Result, ScopeId, SingleScopePartMeta, TabletId,
};

const OVER_PARTS: ContractError =
    ContractError::InvalidArgument("cold incremental record shares exceed count");
const OVER_BYTES: ContractError =
    ContractError::InvalidArgument("cold incremental record shares exceed bytes");

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveRoutes<'a, S, C, L> {
    /// Start a session with one incremental history per authorized
    /// route. Supply one nonempty record share per entry in registration order.
    /// Neither dimension of their sum may exceed `records`. Unassigned space
    /// stays unused. No route borrows records or evicts another route's hits.
    ///
    /// The shared job and encoded source `limit` must also be nonempty. Only
    /// the selected route gets a temporary loan from it. For a separate
    /// limit on worker bodies use [`ColdTier::start_with_shared_body_budget`].
    ///
    /// Each route follows [`ArchiveScheduler::new_incremental`]. Its visible
    /// window, retained successes and pending work must fit its own share.
    /// An insufficient share fails that turn before submission. Handle errors,
    /// deferred files and completions per route, and continue through a clean
    /// pass on every route. Later seals and replacements require another scan.
    /// Hits are process-local observations, never proof of continued object
    /// availability or permission to delete a source. Drain before replacing
    /// the driver. A new driver starts with empty histories. To recover skips,
    /// explicitly call [`ArchiveRoutes::start_recovery`], [`ArchiveRoutes::recheck_page`]
    /// or [`ArchiveRoutes::recheck_part`] for retained originals before the
    /// first scan. Ordinary scans never initiate recovery.
    pub fn new_incremental(
        tier: &'a ColdTier<S>,
        pool: &'a L,
        authorized: &[(TabletId, ScopeId)],
        limit: ArchiveBudget,
        records: ArchiveBudget,
        shares: &[ArchiveBudget],
    ) -> Result<ArchiveRoutes<'a, S, C, L, true>> {
        if shares.len() != authorized.len() {
            return Err(ContractError::InvalidArgument(
                "expected one cold incremental record share per route",
            ));
        }
        // Check the whole partition before allocating any stamp arrays.
        // Subtraction rejects overflowing totals as well as oversubscription.
        let mut left = records;
        for share in shares {
            if share.parts == 0 || share.bytes == 0 {
                return Err(ContractError::InvalidArgument(
                    "empty cold incremental record share",
                ));
            }
            left.parts = left.parts.checked_sub(share.parts).ok_or(OVER_PARTS)?;
            left.bytes = left.bytes.checked_sub(share.bytes).ok_or(OVER_BYTES)?;
        }
        ArchiveRoutes::<S, C, L, true>::register(authorized, limit, |i, tablet, scope| {
            // The single-route constructor requires a real work budget.
            // Registration returns it to the shared pool before the first turn.
            ArchiveScheduler::new_incremental(tier, pool, tablet, scope, limit, shares[i])
        })
    }
}

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveRoutes<'a, S, C, L, true> {
    /// Recheck one retained original on an explicitly registered (tablet, scope).
    /// Call on a background thread outside the pool lock. This blocks on local
    /// reads and at most one uncached GET. It never uploads, collects replies,
    /// moves a scan cursor or consumes a turn. Keep the local original.
    ///
    /// As in [`ArchiveScheduler::recheck_part`], a failed attempt forgets only
    /// this route's success for this ID. An uncollected upload of the same part
    /// blocks recovery. Other uploads still count against the shared slot and
    /// source limits, and each route keeps its own record share.
    pub fn recheck_part(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
        part_id: u64,
        through_ms: i64,
    ) -> Result<(SingleScopePartMeta, ArchivedPart)> {
        let left = self.remaining()?;
        self.recheck_route(tablet, scope)?
            .recheck_with_loan(left, part_id, through_ms)
    }

    fn recheck_route(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
    ) -> Result<&mut ArchiveScheduler<'a, S, C, L, true>> {
        self.routes
            .iter_mut()
            .map(|route| &mut route.scheduler)
            .find(|s| (s.tablet, s.scope) == (tablet, scope))
            .ok_or(ContractError::InvalidArgument(
                "unregistered cold archive route",
            ))
    }
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveScheduler<'_, S, C, L, true> {
    fn recheck_with_loan(
        &mut self,
        left: ArchiveBudget,
        part_id: u64,
        through_ms: i64,
    ) -> Result<(SingleScopePartMeta, ArchivedPart)> {
        // remaining() already deducted this route's jobs. The inner scheduler
        // subtracts them from its limit, so add them back exactly once. Even a
        // zero loan must reach recheck_part to invalidate an old hit on failure.
        let used = self.in_flight();
        self.limit = ArchiveBudget {
            parts: used.parts + left.parts.min(1),
            bytes: used.bytes + left.bytes,
        };
        let result = self.recheck_part(part_id, through_ms);
        self.limit = used;
        result
    }
}

impl<S, C, L> ArchiveRoutes<'_, S, C, L, true> {
    /// Successful uploads and rechecks across all routes, excluding outstanding jobs.
    pub fn recorded_parts(&self) -> usize {
        self.routes
            .iter()
            .map(|route| route.scheduler.recorded_parts())
            .sum()
    }

    /// Sum of [`ArchiveScheduler::record_usage`] over the registered routes.
    /// Counts successes and uncollected jobs. Bytes include all allocated
    /// stamp slots (even empty ones) and weak index charges for both groups.
    /// This excludes route and job metadata, source bytes and worker buffers.
    pub fn record_usage(&self) -> ArchiveBudget {
        // Each usage fits its immutable share. Registration proved both
        // sums fit even when the caller supplied usize::MAX as a ceiling.
        let mut total = ArchiveBudget::default();
        for route in &self.routes {
            let used = route.scheduler.record_usage();
            total.parts += used.parts;
            total.bytes += used.bytes;
        }
        total
    }
}
