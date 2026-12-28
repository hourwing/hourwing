// SPDX-License-Identifier: Apache-2.0

use super::budget::BudgetedRecoveryWalk;
use super::{ArchiveBudget, ContractError, RecoveryWalk, Result};

impl<'d, 'a, S, C, L> RecoveryWalk<'d, 'a, S, C, L> {
    /// Like [`Self::with_budget`], with a shared limit on recovery GETs across
    /// all routes and rounds. Zero pauses before any catalog access. Check
    /// `budget_exhausted` when `round.more` is true and replenish the indicated
    /// allowances before continuing the same walk.
    ///
    /// Each probe admitted by the page consumes one slot before it can issue
    /// at most one `PartObjects::get`. A failed GET or a downstream rejection
    /// (e.g. a full record share) keeps that charge. Filtered rows, page
    /// preflight errors and byte deferrals consume no GET slots.
    ///
    /// For actual attempts enable `ColdTier::with_object_stats` and read
    /// `tier.object_stats().map(|s| s.recovery_gets.attempts)`. This tier-wide
    /// count may include other walks, so it never controls this walk's limit.
    pub fn with_budget_and_get_limit(
        self,
        total: ArchiveBudget,
        max_gets: usize,
    ) -> BudgetedRecoveryWalk<'d, 'a, S, C, L> {
        let mut walk = self.with_budget(total);
        walk.gets.limit = Some(max_gets);
        walk
    }
}

impl<S, C, L> BudgetedRecoveryWalk<'_, '_, S, C, L> {
    /// Cumulative GET slots charged, an upper bound on actual GET attempts.
    pub fn charged_gets(&self) -> usize {
        self.gets.charged
    }

    /// Remaining GET slots across all routes, or `None` without a GET limit.
    pub fn remaining_gets(&self) -> Option<usize> {
        self.gets.remaining()
    }

    /// True while pending work cannot proceed without additional GET slots.
    pub fn gets_exhausted(&self) -> bool {
        self.more() && self.remaining_gets() == Some(0)
    }

    /// Add GET slots without changing row or byte allowances or any cursor.
    /// Reject an unlimited walk or overflow of the cumulative limit atomically.
    pub fn add_get_budget(&mut self, extra: usize) -> Result<()> {
        let Some(limit) = &mut self.gets.limit else {
            return Err(ContractError::InvalidArgument(
                "cold recovery GET limit not enabled",
            ));
        };
        *limit = limit
            .checked_add(extra)
            .ok_or(ContractError::InvalidArgument(
                "cold recovery GET budget overflow",
            ))?;
        Ok(())
    }
}
