// SPDX-License-Identifier: Apache-2.0

mod budget;
mod get_limit;
mod progress;

use super::recovery_page::{RecoveryCursor, RecoveryPage};
use super::{
    ArchiveBudget, ArchiveRoutes, Clock, ContractError, PartObjects, RealFs, Result, ScopeId,
    SharedPoolLock, TabletId,
};
use crate::l1_part::cold::scheduler::MAX_PROBES;
use crate::l1_part::cold::ArchiveCompletion;
use std::collections::{BTreeMap, VecDeque};

struct Pending {
    tablet: TabletId,
    scope: ScopeId,
    through_ms: i64,
    cursor: Option<RecoveryCursor>,
    blocked_min_bytes: Option<usize>,
}

/// A process-local walk tied to the original driver, pool and object tier.
/// Retains one position per unfinished route and no receipts or object bodies.
pub struct RecoveryWalk<'d, 'a, S, C, L> {
    driver: &'d mut ArchiveRoutes<'a, S, C, L, true>,
    pending: VecDeque<Pending>,
}

/// One visited route. Inspect both the individual outcomes and `more`.
#[derive(Debug)]
pub struct RecoveryTurn {
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub through_ms: i64,
    /// Raw rows examined, conservatively charging the grant on selection error.
    pub charged_rows: usize,
    pub charged_bytes: usize,
    /// Only `Archived` is a verified receipt. Failed and stale items need attention.
    pub items: Vec<ArchiveCompletion>,
    /// A preflight rejection under a partial byte allowance will be retried.
    pub deferred: bool,
    /// `Ok(false)` ends this catalog walk, even if some parts failed. An
    /// error retires this route's cursor. Start a new walk for that route.
    pub more: Result<bool>,
}

/// A single host-driven round, in visit order.
#[derive(Debug, Default)]
pub struct RecoveryRound {
    pub routes: Vec<RecoveryTurn>,
    pub charged_rows: usize,
    pub charged_bytes: usize,
    /// Another turn is pending. A drained queue says nothing about missing receipts.
    pub more: bool,
}

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveRoutes<'a, S, C, L, true> {
    /// Begin an explicit restart walk before ordinary scheduling. Supply a
    /// nonempty subset of registered routes, each with one inclusive cutoff.
    /// Validate all pairs before any I/O and visit them in registration order.
    ///
    /// Keep the returned walk and call `walk.recheck_round(limit)?` outside
    /// the pool lock until `round.more` is false. Inspect every turn, even
    /// in the last round. Drop the walk to resume using this driver. Recovery
    /// never uploads, collects, advances the upload cursor or permits deletion.
    /// For per-route positive ages at one fixed timestamp see
    /// [`Self::start_recovery_with_route_retention`] or
    /// [`Self::start_recovery_subset_with_route_retention`].
    pub fn start_recovery(
        &mut self,
        cutoffs: &[((TabletId, ScopeId), i64)],
    ) -> Result<RecoveryWalk<'_, 'a, S, C, L>> {
        self.start_selected_recovery(cutoffs.iter().copied(), |_, through_ms| Some(through_ms))
    }

    /// Like [`Self::start_recovery_with_route_retention`], but recover only
    /// `selected` routes. Supply the same complete policy, including positive
    /// ages for unselected routes, and a nonempty list of distinct registered
    /// pairs. Both inputs are validated before any pool lock or I/O.
    ///
    /// Only selected pairs with a representable strict cutoff enter the walk
    /// and its budgeted progress, in registration order. If all selected
    /// cutoffs underflow, the walk is already complete. Filtered rows of a
    /// shared tablet still count toward the row budget, never the GET limit.
    pub fn start_recovery_subset_with_route_retention(
        &mut self,
        now_unix_ms: i64,
        retention_ms: &[((TabletId, ScopeId), u64)],
        selected: &[(TabletId, ScopeId)],
    ) -> Result<RecoveryWalk<'_, 'a, S, C, L>> {
        let retention = self.route_retention(retention_ms)?;
        self.start_selected_recovery(selected.iter().map(|&pair| (pair, ())), |index, ()| {
            retention.route_through_ms(index, now_unix_ms)
        })
    }

    fn start_selected_recovery<T>(
        &mut self,
        selection: impl ExactSizeIterator<Item = ((TabletId, ScopeId), T)>,
        cutoff: impl Fn(usize, T) -> Option<i64>,
    ) -> Result<RecoveryWalk<'_, 'a, S, C, L>> {
        const INVALID: ContractError =
            ContractError::InvalidArgument("expected distinct registered cold recovery routes");
        let count = selection.len();
        if count == 0 || count > self.routes.len() {
            return Err(INVALID);
        }
        let mut requested = BTreeMap::new();
        for (pair, value) in selection {
            if requested.insert(pair, value).is_some() {
                return Err(INVALID);
            }
        }
        let mut pending = VecDeque::with_capacity(count);
        for (index, route) in self.routes.iter().enumerate() {
            let (tablet, scope) = (route.scheduler.tablet, route.scheduler.scope);
            // Match against the full registration order before omitting underflows.
            let Some(value) = requested.remove(&(tablet, scope)) else {
                continue;
            };
            if let Some(through_ms) = cutoff(index, value) {
                pending.push_back(Pending {
                    tablet,
                    scope,
                    through_ms,
                    cursor: None,
                    blocked_min_bytes: None,
                });
            }
        }
        if !requested.is_empty() {
            return Err(INVALID);
        }
        Ok(RecoveryWalk {
            driver: self,
            pending,
        })
    }

    /// Begin [`Self::start_recovery`] using one fixed Unix timestamp in
    /// milliseconds and one positive archive age per authorized
    /// `(tablet, scope)`, matching [`Self::run_background_with_route_retention`].
    /// Supply the pairs in any order, e.g. `&[(route_a, 10_000), (route_b, 60_000)]`.
    /// Missing, duplicate or unregistered routes and zero ages fail before
    /// any pool lock or I/O.
    ///
    /// Each route includes only windows ending strictly before
    /// `now_unix_ms - age_ms`, visited in registration order through the
    /// returned [`RecoveryWalk`]. Routes whose strict cutoff underflows
    /// `i64::MIN` have no eligible windows and are omitted without consuming
    /// turns or rows; if all routes underflow, [`RecoveryWalk::recheck_round`]
    /// returns an empty completed round. Recovery never uploads, collects,
    /// advances the upload cursor or permits deletion.
    pub fn start_recovery_with_route_retention(
        &mut self,
        now_unix_ms: i64,
        retention_ms: &[((TabletId, ScopeId), u64)],
    ) -> Result<RecoveryWalk<'_, 'a, S, C, L>> {
        let retention = self.route_retention(retention_ms)?;
        let mut pending = VecDeque::with_capacity(self.routes.len());
        for (index, route) in self.routes.iter().enumerate() {
            if let Some(through_ms) = retention.route_through_ms(index, now_unix_ms) {
                pending.push_back(Pending {
                    tablet: route.scheduler.tablet,
                    scope: route.scheduler.scope,
                    through_ms,
                    cursor: None,
                    blocked_min_bytes: None,
                });
            }
        }
        Ok(RecoveryWalk {
            driver: self,
            pending,
        })
    }
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> RecoveryWalk<'_, '_, S, C, L> {
    /// Blocking. Visit each pending route at most once. `limit.parts` bounds
    /// both raw catalog rows (including filtered rows) and the number of turns.
    /// `limit.bytes` bounds combined GET bodies, including unsuccessful GETs.
    /// Per-route record shares and the driver's outstanding loans still apply.
    ///
    /// Only a page successor continues a normal turn, even for an empty page.
    /// Under a reduced byte allowance a rejected preflight gets another turn
    /// with a fresh budget before advancing. Inspect its provisional failure
    /// in `items`. Errors from selection or final validation always win.
    pub fn recheck_round(&mut self, limit: ArchiveBudget) -> Result<RecoveryRound> {
        if limit.parts == 0 || limit.bytes == 0 {
            return Err(ContractError::InvalidArgument("empty cold recovery round"));
        }
        let mut round = RecoveryRound::default();
        let mut deferred = Vec::new();
        for remaining in (1..=self.pending.len()).rev().take(limit.parts) {
            let rows = limit.parts - round.charged_rows;
            let bytes = limit.bytes - round.charged_bytes;
            if rows == 0 || bytes == 0 {
                break;
            }
            let Some(mut route) = self.pending.pop_front() else {
                break;
            };
            // A page treats a part larger than its entire byte grant as a
            // failure and advances past it. With a smaller grant use just one
            // row so we can retain the input cursor without repeating any GET.
            let partial = bytes < limit.bytes.min(self.driver.limit.bytes);
            let parts = if partial {
                1
            } else {
                rows.div_ceil(remaining).min(MAX_PROBES)
            };
            let page = self.driver.recheck_page(
                route.tablet,
                route.scope,
                route.through_ms,
                ArchiveBudget { parts, bytes },
                route.cursor.as_ref(),
            );
            let turn = route.finish(page, parts, partial);
            round.charged_rows += turn.charged_rows;
            round.charged_bytes += turn.charged_bytes;
            if turn.deferred {
                deferred.push(route);
            } else if matches!(turn.more, Ok(true)) {
                self.pending.push_back(route);
            }
            round.routes.push(turn);
        }
        for route in deferred.into_iter().rev() {
            self.pending.push_front(route);
        }
        round.more = !self.pending.is_empty();
        Ok(round)
    }
}

impl Pending {
    fn finish(&mut self, page: Result<RecoveryPage>, grant: usize, partial: bool) -> RecoveryTurn {
        let page = page.unwrap_or_else(|error| RecoveryPage {
            examined: grant,
            charged_bytes: 0,
            items: Vec::new(),
            next: Err(error),
        });
        // Don't depend on error strings to distinguish oversized originals
        // from other preflight failures. A full-budget turn always advances.
        let deferred =
            partial && page.charged_bytes == 0 && !page.items.is_empty() && page.next.is_ok();
        let more = page.next.map(|next| {
            if !deferred {
                self.cursor = next;
            }
            deferred || self.cursor.is_some()
        });
        RecoveryTurn {
            tablet_id: self.tablet,
            scope_id: self.scope,
            through_ms: self.through_ms,
            charged_rows: page.examined,
            charged_bytes: page.charged_bytes,
            items: page.items,
            deferred,
            more,
        }
    }
}
