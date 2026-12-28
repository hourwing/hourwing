// SPDX-License-Identifier: Apache-2.0

use super::super::recovery_page::{BudgetedRecoveryPage, RecoveryGetBudget, RecoveryPage};
use super::progress::RouteProgressTracker;
use super::{
    ArchiveBudget, Clock, ContractError, PartObjects, Pending, RealFs, RecoveryRound, RecoveryTurn,
    RecoveryWalk, Result, SharedPoolLock, MAX_PROBES,
};
use crate::l1_part::cold::ArchiveOutcome;

const BUDGET_OVERFLOW: ContractError =
    ContractError::InvalidArgument("cold recovery budget overflow");

/// A [`RecoveryWalk`] bounded by an explicit cross-round total catalog row and
/// GET encoded byte budget. Created via [`RecoveryWalk::with_budget`] or
/// [`RecoveryWalk::with_budget_and_get_limit`] to also cap GET attempts.
///
/// Reuses the underlying walk's cursors, per-round limits, route rotation and
/// conservative failure charging without changing the default [`RecoveryWalk`]
/// behavior. Parts whose encoded length fits the full per-round and driver
/// limit but exceeds the currently remaining cross-round byte budget retain
/// their cursor without emitting a failure or issuing a GET. Replenish with
/// [`Self::add_budget`] to resume from the exact deferred position without
/// re-reading already verified parts. Optionally inspect bounded per-route
/// progress via [`Self::route_progress`] or [`Self::progress`] without
/// retaining round receipts. Recovery never uploads, collects, advances upload
/// cursors or permits removing originals.
pub struct BudgetedRecoveryWalk<'d, 'a, S, C, L> {
    walk: RecoveryWalk<'d, 'a, S, C, L>,
    pub(super) used: ArchiveBudget,
    pub(super) remaining: ArchiveBudget,
    pub(super) gets: RecoveryGetBudget,
    pub(super) progress: RouteProgressTracker,
}

/// One host-driven round under an explicit cross-round recovery budget.
#[derive(Debug, Default)]
pub struct BudgetedRecoveryRound {
    /// Underlying per-round turns and charges, in visit order.
    pub round: RecoveryRound,
    /// Cumulative raw catalog rows and GET bytes charged across all rounds so far.
    pub used: ArchiveBudget,
    /// Remaining cross-round row and GET byte allowance after this round.
    pub remaining: ArchiveBudget,
    /// Cumulative GET slots charged, including downstream admission failures.
    pub charged_gets: usize,
    /// Remaining cross-round GET slots, or `None` for an unlimited walk.
    pub remaining_gets: Option<usize>,
    /// Pending routes remain, but no further progress is possible under
    /// the current budgets until the exhausted allowances are replenished.
    pub budget_exhausted: bool,
    /// Pending routes remain and the remaining cross-round row allowance is zero.
    pub rows_exhausted: bool,
    /// Pending routes remain and the remaining cross-round byte allowance is
    /// zero or smaller than every pending deferred part.
    pub bytes_exhausted: bool,
    /// Pending routes remain and there are no more GET slots.
    pub gets_exhausted: bool,
}

impl BudgetedRecoveryRound {
    /// True once every pending route has finished or retired its cursor.
    pub fn is_complete(&self) -> bool {
        !self.round.more
    }

    /// True if any turn in this round returned a route error or a non-`Archived`
    /// item (`Failed` or `Stale`). Deferred budget shortfalls do not count as
    /// failures.
    pub fn has_failures(&self) -> bool {
        self.round.routes.iter().any(|turn| {
            turn.more.is_err()
                || turn
                    .items
                    .iter()
                    .any(|item| !matches!(item.outcome, ArchiveOutcome::Archived(_)))
        })
    }
}

impl<'d, 'a, S, C, L> RecoveryWalk<'d, 'a, S, C, L> {
    /// Explicitly opt into a cross-round total catalog row (`total.parts`) and
    /// GET encoded byte (`total.bytes`) limit while reusing this walk's routes,
    /// cursors, per-round limits and rotation.
    ///
    /// Zero in either dimension is allowed: while routes remain pending,
    /// [`BudgetedRecoveryWalk::recheck_round`] performs no pool lock, catalog
    /// scan or GET and reports `budget_exhausted` until
    /// [`BudgetedRecoveryWalk::add_budget`] supplies allowance.
    pub fn with_budget(self, total: ArchiveBudget) -> BudgetedRecoveryWalk<'d, 'a, S, C, L> {
        let progress = RouteProgressTracker::new(&self.pending);
        BudgetedRecoveryWalk {
            walk: self,
            used: ArchiveBudget::default(),
            remaining: total,
            gets: RecoveryGetBudget::default(),
            progress,
        }
    }
}

impl<'d, 'a, S, C, L> BudgetedRecoveryWalk<'d, 'a, S, C, L> {
    /// Cumulative raw catalog rows and GET encoded bytes charged so far.
    pub fn used(&self) -> ArchiveBudget {
        self.used
    }

    /// Remaining cross-round row and GET encoded byte allowance.
    pub fn remaining(&self) -> ArchiveBudget {
        self.remaining
    }

    /// Current cumulative cross-round limit (`used + remaining`).
    pub fn limit(&self) -> ArchiveBudget {
        ArchiveBudget {
            parts: self.used.parts + self.remaining.parts,
            bytes: self.used.bytes + self.remaining.bytes,
        }
    }

    /// Whether any route still remains pending in this walk.
    pub fn more(&self) -> bool {
        !self.walk.pending.is_empty()
    }

    /// Whether pending routes remain and the remaining cross-round budget
    /// cannot make progress without [`Self::add_budget`] or [`Self::add_get_budget`].
    pub fn budget_exhausted(&self) -> bool {
        self.rows_exhausted() || self.gets_exhausted() || self.bytes_exhausted()
    }

    /// Smallest known encoded byte requirement when every pending route is
    /// currently blocked on a deferred part larger than `remaining().bytes`.
    pub fn min_needed_bytes(&self) -> Option<usize> {
        if self.walk.pending.is_empty() {
            return None;
        }
        let mut min_need = None;
        for route in &self.walk.pending {
            let need = route.blocked_min_bytes?;
            if need <= self.remaining.bytes {
                return None;
            }
            min_need = Some(min_need.map_or(need, |current: usize| current.min(need)));
        }
        min_need
    }

    /// Explicitly add rows and/or GET encoded bytes to the remaining
    /// cross-round budget. Zero in either dimension is allowed. Rejects
    /// arithmetic overflow atomically without changing the current budget.
    pub fn add_budget(&mut self, extra: ArchiveBudget) -> Result<()> {
        let parts = self
            .remaining
            .parts
            .checked_add(extra.parts)
            .ok_or(BUDGET_OVERFLOW)?;
        let bytes = self
            .remaining
            .bytes
            .checked_add(extra.bytes)
            .ok_or(BUDGET_OVERFLOW)?;
        let _ = self.used.parts.checked_add(parts).ok_or(BUDGET_OVERFLOW)?;
        let _ = self.used.bytes.checked_add(bytes).ok_or(BUDGET_OVERFLOW)?;
        self.remaining = ArchiveBudget { parts, bytes };
        Ok(())
    }

    /// Drop the cross-round budget wrapper and return the underlying walk at
    /// its current route cursors.
    pub fn into_walk(mut self) -> RecoveryWalk<'d, 'a, S, C, L> {
        for route in &mut self.walk.pending {
            route.blocked_min_bytes = None;
        }
        self.walk
    }

    pub(super) fn rows_exhausted(&self) -> bool {
        !self.walk.pending.is_empty() && self.remaining.parts == 0
    }

    pub(super) fn bytes_exhausted(&self) -> bool {
        !self.walk.pending.is_empty()
            && (self.remaining.bytes == 0
                || self.walk.pending.iter().all(|route| {
                    route
                        .blocked_min_bytes
                        .is_some_and(|need| need > self.remaining.bytes)
                }))
    }

    fn finish_round(&self, mut round: RecoveryRound) -> BudgetedRecoveryRound {
        round.more = !self.walk.pending.is_empty();
        let rows_exhausted = self.rows_exhausted();
        let bytes_exhausted = self.bytes_exhausted();
        let gets_exhausted = self.gets_exhausted();
        BudgetedRecoveryRound {
            round,
            used: self.used,
            remaining: self.remaining,
            charged_gets: self.charged_gets(),
            remaining_gets: self.remaining_gets(),
            budget_exhausted: rows_exhausted || bytes_exhausted || gets_exhausted,
            rows_exhausted,
            bytes_exhausted,
            gets_exhausted,
        }
    }
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> BudgetedRecoveryWalk<'_, '_, S, C, L> {
    /// Blocking. Advance at most one round bounded by the per-round
    /// `limit`, [`Self::remaining`] and [`Self::remaining_gets`]. Never
    /// marks a budget-short part as failed or skips past it, and performs no
    /// pool lock or I/O when the remaining cross-round budget cannot make
    /// progress.
    pub fn recheck_round(&mut self, limit: ArchiveBudget) -> Result<BudgetedRecoveryRound> {
        if limit.parts == 0 || limit.bytes == 0 {
            return Err(ContractError::InvalidArgument("empty cold recovery round"));
        }
        if self.walk.pending.is_empty() || self.remaining.parts == 0 || self.remaining.bytes == 0 {
            return Ok(self.finish_round(RecoveryRound::default()));
        }

        let mut round = RecoveryRound::default();
        let mut blocked = Vec::new();
        let mut deferred = Vec::new();
        let max_rows = limit.parts.min(self.remaining.parts);
        let max_bytes = limit.bytes.min(self.remaining.bytes);
        let full_bytes = limit.bytes.min(self.walk.driver.limit.bytes);
        let initial_len = self.walk.pending.len();

        for visited in 0..initial_len {
            let rows = max_rows - round.charged_rows;
            let bytes = max_bytes - round.charged_bytes;
            if rows == 0 || bytes == 0 || self.remaining_gets() == Some(0) {
                break;
            }
            let unvisited = initial_len - visited;
            let runnable = self
                .walk
                .pending
                .iter()
                .take(unvisited)
                .filter(|route| !route.is_byte_blocked(bytes, full_bytes))
                .count();
            if runnable == 0 {
                break;
            }
            let Some(mut route) = self.walk.pending.pop_front() else {
                break;
            };
            if route.is_byte_blocked(bytes, full_bytes) {
                blocked.push(route);
                continue;
            }
            let parts = rows.div_ceil(runnable).min(MAX_PROBES);
            route.blocked_min_bytes = None;
            let before = self.gets.charged;
            let page = self.walk.driver.recheck_page_budgeted(
                (route.tablet, route.scope),
                route.through_ms,
                ArchiveBudget { parts, bytes },
                full_bytes,
                &mut self.gets,
                route.cursor.as_ref(),
            );
            let turn = route.finish_budgeted(page, parts);
            self.progress
                .record_turn(&turn, route.blocked_min_bytes, self.gets.charged - before);
            round.charged_rows += turn.charged_rows;
            round.charged_bytes += turn.charged_bytes;
            if turn.deferred {
                deferred.push(route);
            } else if matches!(turn.more, Ok(true)) {
                self.walk.pending.push_back(route);
            }
            round.routes.push(turn);
        }

        for route in deferred.into_iter().rev() {
            self.walk.pending.push_front(route);
        }
        for route in blocked.into_iter().rev() {
            self.walk.pending.push_front(route);
        }
        self.used.parts += round.charged_rows;
        self.used.bytes += round.charged_bytes;
        self.remaining.parts -= round.charged_rows;
        self.remaining.bytes -= round.charged_bytes;
        Ok(self.finish_round(round))
    }
}

impl Pending {
    fn is_byte_blocked(&self, available_bytes: usize, full_bytes: usize) -> bool {
        self.blocked_min_bytes
            .is_some_and(|need| need > available_bytes && need <= full_bytes)
    }

    fn finish_budgeted(
        &mut self,
        page: Result<BudgetedRecoveryPage>,
        grant: usize,
    ) -> RecoveryTurn {
        let (page, deferred_bytes) = match page {
            Ok(BudgetedRecoveryPage {
                page,
                deferred_bytes,
            }) => (page, deferred_bytes),
            Err(error) => (
                RecoveryPage {
                    examined: grant,
                    charged_bytes: 0,
                    items: Vec::new(),
                    next: Err(error),
                },
                None,
            ),
        };
        let deferred = deferred_bytes.is_some() && page.next.is_ok();
        self.blocked_min_bytes = if deferred { deferred_bytes } else { None };
        let more = page.next.map(|next| {
            self.cursor = next;
            self.cursor.is_some()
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
