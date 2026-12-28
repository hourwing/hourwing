// SPDX-License-Identifier: Apache-2.0

use super::budget::BudgetedRecoveryWalk;
use super::{ArchiveBudget, Pending, RecoveryTurn, ScopeId, TabletId};
use crate::l1_part::cold::ArchiveOutcome;
use std::collections::{BTreeMap, VecDeque};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RouteState {
    Pending,
    CatalogDone,
    RouteFailed,
}

#[derive(Clone, Copy, Debug)]
struct RouteRecord {
    tablet_id: TabletId,
    scope_id: ScopeId,
    through_ms: i64,
    turns: usize,
    charged_rows: usize,
    charged_bytes: usize,
    charged_gets: usize,
    verified: usize,
    verified_bytes: usize,
    failed: usize,
    stale: usize,
    deferred: usize,
    blocked_min_bytes: Option<usize>,
    state: RouteState,
}

impl RouteRecord {
    fn snapshot(&self, remaining: ArchiveBudget, gets_exhausted: bool) -> RecoveryRouteProgress {
        let gets_exhausted = self.state == RouteState::Pending && gets_exhausted;
        let (waiting_budget, rows_exhausted, bytes_exhausted, min_needed_bytes) = match self.state {
            RouteState::Pending => {
                let rows = remaining.parts == 0;
                let need = self
                    .blocked_min_bytes
                    .filter(|&need| need > remaining.bytes);
                let bytes = remaining.bytes == 0 || need.is_some();
                (rows || bytes || gets_exhausted, rows, bytes, need)
            }
            RouteState::CatalogDone | RouteState::RouteFailed => (false, false, false, None),
        };
        RecoveryRouteProgress {
            tablet_id: self.tablet_id,
            scope_id: self.scope_id,
            through_ms: self.through_ms,
            turns: self.turns,
            charged_rows: self.charged_rows,
            charged_bytes: self.charged_bytes,
            charged_gets: self.charged_gets,
            verified: self.verified,
            verified_bytes: self.verified_bytes,
            failed: self.failed,
            stale: self.stale,
            deferred: self.deferred,
            waiting_budget,
            rows_exhausted,
            bytes_exhausted,
            gets_exhausted,
            min_needed_bytes,
            catalog_done: self.state == RouteState::CatalogDone,
            route_failed: self.state == RouteState::RouteFailed,
        }
    }
}

pub(super) struct RouteProgressTracker {
    routes: Vec<RouteRecord>,
    by_route: BTreeMap<(TabletId, ScopeId), usize>,
}

impl RouteProgressTracker {
    pub(super) fn new(pending: &VecDeque<Pending>) -> Self {
        let mut routes = Vec::with_capacity(pending.len());
        let mut by_route = BTreeMap::new();
        for route in pending {
            let index = routes.len();
            by_route.insert((route.tablet, route.scope), index);
            routes.push(RouteRecord {
                tablet_id: route.tablet,
                scope_id: route.scope,
                through_ms: route.through_ms,
                turns: 0,
                charged_rows: 0,
                charged_bytes: 0,
                charged_gets: 0,
                verified: 0,
                verified_bytes: 0,
                failed: 0,
                stale: 0,
                deferred: 0,
                blocked_min_bytes: route.blocked_min_bytes,
                state: RouteState::Pending,
            });
        }
        Self { routes, by_route }
    }

    pub(super) fn record_turn(
        &mut self,
        turn: &RecoveryTurn,
        blocked_min_bytes: Option<usize>,
        charged_gets: usize,
    ) {
        let Some(&index) = self.by_route.get(&(turn.tablet_id, turn.scope_id)) else {
            return;
        };
        let record = &mut self.routes[index];
        record.turns = record.turns.saturating_add(1);
        record.charged_rows = record.charged_rows.saturating_add(turn.charged_rows);
        record.charged_bytes = record.charged_bytes.saturating_add(turn.charged_bytes);
        record.charged_gets = record.charged_gets.saturating_add(charged_gets);
        for item in &turn.items {
            match &item.outcome {
                ArchiveOutcome::Archived(part) => {
                    record.verified = record.verified.saturating_add(1);
                    record.verified_bytes = record.verified_bytes.saturating_add(part.bytes());
                }
                ArchiveOutcome::Failed(_) => {
                    record.failed = record.failed.saturating_add(1);
                }
                ArchiveOutcome::Stale => {
                    record.stale = record.stale.saturating_add(1);
                }
            }
        }
        if turn.deferred {
            record.deferred = record.deferred.saturating_add(1);
        }
        match &turn.more {
            Ok(true) => {
                record.state = RouteState::Pending;
                record.blocked_min_bytes = blocked_min_bytes;
            }
            Ok(false) => {
                record.state = RouteState::CatalogDone;
                record.blocked_min_bytes = None;
            }
            Err(_) => {
                record.state = RouteState::RouteFailed;
                record.blocked_min_bytes = None;
            }
        }
    }

    fn route_snapshot(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        remaining: ArchiveBudget,
        gets_exhausted: bool,
    ) -> Option<RecoveryRouteProgress> {
        let &index = self.by_route.get(&(tablet, scope))?;
        Some(self.routes[index].snapshot(remaining, gets_exhausted))
    }

    fn snapshots(
        &self,
        remaining: ArchiveBudget,
        gets_exhausted: bool,
    ) -> Vec<RecoveryRouteProgress> {
        self.routes
            .iter()
            .map(|record| record.snapshot(remaining, gets_exhausted))
            .collect()
    }
}

/// Fixed-size cumulative progress snapshot for one registered and participating
/// `(tablet_id, scope_id)` in a [`BudgetedRecoveryWalk`].
///
/// Tracks only counters and walk status for this walk instance; retains no
/// receipts, part metadata, error strings or object bodies.
///
/// Reaching [`Self::catalog_done`] means only that this route's catalog walk up
/// to `through_ms` ended without a route error. It does not mean every expired
/// part was recovered: inspect [`Self::failed`], [`Self::stale`] and
/// [`Self::has_failures`], and note that later seals or object changes are
/// outside this snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryRouteProgress {
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub through_ms: i64,
    /// Number of rounds in which this route was actually visited.
    /// Skipped, budget-stalled and post-completion rounds do not increment this.
    pub turns: usize,
    /// Cumulative raw catalog rows examined, including filtered, deferred and
    /// conservatively charged selection-error rows.
    pub charged_rows: usize,
    /// Cumulative GET encoded bytes debited against the walk budget, including
    /// failed or stale probes and conservative pre-GET record-limit charges.
    pub charged_bytes: usize,
    /// Cumulative GET slots charged to this route, including downstream
    /// admission failures that did not reach the object store.
    pub charged_gets: usize,
    /// Cumulative parts with verified `ArchiveOutcome::Archived` receipts.
    pub verified: usize,
    /// Cumulative encoded bytes across verified `ArchiveOutcome::Archived`
    /// receipts.
    pub verified_bytes: usize,
    /// Cumulative parts with `ArchiveOutcome::Failed` outcomes.
    /// Cross-round byte-budget deferrals are not counted as failures.
    pub failed: usize,
    /// Cumulative parts with `ArchiveOutcome::Stale` outcomes.
    pub stale: usize,
    /// Number of visited turns that deferred a part due to byte allowance.
    pub deferred: usize,
    /// True while this route is still pending and currently cannot advance
    /// under the walk's remaining cross-round allowances.
    pub waiting_budget: bool,
    /// True while this route is still pending and the walk's remaining row
    /// allowance is zero.
    pub rows_exhausted: bool,
    /// True while this route is still pending and either the walk's remaining
    /// byte allowance is zero or this route's deferred part exceeds remaining
    /// bytes.
    pub bytes_exhausted: bool,
    /// True while this route is pending and the shared GET limit is exhausted.
    pub gets_exhausted: bool,
    /// Known encoded byte size of this route's deferred part when it currently
    /// exceeds the walk's remaining cross-round byte allowance.
    pub min_needed_bytes: Option<usize>,
    /// True once this route's catalog walk ended with `Ok(false)`.
    /// Never means all parts were recovered; check `failed` and `stale`.
    pub catalog_done: bool,
    /// True once this route retired on a route-level error before finishing
    /// its catalog walk.
    pub route_failed: bool,
}

impl RecoveryRouteProgress {
    /// True while this route still has a pending cursor in the walk (either
    /// runnable or waiting for additional budget).
    pub fn is_pending(&self) -> bool {
        !self.catalog_done && !self.route_failed
    }

    /// True if this route is pending and currently waiting for cross-round
    /// budget replenishment.
    pub fn is_waiting_budget(&self) -> bool {
        self.waiting_budget
    }

    /// True once this route's catalog walk ended with `Ok(false)`.
    /// Does not imply all parts were recovered; inspect [`Self::unconfirmed`].
    pub fn is_catalog_done(&self) -> bool {
        self.catalog_done
    }

    /// True once this route retired on a route-level error.
    pub fn is_route_failed(&self) -> bool {
        self.route_failed
    }

    /// Cumulative unconfirmed item outcomes (`failed + stale`).
    pub fn unconfirmed(&self) -> usize {
        self.failed.saturating_add(self.stale)
    }

    /// True if this route retired on a route error or observed any `Failed` or
    /// `Stale` item. Budget deferrals do not count as failures.
    pub fn has_failures(&self) -> bool {
        self.route_failed || self.failed != 0 || self.stale != 0
    }

    /// True only when this route finished its catalog walk (`catalog_done`)
    /// with zero route errors, zero failed items and zero stale items.
    /// Reflects only this walk's catalog snapshot and cutoff, never later
    /// seals or permission to delete local originals.
    pub fn catalog_walk_clean(&self) -> bool {
        self.catalog_done && !self.has_failures()
    }
}

/// Point-in-time summary of a [`BudgetedRecoveryWalk`] and all participating
/// routes in registration order. Retains no receipts, part metadata, error
/// strings or object bodies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BudgetedRecoveryProgress {
    pub used: ArchiveBudget,
    pub remaining: ArchiveBudget,
    pub limit: ArchiveBudget,
    /// Cumulative GET slots charged, an upper bound on actual GET attempts.
    pub charged_gets: usize,
    /// Remaining GET slots across all routes, or `None` without a GET limit.
    pub remaining_gets: Option<usize>,
    pub more: bool,
    pub budget_exhausted: bool,
    pub rows_exhausted: bool,
    pub bytes_exhausted: bool,
    pub gets_exhausted: bool,
    pub min_needed_bytes: Option<usize>,
    /// Participating routes in registration order. Never includes
    /// non-participating or unregistered routes.
    pub routes: Vec<RecoveryRouteProgress>,
}

impl BudgetedRecoveryProgress {
    /// Look up one participating route in this snapshot. Returns `None` for
    /// non-participating or unregistered routes.
    pub fn route(&self, tablet: TabletId, scope: ScopeId) -> Option<RecoveryRouteProgress> {
        self.routes
            .iter()
            .copied()
            .find(|route| (route.tablet_id, route.scope_id) == (tablet, scope))
    }

    /// True once no participating route remains pending in the walk.
    /// Does not imply every route finished its catalog walk or recovered all
    /// parts; a route may have retired on an error or finished with failures.
    pub fn is_complete(&self) -> bool {
        !self.more
    }

    /// True once every participating route finished its catalog walk with
    /// `Ok(false)` (none remain pending and none retired on a route error).
    /// Still does not imply zero failed or stale items.
    pub fn all_catalog_done(&self) -> bool {
        self.routes
            .iter()
            .all(RecoveryRouteProgress::is_catalog_done)
    }

    /// True if any participating route retired on a route error or observed
    /// any `Failed` or `Stale` item. Budget deferrals do not count as failures.
    pub fn has_failures(&self) -> bool {
        self.routes.iter().any(RecoveryRouteProgress::has_failures)
    }

    /// True only when every participating route finished its catalog walk with
    /// zero route errors, zero failed items and zero stale items. Reflects only
    /// this walk's catalog snapshots and cutoffs, never later seals or
    /// permission to remove local originals.
    pub fn all_catalog_walks_clean(&self) -> bool {
        self.routes
            .iter()
            .all(RecoveryRouteProgress::catalog_walk_clean)
    }

    /// Cumulative verified `ArchiveOutcome::Archived` receipts across all
    /// participating routes.
    pub fn verified(&self) -> usize {
        self.routes
            .iter()
            .fold(0usize, |acc, route| acc.saturating_add(route.verified))
    }

    /// Cumulative encoded bytes across verified `ArchiveOutcome::Archived`
    /// receipts across all participating routes.
    pub fn verified_bytes(&self) -> usize {
        self.routes.iter().fold(0usize, |acc, route| {
            acc.saturating_add(route.verified_bytes)
        })
    }

    /// Cumulative `ArchiveOutcome::Failed` items across all participating routes.
    pub fn failed(&self) -> usize {
        self.routes
            .iter()
            .fold(0usize, |acc, route| acc.saturating_add(route.failed))
    }

    /// Cumulative `ArchiveOutcome::Stale` items across all participating routes.
    pub fn stale(&self) -> usize {
        self.routes
            .iter()
            .fold(0usize, |acc, route| acc.saturating_add(route.stale))
    }

    /// Cumulative unconfirmed items (`failed + stale`) across all participating
    /// routes.
    pub fn unconfirmed(&self) -> usize {
        self.failed().saturating_add(self.stale())
    }

    /// Cumulative deferred turns across all participating routes.
    pub fn deferred(&self) -> usize {
        self.routes
            .iter()
            .fold(0usize, |acc, route| acc.saturating_add(route.deferred))
    }
}

impl<S, C, L> BudgetedRecoveryWalk<'_, '_, S, C, L> {
    /// Read bounded cumulative progress for one registered and participating
    /// route in this walk. Returns `None` for unregistered routes and for
    /// registered routes not participating in this walk (including routes
    /// omitted by cutoff underflow). Performs no pool lock or I/O and retains
    /// no receipts, part metadata, error strings or object bodies.
    pub fn route_progress(
        &self,
        tablet: TabletId,
        scope: ScopeId,
    ) -> Option<RecoveryRouteProgress> {
        self.progress
            .route_snapshot(tablet, scope, self.remaining, self.gets_exhausted())
    }

    /// Read a coherent walk-wide and per-route progress snapshot for all
    /// participating routes in registration order. Never includes
    /// non-participating or unregistered routes, and performs no pool lock or
    /// I/O.
    ///
    /// Ending the walk (`is_complete()` or `all_catalog_done()`) does not mean
    /// all expired parts were recovered: inspect per-route `failed`, `stale`,
    /// `route_failed` and `has_failures()`.
    pub fn progress(&self) -> BudgetedRecoveryProgress {
        let gets_exhausted = self.gets_exhausted();
        BudgetedRecoveryProgress {
            used: self.used,
            remaining: self.remaining,
            limit: self.limit(),
            charged_gets: self.charged_gets(),
            remaining_gets: self.remaining_gets(),
            more: self.more(),
            budget_exhausted: self.budget_exhausted(),
            rows_exhausted: self.rows_exhausted(),
            bytes_exhausted: self.bytes_exhausted(),
            gets_exhausted,
            min_needed_bytes: self.min_needed_bytes(),
            routes: self.progress.snapshots(self.remaining, gets_exhausted),
        }
    }
}
