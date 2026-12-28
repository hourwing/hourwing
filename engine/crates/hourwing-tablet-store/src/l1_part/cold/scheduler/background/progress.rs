// SPDX-License-Identifier: Apache-2.0

use super::super::{ArchiveBudget, ArchiveCompletion, ArchiveOutcome, ArchiveRouteRound};
use super::ArchiveEvent;
use hourwing_tablet_contract::{ScopeId, TabletId};
use parking_lot::Mutex;
use std::collections::BTreeMap;

/// Opt-in observer for one [`ArchiveRoutes::run_background`](super::ArchiveRoutes::run_background)
/// event stream. Allocate one fixed-size slot per distinct subscribed route.
/// No part metadata, error strings, object bodies or receipts are retained.
///
/// Before the first admission, create `let progress = ArchiveProgress::new(&authorized);`
/// with the same pairs as the driver (or a subset). Pass `progress.subscribe(report)`
/// in place of `report` and call [`Self::snapshot`] from the host. Keep observing
/// through shutdown. Manual submissions and rechecks are outside this stream.
pub struct ArchiveProgress {
    routes: BTreeMap<(TabletId, ScopeId), Mutex<ArchiveRouteProgress>>,
}

/// One coherent view as of the last event delivered for this route.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveRouteProgress {
    /// Accepted work awaiting a completion event, including unread replies.
    pub in_flight: ArchiveBudget,
    /// None until the first scheduling attempt. A completion never advances the scan.
    pub last_round: Option<ArchiveRoundProgress>,
    pub totals: ArchiveRouteTotals,
}

/// Observations from just the latest scheduling attempt.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveRoundProgress {
    pub queued: ArchiveBudget,
    pub busy: bool,
    pub more: bool,
    /// The route returned an error instead of a scan result.
    pub route_failed: bool,
    pub probe_failures: usize,
    pub deferred: usize,
    pub too_large: usize,
}

/// Saturating event counters since subscription. Repeated attempts on the
/// same part count again. None of these counters measure current backlog.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveRouteTotals {
    pub rounds: u64,
    pub busy_rounds: u64,
    pub queued: u64,
    pub queued_bytes: u64,
    /// Only verified receipts accepted by the scheduler after revalidation.
    pub verified: u64,
    pub verified_bytes: u64,
    pub stale: u64,
    /// Failed terminal replies, counted once per job even after backend retries.
    pub completion_failures: u64,
    /// Scheduling attempts that returned an error for the route.
    pub route_failures: u64,
    /// Individual local selection failures within successful scheduling attempts.
    pub probe_failures: u64,
    /// Skips under a temporarily reduced allowance.
    pub deferred: u64,
    /// Skips exceeding the full allowance or tier limit.
    pub too_large: u64,
}

impl ArchiveProgress {
    /// Unknown pairs never allocate slots. Duplicate pairs share a single slot.
    pub fn new(routes: &[(TabletId, ScopeId)]) -> Self {
        Self {
            routes: routes.iter().map(|&key| (key, Mutex::default())).collect(),
        }
    }

    /// Read one route without locking the pool or waiting for object I/O.
    /// Returns None for pairs outside this subscription.
    pub fn snapshot(&self, tablet: TabletId, scope: ScopeId) -> Option<ArchiveRouteProgress> {
        self.routes.get(&(tablet, scope)).map(|slot| *slot.lock())
    }

    /// Update the selected slot before forwarding every original event to
    /// the host, including events for unsubscribed routes. No lock is held
    /// across the callback, which may itself read a snapshot or request stop.
    pub fn subscribe<'a>(
        &'a self,
        mut report: impl FnMut(ArchiveEvent) + 'a,
    ) -> impl FnMut(ArchiveEvent) + 'a {
        move |event| {
            match &event {
                ArchiveEvent::Round(turn) => {
                    if let Some(slot) = self.routes.get(&(turn.tablet_id, turn.scope_id)) {
                        slot.lock().round(turn);
                    }
                }
                ArchiveEvent::Completion(done) => {
                    let key = (done.meta.tablet_id, done.meta.scope_id);
                    if let Some(slot) = self.routes.get(&key) {
                        slot.lock().complete(done);
                    }
                }
            }
            report(event);
        }
    }
}

impl ArchiveRouteProgress {
    /// The last turn found no remaining work at its cutoff. Even after the
    /// last receipt, wait for a clean scan. Later seals or replacements can
    /// change the answer. This never authorizes removal of a local source.
    pub fn last_scan_clean(&self) -> bool {
        self.in_flight.parts == 0 && self.last_round == Some(ArchiveRoundProgress::default())
    }

    fn round(&mut self, turn: &ArchiveRouteRound) {
        let totals = &mut self.totals;
        totals.rounds = totals.rounds.saturating_add(1);
        totals.deferred = totals.deferred.saturating_add(turn.deferred as u64);
        let mut scan = ArchiveRoundProgress {
            deferred: turn.deferred,
            ..ArchiveRoundProgress::default()
        };
        if let Ok(round) = &turn.result {
            scan.queued = round.queued;
            scan.busy = round.busy;
            scan.more = round.more;
            scan.probe_failures = round.failed;
            scan.too_large = round.too_large;
            totals.busy_rounds = totals.busy_rounds.saturating_add(u64::from(round.busy));
            totals.probe_failures = totals.probe_failures.saturating_add(round.failed as u64);
            totals.too_large = totals.too_large.saturating_add(round.too_large as u64);
            totals.queued = totals.queued.saturating_add(round.queued.parts as u64);
            totals.queued_bytes = totals
                .queued_bytes
                .saturating_add(round.queued.bytes as u64);
            // ArchiveRoutes lends at most one slot per route. Busy turns,
            // probe failures and route errors cannot release that charge.
            if round.queued.parts != 0 {
                self.in_flight = round.queued;
            }
        } else {
            scan.route_failed = true;
            totals.route_failures = totals.route_failures.saturating_add(1);
        }
        self.last_round = Some(scan);
    }

    fn complete(&mut self, done: &ArchiveCompletion) {
        self.in_flight = ArchiveBudget::default();
        let totals = &mut self.totals;
        match &done.outcome {
            ArchiveOutcome::Archived(part) => {
                totals.verified = totals.verified.saturating_add(1);
                totals.verified_bytes = totals.verified_bytes.saturating_add(part.bytes() as u64);
            }
            ArchiveOutcome::Stale => totals.stale = totals.stale.saturating_add(1),
            ArchiveOutcome::Failed(_) => {
                totals.completion_failures = totals.completion_failures.saturating_add(1);
            }
        }
    }
}
