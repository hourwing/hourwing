// SPDX-License-Identifier: Apache-2.0

mod incremental;

use super::{ArchiveBudget, ArchiveCompletion, ArchiveRound, ArchiveScheduler, MAX_PENDING};
use crate::l1_part::cold::{ColdTier, PartObjects};
use crate::SharedPoolLock;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{Clock, ContractError, Result, ScopeId, TabletId};
use std::collections::{BTreeMap, BTreeSet};

/// One turn in registration order. Even a snapshot error belongs to this route.
#[derive(Debug)]
pub struct ArchiveRouteRound {
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    /// As for a single scheduler, except that `too_large` counts only files
    /// known to exceed the whole driver's byte limit or the tier's part limit.
    /// `more` refers only to this route. In incremental mode it can request
    /// another pass even after the last candidate in the current one.
    pub result: Result<ArchiveRound>,
    /// Files skipped under a smaller temporary allowance. They may still
    /// prove oversized when this route gets the full allowance.
    pub deferred: usize,
}

struct Route<'a, S, C, L, const INCREMENTAL: bool> {
    scheduler: ArchiveScheduler<'a, S, C, L, INCREMENTAL>,
    // After a partial-budget skip, finish the cursor's tail (if any) and
    // one complete pass at full allowance, one ordinary turn at a time.
    full_passes_due: u8,
}

/// Explicit background driver for a fixed list of caller-authorized
/// (tablet, scope) pairs on one pool and one shared tier. No additional
/// worker, timer, tenant discovery or write-path hook. Keep this instance
/// across turns and call [`Self::try_collect`] between scheduling attempts.
///
/// The shared budget covers encoded source bytes and jobs accepted by this
/// driver until collection, including queued jobs and unread replies. At
/// most one job per route and two in total (one worker and one queue slot)
/// are retained. Either zero disables admission for [`ArchiveRoutes::new`].
/// Incremental registration rejects zero limits. Each registered route
/// retains its own scan cursor and, by default, its last 128 successes.
/// Use [`ArchiveRoutes::new_incremental`] for a fixed record budget shared
/// across longer histories.
///
/// Direct submissions, other drivers, jobs left draining by a dropped
/// driver, readback buffers, the read cache and caller-held receipts are
/// outside this quota. Drain before replacing the driver and use it
/// exclusively for submissions to enforce a single budget. A stalled PUT
/// can delay the next job on the tier's single worker even after admission.
pub struct ArchiveRoutes<'a, S, C, L, const INCREMENTAL: bool = false> {
    routes: Vec<Route<'a, S, C, L, INCREMENTAL>>,
    next: usize,
    active: Vec<usize>,
    limit: ArchiveBudget,
}

pub(super) enum Retention {
    Uniform(u64),
    ByRoute(Vec<u64>),
}

impl Retention {
    // The scanner takes an inclusive bound. On underflow even i64::MIN
    // is retained.
    fn route_through_ms(&self, index: usize, now_ms: i64) -> Option<i64> {
        let age = match self {
            Self::Uniform(ms) => *ms,
            Self::ByRoute(ages) => ages[index],
        };
        now_ms
            .checked_sub_unsigned(age)
            .and_then(|cutoff| cutoff.checked_sub(1))
    }
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveRoutes<'_, S, C, L, true> {
    // Bind once to the immutable registration order. A busy turn can keep
    // the same index, so a second cursor over the supplied ages would drift.
    pub(super) fn route_retention(
        &self,
        retention_ms: &[((TabletId, ScopeId), u64)],
    ) -> Result<Retention> {
        const INVALID: ContractError = ContractError::InvalidArgument(
            "expected one positive cold archive retention per registered route",
        );
        if retention_ms.len() != self.routes.len() {
            return Err(INVALID);
        }
        let mut ages = BTreeMap::new();
        for &(key, ms) in retention_ms {
            if ms == 0 || ages.insert(key, ms).is_some() {
                return Err(INVALID);
            }
        }
        let mut ordered = Vec::with_capacity(self.routes.len());
        for route in &self.routes {
            let scheduler = &route.scheduler;
            let key = (scheduler.tablet, scheduler.scope);
            ordered.push(ages.remove(&key).ok_or(INVALID)?);
        }
        Ok(Retention::ByRoute(ordered))
    }

    pub(super) fn try_schedule_at(
        &mut self,
        now_ms: i64,
        retention: &Retention,
    ) -> Option<ArchiveRouteRound> {
        // Only the per-route mode can have an eligible neighbor on underflow.
        if let Some(through_ms) = retention.route_through_ms(self.next, now_ms) {
            return Some(self.try_schedule(through_ms));
        }
        if matches!(retention, Retention::ByRoute(_)) {
            self.next = self.following_index();
        }
        None
    }
}

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveRoutes<'a, S, C, L> {
    /// Preserve the supplied order. Registration never locks the pool or
    /// probes the catalog. Tablet availability is checked on its own turn.
    pub fn new(
        tier: &'a ColdTier<S>,
        pool: &'a L,
        authorized: &[(TabletId, ScopeId)],
        limit: ArchiveBudget,
    ) -> Result<Self> {
        Self::register(authorized, limit, |_, tablet, scope| {
            Ok(ArchiveScheduler::new(tier, pool, tablet, scope, limit))
        })
    }
}

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>, const INCREMENTAL: bool>
    ArchiveRoutes<'a, S, C, L, INCREMENTAL>
{
    fn register(
        authorized: &[(TabletId, ScopeId)],
        limit: ArchiveBudget,
        mut create: impl FnMut(
            usize,
            TabletId,
            ScopeId,
        ) -> Result<ArchiveScheduler<'a, S, C, L, INCREMENTAL>>,
    ) -> Result<Self> {
        if authorized.is_empty() {
            return Err(ContractError::InvalidArgument("empty cold archive routes"));
        }
        let mut seen = BTreeSet::new();
        for &(tablet, scope) in authorized {
            if !tablet.is_valid() || !seen.insert((tablet, scope)) {
                return Err(ContractError::InvalidArgument(
                    "invalid or duplicate cold archive route",
                ));
            }
        }
        let mut routes = Vec::with_capacity(authorized.len());
        for (index, &(tablet, scope)) in authorized.iter().enumerate() {
            let mut scheduler = create(index, tablet, scope)?;
            // No route owns a work slot until its turn.
            scheduler.limit = ArchiveBudget::default();
            routes.push(Route {
                scheduler,
                full_passes_due: 0,
            });
        }
        Ok(Self {
            routes,
            next: 0,
            active: Vec::new(),
            limit: ArchiveBudget {
                parts: limit.parts.min(MAX_PENDING),
                bytes: limit.bytes,
            },
        })
    }

    // Subtract from the ceiling instead of summing potentially large charges.
    // Fail closed before submission if either accounting invariant is broken.
    fn remaining(&self) -> Result<ArchiveBudget> {
        let mut left = self.limit;
        for &index in &self.active {
            let used = self.routes[index].scheduler.in_flight();
            let over_parts = ContractError::InvalidArgument("cold archive part budget exceeded");
            let over_bytes = ContractError::InvalidArgument("cold archive byte budget exceeded");
            left.parts = left.parts.checked_sub(used.parts).ok_or(over_parts)?;
            left.bytes = left.bytes.checked_sub(used.bytes).ok_or(over_bytes)?;
        }
        Ok(left)
    }

    /// Total reservations, including completed jobs awaiting collection.
    pub fn in_flight(&self) -> Result<ArchiveBudget> {
        let left = self.remaining()?;
        Ok(ArchiveBudget {
            parts: self.limit.parts - left.parts,
            bytes: self.limit.bytes - left.bytes,
        })
    }

    /// Probe at most one route, lending it at most one slot and only the
    /// remaining bytes. Never wait for the pool, queue, object I/O or replies.
    /// As in [`ArchiveScheduler::try_schedule`], the local metadata snapshot
    /// covers one tablet. Source files are probed only for the selected scope.
    ///
    /// A full budget preserves the next idle turn. An already active route
    /// yields its turn, as do empty, oversized and failed routes. In incremental
    /// mode an observed loss of visibility retires even a pending upload.
    /// A busy incremental scan can also yield at a pass boundary while waiting
    /// for a commit. Keep driving all routes and collect between attempts.
    /// After a temporary skip the route can hold its next turn until earlier
    /// charges drain so a stream of small jobs cannot starve a larger file.
    pub fn try_schedule(&mut self, through_ms: i64) -> ArchiveRouteRound {
        let index = self.next;
        let mut deferred = 0;
        let result = self.admit(through_ms, &mut deferred);
        let route = &self.routes[index].scheduler;
        ArchiveRouteRound {
            tablet_id: route.tablet,
            scope_id: route.scope,
            result,
            deferred,
        }
    }

    fn following_index(&self) -> usize {
        (self.next + 1) % self.routes.len()
    }

    fn admit(&mut self, through_ms: i64, deferred: &mut usize) -> Result<ArchiveRound> {
        if self.limit.parts == 0 || self.limit.bytes == 0 {
            return Ok(ArchiveRound::default());
        }
        let left = self.remaining()?;
        let index = self.next;
        let next = self.following_index();
        let route = &mut self.routes[index];
        let scheduler = &mut route.scheduler;
        let active = scheduler.in_flight().parts != 0;
        if INCREMENTAL && active {
            // The previous loan was reduced to the actual job. With no free
            // slot the single-route scan only reconciles visibility, even
            // when this driver is full. A later commit cannot revive the job.
            self.next = next;
            return scheduler.try_schedule(through_ms);
        }
        let partial = left.bytes < self.limit.bytes.min(scheduler.tier.max_part_bytes);
        let busy = || ArchiveRound {
            busy: true,
            more: INCREMENTAL,
            ..ArchiveRound::default()
        };
        if left.parts == 0 || left.bytes == 0 || (partial && route.full_passes_due != 0) {
            return Ok(busy());
        }
        if active {
            self.next = next;
            return Ok(busy());
        }

        // Only an idle scheduler gets a loan. Keep its cursor, retry and
        // receipt state intact, and retain only the actual charge afterwards.
        scheduler.limit = ArchiveBudget {
            parts: 1,
            bytes: left.bytes,
        };
        let result = scheduler.try_schedule(through_ms);
        scheduler.limit = scheduler.in_flight();
        if scheduler.limit.parts != 0 {
            self.active.push(index);
        }
        // Incremental scans can report busy at the end of a pass while
        // waiting for a commit. Yield on submission or when drained. With
        // another job outstanding, a busy first probe could also be our own
        // full queue. Give it the next chance before admitting a competitor.
        let at_end = scheduler.after.is_none();
        let yield_busy =
            INCREMENTAL && at_end && (scheduler.limit.parts != 0 || self.active.is_empty());
        if !matches!(&result, Ok(round) if round.busy) || yield_busy {
            self.next = next;
        }
        let mut round = result?;
        // In incremental mode `more` also covers pending, oversized and
        // failed files. Only the cursor tells us whether a tail remains.
        if partial && round.too_large != 0 {
            *deferred = std::mem::take(&mut round.too_large);
            route.full_passes_due = if at_end { 1 } else { 2 };
        } else if at_end && !round.busy {
            route.full_passes_due = route.full_passes_due.saturating_sub(1);
        }
        Ok(round)
    }

    /// Revalidate on the originating scheduler. Each completion's metadata
    /// identifies its tablet and scope even for failures and stale sources.
    /// A contended pool leaves the corresponding job charged.
    pub fn try_collect(&mut self) -> Vec<ArchiveCompletion> {
        let mut ready = Vec::new();
        let routes = &mut self.routes;
        self.active.retain(|&index| {
            let scheduler = &mut routes[index].scheduler;
            ready.extend(scheduler.try_collect());
            scheduler.in_flight().parts != 0
        });
        ready
    }
}
