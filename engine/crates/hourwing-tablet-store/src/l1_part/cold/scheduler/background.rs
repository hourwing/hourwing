// SPDX-License-Identifier: Apache-2.0

mod progress;
pub use progress::{
    ArchiveProgress, ArchiveRoundProgress, ArchiveRouteProgress, ArchiveRouteTotals,
};

use super::routes::Retention;
use super::{ArchiveCompletion, ArchiveRouteRound, ArchiveRoutes, PartObjects, SharedPoolLock};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{Clock, ContractError, Result, ScopeId, TabletId};
use parking_lot::{Condvar, Mutex};
use std::time::{Duration, Instant};

// The tier has no completion notifier shared across routes. While jobs are
// outstanding, collect promptly even when the next scan is minutes away.
const REPLY_POLL: Duration = Duration::from_millis(10);

/// A single-use stop signal for either background archive driver entry point.
#[derive(Default)]
pub struct ArchiveStop {
    requested: Mutex<bool>,
    wake: Condvar,
}

impl ArchiveStop {
    /// Wake the driver and close admission. May wait for a local scheduling
    /// turn already in progress. Joining the driver waits for object replies.
    pub fn request_stop(&self) {
        *self.requested.lock() = true;
        self.wake.notify_all();
    }
}

/// Owned events delivered outside the pool lock and the admission guard.
#[derive(Debug)]
pub enum ArchiveEvent {
    /// Includes route errors, local probe failures and budget deferrals.
    Round(ArchiveRouteRound),
    /// The original metadata and a verified receipt, failure or stale result.
    Completion(ArchiveCompletion),
}

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveRoutes<'_, S, C, L, true> {
    /// Create `let stop = ArchiveStop::default();` alongside the session from
    /// [`ArchiveRoutes::new_incremental`]. On a dedicated, scoped host thread
    /// call `routes.run_background(now_unix_ms, retention_ms, interval, &stop, report)`.
    /// Optionally wrap `report` with [`ArchiveProgress::subscribe`] to query
    /// per-route progress from the host while this call is running.
    /// Call [`ArchiveStop::request_stop`] from the host or callback, then join
    /// outside the pool lock. The driver reports all accepted jobs before
    /// shutdown. A stalled backend, unavailable pool or blocking callback can
    /// delay shutdown.
    ///
    /// Try one route immediately and then one per nonzero interval, even after
    /// idle, busy or failed turns. Use Unix data time in milliseconds, separate
    /// from the pool's monotonic clock. As in local retention, only whole
    /// windows ending strictly before `now_unix_ms() - retention_ms` qualify.
    /// This positive archive age is independent of local deletion policy.
    /// Keep the originals. The driver changes no catalog or write path.
    /// For different ages see [`Self::run_background_with_route_retention`].
    pub fn run_background(
        &mut self,
        now_unix_ms: impl FnMut() -> i64,
        retention_ms: u64,
        interval: Duration,
        stop: &ArchiveStop,
        report: impl FnMut(ArchiveEvent),
    ) -> Result<()> {
        self.drive_background(
            now_unix_ms,
            Retention::Uniform(retention_ms),
            interval,
            stop,
            report,
        )
    }

    /// Run [`Self::run_background`] with one positive archive age in
    /// milliseconds per authorized `(tablet, scope)`. Supply the pairs in
    /// any order, e.g. `&[(route_a, 10_000), (route_b, 60_000)]`. Missing,
    /// duplicate or unregistered routes and zero ages fail before any clock
    /// call, collection or admission.
    ///
    /// On each turn only windows ending strictly before that route's
    /// `now_unix_ms() - age_ms` qualify. If no timestamp can be old enough,
    /// yield to the next route without scanning or reporting a round.
    /// All routes share the session's existing budget, rotation and stop drain.
    pub fn run_background_with_route_retention(
        &mut self,
        now_unix_ms: impl FnMut() -> i64,
        retention_ms: &[((TabletId, ScopeId), u64)],
        interval: Duration,
        stop: &ArchiveStop,
        report: impl FnMut(ArchiveEvent),
    ) -> Result<()> {
        let retention = self.route_retention(retention_ms)?;
        self.drive_background(now_unix_ms, retention, interval, stop, report)
    }

    fn drive_background(
        &mut self,
        mut now_unix_ms: impl FnMut() -> i64,
        retention: Retention,
        interval: Duration,
        stop: &ArchiveStop,
        mut report: impl FnMut(ArchiveEvent),
    ) -> Result<()> {
        if matches!(retention, Retention::Uniform(0)) || interval.is_zero() {
            return Err(ContractError::InvalidArgument(
                "cold archive retention and interval must be positive",
            ));
        }
        let mut until_turn = Duration::ZERO;
        loop {
            let pending = self.in_flight()?.parts != 0;
            let mut stopped = stop.requested.lock();
            let wait = if *stopped {
                if !pending {
                    return Ok(());
                }
                REPLY_POLL
            } else if pending {
                until_turn.min(REPLY_POLL)
            } else {
                until_turn
            };
            if !wait.is_zero() {
                let start = Instant::now();
                stop.wake.wait_for(&mut stopped, wait);
                until_turn = until_turn.saturating_sub(start.elapsed());
            }
            drop(stopped);

            for done in self.try_collect() {
                report(ArchiveEvent::Completion(done));
            }
            if !until_turn.is_zero() || *stop.requested.lock() {
                continue;
            }
            until_turn = interval;
            let now_ms = now_unix_ms();
            // Serialize admission with stop, including a stop during the clock
            // callback. Never hold this guard while waiting for object I/O.
            let stopped = stop.requested.lock();
            if *stopped {
                continue;
            }
            let turn = self.try_schedule_at(now_ms, &retention);
            drop(stopped);
            if let Some(turn) = turn {
                report(ArchiveEvent::Round(turn));
            }
        }
    }
}
