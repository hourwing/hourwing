// SPDX-License-Identifier: Apache-2.0
//! Process-local, opt-in V2 observations. Never hold the observation lock across
//! session or queue access, I/O, RPC or formatting.

use super::super::write::BackupFreezeReceipt;
use super::{BackupFreezeOwner, ClusterRuntime, CoordinatorJobOutcome, ProductRuntime};
use parking_lot::Mutex;
use std::fmt::Write as _;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

static ENABLED: LazyLock<bool> = LazyLock::new(|| {
    matches!(
        std::env::var("HOURWING_BACKUP_V2_METRICS").as_deref(),
        Ok("1")
    )
});

#[derive(Clone)]
pub(super) struct BackupMetrics(Option<Arc<Mutex<Observations>>>);

impl Default for BackupMetrics {
    fn default() -> Self {
        Self((*ENABLED).then(Default::default))
    }
}

// The primary queue owns exactly one reservation. Keep its bounded owner only for
// matching a successful release (AbortV2 need not supply a generation).
struct LocalLease {
    owner: BackupFreezeOwner,
    deadline: Instant,
    frozen_at: Option<Instant>,
}

#[derive(Default)]
struct Observations {
    generation: u64,
    lease: Option<LocalLease>,
    values: Snapshot,
}

#[derive(Clone, Copy, Default)]
struct Snapshot {
    frozen: bool,
    freezes: u64,
    expirations: u64,
    last_local_freeze: Option<Duration>,
    attempts: u64,
    starting: u64,
    pending: u64,
    completed: u64,
    failed: u64,
    evicted: u64,
    last_success: Option<bool>,
    last_coordinator_freeze: Option<Duration>,
}

impl Observations {
    fn end_local(&mut self, now: Instant) {
        let Some(lease) = self.lease.take() else {
            return;
        };
        let Some(start) = lease.frozen_at else {
            return;
        };
        self.values.frozen = false;
        self.values.last_local_freeze =
            Some(now.min(lease.deadline).saturating_duration_since(start));
        if now >= lease.deadline {
            self.values.expirations += 1;
        }
    }

    fn snapshot(&mut self, now: Instant) -> Snapshot {
        // The queue expires lazily, even without ReleaseV2 (e.g. a lost coordinator).
        // Consume only our observation. A queue verification here would retire owners
        // and wake writers as a side effect of scraping.
        if self.values.frozen && self.lease.as_ref().is_some_and(|l| now >= l.deadline) {
            self.end_local(now);
        }
        self.values
    }
}

impl BackupMetrics {
    fn handle(product: &ProductRuntime) -> Self {
        if !*ENABLED {
            return Self(None);
        }
        product.backup_v2.lock().metrics.clone()
    }

    pub(super) fn reserved(
        &self,
        owner: &BackupFreezeOwner,
        receipt: &BackupFreezeReceipt,
        reserved_at: Instant,
    ) {
        let Some(inner) = &self.0 else { return };
        let mut state = inner.lock();
        if receipt.generation <= state.generation {
            return; // Replays never renew a lease or reopen an ended generation.
        }
        state.end_local(reserved_at);
        state.generation = receipt.generation;
        state.lease = Some(LocalLease {
            owner: owner.clone(),
            // Anchor the receipt at admission, before the warm-up checkpoint.
            deadline: reserved_at + Duration::from_millis(receipt.remaining_ms),
            frozen_at: None,
        });
    }

    pub(super) fn frozen(&self, receipt: &BackupFreezeReceipt, now: Instant) {
        let Some(inner) = &self.0 else { return };
        let mut state = inner.lock();
        if receipt.generation != state.generation {
            return;
        }
        let Some(lease) = &mut state.lease else {
            return;
        };
        if lease.frozen_at.is_some() {
            return;
        }
        // Only a successful post-drain write receipt confirms a local freeze. Both
        // receipts have millisecond precision. Neither can extend the original lease.
        lease.frozen_at = Some(now);
        lease.deadline = lease
            .deadline
            .min(now + Duration::from_millis(receipt.remaining_ms));
        state.values.freezes += 1;
        state.values.frozen = true;
    }

    pub(super) fn released(&self, owner: &BackupFreezeOwner, now: Instant) {
        let Some(inner) = &self.0 else { return };
        let mut state = inner.lock();
        if state.lease.as_ref().is_some_and(|l| l.owner == *owner) {
            state.end_local(now);
        }
    }
}

pub(super) fn record_release(product: &ProductRuntime, owner: &BackupFreezeOwner, now: Instant) {
    BackupMetrics::handle(product).released(owner, now);
}

/// One token per locally coordinated cut, moved from the synchronous call into its
/// retained job. A disconnected HTTP caller does not own the token.
pub(super) struct CoordinatorAttempt {
    metrics: BackupMetrics,
    pending: bool,
}

impl CoordinatorAttempt {
    pub(super) fn start(product: &ProductRuntime) -> Self {
        Self::begin(BackupMetrics::handle(product))
    }

    fn begin(metrics: BackupMetrics) -> Self {
        if let Some(inner) = &metrics.0 {
            let mut state = inner.lock();
            state.values.attempts += 1;
            state.values.starting += 1;
        }
        Self {
            metrics,
            pending: false,
        }
    }

    pub(super) fn released(&self, freeze_ms: u64) {
        if let Some(inner) = &self.metrics.0 {
            inner.lock().values.last_coordinator_freeze = Some(Duration::from_millis(freeze_ms));
        }
    }

    pub(super) fn pending(mut self) -> Self {
        if let Some(inner) = &self.metrics.0 {
            let mut state = inner.lock();
            state.values.starting -= 1;
            state.values.pending += 1;
        }
        self.pending = true;
        self
    }

    pub(super) fn observe(&mut self, outcome: &CoordinatorJobOutcome) {
        match outcome {
            CoordinatorJobOutcome::Pending => {}
            CoordinatorJobOutcome::Complete(_) => self.finish(Some(true)),
            CoordinatorJobOutcome::Failed(_) => self.finish(Some(false)),
        }
    }

    fn finish(&mut self, success: Option<bool>) {
        // Concurrent status RPCs may already be in flight when another poll finishes.
        let Some(inner) = self.metrics.0.take() else {
            return;
        };
        let mut state = inner.lock();
        let values = &mut state.values;
        if self.pending {
            values.pending -= 1;
        } else {
            values.starting -= 1;
        }
        match success {
            Some(true) => values.completed += 1,
            Some(false) => values.failed += 1,
            None => {
                values.evicted += 1;
                return;
            }
        }
        values.last_success = success;
    }
}

impl Drop for CoordinatorAttempt {
    fn drop(&mut self) {
        // Before registration every exit is an error. Losing a retained pending
        // job to pruning says nothing about its eventual result on other nodes.
        self.finish((!self.pending).then_some(false));
    }
}

impl ClusterRuntime {
    pub(crate) fn append_backup_v2_metrics(&self, out: &mut String) {
        if *ENABLED && self.node_role().has_storage() {
            if let Some(values) = self.backup_v2_snapshot() {
                values.append(out);
            }
        }
    }

    fn backup_v2_snapshot(&self) -> Option<Snapshot> {
        // Skip a contended scrape instead of waiting behind payload or receipt work.
        let product = self.product.as_ref()?;
        let inner = product.backup_v2.try_lock()?.metrics.0.clone()?;
        let mut state = inner.try_lock()?;
        Some(state.snapshot(Instant::now()))
    }
}

impl Snapshot {
    fn append(&self, out: &mut String) {
        for (name, value) in [
            ("local_freezes", self.freezes),
            ("local_freeze_expirations", self.expirations),
            ("coordinator_attempts", self.attempts),
            ("coordinator_completed", self.completed),
            ("coordinator_failed", self.failed),
            ("coordinator_pending_evictions", self.evicted),
        ] {
            let _ = writeln!(out, "# TYPE hourwing_backup_v2_{name}_total counter");
            let _ = writeln!(out, "hourwing_backup_v2_{name}_total {value}");
        }
        for (name, help, value) in [
            (
                "local_frozen",
                "Local primary writes confirmed drained and freeze lease still active.",
                u8::from(self.frozen) as f64,
            ),
            (
                "local_last_freeze_seconds",
                "Last local post-drain freeze through release or lease expiry.",
                self.last_local_freeze.map_or(f64::NAN, |d| d.as_secs_f64()),
            ),
            (
                "coordinator_starting",
                "Cuts initiated here before asynchronous finalization.",
                self.starting as f64,
            ),
            (
                "coordinator_pending",
                "Retained cuts awaiting an observed finalization result here.",
                self.pending as f64,
            ),
            (
                "coordinator_last_freeze_seconds",
                "Last verified barrier start through release, before finalization.",
                self.last_coordinator_freeze
                    .map_or(f64::NAN, |d| d.as_secs_f64()),
            ),
            (
                "coordinator_last_cut_success",
                "Last terminal cut observed here (1 complete, 0 failed).",
                self.last_success.map_or(f64::NAN, |v| u8::from(v) as f64),
            ),
        ] {
            let _ = writeln!(out, "# HELP hourwing_backup_v2_{name} {help}");
            let _ = writeln!(out, "# TYPE hourwing_backup_v2_{name} gauge");
            let _ = writeln!(out, "hourwing_backup_v2_{name} {value}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::product::write::BackupFreezePhase;

    fn enabled() -> BackupMetrics {
        BackupMetrics(Some(Default::default()))
    }

    fn snapshot(metrics: &BackupMetrics, now: Instant) -> Snapshot {
        metrics.0.as_ref().expect("enabled").lock().snapshot(now)
    }

    fn owner() -> BackupFreezeOwner {
        BackupFreezeOwner {
            cut_id: "nightly".into(),
            attempt: "a".repeat(32),
            nonce: "b".repeat(32),
        }
    }

    fn receipt(
        generation: u64,
        phase: BackupFreezePhase,
        remaining_ms: u64,
    ) -> BackupFreezeReceipt {
        BackupFreezeReceipt {
            generation,
            phase,
            remaining_ms,
        }
    }

    #[test]
    fn reserve_is_not_frozen_and_abort_or_release_only_ends_the_matching_freeze_once() {
        use BackupFreezePhase::{Frozen, Reserved};
        let metrics = enabled();
        let t = Instant::now();
        let at = |ms| t + Duration::from_millis(ms);
        let owner = owner();
        metrics.reserved(&owner, &receipt(1, Reserved, 500), t);
        assert!(!snapshot(&metrics, t).frozen);
        metrics.released(&owner, at(10));
        metrics.frozen(&receipt(1, Frozen, 480), at(20));
        assert_eq!(snapshot(&metrics, at(20)).freezes, 0);

        metrics.reserved(&owner, &receipt(2, Reserved, 500), at(50));
        metrics.frozen(&receipt(2, Frozen, 450), at(100));
        metrics.frozen(&receipt(2, Frozen, 430), at(120));
        let mut other = owner.clone();
        other.nonce = "c".repeat(32);
        metrics.released(&other, at(150));
        assert!(snapshot(&metrics, at(155)).frozen);
        metrics.released(&owner, at(180));
        metrics.released(&owner, at(230));
        let data = snapshot(&metrics, at(600));
        assert!(!data.frozen);
        assert_eq!((data.freezes, data.expirations), (1, 0));
        assert_eq!(data.last_local_freeze, Some(Duration::from_millis(80)));
        assert_eq!(data.attempts, 0);
    }

    #[test]
    fn expiry_is_bounded_by_the_original_lease_even_without_a_release_or_timely_scrape() {
        use BackupFreezePhase::{Frozen, Reserved};
        let metrics = enabled();
        let t = Instant::now();
        let at = |ms| t + Duration::from_millis(ms);
        let owner = owner();
        metrics.reserved(&owner, &receipt(1, Reserved, 500), t);
        metrics.frozen(&receipt(1, Frozen, 400), at(100));
        metrics.reserved(&owner, &receipt(1, Reserved, 500), at(200));
        metrics.frozen(&receipt(1, Frozen, 500), at(200));
        assert!(snapshot(&metrics, at(499)).frozen);
        for now in [at(500), at(800), at(1_000)] {
            let data = snapshot(&metrics, now);
            assert!(!data.frozen);
            assert_eq!((data.freezes, data.expirations), (1, 1));
            assert_eq!(data.last_local_freeze, Some(Duration::from_millis(400)));
            assert_eq!((data.completed, data.failed), (0, 0));
        }
        metrics.released(&owner, at(1_100));
        metrics.reserved(&owner, &receipt(2, Reserved, 500), at(1_200));
        metrics.frozen(&receipt(2, Frozen, 300), at(1_400));
        // A later owner may arrive before the next scrape.
        metrics.reserved(&owner, &receipt(3, Reserved, 500), at(2_000));
        metrics.frozen(&receipt(2, Frozen, 200), at(2_100));
        let data = snapshot(&metrics, at(2_600));
        assert!(!data.frozen);
        assert_eq!((data.freezes, data.expirations), (2, 2));
        assert_eq!(data.last_local_freeze, Some(Duration::from_millis(300)));
    }

    #[test]
    fn early_failure_pending_eviction_and_late_status_replies_have_distinct_outcomes() {
        let metrics = enabled();
        let read = || snapshot(&metrics, Instant::now());
        let start = || CoordinatorAttempt::begin(metrics.clone());
        let first = start();
        assert_eq!((read().starting, read().failed), (1, 0));
        drop(first);
        assert_eq!((read().starting, read().failed), (0, 1));
        assert_eq!(read().last_success, Some(false));
        assert_eq!(read().last_coordinator_freeze, None);

        let second = start();
        second.released(125);
        let mut job = second.pending();
        let mut other = start().pending();
        job.observe(&CoordinatorJobOutcome::Pending);
        assert_eq!((read().starting, read().pending), (0, 2));
        other.observe(&CoordinatorJobOutcome::Failed("unreachable".into()));
        other.observe(&CoordinatorJobOutcome::Failed("replayed".into()));
        drop(other);
        assert_eq!((read().pending, read().failed), (1, 2));
        job.finish(Some(true));
        job.observe(&CoordinatorJobOutcome::Failed("late failure".into()));
        drop(job);
        drop(start().pending());
        let data = read();
        assert_eq!((data.attempts, data.pending, data.evicted), (4, 0, 1));
        assert_eq!((data.completed, data.failed), (1, 2));
        assert_eq!(data.last_success, Some(true));
        assert_eq!(
            data.last_coordinator_freeze,
            Some(Duration::from_millis(125))
        );
        assert_eq!(data.freezes, 0);
    }
}
