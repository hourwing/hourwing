// SPDX-License-Identifier: Apache-2.0
//! Set HOURWING_HANDOFF_SLOW_WRITE_MS to a positive integer before startup.
//! One sample covers a runtime ingest call (all OTLP chunks), including errors
//! and cancellation at the same threshold. HTTP queuing, decompression and
//! response delivery are outside it. Reads and internal writes never opt in.
//!
//! Lookup covers explicit ingress/chunk/retry snapshots. Refresh covers retry
//! invalidation and the forced leader read. Attempt excludes nested lookups.
//! Sleep is actual elapsed backoff. Other includes authorization, conversion
//! and loop overhead.
//!
//! Decode/route, primary dispatch, metadata replication, ticket verification
//! and attempt_other (including quota admission) partition attempt_us. Never
//! add them to total_us again. Counts include failed calls across all attempts
//! and chunks. Dispatch measures one nonempty batch on the coordinator, even
//! for a product fanout. Local verification is a subset of nonempty checks.
//! Empty checks still run but do not contribute verification time or tickets.
//! The existing RETRY histogram overlaps these phases and is never added here.
//! Log queue delay is reported separately, outside the measured request.

use super::ClusterHttpError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, LazyLock};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriteKind {
    Remote,
    Otlp,
}

pub(super) enum Phase {
    Attempt,
    Lookup,
    Invalidate,
    Refresh,
    Backoff,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum RetryStop {
    #[default]
    Returned,
    Stable,
    Deadline,
    Cancelled,
}

#[derive(Default)]
struct Step {
    calls: u64,
    elapsed: Duration,
}

// Scoped to the coordinator. In particular, a failed decode or fanout can
// return via `?` without dropping its time from the request.
pub(super) struct StepTimer<'a> {
    step: &'a mut Step,
    start: Instant,
}

impl Step {
    fn start(&mut self) -> StepTimer<'_> {
        StepTimer {
            step: self,
            start: Instant::now(),
        }
    }
}

impl Drop for StepTimer<'_> {
    fn drop(&mut self) {
        self.step.elapsed += self.start.elapsed();
        self.step.calls += 1;
    }
}

#[derive(Default)]
struct Stages {
    trace_tag: Option<u64>,
    attempts: u64,
    lookups: u64,
    invalidations: u64,
    leader_refreshes: u64,
    backoffs: u64,
    attempt: Duration,
    lookup: Duration,
    refresh: Duration,
    sleep: Duration,
    stop: RetryStop,
    decode_route: Step,
    primary_dispatch: Step,
    primary_fanouts: u64,
    metadata_replication: Step,
    ticket_verify: Step,
    local_verifications: u64,
    empty_verifications: u64,
    tickets_presented: u64,
    verify_failures: u64,
}

pub(super) struct WriteTiming(Option<Stages>);

impl WriteTiming {
    pub(super) fn trace_remote(&mut self, body: &[u8]) {
        if tracing::event_enabled!(target: super::WRITE_TRACE, tracing::Level::TRACE) {
            self.0.get_or_insert_default().trace_tag = Some(super::write_trace_tag(body));
        }
    }

    pub(super) fn trace_key(&self) -> Option<(u64, u64)> {
        let stages = self.0.as_ref()?;
        Some((stages.trace_tag?, stages.attempts))
    }

    pub(super) fn disabled() -> Self {
        Self(None)
    }

    pub(super) fn observe<T>(
        kind: WriteKind,
        write: impl FnOnce(&mut Self) -> Result<T, ClusterHttpError>,
    ) -> Result<T, ClusterHttpError> {
        let Some((threshold, publish)) = settings() else {
            return write(&mut Self::disabled());
        };
        let mut timing = Self(Some(Stages::default()));
        let start = Instant::now();
        let result = write(&mut timing);
        let elapsed = start.elapsed();
        if elapsed >= threshold {
            if let Some(stages) = timing.0 {
                publish(Summary::new(kind, elapsed, stages, result.as_ref().err()));
            }
        }
        result
    }

    #[inline]
    pub(super) fn measure<T>(&mut self, phase: Phase, run: impl FnOnce(&mut Self) -> T) -> T {
        let Some(stages) = &self.0 else {
            return run(self);
        };
        let lookup_before = stages.lookup;
        let start = Instant::now();
        let result = run(self);
        let elapsed = start.elapsed();
        if let Some(stages) = &mut self.0 {
            match phase {
                Phase::Attempt => {
                    stages.attempts += 1;
                    // A retry obtains its fresh snapshot inside the attempt, even
                    // when the lookup itself fails and exits the closure early.
                    let nested = stages.lookup.saturating_sub(lookup_before);
                    stages.attempt += elapsed.saturating_sub(nested);
                }
                Phase::Lookup => {
                    stages.lookups += 1;
                    stages.lookup += elapsed;
                }
                Phase::Invalidate => {
                    stages.invalidations += 1;
                    stages.refresh += elapsed;
                }
                Phase::Refresh => {
                    stages.leader_refreshes += 1;
                    stages.refresh += elapsed;
                }
                Phase::Backoff => {
                    stages.backoffs += 1;
                    stages.sleep += elapsed;
                }
            }
        }
        result
    }

    pub(super) fn decode_route(&mut self) -> Option<StepTimer<'_>> {
        Some(self.0.as_mut()?.decode_route.start())
    }

    pub(super) fn primary_dispatch(
        &mut self,
        primaries: usize,
        product: bool,
    ) -> Option<StepTimer<'_>> {
        let stages = self.0.as_mut()?;
        if primaries == 0 {
            return None;
        }
        stages.primary_fanouts += u64::from(product && primaries > 1);
        Some(stages.primary_dispatch.start())
    }

    pub(super) fn metadata_replication(&mut self) -> Option<StepTimer<'_>> {
        Some(self.0.as_mut()?.metadata_replication.start())
    }

    pub(super) fn verify(
        &mut self,
        tickets: usize,
        local: bool,
        run: impl FnOnce() -> Result<(), ClusterHttpError>,
    ) -> Result<(), ClusterHttpError> {
        let Some(stages) = &mut self.0 else {
            return run();
        };
        if tickets == 0 {
            stages.empty_verifications += 1;
            return run();
        }
        stages.local_verifications += u64::from(local);
        stages.tickets_presented += tickets as u64;
        let timer = stages.ticket_verify.start();
        let result = run();
        drop(timer);
        stages.verify_failures += u64::from(result.is_err());
        result
    }

    pub(super) fn stop(&mut self, stop: RetryStop) {
        if let Some(stages) = &mut self.0 {
            stages.stop = stop;
            if let Some(tag) = stages.trace_tag {
                tracing::trace!(target: super::WRITE_TRACE, parent: None,
                    tag, ?stop, attempts = stages.attempts, lookups = stages.lookups,
                    leader_refreshes = stages.leader_refreshes,
                    lookup_us = micros(stages.lookup), refresh_us = micros(stages.refresh),
                    sleep_us = micros(stages.sleep), dispatch_us = micros(stages.primary_dispatch.elapsed),
                    "handoff stopped");
            }
        }
    }
}

fn threshold(value: Option<&str>) -> Option<Duration> {
    let ms = value?.parse::<u64>().ok()?;
    (ms > 0).then(|| Duration::from_millis(ms))
}

type Publisher = fn(Summary);

fn settings() -> Option<(Duration, Publisher)> {
    #[cfg(test)]
    if let Some(limit) = tests::capture_limit() {
        return Some((limit, tests::capture));
    }
    static THRESHOLD: LazyLock<Option<Duration>> = LazyLock::new(|| {
        threshold(
            std::env::var("HOURWING_HANDOFF_SLOW_WRITE_MS")
                .ok()
                .as_deref(),
        )
    });
    (*THRESHOLD).map(|limit| (limit, enqueue as Publisher))
}

// No request, span, error text or caller-supplied error type crosses the queue.
struct Summary {
    kind: WriteKind,
    outcome: &'static str,
    error_status: u16,
    total_us: u64,
    stages: Stages,
    queued_at: Instant,
}

fn micros(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

impl Summary {
    fn new(
        kind: WriteKind,
        elapsed: Duration,
        stages: Stages,
        error: Option<&ClusterHttpError>,
    ) -> Self {
        let outcome = match error {
            None => "ok",
            Some(err) if err.error_type == "cancelled" => "cancelled",
            Some(err) if err.error_type == "timeout" => "timeout",
            Some(_) => "error",
        };
        Self {
            kind,
            outcome,
            error_status: error.map_or(0, |err| err.status_code),
            total_us: micros(elapsed),
            stages,
            queued_at: Instant::now(),
        }
    }

    fn log(&self, dropped: u64) {
        let kind = match self.kind {
            WriteKind::Remote => "remote_write",
            WriteKind::Otlp => "otlp_write",
        };
        // A cancellation or insufficient budget can stop retries while the
        // returned error is still the original unavailable response.
        let stop = match self.stages.stop {
            RetryStop::Returned => "returned",
            RetryStop::Stable => "stable",
            RetryStop::Deadline => "retry_deadline",
            RetryStop::Cancelled => "cancelled",
        };
        let attempt_us = micros(self.stages.attempt);
        let decode_route_us = micros(self.stages.decode_route.elapsed);
        let primary_dispatch_us = micros(self.stages.primary_dispatch.elapsed);
        let metadata_replication_us = micros(self.stages.metadata_replication.elapsed);
        let ticket_verify_us = micros(self.stages.ticket_verify.elapsed);
        let attempt_other_us = attempt_us
            .saturating_sub(decode_route_us)
            .saturating_sub(primary_dispatch_us)
            .saturating_sub(metadata_replication_us)
            .saturating_sub(ticket_verify_us);
        let lookup_us = micros(self.stages.lookup);
        let refresh_us = micros(self.stages.refresh);
        let sleep_us = micros(self.stages.sleep);
        // Round before subtraction at both levels. Only the parent attempt
        // participates in the request total.
        let other_us = self
            .total_us
            .saturating_sub(attempt_us)
            .saturating_sub(lookup_us)
            .saturating_sub(refresh_us)
            .saturating_sub(sleep_us);
        tracing::info!(
            parent: None,
            kind,
            outcome = self.outcome,
            error_status = self.error_status,
            stop,
            total_us = self.total_us,
            attempt_us,
            lookup_us,
            refresh_us,
            sleep_us,
            other_us,
            attempts = self.stages.attempts,
            lookups = self.stages.lookups,
            invalidations = self.stages.invalidations,
            leader_refreshes = self.stages.leader_refreshes,
            backoffs = self.stages.backoffs,
            decode_routes = self.stages.decode_route.calls,
            decode_route_us,
            primary_dispatches = self.stages.primary_dispatch.calls,
            primary_fanouts = self.stages.primary_fanouts,
            primary_dispatch_us,
            metadata_replications = self.stages.metadata_replication.calls,
            metadata_replication_us,
            ticket_verifications = self.stages.ticket_verify.calls,
            local_verifications = self.stages.local_verifications,
            empty_verifications = self.stages.empty_verifications,
            tickets_presented = self.stages.tickets_presented,
            verify_failures = self.stages.verify_failures,
            ticket_verify_us,
            attempt_other_us,
            log_queue_us = micros(self.queued_at.elapsed()),
            dropped,
            "slow handoff write"
        );
    }
}

// The process subscriber can block on stderr. Only a bounded, non-waiting
// enqueue runs on a writer, after the result and timings are final.
fn enqueue(summary: Summary) {
    static DROPPED: AtomicU64 = AtomicU64::new(0);
    static SENDER: LazyLock<Option<mpsc::SyncSender<Summary>>> = LazyLock::new(|| {
        let (tx, rx) = mpsc::sync_channel::<Summary>(128);
        std::thread::Builder::new()
            .name("handoff-timing".into())
            .spawn(move || {
                for sample in rx {
                    sample.log(DROPPED.swap(0, Ordering::Relaxed));
                }
            })
            .ok()
            .map(|_| tx)
    });
    if let Some(tx) = &*SENDER {
        if tx.try_send(summary).is_err() {
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }
}
