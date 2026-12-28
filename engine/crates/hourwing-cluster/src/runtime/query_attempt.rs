// SPDX-License-Identifier: Apache-2.0

//! One coordinator PromQL invocation, from the product partial call through return.
//! Enable with `HOURWING_LOG=info,hourwing_cluster::query_attempt=trace`.
//! With both targets enabled, partial_query_id names the direct partial_query's
//! query_id in this process. attempt_id remains independent of that counter.
//! local_ns covers work after handoff up to encoding (including any pinned read,
//! fallback or histogram suffix). It is not an evaluator-only measurement.

use super::{product::ProductPartialOutcome, ClusterHttpError};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

const TARGET: &str = "hourwing_cluster::query_attempt";
static NEXT_ATTEMPT: AtomicU64 = AtomicU64::new(1);

type PartialResult = Result<ProductPartialOutcome, ClusterHttpError>;

#[derive(Clone, Copy)]
enum Link {
    Pending,
    Claimed,
    Recorded(u64),
}

tokio::task_local! {
    static DIRECT_PARTIAL: Cell<Link>;
}

// Claim the slot before even the timing filter can re-enter. Only the
// synchronous initializer sees the claim, never a worker or future.
pub(super) fn start_partial<T>(start: impl FnOnce() -> (T, Option<u64>)) -> T {
    let claimed = tracing::level_filters::LevelFilter::current() >= tracing::Level::TRACE
        && DIRECT_PARTIAL
            .try_with(|slot| {
                if !matches!(slot.get(), Link::Pending) {
                    return false;
                }
                slot.set(Link::Claimed);
                true
            })
            .unwrap_or(false);
    let (timing, id) = start();
    if let (true, Some(id)) = (claimed, id) {
        let _ = DIRECT_PARTIAL.try_with(|slot| slot.set(Link::Recorded(id)));
    }
    timing
}

pub(super) enum Evaluation {
    Product,
    Pinned,
    Raw,
}

pub(super) struct QueryAttempt(Option<Record>);

impl QueryAttempt {
    pub(super) fn observe_partials(
        start: Instant,
        run: impl FnOnce() -> PartialResult,
    ) -> (PartialResult, Self) {
        if !tracing::event_enabled!(target: TARGET, tracing::Level::TRACE) {
            return (run(), Self(None));
        }
        // Only this call can publish an ID. Restore the previous slot even on
        // unwind, and never carry the link into evaluation or worker tasks.
        let (result, partial_query_id) =
            DIRECT_PARTIAL.sync_scope(Cell::new(Link::Pending), || {
                let result = run();
                let id = DIRECT_PARTIAL.with(|slot| match slot.get() {
                    Link::Recorded(id) => Some(id),
                    _ => None,
                });
                (result, id)
            });
        let now = Instant::now();
        let (partial, outcome) = match &result {
            Ok(ProductPartialOutcome::Complete { .. }) => ("complete", "unknown"),
            Ok(ProductPartialOutcome::Ordinary(_)) => ("ordinary", "unknown"),
            Ok(ProductPartialOutcome::UseRawEvaluator) => ("raw", "unknown"),
            Ok(ProductPartialOutcome::Ineligible) => ("ineligible", "unknown"),
            Err(err) => ("failed", failure(err)),
        };
        let record = Record {
            id: NEXT_ATTEMPT.fetch_add(1, Ordering::Relaxed),
            partial_query_id,
            start,
            partial,
            partial_ns: nanos(start, now),
            handoff: result.is_ok().then_some(now),
            evaluation: "unknown",
            encoding: None,
            verifying: None,
            verify_ns: None,
            verification: "not_run",
            outcome,
        };
        (result, Self(Some(record)))
    }

    pub(super) fn failed(&mut self, error: &ClusterHttpError) {
        if let Some(record) = &mut self.0 {
            record.outcome = failure(error);
        }
    }

    pub(super) fn encoding(&mut self, evaluation: Evaluation) {
        if let Some(record) = &mut self.0 {
            record.encoding = Some(Instant::now());
            record.evaluation = match evaluation {
                Evaluation::Product => "product",
                Evaluation::Pinned => "pinned",
                Evaluation::Raw => "raw",
            };
        }
    }

    pub(super) fn verify(
        &mut self,
        has_tickets: bool,
        run: impl FnOnce() -> Result<(), ClusterHttpError>,
    ) -> Result<(), ClusterHttpError> {
        let Some(record) = &mut self.0 else {
            return run();
        };
        let start = Instant::now();
        record.verifying = Some(start);
        record.verification = "unknown";
        // Even an empty batch must run the original cancellation check.
        let result = run();
        if has_tickets {
            record.verify_ns = Some(nanos(start, Instant::now()));
        }
        record.verification = match &result {
            Ok(()) if has_tickets => "passed",
            Ok(()) => "no_tickets",
            Err(err) => {
                record.outcome = failure(err);
                record.outcome
            }
        };
        result
    }

    pub(super) fn returned(&mut self) {
        if let Some(record) = &mut self.0 {
            record.outcome = "ok";
        }
    }
}

fn failure(err: &ClusterHttpError) -> &'static str {
    match err.error_type {
        "cancelled" => "cancelled",
        "timeout" => "timeout",
        _ => "failed",
    }
}

fn nanos(start: Instant, end: Instant) -> u64 {
    u64::try_from(end.saturating_duration_since(start).as_nanos()).unwrap_or(u64::MAX)
}

struct Record {
    id: u64,
    partial_query_id: Option<u64>,
    start: Instant,
    partial: &'static str,
    partial_ns: u64,
    handoff: Option<Instant>,
    evaluation: &'static str,
    encoding: Option<Instant>,
    verifying: Option<Instant>,
    verify_ns: Option<u64>,
    verification: &'static str,
    outcome: &'static str,
}

impl Drop for Record {
    fn drop(&mut self) {
        let end = Instant::now();
        // A phase may end at an early return. Durations alone never imply success.
        let local_ns = self.handoff.map(|t| nanos(t, self.encoding.unwrap_or(end)));
        let encode_ns = self
            .encoding
            .map(|t| nanos(t, self.verifying.unwrap_or(end)));
        tracing::trace!(
            name: "coordinator_query", target: TARGET, parent: None,
            attempt_id = self.id,
            partial_query_id = self.partial_query_id,
            partial = self.partial,
            evaluation = self.evaluation,
            verification = self.verification,
            outcome = self.outcome,
            total_ns = nanos(self.start, end),
            partial_ns = self.partial_ns,
            local_ns = local_ns,
            encode_ns = encode_ns,
            verify_ns = self.verify_ns,
        );
    }
}

#[cfg(test)]
mod tests;
