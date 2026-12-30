// SPDX-License-Identifier: Apache-2.0

//! One coordinator PromQL invocation, from the product partial call through return.
//! Enable with `HOURWING_LOG=info,hourwing_cluster::query_attempt=trace`.
//! With both targets enabled, partial_query_id names the direct partial_query's
//! query_id in this process. attempt_id remains independent of that counter.
//! local_ns covers work after handoff up to encoding (including any pinned read,
//! fallback or histogram suffix). It is not an evaluator-only measurement.
//! Ordinary product reads add one coordinator-side record per owner. Join by
//! attempt_id in this process. route_ns spans handoff through request grouping.
//! READ offsets start after grouping, VERIFY offsets
//! at the start of final verification. The last finish (offset + duration)
//! identifies the last branch of each parallel phase. Both route_ns and
//! read_wall_ns are shared parts of local_ns, repeated on each owner.

use super::{product::ProductPartialOutcome, ClusterHttpError, NodeId};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const TARGET: &str = "hourwing_cluster::query_attempt";
const ORDINARY: &str = "hourwing_cluster::query_attempt::ordinary";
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
            ordinary: None,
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

    pub(super) fn routed(
        &mut self,
        local: u64,
        owners: impl Iterator<Item = NodeId>,
    ) -> Option<&mut Ordinary> {
        let record = self.0.as_mut()?;
        if !tracing::event_enabled!(target: ORDINARY, tracing::Level::TRACE) {
            return None;
        }
        Some(record.ordinary.insert(Box::new(Ordinary {
            local,
            routed: Instant::now(),
            joined: None,
            nodes: owners.map(|id| (id, Arc::default())).collect(),
        })))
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
        run: impl FnOnce(Option<&Ordinary>) -> Result<(), ClusterHttpError>,
    ) -> Result<(), ClusterHttpError> {
        let Some(record) = &mut self.0 else {
            return run(None);
        };
        let start = Instant::now();
        record.verifying = Some(start);
        record.verification = "unknown";
        // Even an empty batch must run the original cancellation check.
        let result = run(record.ordinary.as_deref());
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

pub(super) struct Ordinary {
    local: u64,
    routed: Instant,
    joined: Option<Instant>,
    nodes: BTreeMap<NodeId, Arc<NodeTiming>>,
}

impl Ordinary {
    pub(super) fn node(&self, id: NodeId) -> Option<&Arc<NodeTiming>> {
        self.nodes.get(&id)
    }

    pub(super) fn joined(&mut self) {
        self.joined = Some(Instant::now());
    }
}

// Each branch has a single writer. Workers publish only timestamps and batch
// sizes. The coordinator formats events after the final lease check.
#[derive(Default)]
pub(super) struct NodeTiming {
    read: OnceLock<Batch>,
    local_permit_ns: OnceLock<u64>,
    verify: OnceLock<Batch>,
}

struct Batch {
    start: Instant,
    end: Instant,
    count: usize,
}

impl NodeTiming {
    pub(super) fn read(&self, start: Instant, completed: usize, local_permit: Option<Duration>) {
        let _ = self.read.set(Batch {
            start,
            end: Instant::now(),
            count: completed,
        });
        if let Some(d) = local_permit {
            let _ = self
                .local_permit_ns
                .set(u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
        }
    }

    pub(super) fn verify(&self, tickets: usize) -> VerifyTimer<'_> {
        VerifyTimer {
            node: self,
            start: Instant::now(),
            tickets,
        }
    }
}

pub(super) struct VerifyTimer<'a> {
    node: &'a NodeTiming,
    start: Instant,
    tickets: usize,
}

impl Drop for VerifyTimer<'_> {
    fn drop(&mut self) {
        let _ = self.node.verify.set(Batch {
            start: self.start,
            end: Instant::now(),
            count: self.tickets,
        });
    }
}

struct Record {
    id: u64,
    partial_query_id: Option<u64>,
    start: Instant,
    partial: &'static str,
    partial_ns: u64,
    handoff: Option<Instant>,
    ordinary: Option<Box<Ordinary>>,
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
        if let (Some(read), Some(handoff)) = (&self.ordinary, self.handoff) {
            for (node, timing) in &read.nodes {
                // An interrupted read has no completed serial batch. Absence
                // must not be interpreted as zero work or a successful reply.
                let batch = timing.read.get();
                let verify = timing.verify.get();
                tracing::trace!(
                    name: "ordinary_node", target: ORDINARY, parent: None,
                    attempt_id = self.id,
                    node = node.0,
                    local = node.0 == read.local,
                    route_ns = nanos(handoff, read.routed),
                    read_wall_ns = read.joined.map(|t| nanos(read.routed, t)),
                    read_offset_ns = batch.map(|b| nanos(read.routed, b.start)),
                    read_ns = batch.map(|b| nanos(b.start, b.end)),
                    read_count = batch.map(|b| b.count),
                    local_permit_ns = timing.local_permit_ns.get().copied(),
                    verify_offset_ns = self.verifying.zip(verify).map(|(t, b)| nanos(t, b.start)),
                    verify_batch_ns = verify.map(|b| nanos(b.start, b.end)),
                    verify_tickets = verify.map(|b| b.count),
                );
            }
        }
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
