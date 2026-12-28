// SPDX-License-Identifier: Apache-2.0

//! One coordinator event per partial attempt. Opt in with
//! `HOURWING_LOG=info,hourwing_cluster::query_timing=trace`.
//! Fanout ends when the pool invokes the inline owner (possibly remote).
//! Wait covers the remaining join and result drain, only with other owners.
//! Fallback ends at the handoff to the caller. Neither the ordinary read nor
//! ticket verification, response encoding or work inside a peer is timed here.
//! A directly enclosing coordinator_query can reference this event's query_id
//! as partial_query_id. Neither ID travels to a peer.

use super::{ClusterHttpError, ProductPartialOutcome};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

const TARGET: &str = "hourwing_cluster::query_timing";
static NEXT_QUERY_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Plan,
    Fanout,
    Inline,
    Wait,
    Collect,
    Merge,
    PlannerBypass,
    Declined,
    PartialBudget,
    MergeBudget,
}

pub(super) struct QueryTiming(Option<Attempt>);

type AttemptResult = Result<ProductPartialOutcome, ClusterHttpError>;

impl QueryTiming {
    pub(super) fn observe(run: impl FnOnce(&mut Self) -> AttemptResult) -> AttemptResult {
        let mut timing = crate::runtime::query_attempt::start_partial(|| {
            let enabled = tracing::event_enabled!(target: TARGET, tracing::Level::TRACE);
            let timing = Self(enabled.then(Attempt::start));
            let id = timing.0.as_ref().map(|attempt| attempt.id);
            (timing, id)
        });
        let result = run(&mut timing);
        if let Some(attempt) = &mut timing.0 {
            attempt.outcome = match &result {
                Ok(ProductPartialOutcome::Complete { .. }) => "complete",
                Ok(ProductPartialOutcome::Ineligible) => "ineligible",
                Ok(ProductPartialOutcome::Ordinary(_)) => "ordinary",
                Ok(ProductPartialOutcome::UseRawEvaluator) => "raw",
                Err(error) => match error.error_type {
                    "cancelled" => "cancelled",
                    "timeout" => "timeout",
                    "cost_limit" => "cost_limit",
                    "query_memory" => "query_memory",
                    "unavailable" => "unavailable",
                    "internal" => "internal",
                    _ => "failed",
                },
            };
        }
        result
    }

    pub(super) fn enter(&mut self, phase: Phase) {
        if let Some(attempt) = &mut self.0 {
            attempt.close_phase();
            attempt.phase = phase;
        }
    }
}

// Fixed-size, request-owned state. No spans or thread-locals on reusable workers.
struct Attempt {
    id: u64,
    start: Instant,
    since: Instant,
    phase: Phase,
    elapsed: Elapsed,
    outcome: &'static str,
}

// tracing omits None, distinguishing skipped phases from sub-clock resolution work.
#[derive(Default)]
struct Elapsed {
    plan: Option<u64>,
    fanout: Option<u64>,
    inline: Option<u64>,
    wait: Option<u64>,
    collect: Option<u64>,
    merge: Option<u64>,
    fallback: Option<u64>,
}

fn nanos(start: Instant, end: Instant) -> u64 {
    u64::try_from(end.saturating_duration_since(start).as_nanos()).unwrap_or(u64::MAX)
}

impl Attempt {
    fn start() -> Self {
        let start = Instant::now();
        Self {
            id: NEXT_QUERY_ID.fetch_add(1, Ordering::Relaxed),
            start,
            since: start,
            phase: Phase::Plan,
            elapsed: Elapsed::default(),
            outcome: "unwound",
        }
    }

    fn close_phase(&mut self) {
        let now = Instant::now();
        let slot = match self.phase {
            Phase::Plan => &mut self.elapsed.plan,
            Phase::Fanout => &mut self.elapsed.fanout,
            Phase::Inline => &mut self.elapsed.inline,
            Phase::Wait => &mut self.elapsed.wait,
            Phase::Collect => &mut self.elapsed.collect,
            Phase::Merge => &mut self.elapsed.merge,
            Phase::PlannerBypass | Phase::Declined | Phase::PartialBudget | Phase::MergeBudget => {
                &mut self.elapsed.fallback
            }
        };
        *slot = Some(nanos(self.since, now));
        self.since = now;
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        self.close_phase();
        let fallback = match self.phase {
            Phase::PlannerBypass => Some("planner"),
            Phase::Declined => Some("declined"),
            Phase::PartialBudget => Some("partial_budget"),
            Phase::MergeBudget => Some("merge_budget"),
            _ => None,
        };
        // Never inherit a request span or record user-controlled text (including errors).
        tracing::trace!(
            name: "partial_query", target: TARGET, parent: None,
            query_id = self.id,
            outcome = self.outcome,
            fallback = fallback,
            total_ns = nanos(self.start, self.since),
            plan_ns = self.elapsed.plan,
            fanout_ns = self.elapsed.fanout,
            inline_ns = self.elapsed.inline,
            wait_ns = self.elapsed.wait,
            collect_ns = self.elapsed.collect,
            merge_ns = self.elapsed.merge,
            fallback_ns = self.elapsed.fallback,
        );
    }
}

#[cfg(test)]
mod tests;
