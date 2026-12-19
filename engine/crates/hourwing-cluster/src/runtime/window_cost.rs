// SPDX-License-Identifier: Apache-2.0

//! Coordinator-only hints for choosing between ordinary reads and remote
//! window aggregation. A hint never supplies data, admission or a read ticket.

use super::*;
use hourwing_promql::pushdown::PartialAggOp;
use std::hash::{BuildHasher, RandomState};

const SLOTS: usize = 512;
const DIMENSIONS: usize = 64;
const LIFETIME: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
struct Key {
    digest: u64,
    end: i64,
    span: u64,
    since: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placement {
    Storage,
    SampleRaw,
    RawBytes,
    RawGroups,
}

#[derive(Clone, Copy)]
struct Entry {
    key: Key,
    choice: Placement,
}

pub(super) struct Planner {
    hashes: RandomState,
    // Direct mapped. Contention, eviction and restarts all use the cold plan.
    slots: Mutex<Box<[Option<Entry>]>>,
    dimensions: Mutex<Box<[Option<Key>]>>,
    decisions: [AtomicU64; 4],
    declines: AtomicU64,
    batched: AtomicU64,
    combined: AtomicU64,
    first_reads: AtomicU64,
}

impl Default for Planner {
    fn default() -> Self {
        Self {
            hashes: RandomState::new(),
            slots: Mutex::new(vec![None; SLOTS].into_boxed_slice()),
            dimensions: Mutex::new(vec![None; DIMENSIONS].into_boxed_slice()),
            decisions: Default::default(),
            declines: AtomicU64::new(0),
            batched: AtomicU64::new(0),
            combined: AtomicU64::new(0),
            first_reads: AtomicU64::new(0),
        }
    }
}

/// Per-request accounting. No matching strings or point buffers survive a query.
pub(super) struct Plan {
    key: Key,
    choice: Placement,
    cold: bool,
    dimension: Option<u64>,
    cost: Estimate,
}

#[derive(Default)]
struct Estimate {
    series: usize,
    raw: usize,
    partial: usize,
    likely_decline: bool,
}

impl Estimate {
    fn placement(&self) -> Placement {
        if self.likely_decline {
            Placement::RawGroups
        } else if self.partial >= self.raw {
            Placement::RawBytes
        } else {
            Placement::Storage
        }
    }
}

impl Planner {
    pub(super) fn plan(
        &self,
        scope: ScopeId,
        version: u64,
        expression: &str,
        spec: &PushdownSpec,
    ) -> Plan {
        let grid = spec.grid;
        let key = Key {
            digest: self.hashes.hash_one((
                scope,
                version,
                expression,
                grid.step,
                grid.end.abs_diff(grid.start),
                grid.lookback,
                grid.subquery_step,
                grid.use_start_timestamps,
            )),
            end: *spec.read_window.end(),
            span: spec.read_window.end().abs_diff(*spec.read_window.start()),
            since: Instant::now(),
        };
        let metric = spec
            .matchers()
            .iter()
            .find(|m| m.name == "__name__" && m.op == MatchOp::Eq);
        let dimension = |name: &str| {
            self.hashes
                .hash_one((scope, version, metric.map(|m| m.value.as_str()), name))
        };
        let mut trial = false;
        if metric.is_some() && grid.is_instant() {
            if let Some(slots) = self.dimensions.try_lock() {
                trial = spec.matchers().iter().any(|m| {
                    if m.name == "__name__" || m.op != MatchOp::Eq || m.value.is_empty() {
                        return false;
                    }
                    let digest = dimension(&m.name);
                    slots[digest as usize % DIMENSIONS].is_some_and(|hint| {
                        hint.digest == digest
                            && hint.end.abs_diff(key.end) <= hint.span.min(key.span)
                            && key.since.saturating_duration_since(hint.since) < LIFETIME
                    })
                });
            }
        }
        let mut plan = self.choose(key, trial);
        if let [name] = spec.grouping.labels.as_slice() {
            if metric.is_some() && grid.is_instant() {
                plan.dimension = Some(dimension(name));
            }
        }
        plan
    }

    #[cfg(test)]
    fn lookup(&self, key: Key) -> Plan {
        self.choose(key, false)
    }

    fn choose(&self, mut key: Key, trial: bool) -> Plan {
        let mut choice = Placement::Storage;
        let mut cold = true;
        if let Some(mut slots) = self.slots.try_lock() {
            let slot = &mut slots[key.digest as usize % SLOTS];
            if let Some(entry) = *slot {
                if entry.key.digest == key.digest
                    && entry.key.end.abs_diff(key.end) <= key.span.min(entry.key.span)
                    && key.since.saturating_duration_since(entry.key.since) < LIFETIME
                {
                    cold = false;
                    choice = entry.choice;
                    // A moving dashboard cannot extend the lifetime indefinitely.
                    key.since = entry.key.since;
                    if choice == Placement::SampleRaw {
                        // An uncertain estimate permits only one ordinary trial.
                        *slot = None;
                    }
                }
            }
        }
        if cold && trial {
            self.first_reads.fetch_add(1, Ordering::Relaxed);
            choice = Placement::SampleRaw;
        }
        self.decisions[choice as usize].fetch_add(1, Ordering::Relaxed);
        Plan {
            key,
            choice,
            cold,
            dimension: None,
            cost: Estimate::default(),
        }
    }

    fn remember(&self, key: Key, choice: Placement) {
        if let Some(mut slots) = self.slots.try_lock() {
            slots[key.digest as usize % SLOTS] = Some(Entry { key, choice });
        }
    }

    pub(super) fn node_reply(&self, tablets: usize, merged: bool) {
        if tablets > 1 {
            self.batched.fetch_add(1, Ordering::Relaxed);
        }
        if merged {
            self.combined.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn append_metrics(&self, out: &mut String) {
        for (name, count) in [
            ("node_batches", &self.batched),
            ("node_merges", &self.combined),
            ("first_raw", &self.first_reads),
        ] {
            let _ = writeln!(
                out,
                "# TYPE hourwing_window_{name}_total counter\nhourwing_window_{name}_total {}",
                count.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(out, "# TYPE hourwing_window_plans_total counter");
        for (label, choice) in [
            ("storage", Placement::Storage),
            ("sample_raw", Placement::SampleRaw),
            ("raw_bytes", Placement::RawBytes),
            ("raw_groups", Placement::RawGroups),
        ] {
            let _ = writeln!(
                out,
                "hourwing_window_plans_total{{placement=\"{label}\"}} {}",
                self.decisions[choice as usize].load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(out, "# TYPE hourwing_window_declines_total counter");
        let _ = writeln!(
            out,
            "hourwing_window_declines_total {}",
            self.declines.load(Ordering::Relaxed)
        );
    }
}

impl Plan {
    pub(super) fn ordinary(&self) -> bool {
        self.choice != Placement::Storage
    }

    pub(super) fn declined(&self, planner: &Planner) {
        planner.declines.fetch_add(1, Ordering::Relaxed);
    }

    // An extrema state doesn't carry the number of input series. A single
    // contributing group across multiple tablets with a required equality is
    // evidence for a narrow read, not proof. Check the actual cost on the
    // next request. Never add a second read to a successful request.
    fn needs_sample(&self, spec: &PushdownSpec, counts: &[usize]) -> bool {
        self.cold
            && counts.len() > 1
            && counts.iter().sum::<usize>() <= 1
            && spec
                .matchers()
                .iter()
                .any(|m| m.name != "__name__" && m.op == MatchOp::Eq && !m.value.is_empty())
    }

    // A grouping with many values on one tablet can inform the first
    // equality lookup for another expression. This is only a trial. The
    // exact expression's own verified observation always takes precedence.
    pub(super) fn feedback(mut self, spec: &PushdownSpec, counts: &[usize]) -> Option<Self> {
        if self.needs_sample(spec, counts) {
            self.dimension = None;
            return Some(self);
        }
        (self.dimension.is_some() && counts.iter().any(|&n| n >= 128)).then_some(self)
    }

    pub(super) fn sample_next(self, planner: &Planner) {
        if let Some(digest) = self.dimension {
            if let Some(mut slots) = planner.dimensions.try_lock() {
                slots[digest as usize % DIMENSIONS] = Some(Key { digest, ..self.key });
            }
        } else {
            planner.remember(self.key, Placement::SampleRaw);
        }
    }

    /// Read the deltas of the existing admission counters. Estimate transfer
    /// and per-tablet dispatch in byte equivalents, without encoding again.
    pub(super) fn observe(&mut self, after: &StreamReadBudget, batch: &TabletPartialBatch) {
        let total = (PROMQL_MAX_SERIES - after.remaining_series) as usize;
        let series = total - self.cost.series;
        self.cost.series = total;
        let labels = PROMQL_MAX_LABEL_BYTES - after.remaining_label_bytes;
        let rows = PROMQL_MAX_RAW_ROWS - after.remaining_rows;
        let groups = batch.groups.len();
        // Both routes pay for the read ticket. Charge extra plan parsing,
        // dispatch and framing to the partial path. These are estimates, not
        // hardware timings. Sparse states use their actual entry counts.
        let step_bytes = match batch.agg_op {
            PartialAggOp::Min | PartialAggOp::Max | PartialAggOp::Count | PartialAggOp::Group => 13,
            _ => 46,
        };
        let keys_and_steps = batch
            .groups
            .iter()
            .map(|g| 8 + 8 * g.key_labels.len() + step_bytes * g.steps.len())
            .sum::<usize>();
        let dictionary = batch
            .exported_symbols
            .iter()
            .map(|s| 4 + s.len())
            .sum::<usize>();
        self.cost.raw = total * 16 + labels + 8 * rows;
        self.cost.partial += 128 + keys_and_steps + dictionary;
        // The same per-tablet rule is enforced by the primary. One decline
        // discards the entire fanout, even when the global output is small.
        self.cost.likely_decline |= groups > 32 && groups > series / 2;
    }

    pub(super) fn verified(self, planner: &Planner) {
        planner.remember(self.key, self.cost.placement());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_promql::pushdown::{ExportedGroupPartial, PartialStepState};

    fn spec(expr: &str, start: i64, end: i64, step: i64) -> Box<PushdownSpec> {
        let e = parser::parse(expr).unwrap();
        let grid = QueryGrid::new(start, end, step, 300_000, 60_000);
        let AstPushdownPlan::PartialAgg(spec) = analyze_pushdown(&e, grid, false).unwrap() else {
            panic!("expected a window plan");
        };
        spec
    }

    fn key() -> Key {
        Key {
            digest: 1,
            since: Instant::now(),
            span: 60_000,
            end: 100_000,
        }
    }

    fn batch(groups: usize, steps: u32) -> TabletPartialBatch {
        let mut b = TabletPartialBatch::empty(PartialAggOp::Max, steps as usize, false);
        b.groups = (0..groups)
            .map(|_| ExportedGroupPartial {
                key_labels: Vec::new(),
                steps: (0..steps)
                    .map(|i| (i, PartialStepState::Extrema(1.0)))
                    .collect(),
            })
            .collect();
        b
    }

    #[test]
    fn estimate_changes_with_input_density_steps_and_skew() {
        let planner = Planner::default();
        let mut plan = planner.lookup(key());
        let mut input = StreamReadBudget::new();
        input.charge_series_and_label_bytes(30).unwrap();
        input.charge_rows(6).unwrap();
        plan.observe(&input, &batch(1, 1));
        assert_eq!(plan.cost.placement(), Placement::RawBytes);
        input.charge_rows(100).unwrap();
        let mut dense = planner.lookup(key());
        dense.observe(&input, &batch(1, 1));
        assert_eq!(dense.cost.placement(), Placement::Storage);
        let mut many_steps = planner.lookup(key());
        many_steps.observe(&input, &batch(1, 80));
        assert_eq!(many_steps.cost.placement(), Placement::RawBytes);
        input.charge_series_count(1000).unwrap();
        dense.observe(&input, &batch(8, 1));
        assert_eq!(dense.cost.placement(), Placement::Storage);
        // A small second tablet can veto a good global reduction.
        input.charge_series_count(60).unwrap();
        dense.observe(&input, &batch(33, 1));
        assert_eq!(dense.cost.placement(), Placement::RawGroups);
    }

    #[test]
    fn scope_version_expression_and_time_bound_the_hint() {
        let planner = Planner::default();
        let expr = r#"max(max_over_time(load{zone="a"}[1m]))"#;
        let observed = spec(expr, 100_000, 100_000, 0);
        let get = |scope, revision, text, spec: &PushdownSpec| {
            planner.plan(ScopeId(scope), revision, text, spec)
        };
        let initial = get(1, 2, expr, &observed);
        assert!(!initial.ordinary());
        assert!(initial.needs_sample(&observed, &[0, 1]));
        assert!(!initial.needs_sample(&observed, &[1, 1]));
        initial.sample_next(&planner);
        assert!(!get(2, 2, expr, &observed).ordinary());
        assert!(!get(1, 3, expr, &observed).ordinary());
        assert!(!get(1, 2, "other", &observed).ordinary());
        assert!(!get(1, 2, expr, &spec(expr, 100_000, 110_000, 10_000)).ordinary());
        assert!(!get(1, 2, expr, &spec(expr, 200_000, 200_000, 0)).ordinary());
        assert!(get(1, 2, expr, &spec(expr, 110_000, 110_000, 0)).ordinary());
        // Cancellation before a verified observation cannot pin the trial.
        assert!(!get(1, 2, expr, &observed).ordinary());
    }

    #[test]
    fn verified_observations_replan_and_expire_without_extending_ttl() {
        let planner = Planner::default();
        let k = key();
        let mut input = StreamReadBudget::new();
        let mut plan = planner.lookup(k);
        plan.observe(&input, &batch(0, 1));
        plan.verified(&planner);
        let later = Key {
            since: k.since + LIFETIME / 2,
            ..k
        };
        let mut plan = planner.lookup(later);
        assert!(plan.ordinary());
        plan.observe(&input, &batch(0, 1));
        plan.verified(&planner);
        assert!(!planner
            .lookup(Key {
                since: k.since + LIFETIME,
                ..k
            })
            .ordinary());
        let mut widened = planner.lookup(later);
        input.charge_series_count(1000).unwrap();
        widened.observe(&input, &batch(2, 1));
        widened.verified(&planner);
        let next = planner.lookup(later);
        assert!(!next.ordinary());
        assert!(!next.cold);
    }

    #[test]
    fn window_first_equality_uses_verified_dimension_only_inside_its_scope_and_interval() {
        let planner = Planner::default();
        let grouped = "max by (id) (max_over_time(temp[1m]))";
        let eq = r#"max(max_over_time(temp{id="other"}[1m]))"#;
        let query = |scope, version, text: &str, ts| {
            planner.plan(ScopeId(scope), version, text, &spec(text, ts, ts, 0))
        };
        let feedback = query(1, 2, grouped, 100_000)
            .feedback(&spec(grouped, 100_000, 100_000, 0), &[128])
            .unwrap();
        assert!(!query(1, 2, eq, 100_000).ordinary());
        feedback.sample_next(&planner);
        assert!(!query(2, 2, eq, 100_000).ordinary());
        assert!(!query(1, 3, eq, 100_000).ordinary());
        assert!(!query(1, 2, &eq.replace("temp", "watts"), 100_000).ordinary());
        assert!(!query(1, 2, &eq.replace("id=", "id=~"), 100_000).ordinary());
        assert!(!query(1, 2, eq, 170_000).ordinary());
        let mut read = query(1, 2, eq, 110_000);
        assert_eq!(read.choice, Placement::SampleRaw);
        let mut input = StreamReadBudget::new();
        input.charge_series_count(512).unwrap();
        read.observe(&input, &batch(1, 1));
        read.verified(&planner);
        assert!(!query(1, 2, eq, 111_000).ordinary());
        assert!(query(1, 2, &eq.replace("other", "next"), 111_000).ordinary());
    }

    #[test]
    fn feedback_memory_is_fixed_and_collisions_are_cold() {
        let planner = Planner::default();
        let k = key();
        for i in 0..(SLOTS * 4) {
            planner.remember(
                Key {
                    digest: i as u64,
                    ..k
                },
                Placement::RawBytes,
            );
        }
        assert!(planner.lookup(k).cold);
        let slots = planner.slots.lock();
        assert!(std::mem::size_of_val(&slots[..]) <= 32 * 1024);
        // Contended queries do not wait for the hint table.
        assert!(
            planner
                .lookup(Key {
                    digest: k.digest + 3 * SLOTS as u64,
                    ..k
                })
                .cold
        );
    }
}
