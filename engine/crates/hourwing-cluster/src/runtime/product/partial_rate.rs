// SPDX-License-Identifier: Apache-2.0

//! Streaming aggregation over one metric on the primary that owns each tablet.
//! Reuse the original rate RPC. Older readers decline unknown expressions,
//! and the coordinator then discards every partial before reading raw views.

use super::*;
use hourwing_promql::pushdown::{PartialAggOp, PartialStepState, SymbolResolver};
use hourwing_tablet_contract::ReplicaSeriesDirectory;
use hourwing_tablet_store::store_pool::{RateReadError, RateReadScan};
use std::mem::size_of;

mod extrema;
mod node;
mod query_timing;
mod replies;
use query_timing::{Phase, QueryTiming};
pub(in crate::runtime) use replies::RateReplies;

const RATE_WINDOW_MS: i64 = 300_000;
const MAX_PLAN_BYTES: usize = 16 << 10;
const MAX_PARTIAL_BYTES: usize = 1 << 20;
const PEER_RATE_NS: u64 = 3_500_000_000;

pub(in crate::runtime) enum ProductPartialOutcome {
    Ineligible,
    UseRawEvaluator,
    Ordinary(window_cost::Plan),
    Complete {
        value: PromResult,
        tickets: Vec<PinnedReadTicket>,
        rate: bool,
        sample_next: Option<window_cost::Plan>,
    },
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct RateRequest {
    expression: String,
    ts: i64,
    #[serde(default)]
    grid: Option<RangeGrid>,
    lookback: i64,
    subquery_step: i64,
    use_start_timestamps: bool,
    group: ScopeGroupId,
    tablet: TabletId,
    scope: ScopeId,
    minimum: ReadWatermark,
    range: TimeRange,
    remaining_ns: u64,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
struct RangeGrid {
    end: i64,
    step: i64,
    tablet_work: usize,
}

#[derive(Deserialize, Serialize)]
enum RateReply {
    UseRawEvaluator,
    CostLimit(String),
    Timeout,
    Partial {
        lease: TicketLease,
        batch: Vec<u8>,
        #[serde(skip)]
        _held: Option<QueryReservation>,
    },
}

const MAX_GROUP_LABELS: usize = 8;
const UNIQUE_PREFIX: usize = 128;

// No extra wire fields. Split the existing read limits over the scope's
// tablet set. Skew that exceeds a share restarts on the pooled read budget.
fn window_share(tablets: usize) -> StreamReadBudget {
    let mut budget = StreamReadBudget::new();
    let n = tablets.max(1);
    budget.remaining_series /= n as u64;
    budget.remaining_label_bytes /= n;
    budget.remaining_rows /= n;
    budget
}

fn is_rate(spec: &PushdownSpec) -> bool {
    matches!(
        spec.operand,
        SeriesLocalOperand::RangeFunction {
            func: SeriesLocalRangeFn::Rate,
            ..
        }
    )
}

fn is_counter_extrap(spec: &PushdownSpec) -> bool {
    matches!(
        spec.operand,
        SeriesLocalOperand::RangeFunction {
            func: SeriesLocalRangeFn::Rate | SeriesLocalRangeFn::Increase,
            ..
        }
    )
}

fn is_counter_nonneg(spec: &PushdownSpec) -> bool {
    matches!(
        spec.operand,
        SeriesLocalOperand::RangeFunction {
            func: SeriesLocalRangeFn::Rate
                | SeriesLocalRangeFn::Increase
                | SeriesLocalRangeFn::Irate
                | SeriesLocalRangeFn::Resets,
            ..
        }
    )
}

fn is_counter_metric_name(name: &str) -> bool {
    ["_total", "_sum", "_count", "_bucket"]
        .iter()
        .any(|suffix| name.ends_with(suffix))
}

fn is_legacy_rate(spec: &PushdownSpec) -> bool {
    let SeriesLocalOperand::RangeFunction {
        func: SeriesLocalRangeFn::Rate,
        selector,
    } = &spec.operand
    else {
        return false;
    };
    spec.agg_op == PartialAggOp::Sum
        && spec.grouping.labels.len() <= 1
        && selector.range == Some(RATE_WINDOW_MS)
        && selector.offset == 0
        && spec.matchers().len() == 1
        && spec
            .matchers()
            .iter()
            .any(|m| m.name == "__name__" && m.op == MatchOp::Eq && m.value.ends_with("_total"))
}

fn classify(expr: &parser::Expr, grid: QueryGrid) -> Option<(Box<PushdownSpec>, String)> {
    let Ok(AstPushdownPlan::PartialAgg(spec)) = analyze_pushdown(expr, grid, false) else {
        return None;
    };
    if !matches!(
        spec.agg_op,
        PartialAggOp::Sum
            | PartialAggOp::Count
            | PartialAggOp::Min
            | PartialAggOp::Max
            | PartialAggOp::Avg
            | PartialAggOp::Group
    ) {
        return None;
    }
    let selector = match &spec.operand {
        SeriesLocalOperand::InstantSelector(selector) => {
            if grid.lookback <= 0 {
                return None;
            }
            selector
        }
        SeriesLocalOperand::RangeFunction { func, selector } => {
            if selector.range.is_none_or(|r| r <= 0)
                || !matches!(
                    func,
                    SeriesLocalRangeFn::Rate
                        | SeriesLocalRangeFn::Irate
                        | SeriesLocalRangeFn::Increase
                        | SeriesLocalRangeFn::Delta
                        | SeriesLocalRangeFn::Idelta
                        | SeriesLocalRangeFn::Changes
                        | SeriesLocalRangeFn::Resets
                        | SeriesLocalRangeFn::MaxOverTime
                        | SeriesLocalRangeFn::MinOverTime
                        | SeriesLocalRangeFn::AvgOverTime
                        | SeriesLocalRangeFn::SumOverTime
                        | SeriesLocalRangeFn::CountOverTime
                        | SeriesLocalRangeFn::PresentOverTime
                        | SeriesLocalRangeFn::FirstOverTime
                        | SeriesLocalRangeFn::LastOverTime
                )
            {
                return None;
            }
            selector
        }
    };
    if spec.grouping.without
        || spec.matchers().len() > PROMQL_MAX_MATCHERS
        || spec.grouping.labels.len() > MAX_GROUP_LABELS
        || spec
            .grouping
            .labels
            .iter()
            .any(|name| name.starts_with("__"))
        || selector.at.is_some()
        || selector.range_modifier.is_some()
    {
        return None;
    }
    // One exact metric keeps name removal injective. Storage checks the name
    // and visibility. The cursor applies every other matcher to the same ID.
    let mut names = spec.matchers().iter().filter(|m| m.name == "__name__");
    let name = names.next()?;
    if name.op != MatchOp::Eq
        || name.value.is_empty()
        || names.next().is_some()
        || spec
            .matchers()
            .iter()
            .any(|m| m.name.starts_with("__") && m.name != "__name__")
    {
        return None;
    }
    // Prometheus 3.16 emits a non-counter info annotation for `rate`/`increase`
    // when the metric name lacks a counter suffix; route those through the raw
    // evaluator so diagnostic annotations stay identical.
    if is_counter_extrap(&spec) && !is_counter_metric_name(&name.value) {
        return None;
    }
    let metric = name.value.clone();
    Some((spec, metric))
}

fn plain_scope(snapshot: &RoutingTableSnapshot, scope: ScopeId) -> bool {
    matches!(
        snapshot.scope_placement(scope),
        Ok(ScopePlacement::Shared { .. } | ScopePlacement::Dedicated { .. })
    )
}

enum PartialBody {
    Decoded(TabletPartialBatch),
    Frame(Vec<u8>, QueryReservation),
}
type PartialResult = (ScopeGroupId, TabletId, PartialBody, PinnedReadTicket);

fn minimum_for(
    snapshot: &RoutingTableSnapshot,
    planned: &PlannedTabletRead,
) -> Result<ReadWatermark, ClusterHttpError> {
    let route = product_route(
        snapshot,
        planned.scope_group,
        planned.tablet_id,
        planned.watermark.epoch,
    )?;
    let minimum = route
        .secondary
        .as_ref()
        .map_or(planned.watermark.committed_seq, |secondary| {
            secondary.committed_seq.max(planned.watermark.committed_seq)
        });
    Ok(ReadWatermark::new(planned.watermark.epoch, minimum))
}

fn check_group_payload(
    batch: &TabletPartialBatch,
    op: PartialAggOp,
    labels: &[String],
    steps: usize,
) -> Result<(), ClusterHttpError> {
    // The bounded decoder has already checked unique, ordered keys and symbol IDs.
    let valid = batch.groups.iter().all(|group| {
        group.key_labels.len() <= labels.len()
            && group.key_labels.iter().all(|&(name, value)| {
                batch
                    .exported_symbols
                    .get(name as usize)
                    .is_some_and(|s| labels.contains(s))
                    && batch
                        .exported_symbols
                        .get(value as usize)
                        .is_some_and(|s| !s.is_empty())
            })
            && !group.steps.is_empty()
            && group.steps.iter().all(|(step, state)| {
                (*step as usize) < steps
                    && matches!(
                        (op, state),
                        (
                            PartialAggOp::Sum | PartialAggOp::Avg,
                            PartialStepState::FloatAgg(_)
                        ) | (
                            PartialAggOp::Min | PartialAggOp::Max,
                            PartialStepState::Extrema(_)
                        ) | (PartialAggOp::Count, PartialStepState::Count(_))
                            | (PartialAggOp::Group, PartialStepState::GroupPresent)
                    )
            })
            && group.steps.windows(2).all(|pair| pair[0].0 < pair[1].0)
    });
    if valid
        && batch.agg_op == op
        && batch.effective_steps as usize == steps
        && !batch.step_invariant
    {
        Ok(())
    } else {
        Err(ClusterHttpError::unavailable(
            "unexpected storage partial group or state",
        ))
    }
}

// The idle worker pool requires owned jobs. Share the immutable route and
// the two query-wide budgets, never a separate allowance for each peer.
struct PartialFanout {
    snapshot: RoutingTableSnapshot,
    rpc: PeerRpc,
    query_memory: Arc<QueryMemory>,
    window_planner: Arc<window_cost::Planner>,
    expression: String,
    labels: Vec<String>,
    op: PartialAggOp,
    steps: usize,
    grid: QueryGrid,
    range_grid: Option<RangeGrid>,
    scope: ScopeId,
    range: TimeRange,
    deadline: Instant,
    cancel: Arc<AtomicBool>,
    compact: bool,
    borrow_keys: bool,
    budget: QueryMemoryBudget,
    batches_held: Mutex<QueryReservation>,
    restart: std::sync::OnceLock<ClusterHttpError>,
}

impl PartialFanout {
    fn read(
        &self,
        node: hourwing_router::NodeQueryRpcPlan,
        local: Option<&ClusterRuntime>,
    ) -> Result<Option<Vec<PartialResult>>, ClusterHttpError> {
        let snapshot = &self.snapshot;
        let budget = &self.budget;
        let Self {
            grid,
            range_grid,
            scope,
            range,
            deadline,
            compact,
            ..
        } = *self;
        let mut results = Vec::new();
        // Pack co-located remote tablets into binary HWNW frames for all
        // eligible partial ops (RPC 33), avoiding per-tablet JSON byte arrays.
        // Older peers without RPC 33 return unknown-method and fall back cleanly.
        let mut use_node = node.target_node.0 != self.rpc.id;
        let mut pending = Vec::new().into_iter();
        let mut batch_sent = Instant::now();
        for (index, planned) in node.tablet_reads.iter().enumerate() {
            if let Err(err) = check_deadline_or_cancel(deadline, &self.cancel) {
                let _ = self.restart.set(err.clone());
                return Err(err);
            }
            // Once any worker requires a new snapshot, no partial
            // result from this fanout can contribute to the answer.
            if let Some(error) = self.restart.get() {
                return Err(error.clone());
            }
            let minimum = minimum_for(snapshot, planned)?;
            let mut sent = Instant::now();
            let remaining_ns = deadline
                .saturating_duration_since(sent)
                .as_nanos()
                .min(u128::from(PEER_RATE_NS)) as u64;
            let request = RateRequest {
                expression: self.expression.clone(),
                ts: grid.start,
                grid: range_grid,
                lookback: grid.lookback,
                subquery_step: grid.subquery_step,
                use_start_timestamps: grid.use_start_timestamps,
                group: planned.scope_group,
                tablet: planned.tablet_id,
                scope,
                minimum,
                range,
                remaining_ns,
            };
            if use_node && pending.len() == 0 {
                match self.read_node_window(
                    planned.target_node,
                    &request,
                    &node.tablet_reads[index + 1..],
                    snapshot,
                ) {
                    Ok(Some(replies)) => {
                        batch_sent = sent;
                        pending = replies.into_iter();
                    }
                    Ok(None) => {
                        use_node = false;
                        // Re-check cancellation before falling back from RPC 33 to RPC 12.
                        if let Err(err) = check_deadline_or_cancel(deadline, &self.cancel) {
                            let _ = self.restart.set(err.clone());
                            return Err(err);
                        }
                    }
                    Err(e) => {
                        if e.error_type == "unavailable" {
                            let _ = self.restart.set(e.clone());
                        }
                        return Err(e);
                    }
                }
            }
            let reply = if let Some(reply) = pending.next() {
                sent = batch_sent;
                Ok(reply)
            } else if planned.target_node.0 == self.rpc.id {
                let local_rt = local
                    .ok_or_else(|| ClusterHttpError::internal("local partial on remote worker"))?;
                let _read_permit = local_rt
                    .product()
                    .ok()
                    .map(|p| {
                        p.scheduler.acquire_local_read_with_cancel(
                            scope,
                            Some(deadline),
                            Some(&self.cancel),
                        )
                    })
                    .transpose()
                    .map_err(|msg| {
                        if msg == "query cancelled" {
                            ClusterHttpError::cancelled()
                        } else {
                            ClusterHttpError::timeout()
                        }
                    })?;
                local_rt.window_partial(request, compact, Some(&self.cancel))
            } else {
                match self
                    .rpc
                    .call_query_with_cancel(
                        planned.target_node.0,
                        peer_rpc::READ_PARTIAL_RATE,
                        &request,
                        &self.query_memory,
                        Some(&self.cancel),
                    )
                    .and_then(|raw| {
                        let mut reply: RateReply = peer_rpc::decode_reply(&raw)?;
                        if let RateReply::Partial { batch, _held, .. } = &mut reply {
                            let mut held = self.query_memory.reservation();
                            held.add(batch.capacity())?;
                            *_held = Some(held);
                        }
                        Ok(reply)
                    }) {
                    Ok(reply) => Ok(reply),
                    // A newer coordinator can still use the prior raw path during upgrade.
                    Err(error) if error.to_string() == "unknown data-plane RPC" => {
                        Ok(RateReply::UseRawEvaluator)
                    }
                    Err(error) => Err(query_rpc_error("rate partial RPC", error)),
                }
            }
            .inspect_err(|error| {
                if error.error_type == "unavailable" {
                    let _ = self.restart.set(error.clone());
                }
            })?;
            match reply {
                RateReply::UseRawEvaluator => return Ok(None),
                RateReply::CostLimit(message) => return Err(ClusterHttpError::cost_limit(message)),
                RateReply::Timeout => return Err(ClusterHttpError::timeout()),
                RateReply::Partial {
                    lease,
                    batch,
                    _held,
                } => {
                    if batch.len() > MAX_PARTIAL_BYTES
                        || lease.ticket.group != planned.scope_group
                        || lease.ticket.rate_scope != Some((scope, range))
                        || lease.ticket.ticket.tablet_id != planned.tablet_id
                        || lease.ticket.ticket.watermark.epoch != minimum.epoch
                        || lease.ticket.ticket.watermark.committed_seq < minimum.committed_seq
                    {
                        return Err(ClusterHttpError::unavailable(
                            "rate partial does not match the planned read",
                        ));
                    }
                    let batch = if self.borrow_keys {
                        // Keep the original reservation through the last borrowed key.
                        budget
                            .charge(batch.capacity())
                            .map_err(map_pushdown_error)?;
                        let held = _held.ok_or_else(|| {
                            ClusterHttpError::internal("missing window reservation")
                        })?;
                        PartialBody::Frame(batch, held)
                    } else {
                        let decoded = TabletPartialBatch::decode_bytes_bounded(&batch, budget)
                            .map_err(map_pushdown_error)?;
                        check_group_payload(&decoded, self.op, &self.labels, self.steps)?;
                        self.batches_held.lock().add(decoded.heap_bytes())?;
                        PartialBody::Decoded(decoded)
                    };
                    results.push((
                        planned.scope_group,
                        planned.tablet_id,
                        batch,
                        lease.at_coordinator(planned.target_node, sent),
                    ));
                }
            }
        }
        Ok(Some(results))
    }
}

impl ClusterRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn try_product_partials(
        &self,
        auth: &AuthorizedReadContext,
        snapshot: &RoutingTableSnapshot,
        expression: &str,
        expr: &parser::Expr,
        grid: QueryGrid,
        deadline: Instant,
        cancel: &Arc<AtomicBool>,
    ) -> Result<ProductPartialOutcome, ClusterHttpError> {
        QueryTiming::observe(|timing| {
            self.product_partials_with_timing(
                auth, snapshot, expression, expr, grid, deadline, cancel, timing,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn product_partials_with_timing(
        &self,
        auth: &AuthorizedReadContext,
        snapshot: &RoutingTableSnapshot,
        expression: &str,
        expr: &parser::Expr,
        grid: QueryGrid,
        deadline: Instant,
        cancel: &Arc<AtomicBool>,
        timing: &mut QueryTiming,
    ) -> Result<ProductPartialOutcome, ClusterHttpError> {
        check_deadline_or_cancel(deadline, cancel)?;
        if self.product.is_none() || expression.len() > MAX_PLAN_BYTES {
            return Ok(ProductPartialOutcome::Ineligible);
        }
        let [scope] = auth.authorized_scopes.as_slice() else {
            return Ok(ProductPartialOutcome::Ineligible);
        };
        let scope = *scope;
        if !plain_scope(snapshot, scope) {
            return Ok(ProductPartialOutcome::Ineligible);
        }
        let Some((spec, _)) = classify(expr, grid) else {
            return Ok(ProductPartialOutcome::Ineligible);
        };
        let window = if is_legacy_rate(&spec) {
            None
        } else {
            let plan =
                self.window_planner
                    .plan(scope, snapshot.catalog_version(), expression, &spec);
            if plan.ordinary() {
                // The ordinary read performs its own authorization, fanout,
                // coverage, matcher checks and ticket verification.
                timing.enter(Phase::PlannerBypass);
                return Ok(ProductPartialOutcome::Ordinary(plan));
            }
            Some(plan)
        };
        // The PromQL parser accepts larger regex programs than storage. Keep
        // the storage limit and let ordinary reads report the original error.
        if spec
            .matchers()
            .iter()
            .any(|m| matches!(m.op, MatchOp::Re | MatchOp::Nre))
            && compile_prom_matchers_for_storage(spec.matchers()).is_err()
        {
            return Ok(ProductPartialOutcome::Ineligible);
        }
        let range = TimeRange::inclusive(*spec.read_window.start(), *spec.read_window.end())
            .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;
        let fanout = hourwing_router::plan_query_fanout(
            auth,
            range.min_ts,
            range.max_ts,
            0,
            None,
            &QueryAstSummary::raw_selector(),
            PROMQL_PUSHDOWN_BUDGET_BYTES,
            snapshot,
        )
        .map_err(|e| {
            ClusterHttpError::from_client_error(e.to_client_response(auth.viewer_privilege()))
        })?;
        if fanout.spans_promotion_switch
            || fanout.tablet_reads.iter().any(|planned| {
                planned.role != SelectedReadRole::PrimaryLease
                    || planned.historical_fallback.is_some()
                    || planned.target_scopes != [scope]
                    || planned.effective_time_range != range
            })
        {
            return Ok(ProductPartialOutcome::Ineligible);
        }

        let product = self.product()?;
        let labels = &spec.grouping.labels;
        let op = spec.agg_op;
        let steps = spec.effective_steps.len();
        // Bound the series × steps across all participating tablets, even on a skewed route.
        let range_grid = (!grid.is_instant()).then(|| RangeGrid {
            end: grid.end,
            step: grid.step,
            tablet_work: PROMQL_MAX_EVAL_WORK / fanout.tablet_reads.len().max(1),
        });

        let compact = matches!(op, PartialAggOp::Min | PartialAggOp::Max);
        let borrow_keys = compact && grid.is_instant() && labels.len() == 1;
        let work = Arc::new(PartialFanout {
            snapshot: snapshot.clone(),
            rpc: product.rpc.clone(),
            query_memory: self.query_memory.clone(),
            window_planner: self.window_planner.clone(),
            expression: expression.to_owned(),
            labels: labels.clone(),
            op,
            steps,
            grid,
            range_grid,
            scope,
            range,
            deadline,
            cancel: Arc::clone(cancel),
            compact,
            borrow_keys,
            budget: QueryMemoryBudget::new(PROMQL_PUSHDOWN_BUDGET_BYTES),
            batches_held: Mutex::new(self.query_memory.reservation()),
            restart: std::sync::OnceLock::new(),
        });
        // Run the local owner (or one remote owner on a gateway) on this
        // thread. Other peers use the existing reusable RPC workers. Every
        // member still has at most one outstanding read per query.
        let mut owners = fanout.node_plans;
        if owners.is_empty() {
            return Ok(ProductPartialOutcome::Ineligible);
        }
        timing.enter(Phase::Fanout);
        let inline = owners.swap_remove(
            owners
                .iter()
                .position(|n| n.target_node.0 == product.rpc.id)
                .unwrap_or(0),
        );
        let has_workers = !owners.is_empty();
        let tasks = owners
            .into_iter()
            .map(|owner| {
                let work = Arc::clone(&work);
                move || work.read(owner, None)
            })
            .collect();
        let (first, others) = product
            .fanout
            .execute(
                || {
                    timing.enter(Phase::Inline);
                    let result = work.read(inline, Some(self));
                    if has_workers {
                        timing.enter(Phase::Wait);
                    }
                    result
                },
                tasks,
            )
            .map_err(|_| ClusterHttpError::internal("rate partial worker stopped"))?;
        timing.enter(Phase::Collect);
        let node_results = std::iter::once(first).chain(others);
        let budget = &work.budget;
        let batches_held = &work.batches_held;
        let mut results = Vec::new();
        let mut needs_evaluator = false;
        let mut exceeds_partial_budget = false;
        for node in node_results {
            match node {
                Ok(Some(node_results)) => results.extend(node_results),
                Ok(None) => needs_evaluator = true,
                Err(error) if error.error_type == "cost_limit" => exceeds_partial_budget = true,
                Err(error) => return Err(error),
            }
        }
        if needs_evaluator {
            // Older peers and low-reduction windows should take exactly the
            // same pinned-view path as a coordinator without this extension.
            timing.enter(Phase::Declined);
            return Ok(if let Some(plan) = window {
                plan.declined(&self.window_planner);
                ProductPartialOutcome::Ordinary(plan)
            } else {
                ProductPartialOutcome::UseRawEvaluator
            });
        }
        if exceeds_partial_budget {
            // A small selection can still fit the existing read path when a
            // tablet's broader physical scan would exceed the partial budget.
            timing.enter(Phase::PartialBudget);
            return Ok(if let Some(plan) = window {
                plan.declined(&self.window_planner);
                ProductPartialOutcome::Ordinary(plan)
            } else {
                ProductPartialOutcome::Ineligible
            });
        }
        check_deadline_or_cancel(deadline, cancel)?;
        timing.enter(Phase::Merge);
        results.sort_unstable_by_key(|(group, tablet, _, _)| (*group, *tablet));
        let mut tickets = Vec::with_capacity(results.len());
        let mut batches = Vec::new();
        let mut frames = Vec::new();
        let mut reservations = Vec::new();
        for (_, _, batch, ticket) in results {
            tickets.push(ticket);
            match batch {
                PartialBody::Decoded(batch) => batches.push(batch),
                PartialBody::Frame(bytes, held) => {
                    frames.push(bytes);
                    reservations.push(held);
                }
            }
        }
        let merged = if borrow_keys {
            // A dictionary slot references at least a four-byte length in
            // the input. Only one frame's reference table is live at a time.
            let longest = frames.iter().map(Vec::len).max().unwrap_or(0);
            batches_held.lock().add((longest / 4) * size_of::<&str>())?;
            hourwing_promql::pushdown::CompactExtrema::merge(op, &labels[0], &frames, budget)
                .map(|(rows, counts)| (PromResult::Extrema(rows), counts))
        } else {
            try_merge_tablet_partials(&spec, &batches, budget).map(|value| {
                (
                    PromResult::General(value),
                    batches.iter().map(|b| b.groups.len()).collect(),
                )
            })
        };
        let (merged, counts) = match merged {
            Ok(pair) => pair,
            Err(PushdownError::MemoryBudgetExceeded { .. }) => {
                timing.enter(Phase::MergeBudget);
                return Ok(ProductPartialOutcome::Ineligible);
            }
            Err(error) => return Err(map_pushdown_error(error)),
        };
        let points = match &merged {
            PromResult::Extrema(rows) if grid.is_instant() => rows.iter().len(),
            PromResult::General(Value::Vector(values)) if grid.is_instant() => values.len(),
            PromResult::General(Value::Matrix(rows)) if !grid.is_instant() => {
                rows.iter().map(|row| row.samples.len()).sum()
            }
            _ => {
                return Err(ClusterHttpError::internal(
                    "unexpected rate partial result type",
                ))
            }
        };
        if points > PROMQL_MAX_POINTS {
            return Err(ClusterHttpError::cost_limit("point budget exceeded"));
        }
        Ok(ProductPartialOutcome::Complete {
            value: merged,
            tickets,
            rate: is_rate(&spec),
            sample_next: window.and_then(|plan| plan.feedback(&spec, &counts)),
        })
    }

    pub(super) fn reply_rate_partial_with_cancel(
        &self,
        request: RateRequest,
        cancel: Option<&AtomicBool>,
    ) -> std::io::Result<bytes::Bytes> {
        let response = self
            .window_partial(request, false, cancel)
            .map_err(|error| self.after_storage_failure(error))
            .map_or_else(
                |error| match error.error_type {
                    "cost_limit" => Ok(RateReply::CostLimit(error.message)),
                    "timeout" => Ok(RateReply::Timeout),
                    _ => Err(error.message),
                },
                Ok,
            );
        let raw = peer_rpc::reply(response.as_ref().map_err(Clone::clone))?;
        Ok(self.query_memory.reservation().bind(raw)?)
    }

    pub(super) fn verify_rate_scope(
        &self,
        snapshot: &RoutingTableSnapshot,
        pool: &PersistentTabletPool<RealFs, SystemMonoClock>,
        ticket: &ProductReadTicket,
        scope: ScopeId,
        range: TimeRange,
    ) -> Result<(), ClusterHttpError> {
        let tablet = ticket.ticket.tablet_id;
        let coverage = pool.tablet_coverage(tablet).map_err(rate_storage_error)?;
        if !plain_scope(snapshot, scope)
            || snapshot.owned_time_ranges_for_tablet(ticket.group, tablet, &[scope], range)
                != [range]
            || coverage.evaluate_query(ticket.ticket.watermark.committed_seq, range)
                != CoverageCheck::Complete
        {
            return Err(ClusterHttpError::unavailable(
                "rate partial scope placement or coverage changed",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    fn rate_partial(&self, request: RateRequest) -> Result<RateReply, ClusterHttpError> {
        self.window_partial(request, false, None)
    }

    // A new primary can install its grant while another reader is still fetching
    // routes. A same-epoch lease refusal alone says nothing about cache age.
    fn rate_route_behind(
        &self,
        snapshot: &RoutingTableSnapshot,
        node: &StorageNode,
        fence: &TabletFenceState,
        request: &RateRequest,
    ) -> bool {
        let epoch = request.minimum.epoch;
        fence.role == TabletRole::Primary
            && fence.installed_epoch == epoch
            && fence.fenced_epoch == epoch
            && snapshot
                .group_topology(request.group)
                .and_then(|group| group.tablet_for_slot(SlotId(fence.slot_range.start)))
                .is_ok_and(|route| {
                    route.tablet_id == request.tablet
                        && route.slot_range == fence.slot_range
                        && route.epoch < epoch
                })
            && node
                .leases
                .read()
                .get(&request.tablet)
                .is_some_and(|lease| {
                    lease
                        .check_before_read(epoch, fence.committed_seq, None, self.clock.as_ref())
                        .is_ok()
                })
    }

    fn window_partial(
        &self,
        request: RateRequest,
        compact: bool,
        cancel: Option<&AtomicBool>,
    ) -> Result<RateReply, ClusterHttpError> {
        let mut current = Some(|| {
            self.control_plane
                .current_routing_snapshot(self.clock.now())
        });
        self.window_partial_with_refresh(request, compact, cancel, &mut current)
    }

    fn window_partial_with_refresh(
        &self,
        request: RateRequest,
        compact: bool,
        cancel: Option<&AtomicBool>,
        current: &mut Option<impl FnOnce() -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError>>,
    ) -> Result<RateReply, ClusterHttpError> {
        if let Ok(product) = self.product() {
            product.writes.record_query();
        }
        if request.expression.len() > MAX_PLAN_BYTES {
            return Ok(RateReply::UseRawEvaluator);
        }
        let (end, step) = match request.grid {
            None => (request.ts, 0),
            Some(grid) if grid.step > 0 && grid.end >= request.ts => (grid.end, grid.step),
            Some(_) => return Err(ClusterHttpError::bad_data("invalid rate partial grid")),
        };
        let grid = QueryGrid::new(
            request.ts,
            end,
            step,
            request.lookback,
            request.subquery_step,
        )
        .with_start_timestamps(request.use_start_timestamps)
        .with_max_steps(PROMQL_MAX_STEPS);
        let parsed =
            parser::parse_query(&request.expression).map_err(ClusterHttpError::execution)?;
        let Some((mut spec, metric)) = classify(parsed.expr(), grid) else {
            return Ok(RateReply::UseRawEvaluator);
        };
        let range = TimeRange::inclusive(*spec.read_window.start(), *spec.read_window.end())
            .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;
        if request.range != range {
            return Err(ClusterHttpError::bad_data("rate partial window mismatch"));
        }
        let deadline =
            Instant::now() + Duration::from_nanos(request.remaining_ns.min(PEER_RATE_NS));
        let check_read = || {
            let Some(flag) = cancel else {
                return check_deadline(deadline);
            };
            check_deadline_or_cancel(deadline, flag).inspect_err(|err| {
                if err.error_type == "cancelled" {
                    self.record_storage_read_cancelled_in_scan();
                }
            })
        };
        check_read()?;
        let (id, node) = self.product_node()?;
        let scope_owned = |snap: &RoutingTableSnapshot| {
            plain_scope(snap, request.scope)
                && snap.owned_time_ranges_for_tablet(
                    request.group,
                    request.tablet,
                    &[request.scope],
                    range,
                ) == [range]
        };
        const SCOPE_CHANGED: &str = "rate partial scope placement changed";
        const PRIMARY_CHANGED: &str = "rate partial primary placement changed";
        let mut refresh = |reason: &'static str| {
            check_read()?;
            let fetch = current
                .take()
                .ok_or_else(|| ClusterHttpError::unavailable(reason))?;
            let result = fetch();
            check_read()?;
            let fresh = result.map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
            if !scope_owned(&fresh) {
                return Err(ClusterHttpError::unavailable(SCOPE_CHANGED));
            }
            Ok(fresh)
        };
        let mut snapshot = self.refresh_snapshot()?;
        if !scope_owned(&snapshot) {
            snapshot = refresh(SCOPE_CHANGED)?;
        }

        const IN_FLIGHT_COMMIT_WAIT: Duration = Duration::from_millis(250);
        enum RatePinOutcome<T> {
            Ready(T),
            Ineligible,
            WaitInFlightCommit,
        }

        let mut commit_wait_deadline = deadline.min(Instant::now() + IN_FLIGHT_COMMIT_WAIT);
        let (ticket, disk) = loop {
            check_read()?;
            let commit_gen = node.commit_notify.current();
            let outcome = {
                let mut pool = node.pool.read();
                let mut fence = rate_fence(&pool, request.tablet)?;
                let mut route = active_primary(&snapshot, request.group, id, fence);
                if route.is_none() && self.rate_route_behind(&snapshot, node, fence, &request) {
                    drop(pool);
                    snapshot = refresh(PRIMARY_CHANGED)?;
                    pool = node.pool.read();
                    check_read()?;
                    fence = rate_fence(&pool, request.tablet)?;
                    route = active_primary(&snapshot, request.group, id, fence);
                }
                let route = route.ok_or_else(|| ClusterHttpError::unavailable(PRIMARY_CHANGED))?;
                let minimum = route
                    .secondary
                    .as_ref()
                    .map_or(request.minimum.committed_seq, |secondary| {
                        secondary.committed_seq.max(request.minimum.committed_seq)
                    });
                let coverage = pool
                    .tablet_coverage(request.tablet)
                    .map_err(rate_storage_error)?;
                if fence.installed_epoch != request.minimum.epoch
                    || fence.committed_seq < minimum
                    || coverage.evaluate_query(fence.committed_seq, range)
                        != CoverageCheck::Complete
                {
                    if fence.installed_epoch == request.minimum.epoch
                        && fence.committed_seq < minimum
                        && fence.durable_seq >= minimum
                        && Instant::now() < deadline
                    {
                        RatePinOutcome::WaitInFlightCommit
                    } else {
                        return Err(ClusterHttpError::unavailable(
                            "rate partial committed coverage unavailable",
                        ));
                    }
                } else {
                    let ticket = node
                        .leases
                        .read()
                        .get(&request.tablet)
                        .ok_or_else(|| ClusterHttpError::unavailable("rate partial lease missing"))?
                        .check_before_read(
                            request.minimum.epoch,
                            fence.committed_seq,
                            Some(minimum),
                            self.clock.as_ref(),
                        )
                        .map_err(rate_storage_error)?;
                    let pinned = if request.grid.is_none() && is_legacy_rate(&spec) {
                        pool.pin_instant_rate_read(
                            request.tablet,
                            request.scope,
                            ticket.watermark,
                            range,
                        )
                    } else {
                        pool.pin_rate_read(request.tablet, request.scope, ticket.watermark, range)
                    };
                    match pinned {
                        Ok(disk) => RatePinOutcome::Ready((ticket, disk)),
                        Err(RateReadError::Ineligible) => RatePinOutcome::Ineligible,
                        Err(error) => return Err(map_rate_read_error(error)),
                    }
                }
            };
            match outcome {
                RatePinOutcome::Ready(pinned) => break pinned,
                RatePinOutcome::Ineligible => return Ok(RateReply::UseRawEvaluator),
                RatePinOutcome::WaitInFlightCommit => {
                    // Keep the same required watermark while this tablet's
                    // writer is active. Restarting the entire fanout can chase
                    // successive commits. Consult the queue outside the pool.
                    let now = Instant::now();
                    if now >= commit_wait_deadline {
                        if now >= deadline || !self.product()?.writes.active_on(request.tablet) {
                            return Err(ClusterHttpError::unavailable(
                                "rate partial committed coverage unavailable",
                            ));
                        }
                        commit_wait_deadline = deadline.min(now + IN_FLIGHT_COMMIT_WAIT);
                    }
                    if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                        self.record_storage_read_cancelled_in_scan();
                        return Err(ClusterHttpError::cancelled());
                    }
                    let wait_cap = if cancel.is_some() {
                        commit_wait_deadline.min(Instant::now() + Duration::from_millis(25))
                    } else {
                        commit_wait_deadline
                    };
                    let _ = node.commit_notify.wait_until(commit_gen, wait_cap);
                }
            }
        };

        let finish = |batch, held| -> Result<RateReply, ClusterHttpError> {
            let mut lease = self.ticket_lease(request.group, ticket, self.product()?);
            lease.ticket.rate_scope = Some((request.scope, range));
            self.receive_verify(&lease.ticket)?;
            check_read()?;
            Ok(RateReply::Partial {
                lease,
                batch,
                _held: Some(held),
            })
        };
        let mut held = self.query_memory.reservation();
        let window = disk.window();
        if let Some(window) = &window {
            if let Some(batch) = node.rate_replies.read(window, &request, &mut held)? {
                return finish(batch, held);
            }
        }
        let is_cancelled = || cancel.is_some_and(|flag| flag.load(Ordering::Relaxed));
        let expired =
            || Instant::now() >= deadline || self.clock.now() >= ticket.deadline || is_cancelled();
        let directory = disk.directory();
        let required: Vec<_> = spec
            .matchers()
            .iter()
            .filter(|m| m.op == MatchOp::Eq && m.name != "__name__" && !m.value.is_empty())
            .map(|m| (m.name.as_str(), m.value.as_str()))
            .collect();
        let scan = match disk.prepare_with_equalities(
            metric,
            &required,
            request.use_start_timestamps,
            &expired,
        ) {
            Ok(scan) => scan,
            Err(RateReadError::Ineligible) => return Ok(RateReply::UseRawEvaluator),
            Err(RateReadError::Timeout) if is_cancelled() => {
                self.record_storage_read_cancelled_in_scan();
                return Err(ClusterHttpError::cancelled());
            }
            Err(error) => return Err(map_rate_read_error(error)),
        };

        // The scan checks the exact name. Evaluate other matchers before
        // interning just the grouping keys passed to the streaming evaluator.
        let legacy_rate = is_legacy_rate(&spec);
        let unbounded_counter = is_counter_extrap(&spec);
        let reject_negative = is_counter_nonneg(&spec);
        let selector = match &mut spec.operand {
            SeriesLocalOperand::RangeFunction { selector, .. }
            | SeriesLocalOperand::InstantSelector(selector) => selector,
        };
        let mut filters = std::mem::take(&mut selector.matchers);
        filters.retain(|m| m.name != "__name__");
        filters.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let budget = QueryMemoryBudget::new(PROMQL_PUSHDOWN_BUDGET_BYTES);
        let symbols = GroupSymbols::new(&budget, &spec.grouping.labels, &filters);
        let read_budget = if unbounded_counter {
            None
        } else {
            let tablets = snapshot
                .resolve_query_tablets_for_scope(request.scope, range)
                .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
            Some(window_share(tablets.len()))
        };
        // A single extremum can replace a whole input window, even when
        // every series has a different key. Compare bytes in that case.
        let compare_bytes = compact
            && grid.is_instant()
            && matches!(spec.agg_op, PartialAggOp::Min | PartialAggOp::Max);
        let input_budget = read_budget
            .as_ref()
            .map(|b| (b.remaining_label_bytes, b.remaining_rows));
        let mut cursor = RateCursor {
            scan,
            scope: request.scope,
            series_left: request.grid.map_or(usize::MAX, |grid| {
                grid.tablet_work.min(PROMQL_MAX_EVAL_WORK) / spec.effective_steps.len().max(1)
            }),
            directory: &directory,
            symbols: &symbols,
            expired,
            scratch: self.query_memory.reservation(),
            busy: false,
            points: Vec::new(),
            samples: Vec::new(),
            labels: Vec::with_capacity(symbols.labels.len()),
            read_budget,
            reject_negative,
            compare_bytes,
            selected: 0,
            refusal: None,
        };
        // The compact path keeps the same pinned scan and cumulative read
        // limits across all pages. Once consumed, a scan is never restarted
        // here. A decline restarts the entire query on the ordinary path.
        if let [label] = spec.grouping.labels.as_slice() {
            if let Some(eval) =
                hourwing_promql::pushdown::InstantWindow::new(&spec).filter(|_| compare_bytes)
            {
                let result = extrema::scan(&mut cursor, eval, spec.agg_op, label, &mut held);
                if is_cancelled() {
                    self.record_storage_read_cancelled_in_scan();
                    return Err(ClusterHttpError::cancelled());
                }
                if let Some(reply) = cursor.check_refusal()? {
                    return Ok(reply);
                }
                let Some((groups, batch)) = result? else {
                    return Ok(RateReply::UseRawEvaluator);
                };
                if groups > 32
                    && groups > cursor.selected / 2
                    && !compact_saves_bytes(cursor.input_bytes(input_budget), batch.len())
                {
                    return Ok(RateReply::UseRawEvaluator);
                }
                return finish(batch, held);
            }
        }
        let result = match hourwing_promql::pushdown::ProjectedExtrema::new(&spec, &budget) {
            Some(mut groups) if compare_bytes => (|| {
                while cursor.select(None)? {
                    groups.push(&cursor.labels, &cursor.points)?;
                }
                groups.finish(&symbols)
            })(),
            _ => execute_tablet_partial(&spec, &symbols, &mut cursor, &budget),
        };
        if is_cancelled() {
            self.record_storage_read_cancelled_in_scan();
            return Err(ClusterHttpError::cancelled());
        }
        if let Some(reply) = cursor.check_refusal()? {
            return Ok(reply);
        }
        let selected = cursor.selected;
        let raw = cursor.input_bytes(input_budget);
        drop(cursor);
        let partial = result.map_err(map_pushdown_error)?;
        // Do not ship a large near-identity state table. Keep tiny tablets
        // eligible so one sparse partition cannot veto a useful reduction.
        let wide = !legacy_rate && partial.groups.len() > 32 && partial.groups.len() > selected / 2;
        if wide && (!compare_bytes || partial.heap_bytes() > MAX_PARTIAL_BYTES) {
            return Ok(RateReply::UseRawEvaluator);
        }
        if partial.heap_bytes() > MAX_PARTIAL_BYTES {
            return Err(ClusterHttpError::cost_limit(
                "rate partial wire budget exceeded",
            ));
        }
        let mut partial_held = self.query_memory.reservation();
        partial_held.add(partial.heap_bytes())?;
        let batch = partial.encode_bytes();
        if wide && !compact_saves_bytes(raw, batch.len()) {
            return Ok(RateReply::UseRawEvaluator);
        }
        if batch.len() > MAX_PARTIAL_BYTES {
            return Err(ClusterHttpError::cost_limit(
                "rate partial wire budget exceeded",
            ));
        }
        held.add(batch.capacity())?;
        if let Some(window) = &window {
            node.rate_replies.save(window, &request, &batch);
        }
        finish(batch, held)
    }
}

fn compact_saves_bytes(raw: usize, encoded: usize) -> bool {
    // Require a margin for decode, grouping and the per-tablet envelope.
    encoded.saturating_add(128).saturating_mul(2) <= raw
}

fn rate_fence(
    pool: &PersistentTabletPool<RealFs, SystemMonoClock>,
    tablet: TabletId,
) -> Result<&TabletFenceState, ClusterHttpError> {
    check_product_storage_health(pool)?;
    pool.tablet_fence_state(tablet).map_err(rate_storage_error)
}

fn rate_storage_error(error: ContractError) -> ClusterHttpError {
    ClusterHttpError::unavailable(error.to_string())
}

fn map_rate_read_error(error: RateReadError) -> ClusterHttpError {
    match error {
        RateReadError::Storage(error) => rate_storage_error(error),
        RateReadError::Budget => {
            ClusterHttpError::cost_limit("rate partial scan memory budget exceeded")
        }
        RateReadError::Timeout => ClusterHttpError::timeout(),
        RateReadError::Ineligible => ClusterHttpError::internal("unhandled rate partial refusal"),
    }
}

const RATE_TYPE_LABEL: &str = "__type__";
const RATE_UNIT_LABEL: &str = "__unit__";

struct GroupSymbols<'a> {
    labels: Vec<&'a str>,
    filters: &'a [PromMatcher],
    last_label: &'a str,
    values: RefCell<(Vec<&'a str>, BTreeMap<&'a str, SymbolId>)>,
    budget: &'a QueryMemoryBudget,
}

enum Projection {
    Selected(usize),
    Filtered,
    Metadata,
}

impl<'a> GroupSymbols<'a> {
    fn new(
        budget: &'a QueryMemoryBudget,
        labels: &'a [String],
        filters: &'a [PromMatcher],
    ) -> Self {
        let mut names: Vec<_> = labels.iter().map(String::as_str).collect();
        names.sort_unstable();
        names.dedup();
        let last_label = names
            .last()
            .copied()
            .unwrap_or_default()
            .max(filters.last().map_or("", |m| m.name.as_str()))
            .max(RATE_TYPE_LABEL)
            .max(RATE_UNIT_LABEL);
        let ids = names
            .iter()
            .enumerate()
            .map(|(i, &k)| (k, SymbolId(i as u32)))
            .collect();
        Self {
            labels: names.clone(),
            filters,
            last_label,
            values: RefCell::new((names, ids)),
            budget,
        }
    }

    // Merge the sorted predicates with the canonical label stream. Evaluate
    // absent labels against "" including repeated matchers on the same name.
    // Filter-only values and rejected group keys never enter the dictionary.
    fn project(
        &self,
        directory: &'a ReplicaSeriesDirectory,
        id: SeriesId,
        charge_all_labels: bool,
        out: &mut Vec<(SymbolId, SymbolId)>,
        single: Option<&mut &'a str>,
    ) -> Result<Projection, PushdownError> {
        out.clear();
        let mut keys = [None; MAX_GROUP_LABELS];
        let mut filters = self.filters;
        let mut metadata = false;
        let mut matched = true;
        let mut label_bytes = 0;
        let found = self.visit_labels(directory, id, charge_all_labels, |name, value| {
            label_bytes += name.len() + value.len();
            while let Some((matcher, rest)) = filters.split_first() {
                if matcher.name.as_str() > name {
                    break;
                }
                filters = rest;
                if !matcher.matches(if matcher.name == name { value } else { "" }) {
                    matched = false;
                    return false;
                }
            }
            if matches!(name, RATE_TYPE_LABEL | RATE_UNIT_LABEL) {
                metadata = true;
            }
            if !value.is_empty() {
                if let Ok(i) = self.labels.binary_search(&name) {
                    keys[i] = Some(value);
                }
            }
            true
        });
        if !found {
            return Err(PushdownError::Codec(
                "missing partial series definition".into(),
            ));
        }
        if !matched || !filters.iter().all(|m| m.matches("")) {
            return Ok(Projection::Filtered);
        }
        if metadata {
            return Ok(Projection::Metadata);
        }
        if let Some(slot) = single {
            debug_assert_eq!(self.labels.len(), 1);
            *slot = keys[0].unwrap_or_default();
            return Ok(Projection::Selected(label_bytes));
        }
        for (i, key) in keys[..self.labels.len()].iter().enumerate() {
            if let Some(value) = key {
                out.push((SymbolId(i as u32), self.intern(value)?));
            }
        }
        Ok(Projection::Selected(label_bytes))
    }

    fn visit_labels(
        &self,
        directory: &'a ReplicaSeriesDirectory,
        id: SeriesId,
        charge_all_labels: bool,
        mut visit: impl FnMut(&'a str, &'a str) -> bool,
    ) -> bool {
        // Canonical names are strictly increasing. Process the boundary itself
        // before stopping: it can be the group key or a reason to fall back.
        directory.visit_labels(id, |name, value| {
            visit(name, value) && (charge_all_labels || name < self.last_label)
        })
    }

    fn intern(&self, text: &'a str) -> Result<SymbolId, PushdownError> {
        let mut values = self.values.borrow_mut();
        if let Some(&id) = values.1.get(text) {
            return Ok(id);
        }
        self.budget.charge(64 + text.len() + size_of::<&str>())?;
        let id = SymbolId(
            u32::try_from(values.0.len())
                .map_err(|_| PushdownError::Codec("rate group symbol overflow".into()))?,
        );
        values.0.push(text);
        values.1.insert(text, id);
        Ok(id)
    }

    // Decline early if one grouping label has distinct keys throughout
    // the prefix and sampled values have singleton postings. This is a
    // cost hint only. A false positive restarts the complete ordinary read.
    fn likely_unique(&self, directory: &ReplicaSeriesDirectory, scope: ScopeId) -> bool {
        let [name] = self.labels.as_slice() else {
            return false;
        };
        let values = self.values.borrow();
        // Symbol zero is the label name. A collision with a value is safe to
        // miss here, since the full reduction check still runs at the end.
        values.0.len() == UNIQUE_PREFIX + 1
            && values.0[1..].iter().step_by(UNIQUE_PREFIX / 8).all(|v| {
                directory
                    .narrow_exact_candidates(scope, name, v)
                    .is_some_and(|ids| ids.len() == 1)
            })
    }
}

impl SymbolResolver for GroupSymbols<'_> {
    fn resolve(&self, id: SymbolId) -> Option<&str> {
        self.values.borrow().0.get(id.0 as usize).copied()
    }
}

struct RateCursor<'a, T> {
    scan: RateReadScan<RealFs>,
    scope: ScopeId,
    series_left: usize,
    selected: usize,
    compare_bytes: bool,
    reject_negative: bool,
    read_budget: Option<StreamReadBudget>,
    directory: &'a ReplicaSeriesDirectory,
    symbols: &'a GroupSymbols<'a>,
    expired: T,
    scratch: QueryReservation,
    busy: bool,
    points: Vec<(i64, f64)>,
    samples: Vec<PromSample>,
    labels: Vec<(SymbolId, SymbolId)>,
    refusal: Option<RateReadError>,
}

fn rate_sample(&(timestamp, value): &(i64, f64)) -> PromSample {
    PromSample {
        timestamp,
        start_timestamp: 0,
        value: SampleValue::Float(value),
    }
}

// Adjacent series often have the same number of scrapes. In that case
// overwrite the private scratch while checking the origin winners. Otherwise
// defer rebuilding the vector until after label validation, as before.
fn validate_and_reuse(points: &[(i64, f64)], samples: &mut [PromSample], counter: bool) -> bool {
    // Keep stale markers for the executor's matrix-window filtering.
    let eligible = |&(_, value): &(i64, f64)| {
        (value.is_finite() && (!counter || value >= 0.0))
            || value.to_bits() == hourwing_promql::STALE_NAN
    };
    if samples.len() != points.len() {
        return points.iter().all(eligible);
    }
    for (point, sample) in points.iter().zip(samples) {
        if !eligible(point) {
            return false;
        }
        *sample = rate_sample(point);
    }
    true
}

impl<'a, T: Fn() -> bool> RateCursor<'a, T> {
    fn check_refusal(&mut self) -> Result<Option<RateReply>, ClusterHttpError> {
        if self.busy {
            return Err(QueryBusy.into());
        }
        match self.refusal.take() {
            None => Ok(None),
            Some(RateReadError::Ineligible) => Ok(Some(RateReply::UseRawEvaluator)),
            Some(error) => Err(map_rate_read_error(error)),
        }
    }

    fn input_bytes(&self, initial: Option<(usize, usize)>) -> usize {
        initial
            .zip(self.read_budget.as_ref())
            .map_or(0, |((labels, rows), left)| {
                16 * self.selected
                    + (labels - left.remaining_label_bytes)
                    + 8 * (rows - left.remaining_rows)
            })
    }

    // Each reader, including the direct extrema fold, consumes the same
    // pinned winners and pays the full label, row and work charges.
    fn select(&mut self, mut single: Option<&mut &'a str>) -> Result<bool, PushdownError> {
        loop {
            let id = match self.scan.next_series(&mut self.points, &self.expired) {
                Ok(Some(id)) => id,
                Ok(None) => return Ok(false),
                Err(error) => {
                    self.refusal = Some(error);
                    return Err(PushdownError::Eval(EvalError::new(
                        "partial scan interrupted",
                    )));
                }
            };
            if self.series_left == 0 {
                self.refusal = Some(RateReadError::Ineligible);
                return Err(PushdownError::Eval(EvalError::new(
                    "partial range work limit",
                )));
            }
            self.series_left -= 1;
            // Charge the scan scratch even when every series is filtered out.
            if self
                .scratch
                .resize(
                    vec_bytes(&self.points) + vec_bytes(&self.samples) + vec_bytes(&self.labels),
                )
                .is_err()
            {
                self.busy = true;
                return Err(PushdownError::Eval(EvalError::new(QUERY_BUSY)));
            }
            match self.symbols.project(
                self.directory,
                id,
                self.read_budget.is_some(),
                &mut self.labels,
                single.as_deref_mut(),
            )? {
                Projection::Filtered => continue,
                Projection::Metadata => {
                    self.refusal = Some(RateReadError::Ineligible);
                    return Err(PushdownError::Eval(EvalError::new(
                        "metadata requires raw evaluation",
                    )));
                }
                Projection::Selected(label_bytes) => {
                    if let Some(budget) = &mut self.read_budget {
                        if budget
                            .charge_series_and_label_bytes(label_bytes)
                            .and_then(|()| budget.charge_rows(self.points.len()))
                            .is_err()
                        {
                            self.refusal = Some(RateReadError::Ineligible);
                            return Err(PushdownError::Eval(EvalError::new(
                                "partial read share exceeded",
                            )));
                        }
                    }
                    break;
                }
            }
        }
        self.selected += 1;
        if self.read_budget.is_some()
            && !self.compare_bytes
            && self.selected == UNIQUE_PREFIX
            && self.symbols.likely_unique(self.directory, self.scope)
        {
            self.refusal = Some(RateReadError::Ineligible);
            return Err(PushdownError::Eval(EvalError::new("low window reduction")));
        }
        if !validate_and_reuse(&self.points, &mut self.samples, self.reject_negative) {
            self.refusal = Some(RateReadError::Ineligible);
            return Err(PushdownError::Eval(EvalError::new(
                "float requires raw evaluation",
            )));
        }
        Ok(true)
    }

    fn materialize_samples(&mut self) -> Result<(), PushdownError> {
        if self.samples.len() != self.points.len() {
            self.samples.clear();
            self.samples.extend(self.points.iter().map(rate_sample));
        }
        if self
            .scratch
            .resize(vec_bytes(&self.points) + vec_bytes(&self.samples) + vec_bytes(&self.labels))
            .is_err()
        {
            self.busy = true;
            return Err(PushdownError::Eval(EvalError::new(QUERY_BUSY)));
        }
        Ok(())
    }
}

impl<T: Fn() -> bool> InternedSeriesCursor for RateCursor<'_, T> {
    fn next_series(&mut self) -> Result<Option<InternedSeries<'_>>, PushdownError> {
        if !self.select(None)? {
            return Ok(None);
        }
        self.materialize_samples()?;
        Ok(Some(InternedSeries {
            labels: &self.labels,
            samples: &self.samples,
        }))
    }
}

#[cfg(test)]
pub(super) fn read_test_counter(
    runtime: &ClusterRuntime,
    epoch: Epoch,
    remaining_ns: u64,
) -> Result<(), ClusterHttpError> {
    let reply = runtime.rate_partial(RateRequest {
        expression: "sum(rate(requests_total[5m]))".into(),
        ts: 600_000,
        grid: Some(RangeGrid {
            end: 660_000,
            step: 60_000,
            tablet_work: 1024,
        }),
        lookback: 300_000,
        subquery_step: 60_000,
        use_start_timestamps: false,
        group: ScopeGroupId::SHARED,
        tablet: TabletId(1),
        scope: ScopeId::DEFAULT,
        minimum: ReadWatermark::new(epoch, TabletSeq::ZERO),
        range: TimeRange::inclusive(300_000, 660_000).unwrap(),
        remaining_ns,
    })?;
    assert!(matches!(reply, RateReply::Partial { .. }));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_promql::pushdown::{ExportedGroupPartial, FloatPartial};

    #[test]
    fn window_paged_float_winners_match_the_step_evaluator_bit_for_bit() {
        let stale = f64::from_bits(hourwing_promql::STALE_NAN);
        for function in ["max", "min", "avg", "last", "count"] {
            let expr =
                format!("max by (device) ({function}_over_time(sensor[1m] offset -59s999ms))");
            let (mut spec, _) = classify(
                &parser::parse(&expr).unwrap(),
                QueryGrid::instant(0, 300_000, 60_000),
            )
            .unwrap();
            let SeriesLocalOperand::RangeFunction { selector, .. } = &mut spec.operand else {
                unreachable!()
            };
            selector.matchers.clear();
            let mut generic = hourwing_promql::pushdown::InstantWindow::new(&spec).unwrap();
            let direct = generic.float_extremum();
            assert_eq!(direct.is_some(), matches!(function, "max" | "min"));
            let Some(direct) = direct else { continue };
            for points in [
                vec![],
                vec![(0, stale)],
                vec![
                    (-1, 99.),
                    (0, -0.),
                    (1, stale),
                    (59_999, 0.),
                    (60_000, -99.),
                ],
                vec![(-1, -99.), (0, 8.), (1, 7.), (59_999, -3.), (60_000, 99.)],
            ] {
                let samples: Vec<_> = points.iter().map(rate_sample).collect();
                assert_eq!(
                    direct.evaluate(&points).map(f64::to_bits),
                    generic.evaluate(&samples).unwrap().map(f64::to_bits)
                );
            }
        }
    }

    #[test]
    fn window_projected_extrema_keep_winner_bits_and_release_group_memory() {
        use hourwing_promql::pushdown::ProjectedExtrema;
        let stale = f64::from_bits(hourwing_promql::STALE_NAN);
        let mut symbols = SymbolDictionary::default();
        let key = [(symbols.intern("zone"), symbols.intern("east"))];
        for outer in ["min", "max"] {
            for inner in ["min", "max"] {
                let expr = format!("{outer} by (rack, zone) ({inner}_over_time(sensor[1m]))");
                let (mut spec, _) = classify(
                    &parser::parse(&expr).unwrap(),
                    QueryGrid::instant(60_000, 300_000, 60_000),
                )
                .unwrap();
                let SeriesLocalOperand::RangeFunction { selector, .. } = &mut spec.operand else {
                    unreachable!()
                };
                selector.matchers.clear();
                let budget = QueryMemoryBudget::new(4096);
                let mut acc = ProjectedExtrema::new(&spec, &budget).unwrap();
                acc.push(&[], &[(1, stale)]).unwrap();
                assert_eq!(budget.used_bytes(), 0);
                acc.push(
                    &key,
                    &[(0, 42.), (1, stale), (2, -0.), (60_000, 0.), (60_001, -42.)],
                )
                .unwrap();
                let used = budget.used_bytes();
                assert!(used > 0);
                acc.push(&key, &[(3, 0.)]).unwrap();
                assert_eq!(budget.used_bytes(), used);
                let batch = acc.finish(&symbols).unwrap();
                assert_eq!(batch.groups.len(), 1);
                let [(0, PartialStepState::Extrema(v))] = batch.groups[0].steps.as_slice() else {
                    panic!()
                };
                assert_eq!(v.to_bits(), (-0.0f64).to_bits());
                assert_eq!(budget.used_bytes(), batch.heap_bytes());
                let small = QueryMemoryBudget::new(used);
                let mut limited = ProjectedExtrema::new(&spec, &small).unwrap();
                limited.push(&key, &[(1, 4.)]).unwrap();
                assert!(limited.push(&[], &[(1, 5.)]).is_err());
                drop(limited);
                assert_eq!(small.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn rate_scratch_preserves_winning_bits_and_raw_fallback() {
        let stale = f64::from_bits(hourwing_promql::STALE_NAN);
        let points = [(3, 9.0), (7, -0.0), (8, stale), (12, 1.0)];
        let mut samples = vec![rate_sample(&(0, 42.0)); points.len()];
        let bytes = vec_bytes(&samples);
        assert!(validate_and_reuse(&points, &mut samples, true));
        for (sample, (timestamp, value)) in samples.iter().zip(points) {
            let SampleValue::Float(actual) = &sample.value else {
                panic!("expected a float");
            };
            assert_eq!((sample.timestamp, sample.start_timestamp), (timestamp, 0));
            assert_eq!(actual.to_bits(), value.to_bits());
        }
        assert_eq!(vec_bytes(&samples), bytes);
        for bad in [-1.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            let invalid = [(1, 1.0), (2, bad)];
            assert!(!validate_and_reuse(&invalid, &mut samples[..2], true));
            assert!(!validate_and_reuse(&invalid, &mut samples, true));
        }
        let mut empty = Vec::new();
        assert!(validate_and_reuse(&points, &mut empty, true));
        assert_eq!(empty.capacity(), 0);
    }

    #[test]
    fn rate_labels_stop_after_the_group_and_both_metadata_names() {
        let mut directory =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        let definition = |local, names: &[&str]| {
            SeriesDef::new(
                ScopeId::DEFAULT,
                SeriesId::encode(SlotId(0), local).unwrap(),
                names
                    .iter()
                    .map(|&name| CanonicalLabel::new(name, "v").unwrap())
                    .collect(),
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .unwrap()
        };
        let hot = ["__name__", "id", "instance", "namespace"];
        directory.apply_series_def(definition(1, &hot)).unwrap();
        // Pin the base so the metadata cases also exercise the packed overlay.
        let pinned = directory.clone();
        for (local, metadata) in [(2, "__type__"), (3, "__unit__")] {
            directory
                .apply_series_def(definition(local, &["A", "__name__", metadata, "job"]))
                .unwrap();
        }
        let budget = QueryMemoryBudget::new(1024);
        let check = |local, group: Option<&str>, expected: &[&str]| {
            let keys = group.into_iter().map(String::from).collect::<Vec<_>>();
            let symbols = GroupSymbols::new(&budget, &keys, &[]);
            let id = SeriesId::encode(SlotId(0), local).unwrap();
            let mut visited = Vec::new();
            assert!(symbols.visit_labels(&directory, id, false, |name, _| {
                visited.push(name);
                !matches!(name, "__type__" | "__unit__")
            }));
            assert_eq!(visited, expected);
        };
        check(1, None, &hot[..2]);
        check(1, Some("absent"), &hot[..2]);
        check(1, Some("instance"), &hot[..3]);
        check(1, Some("namespace"), &hot);
        check(2, Some("A"), &["A", "__name__", "__type__"]);
        check(3, Some("A"), &["A", "__name__", "__unit__"]);
        let symbols = GroupSymbols::new(&budget, &[], &[]);
        let missing = SeriesId::encode(SlotId(0), 2).unwrap();
        assert!(!symbols.visit_labels(&pinned, missing, false, |_, _| unreachable!()));
        let hot_id = SeriesId::encode(SlotId(0), 1).unwrap();
        let projection = symbols
            .project(&pinned, hot_id, true, &mut Vec::new(), None)
            .unwrap();
        let Projection::Selected(bytes) = projection else {
            panic!("expected a match")
        };
        assert_eq!(bytes, hot.iter().map(|s| s.len() + 1).sum::<usize>());
    }

    #[test]
    fn distinct_prefix_with_repeated_keys_later_is_not_enough_to_decline() {
        let scope = ScopeId::DEFAULT;
        let mut directory =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        let values: Vec<_> = (0..UNIQUE_PREFIX).map(|i| i.to_string()).collect();
        let labels = ["device".into()];
        let budget = QueryMemoryBudget::new(1 << 20);
        let symbols = GroupSymbols::new(&budget, &labels, &[]);
        let definition = |n: u64, value: &str| {
            SeriesDef::new(
                scope,
                SeriesId::encode(SlotId(0), n).unwrap(),
                vec![
                    CanonicalLabel::new("__name__", "sensor").unwrap(),
                    CanonicalLabel::new("device", value).unwrap(),
                    CanonicalLabel::new("id", n.to_string()).unwrap(),
                ],
                OriginSeq::new(Epoch(1), TabletSeq(n), 0),
            )
            .unwrap()
        };
        for (i, value) in values.iter().enumerate() {
            directory
                .apply_series_def(definition(i as u64 + 1, value))
                .unwrap();
            symbols.intern(value).unwrap();
        }
        assert!(symbols.likely_unique(&directory, scope));
        directory
            .apply_series_def(definition(UNIQUE_PREFIX as u64 + 1, &values[0]))
            .unwrap();
        assert!(!symbols.likely_unique(&directory, scope));
    }

    #[test]
    fn window_byte_margin_includes_dispatch() {
        assert!(!compact_saves_bytes(1023, 384));
        assert!(compact_saves_bytes(1024, 384));
        assert!(!compact_saves_bytes(1024, usize::MAX));
    }

    #[test]
    fn window_shares_cannot_multiply_the_coordinator_limits() {
        for n in [1, 3, 8, 64] {
            let mut share = window_share(n);
            let series = PROMQL_MAX_SERIES / n as u64;
            share.charge_series_count(series).unwrap();
            assert!(share.charge_series_count(1).is_err());
            share.charge_rows(PROMQL_MAX_RAW_ROWS / n).unwrap();
            assert!(share.charge_rows(1).is_err());
            share
                .charge_label_bytes(PROMQL_MAX_LABEL_BYTES / n)
                .unwrap();
            assert!(share.charge_label_bytes(1).is_err());
        }
    }

    #[test]
    fn accepts_alerting_counters_histograms_and_instant_selectors_while_preserving_diagnostics() {
        let instant = QueryGrid::new(600_000, 600_000, 0, 300_000, 60_000);
        let expression = parser::parse("sum by (namespace) (rate(requests_total[5m]))").unwrap();
        let (spec, metric) = classify(&expression, instant).unwrap();
        assert_eq!(metric, "requests_total");
        assert_eq!(spec.read_window, 300_000..=600_000);
        assert!(is_legacy_rate(&spec));
        assert!(classify(&expression, instant.with_start_timestamps(true)).is_some());
        let range = QueryGrid::new(600_000, 660_000, 60_000, 300_000, 60_000);
        let (range_spec, _) = classify(&expression, range).unwrap();
        assert_eq!(range_spec.read_window, 300_000..=660_000);
        assert_eq!(range_spec.effective_steps.len(), 2);

        for supported in [
            "sum(rate(requests_total[5m]))",
            "sum by(instance)(rate(requests_total[5m]))",
            "sum by(job)(rate(requests_total[5m]))",
            "sum by (instance, job) (rate(requests_total[5m]))",
            "sum by (instance) (rate(requests_total{job=\"api\"}[1m]))",
            "sum by (namespace) (rate(requests_total[5m] offset 1m))",
            "sum by (le, service, env) (rate(http_duration_bucket{env=\"prod\"}[5m]))",
            "sum by (service, status) (increase(requests_total[15m]))",
            "sum by (service) (irate(requests_total[2m]))",
            "avg by (service) (delta(temperature[5m]))",
            "max by (service) (idelta(temperature[2m]))",
            "sum by (service) (changes(state[10m]))",
            "sum by (service) (resets(requests_total[10m]))",
            "count by (namespace) (rate(requests_total[5m]))",
            "group by (service, zone) (up{env=\"prod\"})",
            "count by (service) (up)",
            "sum by (service, status) (requests_total{env=\"prod\"})",
            "avg(load)",
        ] {
            assert!(
                classify(&parser::parse(supported).unwrap(), instant).is_some(),
                "{supported}"
            );
        }

        // Non-legacy counter queries must not bypass window_planner.
        let (multi_spec, _) = classify(
            &parser::parse("sum by (instance, job) (rate(requests_total[5m]))").unwrap(),
            instant,
        )
        .unwrap();
        assert!(!is_legacy_rate(&multi_spec));

        for raw in [
            "sum by (namespace) (rate(requests[5m]))",
            "sum by (namespace) (increase(requests[5m]))",
            "sum by (namespace) (rate(requests_total[5m] @ 500))",
            "sum by (namespace) (rate({__name__=~\"requests_total|errors_total\"}[5m]))",
            "sum without (namespace) (rate(requests_total[5m]))",
            "sum by (__name__) (rate(requests_total[5m]))",
            "sum by (__type__) (rate(requests_total[5m]))",
            "sum by (__unit__) (rate(requests_total[5m]))",
            "topk(5, rate(requests_total[5m]))",
        ] {
            assert!(
                classify(&parser::parse(raw).unwrap(), instant).is_none(),
                "{raw}"
            );
        }
        // InstantSelector requires positive lookback for open-left storage scan parity.
        let zero_lookback = QueryGrid::new(600_000, 600_000, 0, 0, 60_000);
        assert!(classify(&parser::parse("avg(load)").unwrap(), zero_lookback).is_none());
    }

    #[test]
    fn window_plans_preserve_shifted_read_bounds_and_avoid_ambiguous_labels() {
        let grid = QueryGrid::new(600_000, 660_000, 30_000, 300_000, 60_000);
        let expr = parser::parse(r#"max by (zone, host, device) (max_over_time(load{env="prod",host=~".+",rack!="z"}[1m] offset -59s999ms))"#).unwrap();
        let (spec, metric) = classify(&expr, grid).unwrap();
        assert_eq!(metric, "load");
        assert_eq!(spec.read_window, 599_999..=719_999);
        assert_eq!(spec.effective_steps[0].eval_ts, 600_000);
        assert_eq!(spec.effective_steps[0].shifted_end, 659_999);
        assert_eq!(spec.effective_steps.len(), 3);
        for expr in [
            "sum(sum_over_time(load[1h] offset 1m))",
            "min(min_over_time(load[15s]))",
            "avg by(device,host)(avg_over_time(load[1m]))",
            "sum(present_over_time(load[1m]))",
            "min(first_over_time(load[1m]))",
            "sum(count_over_time(load[1m]))",
            "max(last_over_time(load[1m]))",
            "count by (zone) (max_over_time(load[1m]))",
            "group by (zone, host) (last_over_time(load[1m]))",
        ] {
            assert!(
                classify(&parser::parse(expr).unwrap(), grid).is_some(),
                "{expr}"
            );
        }
        for expr in [
            r#"sum(max_over_time({__name__=~"load.*"}[1m]))"#,
            r#"sum(max_over_time(load{__type__="gauge"}[1m]))"#,
            "max by (__name__) (last_over_time(load[1m]))",
            "max without (pod) (max_over_time(load[1m]))",
            "max by (a,b,c,d,e,f,g,h,i) (max_over_time(load[1m]))",
            "sum(max_over_time(load[1m] @ 100))",
            "sum(max_over_time(load[1m:10s]))",
            "sum(increase(load[1m]))",
        ] {
            assert!(
                classify(&parser::parse(expr).unwrap(), grid).is_none(),
                "{expr}"
            );
        }
        let mut scratch = [rate_sample(&(1, 0.0))];
        let filters = vec![r#"id!="skip""#; PROMQL_MAX_MATCHERS].join(",");
        let expr = format!("sum(max_over_time(load{{{filters}}}[1m]))");
        assert!(classify(&parser::parse(&expr).unwrap(), grid).is_none());
        assert!(validate_and_reuse(&[(1, -3.0)], &mut scratch, false));
        assert!(!validate_and_reuse(
            &[(1, f64::INFINITY)],
            &mut scratch,
            false
        ));
    }

    #[test]
    fn rejects_valid_wire_shapes_with_other_group_labels_or_state_types() {
        let budget = QueryMemoryBudget::new(PROMQL_PUSHDOWN_BUDGET_BYTES);
        let mut batch = TabletPartialBatch::empty(PartialAggOp::Sum, 1, false);
        check_group_payload(&batch, PartialAggOp::Sum, &[], 1).unwrap();
        let mut wrong_grid = batch.clone();
        wrong_grid.effective_steps = 2;
        assert!(check_group_payload(&wrong_grid, PartialAggOp::Sum, &[], 1).is_err());
        batch.exported_symbols = vec!["other".into(), "api".into()];
        let mut sum = FloatPartial::new();
        sum.push(1.0);
        batch.groups.push(ExportedGroupPartial {
            key_labels: vec![(0, 1)],
            steps: vec![(0, PartialStepState::FloatAgg(sum))],
        });
        let decoded =
            TabletPartialBatch::decode_bytes_bounded(&batch.encode_bytes(), &budget).unwrap();
        let mut extrema = decoded.clone();
        extrema.agg_op = PartialAggOp::Max;
        let labels = ["other".into(), "zone".into()];
        assert!(check_group_payload(&extrema, PartialAggOp::Max, &labels, 1).is_err());
        extrema.groups[0].steps[0].1 = PartialStepState::Extrema(-1.0);
        check_group_payload(&extrema, PartialAggOp::Max, &labels, 1).unwrap();
        assert!(check_group_payload(&extrema, PartialAggOp::Min, &labels, 1).is_err());
        assert!(check_group_payload(&extrema, PartialAggOp::Max, &["zone".into()], 1).is_err());
        assert!(check_group_payload(&decoded, PartialAggOp::Sum, &["instance".into()], 1).is_err());
        assert!(check_group_payload(&decoded, PartialAggOp::Sum, &[], 1).is_err());
        check_group_payload(&decoded, PartialAggOp::Sum, &["other".into()], 1).unwrap();
        let mut sparse = decoded.clone();
        sparse.effective_steps = 3;
        sparse.groups[0]
            .steps
            .push((2, PartialStepState::FloatAgg(FloatPartial::new())));
        check_group_payload(&sparse, PartialAggOp::Sum, &["other".into()], 3).unwrap();
        for invalid in [0, 3] {
            sparse.groups[0].steps[1].0 = invalid;
            assert!(check_group_payload(&sparse, PartialAggOp::Sum, &["other".into()], 3).is_err());
        }

        batch.agg_op = PartialAggOp::Count;
        batch.exported_symbols[0] = "instance".into();
        batch.groups[0].steps[0].1 = PartialStepState::Count(1);
        let decoded =
            TabletPartialBatch::decode_bytes_bounded(&batch.encode_bytes(), &budget).unwrap();
        assert!(check_group_payload(&decoded, PartialAggOp::Sum, &["instance".into()], 1).is_err());
        check_group_payload(&decoded, PartialAggOp::Count, &["instance".into()], 1).unwrap();

        batch.agg_op = PartialAggOp::Group;
        batch.groups[0].steps[0].1 = PartialStepState::GroupPresent;
        let decoded =
            TabletPartialBatch::decode_bytes_bounded(&batch.encode_bytes(), &budget).unwrap();
        assert!(
            check_group_payload(&decoded, PartialAggOp::Count, &["instance".into()], 1).is_err()
        );
        check_group_payload(&decoded, PartialAggOp::Group, &["instance".into()], 1).unwrap();
    }
}

#[cfg(test)]
mod window_compat;
