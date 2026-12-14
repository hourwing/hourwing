// SPDX-License-Identifier: Apache-2.0

//! Storage-side five-minute rate for one exact counter in one scope,
//! summed globally or grouped by one ordinary label.

use super::*;
use hourwing_promql::pushdown::{PartialAggOp, PartialStepState, SymbolResolver};
use hourwing_tablet_contract::ReplicaSeriesDirectory;
use hourwing_tablet_store::store_pool::{RateReadError, RateReadScan};
use std::mem::size_of;

mod replies;
pub(in crate::runtime) use replies::RateReplies;

const RATE_WINDOW_MS: i64 = 300_000;
const MAX_PLAN_BYTES: usize = 16 << 10;
const MAX_PARTIAL_BYTES: usize = 1 << 20;
const PEER_RATE_NS: u64 = 3_500_000_000;

pub(in crate::runtime) enum ProductRateOutcome {
    Ineligible,
    UseRawEvaluator,
    Complete(Value, Vec<PinnedReadTicket>),
}

#[derive(Deserialize, Serialize)]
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

fn classify(expr: &parser::Expr, grid: QueryGrid) -> Option<(Box<PushdownSpec>, String)> {
    let Ok(AstPushdownPlan::PartialAgg(spec)) = analyze_pushdown(expr, grid, false) else {
        return None;
    };
    if spec.agg_op != PartialAggOp::Sum
        || spec.grouping.without
        || spec.grouping.labels.len() > 1
        || spec
            .grouping
            .labels
            .first()
            .is_some_and(|label| label.starts_with("__"))
        || !matches!(
            spec.operand,
            SeriesLocalOperand::RangeFunction {
                func: SeriesLocalRangeFn::Rate,
                ..
            }
        )
    {
        return None;
    }
    let selector = spec.operand.selector();
    if selector.range != Some(RATE_WINDOW_MS)
        || selector.offset != 0
        || selector.at.is_some()
        || selector.range_modifier.is_some()
    {
        return None;
    }
    // With one exact name the storage test and the ordinary executor's matcher
    // agree, and dropping the metric name cannot collapse different metrics.
    let [name] = spec.matchers() else { return None };
    if name.name != "__name__" || name.op != MatchOp::Eq || !name.value.ends_with("_total") {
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

type PartialResult = (ScopeGroupId, TabletId, TabletPartialBatch, PinnedReadTicket);

fn check_group_payload(
    batch: &TabletPartialBatch,
    label: Option<&str>,
    steps: usize,
) -> Result<(), ClusterHttpError> {
    let valid = batch.groups.iter().all(|group| {
        let grouping = match group.key_labels.as_slice() {
            [] => true,
            [(name, _)] => batch
                .exported_symbols
                .get(*name as usize)
                .is_some_and(|s| Some(s.as_str()) == label),
            _ => false,
        };
        grouping
            && !group.steps.is_empty()
            && group.steps.iter().all(|(step, state)| {
                (*step as usize) < steps && matches!(state, PartialStepState::FloatAgg(_))
            })
            && group.steps.windows(2).all(|pair| pair[0].0 < pair[1].0)
    });
    if valid
        && batch.agg_op == PartialAggOp::Sum
        && batch.effective_steps as usize == steps
        && !batch.step_invariant
    {
        Ok(())
    } else {
        Err(ClusterHttpError::unavailable(
            "unexpected rate partial group or state",
        ))
    }
}

impl ClusterRuntime {
    pub(in crate::runtime) fn try_product_rate_partials(
        &self,
        auth: &AuthorizedReadContext,
        snapshot: &RoutingTableSnapshot,
        expression: &str,
        expr: &parser::Expr,
        grid: QueryGrid,
        deadline: Instant,
    ) -> Result<ProductRateOutcome, ClusterHttpError> {
        if self.product.is_none() || expression.len() > MAX_PLAN_BYTES {
            return Ok(ProductRateOutcome::Ineligible);
        }
        let [scope] = auth.authorized_scopes.as_slice() else {
            return Ok(ProductRateOutcome::Ineligible);
        };
        let scope = *scope;
        if !plain_scope(snapshot, scope) {
            return Ok(ProductRateOutcome::Ineligible);
        }
        let Some((spec, _)) = classify(expr, grid) else {
            return Ok(ProductRateOutcome::Ineligible);
        };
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
            return Ok(ProductRateOutcome::Ineligible);
        }

        let product = self.product()?;
        let group_label = spec.grouping.labels.first().map(String::as_str);
        let steps = spec.effective_steps.len();
        // Bound the series × steps across all participating tablets, even on a skewed route.
        let range_grid = (!grid.is_instant()).then(|| RangeGrid {
            end: grid.end,
            step: grid.step,
            tablet_work: PROMQL_MAX_EVAL_WORK / fanout.tablet_reads.len().max(1),
        });
        let budget = QueryMemoryBudget::new(PROMQL_PUSHDOWN_BUDGET_BYTES);
        let batches_held = Mutex::new(self.query_memory.reservation());
        let restart = std::sync::OnceLock::<ClusterHttpError>::new();
        // Product placement has at most one worker per physical member. Each
        // worker has just one outstanding tablet read and no raw peer payload.
        let node_results = std::thread::scope(|threads| {
            let mut workers = Vec::new();
            for node in fanout.node_plans {
                let budget = &budget;
                let restart = &restart;
                let batches_held = &batches_held;
                workers.push(threads.spawn(move || {
                    let mut results = Vec::new();
                    for planned in node.tablet_reads {
                        check_deadline(deadline)?;
                        // Once any worker requires a new snapshot, no partial
                        // result from this fanout can contribute to the answer.
                        if let Some(error) = restart.get() {
                            return Err(error.clone());
                        }
                        let route = product_route(
                            snapshot,
                            planned.scope_group,
                            planned.tablet_id,
                            planned.watermark.epoch,
                        )?;
                        let minimum = route.secondary.as_ref().map_or(
                            planned.watermark.committed_seq,
                            |secondary| {
                                secondary.committed_seq.max(planned.watermark.committed_seq)
                            },
                        );
                        let minimum = ReadWatermark::new(planned.watermark.epoch, minimum);
                        let sent = Instant::now();
                        let remaining_ns = deadline
                            .saturating_duration_since(sent)
                            .as_nanos()
                            .min(u128::from(PEER_RATE_NS))
                            as u64;
                        let request = RateRequest {
                            expression: expression.to_owned(),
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
                        let reply = if planned.target_node.0 == product.rpc.id {
                            self.rate_partial(request)
                        } else {
                            match product
                                .rpc
                                .call_query(
                                    planned.target_node.0,
                                    peer_rpc::READ_PARTIAL_RATE,
                                    &request,
                                    &self.query_memory,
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
                                let _ = restart.set(error.clone());
                            }
                        })?;
                        match reply {
                            RateReply::UseRawEvaluator => return Ok(None),
                            RateReply::CostLimit(message) => {
                                return Err(ClusterHttpError::cost_limit(message))
                            }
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
                                    || lease.ticket.ticket.watermark.committed_seq
                                        < minimum.committed_seq
                                {
                                    return Err(ClusterHttpError::unavailable(
                                        "rate partial does not match the planned read",
                                    ));
                                }
                                let batch =
                                    TabletPartialBatch::decode_bytes_bounded(&batch, budget)
                                        .map_err(map_pushdown_error)?;
                                check_group_payload(&batch, group_label, steps)?;
                                batches_held.lock().add(batch.heap_bytes())?;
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
                }));
            }
            workers
                .into_iter()
                .map(|worker| {
                    worker.join().unwrap_or_else(|_| {
                        Err(ClusterHttpError::internal("rate partial worker stopped"))
                    })
                })
                .collect::<Vec<Result<Option<Vec<PartialResult>>, ClusterHttpError>>>()
        });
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
            return Ok(ProductRateOutcome::UseRawEvaluator);
        }
        if exceeds_partial_budget {
            // A small selection can still fit the existing read path when a
            // tablet's broader physical scan would exceed the partial budget.
            return Ok(ProductRateOutcome::Ineligible);
        }
        check_deadline(deadline)?;
        results.sort_unstable_by_key(|(group, tablet, _, _)| (*group, *tablet));
        let (batches, tickets): (Vec<_>, Vec<_>) = results
            .into_iter()
            .map(|(_, _, batch, ticket)| (batch, ticket))
            .unzip();
        let merged = match try_merge_tablet_partials(&spec, &batches, &budget) {
            Ok(value) => value,
            Err(PushdownError::MemoryBudgetExceeded { .. }) => {
                return Ok(ProductRateOutcome::Ineligible)
            }
            Err(error) => return Err(map_pushdown_error(error)),
        };
        let points = match &merged {
            Value::Vector(values) if grid.is_instant() => values.len(),
            Value::Matrix(rows) if !grid.is_instant() => {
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
        Ok(ProductRateOutcome::Complete(merged, tickets))
    }

    pub(super) fn reply_rate_partial(&self, request: RateRequest) -> std::io::Result<bytes::Bytes> {
        let response = self
            .rate_partial(request)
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

    fn rate_partial(&self, request: RateRequest) -> Result<RateReply, ClusterHttpError> {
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
        check_deadline(deadline)?;
        let (id, node) = self.product_node()?;
        let snapshot = self.refresh_snapshot()?;
        if !plain_scope(&snapshot, request.scope) {
            return Err(ClusterHttpError::unavailable(
                "rate partial scope placement changed",
            ));
        }
        if snapshot.owned_time_ranges_for_tablet(
            request.group,
            request.tablet,
            &[request.scope],
            range,
        ) != [range]
        {
            return Err(ClusterHttpError::unavailable(
                "rate partial scope placement changed",
            ));
        }

        const IN_FLIGHT_COMMIT_WAIT: Duration = Duration::from_millis(250);
        enum RatePinOutcome<T> {
            Ready(T),
            Ineligible,
            WaitInFlightCommit,
        }

        let mut commit_wait_deadline = deadline.min(Instant::now() + IN_FLIGHT_COMMIT_WAIT);
        let (ticket, disk) = loop {
            let commit_gen = node.commit_notify.current();
            let outcome = {
                let pool = node.pool.read();
                check_product_storage_health(&pool)?;
                let fence = pool
                    .tablet_fence_state(request.tablet)
                    .map_err(rate_storage_error)?;
                let route =
                    active_primary(&snapshot, request.group, id, fence).ok_or_else(|| {
                        ClusterHttpError::unavailable("rate partial primary placement changed")
                    })?;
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
                    let pinned = if request.grid.is_none() {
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
                    let _ = node
                        .commit_notify
                        .wait_until(commit_gen, commit_wait_deadline);
                }
            }
        };

        let finish = |batch, held| -> Result<RateReply, ClusterHttpError> {
            let mut lease = self.ticket_lease(request.group, ticket, self.product()?);
            lease.ticket.rate_scope = Some((request.scope, range));
            self.receive_verify(&lease.ticket)?;
            check_deadline(deadline)?;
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
        let expired = || Instant::now() >= deadline || self.clock.now() >= ticket.deadline;
        let directory = disk.directory();
        let scan = match disk.prepare(metric, request.use_start_timestamps, &expired) {
            Ok(scan) => scan,
            Err(RateReadError::Ineligible) => return Ok(RateReply::UseRawEvaluator),
            Err(error) => return Err(map_rate_read_error(error)),
        };

        // Storage already checked the only matcher. The streaming executor is
        // given just the grouping label and therefore must not match it again.
        let SeriesLocalOperand::RangeFunction { selector, .. } = &mut spec.operand else {
            return Ok(RateReply::UseRawEvaluator);
        };
        selector.matchers.clear();
        let budget = QueryMemoryBudget::new(PROMQL_PUSHDOWN_BUDGET_BYTES);
        let symbols = GroupSymbols::new(&budget, spec.grouping.labels.first().map(String::as_str));
        let mut cursor = RateCursor {
            scan,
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
            labels: Vec::with_capacity(1),
            refusal: None,
        };
        let result = execute_tablet_partial(&spec, &symbols, &mut cursor, &budget);
        if cursor.busy {
            return Err(QueryBusy.into());
        }
        if let Some(refusal) = cursor.refusal {
            return match refusal {
                RateReadError::Ineligible => Ok(RateReply::UseRawEvaluator),
                error => Err(map_rate_read_error(error)),
            };
        }
        drop(cursor);
        let partial = result.map_err(map_pushdown_error)?;
        if partial.heap_bytes() > MAX_PARTIAL_BYTES {
            return Err(ClusterHttpError::cost_limit(
                "rate partial wire budget exceeded",
            ));
        }
        let mut partial_held = self.query_memory.reservation();
        partial_held.add(partial.heap_bytes())?;
        let batch = partial.encode_bytes();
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
    label: Option<&'a str>,
    last_label: &'a str,
    values: RefCell<(Vec<&'a str>, BTreeMap<&'a str, SymbolId>)>,
    budget: &'a QueryMemoryBudget,
}

impl<'a> GroupSymbols<'a> {
    fn new(budget: &'a QueryMemoryBudget, label: Option<&'a str>) -> Self {
        let last_metadata = RATE_TYPE_LABEL.max(RATE_UNIT_LABEL);
        Self {
            label,
            last_label: label.unwrap_or_default().max(last_metadata),
            values: RefCell::new(label.map_or_else(Default::default, |name| {
                (vec![name], BTreeMap::from([(name, SymbolId(0))]))
            })),
            budget,
        }
    }

    fn visit_rate_labels(
        &self,
        directory: &'a ReplicaSeriesDirectory,
        id: SeriesId,
        mut visit: impl FnMut(&'a str, &'a str) -> bool,
    ) -> bool {
        // Canonical names are strictly increasing. Process the boundary itself
        // before stopping: it can be the group key or a reason to fall back.
        directory.visit_labels(id, |name, value| {
            visit(name, value) && name < self.last_label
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
}

impl SymbolResolver for GroupSymbols<'_> {
    fn resolve(&self, id: SymbolId) -> Option<&str> {
        self.values.borrow().0.get(id.0 as usize).copied()
    }
}

struct RateCursor<'a, T> {
    scan: RateReadScan<RealFs>,
    series_left: usize,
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
fn validate_and_reuse(points: &[(i64, f64)], samples: &mut [PromSample]) -> bool {
    // Keep stale markers for the executor's matrix-window filtering.
    let eligible = |&(_, value): &(i64, f64)| {
        (value.is_finite() && value >= 0.0) || value.to_bits() == hourwing_promql::STALE_NAN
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

impl<'a, T: Fn() -> bool> InternedSeriesCursor for RateCursor<'a, T> {
    fn next_series(&mut self) -> Result<Option<InternedSeries<'_>>, PushdownError> {
        let id = match self.scan.next_series(&mut self.points, &self.expired) {
            Ok(Some(id)) => id,
            Ok(None) => return Ok(None),
            Err(error) => {
                self.refusal = Some(error);
                return Err(PushdownError::Eval(EvalError::new("rate scan interrupted")));
            }
        };
        if self.series_left == 0 {
            self.refusal = Some(RateReadError::Ineligible);
            return Err(PushdownError::Eval(EvalError::new("rate range work limit")));
        }
        self.series_left -= 1;
        if !validate_and_reuse(&self.points, &mut self.samples) {
            self.refusal = Some(RateReadError::Ineligible);
            return Err(PushdownError::Eval(EvalError::new(
                "counter float requires raw evaluation",
            )));
        }
        let directory: &'a ReplicaSeriesDirectory = self.directory;
        self.labels.clear();
        let mut push_err: Option<PushdownError> = None;
        let mut ineligible = false;
        let symbols = self.symbols;
        let found = symbols.visit_rate_labels(directory, id, |name, value| match name {
            name if Some(name) == symbols.label => match symbols.intern(value) {
                Ok(sym) => {
                    self.labels.push((SymbolId(0), sym));
                    true
                }
                Err(err) => {
                    push_err = Some(err);
                    false
                }
            },
            // Dropping these labels could collapse two inputs in rate().
            RATE_TYPE_LABEL | RATE_UNIT_LABEL => {
                ineligible = true;
                false
            }
            _ => true,
        });
        if !found {
            return Err(PushdownError::Codec(
                "missing rate series definition".into(),
            ));
        }
        if let Some(err) = push_err {
            return Err(err);
        }
        if ineligible {
            self.refusal = Some(RateReadError::Ineligible);
            return Err(PushdownError::Eval(EvalError::new(
                "rate metadata labels require raw evaluation",
            )));
        }
        if self.samples.len() != self.points.len() {
            self.samples.clear();
            self.samples.extend(self.points.iter().map(rate_sample));
        }
        if self
            .scratch
            .resize(vec_bytes(&self.points) + vec_bytes(&self.samples))
            .is_err()
        {
            self.busy = true;
            return Err(PushdownError::Eval(EvalError::new(QUERY_BUSY)));
        }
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
    fn rate_scratch_preserves_winning_bits_and_raw_fallback() {
        let stale = f64::from_bits(hourwing_promql::STALE_NAN);
        let points = [(3, 9.0), (7, -0.0), (8, stale), (12, 1.0)];
        let mut samples = vec![rate_sample(&(0, 42.0)); points.len()];
        let bytes = vec_bytes(&samples);
        assert!(validate_and_reuse(&points, &mut samples));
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
            assert!(!validate_and_reuse(&invalid, &mut samples[..2]));
            assert!(!validate_and_reuse(&invalid, &mut samples));
        }
        let mut empty = Vec::new();
        assert!(validate_and_reuse(&points, &mut empty));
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
        let check = |local, group, expected: &[&str]| {
            let symbols = GroupSymbols::new(&budget, group);
            let id = SeriesId::encode(SlotId(0), local).unwrap();
            let mut visited = Vec::new();
            assert!(symbols.visit_rate_labels(&directory, id, |name, _| {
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
        let symbols = GroupSymbols::new(&budget, None);
        let missing = SeriesId::encode(SlotId(0), 2).unwrap();
        assert!(!symbols.visit_rate_labels(&pinned, missing, |_, _| unreachable!()));
    }

    #[test]
    fn accepts_only_plain_rate_summed_globally_or_by_one_business_label() {
        let instant = QueryGrid::new(600_000, 600_000, 0, 300_000, 60_000);
        let expression = parser::parse("sum by (namespace) (rate(requests_total[5m]))").unwrap();
        let (spec, metric) = classify(&expression, instant).unwrap();
        assert_eq!(metric, "requests_total");
        assert_eq!(spec.read_window, 300_000..=600_000);
        assert!(classify(&expression, instant.with_start_timestamps(true)).is_some());
        let range = QueryGrid::new(600_000, 660_000, 60_000, 300_000, 60_000);
        let (range_spec, _) = classify(&expression, range).unwrap();
        assert_eq!(range_spec.read_window, 300_000..=660_000);
        assert_eq!(range_spec.effective_steps.len(), 2);

        for supported in [
            "sum(rate(requests_total[5m]))",
            "sum by(instance)(rate(requests_total[5m]))",
            "sum by(job)(rate(requests_total[5m]))",
        ] {
            assert!(classify(&parser::parse(supported).unwrap(), instant).is_some());
        }

        for raw in [
            "sum by (namespace) (rate(requests[5m]))",
            "sum by (namespace) (rate(requests_total[5m] offset 1m))",
            "sum by (namespace) (rate(requests_total[5m] @ 500))",
            "sum by (namespace) (rate({__name__=~\"requests_total|errors_total\"}[5m]))",
            "sum without (namespace) (rate(requests_total[5m]))",
            "sum by (__name__) (rate(requests_total[5m]))",
            "sum by (__type__) (rate(requests_total[5m]))",
            "sum by (__unit__) (rate(requests_total[5m]))",
            "sum by (instance, job) (rate(requests_total[5m]))",
            "sum by (instance) (rate(requests_total{job=\"api\"}[5m]))",
            "count by (namespace) (rate(requests_total[5m]))",
        ] {
            assert!(
                classify(&parser::parse(raw).unwrap(), instant).is_none(),
                "{raw}"
            );
        }
    }

    #[test]
    fn rejects_valid_wire_shapes_with_other_group_labels_or_state_types() {
        let budget = QueryMemoryBudget::new(PROMQL_PUSHDOWN_BUDGET_BYTES);
        let mut batch = TabletPartialBatch::empty(PartialAggOp::Sum, 1, false);
        check_group_payload(&batch, None, 1).unwrap();
        let mut wrong_grid = batch.clone();
        wrong_grid.effective_steps = 2;
        assert!(check_group_payload(&wrong_grid, None, 1).is_err());
        batch.exported_symbols = vec!["other".into(), "api".into()];
        let mut sum = FloatPartial::new();
        sum.push(1.0);
        batch.groups.push(ExportedGroupPartial {
            key_labels: vec![(0, 1)],
            steps: vec![(0, PartialStepState::FloatAgg(sum))],
        });
        let decoded =
            TabletPartialBatch::decode_bytes_bounded(&batch.encode_bytes(), &budget).unwrap();
        assert!(check_group_payload(&decoded, Some("instance"), 1).is_err());
        assert!(check_group_payload(&decoded, None, 1).is_err());
        check_group_payload(&decoded, Some("other"), 1).unwrap();
        let mut sparse = decoded.clone();
        sparse.effective_steps = 3;
        sparse.groups[0]
            .steps
            .push((2, PartialStepState::FloatAgg(FloatPartial::new())));
        check_group_payload(&sparse, Some("other"), 3).unwrap();
        for invalid in [0, 3] {
            sparse.groups[0].steps[1].0 = invalid;
            assert!(check_group_payload(&sparse, Some("other"), 3).is_err());
        }

        batch.agg_op = PartialAggOp::Count;
        batch.exported_symbols[0] = "instance".into();
        batch.groups[0].steps[0].1 = PartialStepState::Count(1);
        let decoded =
            TabletPartialBatch::decode_bytes_bounded(&batch.encode_bytes(), &budget).unwrap();
        assert!(check_group_payload(&decoded, Some("instance"), 1).is_err());
    }
}
