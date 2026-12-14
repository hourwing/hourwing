// SPDX-License-Identifier: Apache-2.0
//! Durable disk-backed exemplars.
//!
//! Exemplars travel through the same WAL, RF=2 replication, L0/L1 checkpointing,
//! compaction/HashSplit, retention TTL, and streaming backfill path as samples.
//! Queries fan out via `plan_query_fanout` to each tablet's serving primary, pin
//! snapshot `ExemplarReadView`s under the pool lock, decode outside it with
//! `QueryMemory` accounting, and verify every primary read lease before returning.

use super::*;
use crate::peer_rpc::{self, EXEMPLAR_READ};
use hourwing_tablet_contract::MAX_EXEMPLAR_LABEL_RUNES;
use hourwing_tablet_store::ExemplarReadView;
use std::cmp::Ordering as CmpOrdering;

/// Prometheus' limit on the characters of an exemplar's label names and values together.
pub(crate) const MAX_LABEL_RUNES: usize = MAX_EXEMPLAR_LABEL_RUNES;
/// Exemplars that one write request may add; the rest are dropped and counted.
pub(super) const MAX_PER_REQUEST: usize = 100_000;
/// Maximum scratch bytes allocated by the protobuf decoder per write request for exemplars.
pub(super) const MAX_SCRATCH_BYTES: usize = 16 << 20;
/// One tablet's reply to an exemplar query.
const MAX_NODE_REPLY: usize = 8 << 20;
/// All replies of one query before merging across tablets.
const MAX_MERGED_BYTES: usize = 32 << 20;
/// Estimated heap bytes of one decoded exemplar and label pair for reply capping.
const EXEMPLAR_OVERHEAD: usize = 96;
const LABEL_OVERHEAD: usize = 48;

pub(crate) type Labels = Vec<(String, String)>;

fn labels_bytes(labels: &Labels) -> usize {
    labels
        .iter()
        .map(|(name, value)| name.len() + value.len() + LABEL_OVERHEAD)
        .sum()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Exemplar {
    pub(crate) labels: Labels,
    /// The bits of the value, so that JSON carries NaN and infinities.
    pub(crate) value: u64,
    pub(crate) timestamp: i64,
}

impl Exemplar {
    fn bytes(&self) -> usize {
        EXEMPLAR_OVERHEAD + labels_bytes(&self.labels)
    }

    fn value(&self) -> f64 {
        f64::from_bits(self.value)
    }

    fn order(&self, other: &Self) -> CmpOrdering {
        self.timestamp
            .cmp(&other.timestamp)
            .then_with(|| self.value().total_cmp(&other.value()))
            .then_with(|| self.labels.cmp(&other.labels))
    }

    fn from_timed(ex: &TimedExemplar) -> Self {
        Self {
            labels: ex
                .labels
                .iter()
                .map(|l| (l.name.clone(), l.value.clone()))
                .collect(),
            value: ex.value.to_bits(),
            timestamp: ex.timestamp_ms,
        }
    }
}

/// Converts one decoded exemplar's labels, or returns `None` where Prometheus refuses it:
/// labels that are not UTF-8, an empty or repeated name, or more than 128 characters in all.
pub(super) fn from_wire(labels: &[hourwing_remote::Label<'_>]) -> Option<Vec<CanonicalLabel>> {
    if labels.len() > MAX_LABEL_RUNES {
        return None;
    }
    let mut out = Vec::with_capacity(
        labels
            .iter()
            .filter(|label| !label.value.is_empty())
            .count(),
    );
    let mut runes = 0usize;
    for label in labels {
        let name = std::str::from_utf8(label.name).ok()?;
        let text = std::str::from_utf8(label.value).ok()?;
        if name.is_empty() {
            return None;
        }
        runes += name.chars().count() + text.chars().count();
        if runes > MAX_LABEL_RUNES {
            return None;
        }
        if !text.is_empty() {
            out.push(CanonicalLabel::new(name, text).ok()?);
        }
    }
    out.sort();
    if out.windows(2).any(|pair| pair[0].name == pair[1].name) {
        return None;
    }
    Some(out)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct SeriesExemplars {
    pub(crate) labels: Labels,
    pub(crate) exemplars: Vec<Exemplar>,
}

impl SeriesExemplars {
    fn bytes(&self) -> usize {
        labels_bytes(&self.labels) + self.exemplars.iter().map(Exemplar::bytes).sum::<usize>()
    }
}

/// Request-local scratch byte budget for protobuf exemplar decoding.
/// Route preflight passes `collect = false` to validate framing without retaining exemplars.
pub(super) fn scratch_budget(collect: bool, limit: usize) -> impl FnMut(usize) -> bool {
    let mut used = 0usize;
    move |bytes| {
        if !collect {
            return false;
        }
        match used.checked_add(bytes) {
            Some(total) if total <= limit => {
                used = total;
                true
            }
            _ => false,
        }
    }
}

#[derive(Default)]
struct Stats {
    accepted: AtomicU64,
    invalid: AtomicU64,
    limited: AtomicU64,
    rejected_tablet: AtomicU64,
}

impl Stats {
    fn add(counter: &AtomicU64, n: usize) {
        if n != 0 {
            counter.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
}

/// Process-local durable exemplar ingestion counters.
#[derive(Default)]
pub(crate) struct Exemplars {
    stats: Stats,
}

impl Exemplars {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn note_accepted(&self, count: usize) {
        Stats::add(&self.stats.accepted, count);
    }

    pub(super) fn note_invalid(&self, count: usize) {
        Stats::add(&self.stats.invalid, count);
    }

    pub(super) fn note_limited(&self, count: usize) {
        Stats::add(&self.stats.limited, count);
    }

    pub(super) fn note_rejected_tablet(&self, count: usize) {
        Stats::add(&self.stats.rejected_tablet, count);
    }

    pub(super) fn append_metrics(&self, out: &mut String) {
        let _ = writeln!(
            out,
            "# TYPE hourwing_exemplars_accepted_total counter\nhourwing_exemplars_accepted_total {}",
            self.stats.accepted.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE hourwing_exemplars_dropped_total counter");
        for (reason, counter) in [
            ("invalid", &self.stats.invalid),
            ("request_limit", &self.stats.limited),
            ("rejected_tablet", &self.stats.rejected_tablet),
        ] {
            let _ = writeln!(
                out,
                "hourwing_exemplars_dropped_total{{reason=\"{reason}\"}} {}",
                counter.load(Ordering::Relaxed)
            );
        }
    }
}

/// `EXEMPLAR_READ`: tablet-scoped committed exemplar read request.
#[derive(Serialize, Deserialize)]
pub(crate) struct ReadRequest {
    group: ScopeGroupId,
    tablet: TabletId,
    minimum: ReadWatermark,
    scopes: Vec<ScopeId>,
    selectors: Vec<Vec<(String, String, String)>>,
    start: i64,
    end: i64,
    max_bytes: usize,
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct ReadReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease: Option<product::TicketLease>,
    series: Vec<SeriesExemplars>,
    truncated: bool,
}

/// Never put a decoded reply in a fanout slot without its reservation.
struct RetainedReply {
    reply: ReadReply,
    held: QueryReservation,
}

// The mux already owns and charges the wire bytes. Measure the *additional*
// allocation before serde builds any Vec or owned label. A wire length alone
// badly underestimates short label pairs and many one-point series.
mod reply_size {
    use super::*;
    use serde::de::{Deserializer, IgnoredAny, SeqAccess, Visitor};
    use std::fmt;
    use std::marker::PhantomData;
    use std::mem::size_of;

    // serde_json borrows plain strings from the frame. Escapes use one
    // reusable scratch Vec during both passes. Bound it by the longest
    // escaped token, allowing for Vec growth. Serde still validates the JSON.
    pub(super) fn scratch_bytes(raw: &[u8]) -> usize {
        if !raw.contains(&b'\\') {
            return 0;
        }
        let mut longest = 0;
        let mut bytes = raw.iter().copied().enumerate();
        while let Some((start, _)) = bytes.find(|&(_, b)| b == b'"') {
            let mut escaped = false;
            loop {
                match bytes.next() {
                    Some((_, b'\\')) => {
                        escaped = true;
                        let _ = bytes.next();
                    }
                    Some((end, b'"')) => {
                        if escaped {
                            longest = longest.max(end - start - 1);
                        }
                        break;
                    }
                    Some(_) => {}
                    None => return longest.max(raw.len() - start).saturating_mul(2).max(8),
                }
            }
        }
        longest.saturating_mul(2).max(8)
    }

    #[derive(Deserialize)]
    pub(super) struct Reply {
        #[serde(default, rename = "lease")]
        _lease: Option<IgnoredAny>,
        #[serde(deserialize_with = "series")]
        pub(super) series: usize,
        #[serde(rename = "truncated")]
        _truncated: bool,
    }

    #[derive(Deserialize)]
    struct Series {
        #[serde(deserialize_with = "labels")]
        labels: usize,
        #[serde(deserialize_with = "exemplars")]
        exemplars: usize,
    }

    #[derive(Deserialize)]
    struct Point {
        #[serde(deserialize_with = "labels")]
        labels: usize,
        #[serde(rename = "value")]
        _value: u64,
        #[serde(rename = "timestamp")]
        _timestamp: i64,
    }

    struct Text(usize);

    impl<'de> Deserialize<'de> for Text {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Length;
            impl Visitor<'_> for Length {
                type Value = Text;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a label string")
                }

                fn visit_str<E>(self, s: &str) -> Result<Text, E> {
                    Ok(Text(s.len()))
                }
            }
            d.deserialize_str(Length)
        }
    }

    struct Array<T, U>(fn(T) -> usize, PhantomData<U>);

    impl<'de, T: Deserialize<'de>, U> Visitor<'de> for Array<T, U> {
        type Value = usize;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an array")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<usize, A::Error> {
            let mut bytes = 0;
            let mut len = 0usize;
            while let Some(item) = seq.next_element::<T>()? {
                bytes += (self.0)(item);
                len += 1;
            }
            // JSON gives serde no size hint. Vec::push starts at four slots
            // for all three element types here, then doubles.
            let capacity = if len == 0 {
                0
            } else {
                len.next_power_of_two().max(4)
            };
            Ok(bytes + capacity * size_of::<U>())
        }
    }

    fn labels<'de, D: Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
        d.deserialize_seq(Array::<(Text, Text), (String, String)>(
            |(name, value)| name.0 + value.0,
            PhantomData,
        ))
    }

    fn exemplars<'de, D: Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
        d.deserialize_seq(Array::<Point, Exemplar>(|p| p.labels, PhantomData))
    }

    fn series<'de, D: Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
        d.deserialize_seq(Array::<Series, SeriesExemplars>(
            |s| s.labels + s.exemplars,
            PhantomData,
        ))
    }

    pub(super) fn retained(reply: &ReadReply) -> usize {
        fn labels_heap(labels: &Labels) -> usize {
            vec_bytes(labels)
                + labels
                    .iter()
                    .map(|(k, v)| k.capacity() + v.capacity())
                    .sum::<usize>()
        }
        let mut heap = vec_bytes(&reply.series);
        for s in &reply.series {
            heap += labels_heap(&s.labels) + vec_bytes(&s.exemplars);
            for e in &s.exemplars {
                heap += labels_heap(&e.labels);
            }
        }
        heap
    }
}

impl RetainedReply {
    fn decode(raw: &[u8], mut held: QueryReservation) -> Result<Self, ClusterHttpError> {
        let mut scratch = held.temporary();
        scratch.add(reply_size::scratch_bytes(raw))?;
        let size = peer_rpc::decode_reply::<reply_size::Reply>(raw)
            .map_err(|e| query_rpc_error("exemplar read RPC", e))?;
        held.add(size.series)?;
        let reply = peer_rpc::decode_reply::<ReadReply>(raw)
            .map_err(|e| query_rpc_error("exemplar read RPC", e))?;
        // Reconcile actual capacities even if a future decoder grows Vec differently.
        held.resize(reply_size::retained(&reply))?;
        Ok(Self { reply, held })
    }

    fn encode(&self) -> Result<bytes::Bytes, String> {
        // Same Result envelope as peer_rpc::reply. The HTTP writer has a
        // separate 16 MiB limit which does not apply to peer frames.
        let mut out = PeerReplyWriter {
            bytes: Vec::new(),
            held: self.held.temporary(),
        };
        serde_json::to_writer(&mut out, &Result::<_, String>::Ok(&self.reply))
            .map_err(|e| e.to_string())?;
        Ok(out.held.bind(out.bytes)?)
    }
}

struct PeerReplyWriter {
    bytes: Vec<u8>,
    held: QueryReservation,
}

impl io::Write for PeerReplyWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let required = self.bytes.len() + buf.len();
        if required > self.bytes.capacity() {
            let capacity = required.max(self.bytes.capacity() * 2);
            self.held.resize(capacity)?;
            self.bytes.reserve_exact(capacity - self.bytes.len());
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn compile_selection(
    selectors: &[Vec<(String, String, String)>],
    range: TimeRange,
) -> Result<read_selection::CompiledReadSelection, ClusterHttpError> {
    let mut clauses = Vec::with_capacity(selectors.len());
    for matchers in selectors {
        let mut compiled = Vec::with_capacity(matchers.len());
        for (name, op, value) in matchers {
            let op = match op.as_str() {
                "=" => Op::Eq,
                "!=" => Op::Ne,
                "=~" => Op::Re,
                "!~" => Op::Nre,
                _ => {
                    return Err(ClusterHttpError::bad_data(format!(
                        "unknown matcher operator {op:?}"
                    )))
                }
            };
            compiled.push(
                SeriesMatcher::remote_read(name.as_bytes(), op, value.as_bytes(), REGEX_DFA_BYTES)
                    .map_err(ClusterHttpError::from_request_error)?,
            );
        }
        clauses.push(compiled);
    }
    ReadSelection::engine(
        MatcherEngine::PromqlStorage,
        &clauses,
        range.min_ts,
        range.max_ts,
    )
    .compile(range)?
    .ok_or_else(|| ClusterHttpError::internal("compiled exemplar selection missing"))
}

fn wire_selectors(expr: &parser::Expr) -> Vec<Vec<(String, String, String)>> {
    let mut selectors = Vec::new();
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        match expr {
            parser::Expr::Selector { matchers, .. } => selectors.push(
                matchers
                    .iter()
                    .map(|m| {
                        let op = match m.op {
                            MatchOp::Eq => "=",
                            MatchOp::Ne => "!=",
                            MatchOp::Re => "=~",
                            MatchOp::Nre => "!~",
                        };
                        (m.name.clone(), op.to_owned(), m.value.clone())
                    })
                    .collect(),
            ),
            parser::Expr::Number(_) | parser::Expr::String(_) => {}
            parser::Expr::Subquery { expr, .. }
            | parser::Expr::Paren(expr)
            | parser::Expr::Unary { expr, .. } => pending.push(expr),
            parser::Expr::Binary { lhs, rhs, .. } => pending.extend([&**rhs, &**lhs]),
            parser::Expr::Aggregate { param, expr, .. } => {
                pending.push(expr);
                pending.extend(param.as_deref());
            }
            parser::Expr::Call { args, .. } => pending.extend(args.iter().rev()),
        }
    }
    selectors
}

enum CollectStop {
    Truncated,
    Error(ClusterHttpError),
}

fn collect_exemplar_views(
    views: Vec<ExemplarReadView<RealFs>>,
    compiled: &read_selection::CompiledReadSelection,
    max_bytes: usize,
    mut held: QueryReservation,
) -> Result<RetainedReply, ClusterHttpError> {
    let label_terms = compiled.label_terms();
    let mut reply = ReadReply::default();
    let mut bytes = 0usize;
    for view in views {
        if view.is_empty_hint() {
            continue;
        }
        let candidates = view.label_candidates(&label_terms);
        let outcome = view.visit_exemplars(
            candidates.as_deref(),
            |def| compiled.matches_any(&def.canonical_labels),
            |e| CollectStop::Error(ClusterHttpError::unavailable(e.to_string())),
            |def, list| {
                let series_labels: Labels = def
                    .canonical_labels
                    .iter()
                    .map(|l| (l.name.clone(), l.value.clone()))
                    .collect();
                let exemplars: Vec<Exemplar> = list.iter().map(Exemplar::from_timed).collect();
                let cost = labels_bytes(&series_labels)
                    + exemplars.iter().map(Exemplar::bytes).sum::<usize>();
                bytes = bytes.saturating_add(cost);
                if bytes > max_bytes {
                    return Err(CollectStop::Truncated);
                }
                reserve_one(&mut reply.series, &mut held)
                    .map_err(|e| CollectStop::Error(e.into()))?;
                held.add(cost).map_err(|e| CollectStop::Error(e.into()))?;
                reply.series.push(SeriesExemplars {
                    labels: series_labels,
                    exemplars,
                });
                Ok(())
            },
        );
        match outcome {
            Ok(()) => {}
            Err(CollectStop::Truncated) => {
                reply.truncated = true;
                break;
            }
            Err(CollectStop::Error(err)) => return Err(err),
        }
    }
    Ok(RetainedReply { reply, held })
}

impl ClusterRuntime {
    /// `EXEMPLAR_READ` from a coordinator. The reply holds query memory until it is sent.
    pub(super) fn reply_exemplars(&self, request: ReadRequest) -> Result<bytes::Bytes, String> {
        let reply = self
            .read_local_tablet_exemplars(&request)
            .map_err(|e| e.message)?;
        reply.encode()
    }

    fn read_local_tablet_exemplars(
        &self,
        request: &ReadRequest,
    ) -> Result<RetainedReply, ClusterHttpError> {
        let (id, node) = self.product_node()?;
        let snapshot = self.refresh_snapshot()?;
        let range = TimeRange::inclusive(request.start, request.end)
            .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;
        let compiled = compile_selection(&request.selectors, range)?;
        const IN_FLIGHT_COMMIT_WAIT: Duration = Duration::from_millis(250);
        enum ReadPinOutcome<T> {
            Ready(T),
            WaitInFlightCommit,
        }

        let commit_wait_deadline = Instant::now() + IN_FLIGHT_COMMIT_WAIT;
        let (ticket, views) = loop {
            let commit_gen = node.commit_notify.current();
            let outcome = {
                let pool = node.pool.read();
                product::check_product_storage_health(&pool)?;
                let fence = pool
                    .tablet_fence_state(request.tablet)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                let Some(route) = active_primary(&snapshot, request.group, id, fence) else {
                    return Err(ClusterHttpError::unavailable(
                        "read primary placement unavailable",
                    ));
                };
                let required = route
                    .secondary
                    .as_ref()
                    .map_or(request.minimum.committed_seq, |secondary| {
                        secondary.committed_seq.max(request.minimum.committed_seq)
                    });
                let cov = pool
                    .tablet_coverage(request.tablet)
                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                if fence.installed_epoch != request.minimum.epoch
                    || fence.committed_seq < required
                    || cov.evaluate_query(fence.committed_seq, range) != CoverageCheck::Complete
                {
                    if fence.installed_epoch == request.minimum.epoch
                        && fence.committed_seq < required
                        && fence.durable_seq >= required
                        && Instant::now() < commit_wait_deadline
                    {
                        ReadPinOutcome::WaitInFlightCommit
                    } else {
                        return Err(ClusterHttpError::unavailable(
                            "read committed coverage unavailable",
                        ));
                    }
                } else {
                    let leases = node.leases.read();
                    let ticket = leases
                        .get(&request.tablet)
                        .ok_or_else(|| ClusterHttpError::unavailable("read lease missing"))?
                        .check_before_read(
                            request.minimum.epoch,
                            fence.committed_seq,
                            Some(required),
                            self.clock.as_ref(),
                        )
                        .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                    let views = request
                        .scopes
                        .iter()
                        .copied()
                        .map(|scope| {
                            pool.open_exemplar_read_view(
                                request.tablet,
                                scope,
                                ticket.watermark,
                                range,
                            )
                            .map_err(|e| ClusterHttpError::unavailable(e.to_string()))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    ReadPinOutcome::Ready((ticket, views))
                }
            };
            match outcome {
                ReadPinOutcome::Ready(pinned) => break pinned,
                ReadPinOutcome::WaitInFlightCommit => {
                    let _ = node
                        .commit_notify
                        .wait_until(commit_gen, commit_wait_deadline);
                }
            }
        };

        let mut retained = collect_exemplar_views(
            views,
            &compiled,
            request.max_bytes.min(MAX_NODE_REPLY),
            self.query_memory.reservation(),
        )?;
        let lease = self.ticket_lease(request.group, ticket, self.product()?);
        self.receive_verify(&lease.ticket)?;
        retained.reply.lease = Some(lease);
        Ok(retained)
    }

    /// `GET|POST /api/v1/query_exemplars`, as in Prometheus, backed by durable tablet storage.
    pub(crate) fn query_exemplars_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
    ) -> Result<QueryOutput, ClusterHttpError> {
        let (auth, initial_snapshot) = self.authorize_read_request(raw_uri, headers)?;
        let start =
            parse_prom_timestamp_param(params, "start", Some(i64::MIN), parse_timestamp_ms)?;
        let end = parse_prom_timestamp_param(params, "end", Some(i64::MAX), parse_timestamp_ms)?;
        if end < start {
            return Err(ClusterHttpError::bad_data(
                "end timestamp must not be before start timestamp",
            ));
        }
        let query = params
            .iter()
            .find(|(k, _)| k == "query")
            .map_or("", |(_, v)| v.as_str());
        let expr =
            parser::parse(query).map_err(|e| ClusterHttpError::bad_data(format_parse_error(&e)))?;
        let selectors = wire_selectors(&expr);
        if selectors.is_empty() {
            let body = br#"{"status":"success","data":null}"#.to_vec();
            return Ok(QueryOutput::new(body, self.query_memory.reservation())?);
        }
        // Validate selector regexes/matchers upfront so invalid syntax fails with 400 immediately.
        let full_range = TimeRange::inclusive(start, end)
            .map_err(|e| ClusterHttpError::bad_data(e.to_string()))?;
        let compiled_local = compile_selection(&selectors, full_range)?;
        if auth.authorized_scopes.is_empty() {
            let body = br#"{"status":"success","data":[]}"#.to_vec();
            return Ok(QueryOutput::new(body, self.query_memory.reservation())?);
        }

        let mut first = Some(initial_snapshot);
        self.retry_during_handoff(None, || {
            let snapshot = match first.take() {
                Some(snap) => snap,
                None => self.refresh_snapshot()?,
            };
            let viewer = auth.viewer_privilege();
            let fanout = hourwing_router::plan_query_fanout(
                &auth,
                start,
                end,
                0,
                None,
                &QueryAstSummary::raw_selector(),
                PROMQL_PUSHDOWN_BUDGET_BYTES,
                &snapshot,
            )
            .map_err(|e| ClusterHttpError::from_client_error(e.to_client_response(viewer)))?;

            match &self.product {
                Some(product) => {
                    let mut by_node: BTreeMap<NodeId, Vec<(PlannedTabletRead, ReadRequest)>> =
                        BTreeMap::new();
                    for planned in fanout.tablet_reads {
                        let route = product::product_route(
                            &snapshot,
                            planned.scope_group,
                            planned.tablet_id,
                            planned.watermark.epoch,
                        )?;
                        let seq = route
                            .secondary
                            .as_ref()
                            .map_or(planned.watermark.committed_seq, |s| {
                                s.committed_seq.max(planned.watermark.committed_seq)
                            });
                        let request = ReadRequest {
                            group: planned.scope_group,
                            tablet: planned.tablet_id,
                            minimum: ReadWatermark::new(planned.watermark.epoch, seq),
                            scopes: planned.target_scopes.clone(),
                            selectors: selectors.clone(),
                            start: planned.effective_time_range.min_ts,
                            end: planned.effective_time_range.max_ts,
                            max_bytes: MAX_NODE_REPLY,
                        };
                        by_node
                            .entry(planned.target_node)
                            .or_default()
                            .push((planned, request));
                    }

                    let call_peer = |rpc: &crate::peer_rpc::PeerRpc,
                                     memory: &Arc<QueryMemory>,
                                     target: NodeId,
                                     request: &ReadRequest|
                     -> Result<RetainedReply, ClusterHttpError> {
                        let raw = rpc
                            .call_query(target.0, EXEMPLAR_READ, request, memory)
                            .map_err(|e| query_rpc_error("exemplar read RPC", e))?;
                        RetainedReply::decode(&raw, memory.reservation())
                    };

                    let run_node = |target: NodeId,
                                    items: Vec<(PlannedTabletRead, ReadRequest)>|
                     -> Result<
                        Vec<(NodeId, Instant, RetainedReply)>,
                        ClusterHttpError,
                    > {
                        let mut out = Vec::with_capacity(items.len());
                        for (_planned, request) in items {
                            let sent = Instant::now();
                            let reply = if target.0 == product.rpc.id {
                                self.read_local_tablet_exemplars(&request)?
                            } else {
                                call_peer(&product.rpc, &self.query_memory, target, &request)?
                            };
                            out.push((target, sent, reply));
                        }
                        Ok(out)
                    };

                    let mut collected = Vec::new();
                    if by_node.len() <= 1 {
                        for (target, items) in by_node {
                            collected.extend(run_node(target, items)?);
                        }
                    } else {
                        let mut local_bucket = by_node.remove(&NodeId(product.rpc.id));
                        let mut remote_iter = by_node.into_iter();
                        let first_remote = if local_bucket.is_none() {
                            remote_iter.next()
                        } else {
                            None
                        };
                        let remote_tasks: Vec<_> = remote_iter
                            .map(|(target, items)| {
                                let rpc = product.rpc.clone();
                                let memory = self.query_memory.clone();
                                move || -> Result<
                                    Vec<(NodeId, Instant, RetainedReply)>,
                                    ClusterHttpError,
                                > {
                                    let mut out = Vec::with_capacity(items.len());
                                    for (_planned, request) in items {
                                        let sent = Instant::now();
                                        let reply = call_peer(&rpc, &memory, target, &request)?;
                                        out.push((target, sent, reply));
                                    }
                                    Ok(out)
                                }
                            })
                            .collect();
                        let (first_res, rest_res) = product
                            .fanout
                            .execute(
                                || {
                                    if let Some(items) = local_bucket.take() {
                                        run_node(NodeId(product.rpc.id), items)
                                    } else if let Some((target, items)) = first_remote {
                                        run_node(target, items)
                                    } else {
                                        Ok(Vec::new())
                                    }
                                },
                                remote_tasks,
                            )
                            .map_err(|_| {
                                ClusterHttpError::internal("exemplar read worker panicked")
                            })?;
                        collected.extend(first_res?);
                        for chunk in rest_res {
                            collected.extend(chunk?);
                        }
                    }

                    let mut tickets = Vec::with_capacity(collected.len());
                    let mut replies = Vec::with_capacity(collected.len());
                    for (target, sent, mut retained) in collected {
                        let lease = retained.reply.lease.take().ok_or_else(|| {
                            ClusterHttpError::unavailable("exemplar read missing primary lease")
                        })?;
                        tickets.push(lease.at_coordinator(target, sent));
                        replies.push(retained);
                    }
                    self.verify_tickets_before_return(&tickets)?;
                    merge_replies(replies, Vec::new(), self.query_memory.reservation())
                }
                None => {
                    let mut replies = Vec::new();
                    let mut tickets = Vec::new();
                    let mut raw_storage_gaps: Vec<CoverageGap> = Vec::new();

                    for planned in &fanout.tablet_reads {
                        let node = self.nodes.get(&planned.target_node).ok_or_else(|| {
                            ClusterHttpError::unavailable("target read node missing")
                        })?;
                        if planned.role == SelectedReadRole::PrimaryLease {
                            let ticket = {
                                let leases = node.leases.read();
                                let lease = leases.get(&planned.tablet_id).ok_or_else(|| {
                                    ClusterHttpError::unavailable(
                                        "primary monotonic read lease missing",
                                    )
                                })?;
                                lease
                                    .check_before_read(
                                        planned.watermark.epoch,
                                        planned.watermark.committed_seq,
                                        None,
                                        self.clock.as_ref(),
                                    )
                                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?
                            };
                            tickets.push(PinnedReadTicket::Local(planned.target_node, ticket));
                        }
                        let required_seq = snapshot
                            .group_topology(planned.scope_group)
                            .ok()
                            .and_then(|g| {
                                g.tablets()
                                    .iter()
                                    .find(|t| t.tablet_id == planned.tablet_id)
                            })
                            .and_then(|t| t.secondary.as_ref().map(|s| s.committed_seq))
                            .map_or(planned.watermark.committed_seq, |sec_seq| {
                                planned.watermark.committed_seq.max(sec_seq)
                            });
                        let effective_watermark =
                            ReadWatermark::new(planned.watermark.epoch, required_seq);
                        let mut views = Vec::new();
                        let fallback_gap = {
                            let pool = node.pool.read();
                            let cov = pool
                                .tablet_coverage(planned.tablet_id)
                                .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?;
                            let gap =
                                match cov.evaluate_query(required_seq, planned.effective_time_range)
                                {
                                    CoverageCheck::Complete => None,
                                    CoverageCheck::WatermarkLagging { .. } => {
                                        return Err(ClusterHttpError::unavailable(
                                            "storage replica committed_seq lags behind required watermark",
                                        ));
                                    }
                                    CoverageCheck::Gap(gap) => {
                                        if planned.historical_fallback.is_none() {
                                            raw_storage_gaps.push(gap);
                                            continue;
                                        }
                                        Some(gap)
                                    }
                                };
                            for &scope_id in &planned.target_scopes {
                                views.push(
                                    pool.open_exemplar_read_view(
                                        planned.tablet_id,
                                        scope_id,
                                        effective_watermark,
                                        planned.effective_time_range,
                                    )
                                    .map_err(|e| ClusterHttpError::unavailable(e.to_string()))?,
                                );
                            }
                            gap
                        };
                        if let (Some(gap), Some(fb)) = (fallback_gap, &planned.historical_fallback) {
                            let donor_ok = self.nodes.get(&fb.donor_node).and_then(|donor| {
                                let pool = donor.pool.read();
                                let fence = pool.tablet_fence_state(planned.tablet_id).ok()?;
                                let cov = pool.tablet_coverage(planned.tablet_id).ok()?;
                                if !matches!(
                                    fence.role,
                                    TabletRole::Primary | TabletRole::Secondary
                                ) || fence.committed_seq < effective_watermark.committed_seq
                                    || cov.evaluate_query(
                                        effective_watermark.committed_seq,
                                        planned.effective_time_range,
                                    ) != CoverageCheck::Complete
                                {
                                    return None;
                                }
                                let mut donor_views = Vec::with_capacity(planned.target_scopes.len());
                                for &scope_id in &planned.target_scopes {
                                    donor_views.push(
                                        pool.open_exemplar_read_view(
                                            planned.tablet_id,
                                            scope_id,
                                            effective_watermark,
                                            planned.effective_time_range,
                                        )
                                        .ok()?,
                                    );
                                }
                                Some(donor_views)
                            });
                            match donor_ok {
                                Some(donor_views) => views.extend(donor_views),
                                None => raw_storage_gaps.push(gap),
                            }
                        }
                        if !views.is_empty() {
                            replies.push(collect_exemplar_views(
                                views,
                                &compiled_local,
                                MAX_NODE_REPLY,
                                self.query_memory.reservation(),
                            )?);
                        }
                    }

                    if !raw_storage_gaps.is_empty() {
                        let sanitized = hourwing_router::DiagnosticFilter::sanitize_coverage_gaps(
                            &auth,
                            &snapshot,
                            fanout.effective_time_range,
                            &raw_storage_gaps,
                        );
                        let err = hourwing_router::RouterError::CoverageGap { gaps: sanitized };
                        return Err(ClusterHttpError::from_client_error(
                            err.to_client_response(viewer),
                        ));
                    }
                    self.verify_tickets_before_return(&tickets)?;
                    merge_replies(replies, Vec::new(), self.query_memory.reservation())
                }
            }
        })
    }
}

fn merge_replies(
    replies: Vec<RetainedReply>,
    mut warnings: Vec<String>,
    held: QueryReservation,
) -> Result<QueryOutput, ClusterHttpError> {
    // Payloads move into the map. Keep their original charges through JSON
    // encoding and admit only new map entries and growing replica lists.
    let mut retained = Vec::with_capacity(replies.len());
    let mut merging = held.temporary();
    let mut merged_bytes = 0;
    let mut merged: BTreeMap<Labels, Vec<Exemplar>> = BTreeMap::new();
    for RetainedReply { reply, held } in replies {
        retained.push(held);
        let bytes: usize = reply.series.iter().map(SeriesExemplars::bytes).sum();
        merged_bytes += bytes;
        if merged_bytes > MAX_MERGED_BYTES {
            return Err(ClusterHttpError::cost_limit(format!(
                "exemplars exceed {} MiB before merging tablets; narrow the selectors or the time range",
                MAX_MERGED_BYTES >> 20
            )));
        }
        if reply.truncated {
            warnings.push(format!(
                "a tablet returned only part of its exemplars: its reply is limited to {} MiB",
                MAX_NODE_REPLY >> 20
            ));
        }
        for series in reply.series {
            use std::collections::btree_map::Entry;
            match merged.entry(series.labels) {
                Entry::Vacant(entry) => {
                    merging.add(std::mem::size_of::<SeriesExemplars>())?;
                    entry.insert(series.exemplars);
                }
                Entry::Occupied(mut entry) => {
                    let list = entry.get_mut();
                    let extra =
                        (list.len() + series.exemplars.len()).saturating_sub(list.capacity());
                    if extra != 0 {
                        merging.add(extra * std::mem::size_of::<Exemplar>())?;
                        list.reserve_exact(series.exemplars.len());
                    }
                    list.extend(series.exemplars);
                }
            }
        }
    }
    warnings.dedup();
    let mut out = BoundedResponseWriter {
        bytes: Vec::new(),
        held,
        busy: false,
        exceeded: false,
    };
    let written = write_exemplars_json(&mut out, merged, &warnings);
    if out.busy {
        return Err(QueryBusy.into());
    }
    if out.exceeded {
        return Err(ClusterHttpError::cost_limit(
            "query response exceeds 16 MiB",
        ));
    }
    written.map_err(|e| ClusterHttpError::internal(e.to_string()))?;
    Ok(QueryOutput::new(out.bytes, out.held)?)
}

fn write_exemplars_json(
    out: &mut BoundedResponseWriter,
    merged: BTreeMap<Labels, Vec<Exemplar>>,
    warnings: &[String],
) -> io::Result<()> {
    let write_labels = |out: &mut BoundedResponseWriter, labels: &Labels| -> io::Result<()> {
        out.write_all(b"{")?;
        for (i, (name, value)) in labels.iter().enumerate() {
            if i > 0 {
                out.write_all(b",")?;
            }
            write_jsoniter_raw_string(out, name.as_bytes())?;
            out.write_all(b":")?;
            write_jsoniter_raw_string(out, value.as_bytes())?;
        }
        out.write_all(b"}")
    };
    out.write_all(br#"{"status":"success","data":["#)?;
    for (i, (labels, mut exemplars)) in merged.into_iter().enumerate() {
        exemplars.sort_unstable_by(Exemplar::order);
        exemplars.dedup();
        if i > 0 {
            out.write_all(b",")?;
        }
        out.write_all(br#"{"seriesLabels":"#)?;
        write_labels(out, &labels)?;
        out.write_all(br#","exemplars":["#)?;
        for (j, e) in exemplars.iter().enumerate() {
            if j > 0 {
                out.write_all(b",")?;
            }
            out.write_all(br#"{"labels":"#)?;
            write_labels(out, &e.labels)?;
            out.write_all(br#","value":"#)?;
            write_wire_number_string(out, e.value())?;
            out.write_all(br#","timestamp":"#)?;
            write_wire_timestamp(out, e.timestamp)?;
            out.write_all(b"}")?;
        }
        out.write_all(b"]}")?;
    }
    out.write_all(b"]")?;
    if !warnings.is_empty() {
        out.write_all(br#","warnings":"#)?;
        serde_json::to_writer(&mut *out, warnings)?;
    }
    out.write_all(b"}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn exemplar(trace: &str, value: f64, timestamp: i64) -> Exemplar {
        Exemplar {
            labels: labels(&[("trace_id", trace)]),
            value: value.to_bits(),
            timestamp,
        }
    }

    fn series(name: &str, exemplars: Vec<Exemplar>) -> SeriesExemplars {
        SeriesExemplars {
            labels: labels(&[("__name__", name), ("job", "api")]),
            exemplars,
        }
    }

    // One sample and three k=v exemplars. Put the sample last so even a
    // decoder with no scratch allowance must continue past rejected fields.
    fn three_exemplars(protocol: WriteProtocol) -> Vec<u8> {
        let (mut raw, mut series, exemplar) = match protocol {
            WriteProtocol::V1 => (
                vec![0x0a],
                b"\x0a\x0d\x0a\x08__name__\x12\x01m".to_vec(),
                &b"\x1a\x0a\x0a\x06\x0a\x01k\x12\x01v\x18\x07"[..],
            ),
            WriteProtocol::V2 => (
                b"\x22\x00\x22\x08__name__\x22\x01m\x22\x01k\x22\x01v\x2a".to_vec(),
                vec![0x0a, 2, 1, 2],
                &b"\x22\x06\x0a\x02\x03\x04\x18\x07"[..],
            ),
        };
        series.extend(exemplar.repeat(3));
        series.extend([0x12, 2, 0x10, 7]);
        raw.push(series.len() as u8);
        raw.extend(series);
        raw
    }

    #[test]
    fn scratch_capacity_is_bounded_per_request_and_zero_on_preflight() {
        use std::mem::size_of;
        let slot = size_of::<hourwing_remote::Exemplar>() + size_of::<hourwing_remote::Label<'_>>();
        for protocol in [WriteProtocol::V1, WriteProtocol::V2] {
            let raw = three_exemplars(protocol);
            let (counts, limited) = visit_write_series(protocol, &raw, None, false, |s| {
                assert_eq!(s.exemplars.capacity(), 0);
                assert_eq!(s.exemplar_labels.capacity(), 0);
            })
            .unwrap();
            assert_eq!((counts.floats, limited), (1, 3));
            for (limit, kept) in [(2 * slot, 2), (2 * slot - 1, 1)] {
                let (counts, limited) =
                    visit_write_series_with_limit(protocol, &raw, None, true, limit, |s| {
                        assert_eq!((s.exemplars.len(), s.exemplar_labels.len()), (kept, kept));
                        assert_eq!(s.labels_of(&s.exemplars[0])[0].value, b"v");
                    })
                    .unwrap();
                assert_eq!((counts.floats, limited), (1, 3 - kept));
            }
        }
    }

    #[test]
    fn durable_exemplars_survive_cluster_reopen_and_enforce_tenant_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let make_cfg = || {
            let mut config = ClusterRuntimeConfig::new(dir.path());
            config.node_count = 2;
            config.tablet_count = 2;
            config
        };
        let raw = three_exemplars(WriteProtocol::V2);
        {
            let rt = ClusterRuntime::open(make_cfg()).unwrap();
            let written = rt
                .ingest_remote_write("/api/v1/write", &[], WriteProtocol::V2, &raw, &raw)
                .unwrap();
            assert_eq!(written.floats, 1);
            assert_eq!(written.exemplars, 3);
            let output = rt
                .query_exemplars_response(
                    "/api/v1/query_exemplars",
                    &[],
                    &[
                        ("query".into(), "m".into()),
                        ("start".into(), "0".into()),
                        ("end".into(), "1".into()),
                    ],
                )
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&output.bytes).unwrap();
            assert_eq!(body["status"], "success");
            assert_eq!(body["data"].as_array().unwrap().len(), 1);
            assert_eq!(body["data"][0]["exemplars"].as_array().unwrap().len(), 1);
            assert_eq!(body["data"][0]["exemplars"][0]["labels"]["k"], "v");
        }
        // Reopen from disk only: committed exemplars must survive restart.
        {
            let rt = ClusterRuntime::open(make_cfg()).unwrap();
            let output = rt
                .query_exemplars_response(
                    "/api/v1/query_exemplars",
                    &[],
                    &[
                        ("query".into(), "m".into()),
                        ("start".into(), "0".into()),
                        ("end".into(), "1".into()),
                    ],
                )
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&output.bytes).unwrap();
            assert_eq!(body["status"], "success");
            assert_eq!(body["data"].as_array().unwrap().len(), 1);
            assert_eq!(body["data"][0]["exemplars"][0]["labels"]["k"], "v");
        }
    }

    fn reply_wire(count: usize) -> Vec<u8> {
        peer_rpc::reply(Ok(ReadReply {
            lease: None,
            series: (0..count)
                .map(|i| {
                    series(
                        &format!("s{i}"),
                        (0..=i)
                            .map(|t| exemplar("a\n\"雪", 1.0, t as i64))
                            .collect(),
                    )
                })
                .collect(),
            truncated: false,
        }))
        .unwrap()
    }

    #[test]
    fn remote_admission_covers_vec_capacity_and_decoded_text_while_wire_is_live() {
        for count in [0, 1, 4, 5, 9] {
            let raw = reply_wire(count);
            let pool = QueryMemory::new(64 << 10);
            let wire = pool.reservation().bind(raw).unwrap();
            let wire_charge = pool.used();
            let reply = RetainedReply::decode(&wire, pool.reservation()).unwrap();
            let heap = reply_size::retained(&reply.reply);
            assert_eq!(
                peer_rpc::decode_reply::<reply_size::Reply>(&wire)
                    .unwrap()
                    .series,
                heap
            );
            assert_eq!(pool.used(), wire_charge + heap);
            drop(wire);
            assert_eq!(pool.used(), heap);
            drop(reply);
            assert_eq!(pool.used(), 0);
        }
    }

    #[test]
    fn escaped_labels_reserve_only_one_temporary_unescape_buffer() {
        let raw = reply_wire(9);
        let scratch = reply_size::scratch_bytes(&raw);
        assert_eq!(scratch, 2 * r#"a\n\"雪"#.len());
        let size = peer_rpc::decode_reply::<reply_size::Reply>(&raw)
            .unwrap()
            .series;
        let tight = QueryMemory::new(size + scratch - 1);
        let err = RetainedReply::decode(&raw, tight.reservation())
            .err()
            .unwrap();
        assert_eq!(err.error_type, "query_memory");
        assert_eq!(tight.used(), 0);
        let exact = QueryMemory::new(size + scratch);
        let reply = RetainedReply::decode(&raw, exact.reservation()).unwrap();
        assert_eq!(exact.used(), size);
        drop(reply);
        assert_eq!(exact.used(), 0);
    }

    #[test]
    fn waiting_peer_replies_compete_before_merge_and_release_on_http_failure() {
        let raw = reply_wire(1);
        let size = peer_rpc::decode_reply::<reply_size::Reply>(&raw)
            .unwrap()
            .series;
        // Enough for both replies and one map entry, but not the HTTP body.
        let pool = QueryMemory::new(2 * size + std::mem::size_of::<SeriesExemplars>());
        let first = RetainedReply::decode(&raw, pool.reservation()).unwrap();
        let wire = pool.reservation().bind(raw.clone()).unwrap();
        let err = RetainedReply::decode(&wire, pool.reservation())
            .err()
            .unwrap();
        assert_eq!(err.error_type, "query_memory");
        drop(wire);
        assert_eq!(pool.used(), size);
        let second = RetainedReply::decode(&raw, pool.reservation()).unwrap();
        let error = merge_replies(vec![first, second], Vec::new(), pool.reservation())
            .err()
            .unwrap();
        assert_eq!(error.status_code, 503);
        assert_eq!(error.error_type, "query_memory");
        assert_eq!(error.message, QUERY_BUSY);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn small_http_budget_handles_empty_replies_duplicates_and_truncation() {
        let pool = QueryMemory::new(128);
        let empty = RetainedReply::decode(&reply_wire(0), pool.reservation()).unwrap();
        let output = merge_replies(vec![empty], Vec::new(), pool.reservation()).unwrap();
        assert_eq!(output.bytes, br#"{"status":"success","data":[]}"#);
        drop(output);
        assert_eq!(pool.used(), 0);

        let pool = QueryMemory::new(4096);
        let raw = reply_wire(1);
        let replies = (0..2)
            .map(|_| {
                let mut reply = RetainedReply::decode(&raw, pool.reservation()).unwrap();
                reply.reply.truncated = true;
                reply
            })
            .collect();
        let output = merge_replies(replies, vec!["warn".into()], pool.reservation()).unwrap();
        let body: serde_json::Value = serde_json::from_slice(&output.bytes).unwrap();
        assert_eq!(body["data"][0]["exemplars"].as_array().unwrap().len(), 1);
        assert_eq!(body["warnings"].as_array().unwrap().len(), 2);
        assert_eq!(body["warnings"][0], "warn");
        assert!(body["warnings"][1].as_str().unwrap().contains("8 MiB"));
        let encoded = output.bytes.capacity();
        assert_eq!(pool.used(), encoded);
        let tail = bytes::Bytes::from_owner(output).slice(1..);
        assert_eq!(pool.used(), encoded);
        drop(tail);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn wire_exemplars_follow_prometheus_label_rules() {
        let label = |name: &'static str, value: &'static str| hourwing_remote::Label {
            name: name.as_bytes(),
            value: value.as_bytes(),
        };
        let e = from_wire(&[label("z", "1"), label("a", ""), label("b", "2")]).unwrap();
        assert_eq!(
            e,
            vec![
                CanonicalLabel::new("b", "2").unwrap(),
                CanonicalLabel::new("z", "1").unwrap(),
            ]
        );
        assert!(from_wire(&[label("", "x")]).is_none());
        assert!(from_wire(&[label("a", "1"), label("a", "2")]).is_none());
        let long = "v".repeat(MAX_LABEL_RUNES);
        let at_limit = hourwing_remote::Label {
            name: b"",
            value: long.as_bytes(),
        };
        assert!(from_wire(&[hourwing_remote::Label {
            name: b"k",
            ..at_limit
        }])
        .is_none());
        assert!(from_wire(&[hourwing_remote::Label {
            name: b"k",
            value: &long.as_bytes()[1..]
        }])
        .is_some());
    }

    #[test]
    fn selectors_come_from_every_vector_and_range_selector() {
        let expr = parser::parse(r#"sum(rate(a{job="x"}[5m])) / on() b - 1"#).unwrap();
        let selectors = wire_selectors(&expr);
        assert_eq!(
            selectors,
            [
                vec![
                    ("__name__".to_owned(), "=".to_owned(), "a".to_owned()),
                    ("job".to_owned(), "=".to_owned(), "x".to_owned()),
                ],
                vec![("__name__".to_owned(), "=".to_owned(), "b".to_owned())],
            ]
        );
        assert!(wire_selectors(&parser::parse("1 + 2").unwrap()).is_empty());
    }

    #[test]
    fn the_response_matches_the_prometheus_format() {
        let mut merged = BTreeMap::new();
        merged.insert(
            labels(&[("__name__", "m")]),
            vec![
                exemplar("b", 2.0, 2500),
                exemplar("a", 1e-7, 1000),
                exemplar("a", 1e-7, 1000),
            ],
        );
        let mut out = BoundedResponseWriter {
            bytes: Vec::new(),
            held: QueryMemory::new(1 << 20).reservation(),
            busy: false,
            exceeded: false,
        };
        write_exemplars_json(&mut out, merged, &["w".to_owned()]).unwrap();
        assert_eq!(
            String::from_utf8(out.bytes).unwrap(),
            r#"{"status":"success","data":[{"seriesLabels":{"__name__":"m"},"exemplars":[{"labels":{"trace_id":"a"},"value":"1e-07","timestamp":1},{"labels":{"trace_id":"b"},"value":"2","timestamp":2.5}]}],"warnings":["w"]}"#
        );
    }
}
