// SPDX-License-Identifier: Apache-2.0
//! Exemplars are best effort, as in Prometheus. Once a write's samples are durable on both
//! replicas, the ingress hands its exemplars to the primary and the secondary of each series'
//! tablet, which keep them in a bounded buffer in memory. A query asks every storage node and
//! merges the answers. A restarted node starts empty while the other copy still answers; when
//! both copies are gone, so are the exemplars. Nothing here touches the WAL or the parts.

use super::*;
use crate::peer_rpc::{self, PeerRpc, EXEMPLAR_READ, EXEMPLAR_WRITE};
use std::cmp::Ordering as CmpOrdering;
use std::collections::VecDeque;
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc;

/// Prometheus' limit on the characters of an exemplar's label names and values together.
pub(crate) const MAX_LABEL_RUNES: usize = 128;
/// Exemplars that one write request may add; the rest are dropped and counted.
pub(super) const MAX_PER_REQUEST: usize = 100_000;
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
/// Estimated JSON bytes of one `EXEMPLAR_WRITE` body.
const MAX_SEND_BODY: usize = 1 << 20;
/// One storage node's reply to a query.
const MAX_NODE_REPLY: usize = 8 << 20;
/// All replies of one query before duplicates are merged. Each exemplar has two copies.
const MAX_MERGED_BYTES: usize = 32 << 20;
/// Batches waiting for the sender thread.
const QUEUE_JOBS: usize = 1024;
/// Heap bytes of one stored exemplar, series, tenant and label besides their text.
const EXEMPLAR_OVERHEAD: usize = 96;
const SERIES_OVERHEAD: usize = 192;
const SCOPE_OVERHEAD: usize = 96;
const LABEL_OVERHEAD: usize = 48;
/// Bytes of the buffer per exemplar it may hold at most.
const BYTES_PER_EXEMPLAR: usize = 200;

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

    /// Prometheus refuses an exemplar that sorts before the newest of its series by time, then
    /// value, then labels.
    fn precedes(&self, newest: &Self) -> bool {
        self.timestamp < newest.timestamp
            || self.timestamp == newest.timestamp
                && (self.value() < newest.value()
                    || self.value == newest.value && self.labels < newest.labels)
    }

    fn order(&self, other: &Self) -> CmpOrdering {
        self.timestamp
            .cmp(&other.timestamp)
            .then_with(|| self.value().total_cmp(&other.value()))
            .then_with(|| self.labels.cmp(&other.labels))
    }
}

/// Converts one decoded exemplar, or returns `None` where Prometheus refuses it: labels that
/// are not UTF-8, an empty or repeated name, or more than 128 characters in all.
pub(super) fn from_wire(
    labels: &[hourwing_remote::Label<'_>],
    value: f64,
    timestamp: i64,
) -> Option<Exemplar> {
    if labels.len() > MAX_LABEL_RUNES {
        return None;
    }
    let mut out = Labels::with_capacity(
        labels
            .iter()
            .filter(|label| !label.value.is_empty())
            .count(),
    );
    let mut runes = 0;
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
            out.push((name.to_owned(), text.to_owned()));
        }
    }
    out.sort();
    if out.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return None;
    }
    Some(Exemplar {
        labels: out,
        value: value.to_bits(),
        timestamp,
    })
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

/// The exemplars of one series of a write and the replicas of its tablet.
pub(super) struct RoutedExemplars {
    tablet: (ScopeGroupId, TabletId),
    nodes: [Option<NodeId>; 2],
    series: SeriesExemplars,
}

/// Concurrent decoders and the sender share this allowance. A repeated RW2
/// symbol can expand into an owned label for every series and both replicas.
struct Pending {
    used: AtomicUsize,
    limit: usize,
}

struct Reservation {
    pending: Arc<Pending>,
    bytes: usize,
}

impl Reservation {
    fn reserve(&mut self, bytes: usize) -> bool {
        let pending = &self.pending;
        if pending
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= pending.limit)
            })
            .is_err()
        {
            return false;
        }
        self.bytes += bytes;
        true
    }

    fn transfer(&mut self, bytes: usize) -> Self {
        self.bytes -= bytes;
        Self {
            pending: Arc::clone(&self.pending),
            bytes,
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.pending.used.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

/// Collects the valid exemplars of a write request while it is decoded.
pub(super) struct Collected {
    routed: Vec<RoutedExemplars>,
    dropped: usize,
    limited: usize,
    budget: usize,
    held: Reservation,
}

impl Default for Collected {
    fn default() -> Self {
        Self::new(Arc::new(Pending {
            used: AtomicUsize::new(0),
            limit: MAX_SEND_BODY,
        }))
    }
}

impl Collected {
    pub(super) fn is_empty(&self) -> bool {
        self.routed.is_empty()
    }

    fn new(pending: Arc<Pending>) -> Self {
        Self {
            routed: Vec::new(),
            dropped: 0,
            limited: 0,
            budget: MAX_PER_REQUEST,
            held: Reservation { pending, bytes: 0 },
        }
    }

    /// Adds the exemplars of a series whose labels are canonical and packed in `packed`.
    pub(super) fn add(
        &mut self,
        snapshot: &RoutingTableSnapshot,
        scope: ScopeId,
        packed: &[u8],
        series: &SeriesBuf<'_>,
    ) {
        let probe = series
            .samples
            .first()
            .map(|s| s.timestamp)
            .or_else(|| series.histograms.first().map(|(t, _)| *t))
            .unwrap_or_else(|| series.exemplars[0].timestamp);
        let Ok(target) = snapshot.route_write_target(scope, packed, probe) else {
            self.dropped += series.exemplars.len();
            return;
        };
        let copies = 1 + usize::from(target.tablet.secondary.is_some());
        let mut header = SERIES_OVERHEAD
            + series
                .labels
                .iter()
                .map(|label| LABEL_OVERHEAD + label.name.len() + label.value.len())
                .sum::<usize>();
        let mut exemplars = Vec::new();
        for e in &series.exemplars {
            let valid = (self.budget > 0)
                .then(|| from_wire(series.labels_of(e), e.value, e.timestamp))
                .flatten();
            match valid {
                Some(exemplar) => {
                    if !self.held.reserve((header + exemplar.bytes()) * copies) {
                        self.limited += 1;
                        continue;
                    }
                    header = 0;
                    self.budget -= 1;
                    exemplars.push(exemplar);
                }
                None => self.dropped += 1,
            }
        }
        if exemplars.is_empty() {
            return;
        }
        // Canonicalization has already checked that the labels are UTF-8.
        let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        self.routed.push(RoutedExemplars {
            tablet: (target.scope_group, target.tablet.tablet_id),
            nodes: [
                Some(target.tablet.primary.node_id),
                target.tablet.secondary.as_ref().map(|s| s.node_id),
            ],
            series: SeriesExemplars {
                labels: series
                    .labels
                    .iter()
                    .map(|l| (text(l.name), text(l.value)))
                    .collect(),
                exemplars,
            },
        });
    }
}

#[derive(Default)]
pub(crate) struct Stats {
    accepted: AtomicU64,
    rejected_tablet: AtomicU64,
    invalid: AtomicU64,
    memory_limit: AtomicU64,
    out_of_order: AtomicU64,
    evicted: AtomicU64,
    queue_full: AtomicU64,
    send_failed: AtomicU64,
}

impl Stats {
    fn add(counter: &AtomicU64, n: usize) {
        counter.fetch_add(n as u64, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct Buffer {
    scopes: HashMap<ScopeId, HashMap<Arc<Labels>, VecDeque<Exemplar>>>,
    /// One entry per stored exemplar, oldest first.
    order: VecDeque<(ScopeId, Arc<Labels>)>,
    bytes: usize,
}

/// A storage node's exemplars, in insertion order and bounded in bytes and in number. Every
/// series and tenant without exemplars is removed with its last exemplar.
pub(crate) struct ExemplarStore {
    limit_bytes: usize,
    limit_count: usize,
    buffer: RwLock<Buffer>,
    stats: Arc<Stats>,
}

impl ExemplarStore {
    fn new(limit_bytes: usize, stats: Arc<Stats>) -> Self {
        Self {
            limit_bytes,
            limit_count: (limit_bytes / BYTES_PER_EXEMPLAR).max(1),
            buffer: RwLock::new(Buffer::default()),
            stats,
        }
    }

    pub(crate) fn insert(&self, scope: ScopeId, series: Vec<SeriesExemplars>) {
        let mut guard = self.buffer.write();
        let Buffer {
            scopes,
            order,
            bytes,
        } = &mut *guard;
        let mut out_of_order = 0;
        for s in series {
            let map = scopes.entry(scope).or_insert_with(|| {
                *bytes += SCOPE_OVERHEAD;
                HashMap::new()
            });
            let key = match map.get_key_value(&s.labels) {
                Some((key, _)) => Arc::clone(key),
                None => {
                    let key = Arc::new(s.labels);
                    *bytes += SERIES_OVERHEAD + labels_bytes(&key);
                    map.insert(Arc::clone(&key), VecDeque::new());
                    key
                }
            };
            let list = map.get_mut(&key).expect("series just found or added");
            for e in s.exemplars {
                if let Some(newest) = list.back() {
                    if *newest == e {
                        continue;
                    }
                    if e.precedes(newest) {
                        out_of_order += 1;
                        continue;
                    }
                }
                *bytes += e.bytes();
                list.push_back(e);
                order.push_back((scope, Arc::clone(&key)));
            }
            if list.is_empty() {
                map.remove(&key);
                *bytes -= SERIES_OVERHEAD + labels_bytes(&key);
                if map.is_empty() {
                    scopes.remove(&scope);
                    *bytes -= SCOPE_OVERHEAD;
                }
            }
        }
        Stats::add(&self.stats.out_of_order, out_of_order);
        let evicted = self.evict(&mut guard);
        Stats::add(&self.stats.evicted, evicted);
    }

    fn evict(&self, buffer: &mut Buffer) -> usize {
        let mut evicted = 0;
        while buffer.bytes > self.limit_bytes || buffer.order.len() > self.limit_count {
            let Some((scope, key)) = buffer.order.pop_front() else {
                break;
            };
            let Some(map) = buffer.scopes.get_mut(&scope) else {
                continue;
            };
            if let Some(list) = map.get_mut(&key) {
                if let Some(e) = list.pop_front() {
                    buffer.bytes -= e.bytes();
                    evicted += 1;
                }
                if list.is_empty() {
                    map.remove(&key);
                    buffer.bytes -= SERIES_OVERHEAD + labels_bytes(&key);
                }
            }
            if map.is_empty() {
                buffer.scopes.remove(&scope);
                buffer.bytes -= SCOPE_OVERHEAD;
            }
        }
        evicted
    }

    /// Exemplars of the series in `scopes` that match one of the selectors, within `start..=end`
    /// and at most `max_bytes` in all.
    fn select(
        &self,
        scopes: &[ScopeId],
        selectors: &[Vec<PromMatcher>],
        (start, end): (i64, i64),
        max_bytes: usize,
    ) -> ReadReply {
        let buffer = self.buffer.read();
        let mut reply = ReadReply::default();
        let mut bytes = 0;
        for scope in scopes {
            let Some(map) = buffer.scopes.get(scope) else {
                continue;
            };
            for (labels, list) in map {
                let (Some(oldest), Some(newest)) = (list.front(), list.back()) else {
                    continue;
                };
                if oldest.timestamp > end
                    || newest.timestamp < start
                    || !matches_some(labels, selectors)
                {
                    continue;
                }
                let series = SeriesExemplars {
                    labels: Labels::clone(labels),
                    exemplars: list
                        .iter()
                        .filter(|e| (start..=end).contains(&e.timestamp))
                        .cloned()
                        .collect(),
                };
                if series.exemplars.is_empty() {
                    continue;
                }
                bytes += series.bytes();
                if bytes > max_bytes {
                    reply.truncated = true;
                    return reply;
                }
                reply.series.push(series);
            }
        }
        reply
    }

    fn append_metrics(&self, out: &mut String) {
        let buffer = self.buffer.read();
        let series: usize = buffer.scopes.values().map(HashMap::len).sum();
        for (name, value) in [
            ("stored", buffer.order.len()),
            ("series", series),
            ("tenants", buffer.scopes.len()),
            ("stored_bytes", buffer.bytes),
            ("limit_bytes", self.limit_bytes),
            ("limit", self.limit_count),
        ] {
            let _ = writeln!(
                out,
                "# TYPE hourwing_exemplars_{name} gauge\nhourwing_exemplars_{name} {value}"
            );
        }
    }
}

fn matches_some(labels: &Labels, selectors: &[Vec<PromMatcher>]) -> bool {
    selectors.iter().any(|matchers| {
        matchers.iter().all(|m| {
            let value = labels
                .iter()
                .find(|(name, _)| *name == m.name)
                .map_or("", |(_, value)| value.as_str());
            m.matches(value)
        })
    })
}

/// `EXEMPLAR_READ`: label matchers as `(name, operator, value)`, with Prometheus' operators.
#[derive(Serialize, Deserialize)]
pub(crate) struct ReadRequest {
    scopes: Vec<ScopeId>,
    selectors: Vec<Vec<(String, String, String)>>,
    start: i64,
    end: i64,
    max_bytes: usize,
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct ReadReply {
    series: Vec<SeriesExemplars>,
    truncated: bool,
}

fn compile(selectors: &[Vec<(String, String, String)>]) -> Result<Vec<Vec<PromMatcher>>, String> {
    selectors
        .iter()
        .map(|matchers| {
            matchers
                .iter()
                .map(|(name, op, value)| {
                    let op = match op.as_str() {
                        "=" => MatchOp::Eq,
                        "!=" => MatchOp::Ne,
                        "=~" => MatchOp::Re,
                        "!~" => MatchOp::Nre,
                        _ => return Err(format!("unknown matcher operator {op:?}")),
                    };
                    PromMatcher::new(name.clone(), op, value.clone()).map_err(|e| e.message)
                })
                .collect()
        })
        .collect()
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

struct Job {
    node: u64,
    scope: ScopeId,
    series: Vec<SeriesExemplars>,
    held: Reservation,
    count: usize,
}

struct Sender {
    local: u64,
    queue: mpsc::SyncSender<Job>,
}

/// The node's exemplar buffer and, in a cluster, the thread that hands the exemplars of
/// acknowledged writes to the replicas without delaying the writes.
pub(crate) struct Exemplars {
    pub(crate) store: ExemplarStore,
    sender: Option<Sender>,
    pending: Arc<Pending>,
    stats: Arc<Stats>,
}

impl Exemplars {
    /// Three quarters of `budget` hold exemplars and one quarter those waiting to be sent.
    pub(super) fn new(budget: usize, rpc: Option<PeerRpc>) -> Self {
        let stats = Arc::new(Stats::default());
        let sender = rpc.map(|rpc| {
            let (queue, jobs) = mpsc::sync_channel(QUEUE_JOBS);
            let local = rpc.id;
            let thread_stats = Arc::clone(&stats);
            let spawned = std::thread::Builder::new()
                .name("hw-exemplars".into())
                .spawn(move || send_loop(&rpc, &jobs, &thread_stats));
            if let Err(error) = spawned {
                tracing::warn!(%error, "exemplar sender did not start; exemplars stay local");
            }
            Sender { local, queue }
        });
        Self {
            store: ExemplarStore::new(budget - budget / 4, Arc::clone(&stats)),
            pending: Arc::new(Pending {
                used: AtomicUsize::new(0),
                limit: budget / 4,
            }),
            sender,
            stats,
        }
    }

    pub(super) fn collect(&self) -> Collected {
        Collected::new(Arc::clone(&self.pending))
    }

    pub(super) fn retain_accepted(
        &self,
        collected: &mut Collected,
        accepted: &BTreeSet<(ScopeGroupId, TabletId)>,
    ) {
        let mut rejected = 0;
        collected.routed.retain(|routed| {
            let keep = accepted.contains(&routed.tablet);
            if !keep {
                rejected += routed.series.exemplars.len();
            }
            keep
        });
        Stats::add(&self.stats.rejected_tablet, rejected);
    }

    /// Hands the exemplars of an acknowledged write to the replicas of their series and returns
    /// how many it accepted.
    pub(super) fn submit(&self, scope: ScopeId, collected: Collected) -> usize {
        let Collected {
            routed,
            mut held,
            dropped,
            limited,
            ..
        } = collected;
        if dropped > 0 {
            Stats::add(&self.stats.invalid, dropped);
        }
        if limited > 0 {
            Stats::add(&self.stats.memory_limit, limited);
        }
        if routed.is_empty() {
            return 0;
        }
        let Some(sender) = &self.sender else {
            // One process serves every node: keep one copy.
            let accepted = routed.iter().map(|r| r.series.exemplars.len()).sum();
            Stats::add(&self.stats.accepted, accepted);
            self.store
                .insert(scope, routed.into_iter().map(|r| r.series).collect());
            return accepted;
        };
        let mut by_node: BTreeMap<u64, Vec<SeriesExemplars>> = BTreeMap::new();
        let mut by_pair = BTreeMap::<_, usize>::new();
        for r in routed {
            *by_pair.entry(r.nodes).or_default() += r.series.exemplars.len();
            let [primary, secondary] = r.nodes;
            match (primary, secondary.filter(|s| Some(*s) != primary)) {
                (Some(first), Some(second)) => {
                    by_node.entry(first.0).or_default().push(r.series.clone());
                    by_node.entry(second.0).or_default().push(r.series);
                }
                (Some(only), None) | (None, Some(only)) => {
                    by_node.entry(only.0).or_default().push(r.series)
                }
                (None, None) => {}
            }
        }
        let mut admitted = BTreeSet::new();
        for (node, series) in by_node {
            if node == sender.local {
                self.store.insert(scope, series);
                admitted.insert(node);
                continue;
            }
            let bytes = series
                .iter()
                .map(|item| SERIES_OVERHEAD + item.bytes())
                .sum::<usize>();
            let count = series.iter().map(|s| s.exemplars.len()).sum::<usize>();
            let queued = sender
                .queue
                .try_send(Job {
                    node,
                    scope,
                    series,
                    held: held.transfer(bytes),
                    count,
                })
                .is_ok();
            if queued {
                admitted.insert(node);
            } else {
                Stats::add(&self.stats.queue_full, count);
            }
        }
        // A logical exemplar counts once if at least one replica received it
        // locally or was admitted to the bounded send queue.
        let accepted = by_pair
            .into_iter()
            .filter(|(nodes, _)| {
                nodes
                    .iter()
                    .flatten()
                    .any(|node| admitted.contains(&node.0))
            })
            .map(|(_, count)| count)
            .sum();
        Stats::add(&self.stats.accepted, accepted);
        accepted
    }

    pub(super) fn append_metrics(&self, out: &mut String) {
        self.store.append_metrics(out);
        let pending = self.pending.used.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# TYPE hourwing_exemplars_pending_bytes gauge\nhourwing_exemplars_pending_bytes {pending}"
        );
        let _ = writeln!(
            out,
            "# TYPE hourwing_exemplars_accepted_total counter\nhourwing_exemplars_accepted_total {}",
            self.stats.accepted.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE hourwing_exemplars_dropped_total counter");
        for (reason, counter) in [
            ("invalid", &self.stats.invalid),
            ("memory_limit", &self.stats.memory_limit),
            ("rejected_tablet", &self.stats.rejected_tablet),
            ("out_of_order", &self.stats.out_of_order),
            ("queue_full", &self.stats.queue_full),
            ("send_failed", &self.stats.send_failed),
        ] {
            let _ = writeln!(
                out,
                "hourwing_exemplars_dropped_total{{reason=\"{reason}\"}} {}",
                counter.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "# TYPE hourwing_exemplars_evicted_total counter\nhourwing_exemplars_evicted_total {}",
            self.stats.evicted.load(Ordering::Relaxed)
        );
    }
}

/// Sends waiting batches to their nodes, one request per node at a time, so that a slow node
/// delays only its own exemplars by at most the send timeout per round.
fn send_loop(rpc: &PeerRpc, jobs: &mpsc::Receiver<Job>, stats: &Stats) {
    while let Ok(first) = jobs.recv() {
        let mut round: BTreeMap<u64, Vec<Job>> = BTreeMap::new();
        round.entry(first.node).or_default().push(first);
        while let Ok(job) = jobs.try_recv() {
            round.entry(job.node).or_default().push(job);
            if round.values().map(Vec::len).sum::<usize>() >= QUEUE_JOBS {
                break;
            }
        }
        std::thread::scope(|scope| {
            for (node, list) in round {
                scope.spawn(move || {
                    let mut body: Vec<(ScopeId, &[SeriesExemplars])> = Vec::new();
                    let (mut count, mut body_bytes) = (0, 0);
                    let flush = |body: &mut Vec<_>, count: &mut usize| {
                        if body.is_empty() {
                            return;
                        }
                        let sent = rpc.call_with_timeout::<_, ()>(
                            node,
                            EXEMPLAR_WRITE,
                            &*body,
                            SEND_TIMEOUT,
                        );
                        if sent.is_err() {
                            Stats::add(&stats.send_failed, *count);
                        }
                        body.clear();
                        *count = 0;
                    };
                    for job in &list {
                        if body_bytes + job.held.bytes > MAX_SEND_BODY {
                            flush(&mut body, &mut count);
                            body_bytes = 0;
                        }
                        body_bytes += job.held.bytes;
                        count += job.count;
                        body.push((job.scope, &job.series));
                    }
                    flush(&mut body, &mut count);
                });
            }
        });
    }
}

impl ClusterRuntime {
    /// `EXEMPLAR_WRITE` from an ingress.
    pub(super) fn receive_exemplars(
        &self,
        batches: Vec<(ScopeId, Vec<SeriesExemplars>)>,
    ) -> Result<(), String> {
        for (scope, series) in batches {
            self.exemplars.store.insert(scope, series);
        }
        Ok(())
    }

    /// `EXEMPLAR_READ` from a coordinator. The reply holds query memory until it is sent.
    pub(super) fn reply_exemplars(&self, request: ReadRequest) -> Result<bytes::Bytes, String> {
        let selectors = compile(&request.selectors)?;
        let reply = self.exemplars.store.select(
            &request.scopes,
            &selectors,
            (request.start, request.end),
            request.max_bytes.min(MAX_NODE_REPLY),
        );
        let held = self.query_memory.reservation();
        let raw = peer_rpc::reply(Ok(&reply)).map_err(|e| e.to_string())?;
        held.bind(raw).map_err(|_| QUERY_BUSY.to_owned())
    }

    /// `GET|POST /api/v1/query_exemplars`, as in Prometheus. Storage nodes that do not answer
    /// and replies cut at their size limit are reported as warnings.
    pub(crate) fn query_exemplars_response(
        &self,
        raw_uri: &str,
        headers: &[(&[u8], &[u8])],
        params: &[(String, String)],
    ) -> Result<QueryOutput, ClusterHttpError> {
        let (auth, _snapshot) = self.authorize_read_request(raw_uri, headers)?;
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
        let held = self.query_memory.reservation();
        if selectors.is_empty() {
            let body = br#"{"status":"success","data":null}"#.to_vec();
            return Ok(QueryOutput::new(body, held)?);
        }
        let request = Arc::new(ReadRequest {
            scopes: auth.authorized_scopes.clone(),
            selectors,
            start,
            end,
            max_bytes: MAX_NODE_REPLY,
        });
        let mut warnings = Vec::new();
        let mut replies = Vec::new();
        let local = || {
            compile(&request.selectors).map(|selectors| {
                self.exemplars.store.select(
                    &request.scopes,
                    &selectors,
                    (start, end),
                    MAX_NODE_REPLY,
                )
            })
        };
        match &self.product {
            None => replies.push(local().map_err(ClusterHttpError::bad_data)?),
            Some(product) => {
                let local_id = product.rpc.id;
                let mut tasks = Vec::new();
                for node in product
                    .rpc
                    .addresses()
                    .into_keys()
                    .filter(|n| *n != local_id)
                {
                    let (rpc, request) = (product.rpc.clone(), Arc::clone(&request));
                    let memory = Arc::clone(&self.query_memory);
                    tasks.push(move || {
                        let reply = rpc
                            .call_query(node, EXEMPLAR_READ, &*request, &memory)
                            .and_then(|bytes| peer_rpc::decode_reply::<ReadReply>(&bytes));
                        (node, reply)
                    });
                }
                let is_storage = product.rpc.addresses().contains_key(&local_id);
                let (inline, remote) = product
                    .fanout
                    .execute(|| is_storage.then(local), tasks)
                    .map_err(|_| ClusterHttpError::internal("exemplar read worker panicked"))?;
                if let Some(reply) = inline {
                    replies.push(reply.map_err(ClusterHttpError::bad_data)?);
                }
                for (node, reply) in remote {
                    match reply {
                        Ok(reply) => replies.push(reply),
                        Err(error) => warnings.push(format!(
                            "exemplars of storage node {node} are missing: {error}"
                        )),
                    }
                }
            }
        }
        // The decoded replies hold query memory until the response is written.
        let mut merging = self.query_memory.reservation();
        let mut merged_bytes = 0;
        let mut merged: BTreeMap<Labels, Vec<Exemplar>> = BTreeMap::new();
        for reply in replies {
            let bytes: usize = reply.series.iter().map(SeriesExemplars::bytes).sum();
            merged_bytes += bytes;
            if merged_bytes > MAX_MERGED_BYTES {
                return Err(ClusterHttpError::cost_limit(format!(
                    "exemplars exceed {} MiB before merging replicas; narrow the selectors or the time range",
                    MAX_MERGED_BYTES >> 20
                )));
            }
            merging.add(bytes)?;
            if reply.truncated {
                warnings.push(format!(
                    "a storage node returned only part of its exemplars: its reply is limited to {} MiB",
                    MAX_NODE_REPLY >> 20
                ));
            }
            for series in reply.series {
                merged
                    .entry(series.labels)
                    .or_default()
                    .extend(series.exemplars);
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
        exemplars.sort_by(Exemplar::order);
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

    fn select_all(store: &ExemplarStore, scope: ScopeId) -> Vec<SeriesExemplars> {
        let all = compile(&[vec![("job".into(), "=".into(), "api".into())]]).unwrap();
        let mut series = store
            .select(&[scope], &all, (i64::MIN, i64::MAX), usize::MAX)
            .series;
        series.sort_by(|a, b| a.labels.cmp(&b.labels));
        series
    }

    #[test]
    fn expanded_rw2_symbols_share_a_budget_across_decoders_and_queued_replicas() {
        let scope = ScopeId::DEFAULT;
        let snapshot = write_test_snapshot();
        let mut receiver = Exemplars::new(1 << 20, None);
        let (queue, jobs) = mpsc::sync_channel(2);
        receiver.sender = Some(Sender { local: 9, queue });
        let mut raw = b"\x22\x00\x22\x08__name__\x22\x01m\x22\x03job\x22\x80\x08".to_vec();
        raw.extend([b'z'; 1024]);
        for _ in 0..512 {
            // Each record references the same 1 KiB symbol and has one float and one exemplar.
            raw.extend([
                0x2a, 14, 0x0a, 4, 1, 2, 3, 4, 0x12, 2, 0x10, 7, 0x22, 2, 0x18, 7,
            ]);
        }
        let decode = |data: &[u8]| {
            decode_and_route_write(
                WriteProtocol::V2,
                data,
                data,
                scope,
                false,
                &snapshot,
                Some(WriteExtras {
                    metadata: &mut |_| {},
                    exemplars: &receiver,
                }),
            )
        };
        let plan = decode(&raw).unwrap();
        assert_eq!(plan.floats, 512);
        let accepted = plan.exemplars.routed.len();
        assert!(accepted > 0 && accepted < 512);
        assert_eq!(plan.exemplars.limited, 512 - accepted);
        let pending = || receiver.pending.used.load(Ordering::Relaxed);
        let reserved = pending();
        assert!(reserved <= receiver.pending.limit);
        let other = decode(&raw).unwrap();
        assert_eq!((other.floats, other.exemplars.limited), (512, 512));
        assert_eq!(pending(), reserved);
        assert_eq!(receiver.submit(scope, plan.exemplars), accepted);
        assert_eq!(pending(), reserved);
        assert_eq!(
            receiver.stats.memory_limit.load(Ordering::Relaxed),
            (512 - accepted) as u64
        );
        drop(jobs.try_recv().unwrap());
        assert_eq!(pending(), reserved / 2);
        drop(jobs);
        assert_eq!(pending(), 0);
        let retry = decode(&raw).unwrap();
        assert_eq!(retry.exemplars.routed.len(), accepted);
        assert_eq!(receiver.submit(scope, retry.exemplars), 0);
        assert_eq!(pending(), 0);
        raw.push(0);
        assert!(decode(&raw).is_err());
        assert_eq!(pending(), 0);
    }

    #[test]
    fn one_admission_per_exemplar_even_when_replica_queues_disagree() {
        let scope = ScopeId(7);
        let routed = |tablet, primary, secondary| RoutedExemplars {
            tablet: (ScopeGroupId(1), TabletId(tablet)),
            nodes: [Some(NodeId(primary)), Some(NodeId(secondary))],
            series: series("a", vec![exemplar("1", 1.0, 10)]),
        };
        for (local, slots, expected) in [(9, 0, 0), (9, 1, 1), (9, 2, 1), (1, 0, 1)] {
            let mut receiver = Exemplars::new(1 << 20, None);
            let (queue, jobs) = mpsc::sync_channel(slots);
            receiver.sender = Some(Sender { local, queue });
            let mut collected = Collected {
                routed: vec![routed(1, 1, 2), routed(2, 1, 2)],
                ..receiver.collect()
            };
            let bytes = collected
                .routed
                .iter()
                .map(|item| 2 * (SERIES_OVERHEAD + item.series.bytes()))
                .sum();
            assert!(collected.held.reserve(bytes));
            receiver.retain_accepted(
                &mut collected,
                &BTreeSet::from([(ScopeGroupId(1), TabletId(1))]),
            );
            assert_eq!(receiver.stats.rejected_tablet.load(Ordering::Relaxed), 1);
            assert_eq!(receiver.submit(scope, collected), expected);
            assert_eq!(
                receiver.stats.accepted.load(Ordering::Relaxed),
                expected as u64
            );
            assert_eq!(jobs.try_iter().count(), slots);
            assert_eq!(receiver.pending.used.load(Ordering::Relaxed), 0);
            assert_eq!(
                select_all(&receiver.store, scope).len(),
                usize::from(local == 1)
            );
        }
    }

    #[test]
    fn duplicates_and_older_exemplars_are_refused_as_in_prometheus() {
        let store = ExemplarStore::new(1 << 20, Arc::default());
        let scope = ScopeId(7);
        store.insert(
            scope,
            vec![series(
                "a",
                vec![
                    exemplar("1", 1.0, 10),
                    exemplar("1", 1.0, 10),
                    exemplar("2", 0.5, 10),
                    exemplar("3", 2.0, 10),
                    exemplar("4", 9.0, 5),
                    exemplar("5", f64::NAN, 11),
                ],
            )],
        );
        let stored = select_all(&store, scope);
        let kept: Vec<_> = stored[0]
            .exemplars
            .iter()
            .map(|e| e.labels[0].1.as_str())
            .collect();
        assert_eq!(kept, ["1", "3", "5"]);
        assert_eq!(store.stats.out_of_order.load(Ordering::Relaxed), 2);
        assert!(select_all(&store, ScopeId(8)).is_empty());
    }

    #[test]
    fn eviction_is_oldest_first_and_removes_empty_series_and_tenants() {
        let one = exemplar("x", 1.0, 1).bytes();
        let series_cost = SERIES_OVERHEAD + labels_bytes(&series("a", vec![]).labels);
        // Room for two series of one exemplar each in one tenant.
        let store = ExemplarStore::new(SCOPE_OVERHEAD + 2 * (series_cost + one), Arc::default());
        let tenant = ScopeId(1);
        store.insert(tenant, vec![series("a", vec![exemplar("x", 1.0, 1)])]);
        store.insert(tenant, vec![series("b", vec![exemplar("x", 1.0, 2)])]);
        store.insert(tenant, vec![series("c", vec![exemplar("x", 1.0, 3)])]);
        let names: Vec<_> = select_all(&store, tenant)
            .iter()
            .map(|s| s.labels[0].1.clone())
            .collect();
        assert_eq!(names, ["b", "c"]);
        assert_eq!(store.stats.evicted.load(Ordering::Relaxed), 1);

        // A second tenant pushes the first one out entirely; nothing of it remains.
        let other = ScopeId(2);
        store.insert(other, vec![series("d", vec![exemplar("x", 1.0, 4)])]);
        store.insert(other, vec![series("e", vec![exemplar("x", 1.0, 5)])]);
        let buffer = store.buffer.read();
        assert!(!buffer.scopes.contains_key(&tenant));
        assert_eq!(buffer.order.len(), 2);
        assert_eq!(buffer.bytes, SCOPE_OVERHEAD + 2 * (series_cost + one));
    }

    #[test]
    fn the_count_limit_follows_the_byte_limit() {
        let store = ExemplarStore::new(10 * BYTES_PER_EXEMPLAR, Arc::default());
        assert_eq!(store.limit_count, 10);
        let many = (0..20).map(|i| exemplar("t", 1.0, i)).collect();
        store.insert(ScopeId(1), vec![series("a", many)]);
        let buffer = store.buffer.read();
        assert!(buffer.order.len() <= 10);
        assert!(buffer.bytes <= store.limit_bytes);
    }

    #[test]
    fn selection_honours_matchers_time_and_the_reply_limit() {
        let store = ExemplarStore::new(1 << 20, Arc::default());
        let scope = ScopeId(3);
        store.insert(
            scope,
            vec![
                series("a", vec![exemplar("1", 1.0, 10), exemplar("2", 1.0, 20)]),
                series("b", vec![exemplar("3", 1.0, 30)]),
            ],
        );
        let only_a = compile(&[vec![("__name__".into(), "=~".into(), "a|z".into())]]).unwrap();
        let reply = store.select(&[scope], &only_a, (15, 40), usize::MAX);
        assert_eq!(reply.series.len(), 1);
        assert_eq!(reply.series[0].exemplars, [exemplar("2", 1.0, 20)]);
        let missing = compile(&[vec![("env".into(), "=".into(), "".into())]]).unwrap();
        assert_eq!(
            store
                .select(&[scope], &missing, (0, 99), usize::MAX)
                .series
                .len(),
            2
        );
        let tiny = store.select(&[scope], &missing, (0, 99), 10);
        assert!(tiny.truncated && tiny.series.is_empty());
        assert!(compile(&[vec![("a".into(), "~".into(), "b".into())]]).is_err());
    }

    #[test]
    fn wire_exemplars_follow_prometheus_label_rules() {
        let label = |name: &'static str, value: &'static str| hourwing_remote::Label {
            name: name.as_bytes(),
            value: value.as_bytes(),
        };
        let e = from_wire(&[label("z", "1"), label("a", ""), label("b", "2")], 1.5, 9).unwrap();
        assert_eq!(e.labels, labels(&[("b", "2"), ("z", "1")]));
        assert!(from_wire(&[label("", "x")], 1.0, 1).is_none());
        assert!(from_wire(&[label("a", "1"), label("a", "2")], 1.0, 1).is_none());
        let long = "v".repeat(MAX_LABEL_RUNES);
        let at_limit = hourwing_remote::Label {
            name: b"",
            value: long.as_bytes(),
        };
        assert!(from_wire(
            &[hourwing_remote::Label {
                name: b"k",
                ..at_limit
            }],
            1.0,
            1
        )
        .is_none());
        assert!(from_wire(
            &[hourwing_remote::Label {
                name: b"k",
                value: &long.as_bytes()[1..]
            }],
            1.0,
            1
        )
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
