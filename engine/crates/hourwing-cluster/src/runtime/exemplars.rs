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

/// The decoder owns this guard only while its scratch vectors are live. Do
/// not clone the shared counter for writes with no exemplars. Route preflight
/// has no receiver and validates the wire without retaining any exemplars.
pub(super) fn scratch_budget(receiver: Option<&Exemplars>) -> impl FnMut(usize) -> bool + '_ {
    let mut held = None;
    move |bytes| {
        let Some(receiver) = receiver else {
            return false;
        };
        held.get_or_insert_with(|| Reservation {
            pending: Arc::clone(&receiver.pending),
            bytes: 0,
        })
        .reserve(bytes)
    }
}

/// Collects the valid exemplars of a write request while it is decoded.
pub(super) struct Collected {
    routed: Vec<RoutedExemplars>,
    dropped: usize,
    pub(super) limited: usize,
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
    store_busy: AtomicU64,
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

    /// Whether this copy reached the buffer. Never wait for a query or another
    /// writer on the sample acknowledgement path.
    pub(crate) fn insert(&self, scope: ScopeId, series: Vec<SeriesExemplars>) -> bool {
        let Some(mut guard) = self.buffer.try_write() else {
            let count = series.iter().map(|s| s.exemplars.len()).sum();
            Stats::add(&self.stats.store_busy, count);
            return false;
        };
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
        true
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
                    if !map.is_empty() && map.capacity() > map.len().saturating_mul(4).max(7) {
                        map.shrink_to(map.len().saturating_mul(2));
                    }
                } else if list.capacity() > list.len().saturating_mul(4).max(4) {
                    // A single fresh exemplar can keep an old burst's entire
                    // allocation alive in each series. Keep room for refills.
                    list.shrink_to(list.len().saturating_mul(2));
                }
            }
            if map.is_empty() {
                buffer.scopes.remove(&scope);
                buffer.bytes -= SCOPE_OVERHEAD;
            }
        }
        if evicted > 0 && buffer.order.capacity() > buffer.order.len().saturating_mul(4).max(4) {
            buffer.order.shrink_to(buffer.order.len().saturating_mul(2));
        }
        if evicted > 0 && buffer.scopes.capacity() > buffer.scopes.len().saturating_mul(4).max(7) {
            buffer
                .scopes
                .shrink_to(buffer.scopes.len().saturating_mul(2));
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
        mut held: QueryReservation,
    ) -> Result<RetainedReply, QueryBusy> {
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
                // Insertion keeps timestamps ordered. Size the matching slice by
                // reference, including when a single series exceeds the reply cap.
                let first = list.partition_point(|e| e.timestamp < start);
                let past = list.partition_point(|e| e.timestamp <= end);
                if first >= past {
                    continue;
                }
                let matches = list.range(first..past);
                let cost =
                    labels_bytes(labels) + matches.clone().map(Exemplar::bytes).sum::<usize>();
                bytes += cost;
                if bytes > max_bytes {
                    reply.truncated = true;
                    return Ok(RetainedReply { reply, held });
                }
                reserve_one(&mut reply.series, &mut held)?;
                held.add(cost)?;
                reply.series.push(SeriesExemplars {
                    labels: Labels::clone(labels),
                    exemplars: matches.cloned().collect(),
                });
            }
        }
        Ok(RetainedReply { reply, held })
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
    use serde::de::{Deserializer, SeqAccess, Visitor};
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

// A peer's Err envelope is still a missing-node warning, even when that
// node ran out of memory. An admission failure here belongs to this query.
#[derive(Debug)]
enum PeerReadError {
    Missing(io::Error),
    Busy(QueryBusy),
}

impl PeerReadError {
    fn transport(error: io::Error) -> Self {
        if error.to_string() == QUERY_BUSY {
            Self::Busy(QueryBusy)
        } else {
            Self::Missing(error)
        }
    }
}

impl RetainedReply {
    fn decode(raw: &[u8], mut held: QueryReservation) -> Result<Self, PeerReadError> {
        let mut scratch = held.temporary();
        scratch
            .add(reply_size::scratch_bytes(raw))
            .map_err(PeerReadError::Busy)?;
        let size =
            peer_rpc::decode_reply::<reply_size::Reply>(raw).map_err(PeerReadError::Missing)?;
        held.add(size.series).map_err(PeerReadError::Busy)?;
        let reply = peer_rpc::decode_reply::<ReadReply>(raw).map_err(PeerReadError::Missing)?;
        // Reconcile actual capacities even if a future decoder grows Vec differently.
        held.resize(reply_size::retained(&reply))
            .map_err(PeerReadError::Busy)?;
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

    /// Count only after the coordinator's last lease check.
    pub(super) fn note_accepted(&self, count: usize) {
        if count != 0 {
            Stats::add(&self.stats.accepted, count);
        }
    }

    /// Hand off exemplars of a verified write without waiting for a buffer or queue.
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
            let series = routed.into_iter().map(|r| r.series).collect();
            return if self.store.insert(scope, series) {
                accepted
            } else {
                0
            };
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
                if self.store.insert(scope, series) {
                    admitted.insert(node);
                }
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
        by_pair
            .into_iter()
            .filter(|(nodes, _)| {
                nodes
                    .iter()
                    .flatten()
                    .any(|node| admitted.contains(&node.0))
            })
            .map(|(_, count)| count)
            .sum()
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
            ("store_busy", &self.stats.store_busy),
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
            self.query_memory.reservation(),
        )?;
        reply.encode()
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
        let mut replies = Vec::new();
        let mut warnings = Vec::new();
        let local = || {
            let selectors = compile(&request.selectors).map_err(ClusterHttpError::bad_data)?;
            self.exemplars
                .store
                .select(
                    &request.scopes,
                    &selectors,
                    (start, end),
                    MAX_NODE_REPLY,
                    self.query_memory.reservation(),
                )
                .map_err(ClusterHttpError::from)
        };
        match &self.product {
            None => replies.push(local()?),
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
                            .map_err(PeerReadError::transport)
                            .and_then(|bytes| RetainedReply::decode(&bytes, memory.reservation()));
                        (node, reply)
                    });
                }
                let is_storage = product.rpc.addresses().contains_key(&local_id);
                let (inline, remote) = product
                    .fanout
                    .execute(|| is_storage.then(local), tasks)
                    .map_err(|_| ClusterHttpError::internal("exemplar read worker panicked"))?;
                if let Some(reply) = inline {
                    replies.push(reply?);
                }
                for (node, reply) in remote {
                    match reply {
                        Ok(reply) => replies.push(reply),
                        Err(PeerReadError::Busy(error)) => return Err(error.into()),
                        Err(PeerReadError::Missing(error)) => warnings.push(format!(
                            "exemplars of storage node {node} are missing: {error}"
                        )),
                    }
                }
            }
        }
        merge_replies(replies, warnings, held)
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
                "exemplars exceed {} MiB before merging replicas; narrow the selectors or the time range",
                MAX_MERGED_BYTES >> 20
            )));
        }
        if reply.truncated {
            warnings.push(format!(
                "a storage node returned only part of its exemplars: its reply is limited to {} MiB",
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

    fn select_all(store: &ExemplarStore, scope: ScopeId) -> Vec<SeriesExemplars> {
        let all = compile(&[vec![("job".into(), "=".into(), "api".into())]]).unwrap();
        let mut series = store
            .select(
                &[scope],
                &all,
                (i64::MIN, i64::MAX),
                usize::MAX,
                QueryMemory::new(1 << 20).reservation(),
            )
            .unwrap()
            .reply
            .series;
        series.sort_by(|a, b| a.labels.cmp(&b.labels));
        series
    }

    #[test]
    fn scratch_capacity_is_charged_before_visiting_and_shared_across_decoders() {
        use std::mem::size_of;
        let slot = size_of::<hourwing_remote::Exemplar>() + size_of::<hourwing_remote::Label<'_>>();
        for protocol in [WriteProtocol::V1, WriteProtocol::V2] {
            let raw = three_exemplars(protocol);
            let (counts, limited) = visit_write_series(protocol, &raw, None, None, |s| {
                assert_eq!(s.exemplars.capacity(), 0);
                assert_eq!(s.exemplar_labels.capacity(), 0);
            })
            .unwrap();
            assert_eq!((counts.floats, limited), (1, 3));
            for (limit, kept) in [(2 * slot, 2), (2 * slot - 1, 1)] {
                let receiver = Exemplars::new(4 * limit, None);
                let pending = || receiver.pending.used.load(Ordering::Relaxed);
                let (counts, limited) =
                    visit_write_series(protocol, &raw, None, Some(&receiver), |s| {
                        assert_eq!((s.exemplars.len(), s.exemplar_labels.len()), (kept, kept));
                        assert_eq!(s.labels_of(&s.exemplars[0])[0].value, b"v");
                        let charged = s.exemplars.capacity()
                            * size_of::<hourwing_remote::Exemplar>()
                            + s.exemplar_labels.capacity()
                                * size_of::<hourwing_remote::Label<'_>>();
                        assert_eq!(pending(), charged);
                        assert!(charged <= limit);
                        // Keep the first visitor live while a second decode competes.
                        std::thread::scope(|scope| {
                            scope.spawn(|| {
                                let plan = decode_exemplars(protocol, &raw, &receiver).unwrap();
                                assert_eq!((plan.floats, plan.exemplars.limited), (1, 3));
                                assert_eq!(receiver.submit(ScopeId::DEFAULT, plan.exemplars), 0);
                            });
                        });
                        assert_eq!(pending(), charged);
                    })
                    .unwrap();
                assert_eq!((counts.floats, limited), (1, 3 - kept));
                assert_eq!(receiver.stats.memory_limit.load(Ordering::Relaxed), 3);
                assert_eq!(pending(), 0);
            }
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

    fn decode_exemplars(
        protocol: WriteProtocol,
        raw: &[u8],
        receiver: &Exemplars,
    ) -> Result<DecodedWritePlan, ClusterHttpError> {
        decode_and_route_write(
            protocol,
            raw,
            raw,
            ScopeId::DEFAULT,
            false,
            &write_test_snapshot(),
            Some(WriteExtras {
                metadata: &mut |_| {},
                exemplars: receiver,
            }),
        )
    }

    #[test]
    fn malformed_tail_releases_scratch_and_owned_copies_before_retry() {
        let receiver = Exemplars::new(1 << 20, None);
        for protocol in [WriteProtocol::V1, WriteProtocol::V2] {
            let raw = three_exemplars(protocol);
            let mut bad = raw.clone();
            // Invalid nested key in a second series, after RW2 symbol validation.
            bad.extend(match protocol {
                WriteProtocol::V1 => [0x0a, 3, 0x1a, 1, 0],
                WriteProtocol::V2 => [0x2a, 3, 0x22, 1, 0],
            });
            assert!(validate_write_payload_before_route_alloc(protocol, &bad).is_err());
            let full = Exemplars::new(0, None);
            assert!(decode_exemplars(protocol, &bad, &full).is_err());
            assert_eq!(full.stats.memory_limit.load(Ordering::Relaxed), 0);
            assert!(decode_exemplars(protocol, &bad, &receiver).is_err());
            assert_eq!(receiver.pending.used.load(Ordering::Relaxed), 0);
            let plan = decode_exemplars(protocol, &raw, &receiver).unwrap();
            assert_eq!(
                receiver.pending.used.load(Ordering::Relaxed),
                plan.exemplars.held.bytes
            );
            assert_eq!(receiver.submit(ScopeId::DEFAULT, plan.exemplars), 3);
            assert_eq!(receiver.pending.used.load(Ordering::Relaxed), 0);
        }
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
            let admitted = receiver.submit(scope, collected);
            assert_eq!(admitted, expected);
            receiver.note_accepted(admitted);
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
    fn busy_local_buffer_drops_only_its_copy_without_waiting_for_a_reader() {
        let raw = three_exemplars(WriteProtocol::V2);
        for (remote_slots, expected) in [(None, 0), (Some(0), 0), (Some(1), 3)] {
            let mut receiver = Exemplars::new(1 << 20, None);
            let jobs = remote_slots.map(|slots| {
                let (queue, jobs) = mpsc::sync_channel(slots);
                receiver.sender = Some(Sender { local: 1, queue });
                jobs
            });
            let plan = decode_exemplars(WriteProtocol::V2, &raw, &receiver).unwrap();
            let (done, answer) = mpsc::channel();
            std::thread::scope(|threads| {
                let reader = receiver.store.buffer.read();
                threads.spawn(|| {
                    done.send(receiver.submit(ScopeId::DEFAULT, plan.exemplars))
                        .unwrap();
                });
                let result = answer.recv_timeout(Duration::from_secs(2));
                drop(reader);
                assert_eq!(result.unwrap(), expected);
            });
            assert_eq!(receiver.stats.store_busy.load(Ordering::Relaxed), 3);
            assert_eq!(
                receiver.stats.queue_full.load(Ordering::Relaxed),
                if remote_slots == Some(0) { 3 } else { 0 }
            );
            assert!(receiver.store.buffer.read().order.is_empty());
            drop(jobs);
            assert_eq!(receiver.pending.used.load(Ordering::Relaxed), 0);
            let mut metrics = String::new();
            receiver.append_metrics(&mut metrics);
            let metric = "hourwing_exemplars_dropped_total{reason=\"store_busy\"} 3\n";
            assert!(metrics.contains(metric));
        }
    }

    #[test]
    fn local_write_rechecks_the_original_lease_after_exemplar_admission() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = ClusterRuntimeConfig::new(dir.path());
        config.node_count = 2;
        config.tablet_count = 1;
        let runtime = ClusterRuntime::open(config).unwrap();
        let raw = three_exemplars(WriteProtocol::V2);
        let plan = decode_exemplars(WriteProtocol::V2, &raw, &runtime.exemplars).unwrap();
        let (durable, tickets) = runtime
            .execute_local_write(BTreeMap::from([(NodeId(1), plan.tablet_batches)]))
            .unwrap();
        let counts = WriteCounts {
            floats: plan.floats,
            histograms: plan.histograms,
        };
        let checks = std::cell::Cell::new(0);
        let result = runtime.confirm_write(ScopeId::DEFAULT, counts, plan.exemplars, None, || {
            checks.set(checks.get() + 1);
            if checks.get() == 2 {
                assert!(!runtime.exemplars.store.buffer.read().order.is_empty());
                let deadline = tickets.values().next().unwrap().deadline;
                runtime
                    .clock
                    .floor_ns
                    .fetch_max(deadline.0, Ordering::SeqCst);
            }
            runtime.verify_local_write_completion(&durable, &tickets)
        });
        assert_eq!(checks.get(), 2);
        let error = result.unwrap_err();
        assert_eq!(error.status_code, 503);
        assert_eq!(error.written, WriteSummary::default());
        assert_eq!(runtime.metrics_snapshot().samples_ingested, 0);
        assert_eq!(runtime.exemplars.stats.accepted.load(Ordering::Relaxed), 0);
        assert_eq!(runtime.exemplars.pending.used.load(Ordering::Relaxed), 0);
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
    fn rotating_exemplar_bursts_release_peak_storage_for_every_series_and_scope() {
        let store = ExemplarStore::new(256 * BYTES_PER_EXEMPLAR, Arc::default());
        let scope = ScopeId(1);
        for round in 1..=24 {
            let burst = (0..256)
                .map(|index| exemplar("x", 1.0, round * 1000 + index))
                .collect();
            let mut entries = vec![series(&format!("metric_{round}"), burst)];
            for previous in 1..round {
                entries.push(series(
                    &format!("metric_{previous}"),
                    vec![exemplar("x", 1.0, round * 1000)],
                ));
            }
            store.insert(scope, entries);
        }
        {
            let buffer = store.buffer.read();
            let series = &buffer.scopes[&scope];
            assert_eq!(series.len(), 24);
            assert_eq!(
                series.values().filter(|values| values.len() == 1).count(),
                23
            );
            assert_eq!(
                series.values().map(VecDeque::len).sum::<usize>(),
                buffer.order.len()
            );
            assert!(
                series.values().map(VecDeque::capacity).sum::<usize>() <= 4 * buffer.order.len()
            );
            assert!(buffer.bytes <= store.limit_bytes);
        }
        let selected = select_all(&store, scope);
        assert_eq!(selected.len(), 24);
        for entry in selected {
            let latest = entry.exemplars.last().unwrap();
            let expected = if entry.labels[0].1 == "metric_24" {
                24_255
            } else {
                24_000
            };
            assert_eq!(latest.timestamp, expected);
        }

        // Scopes can have the same pattern one level higher. Preserve one
        // recent metric in each while evicting all earlier labels.
        for active in 2..=20 {
            store.insert(
                ScopeId(active),
                (0..96)
                    .map(|i| series(&format!("old_{i}"), vec![exemplar("y", 2.0, 0)]))
                    .collect(),
            );
            for id in 2..=active {
                store.insert(
                    ScopeId(id),
                    vec![series("alive", vec![exemplar("z", 3.0, i64::from(active))])],
                );
            }
        }
        let buffer = store.buffer.read();
        assert_eq!(buffer.scopes.len(), 19);
        assert!(buffer.bytes <= store.limit_bytes);
        for id in 2..20 {
            let metrics = &buffer.scopes[&ScopeId(id)];
            assert_eq!(metrics.len(), 1);
            assert!(metrics.capacity() <= 8);
            assert_eq!(
                metrics.values().next().unwrap().back().unwrap().timestamp,
                20
            );
        }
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
        let pool = QueryMemory::new(1 << 20);
        let reply = store
            .select(&[scope], &only_a, (15, 40), usize::MAX, pool.reservation())
            .unwrap()
            .reply;
        assert_eq!(reply.series.len(), 1);
        assert_eq!(reply.series[0].exemplars, [exemplar("2", 1.0, 20)]);
        let missing = compile(&[vec![("env".into(), "=".into(), "".into())]]).unwrap();
        assert_eq!(
            store
                .select(&[scope], &missing, (0, 99), usize::MAX, pool.reservation())
                .unwrap()
                .reply
                .series
                .len(),
            2
        );
        let tiny = store
            .select(&[scope], &missing, (0, 99), 10, pool.reservation())
            .unwrap()
            .reply;
        assert!(tiny.truncated && tiny.series.is_empty());
        assert!(compile(&[vec![("a".into(), "~".into(), "b".into())]]).is_err());
    }

    #[test]
    fn local_selection_charges_only_matching_series_before_copying() {
        let store = ExemplarStore::new(1 << 20, Arc::default());
        let scope = ScopeId(5);
        let first = series("a", vec![exemplar("1", 1.0, 10)]);
        let cost = std::mem::size_of::<SeriesExemplars>() + first.bytes();
        store.insert(
            scope,
            vec![first, series("b", vec![exemplar("2", 1.0, 20)])],
        );
        let pool = QueryMemory::new(cost);
        let select =
            |times, limit| store.select(&[scope], &[vec![]], times, limit, pool.reservation());
        let one = select((10, 10), MAX_NODE_REPLY).unwrap();
        assert_eq!(pool.used(), cost);
        assert!(select((11, 19), MAX_NODE_REPLY)
            .unwrap()
            .reply
            .series
            .is_empty());
        assert!(select((10, 20), 1).unwrap().reply.truncated);
        assert!(matches!(select((20, 20), MAX_NODE_REPLY), Err(QueryBusy)));
        assert_eq!(pool.used(), cost);
        drop(one);
        // Failure while adding the second series also unwinds the first.
        assert!(matches!(select((10, 20), MAX_NODE_REPLY), Err(QueryBusy)));
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn peer_output_keeps_only_encoded_bytes_until_the_last_slice() {
        let store = ExemplarStore::new(1 << 20, Arc::default());
        store.insert(ScopeId(5), vec![series("a", vec![exemplar("1", 1.0, 10)])]);
        let pool = QueryMemory::new(4096);
        let selected = store
            .select(
                &[ScopeId(5)],
                &[vec![]],
                (0, 10),
                MAX_NODE_REPLY,
                pool.reservation(),
            )
            .unwrap();
        let decoded = pool.used();
        let mut other = pool.reservation();
        other.add(4096 - decoded).unwrap();
        assert_eq!(selected.encode().unwrap_err(), QUERY_BUSY);
        drop(other);
        assert_eq!(pool.used(), decoded);
        let body = selected.encode().unwrap();
        assert_eq!(
            body.as_ref(),
            peer_rpc::reply(Ok(&selected.reply)).unwrap().as_slice()
        );
        let encoded = pool.used() - decoded;
        assert!(encoded >= body.len());
        let last = body.slice(1..);
        drop(selected);
        drop(body);
        assert_eq!(pool.used(), encoded);
        drop(last);
        assert_eq!(pool.used(), 0);
    }

    fn reply_wire(count: usize) -> Vec<u8> {
        peer_rpc::reply(Ok(ReadReply {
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
        assert!(matches!(
            RetainedReply::decode(&raw, tight.reservation()),
            Err(PeerReadError::Busy(_))
        ));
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
        // The mux has already reserved the second frame. It must coexist
        // with the first result and any decoded copy of the second.
        let wire = pool.reservation().bind(raw.clone()).unwrap();
        assert!(matches!(
            RetainedReply::decode(&wire, pool.reservation()),
            Err(PeerReadError::Busy(QueryBusy))
        ));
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
    fn remote_errors_are_warnings_but_local_mux_rejections_are_busy() {
        let pool = QueryMemory::new(128);
        for message in ["peer unavailable", QUERY_BUSY] {
            let raw = peer_rpc::reply::<ReadReply>(Err(message.to_owned())).unwrap();
            assert!(matches!(
                RetainedReply::decode(&raw, pool.reservation()),
                Err(PeerReadError::Missing(error)) if error.to_string() == message
            ));
        }
        assert!(matches!(
            PeerReadError::transport(QueryBusy.into()),
            PeerReadError::Busy(_)
        ));
        assert!(matches!(
            PeerReadError::transport(io::Error::other("timeout")),
            PeerReadError::Missing(_)
        ));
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
        let output = merge_replies(replies, vec!["missing".into()], pool.reservation()).unwrap();
        let body: serde_json::Value = serde_json::from_slice(&output.bytes).unwrap();
        assert_eq!(body["data"][0]["exemplars"].as_array().unwrap().len(), 1);
        assert_eq!(body["warnings"].as_array().unwrap().len(), 2);
        assert_eq!(body["warnings"][0], "missing");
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
