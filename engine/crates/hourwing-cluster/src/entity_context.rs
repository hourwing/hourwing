// SPDX-License-Identifier: Apache-2.0
//! Opt-in, single-tablet context for one metric and an exact Kubernetes UID.
//!
//! EntityHistory supplies already intersected, authoritative placement versions.
//! A point witnesses activity *within* a version. It cannot create an edge,
//! extend a lifetime or join two versions. Each path stays on one placement,
//! even when other Pods share a ReplicaSet or Node. No directory scan, alias
//! search, signal expansion or service registration is performed here.

use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, EntitySelection, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, ReadWatermark, SampleValue, SeriesId, TabletId, TabletRole, TimeRange, TimedSample,
};
use hourwing_tablet_store::PersistentTabletPool;
use std::mem::size_of;
use std::time::{Duration, Instant};
pub mod deployment;
pub mod timeline;

/// Traversal follows Deployment → ReplicaSet → Pod → Node, independent of
/// the stored direction of an OWNED_BY edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    Upstream,
    Downstream,
    Both,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    /// Require a selected identity throughout the window. Known empty reads
    /// are successful. Any failure to read the store fails either mode.
    Complete,
    /// Return explicit holes in the selected identity coverage.
    Explore,
}

#[derive(Clone, Copy, Debug)]
pub struct ContextQuery<'a> {
    pub tablet: TabletId,
    /// Only Deployment, ReplicaSet, Pod and Node UIDs are accepted.
    pub anchor: Entity<&'a str>,
    pub metric: &'a str,
    /// Inclusive milliseconds (use TimeRange::half_open for [start, end)).
    pub window: TimeRange,
    pub direction: Direction,
    pub mode: Mode,
    pub budget: ContextBudget,
}

/// Hard limits also apply to caller-supplied budgets. The input allowance
/// covers selection, placement workspace and admission of each delivered
/// sample batch. Storage pins, decoding, and pre-callback buffering belong to
/// the reader. Deadline checks are cooperative across synchronous store calls.
#[derive(Clone, Copy, Debug)]
pub struct ContextBudget {
    pub max_hops: usize,
    pub max_entities: usize,
    pub max_edges: usize,
    /// Distinct entities at each nonzero distance from the anchor.
    pub max_fanout: usize,
    pub max_samples: usize,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
    pub timeout: Duration,
}

impl ContextBudget {
    pub const MAX: Self = Self {
        max_hops: 4,
        max_entities: 100,
        max_edges: 300,
        max_fanout: 100,
        max_samples: 65_536,
        max_input_bytes: 4 << 20,
        max_output_bytes: 1 << 20,
        timeout: Duration::from_secs(5),
    };
}

impl Default for ContextBudget {
    fn default() -> Self {
        Self {
            max_hops: 2,
            ..Self::MAX
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Limit {
    Hops,
    Entities,
    Edges,
    Fanout,
    Samples,
    InputBytes,
    OutputBytes,
    Window,
    Timeout,
}

/// No truncated prefix escapes a budget or storage error. Do not include
/// identifiers, labels, or strings from the backing store in errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContextError {
    Disabled,
    Forbidden,
    InvalidInput,
    MissingIdentity,
    ConflictingHistory,
    /// The bounded posting lookup was unavailable or too large. Do not
    /// retry it as a directory scan.
    PostingUnavailable,
    Unavailable,
    Budget(Limit),
}

impl From<EntityError> for ContextError {
    fn from(error: EntityError) -> Self {
        match error {
            EntityError::Budget => Self::Budget(Limit::InputBytes),
            EntityError::ScopeMismatch => Self::Forbidden,
            EntityError::InvalidInput => Self::InvalidInput,
            EntityError::AmbiguousHistory => Self::ConflictingHistory,
            EntityError::PostingUnavailable => Self::PostingUnavailable,
            EntityError::Storage(_) => Self::Unavailable,
        }
    }
}

type Result<T> = std::result::Result<T, ContextError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContextEntity<'a> {
    pub identity: Entity<&'a str>,
    pub hops: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Relation {
    OwnedBy,
    RunsOn,
}

/// Declared by PodPlacement, with validity clipped to the query and every
/// endpoint and edge in that placement. Both indices address `entities`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlacementEdge {
    pub from: usize,
    pub to: usize,
    pub relation: Relation,
    pub valid: TimeRange,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Observation {
    pub timestamp_ms: i64,
    pub series_id: SeriesId,
}

/// One witnessed placement version. Follow these edge indices together,
/// never a union of adjacent versions. Slots in chain order are ReplicaSet
/// OWNED_BY Deployment, Pod OWNED_BY ReplicaSet and Pod RUNS_ON Node.
/// Absent slots are outside the authorized traversal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObservedPath {
    pub valid: TimeRange,
    pub edges: [Option<usize>; 3],
    /// First non-stale committed point, breaking ties by series ID.
    pub observation: Observation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoverageKind {
    /// No placement matched a visible series for this metric.
    MissingIdentity,
    /// A selected placement exists, but none covering this time has a point.
    NoObservation,
    /// At least one covering placement has a witness somewhere in its
    /// selected interval. This says nothing about scrape continuity.
    Witnessed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Coverage {
    pub window: TimeRange,
    pub kind: CoverageKind,
}

#[derive(Debug, Eq, PartialEq)]
pub struct ContextGraph<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    /// Unique by (kind, UID). The anchor is first when any path is returned.
    pub entities: Vec<ContextEntity<'a>>,
    pub edges: Vec<PlacementEdge>,
    pub paths: Vec<ObservedPath>,
    /// Partition of the requested window, union over placements of the anchor.
    pub resolution_coverage: Vec<Coverage>,
}

impl ContextGraph<'_> {
    /// Only exploratory queries may return unresolved identity intervals.
    /// Known empty intervals do not truncate coverage. Budget and storage
    /// failures always return errors, even in exploratory mode.
    pub fn truncation_reason(&self) -> Option<ContextError> {
        self.resolution_coverage
            .iter()
            .any(|c| c.kind == CoverageKind::MissingIdentity)
            .then_some(ContextError::MissingIdentity)
    }

    pub fn truncated(&self) -> bool {
        self.truncation_reason().is_some()
    }
}

struct Registration<'a> {
    owner: EntityScope<'a>,
    history: &'a EntityHistory,
    allowed_nodes: &'a [&'a str],
}

#[derive(Default)]
pub struct EntityContext<'a>(Option<Registration<'a>>);

fn identifier(s: &str) -> bool {
    (1..=253).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn uid(entity: Entity<&str>) -> Result<&str> {
    let text = match entity {
        Entity::Deployment(s) | Entity::ReplicaSet(s) | Entity::Pod(s) | Entity::Node(s) => s,
        Entity::PodName(_) | Entity::Instance(_) => return Err(ContextError::InvalidInput),
    };
    identifier(text)
        .then_some(text)
        .ok_or(ContextError::InvalidInput)
}

impl<'a> EntityContext<'a> {
    /// Register trusted history and node policy for one authenticated issuer.
    /// An empty allowlist hides all nodes, including as query anchors.
    pub fn register(
        owner: EntityScope<'a>,
        history: &'a EntityHistory,
        allowed_nodes: &'a [&'a str],
    ) -> Result<Self> {
        if owner.scope.is_reserved()
            || !owner.cluster.is_some_and(identifier)
            || !identifier(owner.namespace)
            || allowed_nodes.len() > 1024
            || !allowed_nodes.iter().all(|s| identifier(s))
        {
            return Err(ContextError::InvalidInput);
        }
        Ok(Self(Some(Registration {
            owner,
            history,
            allowed_nodes,
        })))
    }

    /// Pass the authenticated issuer separately. This immutable pool borrow
    /// pins selection and the sample read to the same committed watermark.
    pub fn query<F: Fs, C: Clock>(
        &self,
        caller: EntityScope<'_>,
        pool: &PersistentTabletPool<F, C>,
        query: ContextQuery<'_>,
    ) -> Result<ContextGraph<'a>> {
        let auth = self.0.as_ref().ok_or(ContextError::Disabled)?;
        if caller != auth.owner
            || matches!(query.anchor, Entity::Node(s) if !auth.allowed_nodes.contains(&s))
        {
            return Err(ContextError::Forbidden);
        }
        let ContextQuery {
            tablet,
            anchor,
            metric,
            window,
            budget,
            ..
        } = query;
        let anchor_uid = uid(anchor)?;
        if window.min_ts > window.max_ts || metric.is_empty() || metric.len() > 255 {
            return Err(ContextError::InvalidInput);
        }
        if window.max_ts.saturating_sub(window.min_ts) >= 86_400_000 {
            return Err(ContextError::Budget(Limit::Window));
        }
        if budget.max_hops > ContextBudget::MAX.max_hops {
            return Err(ContextError::Budget(Limit::Hops));
        }
        let start = Instant::now();
        let stop = || {
            (start.elapsed() >= budget.timeout.min(ContextBudget::MAX.timeout))
                .then_some(ContextError::Budget(Limit::Timeout))
        };
        let check = || stop().map_or(Ok(()), Err);
        check()?;
        let mut input = budget
            .max_input_bytes
            .min(ContextBudget::MAX.max_input_bytes);
        charge(
            &mut input,
            anchor_uid.len() + metric.len(),
            Limit::InputBytes,
        )?;
        let selection_bytes = input / 2;
        input -= selection_bytes;
        let unavailable = |_| ContextError::Unavailable;
        let fence = pool.tablet_fence_state(tablet).map_err(unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(ContextError::Unavailable);
        }
        let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        let (directory, _) = pool
            .tablet_directory_with_gen(tablet)
            .map_err(unavailable)?;
        let selected = auth.history.select(
            directory,
            caller.scope,
            watermark,
            None,
            window,
            EntityQuery {
                entity: anchor,
                metric,
                labels: &[],
                max_bytes: selection_bytes,
            },
        )?;
        check()?;
        let mut projection = Projection::new(auth, query, watermark)?;
        let mut segments = selected_segments(&selected, caller, query, &mut input, check)?;
        let mut remaining = budget.max_samples.min(ContextBudget::MAX.max_samples);
        pool.open_selected_read_view(tablet, caller.scope, watermark, &[window])
            .map_err(unavailable)?
            .visit_series_selected_with_stop(
                &[window],
                Some(selected.ids()),
                |def, ranges| {
                    ranges.extend(selected.windows(def.series_id));
                    false
                },
                stop,
                unavailable,
                |def, rows| {
                    if def.scope_id != caller.scope {
                        return Err(ContextError::Forbidden);
                    }
                    remaining = remaining
                        .checked_sub(rows.len())
                        .ok_or(ContextError::Budget(Limit::Samples))?;
                    let mut batch = input;
                    charge(
                        &mut batch,
                        rows.capacity() * size_of::<TimedSample>(),
                        Limit::InputBytes,
                    )?;
                    for row in rows {
                        check()?;
                        if row.series_id != def.series_id {
                            return Err(ContextError::Unavailable);
                        }
                        let placement = selected
                            .placement_at(row.series_id, row.timestamp_ms)
                            .ok_or(ContextError::ConflictingHistory)?;
                        if placement.owner != caller {
                            return Err(ContextError::Forbidden);
                        }
                        let key = (placement.from_ms.max(window.min_ts), placement.pod_uid);
                        let i = segments
                            .binary_search_by_key(&key, Segment::key)
                            .map_err(|_| ContextError::ConflictingHistory)?;
                        let segment = &mut segments[i];
                        if segment.placement != placement {
                            return Err(ContextError::ConflictingHistory);
                        }
                        if stale(&row.value, &mut batch)? {
                            continue;
                        }
                        let point = Observation {
                            timestamp_ms: row.timestamp_ms,
                            series_id: row.series_id,
                        };
                        if segment.observation.is_none_or(|old| point < old) {
                            segment.observation = Some(point);
                        }
                    }
                    Ok(())
                },
            )?;
        check()?;
        projection.coverage(&segments, check)?;
        for segment in segments {
            check()?;
            if let Some(point) = segment.observation {
                projection.add_path(segment, point)?;
            }
        }
        check()?;
        Ok(projection.graph)
    }
}

// Reserve before growing, including spare capacity. The graph borrows interned
// identifiers, but also charges their byte lengths once per distinct entity.
fn charge(remaining: &mut usize, bytes: usize, limit: Limit) -> Result<()> {
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or(ContextError::Budget(limit))?;
    Ok(())
}

fn push<T>(items: &mut Vec<T>, item: T, remaining: &mut usize, limit: Limit) -> Result<()> {
    if items.len() == items.capacity() {
        let old = items.capacity();
        let grow = old.max(4).min(*remaining / size_of::<T>());
        if grow == 0 {
            return Err(ContextError::Budget(limit));
        }
        items
            .try_reserve_exact(grow)
            .map_err(|_| ContextError::Budget(limit))?;
        charge(remaining, (items.capacity() - old) * size_of::<T>(), limit)?;
    }
    items.push(item);
    Ok(())
}

// Staleness markers consume input budget but never witness a placement.
fn stale(value: &SampleValue, batch: &mut usize) -> Result<bool> {
    use hourwing_remote::histogram::{HistogramCounts, Span};
    match value {
        SampleValue::Float(v) => Ok(v.to_bits() == hourwing_promql::STALE_NAN),
        SampleValue::Histogram(h) => {
            let counts = match &h.counts {
                HistogramCounts::Integer {
                    positive_deltas,
                    negative_deltas,
                    ..
                } => positive_deltas.capacity() + negative_deltas.capacity(),
                HistogramCounts::Float {
                    positive_counts,
                    negative_counts,
                    ..
                } => positive_counts.capacity() + negative_counts.capacity(),
            };
            let bytes = size_of::<hourwing_remote::Histogram>()
                + 2 * size_of::<usize>()
                + (h.positive_spans.capacity() + h.negative_spans.capacity()) * size_of::<Span>()
                + (counts + h.custom_values.capacity()) * size_of::<f64>();
            charge(batch, bytes, Limit::InputBytes)?;
            Ok(h.is_stale())
        }
    }
}

struct Segment<'a> {
    placement: PodPlacement<'a>,
    valid: TimeRange,
    observation: Option<Observation>,
}

impl<'a> Segment<'a> {
    fn key(&self) -> (i64, &'a str) {
        (self.valid.min_ts, self.placement.pod_uid)
    }
}

fn chain(p: PodPlacement<'_>) -> [Entity<&str>; 4] {
    [
        Entity::Deployment(p.deployment_uid),
        Entity::ReplicaSet(p.replica_set_uid),
        Entity::Pod(p.pod_uid),
        Entity::Node(p.node_uid),
    ]
}

fn selected_segments<'a>(
    selected: &EntitySelection<'a>,
    caller: EntityScope<'_>,
    query: ContextQuery<'_>,
    input: &mut usize,
    check: impl Fn() -> Result<()>,
) -> Result<Vec<Segment<'a>>> {
    let mut segments = Vec::new();
    for &id in selected.ids() {
        for valid in selected.windows(id) {
            check()?;
            let placement = selected
                .placement_at(id, valid.min_ts)
                .ok_or(ContextError::ConflictingHistory)?;
            if placement.owner != caller {
                return Err(ContextError::Forbidden);
            }
            // The history contract already intersects all four lifetimes
            // and three relations. Keep that intersection on every hop.
            let lifetime = TimeRange {
                min_ts: placement.from_ms,
                max_ts: placement.until_ms.map_or(i64::MAX, |end| end - 1),
            };
            if lifetime.intersect(query.window) != Some(valid)
                || !chain(placement).contains(&query.anchor)
            {
                return Err(ContextError::ConflictingHistory);
            }
            push(
                &mut segments,
                Segment {
                    placement,
                    valid,
                    observation: None,
                },
                input,
                Limit::InputBytes,
            )?;
        }
    }
    // Multiple metric series may resolve to the same placement. EntityHistory
    // rejects overlapping versions of a Pod UID, so (start, UID) is unique.
    segments.sort_unstable_by_key(Segment::key);
    segments.dedup_by_key(|s| s.key());
    check()?;
    Ok(segments)
}

struct Projection<'a, 'q> {
    auth: &'q Registration<'a>,
    query: ContextQuery<'q>,
    graph: ContextGraph<'a>,
    output: usize,
}

impl<'a, 'q> Projection<'a, 'q> {
    fn new(
        auth: &'q Registration<'a>,
        query: ContextQuery<'q>,
        watermark: ReadWatermark,
    ) -> Result<Self> {
        let mut output = query
            .budget
            .max_output_bytes
            .min(ContextBudget::MAX.max_output_bytes);
        let owner = auth.owner;
        charge(
            &mut output,
            size_of::<ContextGraph<'_>>()
                + owner.namespace.len()
                + owner.cluster.map_or(0, str::len),
            Limit::OutputBytes,
        )?;
        Ok(Self {
            auth,
            query,
            graph: ContextGraph {
                owner,
                tablet: query.tablet,
                watermark,
                entities: Vec::new(),
                edges: Vec::new(),
                paths: Vec::new(),
                resolution_coverage: Vec::new(),
            },
            output,
        })
    }

    // Sweep starts and the two furthest inclusive ends. Coverage can be
    // coalesced even though individual paths must retain every version split.
    fn coverage(&mut self, segments: &[Segment<'_>], check: impl Fn() -> Result<()>) -> Result<()> {
        let mut starts = segments.iter().peekable();
        let window = self.query.window;
        let mut cursor = window.min_ts;
        let mut known = None;
        let mut witnessed = None;
        loop {
            check()?;
            while let Some(s) = starts.next_if(|s| s.valid.min_ts <= cursor) {
                known = known.max(Some(s.valid.max_ts));
                if s.observation.is_some() {
                    witnessed = witnessed.max(Some(s.valid.max_ts));
                }
            }
            let next = starts.peek().map_or(window.max_ts, |s| s.valid.min_ts - 1);
            let (kind, end) = if let Some(t) = witnessed.filter(|&t| t >= cursor) {
                (CoverageKind::Witnessed, next.min(t))
            } else if let Some(t) = known.filter(|&t| t >= cursor) {
                (CoverageKind::NoObservation, next.min(t))
            } else if self.query.mode == Mode::Complete {
                return Err(ContextError::MissingIdentity);
            } else {
                (CoverageKind::MissingIdentity, next)
            };
            let coverage = &mut self.graph.resolution_coverage;
            if let Some(last) = coverage.last_mut().filter(|last| last.kind == kind) {
                last.window.max_ts = end;
            } else {
                push(
                    coverage,
                    Coverage {
                        window: TimeRange {
                            min_ts: cursor,
                            max_ts: end,
                        },
                        kind,
                    },
                    &mut self.output,
                    Limit::OutputBytes,
                )?;
            }
            if end == window.max_ts {
                return Ok(());
            }
            cursor = end + 1;
        }
    }

    fn entity(&mut self, identity: Entity<&'a str>, hops: usize) -> Result<usize> {
        let entities = &mut self.graph.entities;
        if let Some(index) = entities.iter().position(|e| e.identity == identity) {
            return Ok(index);
        }
        let budget = self.query.budget;
        if entities.len() >= budget.max_entities.min(ContextBudget::MAX.max_entities) {
            return Err(ContextError::Budget(Limit::Entities));
        }
        if hops != 0
            && entities.iter().filter(|e| e.hops == hops).count()
                >= budget.max_fanout.min(ContextBudget::MAX.max_fanout)
        {
            return Err(ContextError::Budget(Limit::Fanout));
        }
        charge(&mut self.output, uid(identity)?.len(), Limit::OutputBytes)?;
        push(
            entities,
            ContextEntity { identity, hops },
            &mut self.output,
            Limit::OutputBytes,
        )?;
        Ok(entities.len() - 1)
    }

    fn edge(&mut self, edge: PlacementEdge) -> Result<usize> {
        let edges = &mut self.graph.edges;
        if let Some(index) = edges.iter().position(|e| *e == edge) {
            return Ok(index);
        }
        if edges.len()
            >= self
                .query
                .budget
                .max_edges
                .min(ContextBudget::MAX.max_edges)
        {
            return Err(ContextError::Budget(Limit::Edges));
        }
        push(edges, edge, &mut self.output, Limit::OutputBytes)?;
        Ok(edges.len() - 1)
    }

    fn add_path(&mut self, segment: Segment<'a>, observation: Observation) -> Result<()> {
        let placement = segment.placement;
        let entities = chain(placement);
        let root = entities
            .iter()
            .position(|&e| e == self.query.anchor)
            .ok_or(ContextError::ConflictingHistory)?;
        let mut indices = [None; 4];
        let mut edges = [None; 3];
        // Only move away from the anchor within this fixed, acyclic chain.
        // No expansion from a shared node to another placement is possible.
        indices[root] = Some(self.entity(entities[root], 0)?);
        for (i, &entity) in entities.iter().enumerate() {
            let hops = i.abs_diff(root);
            if hops == 0
                || hops > self.query.budget.max_hops
                || (i < root && self.query.direction == Direction::Downstream)
                || (i > root && self.query.direction == Direction::Upstream)
            {
                continue;
            }
            if placement.owner != self.auth.owner {
                return Err(ContextError::Forbidden);
            }
            if matches!(entity, Entity::Node(s) if !self.auth.allowed_nodes.contains(&s)) {
                continue;
            }
            indices[i] = Some(self.entity(entity, hops)?);
        }
        for (slot, pair) in indices.windows(2).enumerate() {
            if let [Some(left), Some(right)] = *pair {
                let (from, to, relation) = if slot == 2 {
                    (left, right, Relation::RunsOn)
                } else {
                    (right, left, Relation::OwnedBy)
                };
                edges[slot] = Some(self.edge(PlacementEdge {
                    from,
                    to,
                    relation,
                    valid: segment.valid,
                })?);
            }
        }
        push(
            &mut self.graph.paths,
            ObservedPath {
                valid: segment.valid,
                edges,
                observation,
            },
            &mut self.output,
            Limit::OutputBytes,
        )
    }
}
