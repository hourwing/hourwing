// SPDX-License-Identifier: Apache-2.0
//! Opt-in, local Kubernetes history. No WAL or catalog representation.
//!
//! The caller supplies authoritative, already intersected ownership and
//! placement intervals (for example from watch history). A scrape alone
//! cannot establish the time of deletion or distinguish a reused Pod name.
//! The history is independent of tablet IDs. Resolve postings once per
//! pinned directory, watermark and window, including after a restart.

use crate::{
    ContractError, LabelTerm, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesId,
    SlotLocalBounds, TimeRange, ValueSelector,
};
use std::mem::size_of;

mod bitmap;
mod paged_strings;
pub use bitmap::EntityBitmap;
use paged_strings::Dictionary;
pub use paged_strings::EntityPageStats;

/// ScopeId is the engine's immutable tenant/product RouteKey mapping.
/// None means an issuer with no `cluster` label, never a wildcard.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntityScope<'a> {
    pub scope: ScopeId,
    pub cluster: Option<&'a str>,
    pub namespace: &'a str,
}

/// One Deployment -> ReplicaSet -> Pod -> Node path, valid on
/// [from_ms, until_ms). Split the path whenever any edge or alias changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PodPlacement<'a> {
    pub owner: EntityScope<'a>,
    pub deployment_uid: &'a str,
    pub replica_set_uid: &'a str,
    pub pod_uid: &'a str,
    pub node_uid: &'a str,
    pub pod: &'a str,
    pub instance: &'a str,
    pub from_ms: i64,
    pub until_ms: Option<i64>,
}

/// UIDs and scoped aliases are distinct even if they have the same text.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Entity<T> {
    Deployment(T),
    ReplicaSet(T),
    Pod(T),
    Node(T),
    PodName(T),
    Instance(T),
}

impl<T> Entity<T> {
    fn map<U>(self, f: impl FnOnce(T) -> U) -> Entity<U> {
        match self {
            Self::Deployment(v) => Entity::Deployment(f(v)),
            Self::ReplicaSet(v) => Entity::ReplicaSet(f(v)),
            Self::Pod(v) => Entity::Pod(f(v)),
            Self::Node(v) => Entity::Node(f(v)),
            Self::PodName(v) => Entity::PodName(f(v)),
            Self::Instance(v) => Entity::Instance(f(v)),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct EntityQuery<'a> {
    pub entity: Entity<&'a str>,
    pub metric: &'a str,
    /// Additional required exact, nonempty labels.
    pub labels: &'a [(&'a str, &'a str)],
    /// Working memory for entity postings and selected windows, including
    /// any reused bitmap. The pinned storage reader, its page cache and
    /// caller-owned samples are separate.
    pub max_bytes: usize,
}

impl EntityQuery<'_> {
    fn validate(&self, window: TimeRange) -> Result<()> {
        if window.min_ts > window.max_ts
            || self.metric.is_empty()
            || self
                .labels
                .iter()
                .any(|(k, v)| k.is_empty() || v.is_empty())
        {
            return Err(EntityError::InvalidInput);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EntityError {
    Budget,
    ScopeMismatch,
    InvalidInput,
    AmbiguousHistory,
    /// A posting is too large or the bounded index cannot serve this lookup.
    /// Never widen to a directory scan or return a prefix.
    PostingUnavailable,
    Storage(ContractError),
}

type Result<T> = std::result::Result<T, EntityError>;
type Symbol = u32;
const PAGE_ROWS: usize = 128;

struct Path {
    deployment: Symbol,
    rs: Symbol,
    pod_uid: Symbol,
    node: Symbol,
    pod: Symbol,
    instance: Symbol,
    range: TimeRange,
}

struct Entry {
    key: Entity<Symbol>,
    path: u32,
}

/// Fixed-size pages of sorted references share a single path and dictionary.
/// The last page may be short. max_ts covers long intervals starting before
/// the query, which a binary search on start time alone would miss.
pub struct EntityHistory {
    scope: ScopeId,
    namespace: Symbol,
    cluster: Option<Symbol>,
    strings: Dictionary,
    paths: Vec<Path>,
    entries: Vec<Entry>,
    page_max: Vec<i64>,
}

fn reserve<T>(count: usize, remaining: &mut usize) -> Result<Vec<T>> {
    let bytes = count
        .checked_mul(size_of::<T>())
        .ok_or(EntityError::Budget)?;
    if bytes > *remaining {
        return Err(EntityError::Budget);
    }
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| EntityError::Budget)?;
    // try_reserve_exact can still report a larger usable capacity.
    *remaining = remaining
        .checked_sub(values.capacity() * size_of::<T>())
        .ok_or(EntityError::Budget)?;
    Ok(values)
}

impl EntityHistory {
    /// Bound both the sort workspace and retained data. No references to
    /// caller records or their backing strings survive this call.
    pub fn build(
        owner: EntityScope<'_>,
        records: &[PodPlacement<'_>],
        max_bytes: usize,
    ) -> Result<Self> {
        Self::build_index(owner, &[records], None, max_bytes)
    }

    fn build_index(
        owner: EntityScope<'_>,
        batches: &[&[PodPlacement<'_>]],
        page_bytes: Option<usize>,
        mut max_bytes: usize,
    ) -> Result<Self> {
        let rows = batches.iter().try_fold(0usize, |n, batch| {
            n.checked_add(batch.len()).ok_or(EntityError::Budget)
        })?;
        let count = rows.checked_mul(6).ok_or(EntityError::Budget)?;
        if count > u32::MAX as usize - 2 {
            return Err(EntityError::Budget);
        }
        let records = batches.iter().flat_map(|batch| batch.iter());
        let mut words = reserve(count + 2, &mut max_bytes)?;
        words.push(owner.namespace);
        words.extend(owner.cluster);
        for p in records.clone() {
            if p.owner != owner {
                return Err(EntityError::ScopeMismatch);
            }
            words.extend([
                p.deployment_uid,
                p.replica_set_uid,
                p.pod_uid,
                p.node_uid,
                p.pod,
                p.instance,
            ]);
        }
        let strings = Dictionary::build(words, page_bytes, &mut max_bytes)?;
        let intern = |s: &str| strings.symbol(s).ok_or(EntityError::InvalidInput);
        let namespace = intern(owner.namespace)?;
        let cluster = owner.cluster.map(intern).transpose()?;
        let mut paths = reserve(rows, &mut max_bytes)?;
        let mut entries = reserve(count, &mut max_bytes)?;
        let mut page_max = reserve(count.div_ceil(PAGE_ROWS), &mut max_bytes)?;
        for p in records {
            let range = match p.until_ms {
                Some(end) => TimeRange::half_open(p.from_ms, end),
                None => TimeRange::inclusive(p.from_ms, i64::MAX),
            }
            .map_err(|_| EntityError::InvalidInput)?;
            let path = Path {
                deployment: intern(p.deployment_uid)?,
                rs: intern(p.replica_set_uid)?,
                pod_uid: intern(p.pod_uid)?,
                node: intern(p.node_uid)?,
                pod: intern(p.pod)?,
                instance: intern(p.instance)?,
                range,
            };
            for key in [
                Entity::Deployment(path.deployment),
                Entity::ReplicaSet(path.rs),
                Entity::Pod(path.pod_uid),
                Entity::Node(path.node),
                Entity::PodName(path.pod),
                Entity::Instance(path.instance),
            ] {
                entries.push(Entry {
                    key,
                    path: paths.len() as u32,
                });
            }
            paths.push(path);
        }
        entries.sort_unstable_by_key(|e| (e.key, paths[e.path as usize].range.min_ts));
        for group in entries.chunk_by(|a, b| a.key == b.key) {
            // Many Pods may share a ReplicaSet, but all overlapping paths
            // must agree on its owner. Keep the longest active interval.
            let mut active = &paths[group[0].path as usize];
            for entry in &group[1..] {
                let next = &paths[entry.path as usize];
                if active.range.max_ts >= next.range.min_ts {
                    let conflict = match entry.key {
                        Entity::Deployment(_) | Entity::Node(_) => false,
                        Entity::ReplicaSet(_) => active.deployment != next.deployment,
                        Entity::Pod(_) | Entity::PodName(_) | Entity::Instance(_) => true,
                    };
                    if conflict {
                        return Err(EntityError::AmbiguousHistory);
                    }
                }
                if next.range.max_ts > active.range.max_ts {
                    active = next;
                }
            }
        }
        for page in entries.chunks(PAGE_ROWS) {
            page_max.push(
                page.iter()
                    .map(|e| paths[e.path as usize].range.max_ts)
                    .max()
                    .unwrap_or(i64::MIN),
            );
        }
        Ok(Self {
            scope: owner.scope,
            namespace,
            cluster,
            strings,
            paths,
            entries,
            page_max,
        })
    }

    fn text(&self, id: Symbol) -> &str {
        self.strings.text(id)
    }

    fn symbol(&self, text: &str) -> Symbol {
        // The build limit leaves u32::MAX available for an unknown value.
        self.strings.symbol(text).unwrap_or(u32::MAX)
    }

    fn placement(&self, id: u32) -> PodPlacement<'_> {
        let p = &self.paths[id as usize];
        PodPlacement {
            owner: EntityScope {
                scope: self.scope,
                cluster: self.cluster.map(|id| self.text(id)),
                namespace: self.text(self.namespace),
            },
            deployment_uid: self.text(p.deployment),
            replica_set_uid: self.text(p.rs),
            pod_uid: self.text(p.pod_uid),
            node_uid: self.text(p.node),
            pod: self.text(p.pod),
            instance: self.text(p.instance),
            from_ms: p.range.min_ts,
            until_ms: p.range.max_ts.checked_add(1),
        }
    }

    fn paths_in(
        &self,
        entity: Entity<&str>,
        window: TimeRange,
    ) -> impl Iterator<Item = (u32, TimeRange)> + '_ {
        let key = entity.map(|s| self.symbol(s));
        let first = self.entries.partition_point(|e| e.key < key);
        let end = self.entries.partition_point(|e| {
            e.key < key
                || (e.key == key && self.paths[e.path as usize].range.min_ts <= window.max_ts)
        });
        (first / PAGE_ROWS..end.div_ceil(PAGE_ROWS))
            .filter(move |&page| self.page_max[page] >= window.min_ts)
            .flat_map(move |page| {
                let start = first.max(page * PAGE_ROWS);
                let stop = end.min((page + 1) * PAGE_ROWS);
                &self.entries[start..stop]
            })
            .filter_map(move |e| {
                self.paths[e.path as usize]
                    .range
                    .intersect(window)
                    .map(|r| (e.path, r))
            })
    }
}

struct Hit {
    id: SeriesId,
    path: u32,
    range: TimeRange,
}

fn hits_for(hits: &[Hit], id: SeriesId) -> &[Hit] {
    let start = hits.partition_point(|hit| hit.id < id);
    let end = hits.partition_point(|hit| hit.id <= id);
    &hits[start..end]
}

fn placement_at<'a>(
    history: &'a EntityHistory,
    hits: &[Hit],
    id: SeriesId,
    ts: i64,
) -> Option<PodPlacement<'a>> {
    let hits = hits_for(hits, id);
    let hit = hits.get(hits.partition_point(|h| h.range.max_ts < ts))?;
    (hit.range.min_ts <= ts).then(|| history.placement(hit.path))
}

/// Direct, sorted ID postings for one entity and one pinned read. The same
/// ID may occur in multiple disjoint intervals when the aliases are reused.
pub struct EntitySelection<'a> {
    history: &'a EntityHistory,
    hits: Vec<Hit>,
    ids: Vec<SeriesId>,
}

impl<'a> EntitySelection<'a> {
    pub fn ids(&self) -> &[SeriesId] {
        &self.ids
    }

    pub fn windows(&self, id: SeriesId) -> impl Iterator<Item = TimeRange> + '_ {
        hits_for(&self.hits, id).iter().map(|hit| hit.range)
    }

    pub fn placement_at(&self, id: SeriesId, ts: i64) -> Option<PodPlacement<'a>> {
        placement_at(self.history, &self.hits, id, ts)
    }
}

impl PodPlacement<'_> {
    fn matches(
        &self,
        directory: &ReplicaSeriesDirectory,
        id: SeriesId,
        query: EntityQuery<'_>,
        watermark: ReadWatermark,
    ) -> bool {
        if !directory.matches_metric_visible(id, self.owner.scope, watermark, query.metric) {
            return false;
        }
        // Fingerprint collisions, queued inserts and shared directories may
        // all widen a posting. Recheck required and optional identity labels.
        let mut namespace = None;
        let mut cluster = None;
        let mut pod = None;
        let mut instance = None;
        let mut uid_ok = true;
        let mut matched = 0;
        directory.visit_labels(id, |name, value| {
            match name {
                "namespace" => namespace = Some(value),
                "cluster" => cluster = Some(value),
                "pod" => pod = Some(value),
                "instance" => instance = Some(value),
                "pod_uid" | "uid" => uid_ok &= value == self.pod_uid,
                _ => {}
            }
            matched += query
                .labels
                .iter()
                .filter(|&&pair| pair == (name, value))
                .count();
            true
        });
        namespace == Some(self.owner.namespace)
            && cluster == self.owner.cluster
            && uid_ok
            && matched == query.labels.len()
            && pod.is_none_or(|v| v == self.pod)
            && instance.is_none_or(|v| v == self.instance)
            && match query.entity {
                Entity::Instance(_) => instance.is_some(),
                _ => pod.is_some(),
            }
    }
}

impl EntityHistory {
    /// Resolve by exact Pod name, or by exact instance for an address
    /// lookup. The latter also supports metrics carrying only an endpoint.
    /// Always consume the selection on this same directory and watermark.
    pub fn select(
        &self,
        directory: &ReplicaSeriesDirectory,
        scope: ScopeId,
        watermark: ReadWatermark,
        bounds: Option<&SlotLocalBounds>,
        window: TimeRange,
        query: EntityQuery<'_>,
    ) -> Result<EntitySelection<'_>> {
        if self.scope != scope {
            return Err(EntityError::ScopeMismatch);
        }
        query.validate(window)?;
        // Reserve room for one transient exact posting, including geometric
        // Vec growth. Charge each retained hit for the possible ID and the
        // reader's per-ID window buffer as well as the interval itself.
        let mut bytes = query
            .max_bytes
            .checked_sub(size_of::<LabelTerm<'_>>())
            .ok_or(EntityError::Budget)?;
        let limit = (bytes / (4 * size_of::<SeriesId>())).min(8192);
        bytes -= limit * 2 * size_of::<SeriesId>();
        let max_hits =
            bytes / (size_of::<Hit>() + size_of::<SeriesId>() + 2 * size_of::<TimeRange>());
        if limit < 4 || max_hits < 4 {
            return Err(EntityError::Budget);
        }
        let mut hits = Vec::new();
        for (path, range) in self.paths_in(query.entity, window) {
            let p = self.placement(path);
            let (name, value) = match query.entity {
                Entity::Instance(_) => ("instance", p.instance),
                _ => ("pod", p.pod),
            };
            let terms = [vec![LabelTerm::Require {
                name: name.as_bytes(),
                values: ValueSelector::Exact(value.as_bytes()),
            }]];
            let eager = directory
                .label_index
                .candidates_if_bounds(scope, &terms, bounds, |n| n <= limit);
            let mut capacity_limit = 2 * limit;
            let candidates = if let Some(ids) = eager {
                ids
            } else {
                // An eager lookup borrows the alias. A hot cache lookup
                // copies the key alongside the exact (non-growing) posting.
                if matches!(&self.strings, Dictionary::Paged(_)) {
                    let key_slots = (name.len() + value.len()).div_ceil(size_of::<SeriesId>());
                    capacity_limit = capacity_limit
                        .checked_sub(key_slots)
                        .ok_or(EntityError::Budget)?;
                }
                let cache_limit = limit.min(capacity_limit);
                directory
                    .cached_candidates(scope, &terms, cache_limit, true, || false)
                    .ok_or(EntityError::PostingUnavailable)?
            };
            if candidates.capacity() > capacity_limit {
                return Err(EntityError::PostingUnavailable);
            }
            for id in candidates {
                if !p.matches(directory, id, query, watermark) {
                    continue;
                }
                if hits.len() == max_hits {
                    return Err(EntityError::Budget);
                }
                if hits.len() == hits.capacity() {
                    let grow = hits.len().max(4).min(max_hits - hits.len());
                    hits.try_reserve_exact(grow)
                        .map_err(|_| EntityError::Budget)?;
                }
                hits.push(Hit { id, path, range });
            }
        }
        hits.sort_unstable_by_key(|h| (h.id, h.range.min_ts));
        let mut ids = Vec::new();
        ids.try_reserve_exact(hits.len())
            .map_err(|_| EntityError::Budget)?;
        for hit in &hits {
            if ids.last() != Some(&hit.id) {
                ids.push(hit.id);
            }
        }
        Ok(EntitySelection {
            history: self,
            hits,
            ids,
        })
    }
}
