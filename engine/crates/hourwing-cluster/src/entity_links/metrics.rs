// SPDX-License-Identifier: Apache-2.0
//! Opt-in Pod resource evidence from one local, committed tablet. The host
//! registers trusted equality selectors per issuer and supplies an authenticated
//! grant separately from the requested interval. No lookback or aggregation.
//!
//! As in EntityHistory, series must carry cluster, namespace and pod. An
//! optional instance must identify the Pod endpoint, not an exporter. Both
//! uid and pod_uid, if present, must agree with the placement at sample time.
//! [`cpu`] uses the same bounded read with explicit counter units and stale
//! markers. It requires its own registration.

use super::{identifier, LinkBudget, LinkError};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityHistory, EntityQuery, EntityScope, EntitySelection, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, OriginSeq, ReadWatermark, ReplicaSeriesDirectory, SampleValue, SeriesDef, SeriesId,
    TabletId, TabletRole, TimeRange, TimedSample,
};
use hourwing_tablet_store::PersistentTabletPool;
use std::mem::size_of;
use std::time::{Duration, Instant};

pub mod container;
pub mod cpu;
pub mod diagnostic;

type Result<T> = std::result::Result<T, LinkError>;
const MAX_FILTERS: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Resource {
    WorkingSetBytes,
    MemoryLimitBytes,
    RestartsTotal,
}

/// One tenant-local source per resource. The issuer vouches for the units
/// and supplies all required dimensions (e.g. resource=memory, unit=byte).
/// The source ID identifies provenance and never replaces label matching.
/// Supply up to 16 distinct equality filters with nonempty identifier values.
#[derive(Clone, Copy)]
pub struct MetricBinding<'a, R = Resource> {
    pub resource: R,
    pub source_id: u32,
    pub metric: &'a str,
    pub labels: &'a [(&'a str, &'a str)],
}

/// Trusted authorization, never populated from arbitrary query selectors.
/// The container is the exact Kubernetes container name within this Pod UID.
#[derive(Clone, Copy)]
pub struct PodGrant<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub pod_uid: &'a str,
    pub container: &'a str,
    pub window: TimeRange,
}

/// Shared by all bindings. Half the byte allowance is for simultaneously
/// retained entity selections, the rest for IDs, coverage and returned data.
/// The store owns its pin, page cache and per-series decoding buffers.
/// A request spans at most 86,400,000 milliseconds and 1024 (series,
/// placement) matches. Storage and selection deadlines are cooperative.
#[derive(Clone, Copy, Debug)]
pub struct MetricBudget {
    pub max_series: usize,
    pub max_samples: usize,
    pub max_bytes: usize,
    pub timeout: Duration,
}

impl MetricBudget {
    pub const MAX: Self = Self {
        max_series: LinkBudget::MAX.max_links,
        max_samples: LinkBudget::MAX.max_samples,
        max_bytes: 1 << 20,
        timeout: LinkBudget::MAX.timeout,
    };
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MetricSample<V = f64> {
    pub timestamp_ms: i64,
    pub series_id: SeriesId,
    pub origin: OriginSeq,
    /// Placement validity intersected with the request, not sample freshness.
    pub placement: TimeRange,
    pub value: V,
}

#[derive(Debug, PartialEq)]
pub struct MetricSource<'a, R = Resource, V = f64> {
    pub resource: R,
    pub source_id: u32,
    pub metric: &'a str,
    /// No visible series matched this binding and placement in these
    /// intervals. Even outside them, a scrape is never presumed to exist.
    pub uncovered: Vec<TimeRange>,
    /// Ordered by (timestamp, series). HA copies stay distinct. Never sum
    /// them or infer a delta across scrapers, resets or placement changes.
    pub samples: Vec<MetricSample<V>>,
}

#[derive(Debug, PartialEq)]
pub struct PodMetrics<'a, R = Resource, V = f64> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub window: TimeRange,
    pub pod_uid: &'a str,
    pub container: &'a str,
    pub sources: Vec<MetricSource<'a, R, V>>,
}

impl<R: PartialEq, V> PodMetrics<'_, R, V> {
    /// Exact millisecond only. Unknown means no registered series confirms a
    /// placement. An empty slice means a known identity without a sample for
    /// this binding. Zero is an ordinary value. No implicit replica selection.
    pub fn at(&self, resource: R, ts: i64) -> Result<&[MetricSample<V>]> {
        if !(self.window.min_ts..=self.window.max_ts).contains(&ts) {
            return Err(LinkError::InvalidInput);
        }
        let source = self
            .sources
            .iter()
            .find(|s| s.resource == resource)
            .ok_or(LinkError::Unbound)?;
        if self.sources.iter().all(|s| {
            s.uncovered
                .iter()
                .any(|r| (r.min_ts..=r.max_ts).contains(&ts))
        }) {
            return Err(LinkError::Unknown);
        }
        let rows = &source.samples;
        let first = rows.partition_point(|p| p.timestamp_ms < ts);
        let end = rows.partition_point(|p| p.timestamp_ms <= ts);
        Ok(&rows[first..end])
    }
}

struct Registration<'a, R = Resource> {
    owner: EntityScope<'a>,
    history: &'a EntityHistory,
    bindings: &'a [MetricBinding<'a, R>],
}

#[derive(Default)]
pub struct MetricLinks<'a>(Option<Registration<'a>>);

fn valid_name(name: &str, metric: bool) -> bool {
    (1..=255).contains(&name.len())
        && name.bytes().enumerate().all(|(i, b)| {
            b.is_ascii_alphabetic()
                || b == b'_'
                || (metric && b == b':')
                || (i > 0 && b.is_ascii_digit())
        })
}

impl<'a> MetricLinks<'a> {
    /// No built-ins. Reject duplicate meanings for a physical metric and
    /// attempts to override identity labels. Never expose private filters.
    pub fn for_pods(
        owner: EntityScope<'a>,
        history: &'a EntityHistory,
        bindings: &'a [MetricBinding<'a>],
    ) -> Result<Self> {
        Ok(Self(Some(Registration::new(owner, history, bindings)?)))
    }

    /// Read every registered resource on the same pin. A missing series for
    /// one binding does not erase evidence for another. A failed read, budget
    /// exhaustion or unresolved identity throughout returns no partial data.
    pub fn read<'q, F: Fs, C: Clock>(
        &self,
        grant: PodGrant<'q>,
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        budget: MetricBudget,
    ) -> Result<PodMetrics<'q>>
    where
        'a: 'q,
    {
        let reg = self.0.as_ref().ok_or(LinkError::Disabled)?;
        reg.read(grant, pool, window, budget, |_, _, _, row| {
            match &row.value {
                SampleValue::Float(v) if v.to_bits() == hourwing_promql::STALE_NAN => Ok(None),
                SampleValue::Histogram(h) if h.is_stale() => Ok(None),
                SampleValue::Float(v) if v.is_finite() => Ok(Some(*v)),
                _ => Err(LinkError::Unavailable),
            }
        })
    }
}

impl<'a, R: Copy + Eq> Registration<'a, R> {
    fn new(
        owner: EntityScope<'a>,
        history: &'a EntityHistory,
        bindings: &'a [MetricBinding<'a, R>],
    ) -> Result<Self> {
        if owner.scope.is_reserved()
            || !owner.cluster.is_some_and(identifier)
            || !identifier(owner.namespace)
            || bindings.len() > 3
        {
            return Err(LinkError::InvalidInput);
        }
        for (i, b) in bindings.iter().enumerate() {
            if !valid_name(b.metric, true)
                || b.labels.len() > MAX_FILTERS
                || bindings[..i]
                    .iter()
                    .any(|other| other.resource == b.resource || other.metric == b.metric)
            {
                return Err(LinkError::InvalidInput);
            }
            for (j, &(key, value)) in b.labels.iter().enumerate() {
                if !valid_name(key, false)
                    || key.starts_with("__")
                    || matches!(
                        key,
                        "cluster"
                            | "namespace"
                            | "container"
                            | "pod"
                            | "instance"
                            | "pod_uid"
                            | "uid"
                    )
                    || !identifier(value)
                    || b.labels[..j].iter().any(|&(k, _)| k == key)
                {
                    return Err(LinkError::InvalidInput);
                }
            }
        }
        Ok(Self {
            owner,
            history,
            bindings,
        })
    }

    // Charge all selected rows before projecting their values. Both projections
    // use the same pin, identity checks, shared deadline and capacity accounting.
    fn read<'q, F: Fs, C: Clock, V>(
        &self,
        grant: PodGrant<'q>,
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        budget: MetricBudget,
        mut project: impl FnMut(
            R,
            &SeriesDef,
            &ReplicaSeriesDirectory,
            &TimedSample,
        ) -> Result<Option<V>>,
    ) -> Result<PodMetrics<'q, R, V>>
    where
        'a: 'q,
    {
        if grant.owner != self.owner || !grant.window.contains_range(window) {
            return Err(LinkError::Forbidden);
        }
        if self.bindings.is_empty() {
            return Err(LinkError::Unbound);
        }
        if window.min_ts > window.max_ts
            || !identifier(grant.pod_uid)
            || !identifier(grant.container)
        {
            return Err(LinkError::InvalidInput);
        }
        if window.max_ts.saturating_sub(window.min_ts) >= 86_400_000
            || budget.max_samples == 0
            || budget.max_series == 0
        {
            return Err(LinkError::Budget);
        }
        let start = Instant::now();
        let stop = || {
            (start.elapsed() >= budget.timeout.min(MetricBudget::MAX.timeout))
                .then_some(LinkError::Budget)
        };
        let check = || stop().map_or(Ok(()), Err);
        check()?;
        let tablet = grant.tablet;
        let scope = grant.owner.scope;
        let unavailable = |_| LinkError::Unavailable;
        let fence = pool.tablet_fence_state(tablet).map_err(unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(LinkError::Unavailable);
        }
        let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        let (directory, _) = pool
            .tablet_directory_with_gen(tablet)
            .map_err(unavailable)?;
        // One immutable pool borrow covers both the directory and the pin.
        let Plan {
            ids,
            selections,
            mut sources,
            mut bytes,
        } = self.select(grant, window, budget, directory, watermark, check)?;
        let mut remaining_samples = budget.max_samples.min(MetricBudget::MAX.max_samples);
        let source_for = |id| {
            selections
                .iter()
                .position(|s| s.ids().binary_search(&id).is_ok())
        };
        check()?;
        pool.open_selected_read_view(tablet, scope, watermark, &[window])
            .map_err(unavailable)?
            .visit_series_selected_with_stop(
                &[window],
                Some(&ids),
                |def, ranges| {
                    if let Some(i) = source_for(def.series_id) {
                        ranges.extend(selections[i].windows(def.series_id));
                    }
                    false
                },
                stop,
                unavailable,
                |def, rows| {
                    if def.scope_id != scope {
                        return Err(LinkError::Forbidden);
                    }
                    let i = source_for(def.series_id).ok_or(LinkError::Unavailable)?;
                    remaining_samples = remaining_samples
                        .checked_sub(rows.len())
                        .ok_or(LinkError::Budget)?;
                    let batch = rows.capacity() * size_of::<TimedSample>();
                    bytes = bytes.checked_sub(batch).ok_or(LinkError::Budget)?;
                    let samples = &mut sources[i].samples;
                    grow(samples, rows.len(), &mut bytes)?;
                    for row in rows {
                        check()?;
                        if row.series_id != def.series_id || !row.origin.is_visible_at(watermark) {
                            return Err(LinkError::Unavailable);
                        }
                        let Some(value) = project(self.bindings[i].resource, def, directory, &row)?
                        else {
                            continue;
                        };
                        let path =
                            placement(&selections[i], grant, row.series_id, row.timestamp_ms)?;
                        verify_uids(path, def)?;
                        samples.push(MetricSample {
                            timestamp_ms: row.timestamp_ms,
                            series_id: row.series_id,
                            origin: row.origin,
                            placement: TimeRange {
                                min_ts: path.from_ms.max(window.min_ts),
                                max_ts: path
                                    .until_ms
                                    .map_or(window.max_ts, |end| (end - 1).min(window.max_ts)),
                            },
                            value,
                        });
                    }
                    bytes += batch;
                    Ok(())
                },
            )?;
        for source in &mut sources {
            source
                .samples
                .sort_unstable_by_key(|p| (p.timestamp_ms, p.series_id));
        }
        check()?;
        Ok(PodMetrics {
            owner: self.owner,
            tablet,
            watermark,
            window,
            pod_uid: grant.pod_uid,
            container: grant.container,
            sources,
        })
    }
}

struct Plan<'a, R, V> {
    ids: Vec<SeriesId>,
    selections: Vec<EntitySelection<'a>>,
    sources: Vec<MetricSource<'a, R, V>>,
    bytes: usize,
}

impl<'a, R: Copy + Eq> Registration<'a, R> {
    fn select<V>(
        &self,
        grant: PodGrant<'_>,
        window: TimeRange,
        budget: MetricBudget,
        directory: &ReplicaSeriesDirectory,
        watermark: ReadWatermark,
        check: impl Fn() -> Result<()>,
    ) -> Result<Plan<'a, R, V>> {
        let mut bytes = budget.max_bytes.min(MetricBudget::MAX.max_bytes) / 2;
        let per_selection = bytes / self.bindings.len();
        let max_series = budget.max_series.min(MetricBudget::MAX.max_series);
        let mut remaining_windows = LinkBudget::MAX.max_links;
        let mut selections = Vec::new();
        let mut sources = Vec::new();
        let mut ids = Vec::new();
        grow(&mut selections, self.bindings.len(), &mut bytes)?;
        grow(&mut sources, self.bindings.len(), &mut bytes)?;
        for binding in self.bindings {
            check()?;
            let mut labels = [("", ""); MAX_FILTERS + 1];
            labels[0] = ("container", grant.container);
            let n = binding.labels.len() + 1;
            labels[1..n].copy_from_slice(binding.labels);
            let selected = self.history.select(
                directory,
                grant.owner.scope,
                watermark,
                None,
                window,
                EntityQuery {
                    entity: Entity::Pod(grant.pod_uid),
                    metric: binding.metric,
                    labels: &labels[..n],
                    max_bytes: per_selection,
                },
            )?;
            check()?;
            if selected.ids().len() > max_series - ids.len() {
                return Err(LinkError::Budget);
            }
            grow(&mut ids, selected.ids().len(), &mut bytes)?;
            ids.extend_from_slice(selected.ids());
            let uncovered = gaps(&selected, grant, window, &mut remaining_windows, &mut bytes)?;
            sources.push(MetricSource {
                resource: binding.resource,
                source_id: binding.source_id,
                metric: binding.metric,
                uncovered,
                samples: Vec::new(),
            });
            selections.push(selected);
        }
        check()?;
        if ids.is_empty() {
            return Err(LinkError::Unknown);
        }
        // Distinct exact metric names guarantee disjoint ID sets.
        ids.sort_unstable();
        Ok(Plan {
            ids,
            selections,
            sources,
            bytes,
        })
    }
}

fn placement<'a>(
    selected: &EntitySelection<'a>,
    grant: PodGrant<'_>,
    id: SeriesId,
    timestamp_ms: i64,
) -> Result<PodPlacement<'a>> {
    let path = selected
        .placement_at(id, timestamp_ms)
        .ok_or(LinkError::Unknown)?;
    if path.owner != grant.owner || path.pod_uid != grant.pod_uid {
        return Err(LinkError::Forbidden);
    }
    Ok(path)
}

// EntityHistory checks the canonical aliases, uid and pod_uid. Additional
// explicit ownership labels may corroborate that placement, never redirect it.
fn verify_uids(path: PodPlacement<'_>, def: &SeriesDef) -> Result<()> {
    for label in &def.canonical_labels {
        let expected = match label.name.as_str() {
            "deployment_uid" => path.deployment_uid,
            "replicaset_uid" | "replica_set_uid" => path.replica_set_uid,
            "node_uid" => path.node_uid,
            "k8s_pod_uid" | "k8s.pod.uid" => path.pod_uid,
            _ => continue,
        };
        if label.value != expected {
            return Err(LinkError::Unknown);
        }
    }
    Ok(())
}

// Collect the union of the selected placement intervals for this binding.
// Replace them with their complement in place, including leading/trailing gaps.
fn gaps(
    selected: &EntitySelection<'_>,
    grant: PodGrant<'_>,
    window: TimeRange,
    remaining: &mut usize,
    bytes: &mut usize,
) -> Result<Vec<TimeRange>> {
    let count = selected
        .ids()
        .iter()
        .map(|&id| selected.windows(id).count())
        .sum();
    *remaining = remaining.checked_sub(count).ok_or(LinkError::Budget)?;
    let mut ranges = Vec::new();
    grow(&mut ranges, count + 1, bytes)?;
    for &id in selected.ids() {
        for range in selected.windows(id) {
            placement(selected, grant, id, range.min_ts)?;
            ranges.push(range);
        }
    }
    ranges.sort_unstable();
    let mut next = Some(window.min_ts);
    let mut out = 0;
    for i in 0..ranges.len() {
        let range = ranges[i];
        let Some(t) = next else { break };
        if t < range.min_ts {
            ranges[out] = TimeRange {
                min_ts: t,
                max_ts: range.min_ts - 1,
            };
            out += 1;
        }
        if t <= range.max_ts {
            next = range.max_ts.checked_add(1);
        }
    }
    ranges.truncate(out);
    if let Some(t) = next.filter(|&t| t <= window.max_ts) {
        ranges.push(TimeRange {
            min_ts: t,
            max_ts: window.max_ts,
        });
    }
    Ok(ranges)
}

// During relocation the old and replacement allocations can both be live.
fn grow<T>(buf: &mut Vec<T>, additional: usize, bytes: &mut usize) -> Result<()> {
    let needed = buf.len().checked_add(additional).ok_or(LinkError::Budget)?;
    if needed <= buf.capacity() {
        return Ok(());
    }
    if needed > *bytes / size_of::<T>() {
        return Err(LinkError::Budget);
    }
    let old = buf.capacity();
    buf.try_reserve_exact(additional)
        .map_err(|_| LinkError::Budget)?;
    *bytes = bytes
        .checked_sub(buf.capacity() * size_of::<T>())
        .ok_or(LinkError::Budget)?
        + old * size_of::<T>();
    Ok(())
}
