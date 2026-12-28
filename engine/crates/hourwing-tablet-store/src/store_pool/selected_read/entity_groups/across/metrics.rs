// SPDX-License-Identifier: Apache-2.0
//! Exact, unaggregated metric reads for one deployment in one local pool.

use super::{reserve, LocalEntityWindow, Result, TabletDayRead};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityPageStats, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, Histogram, HistogramCounts, ReadWatermark, SampleValue, ScopeGroupId, SeriesDef,
    TabletId, TimeRange, TimedSample,
};
use std::collections::BTreeSet;
use std::mem::size_of;
use std::ops::Range;

/// One authorized, immutable paged history. Points borrow the original
/// placement intervals and interned strings from this handle.
#[must_use]
pub struct PagedDeploymentWindow<'p, F: Fs, C: Clock> {
    source: LocalEntityWindow<'p, F, C>,
    owner: EntityScope<'p>,
    deployment_uid: &'p str,
    history: EntityHistory,
    max_bytes: usize,
}

/// The reader has resolved LWW only inside this tablet. Keep the physical
/// series ID, origin, timestamp, start timestamp and typed value intact.
#[derive(Debug, PartialEq)]
pub struct TabletMetricPoint<'a> {
    pub tablet_id: TabletId,
    pub watermark: ReadWatermark,
    pub metric: &'a str,
    pub placement: PodPlacement<'a>,
    pub sample: TimedSample,
}

/// One completed scan. `read_index` selects the tablet/day in `reads`.
/// An empty range in `points` means no confirmed contribution.
#[derive(Debug, PartialEq)]
pub struct MetricScan<'a> {
    pub read_index: usize,
    pub metric: &'a str,
    pub points: Range<usize>,
}

/// Positive evidence from the supplied routes only. No common snapshot or
/// claim of complete routing/history is implied by the individual cuts.
#[derive(Debug, PartialEq)]
pub struct AcrossMetricPoints<'a> {
    pub owner: EntityScope<'a>,
    pub deployment_uid: &'a str,
    pub scope_group: ScopeGroupId,
    pub requested_window: TimeRange,
    pub pages: EntityPageStats,
    pub metrics: Vec<&'a str>,
    /// UTC day then tablet ID, including completely empty days.
    pub reads: Vec<TabletDayRead>,
    /// One entry per (read, metric) in that order, including empty metrics.
    pub scans: Vec<MetricScan<'a>>,
    /// Scan order, then ascending (SeriesId, timestamp_ms) within each scan.
    pub points: Vec<TabletMetricPoint<'a>>,
    /// Cumulative admission charge excluding transient build workspace.
    pub charged_bytes: usize,
}

impl<'p, F: Fs, C: Clock> LocalEntityWindow<'p, F, C> {
    /// Bind authoritative placement batches once, across all tablet days.
    /// Authorize every node of this deployment intersecting the request,
    /// even if it ultimately has no matching samples. Other deployments and
    /// disjoint intervals do not require a node grant.
    pub fn paged_deployment_metrics_across(
        self,
        owner: EntityScope<'p>,
        deployment_uid: &'p str,
        batches: &[&[PodPlacement<'_>]],
        authorized_nodes: &BTreeSet<&str>,
        page_bytes: usize,
        max_bytes: usize,
    ) -> Result<PagedDeploymentWindow<'p, F, C>> {
        if owner.scope != self.scope || authorized_nodes.is_empty() {
            return Err(EntityError::ScopeMismatch);
        }
        if deployment_uid.is_empty() || self.window.min_ts > self.window.max_ts {
            return Err(EntityError::InvalidInput);
        }
        self.check_live()?;
        let history = EntityHistory::build_paged(owner, batches, page_bytes, max_bytes)?;
        for path in batches.iter().copied().flatten() {
            if path.deployment_uid == deployment_uid
                && path.from_ms <= self.window.max_ts
                && path.until_ms.is_none_or(|end| end > self.window.min_ts)
                && !authorized_nodes.contains(path.node_uid)
            {
                return Err(EntityError::ScopeMismatch);
            }
        }
        Ok(PagedDeploymentWindow {
            source: self,
            owner,
            deployment_uid,
            history,
            max_bytes,
        })
    }
}

impl<F: Fs, C: Clock> PagedDeploymentWindow<'_, F, C> {
    /// Require each tablet's current committed cut. Reject the entire batch
    /// on any error, including an ungranted name with no series. No zeroes,
    /// time alignment, cross-tablet deduplication or numeric conversions.
    ///
    /// max_views bounds tablet days, max_metrics bounds scans per day and
    /// max_points is shared by all scans. The history build peak must fit
    /// max_bytes separately. Charge the resident history, output, receipts,
    /// every bitmap and each scan's ID/window scratch cumulatively. Each
    /// bitmap build must fit the remaining allowance. Storage pins, staging,
    /// page decoding, pre-callback LWW buffers and caller inputs are separate.
    pub fn read<'a>(
        &'a self,
        names: &[&'a str],
        authorized_metrics: &BTreeSet<&str>,
        max_metrics: usize,
        max_points: usize,
    ) -> Result<AcrossMetricPoints<'a>> {
        if names.is_empty() {
            return Err(EntityError::InvalidInput);
        }
        if names.len() > max_metrics || max_points == 0 {
            return Err(EntityError::Budget);
        }
        let source = &self.source;
        source.check_live()?;
        let pages = self.history.page_stats().ok_or(EntityError::InvalidInput)?;
        let mut bytes = self.max_bytes;
        charge(&mut bytes, pages.retained_bytes)?;
        charge(&mut bytes, size_of::<AcrossMetricPoints<'_>>())?;
        charge(&mut bytes, self.deployment_uid.len())?;
        let mut metrics = reserve(names.len(), &mut bytes)?;
        for &name in names {
            if name.is_empty() {
                return Err(EntityError::InvalidInput);
            }
            if !authorized_metrics.contains(name) {
                return Err(EntityError::ScopeMismatch);
            }
            charge(&mut bytes, name.len())?;
            metrics.push(name);
        }
        metrics.sort_unstable();
        if metrics.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(EntityError::InvalidInput);
        }

        let mut reads = source.plan(&mut bytes)?;
        // The shared plan also permits historical cuts for aggregation.
        // Here only the exact live cut is admissible, even for empty days.
        for &(id, _, cut) in source.expected {
            let fence = source
                .pool
                .tablet_fence_state(id)
                .map_err(EntityError::Storage)?;
            if fence.committed_seq != cut.committed_seq {
                return Err(EntityError::InvalidInput);
            }
        }
        let count = reads
            .len()
            .checked_mul(metrics.len())
            .ok_or(EntityError::Budget)?;
        let mut scans = reserve(count, &mut bytes)?;
        let mut points = reserve(max_points, &mut bytes)?;
        let entity = Entity::Deployment(self.deployment_uid);
        for (read_index, day) in reads.iter_mut().enumerate() {
            let pin = || {
                source
                    .pool
                    .open_selected_read_view(
                        day.tablet_id,
                        source.scope,
                        day.watermark,
                        &[day.window],
                    )
                    .map_err(EntityError::Storage)
            };
            let view = pin()?;
            let bitmap = view.entity_bitmap(&self.history, entity, bytes)?;
            let retained = bitmap.retained_bytes();
            let read_bytes = bitmap.read_bytes();
            charge(&mut bytes, retained)?;
            let scratch = (read_bytes - retained)
                .checked_mul(metrics.len())
                .ok_or(EntityError::Budget)?;
            charge(&mut bytes, scratch)?;

            // A visit consumes its pin. Reuse the building pin for the first
            // metric. The bitmap validates each subsequent pin's identity.
            let mut first = Some(view);
            let start = points.len();
            for &metric in &metrics {
                let view = match first.take() {
                    Some(view) => view,
                    None => pin()?,
                };
                let query = EntityQuery {
                    entity,
                    metric,
                    labels: &[],
                    max_bytes: read_bytes,
                };
                let begin = points.len();
                view.visit_entity_bitmap(&bitmap, query, |placement, def, sample| {
                    self.check_witness(day, placement, def, &sample)?;
                    if points.len() == max_points {
                        return Err(EntityError::Budget);
                    }
                    if let SampleValue::Histogram(h) = &sample.value {
                        charge_histogram(&mut bytes, h)?;
                    }
                    points.push(TabletMetricPoint {
                        tablet_id: day.tablet_id,
                        watermark: day.watermark,
                        metric,
                        placement,
                        sample,
                    });
                    Ok(())
                })?;
                scans.push(MetricScan {
                    read_index,
                    metric,
                    points: begin..points.len(),
                });
            }
            day.has_confirmed_samples = points.len() != start;
        }
        source.check_live()?;
        Ok(AcrossMetricPoints {
            owner: self.owner,
            deployment_uid: self.deployment_uid,
            scope_group: source.scope_group,
            requested_window: source.window,
            pages,
            metrics,
            reads,
            scans,
            points,
            charged_bytes: self.max_bytes - bytes,
        })
    }

    fn check_witness(
        &self,
        day: &TabletDayRead,
        path: PodPlacement<'_>,
        def: &SeriesDef,
        sample: &TimedSample,
    ) -> Result<()> {
        if def.scope_id != self.source.scope
            || path.owner != self.owner
            || path.deployment_uid != self.deployment_uid
        {
            return Err(EntityError::ScopeMismatch);
        }
        if sample.series_id != def.series_id
            || !day.slots.contains(sample.series_id.slot())
            || !sample.origin.is_visible_at(day.watermark)
            || !(day.window.min_ts..=day.window.max_ts).contains(&sample.timestamp_ms)
        {
            return Err(EntityError::InvalidInput);
        }
        // The bitmap has already verified the scoped aliases and Pod UID.
        // Explicit labels on the remaining edges must agree with the path.
        for label in &def.canonical_labels {
            let conflict = match label.name.as_str() {
                "deployment_uid" => label.value != self.deployment_uid,
                "replicaset_uid" | "replica_set_uid" => label.value != path.replica_set_uid,
                "node_uid" => label.value != path.node_uid,
                _ => false,
            };
            if conflict {
                return Err(EntityError::AmbiguousHistory);
            }
        }
        Ok(())
    }
}

fn charge(bytes: &mut usize, amount: usize) -> Result<()> {
    *bytes = bytes.checked_sub(amount).ok_or(EntityError::Budget)?;
    Ok(())
}

// Every retained Arc pays for both reference counters and all backing
// capacities, even if several points happen to share an allocation.
fn charge_histogram(bytes: &mut usize, h: &Histogram) -> Result<()> {
    fn buffer<T>(bytes: &mut usize, values: &Vec<T>) -> Result<()> {
        charge(bytes, values.capacity() * size_of::<T>())
    }
    charge(bytes, size_of::<([usize; 2], Histogram)>())?;
    buffer(bytes, &h.positive_spans)?;
    buffer(bytes, &h.negative_spans)?;
    buffer(bytes, &h.custom_values)?;
    match &h.counts {
        HistogramCounts::Integer {
            positive_deltas,
            negative_deltas,
            ..
        } => {
            buffer(bytes, positive_deltas)?;
            buffer(bytes, negative_deltas)
        }
        HistogramCounts::Float {
            positive_counts,
            negative_counts,
            ..
        } => {
            buffer(bytes, positive_counts)?;
            buffer(bytes, negative_counts)
        }
    }
}
