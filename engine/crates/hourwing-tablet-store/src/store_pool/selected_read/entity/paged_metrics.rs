// SPDX-License-Identifier: Apache-2.0
//! Explicit local reads over one committed cut and one in-memory history.

use super::SelectedReadView;
use crate::PersistentTabletPool;
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityPageStats, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, ContractError, Histogram, HistogramCounts, ReadWatermark, SampleValue, SeriesDef,
    TabletId, TabletRole, TimeRange, TimedSample,
};
use std::collections::BTreeSet;
use std::mem::size_of;

type Result<T> = std::result::Result<T, EntityError>;

/// The pool stays immutably borrowed for the entire logical snapshot.
#[must_use]
pub struct PagedEntityRead<'p, F: Fs, C: Clock> {
    pool: &'p PersistentTabletPool<F, C>,
    tablet: TabletId,
    view: SelectedReadView<F>,
    window: TimeRange,
    history: EntityHistory,
    pages: EntityPageStats,
    max_bytes: usize,
}

/// One raw LWW winner. The physical SeriesId, timestamps, value and origin
/// are in `sample`. Placement keeps its original half-open validity interval.
#[derive(Debug, PartialEq)]
pub struct EntityMetricPoint<'a> {
    pub metric: &'a str,
    pub placement: PodPlacement<'a>,
    pub sample: TimedSample,
}

/// Confirmed points in (metric, SeriesId, timestamp) order. The metric list
/// includes empty reads. Absence is neither a zero nor proof of history coverage.
#[derive(Debug, PartialEq)]
pub struct PagedMetricPoints<'a> {
    pub window: TimeRange,
    pub watermark: ReadWatermark,
    pub pages: EntityPageStats,
    pub metrics: Vec<&'a str>,
    pub points: Vec<EntityMetricPoint<'a>>,
    /// Cumulative admission charge, excluding transient build workspace.
    pub charged_bytes: usize,
}

impl<F: Fs> SelectedReadView<F> {
    /// Bind one selected window to the caller's authorized owner, exact
    /// (tablet, current committed watermark) and authoritative placement batches.
    /// Reject a clamped, stale or foreign pin even if a reopened directory
    /// happens to assign the same numeric IDs.
    ///
    /// All string and interval pages remain resident. Nothing is persisted or
    /// evicted. After reopening, pin a new view and rebuild from the source
    /// batches. The history build peak and each complete read must fit max_bytes.
    pub fn paged_entity_metrics<'p, C: Clock>(
        self,
        pool: &'p PersistentTabletPool<F, C>,
        expected: (TabletId, ReadWatermark),
        owner: EntityScope<'_>,
        batches: &[&[PodPlacement<'_>]],
        page_bytes: usize,
        max_bytes: usize,
    ) -> Result<PagedEntityRead<'p, F, C>> {
        let window = self.entity_window()?;
        let (tablet, cut) = expected;
        if owner.scope != self.scope {
            return Err(EntityError::ScopeMismatch);
        }
        if pool.is_poisoned() {
            return Err(EntityError::Storage(ContractError::StorageIo(
                "paged entity read on a poisoned store".into(),
            )));
        }
        let fence = pool
            .tablet_fence_state(tablet)
            .map_err(EntityError::Storage)?;
        let coverage = pool.tablet_coverage(tablet).map_err(EntityError::Storage)?;
        let (directory, _) = pool
            .tablet_directory_with_gen(tablet)
            .map_err(EntityError::Storage)?;
        if window.min_ts > window.max_ts
            || self.watermark != cut
            || !std::ptr::eq(self.directory.as_ref(), directory)
            || !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary)
            || fence.installed_epoch != cut.epoch
            || fence.fenced_epoch != cut.epoch
            || fence.committed_seq != cut.committed_seq
            || fence.durable_seq < cut.committed_seq
            || coverage.epoch != cut.epoch
            || coverage.committed_seq != cut.committed_seq
        {
            return Err(EntityError::InvalidInput);
        }
        coverage
            .require_local_query_complete(cut.committed_seq, window)
            .map_err(EntityError::Storage)?;
        let history = EntityHistory::build_paged(owner, batches, page_bytes, max_bytes)?;
        let pages = history.page_stats().ok_or(EntityError::InvalidInput)?;
        Ok(PagedEntityRead {
            pool,
            tablet,
            view: self,
            window,
            history,
            pages,
            max_bytes,
        })
    }
}

impl<F: Fs, C: Clock> PagedEntityRead<'_, F, C> {
    /// One atomic local request. Supply distinct exact names and the caller's
    /// grants for this entity. Any failure discards all preceding metrics.
    ///
    /// Charge the resident history, metric list and text, full max_points
    /// buffer, one bitmap, *every* scan's ID and window allowance, and retained
    /// histogram allocations (even shared ones) against the same max_bytes.
    /// The pinned store, caches, staging indexes, page decoding and per-series
    /// LWW buffers before the callback are outside this limit, as are caller
    /// inputs, allocator metadata and stacks. This is not a bound on RSS.
    pub fn read<'a>(
        &'a self,
        entity: Entity<&'a str>,
        names: &[&'a str],
        authorized_metrics: &BTreeSet<&str>,
        authorized_nodes: &BTreeSet<&str>,
        max_metrics: usize,
        max_points: usize,
    ) -> Result<PagedMetricPoints<'a>> {
        let key = match entity {
            Entity::Deployment(s)
            | Entity::ReplicaSet(s)
            | Entity::Pod(s)
            | Entity::Node(s)
            | Entity::PodName(s)
            | Entity::Instance(s) => s,
        };
        if key.is_empty() || names.is_empty() {
            return Err(EntityError::InvalidInput);
        }
        if names.len() > max_metrics || max_points == 0 {
            return Err(EntityError::Budget);
        }
        if authorized_nodes.is_empty()
            || matches!(entity, Entity::Node(uid) if !authorized_nodes.contains(uid))
        {
            return Err(EntityError::ScopeMismatch);
        }
        let mut bytes = self.max_bytes;
        charge(&mut bytes, self.pages.retained_bytes)?;
        charge(&mut bytes, size_of::<PagedMetricPoints<'_>>())?;
        let mut metrics = reserve(names.len(), &mut bytes)?;
        for &name in names {
            if name.is_empty() {
                return Err(EntityError::InvalidInput);
            }
            charge(&mut bytes, name.len())?;
            if !authorized_metrics.contains(name) {
                return Err(EntityError::ScopeMismatch);
            }
            metrics.push(name);
        }
        metrics.sort_unstable();
        if metrics.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(EntityError::InvalidInput);
        }

        let mut points = reserve(max_points, &mut bytes)?;
        let bitmap = self.view.entity_bitmap(&self.history, entity, bytes)?;
        let retained = bitmap.retained_bytes();
        let read_bytes = bitmap.read_bytes();
        charge(&mut bytes, retained)?;
        let scans = (read_bytes - retained)
            .checked_mul(metrics.len())
            .ok_or(EntityError::Budget)?;
        charge(&mut bytes, scans)?;

        // visit_entity_bitmap consumes a pin. Each pin is taken from the
        // same immutable pool and checked against the original bitmap's
        // directory identity, scope, watermark, window and entity.
        for &metric in &metrics {
            let query = EntityQuery {
                entity,
                metric,
                labels: &[],
                max_bytes: read_bytes,
            };
            let pin = self
                .pool
                .open_selected_read_view(
                    self.tablet,
                    self.view.scope,
                    self.view.watermark,
                    &[self.window],
                )
                .map_err(EntityError::Storage)?;
            pin.visit_entity_bitmap(&bitmap, query, |placement, def, sample| {
                if !authorized_nodes.contains(placement.node_uid) {
                    return Err(EntityError::ScopeMismatch);
                }
                check_identity(placement, def)?;
                if points.len() == max_points {
                    return Err(EntityError::Budget);
                }
                if let SampleValue::Histogram(histogram) = &sample.value {
                    charge_histogram(&mut bytes, histogram)?;
                }
                points.push(EntityMetricPoint {
                    metric,
                    placement,
                    sample,
                });
                Ok(())
            })?;
        }
        Ok(PagedMetricPoints {
            window: self.window,
            watermark: self.view.watermark,
            pages: self.pages,
            metrics,
            points,
            charged_bytes: self.max_bytes - bytes,
        })
    }
}

// The bitmap checks the Pod UID and scoped aliases. Corroborate any
// additional explicit ownership labels before retaining a point.
fn check_identity(placement: PodPlacement<'_>, def: &SeriesDef) -> Result<()> {
    for label in &def.canonical_labels {
        let uid = match label.name.as_str() {
            "deployment_uid" => placement.deployment_uid,
            "replicaset_uid" | "replica_set_uid" => placement.replica_set_uid,
            "node_uid" => placement.node_uid,
            _ => continue,
        };
        if label.value != uid {
            return Err(EntityError::AmbiguousHistory);
        }
    }
    Ok(())
}

fn charge(bytes: &mut usize, amount: usize) -> Result<()> {
    *bytes = bytes.checked_sub(amount).ok_or(EntityError::Budget)?;
    Ok(())
}

fn reserve<T>(count: usize, bytes: &mut usize) -> Result<Vec<T>> {
    let cost = count
        .checked_mul(size_of::<T>())
        .ok_or(EntityError::Budget)?;
    charge(bytes, cost)?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| EntityError::Budget)?;
    if values.capacity() > count {
        return Err(EntityError::Budget);
    }
    Ok(values)
}

fn charge_histogram(bytes: &mut usize, histogram: &Histogram) -> Result<()> {
    // Arc header and the complete heap capacities behind the value.
    charge(bytes, size_of::<([usize; 2], Histogram)>())?;
    fn buffer<T>(bytes: &mut usize, values: &Vec<T>) -> Result<()> {
        charge(bytes, values.capacity() * size_of::<T>())
    }
    buffer(bytes, &histogram.positive_spans)?;
    buffer(bytes, &histogram.negative_spans)?;
    buffer(bytes, &histogram.custom_values)?;
    match &histogram.counts {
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
