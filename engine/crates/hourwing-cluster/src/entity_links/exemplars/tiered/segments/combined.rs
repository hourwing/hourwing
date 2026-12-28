// SPDX-License-Identifier: Apache-2.0
//! One Pod, one committed cut and independent sample and trace policies.

pub mod revalidate;

use super::super::{batch::combined::TieredCombinedBatch, Evidence, PartObjects};
use super::{
    gaps, AuthorizedPool, Clock, ColdWindowSource, DataLinkBinding, EntityScope, ExemplarBudget,
    ExemplarGrant, ExemplarLinks, L1Window, LinkError, RealFs, Result, SeriesId, SharedPoolLock,
    TieredExemplarBudget, TimeRange, MAX_PLACEMENTS,
};
use hourwing_tablet_contract::{ReadWatermark, TabletId};
use hourwing_tablet_store::store_pool::cold_index::window::{
    batch::MAX_BATCH_SERIES, entity::ColdPodRequest,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::mem::size_of;
use std::ops::Range;
use std::time::Instant;

/// Host-issued policies for one registered ID. Each list is independently
/// sorted, disjoint and bounded to 1024 grants. One grant may cover several
/// placements. Two adjacent grants cannot jointly authorize one placement.
#[derive(Default)]
pub struct CombinedSegmentGrants<'g> {
    pub samples: Vec<ColdPodRequest<'g>>,
    pub exemplars: Vec<ExemplarGrant<'g>>,
}

struct Column<'a, 's, 'g> {
    bound: &'a ExemplarLinks<'s>,
    policy: &'a CombinedSegmentGrants<'g>,
    identity: ExemplarGrant<'g>,
    links_left: usize,
}

#[derive(Debug, PartialEq)]
pub struct TieredCombinedSegments<'g> {
    pub owner: EntityScope<'g>,
    pub pod_uid: &'g str,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub window: TimeRange,
    pub manifest_seq: u64,
    pub directory_reset_gen: u64,
    batches: Vec<TieredCombinedBatch<'g>>,
}

impl<'g> TieredCombinedSegments<'g> {
    /// In time order, including empty placements. Use the original batch's
    /// `sources()` to visit every registered ID in request order.
    pub fn segments(&self) -> impl ExactSizeIterator<Item = (TimeRange, &TieredCombinedBatch<'g>)> {
        self.batches.iter().map(|b| (b.exemplars().window, b))
    }

    /// Absence of evidence for this UID, including reuse by any other UID.
    pub fn unconfirmed_ranges(&self) -> impl Iterator<Item = TimeRange> + use<'g, '_> {
        gaps(self.window, self.segments().map(|(range, _)| range))
    }
}

impl<'g> CombinedSegmentGrants<'g> {
    fn validate(
        &self,
        bound: &ExemplarLinks<'_>,
        pod_uid: &str,
        window: L1Window,
    ) -> Result<ExemplarGrant<'g>> {
        if self.samples.len().max(self.exemplars.len()) > MAX_PLACEMENTS {
            return Err(LinkError::Budget);
        }
        if self.samples.is_empty() {
            return Err(LinkError::Forbidden);
        }
        let mut last = None;
        for sample in &self.samples {
            let w = sample.window;
            if sample.owner != bound.owner
                || sample.pod_uid != pod_uid
                || sample.metric != bound.metric
                || w.tablet_id != window.tablet_id
                || w.scope_id != window.scope_id
                || w.watermark != window.watermark
                || w.range.min_ts > w.range.max_ts
                || last.is_some_and(|end| end >= w.range.min_ts)
            {
                return Err(LinkError::Forbidden);
            }
            last = Some(w.range.max_ts);
        }
        last = None;
        for &grant in &self.exemplars {
            if grant.pod_uid != pod_uid || last.is_some_and(|end| end >= grant.window.min_ts) {
                return Err(LinkError::Forbidden);
            }
            bound.validate_grant(
                grant,
                L1Window {
                    range: grant.window,
                    ..window
                },
            )?;
            last = Some(grant.window.max_ts);
        }
        // Only use this registration's identity to resolve history. No
        // interval is authorized until both lookups in for_range succeed.
        self.exemplars.first().copied().ok_or(LinkError::Forbidden)
    }

    fn for_range(&self, range: TimeRange) -> Result<(ColdPodRequest<'g>, ExemplarGrant<'g>)> {
        let i = self
            .samples
            .partition_point(|g| g.window.range.max_ts < range.min_ts);
        let j = self
            .exemplars
            .partition_point(|g| g.window.max_ts < range.min_ts);
        let mut sample = *self.samples.get(i).ok_or(LinkError::Forbidden)?;
        let trace = *self.exemplars.get(j).ok_or(LinkError::Forbidden)?;
        if !sample.window.range.contains_range(range) || !trace.window.contains_range(range) {
            return Err(LinkError::Forbidden);
        }
        // The single-interval reader requires an exact sample window.
        sample.window.range = range;
        Ok((sample, trace))
    }
}

fn identity_bytes(auth: ExemplarGrant<'_>) -> usize {
    auth.owner.namespace.len() + auth.owner.cluster.map_or(0, str::len) + auth.pod_uid.len()
}

impl TieredExemplarBudget {
    fn reserve_batches<'g>(
        &mut self,
        auth: ExemplarGrant<'g>,
        count: usize,
    ) -> Result<Vec<TieredCombinedBatch<'g>>> {
        self.split_scans(count)?;
        // The public single-placement reader owns its index and private
        // output buffers. Charge a build and an output share for every call.
        self.index.max_catalog_parts /= count;
        self.index.max_index_bytes /= count;
        let bytes = self
            .links
            .max_output_bytes
            .min(ExemplarBudget::MAX.max_output_bytes)
            .checked_sub(size_of::<TieredCombinedSegments<'_>>() + identity_bytes(auth))
            .ok_or(LinkError::Budget)?;
        let header = size_of::<TieredCombinedBatch<'_>>();
        let mut batches = Vec::new();
        if count > bytes / header || batches.try_reserve_exact(count).is_err() {
            return Err(LinkError::Budget);
        }
        // Each batch already charges its own inline header, including the
        // empty case. Only spare slots need a separate charge here.
        self.links.max_output_bytes = bytes
            .checked_sub((batches.capacity() - count) * header)
            .ok_or(LinkError::Budget)?
            / count;
        Ok(batches)
    }
}

impl ExemplarLinks<'_> {
    /// Read 1–16 distinct registrations of one Pod on the same trusted
    /// history and trace target. Supply a separate policy pair per ID.
    /// Resolve all placements in the original window before any archive I/O.
    /// Reject different placement sets, partial grants and unknown bindings.
    ///
    /// Use the same host-selected source as [Self::read_tiered_batch_combined_with_objects],
    /// e.g. a zero-cache DirectoryObjects tier with an empty projection.
    /// Each placement shares a single archive union across both columns and
    /// all IDs. Repeated objects in different placements are charged again.
    /// Index, scan, payload and output storage are divided evenly, so skew
    /// can cause conservative rejection. Backfill bytes, returned links,
    /// per-registration limits and the deadline span the entire request.
    /// For deferred delivery, opt in at issue time via
    /// [revalidate::TieredCombinedHost::read_candidates].
    pub fn read_tiered_segments_combined<'g, C: Clock, S: PartObjects>(
        registrations: &[&Self],
        pod_uid: &str,
        grants: &BTreeMap<SeriesId, CombinedSegmentGrants<'g>>,
        pool: &impl SharedPoolLock<RealFs, C>,
        window: L1Window,
        source: ColdWindowSource<'_, S>,
        budget: TieredExemplarBudget,
    ) -> Result<TieredCombinedSegments<'g>> {
        CombinedRead {
            pool,
            source,
            issued: None,
            start: Instant::now(),
        }
        .read::<C, _>(registrations, pod_uid, grants, window, budget, Ok)
        .map(|(_, segments)| segments)
    }
}

struct CombinedRead<'a, L, S> {
    pool: &'a L,
    source: ColdWindowSource<'a, S>,
    issued: Option<&'a Evidence>,
    start: Instant,
}

impl<L, S: PartObjects> CombinedRead<'_, L, S> {
    fn read<'g, C: Clock, T>(
        self,
        registrations: &[&ExemplarLinks<'_>],
        pod_uid: &str,
        grants: &BTreeMap<SeriesId, CombinedSegmentGrants<'g>>,
        window: L1Window,
        mut budget: TieredExemplarBudget,
        finish: impl FnOnce(TieredCombinedSegments<'g>) -> Result<T>,
    ) -> Result<(Evidence, T)>
    where
        L: SharedPoolLock<RealFs, C>,
    {
        let Self {
            pool,
            source,
            issued,
            start,
        } = self;
        let timeout = budget.links.timeout.min(ExemplarBudget::MAX.timeout);
        let time_left = || {
            timeout
                .checked_sub(start.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or(LinkError::Budget)
        };
        let check = || time_left().map(|_| ());
        let &first = registrations.first().ok_or(LinkError::InvalidInput)?;
        if registrations.len() > MAX_BATCH_SERIES {
            return Err(LinkError::Budget);
        }
        if window.range.min_ts > window.range.max_ts {
            return Err(LinkError::InvalidInput);
        }
        let mut columns = Vec::with_capacity(registrations.len());
        for (i, &bound) in registrations.iter().enumerate() {
            check()?;
            let id = bound.series.series_id;
            if registrations[..i].iter().any(|b| b.series.series_id == id) {
                return Err(LinkError::InvalidInput);
            }
            if bound.owner != first.owner || !std::ptr::eq(bound.history, first.history) {
                return Err(LinkError::Forbidden);
            }
            let policy = grants.get(&id).ok_or(LinkError::Forbidden)?;
            let identity = policy.validate(bound, pod_uid, window)?;
            columns.push(Column {
                bound,
                policy,
                identity,
                links_left: bound.limit,
            });
        }
        let auth = columns[0].identity;
        budget.admit(auth, window, first.limit)?;
        let (before, directory) = {
            let guard = pool.lock_exclusive();
            check()?;
            first.snapshot(&guard, window)?
        };
        if issued.is_some_and(|old| !old.unchanged(&before)) {
            return Err(LinkError::Unavailable);
        }
        // One selection at a time. EntityHistory enforces non-overlapping
        // paths per UID, so equal clipped windows on this same history imply
        // the same paths. The batch reader also compares the exact paths.
        let mut covered = None;
        for column in &columns {
            check()?;
            let selected =
                column
                    .bound
                    .select(&directory, window.watermark, pod_uid, window.range)?;
            let ranges = column.bound.placements(
                &selected,
                column.identity,
                window.range,
                budget.links.max_output_bytes,
                check,
            )?;
            for &range in &ranges {
                column.policy.for_range(range)?;
            }
            if let Some(prior) = &covered {
                if prior != &ranges {
                    return Err(LinkError::Unknown);
                }
            } else {
                covered = Some(ranges);
            }
        }
        drop(directory);
        let covered = covered.ok_or(LinkError::Unknown)?;
        let mut batches = budget.reserve_batches(auth, covered.len())?;
        let mut links_left = budget.links.max_links.min(ExemplarBudget::MAX.max_links);
        let lock = || {
            check()?;
            let guard = pool.lock_exclusive();
            check()?;
            let (current, _) = first.snapshot(&guard, window)?;
            if !before.unchanged(&current) {
                return Err(LinkError::Unavailable);
            }
            check()?;
            Ok(guard)
        };
        for range in covered {
            let mut samples = BTreeMap::new();
            let mut traces = Vec::with_capacity(columns.len());
            for column in &columns {
                let (sample, trace) = column.policy.for_range(range)?;
                samples.insert(trace.series_id, sample);
                traces.push((column.bound, trace));
            }
            if links_left == 0 {
                // Admission requires a positive count even to prove an empty
                // tail. Leave only the fixed header and source slots charged
                // by TieredExemplarBatch::reserve, giving record zero slots.
                let empty = size_of::<TieredCombinedBatch<'_>>()
                    + identity_bytes(auth)
                    + columns.len() * size_of::<(SeriesId, DataLinkBinding, Range<usize>)>();
                budget.links.max_output_bytes = budget.links.max_output_bytes.min(empty);
            } else {
                budget.links.max_links = links_left;
            }
            // Hand the exact checked guard to the inner snapshot. Its pins
            // and rechecks cover the full interval through the last GET.
            let guard = lock()?;
            budget.links.timeout = time_left()?;
            let batch = ExemplarLinks::read_tiered_batch_combined_with_objects(
                &traces,
                &samples,
                &AuthorizedPool::<C, _> {
                    pool,
                    first: Cell::new(Some(guard)),
                },
                L1Window { range, ..window },
                ColdWindowSource {
                    local_root: source.local_root,
                    tier: source.tier,
                    receipts: source.receipts,
                },
                budget,
            )?;
            check()?;
            budget.limits.max_backfill_bytes = budget
                .limits
                .max_backfill_bytes
                .checked_sub(batch.l1.backfill_bytes)
                .ok_or(LinkError::Budget)?;
            for (column, (_, _, _, links)) in columns.iter_mut().zip(batch.sources()) {
                column.links_left = column
                    .links_left
                    .checked_sub(links.len())
                    .ok_or(LinkError::Budget)?;
                links_left = links_left
                    .checked_sub(links.len())
                    .ok_or(LinkError::Budget)?;
            }
            batches.push(batch);
        }
        check()?;
        let result = finish(TieredCombinedSegments {
            owner: auth.owner,
            pod_uid: auth.pod_uid,
            tablet: auth.tablet,
            watermark: window.watermark,
            window: window.range,
            manifest_seq: before.manifest,
            directory_reset_gen: before.reset,
            batches,
        })?;
        // Include any intersection in the deadline and the last check of
        // the actual pool, even if the final placement was completely empty.
        let _guard = lock()?;
        Ok((before, result))
    }
}
