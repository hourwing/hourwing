// SPDX-License-Identifier: Apache-2.0
//! Explicit, local sample reads. Single-series and batch readers share the
//! same tablet pin, hot decoder and ordering rules. Only the cold reader
//! supplies L1 results.

mod batch;
mod pod;

use super::{staged_in, SelectedReadView};
use crate::codec::upsert_lww;
use crate::l1_part::{
    cold::PartObjects,
    tiered_read::{L1Window, L1WindowReader, WindowLimits},
};
use crate::part_pages::{PageBuffers, PartPagesCache};
use crate::store_pool::cold_index::{
    window::{ColdWindowAccess, ColdWindowError, ColdWindowSource},
    ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget,
};
use crate::{l0_part_filename, PersistentTabletPool, SharedPoolLock, WindowQueryError};
use hourwing_faultfs::{File, Fs, Open, RealFs};
use hourwing_tablet_contract::{
    Clock, ContractError, Histogram, HistogramCounts, L0ScopeSection, ReadWatermark, SampleValue,
    SeriesId, SingleScopePartMeta, TabletRole, TabletSeq, TimedSample,
};
use std::collections::BTreeMap;
use std::mem::size_of;
use std::path::PathBuf;
use std::sync::Arc;

type Result<T> = std::result::Result<T, ColdWindowError>;

/// Only samples of the requested ID. Counts for L0 and staging precede LWW.
#[derive(Debug, PartialEq)]
pub struct TieredSeriesSamples {
    pub series_id: SeriesId,
    pub watermark: ReadWatermark,
    pub samples: Vec<TimedSample>,
    pub staging_rows: usize,
    pub l0_parts: usize,
    pub l0_pages: usize,
    pub l1: ColdWindowAccess,
}

#[derive(PartialEq)]
struct Version {
    role: TabletRole,
    committed: TabletSeq,
    durable: TabletSeq,
    directory_generation: u64,
}

impl Version {
    fn read<C: Clock>(pool: &PersistentTabletPool<RealFs, C>, request: L1Window) -> Result<Self> {
        let tablet = request.tablet_id;
        let fence = pool.tablet_fence_state(tablet)?;
        let coverage = pool.tablet_coverage(tablet)?;
        let cut = request.watermark;
        if pool.is_poisoned()
            || !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary)
            || fence.donor_clamp.is_some()
            || fence.installed_epoch != cut.epoch
            || fence.fenced_epoch != cut.epoch
            || fence.committed_seq < cut.committed_seq
            || fence.durable_seq < fence.committed_seq
            || coverage.epoch != cut.epoch
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        coverage.require_local_query_complete(cut.committed_seq, request.range)?;
        Ok(Self {
            role: fence.role,
            committed: fence.committed_seq,
            durable: fence.durable_seq,
            directory_generation: pool.tablet_directory_reset_gen(tablet)?,
        })
    }
}

struct SamplePin {
    root: PathBuf,
    version: Version,
    // Also pins the trusted L1 originals through receipt verification.
    view: SelectedReadView<RealFs>,
}

struct Snapshot {
    pin: SamplePin,
    catalog: Vec<SingleScopePartMeta>,
    access: ColdWindowAccess,
}

impl ColdL1Index {
    /// Opt in with a sample index built for this exact authorized tablet,
    /// scope and cut. Historical sequences within the installed epoch are
    /// allowed. A concurrent publication invalidating the pin requires retry.
    /// Floats (including stale markers) and native histograms retain their
    /// original values, start times and origins. Exemplars are not returned.
    ///
    /// Before pinning, max_parts and max_selected_rows also bound the pool's
    /// total published files and staging rows respectively. Then count the
    /// pinned staging prefix, overlapping L0 scope samples and selected L1
    /// rows (including exemplars) together, before filtering and deduplication.
    /// The series quota includes all visible sample IDs in the selected L1
    /// parts plus this ID if it only contributes in the hot layers.
    /// max_payload_bytes pays for temporary hot rows, merge keys, values and
    /// output slots, retained hot histograms and the L1 reader's payload.
    /// max_part_bytes bounds each encoded file, max_backfill_bytes the sum
    /// of object bodies including cache hits. As with L1WindowReader, pins,
    /// shared indexes, collection and allocator overhead and one decoder's index,
    /// page and decompression buffers are separate from the payload budget.
    pub fn query_tiered_samples<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        budget: ColdQueryBudget,
        mut limits: WindowLimits,
    ) -> Result<TieredSeriesSamples> {
        let mut snapshot = {
            let guard = pool.lock_exclusive();
            self.capture::<C>(&guard, series, request, budget, &limits)?
        };
        let mut hot = snapshot
            .pin
            .reserve_rows(&mut limits, &snapshot.catalog, None)?;
        let (l0_pages, staging_rows) =
            snapshot
                .pin
                .read_hot(&[series], request, &mut limits, &mut hot)?;
        let cold = snapshot.read_l1(series, request, source, limits, !hot.is_empty())?;

        // Match DiskCommittedReadView, including exact origin ties. The
        // reader merged L1 by part ID. Hot rows follow in ascending L0 ID,
        // page and row order, then the committed WAL prefix in append order.
        let mut merged = BTreeMap::new();
        for row in cold.into_iter().chain(hot) {
            upsert_lww(&mut merged, row);
        }
        snapshot
            .pin
            .revalidate::<C>(&pool.lock_exclusive(), request)?;
        Ok(TieredSeriesSamples {
            series_id: series,
            watermark: request.watermark,
            samples: merged.into_values().collect(),
            staging_rows,
            l0_parts: snapshot.pin.view.l0.len(),
            l0_pages,
            l1: snapshot.access,
        })
    }

    fn capture<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        budget: ColdQueryBudget,
        limits: &WindowLimits,
    ) -> Result<Snapshot> {
        let scope = ColdL1Scope {
            tablet_id: request.tablet_id,
            scope_id: request.scope_id,
            watermark: request.watermark,
        };
        // The public planner proves catalog and directory identity, visible
        // series ownership, role, cut and coverage even for an empty plan.
        let budget = ColdQueryBudget {
            max_candidates: budget.max_candidates.min(limits.max_parts),
            ..budget
        };
        let plan = pool.select_cold_l1_parts(scope, series, request.range, Some(self), budget)?;
        let pin = SamplePin::open(pool, request, limits)?;
        let mut catalog = Vec::new();
        catalog
            .try_reserve_exact(plan.parts.len())
            .map_err(|_| ColdIndexError::QueryBudget)?;
        for part in plan.parts {
            if pin
                .view
                .l1
                .binary_search_by_key(&part.part_id, |p| p.0)
                .is_err()
            {
                return Err(ColdIndexError::StaleIndex.into());
            }
            catalog.push(part.clone());
        }
        Ok(Snapshot {
            pin,
            catalog,
            access: ColdWindowAccess {
                examined_parts: plan.examined_parts,
                index_blocks: plan.index_blocks,
                unverified_parts: plan.unverified_parts,
                ..Default::default()
            },
        })
    }
}

impl SamplePin {
    fn open<C: Clock>(
        pool: &PersistentTabletPool<RealFs, C>,
        request: L1Window,
        limits: &WindowLimits,
    ) -> Result<Self> {
        let version = Version::read(pool, request)?;
        let (l0, l1, ..) = pool.part_and_retry_counts();
        if l0.saturating_add(l1) > limits.max_parts as u64
            || pool.maintenance_backlog().0 > limits.max_selected_rows
        {
            return Err(ColdIndexError::QueryBudget.into());
        }
        let view = pool.open_selected_read_view(
            request.tablet_id,
            request.scope_id,
            request.watermark,
            &[request.range],
        )?;
        if view.watermark != request.watermark {
            return Err(ColdIndexError::StaleIndex.into());
        }
        Ok(Self {
            root: pool.root().to_owned(),
            version,
            view,
        })
    }

    fn revalidate<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        request: L1Window,
    ) -> Result<()> {
        // Empty windows clone only the live directory and catalog handles.
        let live = pool.open_selected_read_view(
            request.tablet_id,
            request.scope_id,
            request.watermark,
            &[],
        )?;
        if self.version != Version::read(pool, request)?
            || !Arc::ptr_eq(&self.view.directory, &live.directory)
            || !Arc::ptr_eq(&self.view.l0_parts, &live.l0_parts)
            || !Arc::ptr_eq(&self.view.l1_parts, &live.l1_parts)
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        Ok(())
    }

    fn reserve_rows(
        &self,
        limits: &mut WindowLimits,
        catalog: &[SingleScopePartMeta],
        mut index_blocks: Option<&mut usize>,
    ) -> Result<Vec<TimedSample>> {
        let mut hot = self.view.staging.len() as u64;
        for (id, _) in &self.view.l0 {
            let section = self
                .view
                .l0_parts
                .get(id)
                .and_then(|meta| meta.section_for_scope(self.view.scope))
                .ok_or_else(super::missing_part)?;
            if let Some(left) = index_blocks.as_deref_mut() {
                charge_l0_index(section, left)?;
            }
            hot = hot
                .checked_add(section.sample_count)
                .ok_or(ColdIndexError::QueryBudget)?;
        }
        limits.max_selected_rows = limits
            .max_selected_rows
            .checked_sub(hot)
            .ok_or(ColdIndexError::QueryBudget)?;
        let mut left = limits.max_selected_rows;
        let mut samples = hot;
        for meta in catalog {
            left = left
                .checked_sub(meta.sample_count)
                .and_then(|n| n.checked_sub(meta.exemplar_count))
                .ok_or(ColdIndexError::QueryBudget)?;
            samples = samples
                .checked_add(meta.sample_count)
                .ok_or(ColdIndexError::QueryBudget)?;
        }
        let samples = usize::try_from(samples).map_err(|_| ColdIndexError::QueryBudget)?;
        let hot = usize::try_from(hot).map_err(|_| ColdIndexError::QueryBudget)?;
        charge_merge(limits, samples)?;
        charge::<TimedSample>(limits, hot)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(hot)
            .map_err(|_| ColdIndexError::QueryBudget)?;
        if rows.capacity() > hot {
            return Err(ColdIndexError::QueryBudget.into());
        }
        Ok(rows)
    }

    fn read_hot(
        &self,
        series: &[SeriesId],
        request: L1Window,
        limits: &mut WindowLimits,
        hot: &mut Vec<TimedSample>,
    ) -> Result<(usize, usize)> {
        // Keep the pins, but reopen paths and recheck the target scope's
        // index even if an earlier ordinary read warmed the FD/page caches.
        let fs = RealFs::default();
        let cache = PartPagesCache::new(0);
        let mut buffers = PageBuffers::default();
        let mut rows = Vec::new();
        let mut decoded = 0;
        for (id, _) in &self.view.l0 {
            let meta = self.view.l0_parts.get(id).ok_or_else(super::missing_part)?;
            if meta.tablet_id != request.tablet_id || meta.part_id != *id {
                return Err(ColdIndexError::StaleIndex.into());
            }
            let file = fs
                .open(&self.root.join(l0_part_filename(*id)), Open::READ)
                .map_err(|e| ContractError::StorageIo(format!("open tiered L0: {e}")))?;
            let stat = file
                .metadata()
                .map_err(|e| ContractError::StorageIo(format!("stat tiered L0: {e}")))?;
            if stat.len > limits.max_part_bytes as u64 {
                return Err(ColdIndexError::QueryBudget.into());
            }
            let (pages, file) = cache.l0(meta, request.scope_id, file)?;
            for page in pages.pages() {
                if !page.overlaps_time(request.range)
                    || !series.iter().any(|&id| page.contains_sid(id))
                {
                    continue;
                }
                pages.read_rows(
                    &file,
                    page,
                    &mut buffers,
                    |id| series.contains(&id),
                    &mut rows,
                )?;
                decoded += 1;
                for row in rows.drain(..) {
                    if series.contains(&row.series_id)
                        && (request.range.min_ts..=request.range.max_ts).contains(&row.timestamp_ms)
                        && row.origin.is_visible_at(request.watermark)
                    {
                        push_hot(hot, row, limits)?;
                    }
                }
            }
        }
        let l0_rows = hot.len();
        let view = &self.view;
        let visible = staged_in(view.scope, view.watermark, &view.windows);
        for (scope, row) in view.staging.iter() {
            if series.contains(&row.series_id) && visible(*scope, row.origin, row.timestamp_ms) {
                push_hot(hot, row.into_owned(), limits)?;
            }
        }
        Ok((decoded, hot.len() - l0_rows))
    }
}

impl Snapshot {
    fn read_l1<S: PartObjects>(
        &mut self,
        series: SeriesId,
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        limits: WindowLimits,
        has_hot: bool,
    ) -> Result<Vec<TimedSample>> {
        let mut reader = L1WindowReader::new(
            source.local_root,
            source.tier,
            &self.catalog,
            request,
            limits,
        )?;
        for part in &self.catalog {
            if let Some(receipt) = source.receipts.get(&part.part_id) {
                reader.allow_archive(&self.pin.root, part.part_id, receipt)?;
                self.access.archive_bindings += 1;
            } else if source.local_root != self.pin.root.as_path() {
                return Err(ContractError::InvalidArgument("unbound L1 projection part").into());
            }
        }
        let mut out = reader
            .query_window(request)
            .map_err(ColdWindowError::Read)?;
        if out.samples.touched_parts != self.catalog.len() {
            return Err(ColdIndexError::StaleIndex.into());
        }
        let samples = &mut out.samples.series_samples;
        if has_hot && !samples.contains_key(&series) && samples.len() >= limits.max_series_quota {
            return Err(ColdWindowError::Read(
                WindowQueryError::SeriesQuotaExceeded {
                    scope_id: request.scope_id,
                    query_window: request.range,
                    active_series: samples.len() + 1,
                    max_series_quota: limits.max_series_quota,
                },
            ));
        }
        self.access.touched_parts = out.samples.touched_parts;
        self.access.decoded_pages = out.samples.decoded_pages;
        self.access.local_parts = out.local_parts;
        self.access.archived_parts = out.archived_parts;
        self.access.backfill_bytes = out.backfill_bytes;
        Ok(samples.remove(&series).unwrap_or_default())
    }
}

// Both zero-cache L0 decoders verify the entire selected section index.
pub(super) fn charge_l0_index(section: &L0ScopeSection, left: &mut usize) -> Result<()> {
    let bounds = &section.series_time_bounds;
    *left = left
        .checked_sub(bounds.block_count())
        .and_then(|n| n.checked_sub(usize::from(!section.series_bitmap.shares_index(bounds))))
        .ok_or(ColdIndexError::QueryBudget)?;
    Ok(())
}

fn charge_merge(limits: &mut WindowLimits, samples: usize) -> Result<()> {
    charge::<((SeriesId, i64), TimedSample)>(limits, samples)?;
    charge::<TimedSample>(limits, samples)
}

fn charge<T>(limits: &mut WindowLimits, count: usize) -> Result<()> {
    limits.max_payload_bytes = count
        .checked_mul(size_of::<T>())
        .and_then(|bytes| limits.max_payload_bytes.checked_sub(bytes))
        .ok_or(ColdIndexError::QueryBudget)?;
    Ok(())
}

fn push_hot(
    rows: &mut Vec<TimedSample>,
    row: TimedSample,
    limits: &mut WindowLimits,
) -> Result<()> {
    if rows.len() == rows.capacity() {
        return Err(ColdIndexError::QueryBudget.into());
    }
    if let SampleValue::Histogram(h) = &row.value {
        charge::<([usize; 2], Histogram)>(limits, 1)?;
        fn buffer<T>(limits: &mut WindowLimits, v: &Vec<T>) -> Result<()> {
            charge::<T>(limits, v.capacity())
        }
        buffer(limits, &h.positive_spans)?;
        buffer(limits, &h.negative_spans)?;
        buffer(limits, &h.custom_values)?;
        match &h.counts {
            HistogramCounts::Integer {
                positive_deltas,
                negative_deltas,
                ..
            } => {
                buffer(limits, positive_deltas)?;
                buffer(limits, negative_deltas)?;
            }
            HistogramCounts::Float {
                positive_counts,
                negative_counts,
                ..
            } => {
                buffer(limits, positive_counts)?;
                buffer(limits, negative_counts)?;
            }
        }
    }
    rows.push(row);
    Ok(())
}
