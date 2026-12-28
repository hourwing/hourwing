// SPDX-License-Identifier: Apache-2.0
//! Opt-in, exact-ID exemplar reads. Pin the ordinary exemplar snapshot and
//! authorize the cold plan in one critical section. Only the cold window
//! reader may supply L1 rows, even while the originals are still pinned.

pub(super) mod batch;

use super::{staged_in, visible_def, ExemplarReadView, SelectedReadView};
use crate::l1_part::{
    cold::PartObjects,
    tiered_read::{L1Window, WindowLimits},
};
use crate::part_pages::PartPagesCache;
use crate::store_pool::cold_index::{
    window::{ColdWindowAccess, ColdWindowError, ColdWindowIndex, ColdWindowSource},
    ColdIndexError, ColdQueryBudget,
};
use crate::{l0_part_filename, L0PartReader, PersistentTabletPool, SharedPoolLock};
use hourwing_faultfs::{File, Fs, Open, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, Clock, ContractError, Epoch, ReadWatermark, SeriesId, TabletFenceState,
    TabletRole, TabletSeq, TimeRange, TimedExemplar, MAX_EXEMPLAR_LABEL_RUNES,
};
use std::cell::Cell;
use std::mem::{size_of, size_of_val};
use std::path::PathBuf;
use std::sync::Arc;

type Result<T> = std::result::Result<T, ColdWindowError>;

/// Only the requested ID. Hot row counts precede cross-layer deduplication.
#[derive(Debug, PartialEq)]
pub struct TieredSeriesExemplars {
    pub series_id: SeriesId,
    pub watermark: ReadWatermark,
    pub exemplars: Vec<TimedExemplar>,
    pub staging_rows: usize,
    pub l0_parts: usize,
    pub l0_rows: usize,
    pub l1: ColdWindowAccess,
}

// Transfer the already held guard to the cold query. Its own snapshot block
// drops the guard before binding receipts or issuing GETs. A second acquisition
// (if needed by a future reader) is an ordinary lock, never a reused snapshot.
struct FirstGuard<'a, C: Clock, L: SharedPoolLock<RealFs, C>> {
    pool: &'a L,
    first: Cell<Option<L::Guard<'a>>>,
}

impl<'a, C: Clock, L: SharedPoolLock<RealFs, C>> SharedPoolLock<RealFs, C>
    for FirstGuard<'a, C, L>
{
    type Guard<'g>
        = L::Guard<'a>
    where
        Self: 'g;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.first
            .take()
            .unwrap_or_else(|| self.pool.lock_exclusive())
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.first.take().or_else(|| self.pool.try_lock_exclusive())
    }
}

#[derive(PartialEq)]
struct Version {
    role: TabletRole,
    committed: TabletSeq,
    durable: TabletSeq,
    checkpoint: TabletSeq,
    directory_generation: u64,
}

impl Version {
    fn read<C: Clock>(
        pool: &PersistentTabletPool<RealFs, C>,
        series: &[SeriesId],
        request: L1Window,
    ) -> std::result::Result<Self, ColdIndexError> {
        TimeRange::inclusive(request.range.min_ts, request.range.max_ts)?;
        let id = request.tablet_id;
        let fence = pool.tablet_fence_state(id)?;
        let coverage = pool.tablet_coverage(id)?;
        let cut = request.watermark;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(ContractError::RoleMismatch {
                tablet_id: id,
                expected: "Primary or Secondary",
                actual: fence.role.as_str(),
            }
            .into());
        }
        if pool.is_poisoned()
            || fence.tablet_id != id
            || fence.donor_clamp.is_some()
            || fence.installed_epoch != cut.epoch
            || fence.fenced_epoch != cut.epoch
            || fence.durable_seq < fence.committed_seq
            || fence.durable_seq < fence.checkpoint_cut_seq
            || coverage.epoch != cut.epoch
            || coverage.tablet_id != id
            || coverage.slot_range != fence.slot_range
        {
            return Err(ColdIndexError::StaleIndex);
        }
        if cut.committed_seq > fence.committed_seq {
            return Err(ContractError::ReadWatermarkNotReached {
                tablet_id: id,
                committed_seq: fence.committed_seq,
                required_seq: cut.committed_seq,
            }
            .into());
        }
        let (directory, directory_generation) = pool.tablet_directory_with_gen(id)?;
        for &series_id in series {
            if !directory
                .known_series_origin(request.scope_id, series_id)
                .is_ok_and(|origin| origin.is_visible_at(cut))
            {
                return Err(ContractError::UnknownSeriesId {
                    tablet_id: id,
                    scope_id: request.scope_id,
                    series_id,
                }
                .into());
            }
        }
        coverage.require_local_query_complete(cut.committed_seq, request.range)?;
        Ok(Self {
            role: fence.role,
            committed: fence.committed_seq,
            durable: fence.durable_seq,
            checkpoint: fence.checkpoint_cut_seq,
            directory_generation,
        })
    }
}

pub(super) struct Snapshot {
    root: PathBuf,
    version: Version,
    // An empty sample window clones only the catalog and directory handles.
    catalogs: SelectedReadView<RealFs>,
    view: ExemplarReadView<RealFs>,
    l0_ids: Vec<u64>,
    hot_capacity: usize,
    cold_capacity: usize,
    cold_exemplar_parts: usize,
}

fn staging<'a>(
    view: &'a ExemplarReadView<RealFs>,
    series: &'a [SeriesId],
) -> impl Iterator<Item = (&'a TimedExemplar, bool)> {
    let visible = staged_in(
        view.scope,
        view.watermark,
        std::slice::from_ref(&view.range),
    );
    view.staging_exemplars
        .iter()
        .filter_map(move |(scope, row)| {
            if *scope != view.scope || !series.contains(&row.series_id) {
                return None;
            }
            Some((row, visible(*scope, row.origin, row.timestamp_ms)))
        })
}

// The whole staging vector was charged before this metadata-only pass. Do
// not copy any rows or look up paged labels while holding the pool lock.
fn admit_staging(
    view: &ExemplarReadView<RealFs>,
    series: &[SeriesId],
    fence: &TabletFenceState,
    limits: &mut WindowLimits,
) -> Result<usize> {
    let mut previous = fence.checkpoint_cut_seq;
    let mut count = 0;
    // Check append order across the pending suffix too. A future frame
    // followed by an old origin must not make that old origin readable.
    for (row, visible) in staging(view, series) {
        let seq = TabletSeq(row.origin.tablet_seq);
        if seq <= fence.checkpoint_cut_seq
            || seq > fence.durable_seq
            || seq < previous
            || fence.lineage.epoch_of(seq) != Some(Epoch(row.origin.epoch))
        {
            return Err(ContractError::CorruptFormat("unproven staged exemplar origin").into());
        }
        previous = seq;
        if !visible {
            continue;
        }
        let bytes = row
            .labels
            .iter()
            .try_fold(size_of_val(row.labels.as_slice()), |n, label| {
                n.checked_add(label.name.len())?
                    .checked_add(label.value.len())
            });
        limits.max_payload_bytes = bytes
            .and_then(|n| limits.max_payload_bytes.checked_sub(n))
            .ok_or(ColdIndexError::QueryBudget)?;
        count += 1;
    }
    Ok(count)
}

fn row_buffer(capacity: usize) -> Result<Vec<TimedExemplar>> {
    let mut rows = Vec::new();
    rows.try_reserve_exact(capacity)
        .map_err(|_| ColdIndexError::QueryBudget)?;
    if rows.capacity() > capacity {
        return Err(ColdIndexError::QueryBudget.into());
    }
    Ok(rows)
}

impl ColdWindowIndex {
    /// Read one exact series, including uncheckpointed committed exemplars.
    /// Use a serving pool (open_product validates WAL frame provenance) and
    /// the index built for this exact tablet, scope and cut. A different ID
    /// with identical labels is still a different series. Retry a stale pin.
    ///
    /// max_parts bounds the tablet catalogs before any pins. Charge admission,
    /// pinning, revalidation and the cold planner to max_examined_parts, and
    /// L0 and cold candidates together to max_candidates. max_selected_rows covers
    /// all staging entries, overlapping L0 section exemplars and every row
    /// selected by the cold reader, before filtering or deduplication.
    ///
    /// Reserve the combined output and stable sort slots, plus visible staging
    /// labels and a per-row upper bound on L0 labels, before query_series. Cold
    /// labels move into the output. Per-file, aggregate object (including
    /// cache hits) and sample-series limits retain their WindowLimits meaning.
    /// Pins, shared indexes, allocator overhead and one decoder's workspace
    /// are separate from the payload. No ordinary query or writer opts in.
    pub fn query_tiered_exemplars<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        mut budget: ColdQueryBudget,
        mut limits: WindowLimits,
    ) -> Result<TieredSeriesExemplars> {
        let guard = pool.lock_exclusive();
        let ids = &[series];
        let snapshot = Snapshot::capture::<C>(&guard, ids, request, &mut budget, &mut limits)?;
        let cold = self.query_series::<C, S>(
            &FirstGuard::<C, _> {
                pool,
                first: Cell::new(Some(guard)),
            },
            series,
            request,
            source,
            budget,
            limits,
        )?;
        drop(cold.samples);
        if cold.exemplars.len() > snapshot.cold_capacity
            || cold.access.touched_parts < snapshot.cold_exemplar_parts
            || visible_def(
                &snapshot.view.directory,
                request.scope_id,
                request.watermark,
                series,
            )
            .is_none()
        {
            return Err(ColdIndexError::StaleIndex.into());
        }

        // The cold reader already retained the first equal point in part-ID
        // order. Append L0 in catalog order, then staging in append order.
        // Stable sorting keeps the same origin as ExemplarReadView, including
        // ties across layers. Different values/labels at one ms all survive.
        let capacity = snapshot
            .hot_capacity
            .checked_add(cold.exemplars.len())
            .ok_or(ColdIndexError::QueryBudget)?;
        let mut rows = row_buffer(capacity)?;
        let cold_rows = cold.exemplars.len();
        rows.extend(cold.exemplars);
        snapshot.read_l0(ids, request, limits.max_part_bytes, None, &mut rows)?;
        let l0_rows = rows.len() - cold_rows;
        for (row, visible) in staging(&snapshot.view, ids) {
            if visible {
                rows.push(row.clone());
            }
        }
        let staging_rows = rows.len() - cold_rows - l0_rows;
        rows.sort_by(TimedExemplar::cmp_order);
        rows.dedup_by(|a, b| a.same_point(b));
        snapshot.revalidate::<C>(&pool.lock_exclusive(), ids, request)?;
        Ok(TieredSeriesExemplars {
            series_id: series,
            watermark: request.watermark,
            exemplars: rows,
            staging_rows,
            l0_parts: snapshot.l0_ids.len(),
            l0_rows,
            l1: cold.access,
        })
    }
}

impl Snapshot {
    pub(super) fn capture<C: Clock>(
        pool: &PersistentTabletPool<RealFs, C>,
        series: &[SeriesId],
        request: L1Window,
        budget: &mut ColdQueryBudget,
        limits: &mut WindowLimits,
    ) -> Result<Self> {
        let version = Version::read(pool, series, request)?;
        let tablet = request.tablet_id;
        let scope = request.scope_id;
        let cut = request.watermark;
        let range = request.range;
        let catalogs = pool.open_selected_read_view(tablet, scope, cut, &[])?;
        let count = catalogs
            .l0_parts
            .len()
            .checked_add(catalogs.l1_parts.len())
            .filter(|&n| n <= limits.max_parts)
            .ok_or(ColdIndexError::QueryBudget)?;
        // One pass below and one inside each open_exemplar_read_view.
        budget.max_examined_parts = count
            .checked_mul(3)
            .and_then(|n| budget.max_examined_parts.checked_sub(n))
            .ok_or(ColdIndexError::QueryBudget)?;

        let mut l0_ids = Vec::new();
        let mut hot_rows = 0_u64;
        for (&id, meta) in catalogs.l0_parts.iter() {
            let Some(section) = meta.section_for_scope(scope) else {
                continue;
            };
            if section.exemplar_count == 0 || section.section_time_range.intersect(range).is_none()
            {
                continue;
            }
            if meta.tablet_id != tablet || meta.part_id != id {
                return Err(ColdIndexError::StaleIndex.into());
            }
            budget.max_candidates = budget
                .max_candidates
                .checked_sub(1)
                .ok_or(ColdIndexError::QueryBudget)?;
            hot_rows = hot_rows
                .checked_add(section.exemplar_count)
                .ok_or(ColdIndexError::QueryBudget)?;
            l0_ids
                .try_reserve(1)
                .map_err(|_| ColdIndexError::QueryBudget)?;
            l0_ids.push(id);
        }
        limits.max_parts -= l0_ids.len();
        // max_parts bounds unique files. The cold planner also charges every
        // reference to a shared file, up to one per requested ID.
        budget.max_candidates = budget
            .max_candidates
            .min(limits.max_parts.saturating_mul(series.len()));

        // No bitmap, sample count, per-series time bounds or min sequence
        // alone can exclude an exemplar stream. Match the cold window grant.
        let mut cold_rows = 0_u64;
        let mut l1_pins = 0_usize;
        let mut cold_exemplar_parts = 0_usize;
        for (&id, part) in catalogs.l1_parts.iter() {
            if part.scope_id != scope
                || part.exemplar_count == 0
                || part.time_window.intersect(range).is_none()
            {
                continue;
            }
            if part.tablet_id != tablet || part.part_id != id {
                return Err(ColdIndexError::StaleIndex.into());
            }
            l1_pins += 1;
            let min = part.min_origin;
            if min.is_visible_at(cut)
                || (min.epoch < part.max_origin.epoch && min.epoch < cut.epoch.0)
            {
                cold_exemplar_parts += 1;
                cold_rows = cold_rows
                    .checked_add(part.exemplar_count)
                    .ok_or(ColdIndexError::QueryBudget)?;
            }
        }

        // The ordinary view pins even wholly future L1 streams. The cold
        // planner charges the visible ones, so charge only the difference.
        budget.max_candidates = budget
            .max_candidates
            .checked_sub(l1_pins - cold_exemplar_parts)
            .ok_or(ColdIndexError::QueryBudget)?;
        if cold_exemplar_parts
            .checked_mul(series.len())
            .is_none_or(|n| n > budget.max_candidates)
        {
            return Err(ColdIndexError::QueryBudget.into());
        }
        let view = pool.open_exemplar_read_view(tablet, scope, cut, range)?;
        if view.watermark != cut
            || view.l0_files.len() != l0_ids.len()
            || view.l1_files.len() != l1_pins
            || !Arc::ptr_eq(&catalogs.directory, &view.directory)
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        limits.max_selected_rows = limits
            .max_selected_rows
            .checked_sub(hot_rows)
            .and_then(|left| left.checked_sub(view.staging_exemplars.len() as u64))
            .filter(|&left| left >= cold_rows)
            .ok_or(ColdIndexError::QueryBudget)?;
        let l0_capacity = usize::try_from(hot_rows).map_err(|_| ColdIndexError::QueryBudget)?;
        let staged = admit_staging(&view, series, pool.tablet_fence_state(tablet)?, limits)?;
        let hot_capacity = l0_capacity
            .checked_add(staged)
            .ok_or(ColdIndexError::QueryBudget)?;
        let cold_capacity = usize::try_from(cold_rows).map_err(|_| ColdIndexError::QueryBudget)?;

        // The cold reader does not return its unspent payload. Reserve L0
        // labels up front without decoding under the lock. Each validated
        // name/value pair uses >= 2 runes, each rune <= 4 UTF-8 bytes.
        const LABEL_BYTES: usize = MAX_EXEMPLAR_LABEL_RUNES / 2 * size_of::<CanonicalLabel>()
            + 4 * MAX_EXEMPLAR_LABEL_RUNES;
        let slots = hot_capacity
            .checked_add(cold_capacity)
            .and_then(|n| n.checked_mul(2 * size_of::<TimedExemplar>()))
            .ok_or(ColdIndexError::QueryBudget)?;
        limits.max_payload_bytes = limits
            .max_payload_bytes
            .checked_sub(slots)
            .and_then(|left| left.checked_sub(l0_capacity.checked_mul(LABEL_BYTES)?))
            .ok_or(ColdIndexError::QueryBudget)?;

        Ok(Self {
            root: pool.root().to_owned(),
            version,
            catalogs,
            view,
            l0_ids,
            hot_capacity,
            cold_capacity,
            cold_exemplar_parts,
        })
    }

    fn read_l0(
        &self,
        series: &[SeriesId],
        request: L1Window,
        max_part_bytes: usize,
        mut index_blocks: Option<&mut usize>,
        rows: &mut Vec<TimedExemplar>,
    ) -> Result<()> {
        let fs = RealFs::default();
        let cache = PartPagesCache::new(0);
        let range = request.range.min_ts..=request.range.max_ts;
        for id in &self.l0_ids {
            let meta = self
                .catalogs
                .l0_parts
                .get(id)
                .ok_or_else(super::missing_part)?;
            let section = meta
                .section_for_scope(request.scope_id)
                .ok_or_else(super::missing_part)?;
            if let Some(left) = index_blocks.as_deref_mut() {
                super::tiered::charge_l0_index(section, left)?;
            }
            // Bypass the ordinary FD/index caches, but keep the view's pins
            // through revalidation. Check only the requested scope's index.
            let file = fs
                .open(&self.root.join(l0_part_filename(*id)), Open::READ)
                .map_err(|e| ContractError::StorageIo(format!("open exemplar L0: {e}")))?;
            let stat = file
                .metadata()
                .map_err(|e| ContractError::StorageIo(format!("stat exemplar L0: {e}")))?;
            if stat.len > max_part_bytes as u64 {
                return Err(ColdIndexError::QueryBudget.into());
            }
            let (_, file) = cache.l0(meta, request.scope_id, file)?;
            let reader = L0PartReader::open(file)?;
            let mut left = section.exemplar_count;
            reader.visit_scope_exemplars(request.scope_id, |row| {
                left = left
                    .checked_sub(1)
                    .ok_or(ContractError::CorruptFormat("excess L0 exemplars"))?;
                if series.contains(&row.series_id)
                    && range.contains(&row.timestamp_ms)
                    && row.origin.is_visible_at(request.watermark)
                {
                    rows.push(row);
                }
                Ok(())
            })?;
            if left != 0 {
                return Err(ContractError::CorruptFormat("missing L0 exemplars").into());
            }
        }
        Ok(())
    }

    pub(super) fn revalidate_catalogs<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        series: &[SeriesId],
        request: L1Window,
    ) -> Result<()> {
        let id = request.tablet_id;
        let scope = request.scope_id;
        let cut = request.watermark;
        let live = pool.open_selected_read_view(id, scope, cut, &[])?;
        if self.root != pool.root()
            || self.version != Version::read(pool, series, request)?
            || !Arc::ptr_eq(&self.view.directory, &live.directory)
            || !Arc::ptr_eq(&self.catalogs.l0_parts, &live.l0_parts)
            || !Arc::ptr_eq(&self.catalogs.l1_parts, &live.l1_parts)
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        Ok(())
    }

    pub(super) fn revalidate<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        series: &[SeriesId],
        request: L1Window,
    ) -> Result<()> {
        self.revalidate_catalogs(pool, series, request)?;
        let current = pool.open_exemplar_read_view(
            request.tablet_id,
            request.scope_id,
            request.watermark,
            request.range,
        )?;
        if !Arc::ptr_eq(&self.view.staging_exemplars, &current.staging_exemplars) {
            return Err(ColdIndexError::StaleIndex.into());
        }
        Ok(())
    }
}
