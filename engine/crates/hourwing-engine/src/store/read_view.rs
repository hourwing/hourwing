use super::{
    cat_name, CatalogEntry, DiscoveryBudget, DiskParts, ExportBudget, Head, HeadStatus, Inner,
    MetadataSelection, MissingHistoryPart, Part, Row, SeriesRef, Staging, Store,
};
use crate::part::PartCursor;
use crate::query::{select, select_matching, Matcher};
use crate::typed::StoredValue;
use crate::{catalog, labels, Error, Result};
use hourwing_faultfs::{Fs, Open};
use hourwing_remote::histogram::SampleValue;
use parking_lot::Mutex;
use roaring::{RoaringBitmap, RoaringTreemap};
use std::collections::{btree_map::Entry, BTreeMap, HashSet};
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;

/// A pinned view of one store's published rows. Reads may include rows that
/// were published before the cut and are still awaiting WAL durability.
pub struct ReadView<F: Fs + Clone + 'static> {
    head: Arc<Head>,
    head_len: usize,
    pair_count: usize,
    cold_catalogs: Option<Arc<[CatalogEntry]>>,
    cold_head: Mutex<Option<Arc<Head>>>,
    disk: Arc<DiskParts<F::File>>,
    missing_history: Arc<[MissingHistoryPart]>,
    memory_parts: Vec<Arc<Part<F::File>>>,
    sealing: Option<Arc<[Arc<Staging>]>>,
    staged: Vec<Vec<Arc<Staging>>>,
    // Keep the directory lease through any lazy catalog reads and part reads.
    inner: Arc<Inner<F>>,
}

impl<F: Fs + Clone + 'static> Store<F> {
    /// Pin a consistent cut. The write gate is held only while capturing
    /// references, never while matching, reading parts or calling a visitor.
    pub fn read_view(&self) -> ReadView<F> {
        let inner = &self.inner;
        let active = inner.gate.write();
        let head = active.head.clone();
        let head_len = head.num_series();
        let pair_count = head.num_label_pairs();
        let cold_catalogs = active.cold_catalogs.clone();
        // Sealing to memory, checkpointing to disk and merging parts each
        // publish their whole handoff under state. Arc pins the chosen side.
        let (disk, memory_parts, sealing, missing_history) = {
            let state = inner.state.lock();
            let memory_parts = state
                .gens
                .iter()
                .flat_map(|g| g.parts.iter().map(|(_, p)| p))
                .cloned()
                .collect();
            (
                state.disk.clone(),
                memory_parts,
                state.sealing.clone(),
                state.missing_history.clone(),
            )
        };
        let mut staged = Vec::new();
        for shard in &inner.staging {
            let mut shard = shard.lock();
            shard.freeze();
            if !shard.frozen.is_empty() {
                staged.push(shard.frozen.clone());
            }
        }
        drop(active);
        ReadView {
            head,
            head_len,
            pair_count,
            cold_catalogs,
            cold_head: Mutex::new(None),
            disk,
            missing_history,
            memory_parts,
            sealing,
            staged,
            inner: inner.clone(),
        }
    }
}

struct ReadCharge<'a> {
    budget: Option<&'a mut ExportBudget>,
    present: Option<HashSet<u64>>,
}

impl ReadCharge<'_> {
    fn rows(&mut self, sid: u64, n: usize) -> Result<()> {
        if let Some(budget) = &mut self.budget {
            if self.present.as_mut().is_some_and(|seen| seen.insert(sid)) {
                budget.charge_series(1)?;
            }
            budget.charge_rows(n)?;
        }
        Ok(())
    }
}

impl<F: Fs + Clone + 'static> ReadView<F> {
    /// Inclusive inherited gaps at the same cut as the samples in this view.
    pub fn missing_history(&self) -> &[MissingHistoryPart] {
        &self.missing_history
    }

    /// Scans the pinned samples and part metadata without taking the write gate.
    pub fn head_status(&self) -> HeadStatus {
        let mut status = HeadStatus::new(self.head.clone(), self.head_len, self.pair_count);
        for part in self.parts() {
            status.page_count += part.meta.page_count();
            status.include_times(part.meta.min_ts, part.meta.max_ts);
        }
        for (_, ts) in self.staging_blocks().flat_map(Staging::bounds) {
            status.include_times(ts, ts);
        }
        status
    }

    /// Select the union of the selectors with a real sample in the inclusive
    /// range. An empty selector list considers every series at this cut.
    pub fn discover_metadata(
        &self,
        selectors: &[Vec<Matcher>],
        range: RangeInclusive<i64>,
        budget: &mut DiscoveryBudget,
    ) -> Result<MetadataSelection> {
        let mut refs = MetadataSelection::matching_refs(&self.head, selectors)?;
        self.exclude_future_refs(&mut refs);
        budget.charge_candidates(refs.len())?;
        // An ID is unique within this store. A reentered identity may have
        // both a resident and a catalog ref, with the same labels and ID.
        let mut pending: BTreeMap<_, _> = refs
            .iter()
            .map(|local| (self.head.record(local).series_id, (false, local)))
            .collect();
        let cold = self.cold_head()?;
        if let Some(head) = &cold {
            for local in MetadataSelection::matching_refs(head, selectors)? {
                if let Entry::Vacant(entry) = pending.entry(head.record(local).series_id) {
                    budget.charge_candidates(1)?;
                    entry.insert((true, local));
                }
            }
        }

        refs.clear();
        let mut cold_refs = RoaringBitmap::new();
        for blocks in self.staging_groups() {
            if pending.is_empty() {
                break;
            }
            budget.charge_rows(blocks.iter().map(|block| block.len()).sum())?;
            for (sid, ts) in blocks.iter().flat_map(|block| block.bounds()) {
                if range.contains(&ts) {
                    mark_present(&mut pending, &mut refs, &mut cold_refs, sid);
                }
            }
        }
        for part in self.discovery_parts() {
            let Some((&lo, _)) = pending.first_key_value() else {
                break;
            };
            let hi = *pending.last_key_value().unwrap().0;
            PartCursor::scan_presence(
                part,
                lo,
                hi,
                &range,
                |rows| budget.charge_rows(rows),
                |sid| {
                    mark_present(&mut pending, &mut refs, &mut cold_refs, sid);
                    !pending.is_empty()
                },
            )?;
        }
        Ok(MetadataSelection {
            head: self.head.clone(),
            refs,
            cold: cold.map(|head| (head, cold_refs)),
        })
    }

    /// Read winning samples with aligned start timestamps (zero when unset).
    /// In each window a matching series costs one series slot once it has a
    /// raw row in range. All matching stored versions cost a row each.
    pub fn export_with_start_timestamps_bounded(
        &self,
        matchers: &[Matcher],
        start: i64,
        end: i64,
        budget: &mut ExportBudget,
        f: impl FnMut(SeriesRef<'_>, &[i64], &[SampleValue], &[i64]) -> Result<()>,
    ) -> Result<()> {
        let range = start..=end;
        if range.is_empty()
            || (self.parts_in_range(&range).next().is_none()
                && !self
                    .staging_blocks()
                    .flat_map(Staging::bounds)
                    .any(|(_, ts)| range.contains(&ts)))
        {
            return Ok(());
        }
        let refs = self.resident_refs(matchers, false)?;
        let cold = self.cold_head()?;
        let cold_refs = cold
            .as_deref()
            .map_or_else(RoaringBitmap::new, |head| select_matching(head, matchers));
        let candidates = || {
            let cold_refs = &cold_refs;
            series_refs(&self.head, &refs).chain(
                cold.as_deref()
                    .into_iter()
                    .flat_map(move |head| series_refs(head, cold_refs)),
            )
        };
        let probe = refs.len() + cold_refs.len() > budget.series;
        let mut charge = ReadCharge {
            budget: Some(budget),
            present: Some(HashSet::new()),
        };
        let present = if probe {
            // Broad postings can cover a large amount of expired history.
            // Probe with compressed IDs and only allocate an ordered list for
            // series with rows. The probe pays both budgets on the pinned data.
            let sids = candidates().map(|(sid, _)| sid).collect();
            self.probe_window(&range, &sids, &mut charge)?;
            charge.budget = None;
            let present = charge.present.take();
            if present.as_ref().is_some_and(HashSet::is_empty) {
                return Ok(());
            }
            present
        } else {
            None
        };
        let mut series = candidates()
            .filter(|(sid, _)| present.as_ref().is_none_or(|found| found.contains(sid)))
            .collect::<Vec<_>>();
        drop(present);
        series.sort_unstable_by_key(|(sid, _)| *sid);
        // A catalog series can also have been reentered into the resident head.
        if cold.is_some() {
            series.dedup_by_key(|(sid, _)| *sid);
        }
        self.export_selected(&series, range, charge, true, f)
    }

    pub(super) fn export_legacy(
        &self,
        matchers: &[Matcher],
        range: RangeInclusive<i64>,
        mut budget: Option<&mut ExportBudget>,
        with_starts: bool,
        f: impl FnMut(SeriesRef<'_>, &[i64], &[SampleValue], &[i64]) -> Result<()>,
    ) -> Result<()> {
        let refs = self.resident_refs(matchers, budget.is_none())?;
        if let Some(budget) = &mut budget {
            budget.charge_series(refs.len())?;
        }
        let mut series = series_refs(&self.head, &refs).collect::<Vec<_>>();
        series.sort_unstable_by_key(|(sid, _)| *sid);
        self.export_selected(
            &series,
            range,
            ReadCharge {
                budget,
                present: None,
            },
            with_starts,
            f,
        )
    }

    fn resident_refs(&self, matchers: &[Matcher], validate: bool) -> Result<RoaringBitmap> {
        let mut refs = if validate {
            select(&self.head, matchers)?
        } else {
            select_matching(&self.head, matchers)
        };
        self.exclude_future_refs(&mut refs);
        Ok(refs)
    }

    fn exclude_future_refs(&self, refs: &mut RoaringBitmap) {
        // Records and every posting are append-only within a head. New label
        // values and complement matches can only add references beyond the cut.
        if let Ok(first_future) = u32::try_from(self.head_len) {
            refs.remove_range(first_future..);
        }
    }

    fn cold_head(&self) -> Result<Option<Arc<Head>>> {
        let Some(catalogs) = &self.cold_catalogs else {
            return Ok(None);
        };
        // Serialize lazy builds for this view. Ingest and other views use
        // independent locks while this catalog is loaded.
        let mut cached = self.cold_head.lock();
        if let Some(head) = &*cached {
            return Ok(Some(head.clone()));
        }
        // Catalogs are immutable and the captured prefix covers the identities
        // omitted by this resident head. Read it outside the ingest gate.
        let head = Arc::new(Head::new());
        let mut ids = HashSet::new();
        for entry in catalogs.iter() {
            let path = self.inner.data.join(cat_name(entry.seq));
            let file = self
                .inner
                .fs
                .open(&path, Open::READ)
                .map_err(|e| Error::io(format!("open {}", path.display()), e))?;
            let n = catalog::read_all(&file, entry.size, |id, stored| {
                let (series, created) = head.get_or_create::<Error>(
                    stored,
                    labels::hash(stored.iter().copied()),
                    Some(id),
                    |_| Ok(()),
                )?;
                if !created || series.series_id != id || !ids.insert(id) {
                    return Err(Error::corrupt(format!(
                        "duplicate series definition {id} in catalog"
                    )));
                }
                Ok(())
            })?;
            if n != entry.n_series {
                return Err(Error::corrupt(
                    "catalog series count does not match the manifest",
                ));
            }
        }
        *cached = Some(head.clone());
        Ok(Some(head))
    }

    fn staging_groups(&self) -> impl Iterator<Item = &[Arc<Staging>]> {
        self.staged
            .iter()
            .map(Vec::as_slice)
            .chain(self.sealing.as_deref())
    }

    fn staging_blocks(&self) -> impl Iterator<Item = &Staging> {
        self.staging_groups().flatten().map(Arc::as_ref)
    }

    fn parts(&self) -> impl Iterator<Item = &Part<F::File>> {
        self.disk
            .values()
            .flatten()
            .chain(&self.memory_parts)
            .map(Arc::as_ref)
    }

    fn parts_in_range(&self, range: &RangeInclusive<i64>) -> impl Iterator<Item = &Part<F::File>> {
        let (start, end) = (*range.start(), *range.end());
        self.parts()
            .filter(move |p| p.meta.max_ts >= start && p.meta.min_ts <= end)
    }

    fn discovery_parts(&self) -> impl Iterator<Item = &Part<F::File>> {
        // Discovery visits newer generations first and keeps day order within
        // each memory generation. Export traverses parts in capture order.
        self.memory_parts
            .chunk_by(|a, b| a.meta.gen_hi == b.meta.gen_hi)
            .rev()
            .flatten()
            .chain(self.disk.values().flatten().rev())
            .map(Arc::as_ref)
    }

    fn probe_window(
        &self,
        range: &RangeInclusive<i64>,
        sids: &RoaringTreemap,
        charge: &mut ReadCharge<'_>,
    ) -> Result<()> {
        let Some(lo) = sids.min() else { return Ok(()) };
        let hi = sids.max().unwrap();
        for (sid, time) in self.staging_blocks().flat_map(Staging::bounds) {
            if range.contains(&time) && sids.contains(sid) {
                charge.rows(sid, 1)?;
            }
        }
        for part in self.parts_in_range(range) {
            let mut cursor = PartCursor::bounded(part, lo, hi, *range.start(), *range.end());
            while let Some((sid, times, _)) = cursor.next_values()? {
                if sids.contains(sid) {
                    let rows = in_range(times, range).len();
                    if rows != 0 {
                        charge.rows(sid, rows)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn export_selected(
        &self,
        series: &[(u64, SeriesRef<'_>)],
        range: RangeInclusive<i64>,
        mut charge: ReadCharge<'_>,
        with_starts: bool,
        mut f: impl FnMut(SeriesRef<'_>, &[i64], &[SampleValue], &[i64]) -> Result<()>,
    ) -> Result<()> {
        if series.is_empty() {
            return Ok(());
        }
        let (start, end) = (*range.start(), *range.end());
        let mut extra = Vec::new();
        for rows in self.staging_blocks() {
            let contains =
                |sid, ts| range.contains(&ts) && series.binary_search_by_key(&sid, |s| s.0).is_ok();
            for row in &rows.floats {
                if contains(row.sid, row.ts) {
                    charge.rows(row.sid, 1)?;
                    extra.push(Row {
                        sid: row.sid,
                        ts: row.ts,
                        lsn: row.lsn,
                        value: StoredValue::from(row.value),
                    });
                }
            }
            for row in &rows.typed {
                if contains(row.sid, row.ts) {
                    charge.rows(row.sid, 1)?;
                    extra.push(row.clone());
                }
            }
        }
        extra.sort_unstable_by_key(|r| (r.sid, r.ts, r.lsn));
        let parts: Vec<_> = self.parts_in_range(&range).collect();
        // Process in chunks of series ids so memory stays bounded.
        const CHUNK: usize = 4096;
        let mut ts_out = Vec::new();
        let mut v_out = Vec::new();
        let mut starts_out = with_starts.then(Vec::new);
        for chunk in series.chunks(CHUNK) {
            let (lo, hi) = (chunk[0].0, chunk[chunk.len() - 1].0);
            // (sid -> [(timestamp, generation, LSN, value with start timestamp)])
            let mut acc: BTreeMap<u64, Vec<(i64, u64, u64, StoredValue)>> = BTreeMap::new();
            for p in &parts {
                let mut c = PartCursor::bounded(p, lo, hi, start, end);
                while let Some((sid, ts, vals)) = c.next_values()? {
                    if chunk.binary_search_by_key(&sid, |x| x.0).is_err() {
                        continue;
                    }
                    let indices = in_range(ts, &range);
                    if indices.is_empty() {
                        continue;
                    }
                    charge.rows(sid, indices.len())?;
                    acc.entry(sid)
                        .or_default()
                        .extend(indices.map(|i| (ts[i], p.meta.gen_hi, 0, vals.get(i))));
                }
            }
            let a = extra.partition_point(|r| r.sid < lo);
            for r in extra[a..].iter().take_while(|r| r.sid <= hi) {
                acc.entry(r.sid)
                    .or_default()
                    .push((r.ts, u64::MAX, r.lsn, r.value.clone()));
            }
            for (sid, series) in chunk {
                let Some(mut rows) = acc.remove(sid) else {
                    continue;
                };
                rows.sort_by_key(|r| (r.0, r.1, r.2));
                ts_out.clear();
                v_out.clear();
                if let Some(starts) = &mut starts_out {
                    starts.clear();
                }
                for (i, (ts, _, _, value)) in rows.iter().enumerate() {
                    if rows.get(i + 1).is_some_and(|next| next.0 == *ts) {
                        continue;
                    }
                    ts_out.push(*ts);
                    v_out.push(value.value.clone());
                    if let Some(starts) = &mut starts_out {
                        starts.push(value.start_timestamp);
                    }
                }
                f(
                    *series,
                    &ts_out,
                    &v_out,
                    starts_out.as_deref().unwrap_or(&[]),
                )?;
            }
        }
        Ok(())
    }
}

fn mark_present(
    pending: &mut BTreeMap<u64, (bool, u32)>,
    refs: &mut RoaringBitmap,
    cold_refs: &mut RoaringBitmap,
    sid: u64,
) {
    if let Some((cold, local)) = pending.remove(&sid) {
        let found = if cold { cold_refs } else { refs };
        found.insert(local);
    }
}

fn in_range(ts: &[i64], range: &RangeInclusive<i64>) -> Range<usize> {
    ts.partition_point(|t| t < range.start())..ts.partition_point(|t| t <= range.end())
}

fn series_refs<'a>(
    head: &'a Head,
    refs: &'a RoaringBitmap,
) -> impl Iterator<Item = (u64, SeriesRef<'a>)> {
    refs.iter().map(|local| {
        let series = SeriesRef { head, local };
        (series.id(), series)
    })
}
