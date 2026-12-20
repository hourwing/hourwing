// SPDX-License-Identifier: Apache-2.0

//! A bounded, ID-ordered page merge for a single scope and exact counter
//! metric. Each relevant page is decoded once per tablet read.

use super::*;
use crate::codec::{
    PageIndexEntry, MAX_DECOMPRESSED_META_BYTES, MAX_DECOMPRESSED_PAGE_BYTES, MAX_SAMPLES_PER_PAGE,
};
use crate::part_pages::{
    keep_listed, record_candidates_examined, PageBuffers, PageLookups, PartPages, PartPagesCache,
};
use hourwing_faultfs::read_exact_at;
use hourwing_tablet_contract::parts::{SeriesTimeIndex, SlotLocalBounds};
use hourwing_tablet_contract::SampleValue;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::mem::size_of;

const MAX_PARTS: usize = 128;
const MAX_SERIES_POINTS: usize = 4096;
const MAX_SCAN_BYTES: usize = 64 << 20;
const FOOTER_BYTES: u64 = 32;

#[derive(Clone, Debug)]
pub enum RateReadError {
    Storage(ContractError),
    Budget,
    Ineligible,
    Timeout,
}

impl From<ContractError> for RateReadError {
    fn from(error: ContractError) -> Self {
        Self::Storage(error)
    }
}

type ReadResult<T> = std::result::Result<T, RateReadError>;

pub struct RateReadView<F: Fs> {
    window: Option<std::sync::Weak<RateWindow>>,
    directory: Arc<ReplicaSeriesDirectory>,
    staging: StagingRows,
    scope: ScopeId,
    watermark: ReadWatermark,
    range: TimeRange,
    /// The pinned catalogs, which describe every pinned part below.
    l0_parts: Arc<BTreeMap<u64, L0PartMeta>>,
    l1_parts: Arc<BTreeMap<u64, SingleScopePartMeta>>,
    /// `(part ID, file, section index offset, section index length)`.
    l0: Vec<(u64, PartHandle<F>, u64, u64)>,
    l1: Vec<(u64, PartHandle<F>)>,
    part_pages: Arc<PartPagesCache>,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Only an instant query may replace the tracked instant window.
    pub fn pin_instant_rate_read(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        watermark: ReadWatermark,
        range: TimeRange,
    ) -> ReadResult<RateReadView<F>> {
        let mut view = self.pin_rate_read(tablet, scope, watermark, range)?;
        let state = &self.tablets[&tablet];
        view.window = state
            .rate_window
            .pin(state, scope, range, watermark, &self.part_pages);
        Ok(view)
    }

    pub fn pin_rate_read(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        watermark: ReadWatermark,
        range: TimeRange,
    ) -> ReadResult<RateReadView<F>> {
        let state = self
            .tablets
            .get(&tablet)
            .ok_or(ContractError::UnknownTablet(tablet))?;
        if state.fence.role != TabletRole::Primary || state.directory.has_label_aliases() {
            return Err(RateReadError::Ineligible);
        }
        if state.fence.installed_epoch != watermark.epoch
            || state.fence.committed_seq < watermark.committed_seq
        {
            return Err(
                ContractError::InvalidArgument("local rate read watermark unavailable").into(),
            );
        }
        let pin = |name| self.part_pins.pin(self.root.join(name));
        let mut l0 = Vec::new();
        let mut l1 = Vec::new();
        for part in state.l0_parts.values() {
            if let Some(section) = part.sections.iter().find(|s| {
                s.scope_id == scope
                    && s.sample_count > 0
                    && s.section_time_range.intersect(range).is_some()
            }) {
                if l0.len() == MAX_PARTS {
                    return Err(RateReadError::Budget);
                }
                l0.push((
                    part.part_id,
                    pin(l0_part_filename(part.part_id)),
                    section.index_offset,
                    section.index_len,
                ));
            }
        }
        for part in state.l1_parts.values() {
            if part.scope_id == scope
                && part.sample_count > 0
                && part.time_window.intersect(range).is_some()
            {
                if l0.len() + l1.len() == MAX_PARTS {
                    return Err(RateReadError::Budget);
                }
                l1.push((part.part_id, pin(l1_part_filename(part.part_id))));
            }
        }
        Ok(RateReadView {
            window: None,
            directory: Arc::clone(&state.directory),
            staging: state.committed_staging(),
            scope,
            watermark,
            range,
            l0_parts: Arc::clone(&state.l0_parts),
            l1_parts: Arc::clone(&state.l1_parts),
            l0,
            l1,
            part_pages: Arc::clone(&self.part_pages),
        })
    }
}

#[derive(Clone, Copy)]
struct Row {
    id: SeriesId,
    timestamp: i64,
    origin: OriginSeq,
    value: f64,
}

impl Row {
    fn key(self) -> (SeriesId, i64) {
        (self.id, self.timestamp)
    }
}

struct Part<F: File> {
    file: F,
    pages: Arc<PartPages>,
}

impl<F: File> Part<F> {
    fn pages(&self) -> &[PageIndexEntry] {
        self.pages.pages()
    }

    /// The rows of `page`, only those of `candidates` when given.
    fn read(
        &self,
        page: &PageIndexEntry,
        candidates: Option<&[SeriesId]>,
        buffers: &mut PageBuffers,
        out: &mut Vec<TimedSample>,
    ) -> Result<()> {
        out.clear();
        let keep = keep_listed(candidates, page.first_sid);
        self.pages.read_rows(&self.file, page, buffers, keep, out)
    }
}

fn missing_part() -> ContractError {
    ContractError::CorruptFormat("pinned rate scan part missing from its catalog")
}

struct PartScan<F: File> {
    part: Part<F>,
    page: usize,
    #[cfg(test)]
    decoded_pages: usize,
    previous: Option<(SeriesId, i64)>,
    rows: VecDeque<Row>,
}

impl<F: File> PartScan<F> {
    fn new(part: Part<F>) -> Self {
        Self {
            part,
            page: 0,
            #[cfg(test)]
            decoded_pages: 0,
            previous: None,
            rows: VecDeque::new(),
        }
    }

    fn ensure_head(
        &mut self,
        filter: &RateFilter,
        scratch: &mut ScanBuffers,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<()> {
        while self.rows.is_empty() {
            let Some(page) = self.part.pages().get(self.page) else {
                break;
            };
            self.page += 1;
            if time_expired() {
                return Err(RateReadError::Timeout);
            }
            if !page.overlaps_time(filter.range) {
                continue;
            }
            if !filter.page_may_match(page) {
                continue;
            }
            if page.sample_count as usize > MAX_SAMPLES_PER_PAGE
                || page.byte_len as usize > MAX_DECOMPRESSED_PAGE_BYTES + (1 << 20)
            {
                return Err(RateReadError::Budget);
            }
            let mut match_cache = None;
            let ScanBuffers {
                page: buffers,
                rows,
                matches,
            } = scratch;
            self.part
                .read(page, filter.candidates.as_deref(), buffers, rows)?;
            #[cfg(test)]
            {
                self.decoded_pages += 1;
            }
            for sample in rows.iter() {
                let Some(row) = filter.row(sample, &mut match_cache, Some(matches))? else {
                    continue;
                };
                let key = row.key();
                if self
                    .previous
                    .replace(key)
                    .is_some_and(|previous| previous > key)
                {
                    return Err(ContractError::CorruptFormat("rate scan part out of order").into());
                }
                self.rows.push_back(row);
            }
        }
        Ok(())
    }
}

/// Reusable page buffers and decoded rows of one scan.
#[derive(Default)]
struct ScanBuffers {
    page: PageBuffers,
    rows: Vec<TimedSample>,
    matches: DiskMatches,
}

// A single pinned directory, scope, metric and watermark for all disk parts.
// A collision evicts the old answer. Only an exact ID can reuse it.
#[derive(Default)]
struct DiskMatches {
    slots: Vec<Option<(SeriesId, bool)>>,
    #[cfg(test)]
    hits: usize,
    #[cfg(test)]
    budget_on_drop: Option<Arc<PartPagesCache>>,
}

#[cfg(test)]
impl Drop for DiskMatches {
    fn drop(&mut self) {
        if let Some(cache) = &self.budget_on_drop {
            // The slots are still allocated when this destructor runs.
            assert!(cache.stats().lookup_bytes >= self.slots.capacity() * Self::ENTRY);
        }
    }
}

impl DiskMatches {
    const SLOTS: usize = 4096;
    const ENTRY: usize = size_of::<Option<(SeriesId, bool)>>();

    fn slots_for(max_ids: u64) -> usize {
        match max_ids {
            0 => 0,
            _ => (max_ids.min(Self::SLOTS as u64) as usize).next_power_of_two(),
        }
    }

    fn new(left: &mut usize, max_ids: u64) -> Self {
        let count = Self::slots_for(max_ids);
        if count == 0 {
            return Self::default();
        }
        let mut slots = Vec::new();
        if *left < count * Self::ENTRY
            || slots.try_reserve_exact(count).is_err()
            || slots.capacity() > count
            || charge(left, slots.capacity() * Self::ENTRY).is_err()
        {
            return Self::default();
        }
        slots.resize(count, None);
        Self {
            slots,
            #[cfg(test)]
            hits: 0,
            #[cfg(test)]
            budget_on_drop: None,
        }
    }

    fn index(id: SeriesId) -> usize {
        // Mix both the slot and the local counter into the high bits.
        (id.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (u64::BITS - Self::SLOTS.ilog2())) as usize
    }

    fn get(&mut self, id: SeriesId, check: impl FnOnce() -> bool) -> bool {
        let index = Self::index(id) & self.slots.len().saturating_sub(1);
        let Some(slot) = self.slots.get_mut(index) else {
            return check();
        };
        if let Some((key, matched)) = *slot {
            if key == id {
                #[cfg(test)]
                {
                    self.hits += 1;
                }
                return matched;
            }
        }
        let matched = check();
        *slot = Some((id, matched));
        matched
    }
}

struct RateFilter {
    directory: Arc<ReplicaSeriesDirectory>,
    scope: ScopeId,
    watermark: ReadWatermark,
    range: TimeRange,
    metric: String,
    use_start_timestamps: bool,
    /// Sorted candidates. A disk-only list is installed only after staging is filtered.
    candidates: Option<Vec<SeriesId>>,
}

impl RateFilter {
    // A candidate set is only an accelerator. If it cannot stay resident,
    // the full directory check still enforces tenant, watermark and metric.
    fn retain_candidates(&mut self, left: &mut usize) -> usize {
        if let Some(ids) = self.candidates.as_mut() {
            let bytes = ids.capacity() * size_of::<SeriesId>();
            if ids.is_empty() {
                *ids = Vec::new();
            } else if bytes <= *left {
                *left -= bytes;
                return bytes;
            } else {
                self.candidates = None;
            }
        }
        0
    }

    /// On a cold miss, probe just the distinct IDs in the pinned time indexes.
    /// A broad metric, a large window or a tight budget keeps the ordinary page
    /// scan. A partial list must never filter data or enter the posting cache.
    fn disk_candidates(
        &self,
        indexes: &[&SeriesTimeIndex],
        left: usize,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<Option<Vec<SeriesId>>> {
        const MAX_BOUNDS: usize = 128 * 1024;
        const MAX_MATCHES: usize = 4096;
        let bounds = indexes.iter().map(|index| index.len()).sum::<usize>();
        let capacity = bounds.min(MAX_MATCHES);
        // Allow for the merge heap, per-index iterators and pinned block handles.
        let scratch = (indexes.len() + 1) * 512 + capacity * size_of::<SeriesId>();
        if bounds > MAX_BOUNDS || left < scratch {
            return Ok(None);
        }
        let mut matches = Vec::with_capacity(capacity);
        for (number, id) in selected_read::window_ids(indexes, &self.range).enumerate() {
            if number % 256 == 0 && time_expired() {
                return Err(RateReadError::Timeout);
            }
            if self
                .directory
                .matches_metric_visible(id, self.scope, self.watermark, &self.metric)
            {
                if matches.len() == capacity {
                    return Ok(None);
                }
                matches.push(id);
            }
            if number == 31 && matches.len() >= 16 {
                return Ok(None);
            }
        }
        Ok(Some(matches))
    }

    fn page_may_match(&self, page: &PageIndexEntry) -> bool {
        self.candidates.as_ref().is_none_or(|ids| {
            let at = ids.partition_point(|id| *id < page.first_sid);
            ids.get(at).is_some_and(|id| *id <= page.last_sid)
        })
    }

    fn row(
        &self,
        sample: &TimedSample,
        known: &mut Option<(SeriesId, bool)>,
        disk: Option<&mut DiskMatches>,
    ) -> ReadResult<Option<Row>> {
        // The unmodified matrix selector for rate takes an open left boundary.
        if sample.timestamp_ms <= self.range.min_ts
            || sample.timestamp_ms > self.range.max_ts
            || !sample.origin.is_visible_at(self.watermark)
        {
            return Ok(None);
        }
        let (id, matched) = known
            .filter(|(id, _)| *id == sample.series_id)
            .unwrap_or_else(|| {
                let id = sample.series_id;
                if self.candidates.is_none() {
                    record_candidates_examined(1);
                }
                let check = || {
                    self.directory.matches_metric_visible(
                        id,
                        self.scope,
                        self.watermark,
                        &self.metric,
                    )
                };
                // Part::read already applied keep_listed to every decoded run.
                // Staging precedes disk_candidates and has no such filter.
                let matched = match disk {
                    Some(cache) => cache.get(id, check),
                    None => {
                        self.candidates
                            .as_ref()
                            .is_none_or(|ids| ids.binary_search(&id).is_ok())
                            && check()
                    }
                };
                (id, matched)
            });
        *known = Some((id, matched));
        if !matched {
            return Ok(None);
        }
        if self.use_start_timestamps && sample.start_timestamp_ms != 0 {
            return Err(RateReadError::Ineligible);
        }
        let SampleValue::Float(value) = &sample.value else {
            return Err(RateReadError::Ineligible);
        };
        Ok(Some(Row {
            id,
            timestamp: sample.timestamp_ms,
            origin: sample.origin,
            value: *value,
        }))
    }
}

type Head = (SeriesId, i64, usize);

pub struct RateReadScan<F: Fs> {
    filter: RateFilter,
    failed: Option<RateReadError>,
    parts: Vec<PartScan<PartHandle<F>>>,
    staging: std::vec::IntoIter<Row>,
    first: Option<Head>,
    head_by_part: BinaryHeap<Reverse<Head>>,
    #[cfg(test)]
    heap_swaps: usize,
    scratch: ScanBuffers,
    // Fields drop in declaration order, including on a failed first page read.
    // Keep the charge until both filter.candidates and scratch.matches are gone.
    _lookups: PageLookups,
}

fn storage_io(action: &str, error: std::io::Error) -> ContractError {
    ContractError::StorageIo(format!("{action}: {error}"))
}

fn charge(left: &mut usize, bytes: usize) -> ReadResult<()> {
    *left = left.checked_sub(bytes).ok_or(RateReadError::Budget)?;
    Ok(())
}

fn footer_span(file: &impl File) -> ReadResult<(u64, u64)> {
    let end = file
        .metadata()
        .map_err(|e| storage_io("stat rate scan part", e))?
        .len
        .checked_sub(FOOTER_BYTES)
        .ok_or(ContractError::CorruptFormat("missing rate part footer"))?;
    let mut span = [0; 12];
    read_exact_at(file, &mut span, end).map_err(|e| storage_io("read rate part footer", e))?;
    let mut r = hourwing_encoding::varint::Reader::new(&span);
    let offset = r
        .u64_le()
        .map_err(|_| ContractError::CorruptFormat("rate index offset"))?;
    let len = u64::from(
        r.u32_le()
            .map_err(|_| ContractError::CorruptFormat("rate index size"))?,
    );
    if offset.checked_add(len) != Some(end) {
        return Err(ContractError::CorruptFormat("invalid rate index span").into());
    }
    Ok((offset, len))
}

fn reserve_frame(file: &impl File, offset: u64, len: u64, left: &mut usize) -> ReadResult<()> {
    let len = usize::try_from(len).map_err(|_| RateReadError::Budget)?;
    if !(8..=MAX_DECOMPRESSED_META_BYTES + (1 << 20)).contains(&len) {
        return Err(RateReadError::Budget);
    }
    let mut raw = [0; 4];
    read_exact_at(file, &mut raw, offset).map_err(|e| storage_io("read rate index length", e))?;
    let raw = u32::from_le_bytes(raw) as usize;
    if raw == 0 || raw > MAX_DECOMPRESSED_META_BYTES {
        return Err(ContractError::CorruptFormat("invalid rate index raw size").into());
    }
    // Dense decoded bounds/page indexes require more space than their varints.
    charge(left, len + raw * 12)
}

impl<F: Fs> RateReadView<F> {
    pub fn directory(&self) -> Arc<ReplicaSeriesDirectory> {
        Arc::clone(&self.directory)
    }

    /// Identical tokens certify identical visible input for this tablet,
    /// scope and time window. Each call still requires a fresh read ticket.
    pub fn window(&self) -> Option<std::sync::Weak<RateWindow>> {
        self.window.clone()
    }

    pub fn prepare(
        self,
        metric: String,
        use_start_timestamps: bool,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<RateReadScan<F>> {
        self.prepare_with_equalities(metric, &[], use_start_timestamps, time_expired)
    }

    /// Restrict staging and disk reads with any small posting for a required
    /// equality. This is an accelerator only. The cursor must still apply the
    /// whole conjunction, including the chosen equality, to every returned ID.
    pub fn prepare_with_equalities(
        self,
        metric: String,
        required: &[(&str, &str)],
        use_start_timestamps: bool,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<RateReadScan<F>> {
        let mut left = MAX_SCAN_BYTES;
        charge(
            &mut left,
            (self.l0.len() + self.l1.len()) * MAX_SAMPLES_PER_PAGE * size_of::<Row>(),
        )?;
        let mut parts = Vec::new();
        let mut indexes = Vec::with_capacity(self.l1.len() + self.l0.len());
        let mut disk_samples = 0u64;
        // Preserve the L1, then L0, then staging tie order of the normal read.
        for (part_id, file) in self.l1 {
            if time_expired() {
                return Err(RateReadError::Timeout);
            }
            let (at, len) = footer_span(&file)?;
            reserve_frame(&file, at, len, &mut left)?;
            let meta = self.l1_parts.get(&part_id).ok_or_else(missing_part)?;
            let (pages, file) = self.part_pages.l1(meta, file)?;
            indexes.push(&meta.series_time_bounds);
            disk_samples = disk_samples.saturating_add(meta.sample_count);
            parts.push(PartScan::new(Part { file, pages }));
        }
        for (part_id, file, at, len) in self.l0 {
            if time_expired() {
                return Err(RateReadError::Timeout);
            }
            let (_, dir_len) = footer_span(&file)?;
            charge(
                &mut left,
                usize::try_from(dir_len)
                    .map_err(|_| RateReadError::Budget)?
                    .saturating_mul(3),
            )?;
            reserve_frame(&file, at, len, &mut left)?;
            let meta = self.l0_parts.get(&part_id).ok_or_else(missing_part)?;
            // A miss checks the section summary, including this index span, against the catalog.
            let (pages, file) = self.part_pages.l0(meta, self.scope, file)?;
            let section = meta
                .section_for_scope(self.scope)
                .ok_or_else(missing_part)?;
            indexes.push(&section.series_time_bounds);
            disk_samples = disk_samples.saturating_add(section.sample_count);
            parts.push(PartScan::new(Part { file, pages }));
        }
        // Build sound per-slot [min_local, max_local] bounds across pinned parts
        // and visible in-window staging so out-of-window label generations are
        // skipped without page faults or retired candidate expansion.
        let mut window_bounds = SlotLocalBounds::new();
        for (part, index) in parts.iter().zip(&indexes) {
            part.part.pages.merge_slot_bounds(index, &mut window_bounds);
        }
        if !self.staging.is_empty() {
            for (scope, sample) in self.staging.iter() {
                if *scope == self.scope
                    && sample.timestamp_ms >= self.range.min_ts
                    && sample.timestamp_ms <= self.range.max_ts
                    && sample.origin.is_visible_at(self.watermark)
                {
                    window_bounds.record(sample.series_id);
                }
            }
        }
        // A busy five-minute range can contain millions of samples from
        // a few IDs. Use eager and cached postings, but never walk a paged
        // directory to build one on a miss. RateFilter checks every ID it
        // encounters in the time window against this exact read version.
        const MAX_CANDIDATES: usize = 8192;
        const LOOKUP_BYTES: usize = MAX_CANDIDATES * size_of::<SeriesId>();
        let mut lookups = self.part_pages.lookups();
        let mut allow_candidates = left >= LOOKUP_BYTES && lookups.resize(LOOKUP_BYTES);
        let candidates = if window_bounds.is_empty() {
            if allow_candidates {
                left -= LOOKUP_BYTES;
            }
            Some(Vec::new())
        } else if allow_candidates {
            left -= LOOKUP_BYTES;
            required
                .iter()
                .find_map(|&(name, value)| {
                    self.directory.narrow_exact_candidates_for_bounds(
                        self.scope,
                        name,
                        value,
                        Some(&window_bounds),
                    )
                })
                .or_else(|| {
                    self.directory.bounded_metric_candidates_for_bounds(
                        self.scope,
                        &metric,
                        MAX_CANDIDATES,
                        Some(&window_bounds),
                    )
                })
        } else {
            None
        };
        if let Some(ids) = &candidates {
            record_candidates_examined(ids.len() as u64);
        }
        let mut filter = RateFilter {
            directory: self.directory,
            scope: self.scope,
            watermark: self.watermark,
            range: self.range,
            metric,
            use_start_timestamps,
            candidates,
        };
        let mut staging = Vec::new();
        let mut match_cache = None;
        for (idx, (scope, sample)) in self.staging.iter().enumerate() {
            if filter.candidates.as_ref().is_some_and(Vec::is_empty) {
                break;
            }
            if idx % 1024 == 0 && time_expired() {
                return Err(RateReadError::Timeout);
            }
            if *scope == filter.scope {
                if let Some(row) = filter.row(&sample, &mut match_cache, None)? {
                    let bytes = size_of::<Row>() * 3;
                    if allow_candidates && left < bytes {
                        // A staging row has priority over either accelerator.
                        filter.candidates = None;
                        lookups.resize(0);
                        left += LOOKUP_BYTES;
                        allow_candidates = false;
                    }
                    charge(&mut left, bytes)?;
                    staging.push(row);
                }
            }
        }
        if allow_candidates
            && filter.candidates.is_none()
            && disk_samples >= MAX_SAMPLES_PER_PAGE as u64
        {
            filter.candidates =
                filter.disk_candidates(&indexes, left + LOOKUP_BYTES, time_expired)?;
        }
        // Stable ordering preserves the last staged sample on an exact origin tie.
        staging.sort_by_key(|row| row.key());
        let mut scratch = ScanBuffers::default();
        if parts.is_empty() {
            filter.candidates = None;
        }
        if allow_candidates {
            left += LOOKUP_BYTES;
        }
        let retained = filter.retain_candidates(&mut left);
        lookups.resize(retained);
        if parts.len() > 1 {
            let max_ids = filter
                .candidates
                .as_ref()
                .map_or(disk_samples, |ids| disk_samples.min(ids.len() as u64));
            let bytes = DiskMatches::slots_for(max_ids) * DiskMatches::ENTRY;
            if bytes > 0 && bytes <= left && lookups.resize(retained + bytes) {
                scratch.matches = DiskMatches::new(&mut left, max_ids);
                #[cfg(test)]
                {
                    scratch.matches.budget_on_drop = Some(Arc::clone(&self.part_pages));
                }
                if scratch.matches.slots.is_empty() {
                    lookups.resize(retained);
                }
            }
        }
        let mut scan = RateReadScan {
            filter,
            failed: None,
            parts,
            staging: staging.into_iter(),
            first: None,
            head_by_part: BinaryHeap::new(),
            #[cfg(test)]
            heap_swaps: 0,
            scratch,
            _lookups: lookups,
        };
        for source in 0..=scan.parts.len() {
            if let Some(head) = scan.source_head(source, time_expired)? {
                scan.head_by_part.push(Reverse(head));
            }
        }
        Ok(scan)
    }
}

impl<F: Fs> RateReadScan<F> {
    fn source_head(
        &mut self,
        source: usize,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<Option<Head>> {
        let head = match self.parts.get_mut(source) {
            Some(part) => {
                if part.rows.is_empty() {
                    part.ensure_head(&self.filter, &mut self.scratch, time_expired)?;
                }
                part.rows.front()
            }
            None => self.staging.as_slice().first(),
        };
        Ok(head.map(|row| (row.id, row.timestamp, source)))
    }

    fn head(&mut self) -> Option<Head> {
        if self.first.is_none() {
            self.first = self.head_by_part.pop().map(|Reverse(head)| head);
        }
        self.first
    }

    // The previous winner is out of the heap. Its successor only competes
    // with the smallest remaining head, including source order on ties.
    fn advance(&mut self, mut next: Head) {
        if let Some(mut other) = self.head_by_part.peek_mut() {
            if other.0 < next {
                std::mem::swap(&mut other.0, &mut next);
                #[cfg(test)]
                {
                    self.heap_swaps += 1;
                }
            }
        }
        self.first = Some(next);
    }

    /// Fill one bounded, deduplicated series in timestamp order. A failed scan
    /// may have consumed half a series. Never expose that prefix or resume it.
    pub fn next_series(
        &mut self,
        out: &mut Vec<(i64, f64)>,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<Option<SeriesId>> {
        out.clear();
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let result = self.read_series(out, time_expired);
        if let Err(error) = &result {
            out.clear();
            self.failed = Some(error.clone());
        }
        result
    }

    fn read_series(
        &mut self,
        out: &mut Vec<(i64, f64)>,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<Option<SeriesId>> {
        if time_expired() {
            return Err(RateReadError::Timeout);
        }
        let Some((id, _, _)) = self.head() else {
            return Ok(None);
        };
        let mut latest = None::<Row>;
        let mut scanned = 0usize;
        while let Some((next, mut timestamp, source)) = self.head() {
            if next != id {
                break;
            }
            // Only the current winner moves. Leave equal timestamps to the
            // normal source tie-break, even if this source would win again.
            let stop = self
                .head_by_part
                .peek()
                .and_then(|Reverse((other, ts, _))| (*other == id).then_some(*ts));
            let mut rows = self.parts.get_mut(source).map(|part| &mut part.rows);
            self.first = None;
            let successor = loop {
                scanned += 1;
                if scanned % 256 == 0 && time_expired() {
                    self.first = Some((id, timestamp, source));
                    return Err(RateReadError::Timeout);
                }
                let (row, next) = match &mut rows {
                    Some(rows) => (rows.pop_front(), rows.front()),
                    None => (self.staging.next(), self.staging.as_slice().first()),
                };
                let row = row.ok_or(ContractError::CorruptFormat("missing rate scan head"))?;
                match latest {
                    Some(previous) if previous.timestamp == row.timestamp => {
                        if row.origin >= previous.origin {
                            latest = Some(row);
                        }
                    }
                    _ => {
                        if let Some(previous) = latest {
                            if out.len() + 1 == MAX_SERIES_POINTS {
                                return Err(RateReadError::Budget);
                            }
                            out.push((previous.timestamp, previous.value));
                        }
                        latest = Some(row);
                    }
                }
                let Some(next) = next else {
                    // Refill and validate the next page only after accepting this row.
                    break self.source_head(source, time_expired)?;
                };
                timestamp = next.timestamp;
                if next.id != id || stop.is_some_and(|limit| timestamp >= limit) {
                    break Some((next.id, timestamp, source));
                }
            };
            if let Some(head) = successor {
                self.advance(head);
            }
        }
        if let Some(row) = latest {
            out.push((row.timestamp, row.value));
        }
        Ok(Some(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::CrashFs;
    use hourwing_tablet_contract::{LabelTerm, SlotRange, ValueSelector};

    #[test]
    fn disk_matches_checks_the_full_id_and_falls_back_without_budget() {
        let first = SeriesId::encode(SlotId(0), 1).unwrap();
        let other_slot = SeriesId::encode(SlotId(1), 1).unwrap();
        let mut left = DiskMatches::ENTRY - 1;
        let mut disabled = DiskMatches::new(&mut left, 1);
        assert_eq!(left, DiskMatches::ENTRY - 1);
        assert!(disabled.get(first, || true));
        assert!(!disabled.get(first, || false));

        let mut left = MAX_SCAN_BYTES;
        let mut cache = DiskMatches::new(&mut left, 1);
        assert_eq!(
            MAX_SCAN_BYTES - left,
            cache.slots.capacity() * DiskMatches::ENTRY
        );
        assert!(cache.get(first, || true));
        assert!(cache.get(first, || panic!("positive hit")));
        assert!(!cache.get(other_slot, || false));
        assert!(!cache.get(other_slot, || panic!("negative hit")));
        assert!(cache.get(first, || true));
        assert_eq!(cache.hits, 2);
    }

    #[test]
    fn nonzero_start_timestamp_declines_only_when_the_request_enables_it() {
        let scope = ScopeId(1);
        let id = SeriesId::encode(SlotId(0), 1).unwrap();
        let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        let mut directory =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        directory
            .apply_series_def(
                SeriesDef::new(
                    scope,
                    id,
                    vec![CanonicalLabel::new("__name__", "requests_total").unwrap()],
                    origin,
                )
                .unwrap(),
            )
            .unwrap();
        let mut filter = RateFilter {
            directory: Arc::new(directory),
            scope,
            watermark: ReadWatermark::new(Epoch(1), TabletSeq(1)),
            range: TimeRange::inclusive(1, 1000).unwrap(),
            metric: "requests_total".to_owned(),
            use_start_timestamps: true,
            candidates: None,
        };
        let mut sample = TimedSample {
            series_id: id,
            timestamp_ms: 9,
            start_timestamp_ms: 2,
            origin,
            value: SampleValue::Float(5.0),
        };
        assert!(matches!(
            filter.row(&sample, &mut None, None),
            Err(RateReadError::Ineligible)
        ));
        filter.use_start_timestamps = false;
        assert!(filter.row(&sample, &mut None, None).unwrap().is_some());
        // A disk hit only reuses the label check, never sample eligibility.
        let mut left = MAX_SCAN_BYTES;
        let mut disk = DiskMatches::new(&mut left, 1);
        assert!(filter
            .row(&sample, &mut None, Some(&mut disk))
            .unwrap()
            .is_some());
        filter.use_start_timestamps = true;
        sample.origin = OriginSeq::new(Epoch(1), TabletSeq(2), 0);
        assert!(filter
            .row(&sample, &mut None, Some(&mut disk))
            .unwrap()
            .is_none());
        sample.origin = origin;
        assert!(matches!(
            filter.row(&sample, &mut None, Some(&mut disk)),
            Err(RateReadError::Ineligible)
        ));
        assert_eq!(disk.hits, 1);
    }

    #[test]
    fn merges_visible_float_pages_and_staging_in_origin_order() {
        check_rate_merge(false);
    }

    #[test]
    fn repeated_hot_points_do_not_trigger_a_full_cold_metric_index_build() {
        let scope = ScopeId(1);
        let cache = Arc::new(LabelCache::new(4096));
        let mut base = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        let id = |local| SeriesId::encode(SlotId(0), local).unwrap();
        let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        let metric = "requests_total";
        let definition = |local| {
            SeriesDef::new(
                scope,
                id(local),
                vec![
                    CanonicalLabel::new("__name__", if local == 1 { metric } else { "noise" })
                        .unwrap(),
                    CanonicalLabel::new("id", local.to_string()).unwrap(),
                ],
                origin,
            )
            .unwrap()
        };
        for local in 1..=4 {
            base.apply_series_def(definition(local)).unwrap();
        }
        let mut directory = selected_read::test_snapshot(base, Some(&cache));
        let scan = |snapshot: &Arc<ReplicaSeriesDirectory>, warm: bool| {
            let view = RateReadView::<CrashFs> {
                window: None,
                directory: snapshot.clone(),
                staging: StagingRows::from_iter((1..=60).flat_map(|tick| {
                    [1, 2].map(|local| {
                        (
                            scope,
                            TimedSample {
                                series_id: id(local),
                                timestamp_ms: tick * 5000,
                                start_timestamp_ms: 0,
                                origin,
                                value: SampleValue::Float(tick as f64),
                            },
                        )
                    })
                })),
                scope,
                watermark: ReadWatermark::new(Epoch(1), TabletSeq(1)),
                range: TimeRange::inclusive(0, 300_000).unwrap(),
                l0_parts: Arc::default(),
                l1_parts: Arc::default(),
                l0: vec![],
                l1: vec![],
                part_pages: Arc::new(PartPagesCache::new(1 << 20)),
            };
            let hits = cache.stats().hits;
            let mut read = view.prepare(metric.to_owned(), true, &|| false).unwrap();
            assert_eq!(cache.stats().hits - hits, u64::from(warm));
            assert!(read.filter.candidates.is_none());
            let mut points = Vec::new();
            assert_eq!(
                read.next_series(&mut points, &|| false).unwrap(),
                Some(id(1))
            );
            assert!(points
                .into_iter()
                .eq((1..=60).map(|tick| (tick * 5000, tick as f64))));
            assert_eq!(read.next_series(&mut Vec::new(), &|| false).unwrap(), None);
        };
        scan(&directory, false);
        assert_eq!(cache.stats().hot_bytes, 0);

        // An exact-label query has warmed this version of the posting.
        let clause = vec![LabelTerm::Require {
            name: b"__name__",
            values: ValueSelector::Exact(metric.as_bytes()),
        }];
        assert_eq!(
            directory.label_candidates(scope, &[clause]),
            Some(vec![id(1)])
        );
        let pinned = directory.clone();
        scan(&pinned, true);
        assert_eq!(cache.stats().hits, 1);
        let hot_bytes = cache.stats().hot_bytes;
        assert!(hot_bytes > 0);

        // Continuous arrivals invalidate the posting for the new version.
        // Old readers keep their own hit without another scan of the directory.
        for local in 5..=12 {
            directory
                .apply_shared_definition(&definition(local))
                .unwrap();
            scan(&directory, false);
            assert_eq!(cache.stats().hot_bytes, hot_bytes);
        }
        scan(&pinned, true);
    }

    #[test]
    fn rate_window_prunes_unrelated_parts_without_hiding_staged_or_l0_rows() {
        let fs = CrashFs::new();
        let root = Path::new("/rate-prune");
        fs.mkdir(root).unwrap();
        let scope = ScopeId(1);
        let tablet = TabletId(1);
        let cache = Arc::new(LabelCache::new(4096));
        let mut directory = ReplicaSeriesDirectory::with_label_cache(
            tablet,
            SlotRange::new(0, 127).unwrap(),
            Some(cache.clone()),
        );
        let active = |local| SeriesId::encode(SlotId(0), local).unwrap();
        let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        for local in 1..=4 {
            directory
                .apply_series_def(
                    SeriesDef::new(
                        scope,
                        active(local),
                        vec![
                            CanonicalLabel::new("__name__", "requests_total").unwrap(),
                            CanonicalLabel::new("pod", local.to_string()).unwrap(),
                        ],
                        origin,
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        // test_snapshot adds 60 IDs on slot 1 under another metric.
        let directory = selected_read::test_snapshot(directory, Some(&cache));
        let row = |series_id, tick: i64| TimedSample {
            series_id,
            timestamp_ms: tick * 5000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(tick as f64),
            origin,
        };
        let first = root.join("cold.l1");
        let history = write_l1_part_file(
            &fs,
            &first,
            L1PartBuildParams {
                part_id: 1,
                level: 1,
                tablet_id: tablet,
                scope_id: scope,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            (1..=60)
                .flat_map(|number| {
                    let id = SeriesId::encode(SlotId(1), number).unwrap();
                    (1..=60).map(move |tick| row(id, tick))
                })
                .collect(),
        )
        .unwrap();
        let recent = root.join("recent.l0");
        let hot = write_l0_part_file(
            &fs,
            &recent,
            2,
            tablet,
            BTreeMap::from([(scope, vec![row(active(1), 1), row(active(1), 2)])]),
            1,
        )
        .unwrap();
        let section = &hot.sections[0];
        let make_view = || RateReadView::<CrashFs> {
            window: None,
            directory: directory.clone(),
            staging: StagingRows::from_iter([
                (scope, row(active(2), 1)),
                (scope, row(active(2), 2)),
            ]),
            scope,
            watermark: ReadWatermark::new(Epoch(1), TabletSeq(1)),
            range: TimeRange::inclusive(0, 300_000).unwrap(),
            l0: vec![(
                2,
                PartHandle::Eager(fs.open(&recent, Open::READ).unwrap()),
                section.index_offset,
                section.index_len,
            )],
            l1: vec![(1, PartHandle::Eager(fs.open(&first, Open::READ).unwrap()))],
            l0_parts: Arc::new(BTreeMap::from([(2, hot.clone())])),
            l1_parts: Arc::new(BTreeMap::from([(1, history.clone())])),
            part_pages: Arc::new(PartPagesCache::new(1 << 20)),
        };
        let view = make_view();
        let budget = Arc::clone(&view.part_pages);
        let mut read = view
            .prepare("requests_total".into(), true, &|| false)
            .unwrap();
        let mut points = Vec::new();
        for local in 1..=2 {
            assert_eq!(
                read.next_series(&mut points, &|| false).unwrap(),
                Some(active(local))
            );
            assert_eq!(points, [(5000, 1.0), (10_000, 2.0)]);
        }
        assert_eq!(read.next_series(&mut points, &|| false).unwrap(), None);
        assert!(read.parts[0].part.pages().len() >= 2);
        assert_eq!(read.parts[0].decoded_pages, 0);
        assert_eq!(read.parts[1].decoded_pages, 1);
        let indexes = [&section.series_time_bounds, &history.series_time_bounds];
        assert_eq!(
            read.filter.candidates.as_deref(),
            Some([active(1)].as_slice())
        );
        assert!(read
            .filter
            .disk_candidates(&indexes, 0, &|| false)
            .unwrap()
            .is_none());
        assert!(matches!(
            read.filter
                .disk_candidates(&indexes, MAX_SCAN_BYTES, &|| true),
            Err(RateReadError::Timeout)
        ));
        // Fail the same scan while priming its first page, after charging both tables.
        assert!(!read.scratch.matches.slots.is_empty());
        let live = budget.stats().lookup_bytes;
        drop(read);
        assert_eq!(budget.stats().lookup_bytes, 0);
        let view = make_view();
        let budget = Arc::clone(&view.part_pages);
        let expired = || budget.stats().lookup_bytes == live;
        assert!(matches!(
            view.prepare("requests_total".into(), true, &expired),
            Err(RateReadError::Timeout)
        ));
        assert_eq!(budget.stats().lookup_bytes, 0);
        assert_eq!(cache.stats().hot_bytes, 0);
        let mut read = make_view()
            .prepare("historical".into(), true, &|| false)
            .unwrap();
        assert!(read.filter.candidates.is_none());
        for number in 1..=60 {
            let id = SeriesId::encode(SlotId(1), number).unwrap();
            assert_eq!(read.next_series(&mut points, &|| false).unwrap(), Some(id));
            assert_eq!(points.len(), 60);
        }
        assert_eq!(read.next_series(&mut points, &|| false).unwrap(), None);
        assert_eq!(cache.stats().hot_bytes, 0);
    }

    #[test]
    fn narrow_rate_skips_cold_posting_and_filters_pages_and_staging() {
        check_rate_merge(true);
    }

    const STALE: u64 = 0x7ff0_0000_0000_0002;

    fn rate_merge_scan(paged: bool) -> RateReadScan<CrashFs> {
        merge_with_budget(paged, Arc::new(PartPagesCache::new(1 << 20)))
    }

    fn merge_with_budget(paged: bool, part_pages: Arc<PartPagesCache>) -> RateReadScan<CrashFs> {
        let fs = CrashFs::new();
        let dir = Path::new("/rate");
        fs.mkdir(dir).unwrap();
        let scope = ScopeId(1);
        let quiet = ScopeId(2);
        let tablet = TabletId(1);
        let range = TimeRange::inclusive(1000, 3000).unwrap();
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(5));
        let id = |n| SeriesId::encode(SlotId(0), n).unwrap();
        let row = |n, timestamp, seq, value| TimedSample {
            series_id: id(n),
            timestamp_ms: timestamp,
            start_timestamp_ms: 0,
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
            value: SampleValue::Float(value),
        };
        let cache = paged.then(|| Arc::new(LabelCache::new(4096)));
        let mut directory = ReplicaSeriesDirectory::with_label_cache(
            tablet,
            SlotRange::new(0, 127).unwrap(),
            cache.clone(),
        );
        for (n, scope, metric) in [
            (1, scope, "requests_total"),
            (2, scope, "requests_total"),
            (3, quiet, "requests_total"),
            (4, scope, "ignored_total"),
        ] {
            directory
                .apply_series_def(
                    SeriesDef::new(
                        scope,
                        id(n),
                        vec![
                            CanonicalLabel::new("__name__", metric).unwrap(),
                            CanonicalLabel::new("id", n.to_string()).unwrap(),
                        ],
                        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let l0_name = dir.join("l0.part");
        let l1_name = dir.join("l1.part");
        let l0 = write_l0_part_file(
            &fs,
            &l0_name,
            1,
            tablet,
            BTreeMap::from([
                (
                    scope,
                    vec![
                        row(1, 2000, 3, 80.0),
                        row(2, 2010, 1, 7.0),
                        row(4, 2000, 1, f64::NAN),
                    ],
                ),
                (quiet, vec![row(3, 2000, 2, 1000.0)]),
            ]),
            1,
        )
        .unwrap();
        let l1 = write_l1_part_file(
            &fs,
            &l1_name,
            L1PartBuildParams {
                part_id: 2,
                level: 1,
                tablet_id: tablet,
                scope_id: scope,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            (1000..=1256)
                .map(|ts| row(1, ts, 1, ts as f64))
                .chain([row(1, 2000, 2, 40.0), row(1, 3000, 1, 120.0)])
                .collect(),
        )
        .unwrap();
        let section = l0.sections.iter().find(|s| s.scope_id == scope).unwrap();
        let rate = RateReadView::<CrashFs> {
            window: None,
            directory: selected_read::test_snapshot(directory, cache.as_deref()),
            staging: StagingRows::from_iter([
                (scope, row(1, 2000, 3, 90.0)),
                (scope, row(1, 3000, 6, 300.0)),
                (scope, row(2, 2300, 4, 25.0)),
                (scope, row(2, 2400, 4, 26.0)),
                (scope, row(2, 2400, 4, f64::from_bits(STALE))),
            ]),
            scope,
            watermark,
            range,
            l0: vec![(
                l0.part_id,
                PartHandle::Eager(fs.open(&l0_name, Open::READ).unwrap()),
                section.index_offset,
                section.index_len,
            )],
            l1: vec![(
                l1.part_id,
                PartHandle::Eager(fs.open(&l1_name, Open::READ).unwrap()),
            )],
            l0_parts: Arc::new(BTreeMap::from([(l0.part_id, l0.clone())])),
            l1_parts: Arc::new(BTreeMap::from([(l1.part_id, l1.clone())])),
            part_pages,
        };
        fs.unlink(&l0_name).unwrap();
        fs.unlink(&l1_name).unwrap();
        let scan = rate
            .prepare("requests_total".to_owned(), true, &|| false)
            .unwrap();
        if let Some(cache) = cache {
            assert!(scan.filter.candidates.is_none());
            assert_eq!(cache.stats().misses, 1);
            assert_eq!(cache.stats().hot_bytes, 0);
        }
        scan
    }

    #[test]
    fn refused_optional_caches_keep_every_point_and_recheck_the_snapshot() {
        let budget = Arc::new(PartPagesCache::new(1 << 20));
        let mut cached = merge_with_budget(false, Arc::clone(&budget));
        let candidate_bytes =
            cached.filter.candidates.as_ref().unwrap().capacity() * size_of::<SeriesId>();
        let charged =
            candidate_bytes + cached.scratch.matches.slots.capacity() * DiskMatches::ENTRY;
        assert_eq!(budget.stats().lookup_bytes, charged);
        let mut busy = budget.lookups();
        assert!(busy.resize((1 << 17) - charged));
        let mut uncached = merge_with_budget(false, Arc::clone(&budget));
        assert_eq!(budget.stats().lookup_misses, 2);
        drop(busy);
        assert_eq!(budget.stats().lookup_bytes, charged);
        assert!(uncached.filter.candidates.is_none());
        assert!(uncached.scratch.matches.slots.is_empty());
        let mut reference = Vec::new();
        let mut actual = Vec::new();
        loop {
            let id = cached.next_series(&mut reference, &|| false).unwrap();
            assert_eq!(uncached.next_series(&mut actual, &|| false).unwrap(), id);
            let bits = |&(timestamp, value): &(i64, f64)| (timestamp, value.to_bits());
            assert!(reference.iter().map(bits).eq(actual.iter().map(bits)));
            if id.is_none() {
                break;
            }
        }
        let mut left = candidate_bytes - 1;
        assert_eq!(cached.filter.retain_candidates(&mut left), 0);
        assert!(cached.filter.candidates.is_none());
        assert_eq!(left, candidate_bytes - 1);
        drop(cached);
        assert_eq!(budget.stats().lookup_bytes, 0);
    }

    #[test]
    fn advancing_the_winner_matches_full_sort_with_ties_and_exhausted_sources() {
        let mut scan = rate_merge_scan(false);
        for sources in [1, 2, 5, 32, MAX_PARTS + 1] {
            let mut streams = Vec::new();
            let mut sorted = Vec::new();
            scan.head_by_part.clear();
            for source in 0..sources {
                let mut stream = (0..(source % 23 + 1))
                    .map(|index| {
                        let id = SeriesId::encode(SlotId(0), 1 + (index / 8) as u64).unwrap();
                        let stamp = ((index % 8 + source % 3) / 2) as i64 - 1;
                        (id, stamp, source)
                    })
                    .collect::<Vec<_>>();
                sorted.extend_from_slice(&stream);
                stream.reverse();
                scan.head_by_part.push(Reverse(stream.pop().unwrap()));
                streams.push(stream);
            }
            sorted.sort_unstable();
            for expected in sorted {
                assert_eq!(scan.head(), Some(expected));
                let (_, _, source) = scan.first.take().unwrap();
                if let Some(next) = streams[source].pop() {
                    scan.advance(next);
                }
            }
            assert_eq!(scan.head(), None);
        }
    }

    #[test]
    fn timeout_before_point_256_discards_the_prefix_and_stops_the_scan() {
        let mut scan = rate_merge_scan(true);
        let polled = std::cell::Cell::new(false);
        let mut points = Vec::new();
        assert!(matches!(
            scan.next_series(&mut points, &|| polled.replace(true)),
            Err(RateReadError::Timeout)
        ));
        assert!(points.is_empty());
        assert!(matches!(
            scan.next_series(&mut points, &|| false),
            Err(RateReadError::Timeout)
        ));
        assert!(points.is_empty());
        let id = SeriesId::encode(SlotId(0), 1).unwrap();
        assert_eq!(scan.head(), Some((id, 1256, 0)));
        assert_eq!(scan.heap_swaps, 0);
    }

    fn buffered_scan(streams: &[Vec<Row>]) -> RateReadScan<CrashFs> {
        let mut scan = rate_merge_scan(false);
        let (staging, parts) = streams.split_last().unwrap();
        scan.staging = staging.clone().into_iter();
        scan.parts.truncate(parts.len());
        assert_eq!(scan.parts.len(), parts.len());
        for (part, rows) in scan.parts.iter_mut().zip(parts) {
            part.page = part.part.pages().len();
            part.rows = rows.iter().copied().collect();
        }
        scan.head_by_part.clear();
        for source in 0..streams.len() {
            let head = scan.source_head(source, &|| false).unwrap().unwrap();
            scan.head_by_part.push(Reverse(head));
        }
        scan
    }

    fn buffered_row(id: u64, timestamp: i64, seq: u64, value: f64) -> Row {
        Row {
            id: SeriesId::encode(SlotId(0), id).unwrap(),
            timestamp,
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
            value,
        }
    }

    #[test]
    fn buffered_runs_match_stable_point_sort_bit_for_bit() {
        let row = buffered_row;
        let streams = [
            (0..=300)
                .map(|ts| row(1, ts, 1, ts as f64))
                .chain([
                    row(1, 600, 1, 600.0),
                    row(1, 601, 4, 601.0),
                    row(2, i64::MIN, 1, -0.0),
                ])
                .collect::<Vec<_>>(),
            (300..=601)
                .map(|ts| row(1, ts, 1, -(ts as f64)))
                .chain([
                    row(1, 602, 1, 1.0),
                    row(1, 602, 1, f64::from_bits(STALE)),
                    row(2, i64::MAX, 1, 2.0),
                ])
                .collect(),
            vec![
                row(1, 100, 2, 1.0),
                row(1, 300, 1, -0.0),
                row(1, 601, 3, 5.0),
            ],
        ];
        for count in 1..=streams.len() {
            let sources = &streams[..count];
            let mut scan = buffered_scan(sources);
            let mut sorted: Vec<_> = sources.iter().flatten().copied().collect();
            // Stable sorting preserves source and stream order for equal origins.
            sorted.sort_by_key(|r| (r.key(), r.origin));
            let mut points = Vec::new();
            for series in sorted.chunk_by(|a, b| a.id == b.id) {
                let id = scan.next_series(&mut points, &|| false).unwrap();
                assert_eq!(id, Some(series[0].id));
                let expected = series
                    .chunk_by(|a, b| a.timestamp == b.timestamp)
                    .map(|ties| {
                        let last = ties.last().unwrap();
                        (last.timestamp, last.value.to_bits())
                    });
                assert!(points.iter().map(|(ts, v)| (*ts, v.to_bits())).eq(expected));
            }
            assert_eq!(scan.next_series(&mut points, &|| false).unwrap(), None);
        }
    }

    #[test]
    fn timeout_inside_a_run_counts_duplicates_and_keeps_the_unconsumed_head() {
        let mut scan = buffered_scan(&[
            vec![buffered_row(1, -1, 1, 0.0), buffered_row(1, 500, 1, 1.0)],
            (0..300)
                .map(|n| buffered_row(1, n / 2, 1, n as f64))
                .collect(),
        ]);
        let polled = std::cell::Cell::new(false);
        let mut points = Vec::new();
        assert!(matches!(
            scan.next_series(&mut points, &|| polled.replace(true)),
            Err(RateReadError::Timeout)
        ));
        assert!(points.is_empty());
        let first = scan.staging.as_slice()[0];
        assert_eq!(first.value.to_bits(), 254.0_f64.to_bits());
        assert_eq!(scan.head(), Some((first.id, 127, 1)));
    }

    #[test]
    fn point_budget_precedes_the_next_page_timeout() {
        for total in [MAX_SERIES_POINTS, MAX_SERIES_POINTS + 1] {
            let mut scan = buffered_scan(&[
                vec![buffered_row(1, 0, 1, 0.0), buffered_row(1, 1, 1, 1.0)],
                (2..total)
                    .rev()
                    .map(|n| buffered_row(1, -(n as i64), 1, 1.0))
                    .collect(),
            ]);
            // Leave a real page pending after the final two buffered points.
            scan.parts[0].page = 0;
            let polls = std::cell::Cell::new(0);
            let mut points = Vec::new();
            let result = scan.next_series(&mut points, &|| {
                polls.set(polls.get() + 1);
                polls.get() > 1 + MAX_SERIES_POINTS / 256
            });
            assert!(points.is_empty());
            if total == MAX_SERIES_POINTS {
                assert!(matches!(result, Err(RateReadError::Timeout)));
                assert_eq!(scan.parts[0].page, 1);
            } else {
                assert!(matches!(result, Err(RateReadError::Budget)));
                assert_eq!(scan.parts[0].page, 0);
            }
        }
    }

    #[test]
    fn a_series_that_exceeds_the_point_budget_cannot_be_resumed_or_return_a_prefix() {
        let id = SeriesId::encode(SlotId(0), 7).unwrap();
        for count in [MAX_SERIES_POINTS, MAX_SERIES_POINTS + 1] {
            let mut scan = rate_merge_scan(false);
            scan.parts.clear();
            scan.head_by_part.clear();
            scan.first = Some((id, 1, 0));
            scan.staging = (1..=count)
                .map(|n| Row {
                    id,
                    timestamp: n as i64,
                    origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                    value: n as f64,
                })
                .collect::<Vec<_>>()
                .into_iter();
            let mut points = vec![(0, 0.0)];
            if count == MAX_SERIES_POINTS {
                assert_eq!(scan.next_series(&mut points, &|| false).unwrap(), Some(id));
                assert_eq!(points.len(), count);
                assert_eq!(scan.next_series(&mut points, &|| false).unwrap(), None);
                assert!(points.is_empty());
            } else {
                for _ in 0..2 {
                    assert!(matches!(
                        scan.next_series(&mut points, &|| false),
                        Err(RateReadError::Budget)
                    ));
                    assert!(points.is_empty());
                }
            }
        }
    }

    fn check_rate_merge(paged: bool) {
        let id = |n| SeriesId::encode(SlotId(0), n).unwrap();
        let mut scan = rate_merge_scan(paged);
        // Both L1 and L0 contain ID 1. Staging has its own candidate filter.
        assert_eq!(scan.scratch.matches.hits, 1);
        let mut points = Vec::new();
        assert_eq!(
            scan.next_series(&mut points, &|| false).unwrap(),
            Some(id(1))
        );
        assert!(points.iter().copied().eq((1001..=1256)
            .map(|ts| (ts, ts as f64))
            .chain([(2000, 90.0), (3000, 120.0)])));
        assert_eq!(scan.heap_swaps, 3);
        assert_eq!(
            scan.next_series(&mut points, &|| false).unwrap(),
            Some(id(2))
        );
        assert_eq!(points.len(), 3);
        assert_eq!(points[..2], [(2010, 7.0), (2300, 25.0)]);
        assert_eq!((points[2].0, points[2].1.to_bits()), (2400, STALE));
        assert_eq!(scan.next_series(&mut points, &|| false).unwrap(), None);
        assert_eq!(scan.heap_swaps, 3);
    }
}
