// SPDX-License-Identifier: Apache-2.0

//! A bounded, ID-ordered page merge for a single scope and exact counter
//! metric. Each relevant page is decoded once per tablet read.

use super::*;
use crate::codec::{
    PageIndexEntry, MAX_DECOMPRESSED_META_BYTES, MAX_DECOMPRESSED_PAGE_BYTES, MAX_SAMPLES_PER_PAGE,
};
use crate::part_pages::{keep_listed, PageBuffers, PartPages, PartPagesCache};
use hourwing_faultfs::read_exact_at;
use hourwing_tablet_contract::parts::SeriesTimeIndex;
use hourwing_tablet_contract::{LabelTerm, SampleValue, ValueSelector};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::mem::size_of;

const MAX_PARTS: usize = 128;
const MAX_SERIES_POINTS: usize = 4096;
const MAX_SCAN_BYTES: usize = 64 << 20;
const FOOTER_BYTES: u64 = 32;

#[derive(Debug)]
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
    directory: Arc<ReplicaSeriesDirectory>,
    staging: StagingRows,
    scope: ScopeId,
    watermark: ReadWatermark,
    range: TimeRange,
    /// The pinned catalogs, which describe every pinned part below.
    l0_parts: Arc<BTreeMap<u64, L0PartMeta>>,
    l1_parts: Arc<BTreeMap<u64, SingleScopePartMeta>>,
    /// `(part ID, file, section index offset, section index length)`.
    l0: Vec<(u64, F::File, u64, u64)>,
    l1: Vec<(u64, F::File)>,
    part_pages: Arc<PartPagesCache>,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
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
        let open = |name| {
            self.fs
                .open(&self.root.join(name), Open::READ)
                .map_err(|error| storage_io("open rate scan part", error))
        };
        let mut l0 = Vec::new();
        let mut l1 = Vec::new();
        for part in state.l0_parts.values() {
            if let Some(section) = part
                .sections
                .iter()
                .find(|s| s.scope_id == scope && s.section_time_range.intersect(range).is_some())
            {
                if l0.len() == MAX_PARTS {
                    return Err(RateReadError::Budget);
                }
                l0.push((
                    part.part_id,
                    open(l0_part_filename(part.part_id))?,
                    section.index_offset,
                    section.index_len,
                ));
            }
        }
        for part in state.l1_parts.values() {
            if part.scope_id == scope && part.time_window.intersect(range).is_some() {
                if l0.len() + l1.len() == MAX_PARTS {
                    return Err(RateReadError::Budget);
                }
                l1.push((part.part_id, open(l1_part_filename(part.part_id))?));
            }
        }
        Ok(RateReadView {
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
    ) -> ReadResult<Option<Row>> {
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
            } = scratch;
            self.part
                .read(page, filter.candidates.as_deref(), buffers, rows)?;
            #[cfg(test)]
            {
                self.decoded_pages += 1;
            }
            for sample in rows.iter() {
                let Some(row) = filter.row(sample, &mut match_cache)? else {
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
        Ok(self.rows.front().copied())
    }
}

/// Reusable page buffers and decoded rows of one scan.
#[derive(Default)]
struct ScanBuffers {
    page: PageBuffers,
    rows: Vec<TimedSample>,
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
                let indexed = self
                    .candidates
                    .as_ref()
                    .is_none_or(|ids| ids.binary_search(&sample.series_id).is_ok());
                let matches = indexed
                    && self.directory.matches_metric_visible(
                        sample.series_id,
                        self.scope,
                        self.watermark,
                        &self.metric,
                    );
                (sample.series_id, matches)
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

pub struct RateReadScan<F: Fs> {
    filter: RateFilter,
    parts: Vec<PartScan<F::File>>,
    staging: std::vec::IntoIter<Row>,
    head_by_part: BinaryHeap<Reverse<(SeriesId, i64, usize)>>,
    scratch: ScanBuffers,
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

    pub fn prepare(
        self,
        metric: String,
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
        // A busy five-minute range can contain millions of samples from
        // a few IDs. Use eager and cached postings, but never walk a paged
        // directory to build one on a miss. RateFilter checks every ID it
        // encounters in the time window against this exact read version.
        let candidates = self.directory.label_candidates_with_scan_check(
            self.scope,
            &[vec![LabelTerm::Require {
                name: b"__name__",
                values: ValueSelector::Exact(metric.as_bytes()),
            }]],
            || self.directory.paged_identities() == 0,
        );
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
            if idx % 1024 == 0 && time_expired() {
                return Err(RateReadError::Timeout);
            }
            if *scope == filter.scope {
                if let Some(row) = filter.row(&sample, &mut match_cache)? {
                    charge(&mut left, size_of::<Row>() * 3)?;
                    staging.push(row);
                }
            }
        }
        if filter.candidates.is_none() && disk_samples >= MAX_SAMPLES_PER_PAGE as u64 {
            filter.candidates = filter.disk_candidates(&indexes, left, time_expired)?;
        }
        // Stable ordering preserves the last staged sample on an exact origin tie.
        staging.sort_by_key(|row| row.key());
        let mut scan = RateReadScan {
            filter,
            parts,
            staging: staging.into_iter(),
            scratch: ScanBuffers::default(),
            head_by_part: BinaryHeap::new(),
        };
        for source in 0..=scan.parts.len() {
            scan.push_head(source, time_expired)?;
        }
        Ok(scan)
    }
}

impl<F: Fs> RateReadScan<F> {
    fn push_head(&mut self, source: usize, time_expired: &impl Fn() -> bool) -> ReadResult<()> {
        let head = match self.parts.get_mut(source) {
            Some(part) => part.ensure_head(&self.filter, &mut self.scratch, time_expired)?,
            None => self.staging.as_slice().first().copied(),
        };
        if let Some(row) = head {
            self.head_by_part
                .push(Reverse((row.id, row.timestamp, source)));
        }
        Ok(())
    }

    /// Fill one bounded, deduplicated series in timestamp order.
    pub fn next_series(
        &mut self,
        out: &mut Vec<(i64, f64)>,
        time_expired: &impl Fn() -> bool,
    ) -> ReadResult<Option<SeriesId>> {
        if time_expired() {
            return Err(RateReadError::Timeout);
        }
        out.clear();
        let Some(Reverse((id, _, _))) = self.head_by_part.peek().copied() else {
            return Ok(None);
        };
        let mut latest = None::<Row>;
        let mut scanned = 0usize;
        while let Some(Reverse((next, _, source))) = self.head_by_part.peek().copied() {
            if next != id {
                break;
            }
            scanned += 1;
            if scanned % 256 == 0 && time_expired() {
                return Err(RateReadError::Timeout);
            }
            self.head_by_part.pop();
            let row = match self.parts.get_mut(source) {
                Some(part) => part.rows.pop_front(),
                None => self.staging.next(),
            }
            .ok_or(ContractError::CorruptFormat("missing rate scan head"))?;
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
            self.push_head(source, time_expired)?;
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
    use hourwing_tablet_contract::SlotRange;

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
        let sample = TimedSample {
            series_id: id,
            timestamp_ms: 9,
            start_timestamp_ms: 2,
            origin,
            value: SampleValue::Float(5.0),
        };
        assert!(matches!(
            filter.row(&sample, &mut None),
            Err(RateReadError::Ineligible)
        ));
        filter.use_start_timestamps = false;
        assert!(filter.row(&sample, &mut None).unwrap().is_some());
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
            let mut read = view.prepare(metric.to_owned(), true, &|| false).unwrap();
            assert_eq!(read.filter.candidates.is_some(), warm);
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
                fs.open(&recent, Open::READ).unwrap(),
                section.index_offset,
                section.index_len,
            )],
            l1: vec![(1, fs.open(&first, Open::READ).unwrap())],
            l0_parts: Arc::new(BTreeMap::from([(2, hot.clone())])),
            l1_parts: Arc::new(BTreeMap::from([(1, history.clone())])),
            part_pages: Arc::new(PartPagesCache::new(1 << 20)),
        };
        let mut read = make_view()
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

    fn check_rate_merge(paged: bool) {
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
            vec![
                row(1, 1000, 1, 10.0),
                row(1, 2000, 2, 40.0),
                row(1, 3000, 1, 120.0),
            ],
        )
        .unwrap();
        let section = l0.sections.iter().find(|s| s.scope_id == scope).unwrap();
        let rate = RateReadView::<CrashFs> {
            directory: selected_read::test_snapshot(directory, cache.as_deref()),
            staging: StagingRows::from_iter([
                (scope, row(1, 2000, 3, 90.0)),
                (scope, row(1, 3000, 6, 300.0)),
                (scope, row(2, 2300, 4, 25.0)),
            ]),
            scope,
            watermark,
            range,
            l0: vec![(
                l0.part_id,
                fs.open(&l0_name, Open::READ).unwrap(),
                section.index_offset,
                section.index_len,
            )],
            l1: vec![(l1.part_id, fs.open(&l1_name, Open::READ).unwrap())],
            l0_parts: Arc::new(BTreeMap::from([(l0.part_id, l0.clone())])),
            l1_parts: Arc::new(BTreeMap::from([(l1.part_id, l1.clone())])),
            part_pages: Arc::new(PartPagesCache::new(1 << 20)),
        };
        fs.unlink(&l0_name).unwrap();
        fs.unlink(&l1_name).unwrap();
        let mut scan = rate
            .prepare("requests_total".to_owned(), true, &|| false)
            .unwrap();
        if let Some(cache) = cache {
            assert!(scan.filter.candidates.is_none());
            assert_eq!(cache.stats().misses, 1);
            assert_eq!(cache.stats().hot_bytes, 0);
        }
        let mut points = Vec::new();
        assert_eq!(
            scan.next_series(&mut points, &|| false).unwrap(),
            Some(id(1))
        );
        assert_eq!(points, [(2000, 90.0), (3000, 120.0)]);
        assert_eq!(
            scan.next_series(&mut points, &|| false).unwrap(),
            Some(id(2))
        );
        assert_eq!(points, [(2010, 7.0), (2300, 25.0)]);
        assert_eq!(scan.next_series(&mut points, &|| false).unwrap(), None);
    }
}
