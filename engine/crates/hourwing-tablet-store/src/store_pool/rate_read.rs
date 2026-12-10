// SPDX-License-Identifier: Apache-2.0

//! A bounded, ID-ordered page merge for a single scope and exact counter
//! metric. Each relevant page is decoded once per tablet read.

use super::*;
use crate::codec::{
    PageIndexEntry, MAX_DECOMPRESSED_META_BYTES, MAX_DECOMPRESSED_PAGE_BYTES, MAX_SAMPLES_PER_PAGE,
};
use crate::l0_part::{L0DecodedSectionIndex, L0SectionSummary};
use hourwing_faultfs::read_exact_at;
use hourwing_tablet_contract::SampleValue;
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
    l0: Vec<(F::File, u64, u64)>,
    l1: Vec<F::File>,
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
                l1.push(open(l1_part_filename(part.part_id))?);
            }
        }
        Ok(RateReadView {
            directory: Arc::clone(&state.directory),
            staging: state.staging_samples.clone(),
            scope,
            watermark,
            range,
            l0,
            l1,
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

enum Part<F: File> {
    L0(L0PartReader<F>, L0SectionSummary, L0DecodedSectionIndex),
    L1(L1PartReader<F>),
}

impl<F: File> Part<F> {
    fn pages(&self) -> &[PageIndexEntry] {
        match self {
            Self::L0(_, _, index) => &index.pages,
            Self::L1(reader) => reader.pages(),
        }
    }

    fn read(&self, page: &PageIndexEntry, scratch: &mut Vec<u8>) -> Result<Vec<TimedSample>> {
        match self {
            Self::L0(reader, section, _) => reader.read_page(section, page, scratch),
            Self::L1(reader) => reader.read_page(page, scratch),
        }
    }
}

struct PartScan<F: File> {
    part: Part<F>,
    page: usize,
    previous: Option<(SeriesId, i64)>,
    rows: VecDeque<Row>,
}

impl<F: File> PartScan<F> {
    fn new(part: Part<F>) -> Self {
        Self {
            part,
            page: 0,
            previous: None,
            rows: VecDeque::new(),
        }
    }

    fn ensure_head(
        &mut self,
        filter: &RateFilter,
        scratch: &mut Vec<u8>,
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
            if page.sample_count as usize > MAX_SAMPLES_PER_PAGE
                || page.byte_len as usize > MAX_DECOMPRESSED_PAGE_BYTES + (1 << 20)
            {
                return Err(RateReadError::Budget);
            }
            let mut match_cache = None;
            for sample in self.part.read(page, scratch)? {
                let Some(row) = filter.row(&sample, &mut match_cache)? else {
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

struct RateFilter {
    directory: Arc<ReplicaSeriesDirectory>,
    scope: ScopeId,
    watermark: ReadWatermark,
    range: TimeRange,
    metric: String,
    use_start_timestamps: bool,
}

impl RateFilter {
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
                let matches = self.directory.matches_metric_visible(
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
    scratch: Vec<u8>,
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
        // Preserve the L1, then L0, then staging tie order of the normal read.
        for file in self.l1 {
            if time_expired() {
                return Err(RateReadError::Timeout);
            }
            let (at, len) = footer_span(&file)?;
            reserve_frame(&file, at, len, &mut left)?;
            parts.push(PartScan::new(Part::L1(L1PartReader::open(file)?)));
        }
        for (file, at, len) in self.l0 {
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
            let reader = L0PartReader::open(file)?;
            let section = reader
                .summary_for_scope(self.scope)
                .copied()
                .ok_or(ContractError::CorruptFormat("rate scan section missing"))?;
            if section.index_offset != at || section.index_len != len {
                return Err(
                    ContractError::CorruptFormat("rate scan section index mismatch").into(),
                );
            }
            let index =
                reader
                    .read_section_index(self.scope)?
                    .ok_or(ContractError::CorruptFormat(
                        "rate scan section index missing",
                    ))?;
            parts.push(PartScan::new(Part::L0(reader, section, index)));
        }
        let filter = RateFilter {
            directory: self.directory,
            scope: self.scope,
            watermark: self.watermark,
            range: self.range,
            metric,
            use_start_timestamps,
        };
        let mut staging = Vec::new();
        let mut match_cache = None;
        for (idx, (scope, sample)) in self.staging.iter().enumerate() {
            if idx % 1024 == 0 && time_expired() {
                return Err(RateReadError::Timeout);
            }
            if *scope == filter.scope {
                if let Some(row) = filter.row(sample, &mut match_cache)? {
                    charge(&mut left, size_of::<Row>() * 3)?;
                    staging.push(row);
                }
            }
        }
        // Stable ordering preserves the last staged sample on an exact origin tie.
        staging.sort_by_key(|row| row.key());
        let mut scan = RateReadScan {
            filter,
            parts,
            staging: staging.into_iter(),
            scratch: Vec::new(),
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
        let mut directory = ReplicaSeriesDirectory::new(tablet, SlotRange::new(0, 127).unwrap());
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
        write_l1_part_file(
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
            directory: Arc::new(directory),
            staging: StagingRows::from_iter([
                (scope, row(1, 2000, 3, 90.0)),
                (scope, row(1, 3000, 6, 300.0)),
                (scope, row(2, 2300, 4, 25.0)),
            ]),
            scope,
            watermark,
            range,
            l0: vec![(
                fs.open(&l0_name, Open::READ).unwrap(),
                section.index_offset,
                section.index_len,
            )],
            l1: vec![fs.open(&l1_name, Open::READ).unwrap()],
        };
        fs.unlink(&l0_name).unwrap();
        fs.unlink(&l1_name).unwrap();
        let mut scan = rate
            .prepare("requests_total".to_owned(), true, &|| false)
            .unwrap();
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
