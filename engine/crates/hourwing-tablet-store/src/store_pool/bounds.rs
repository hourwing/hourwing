// SPDX-License-Identifier: Apache-2.0
//! Share a scratch image across parts. Catalog snapshots and pinned readers see
//! identical immutable indexes even when the image is installed mid-query.
use super::*;
use hourwing_faultfs::{PageFile, PageKind};
use hourwing_tablet_contract::parts::{
    BoundsSealCounts, SeriesTimeBatch, SeriesTimeIndex, SeriesTimeSharedPack,
};
use std::time::{Duration, Instant};

const TABLETS_PER_STEP: usize = 32;
const BLOCKS_PER_STEP: usize = 2048;
const BYTES_PER_STEP: usize = 4 << 20;
// A cold catalog must not consume the useful block budget or turn a maintenance
// step into an unbounded walk over part headers.
const PROBES_PER_STEP: usize = 4 * BLOCKS_PER_STEP;
// Coalesce small bounds backings (< 4 MiB) and fragmented/uncaptured backings
// into consolidated SharedPageBatch(PageKind::Bounds) images up to 8 MiB so
// bounds live FDs stay an order of magnitude below the per-node descriptor cap.
const REPACK_TARGET_BACKING_BYTES: usize = 4 << 20;
const REPACK_BATCH_BYTES: usize = 8 << 20;
const MIN_SMALL_BACKINGS_TO_COALESCE: usize = 4;
const FRAGMENTATION_MIN_WASTE_BYTES: usize = 256 << 10;
const REPACK_SWEEP_INTERVAL: u8 = 16;

/// Pool-wide logical index payload. Gauges cover the current catalog only.
/// Counters start at open and exclude temporary part readers and catalog clones.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SeriesTimeBoundsStats {
    pub indexes: u64,
    /// Block and index headers remain on the heap when their payload is paged.
    pub header_bytes: u64,
    pub packed_bytes: u64,
    /// Packed bytes backed by heap storage, excluding headers and detached read pins.
    pub heap_bytes: u64,
    /// New L0 sections and L1 parts installed since open, including compaction outputs.
    pub created_indexes: u64,
    pub created_bytes: u64,
    /// Indexes reconstructed from the manifest and part files on this open.
    pub recovered_indexes: u64,
    pub recovered_bytes: u64,
    /// Largest outstanding packed payload seen at recovery visitor boundaries.
    pub recovery_peak_heap_bytes: u64,
    /// Successful scratch seals, including batches shared across many tablets.
    pub files_created: u64,
    pub paged_blocks: u64,
    pub paged_bytes: u64,
    pub failures: u64,
    /// Attempts on a backend without page writers, excluded from failures.
    pub unsupported: u64,
}

impl SeriesTimeBoundsStats {
    pub(super) fn created(&mut self, index: &SeriesTimeIndex) {
        self.created_indexes += 1;
        self.created_bytes += index.packed_bytes() as u64;
    }

    pub(super) fn published(&mut self, l0: &L0, l1: &L1, first: u64) {
        for (_, part) in l0.range(first..) {
            for section in &part.sections {
                self.created(&section.series_time_bounds);
            }
        }
        for (_, part) in l1.range(first..) {
            self.created(&part.series_time_bounds);
        }
    }

    pub(super) fn record(&mut self, transfer: Transfer) {
        match transfer {
            Transfer::Sealed(counts) => {
                self.files_created += 1;
                self.paged_blocks += counts.heap_blocks as u64;
                self.paged_bytes += counts.heap_bytes as u64;
            }
            Transfer::Failed => self.failures += 1,
            Transfer::Unsupported => self.unsupported += 1,
            Transfer::Empty => {}
        }
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// One cached byte count per L0 section or L1 part. No page faults or block locks.
    pub fn series_time_bounds_stats(&self) -> SeriesTimeBoundsStats {
        let mut stats = self.bounds_stats;
        for state in self.tablets.values() {
            let l0 = state
                .l0_parts
                .values()
                .flat_map(|part| &part.sections)
                .map(|section| &section.series_time_bounds);
            let l1 = state.l1_parts.values().map(|part| &part.series_time_bounds);
            for index in l0.chain(l1) {
                stats.indexes += 1;
                stats.header_bytes += index.header_bytes() as u64;
                stats.packed_bytes += index.packed_bytes() as u64;
                stats.heap_bytes += index.heap_bytes() as u64;
            }
        }
        stats
    }
}

#[derive(Clone, Copy, Default)]
pub(super) enum Transfer {
    #[default]
    Empty,
    Sealed(BoundsSealCounts),
    Failed,
    Unsupported,
}

fn transfer_batch<F: Fs>(fs: &F, root: &Path, batch: SeriesTimeBatch) -> Transfer {
    if batch.bytes() == 0 {
        return Transfer::Empty;
    }
    match fs.page_writer(root) {
        Ok(Some(writer)) => match batch.seal_with_counts(writer) {
            Ok((heap_blocks, heap_bytes)) => Transfer::Sealed(BoundsSealCounts {
                heap_blocks,
                heap_bytes,
                repacked_indexes: 0,
                repacked_bytes: 0,
            }),
            Err(_) => Transfer::Failed,
        },
        Ok(None) => Transfer::Unsupported,
        Err(_) => Transfer::Failed,
    }
}

fn transfer_pack<F: Fs>(fs: &F, root: &Path, pack: SeriesTimeSharedPack) -> Transfer {
    if pack.is_empty() {
        return Transfer::Empty;
    }
    match fs.page_writer(root) {
        Ok(Some(writer)) => match pack.seal_with_counts(writer) {
            Ok(counts) => Transfer::Sealed(counts),
            Err(_) => Transfer::Failed,
        },
        Ok(None) => Transfer::Unsupported,
        Err(_) => Transfer::Failed,
    }
}

fn budget(config: &TabletPoolConfig) -> Option<usize> {
    config.label_cache_bytes.map(|bytes| bytes / 4)
}

#[derive(Clone, Copy, Default)]
struct Cursor {
    tablet: TabletId,
    l1: bool,
    part: u64,
    section: usize,
    block: usize,
}

#[derive(Default)]
pub(super) struct Pager {
    next: Option<Cursor>,
    remaining: usize,
    // High-water / low-water hysteresis: once heap crosses `budget`, one drain
    // sweep brings it down to `0.75 * budget` and then resets so new parts can
    // accumulate up to `0.25 * budget` without burning a new FD every sweep.
    draining: bool,
    in_drain_sweep: bool,
    sweeps_since_repack: u8,
    seals_since_repack: u16,
    last_uncaptured_seen: u64,
    failed_at: Option<Instant>,
    unsupported: bool,
}

type L0 = Arc<BTreeMap<u64, L0PartMeta>>;
type L1 = Arc<BTreeMap<u64, SingleScopePartMeta>>;

pub(super) struct Scan {
    catalogs: BTreeMap<TabletId, (L0, L1)>,
    repack_catalogs: Option<BTreeMap<TabletId, (L0, L1)>>,
    next: Option<Cursor>,
}

impl Scan {
    // Prefer the compacted/checkpointed catalog over input parts due for retirement.
    pub(super) fn replace(&mut self, id: TabletId, l0: &L0, l1: &L1) {
        if let Some(catalog) = self.catalogs.get_mut(&id) {
            *catalog = (l0.clone(), l1.clone());
        }
        if let Some(repack) = &mut self.repack_catalogs {
            if let Some(catalog) = repack.get_mut(&id) {
                *catalog = (l0.clone(), l1.clone());
            }
        }
    }
}

struct BackingGroup<'a> {
    has_backing_fd: bool,
    mappings: BTreeMap<usize, usize>,
    live_packed_bytes: usize,
    indexes: Vec<(bool, &'a SeriesTimeIndex)>,
}

impl Pager {
    /// Pin only the catalog roots under the pool lock. The byte allowance is
    /// shared across the entire sweep, including inactive and retained tablets.
    pub(super) fn snapshot(
        &mut self,
        config: &TabletPoolConfig,
        tablets: &BTreeMap<TabletId, DiskTabletState>,
    ) -> Option<Scan> {
        let budget = budget(config)?;
        if self.unsupported
            || self
                .failed_at
                .is_some_and(|at| at.elapsed() < Duration::from_secs(30))
        {
            return None;
        }
        let mut repack_catalogs = None;
        if self.next.is_none() {
            if std::mem::take(&mut self.draining) {
                self.remaining = budget - budget / 4;
                self.in_drain_sweep = true;
            } else {
                self.remaining = budget;
                self.in_drain_sweep = false;
            }
            let snap = PageFile::metrics_snapshot();
            let bm = snap.kind(PageKind::Bounds);
            let fd_pressure = snap.fd_limit > 0 && snap.live_fds * 4 >= snap.fd_limit * 3;
            let new_uncaptured = bm.uncaptured_total > self.last_uncaptured_seen;
            let small_threshold = if fd_pressure {
                2
            } else {
                MIN_SMALL_BACKINGS_TO_COALESCE as u16
            };
            let check_repack = new_uncaptured
                || (fd_pressure && bm.captured_fds >= 2)
                || self.seals_since_repack >= small_threshold
                || self.sweeps_since_repack >= REPACK_SWEEP_INTERVAL;
            if check_repack {
                self.sweeps_since_repack = 0;
                repack_catalogs = Some(
                    tablets
                        .iter()
                        .map(|(&id, state)| (id, (state.l0_parts.clone(), state.l1_parts.clone())))
                        .collect(),
                );
            } else {
                self.sweeps_since_repack = self.sweeps_since_repack.saturating_add(1);
            }
        }
        let mut states = tablets.range(self.next.unwrap_or_default().tablet..);
        let catalogs = states
            .by_ref()
            .take(TABLETS_PER_STEP)
            .map(|(&id, state)| (id, (state.l0_parts.clone(), state.l1_parts.clone())))
            .collect();
        let next = states.next().map(|(&tablet, _)| Cursor {
            tablet,
            ..Cursor::default()
        });
        Some(Scan {
            catalogs,
            repack_catalogs,
            next,
        })
    }

    fn plan_repack(
        &mut self,
        catalogs: &BTreeMap<TabletId, (L0, L1)>,
        pack: &mut SeriesTimeSharedPack,
    ) {
        let mut groups: BTreeMap<u64, BackingGroup<'_>> = BTreeMap::new();
        for (l0, l1) in catalogs.values() {
            let l0_iter = l0
                .values()
                .flat_map(|meta| meta.sections.iter())
                .map(|sec| (false, &sec.series_time_bounds));
            let l1_iter = l1.values().map(|meta| (true, &meta.series_time_bounds));
            for (is_l1, index) in l0_iter.chain(l1_iter) {
                if index.heap_bytes() != 0 {
                    continue;
                }
                let packed = index.packed_bytes();
                if packed == 0 {
                    continue;
                }
                let mut seen_groups = [0u64; 8];
                let mut seen_groups_len = 0usize;
                let _ = index.visit_paged_backings(|b| {
                    let g = groups.entry(b.group_key).or_insert_with(|| BackingGroup {
                        has_backing_fd: b.has_backing_fd,
                        mappings: BTreeMap::new(),
                        live_packed_bytes: 0,
                        indexes: Vec::new(),
                    });
                    g.has_backing_fd &= b.has_backing_fd;
                    g.mappings.entry(b.mapping_key).or_insert(b.mapped_bytes);
                    if !seen_groups[..seen_groups_len].contains(&b.group_key) {
                        if seen_groups_len < seen_groups.len() {
                            seen_groups[seen_groups_len] = b.group_key;
                            seen_groups_len += 1;
                        }
                        g.live_packed_bytes = g.live_packed_bytes.saturating_add(packed);
                        g.indexes.push((is_l1, index));
                    }
                });
            }
        }

        let snap = PageFile::metrics_snapshot();
        let bm = snap.kind(PageKind::Bounds);
        self.last_uncaptured_seen = bm.uncaptured_total;
        self.seals_since_repack = 0;
        let fd_pressure = snap.fd_limit > 0 && snap.live_fds * 4 >= snap.fd_limit * 3;
        let small_threshold = if fd_pressure {
            2
        } else {
            MIN_SMALL_BACKINGS_TO_COALESCE
        };

        let mut uncaptured = Vec::new();
        let mut fragmented = Vec::new();
        let mut small = Vec::new();
        for group in groups.into_values() {
            let mapped: usize = group.mappings.values().copied().sum();
            if group.live_packed_bytes == 0 || mapped == 0 {
                continue;
            }
            if !group.has_backing_fd {
                uncaptured.push(group);
            } else {
                let waste = mapped.saturating_sub(group.live_packed_bytes);
                if group.live_packed_bytes.saturating_mul(2) < mapped
                    && waste >= FRAGMENTATION_MIN_WASTE_BYTES
                {
                    fragmented.push(group);
                } else if mapped < REPACK_TARGET_BACKING_BYTES {
                    small.push(group);
                }
            }
        }
        uncaptured.sort_unstable_by_key(|g| g.live_packed_bytes);
        fragmented.sort_unstable_by_key(|g| g.live_packed_bytes);
        small.sort_unstable_by_key(|g| g.live_packed_bytes);

        let has_heap = pack.heap_bytes() > 0;
        let coalesce_small = !uncaptured.is_empty()
            || !fragmented.is_empty()
            || small.len() + usize::from(has_heap) >= small_threshold;

        let mut remaining = REPACK_BATCH_BYTES.saturating_sub(pack.total_bytes());
        let mut enqueue = |group: BackingGroup<'_>, must_progress: bool| {
            if group.live_packed_bytes > remaining && !(must_progress && pack.is_empty()) {
                return;
            }
            for (is_l1, index) in group.indexes {
                pack.push_repack(is_l1, index);
            }
            remaining = remaining.saturating_sub(group.live_packed_bytes);
        };

        for group in uncaptured {
            enqueue(group, true);
        }
        for group in fragmented {
            enqueue(group, true);
        }
        if coalesce_small {
            for group in small {
                enqueue(group, false);
            }
        }
    }

    fn plan(&mut self, scan: Scan) -> SeriesTimeSharedPack {
        let Scan {
            catalogs,
            repack_catalogs,
            next,
        } = scan;
        let mut pack = SeriesTimeSharedPack::default();
        let mut visited = 0;
        let mut probes = 0;
        let start = self.next.unwrap_or_default();
        self.next = next;
        'tablets: for (tablet, (l0, l1)) in catalogs {
            let from = if tablet == start.tablet {
                start
            } else {
                Cursor::default()
            };
            let sections = l0.range(from.part..).flat_map(|(&part, meta)| {
                let skip = if part == from.part { from.section } else { 0 };
                meta.sections
                    .iter()
                    .enumerate()
                    .skip(skip)
                    .map(move |(section, s)| (false, part, section, &s.series_time_bounds))
            });
            let singles = l1
                .range(if from.l1 { from.part } else { 0 }..)
                .map(|(&part, meta)| (true, part, 0, &meta.series_time_bounds));
            let indexes = (!from.l1)
                .then_some(sections)
                .into_iter()
                .flatten()
                .chain(singles);
            for (l1, part, section, index) in indexes {
                let first = if (l1, part, section) == (from.l1, from.part, from.section) {
                    from.block
                } else {
                    0
                };
                let here = |block| Cursor {
                    tablet,
                    l1,
                    part,
                    section,
                    block,
                };
                if index.heap_bytes() == 0 {
                    if probes >= PROBES_PER_STEP {
                        self.next = Some(here(first));
                        break 'tablets;
                    }
                    probes += 1;
                    continue;
                }
                for block in first..index.block_count() {
                    if probes >= PROBES_PER_STEP || visited >= BLOCKS_PER_STEP {
                        self.next = Some(here(block));
                        break 'tablets;
                    }
                    probes += 1;
                    let bytes = index.block_heap_bytes(block);
                    if bytes == 0 {
                        continue;
                    }
                    if pack.heap_bytes() + bytes > BYTES_PER_STEP {
                        self.next = Some(here(block));
                        break 'tablets;
                    }
                    visited += 1;
                    if bytes <= self.remaining {
                        self.remaining -= bytes;
                    } else {
                        pack.push_heap(l1, index, block);
                    }
                }
            }
        }
        if let Some(repack_catalogs) = &repack_catalogs {
            self.plan_repack(repack_catalogs, &mut pack);
        }
        pack
    }

    /// One preflight and at most one seal per maintenance turn, outside the lock.
    pub(super) fn run<F: Fs>(&mut self, fs: &F, root: &Path, scan: Scan) -> Transfer {
        let result = transfer_pack(fs, root, self.plan(scan));
        match result {
            Transfer::Sealed(counts) => {
                if counts.heap_blocks > 0 && !self.in_drain_sweep {
                    self.draining = true;
                }
                if counts.repacked_indexes > 0 {
                    self.seals_since_repack = 0;
                } else if counts.heap_blocks > 0 {
                    self.seals_since_repack = self.seals_since_repack.saturating_add(1);
                }
            }
            Transfer::Unsupported => self.unsupported = true,
            Transfer::Failed => {
                self.failed_at = Some(Instant::now());
                self.next = None;
            }
            Transfer::Empty => {}
        }
        result
    }
}

// The manifest reader owns the authoritative indexes. Keep at most one bounded
// batch of references across part and tablet boundaries. If a later record or
// checksum fails, dropping the manifest and this batch releases all scratch.
pub(super) struct Recovery<'a, F> {
    fs: &'a F,
    root: &'a Path,
    remaining: Option<usize>,
    batch_limit: usize,
    batch: SeriesTimeBatch,
    stats: SeriesTimeBoundsStats,
}

impl<'a, F: Fs> Recovery<'a, F> {
    pub(super) fn new(fs: &'a F, root: &'a Path, config: &TabletPoolConfig) -> Self {
        let remaining = budget(config);
        // Even for tiny caches coalesce small parts into a single image. The
        // minimum batch fits a maximum-width block (8192 rows of 24 bytes).
        let batch_limit = remaining
            .unwrap_or_default()
            .clamp(256 << 10, BYTES_PER_STEP);
        Self {
            fs,
            root,
            remaining,
            batch_limit,
            batch: SeriesTimeBatch::default(),
            stats: SeriesTimeBoundsStats::default(),
        }
    }

    pub(super) fn visit(&mut self, index: &SeriesTimeIndex) {
        self.stats.recovered_indexes += 1;
        self.stats.recovered_bytes += index.packed_bytes() as u64;
        self.stats.recovery_peak_heap_bytes = self
            .stats
            .recovery_peak_heap_bytes
            .max(self.stats.recovered_bytes - self.stats.paged_bytes);
        let Some(remaining) = &mut self.remaining else {
            return;
        };
        if index.packed_bytes() <= *remaining {
            *remaining -= index.packed_bytes();
            return;
        }
        for block in 0..index.block_count() {
            let bytes = index.block_heap_bytes(block);
            let Some(remaining) = &mut self.remaining else {
                break;
            };
            if bytes <= *remaining {
                *remaining -= bytes;
                continue;
            }
            if self.batch.bytes() + bytes > self.batch_limit {
                self.flush();
                if self.remaining.is_none() {
                    break;
                }
            }
            self.batch.push(index, block);
            if self.batch.block_count() >= BLOCKS_PER_STEP || self.batch.bytes() >= self.batch_limit
            {
                self.flush();
            }
        }
    }

    fn flush(&mut self) {
        let result = transfer_batch(self.fs, self.root, std::mem::take(&mut self.batch));
        self.stats.record(result);
        if matches!(result, Transfer::Failed | Transfer::Unsupported) {
            // Scratch is optional. Do not retry for every remaining part on open.
            self.remaining = None;
        }
    }

    pub(super) fn finish(mut self) -> SeriesTimeBoundsStats {
        self.flush();
        self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::RealFs;
    use hourwing_tablet_contract::{SeriesTimeBounds, PART_MAGIC};

    fn small_parts(count: usize) -> L1 {
        let tablet = TabletId(2);
        let time = TimeRange::inclusive(0, 0).unwrap();
        let mut parts = BTreeMap::new();
        for part_id in 1..=count as u64 {
            let mut part = SingleScopePartMeta {
                part_id,
                level: 1,
                tablet_id: tablet,
                scope_id: ScopeId(2),
                magic: *PART_MAGIC,
                time_window: time,
                hash_shard: (0, 0),
                series_bitmap: Default::default(),
                series_time_bounds: Default::default(),
                sample_count: 2,
                exemplar_count: 0,
                min_origin: OriginSeq::ZERO,
                max_origin: OriginSeq::ZERO,
            };
            let mut rows = Vec::new();
            for id in [SeriesId(1), SeriesId(2)] {
                part.series_bitmap.insert(id);
                rows.push(SeriesTimeBounds {
                    series_id: id,
                    time_range: time,
                });
            }
            part.series_time_bounds = rows.into();
            parts.insert(part_id, part);
        }
        Arc::new(parts)
    }

    #[test]
    fn many_small_parts_resume_at_the_first_unvisited_block() {
        let tablet = TabletId(2);
        let catalog = small_parts(BLOCKS_PER_STEP + 1);
        let scan = || Scan {
            catalogs: BTreeMap::from([(tablet, (Arc::default(), catalog.clone()))]),
            repack_catalogs: None,
            next: None,
        };
        let mut pager = Pager::default();
        // Two one-byte ID deltas per part, both timestamps constant.
        assert_eq!(pager.plan(scan()).heap_bytes(), BLOCKS_PER_STEP * 2);
        let next = pager.next.unwrap();
        assert_eq!(
            (next.tablet, next.part),
            (tablet, BLOCKS_PER_STEP as u64 + 1)
        );
        assert!(next.l1);
        assert_eq!(pager.plan(scan()).heap_bytes(), 2);
        assert!(pager.next.is_none());
    }

    #[test]
    fn v2_seals_the_first_part_before_rejecting_a_later_corrupt_part() {
        use crate::manifest::{publish_manifest_v2, CatalogEdit};
        use hourwing_tablet_contract::SampleValue;

        let dir = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let root = dir.path();
        let tablet = TabletId(1);
        let slots = SlotRange::new(0, 127).unwrap();
        let group = ScopeGroupId::SHARED;
        let mut snapshot = NodeManifestSnapshot::empty();
        snapshot.manifest_seq = 1;
        snapshot.next_part_id = 3;
        let paths = [1, 2].map(|id| root.join(l0_part_filename(id)));
        let mut l0_parts = Vec::new();
        for (id, path) in [1, 2].into_iter().zip(&paths) {
            let samples = (1..=2)
                .map(|local| TimedSample {
                    series_id: SeriesId::encode(SlotId(0), local).unwrap(),
                    timestamp_ms: 1000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.0),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(id), 0),
                })
                .collect();
            let scopes = BTreeMap::from([(ScopeId(2), samples)]);
            l0_parts.push(write_l0_part_file(&fs, path, id, tablet, scopes, 1).unwrap());
        }
        snapshot.tablets.push(TabletManifestEntry {
            scope_group: group,
            fence: TabletFenceState::new(tablet, slots, Epoch(1), TabletRole::Primary).unwrap(),
            coverage: CoverageManifest::new_full(group, tablet, slots, Epoch(1)),
            series_defs: Vec::new(),
            retry_ledger_entries: Vec::new(),
            l0_parts,
            l1_parts: Vec::new(),
        });
        publish_manifest_v2(
            &fs,
            root,
            &snapshot,
            None,
            [(tablet, CatalogEdit::Replace(Box::new(std::iter::empty())))],
            &paths,
            1,
        )
        .unwrap();
        std::fs::write(&paths[1], b"broken footer").unwrap();
        let config = TabletPoolConfig {
            label_cache_bytes: Some(4),
            ..Default::default()
        };
        let mut recovery = Recovery::new(&fs, root, &config);
        recovery.batch_limit = 2;
        let result = read_manifest_with_bounds(&fs, root, &mut |index| {
            recovery.visit(index);
            assert_eq!(index.heap_bytes(), 0);
            assert!(index
                .iter()
                .map(|row| row.series_id)
                .eq([SeriesId(1), SeriesId(2)]));
        });
        assert!(matches!(result, Err(ContractError::CorruptFormat(_))));
        assert_eq!(recovery.stats.recovered_indexes, 1);
        assert_eq!(recovery.stats.files_created, 1);
    }

    #[test]
    fn recovery_seals_during_decode_and_a_cold_prefix_does_not_starve_new_parts() {
        let dir = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let config = TabletPoolConfig {
            label_cache_bytes: Some(4),
            ..Default::default()
        };
        let mut recovery = Recovery::new(&fs, dir.path(), &config);
        let parts = small_parts(BLOCKS_PER_STEP + 1);
        for part in parts.values().take(BLOCKS_PER_STEP) {
            recovery.visit(&part.series_time_bounds);
        }
        assert_eq!(recovery.stats.files_created, 1);
        assert_eq!(parts[&1].series_time_bounds.heap_bytes(), 0);
        let last = &parts.last_key_value().unwrap().1.series_time_bounds;
        recovery.visit(last);
        assert_eq!(last.heap_bytes(), 2);
        let mut pager = Pager::default();
        let scan = Scan {
            catalogs: BTreeMap::from([(TabletId(2), (Arc::default(), parts.clone()))]),
            repack_catalogs: None,
            next: None,
        };
        assert_eq!(pager.plan(scan).heap_bytes(), 2);
        assert!(pager.next.is_none());
        let stats = recovery.finish();
        assert_eq!(stats.files_created, 2);
        assert_eq!(stats.recovery_peak_heap_bytes, (BLOCKS_PER_STEP * 2) as u64);
        assert_eq!(stats.paged_bytes, stats.recovered_bytes);
        assert_eq!(last.heap_bytes(), 0);
        assert_eq!(last.iter().count(), 2);
    }

    #[test]
    fn cold_scan_stops_at_probe_limit_and_resumes_at_the_first_unseen_part() {
        let mut catalog = small_parts(1);
        let parts = Arc::make_mut(&mut catalog);
        let mut empty = parts[&1].clone();
        empty.series_time_bounds = SeriesTimeIndex::default();
        empty.series_bitmap = Default::default();
        let last = PROBES_PER_STEP as u64 + 1;
        let mut hot = parts.remove(&1).unwrap();
        hot.part_id = last;
        parts.insert(last, hot);
        for part in 1..last {
            empty.part_id = part;
            parts.insert(part, empty.clone());
        }
        let scan = || Scan {
            catalogs: BTreeMap::from([(TabletId(2), (Arc::default(), catalog.clone()))]),
            repack_catalogs: None,
            next: None,
        };
        let mut pager = Pager::default();
        assert_eq!(pager.plan(scan()).heap_bytes(), 0);
        assert_eq!(pager.next.unwrap().part, last);
        assert_eq!(pager.plan(scan()).heap_bytes(), 2);
        assert!(pager.next.is_none());
    }

    #[test]
    fn recovery_checks_the_byte_limit_before_append_and_stops_after_a_failure() {
        let dir = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let config = TabletPoolConfig {
            label_cache_bytes: Some(8),
            ..Default::default()
        };
        let mut recovery = Recovery::new(&fs, dir.path(), &config);
        recovery.batch_limit = 5;
        let parts = small_parts(7);
        for part in parts.values().take(4) {
            recovery.visit(&part.series_time_bounds);
        }
        // One retained index, two already sealed and a new batch underway.
        assert_eq!(parts[&1].series_time_bounds.heap_bytes(), 2);
        assert_eq!(parts[&2].series_time_bounds.heap_bytes(), 0);
        assert_eq!(recovery.batch.bytes(), 2);
        let missing = dir.path().join("missing");
        recovery.root = &missing;
        for part in parts.values().skip(4) {
            recovery.visit(&part.series_time_bounds);
        }
        let stats = recovery.finish();
        assert_eq!(
            (stats.files_created, stats.paged_bytes, stats.failures),
            (1, 4, 1)
        );
        for part in parts.values().skip(3) {
            assert_eq!(part.series_time_bounds.heap_bytes(), 2);
            assert_eq!(part.series_time_bounds.iter().count(), 2);
        }
    }
}
