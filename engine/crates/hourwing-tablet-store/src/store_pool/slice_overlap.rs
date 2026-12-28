// SPDX-License-Identifier: Apache-2.0
//! Physical overlap proof for a validated slice, under exclusive publication access.
//! An incomplete probe leaves the entire original write intact. Read errors propagate.

use super::*;
use crate::codec::{compact_exemplar_versions, PageIndexEntry, MAX_SAMPLES_PER_PAGE};
use crate::l0_part::L0SectionSummary;
use hourwing_tablet_contract::parts::L0ScopeSection;
use hourwing_tablet_contract::SampleValue;

// Bound both the incoming index and work against the live tablet. Decode one
// sample page at a time, including for highly compressible histograms.
const MAX_ROWS: usize = 4 * MAX_SAMPLES_PER_PAGE;
const MAX_HEADERS: usize = 1024;
const MAX_SOURCES: usize = 32;
const MAX_BYTES: u64 = 8 << 20;

type Point = (ScopeId, SeriesId, i64);
type Key = (Point, OriginSeq);

fn sample_key(scope: ScopeId, row: &TimedSample) -> Key {
    ((scope, row.series_id, row.timestamp_ms), row.origin)
}

fn exemplar_key(scope: ScopeId, row: &TimedExemplar) -> Key {
    ((scope, row.series_id, row.timestamp_ms), row.origin)
}

fn same_sample(a: &TimedSample, b: &TimedSample) -> bool {
    a.start_timestamp_ms == b.start_timestamp_ms
        && match (&a.value, &b.value) {
            (SampleValue::Float(x), SampleValue::Float(y)) => x.to_bits() == y.to_bits(),
            // Histogram equality includes every floating-point field's bits.
            (SampleValue::Histogram(x), SampleValue::Histogram(y)) => x == y,
            _ => false,
        }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Evidence {
    Missing,
    L1,
    L0OrWal,
    Ambiguous,
}

struct Probe<'a, T> {
    row: &'a T,
    evidence: Evidence,
}

impl<'a, T> Probe<'a, T> {
    fn request(index: &mut BTreeMap<Key, Self>, key: Key, row: &'a T, same: fn(&T, &T) -> bool) {
        // An input tie can itself decide the winner. Only identical copies
        // can share one probe, and they still need an independent durable match.
        index
            .entry(key)
            .and_modify(|p| {
                if !same(p.row, row) {
                    p.evidence = Evidence::Ambiguous;
                }
            })
            .or_insert(Self {
                row,
                evidence: Evidence::Missing,
            });
    }

    fn observe(&mut self, same: bool, source: Evidence) {
        // A match in an old file must never hide a conflicting newer file,
        // or vice versa. Visit L1 first, as in the read and export paths.
        if !same {
            self.evidence = Evidence::Ambiguous;
        } else if self.evidence == Evidence::Missing {
            self.evidence = source;
        }
    }
}

#[derive(Default)]
pub(super) struct Overlap<'a> {
    samples: BTreeMap<Key, Probe<'a, TimedSample>>,
    exemplars: BTreeMap<Key, Probe<'a, TimedExemplar>>,
    exemplar_counts: BTreeMap<Point, usize>,
}

impl Overlap<'_> {
    fn sample(&mut self, scope: ScopeId, row: &TimedSample, source: Evidence) {
        if let Some(p) = self.samples.get_mut(&sample_key(scope, row)) {
            p.observe(same_sample(p.row, row), source);
        }
    }

    fn exemplar(&mut self, scope: ScopeId, row: &TimedExemplar, source: Evidence) {
        let key = exemplar_key(scope, row);
        if let Some(count) = self.exemplar_counts.get_mut(&key.0) {
            *count += 1;
        }
        if let Some(p) = self.exemplars.get_mut(&key) {
            p.observe(p.row.same_point(row), source);
        }
    }

    pub(super) fn remaining(
        &self,
        chunk: &LogicalSliceChunk,
    ) -> Option<(Vec<TimedSample>, Vec<TimedExemplar>)> {
        let repeated_sample = |s: &TimedSample| {
            self.samples
                .get(&sample_key(chunk.scope_id, s))
                .is_some_and(|p| matches!(p.evidence, Evidence::L1 | Evidence::L0OrWal))
        };
        let repeated_exemplar = |ex: &TimedExemplar| {
            let key = exemplar_key(chunk.scope_id, ex);
            self.exemplars.get(&key).is_some_and(|p| match p.evidence {
                // An earlier L1 copy already wins first-seen exemplar ties.
                Evidence::L1 => true,
                // Moving a point ahead of L0/WAL could change the origin or
                // order of a group. Only a lone incoming/local pair is safe.
                Evidence::L0OrWal => self.exemplar_counts.get(&key.0) == Some(&2),
                _ => false,
            })
        };
        if !chunk.samples.iter().any(repeated_sample)
            && !chunk.exemplars.iter().any(repeated_exemplar)
        {
            return None;
        }
        let samples = chunk
            .samples
            .iter()
            .filter(|s| !repeated_sample(s))
            .cloned()
            .collect();
        // Apply the encoder's ordinal rule before removing a winner, or a
        // lower ordinal of that same point could reappear in the new part.
        let mut exemplars = compact_exemplar_versions(chunk.exemplars.clone());
        exemplars.retain(|ex| !repeated_exemplar(ex));
        Some((samples, exemplars))
    }
}

struct Budget {
    sources: usize,
    rows: u64,
    bytes: u64,
    pages: usize,
}

impl Budget {
    fn open<F: Fs>(
        &mut self,
        fs: &F,
        path: PathBuf,
        samples: u64,
        exemplars: u64,
    ) -> Result<Option<F::File>> {
        let rows = samples.saturating_add(exemplars);
        if self.sources == 0 || rows > self.rows {
            return Ok(None);
        }
        let file = fs
            .open(&path, Open::READ)
            .map_err(|e| ContractError::StorageIo(format!("open slice overlap input: {e}")))?;
        let bytes = file
            .metadata()
            .map_err(|e| ContractError::StorageIo(format!("stat slice overlap input: {e}")))?
            .len;
        if bytes > self.bytes {
            return Ok(None);
        }
        self.bytes -= bytes;
        self.rows -= rows;
        self.sources -= 1;
        Ok(Some(file))
    }
}

#[derive(Default)]
struct Times {
    samples: BTreeSet<i64>,
    exemplars: BTreeSet<i64>,
}

impl Times {
    fn has_exemplars(&self, w: TimeRange) -> bool {
        self.exemplars.range(w.min_ts..=w.max_ts).next().is_some()
    }

    fn overlaps(&self, w: TimeRange, samples: u64, exemplars: u64) -> bool {
        (samples > 0 && self.samples.range(w.min_ts..=w.max_ts).next().is_some())
            || (exemplars > 0 && self.has_exemplars(w))
    }

    fn sample_page(&self, page: &PageIndexEntry) -> bool {
        self.samples
            .range(page.min_ts..=page.max_ts)
            .next()
            .is_some()
    }
}

fn index(chunks: &[LogicalSliceChunk]) -> Option<(Overlap<'_>, BTreeMap<ScopeId, Times>)> {
    let mut requested = Overlap::default();
    let mut scopes = BTreeMap::<ScopeId, Times>::new();
    let mut rows = 0;
    let mut histogram_elements = 0;
    for chunk in chunks {
        rows += chunk.samples.len() + chunk.exemplars.len();
        if rows > MAX_ROWS {
            return None;
        }
        let scope = chunk.scope_id;
        let times = scopes.entry(scope).or_default();
        for s in &chunk.samples {
            // Re-encoding a mixed staged part also has to be bounded. A
            // compressed file length alone says little about histogram size.
            if let SampleValue::Histogram(h) = &s.value {
                histogram_elements += h.positive_spans.len()
                    + h.negative_spans.len()
                    + h.custom_values.len()
                    + h.bucket_count();
                if histogram_elements > MAX_BYTES as usize / 16 {
                    return None;
                }
            }
            times.samples.insert(s.timestamp_ms);
            Probe::request(&mut requested.samples, sample_key(scope, s), s, same_sample);
        }
        for ex in &chunk.exemplars {
            times.exemplars.insert(ex.timestamp_ms);
            let key = exemplar_key(scope, ex);
            if !requested.exemplars.contains_key(&key) {
                *requested.exemplar_counts.entry(key.0).or_default() += 1;
            }
            Probe::request(&mut requested.exemplars, key, ex, TimedExemplar::same_point);
        }
    }
    (rows != 0).then_some((requested, scopes))
}

// Match the live metadata for just this tenant. Loading every other section's
// index would defeat the probe's I/O bound on multi-scope checkpoints.
fn l0_pages<'a, Fl: File>(
    reader: &'a L0PartReader<Fl>,
    meta: &L0PartMeta,
    sec: &L0ScopeSection,
) -> Result<(&'a L0SectionSummary, Vec<PageIndexEntry>)> {
    const CHANGED: ContractError = ContractError::CorruptFormat("slice overlap L0 input changed");
    let scope = sec.scope_id;
    let disk = reader.summary_for_scope(scope).ok_or(CHANGED)?;
    if reader.tablet_id() != meta.tablet_id
        || reader.part_id() != meta.part_id
        || disk.page_offset != sec.page_offset
        || disk.page_len != sec.page_len
        || disk.index_offset != sec.index_offset
        || disk.index_len != sec.index_len
        || disk.exemplar_offset != sec.exemplar_offset
        || disk.exemplar_len != sec.exemplar_len
        || disk.sample_count != sec.sample_count
        || disk.exemplar_count != sec.exemplar_count
        || disk.section_time_range != sec.section_time_range
        || disk.min_origin != sec.min_origin
        || disk.max_origin != sec.max_origin
    {
        return Err(CHANGED);
    }
    let index = reader.read_section_index(scope)?.ok_or(CHANGED)?;
    if (!sec.series_bitmap.shares_index(&sec.series_time_bounds)
        && index.series_bitmap != sec.series_bitmap)
        || !index
            .series_time_bounds
            .iter()
            .copied()
            .eq(sec.series_time_bounds.iter())
    {
        return Err(CHANGED);
    }
    Ok((disk, index.pages))
}

fn observe_wal(requested: &mut Overlap<'_>, state: &DiskTabletState) -> bool {
    // On reopen the manifest cut restores only frames strictly beyond the
    // checkpoint whose first origin agrees with the lineage. Legacy exemplar
    // staging has no frame spans, so require a single epoch across that tail.
    let fence = &state.fence;
    let first = TabletSeq(fence.checkpoint_cut_seq.0.saturating_add(1));
    if !state.staging_exemplars.is_empty()
        && fence.lineage.epoch_of(first) != fence.lineage.epoch_of(fence.committed_seq)
    {
        return false;
    }
    let recoverable = |origin: OriginSeq| {
        let seq = TabletSeq(origin.tablet_seq);
        seq > fence.checkpoint_cut_seq
            && seq <= fence.committed_seq
            && fence.lineage.epoch_of(seq) == Some(Epoch(origin.epoch))
    };
    for (scope, s) in state.staging_samples.iter() {
        if !recoverable(s.origin) {
            return false;
        }
        requested.sample(*scope, &s, Evidence::L0OrWal);
    }
    for (scope, ex) in state.staging_exemplars.iter() {
        if !recoverable(ex.origin) {
            return false;
        }
        requested.exemplar(*scope, ex, Evidence::L0OrWal);
    }
    true
}

pub(super) fn find<'a, F: Fs>(
    fs: &F,
    root: &Path,
    state: &DiskTabletState,
    chunks: &'a [LogicalSliceChunk],
) -> Result<Option<Overlap<'a>>> {
    let staged = state.staging_samples.len() + state.staging_exemplars.len();
    if (state.l0_parts.is_empty() && state.l1_parts.is_empty() && staged == 0)
        || state.l0_parts.len() + state.l1_parts.len() > MAX_HEADERS
        || chunks.len() > MAX_SOURCES
        || staged > MAX_ROWS
        || state.staging_has_mismatched_seq
        || state.fence.durable_seq != state.fence.committed_seq
        || state.fence.donor_clamp.is_some()
    {
        return Ok(None);
    }
    let Some((mut requested, scopes)) = index(chunks) else {
        return Ok(None);
    };
    let mut budget = Budget {
        sources: MAX_SOURCES,
        rows: (MAX_ROWS - staged) as u64,
        bytes: MAX_BYTES,
        pages: MAX_SOURCES,
    };
    let mut scratch = Vec::new();
    for meta in state.l1_parts.values() {
        let scope = meta.scope_id;
        let Some(times) = scopes.get(&scope) else {
            continue;
        };
        if !times.overlaps(meta.time_window, meta.sample_count, meta.exemplar_count) {
            continue;
        }
        let Some(file) = budget.open(
            fs,
            root.join(l1_part_filename(meta.part_id)),
            meta.sample_count,
            meta.exemplar_count,
        )?
        else {
            return Ok(None);
        };
        let reader = L1PartReader::open(file)?;
        reader.verify_v1_meta(meta)?;
        if reader.pages().len() > budget.pages {
            return Ok(None);
        }
        budget.pages -= reader.pages().len();
        for page in reader.pages().iter().filter(|p| times.sample_page(p)) {
            for s in reader.read_page(page, &mut scratch)? {
                requested.sample(scope, &s, Evidence::L1);
            }
        }
        if times.has_exemplars(meta.time_window) {
            reader.visit_exemplars(|ex| {
                requested.exemplar(scope, &ex, Evidence::L1);
                Ok(())
            })?;
        }
    }
    for meta in state.l0_parts.values() {
        for (&scope, times) in &scopes {
            let Some(sec) = meta.section_for_scope(scope) else {
                continue;
            };
            if !times.overlaps(sec.section_time_range, sec.sample_count, sec.exemplar_count) {
                continue;
            }
            let Some(file) = budget.open(
                fs,
                root.join(l0_part_filename(meta.part_id)),
                sec.sample_count,
                sec.exemplar_count,
            )?
            else {
                return Ok(None);
            };
            let reader = L0PartReader::open(file)?;
            let (disk, pages) = l0_pages(&reader, meta, sec)?;
            if pages.len() > budget.pages {
                return Ok(None);
            }
            budget.pages -= pages.len();
            for page in pages.iter().filter(|p| times.sample_page(p)) {
                for s in reader.read_page(disk, page, &mut scratch)? {
                    requested.sample(scope, &s, Evidence::L0OrWal);
                }
            }
            if times.has_exemplars(sec.section_time_range) {
                reader.visit_scope_exemplars(scope, |ex| {
                    requested.exemplar(scope, &ex, Evidence::L0OrWal);
                    Ok(())
                })?;
            }
        }
    }
    Ok(observe_wal(&mut requested, state).then_some(requested))
}

impl<F: Fs> StagedSliceParts<'_, F> {
    pub(super) fn filter_rows(&mut self, found: &Overlap<'_>, zstd_level: i32) -> Result<()> {
        // Each non-empty chunk reserved one ID. Walk backwards so that
        // removing an original and appending a replacement leaves the
        // unvisited prefix intact. Keep the same IDs and hence L1 order.
        let original = self.chunks;
        let chunks = original
            .iter()
            .rev()
            .filter(|c| !c.samples.is_empty() || !c.exemplars.is_empty());
        let mut changed = false;
        for (i, chunk) in (0..self.parts.len()).rev().zip(chunks) {
            let Some((samples, exemplars)) = found.remaining(chunk) else {
                continue;
            };
            let old = &self.parts[i];
            old.check_identity(self.fs.as_ref())?;
            self.fs.unlink(&old.path).map_err(|e| {
                ContractError::StorageIo(format!("discard redundant staged L1 part: {e}"))
            })?;
            let old = self.parts.swap_remove(i);
            changed = true;
            if samples.is_empty() && exemplars.is_empty() {
                continue;
            }
            self.write_part(
                old.path,
                L1PartBuildParams {
                    part_id: old.meta.part_id,
                    level: 1,
                    tablet_id: old.meta.tablet_id,
                    scope_id: chunk.scope_id,
                    hash_shard: (0, 0),
                    zstd_level,
                },
                samples,
                exemplars,
            )?;
        }
        if changed {
            self.parts.sort_unstable_by_key(|p| p.meta.part_id);
            for part in &self.parts {
                part.check_identity(self.fs.as_ref())?;
            }
        }
        Ok(())
    }
}
