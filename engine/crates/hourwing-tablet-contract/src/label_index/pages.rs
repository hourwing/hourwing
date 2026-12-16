// SPDX-License-Identifier: Apache-2.0
//! Optional, process-local pages for sealed label generations. A page is
//! written once from a pinned source. Nothing here participates in recovery.
//!
//! The first array translates u16 ordinals to stable IDs. Each column then
//! stores sorted (value hash, cumulative end) pairs followed by packed u16
//! ordinals. Collisions widen the candidate set. We never use a fingerprint
//! to exclude an ID. The directory still checks the original labels.

use super::*;
use crate::series::FingerprintFilter;
use hourwing_faultfs::{PageFile, PageWriter};
use std::cell::OnceCell;
use std::io;
use std::sync::atomic::AtomicUsize;

const KEY: usize = 12;
const ID: usize = 8;
const ORDINAL: usize = 2;
const ARC_HEADER: usize = 2 * size_of::<usize>();
const CHUNK: usize = 32 << 10;
const _: () = assert!(GENERATION_ROWS <= u16::MAX as usize + 1);

pub struct LabelPagePlan {
    index: Arc<LabelIndex>,
    source: Arc<IndexState>,
    previous: Option<Arc<Pages>>,
}

/// Readers pin the whole list in O(1) while holding the index read lock.
pub(super) struct Pages {
    images: Vec<Arc<Image>>,
    trim_next: AtomicUsize,
    stats: LabelIndexStats,
    filter_bytes: usize,
    _charge: IndexCharge,
}

struct Image {
    file: PageFile,
    columns: Vec<Column>,
    hasher: foldhash::fast::RandomState,
    filter: FingerprintFilter,
    _charge: IndexCharge,
}

struct Column {
    scope: ScopeId,
    name: Box<[u8]>,
    compact: bool,
    start: usize,
    keys: usize,
}

impl LabelIndex {
    pub(crate) fn page_plan(self: &Arc<Self>) -> Option<LabelPagePlan> {
        self.cache.as_ref()?;
        let state = self.state.try_read().ok()?;
        Some(LabelPagePlan {
            index: self.clone(),
            source: state.sealed.first()?.clone(),
            previous: state.pages.clone(),
        })
    }

    pub(crate) fn page_to_trim(&self) -> Option<PageFile> {
        let pages = self.state.try_read().ok()?.pages.clone()?;
        let at = pages.trim_next.fetch_add(1, Ordering::Relaxed) % pages.images.len();
        let file = &pages.images[at].file;
        (file.try_is_touched() == Some(true)).then(|| file.clone())
    }
}

fn reserve(cache: &Arc<LabelCache>, bytes: usize) -> io::Result<IndexCharge> {
    let mut charge = IndexCharge::empty(cache.clone());
    charge
        .resize(bytes, bytes)
        .then_some(charge)
        .ok_or_else(|| io::Error::other("insufficient shared label budget for paging"))
}

impl LabelPagePlan {
    /// Rows in the immutable source, independent of concurrent inserts.
    pub fn series_count(&self) -> usize {
        self.source.series.len()
    }

    /// A busy tablet may accumulate several small generations between visits.
    /// Only capture the next source after the current one wins publication.
    pub fn publish_and_next(self, writer: PageWriter) -> io::Result<Option<Self>> {
        let index = self.index.clone();
        if self.publish(writer)? {
            Ok(index.page_plan())
        } else {
            Ok(None)
        }
    }

    /// Complete all allocation, sorting and writeback outside the pool and
    /// index locks. Failure leaves the source searchable. Concurrent builders
    /// can only replace the exact sealed Arc they captured.
    pub fn publish(self, mut writer: PageWriter) -> io::Result<bool> {
        if writer.position() != 0 {
            return Err(io::Error::other(
                "label pages require an empty scratch file",
            ));
        }
        let cache = self.index.cache.as_ref().expect("budgeted plan");
        let source = &self.source;
        let old = self.previous.as_deref();
        let count = old.map_or(0, |p| p.images.len());
        let list_bytes = size_of::<Pages>() + ARC_HEADER + (count + 1) * size_of::<Arc<Image>>();
        let list_charge = reserve(cache, list_bytes)?;
        let used = old.map_or(0, |p| p.filter_bytes);
        let budget = (cache.stats().budget / 32)
            .min(1 << 20)
            .saturating_sub(used);
        let filter_bytes = (source.postings as usize).div_ceil(4).min(budget / 8) * 8;
        let mut metadata = size_of::<Image>() + 2 * ARC_HEADER + filter_bytes;
        let mut ncolumns = 0;
        let mut largest = 0;
        for scope in source.scopes.values() {
            for (name, values) in &scope.names {
                metadata += size_of::<Column>() + name.len();
                ncolumns += 1;
                largest = largest.max(match values {
                    LabelValues::Exact(dict) => dict.postings.len(),
                    LabelValues::Compact(table) => table.len(),
                });
            }
        }
        let image_charge = reserve(cache, metadata)?;
        // One column's sort space, the filter's construction copy and the
        // writer buffer coexist with both generations during preparation.
        let scratch = reserve(
            cache,
            largest * size_of::<(u64, u32)>() + filter_bytes + (64 << 10) + CHUNK,
        )?;
        let expected = source.series.len() * ID
            + source.postings as usize * KEY
            + source.entries as usize * ORDINAL;
        writer.preflight(expected)?;
        // Send bounded batches through the scratch writer. One append
        // per two-byte ordinal would take a session guard for each ID.
        let mut buffer = Vec::with_capacity(CHUNK);
        let mut columns = Vec::with_capacity(ncolumns);
        let mut filter = FingerprintFilter::new(source.postings as usize, filter_bytes);
        for ordinal in 0..source.series.len() {
            let id = source
                .series
                .get(ordinal)
                .ok_or_else(|| io::Error::other("missing label ordinal"))?;
            buffer.extend_from_slice(&id.0.to_le_bytes());
            flush_full(&mut writer, &mut buffer)?;
        }
        writer.append(&buffer)?;
        buffer.clear();
        {
            let mut mark = filter.inserter();
            let mut entries = Vec::with_capacity(largest);
            for (&scope, index) in &source.scopes {
                for (name, values) in &index.names {
                    entries.clear();
                    match values {
                        LabelValues::Exact(dict) => {
                            for (i, &raw) in dict.postings.iter().enumerate() {
                                entries.push((source.hasher.hash_one(dict.value(i as u32)), raw));
                            }
                        }
                        LabelValues::Compact(table) => {
                            for &(key, raw) in table.iter() {
                                entries.push((source.hasher.hash_one(key), raw));
                            }
                        }
                    }
                    entries.sort_unstable_by_key(|&(hash, _)| hash);
                    let start = writer.position();
                    let mut end = 0u32;
                    for &(key, raw) in &entries {
                        mark(source.hasher.hash_one((start, key)));
                        end += source.posting(raw).len() as u32;
                        buffer.extend_from_slice(&key.to_le_bytes());
                        buffer.extend_from_slice(&end.to_le_bytes());
                        flush_full(&mut writer, &mut buffer)?;
                    }
                    for &(_, raw) in &entries {
                        let mut written = Ok(());
                        source.posting(raw).visit(|ordinal| {
                            if written.is_ok() {
                                buffer.extend_from_slice(&(ordinal as u16).to_le_bytes());
                                written = flush_full(&mut writer, &mut buffer);
                            }
                        });
                        written?;
                    }
                    writer.append(&buffer)?;
                    buffer.clear();
                    columns.push(Column {
                        scope,
                        name: name.clone(),
                        start,
                        keys: entries.len(),
                        compact: matches!(values, LabelValues::Compact(_)),
                    });
                }
            }
        }
        columns.sort_unstable_by(|a, b| (a.scope, &a.name).cmp(&(b.scope, &b.name)));
        let bytes = writer.position();
        drop(buffer);
        let file = writer.seal()?;
        drop(scratch);
        let image = Arc::new(Image {
            file,
            columns,
            hasher: source.hasher,
            filter,
            _charge: image_charge,
        });
        let mut images = Vec::with_capacity(count + 1);
        let mut stats = source.stats();
        stats.heap_bytes = (metadata + list_bytes) as u64;
        stats.paged_series = stats.series;
        stats.page_bytes = bytes as u64;
        if let Some(old) = old {
            images.extend_from_slice(&old.images);
            stats += old.stats;
            stats.heap_bytes -= old._charge.bytes as u64;
        }
        images.push(image);
        let next = Arc::new(Pages {
            images,
            trim_next: AtomicUsize::new(0),
            stats,
            filter_bytes: used + filter_bytes,
            _charge: list_charge,
        });
        let Ok(mut state) = self.index.state.write() else {
            return Ok(false);
        };
        if !state
            .sealed
            .first()
            .is_some_and(|first| Arc::ptr_eq(first, source))
        {
            return Ok(false);
        }
        state.pages = Some(next);
        state.sealed.remove(0);
        state.next_compaction = state.next_compaction.saturating_sub(1);
        Ok(true)
    }
}

fn flush_full(writer: &mut PageWriter, buffer: &mut Vec<u8>) -> io::Result<()> {
    if buffer.len() > CHUNK - KEY {
        writer.append(buffer)?;
        buffer.clear();
    }
    Ok(())
}

impl Image {
    /// Pull every colliding list into one consecutive ordinal range.
    fn lookup<'a>(
        &self,
        pin: &'a OnceCell<PageFile>,
        scope: ScopeId,
        name: &[u8],
        value: &[u8],
    ) -> &'a [u8] {
        let Ok(pos) = self
            .columns
            .binary_search_by(|c| (c.scope, &*c.name).cmp(&(scope, name)))
        else {
            return &[];
        };
        let column = &self.columns[pos];
        let hash = if column.compact {
            self.hasher.hash_one(fingerprint(&self.hasher, value))
        } else {
            self.hasher.hash_one(value)
        };
        if !self
            .filter
            .may_contain(self.hasher.hash_one((column.start, hash)))
        {
            return &[];
        }
        let file = pin.get_or_init(|| self.file.clone());
        let data = &file.as_ref()[column.start..];
        let (keys, ordinals) = data.split_at(column.keys * KEY);
        let key = |i: usize| {
            let at = i * KEY;
            u64::from_le_bytes(keys[at..at + 8].try_into().expect("eight-byte value hash"))
        };
        let end = |i: usize| {
            if i == 0 {
                return 0;
            }
            let at = i * KEY;
            ORDINAL
                * u32::from_le_bytes(keys[at - 4..at].try_into().expect("four-byte posting end"))
                    as usize
        };
        let (mut lo, mut hi) = (0, column.keys);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if key(mid) < hash {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        while hi < column.keys && key(hi) == hash {
            hi += 1;
        }
        &ordinals[end(lo)..end(hi)]
    }
}

fn expand(pin: &OnceCell<PageFile>, ordinals: &[u8], ids: &mut Vec<SeriesId>) {
    if ordinals.is_empty() {
        return;
    }
    let data = pin.get().expect("nonempty posting pins its page").as_ref();
    for chunk in ordinals.chunks_exact(ORDINAL) {
        let at = u16::from_le_bytes(chunk.try_into().expect("two-byte ordinal")) as usize * ID;
        ids.push(SeriesId(u64::from_le_bytes(
            data[at..at + ID].try_into().expect("eight-byte series ID"),
        )));
    }
}

impl Pages {
    pub(super) fn stats(&self) -> LabelIndexStats {
        self.stats
    }

    pub(super) fn append_metric(
        &self,
        scope: ScopeId,
        metric: &[u8],
        limit: usize,
        ids: &mut Vec<SeriesId>,
    ) -> Option<()> {
        for image in &self.images {
            let file = OnceCell::new();
            let ordinals = image.lookup(&file, scope, b"__name__", metric);
            let count = ordinals.len() / ORDINAL;
            if count > limit.checked_sub(ids.len())? {
                return None;
            }
            ids.try_reserve_exact(count).ok()?;
            expand(&file, ordinals, ids);
        }
        Some(())
    }

    pub(super) fn append_candidates(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        ids: &mut Vec<SeriesId>,
        admit: &mut impl FnMut(usize) -> bool,
    ) -> Option<()> {
        for image in &self.images {
            // Each lookup owns a short-lived pin. The shared handle never
            // faults in data and remains available to the trimming worker.
            let file = OnceCell::new();
            'branch: for terms in clauses {
                // One required equality per OR branch is a safe superset.
                // Unknown branches force the caller's complete fallback.
                let mut shortest: Option<&[u8]> = None;
                // Try selective labels first. A negative filter hit for a
                // new pod can then skip even the ubiquitous metric's page.
                for metric in [false, true] {
                    for term in terms {
                        let LabelTerm::Require {
                            name,
                            values: ValueSelector::Exact(value),
                        } = term
                        else {
                            continue;
                        };
                        if (*name == b"__name__") != metric {
                            continue;
                        }
                        let found = image.lookup(&file, scope, name, value);
                        if found.is_empty() {
                            continue 'branch;
                        }
                        if shortest.is_none_or(|prior| prior.len() > found.len()) {
                            shortest = Some(found);
                        }
                    }
                }
                let shortest = shortest?;
                let count = shortest.len() / ORDINAL;
                admit(ids.len().checked_add(count)?).then_some(())?;
                ids.reserve(count);
                expand(&file, shortest, ids);
            }
        }
        Some(())
    }
}
