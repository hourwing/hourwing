// SPDX-License-Identifier: Apache-2.0
//! Explicit in-process repair experiment. The normal export is the authority.
//! Only a completely reconstructed slice can escape this module. Nothing is
//! installed, persisted, removed, or advertised as coverage here. The source
//! still materializes the bounded baseline. The counts model one-way slice
//! data with shared in-process receipts. Network costs and source I/O are
//! outside this accounting.

use super::*;
use crate::l1_part::cold::{ArchiveBudget, ArchivedPart, ColdTier, PartObjects};
use hourwing_faultfs::read_exact_at;

mod paged;

pub struct ArchivedSliceExport<F: Fs> {
    slice: SliceExport<F>,
    catalog: Arc<BTreeMap<u64, SingleScopePartMeta>>,
    lineage: LineageHistory,
}

/// Logical byte counts use the existing slice codec, including definitions,
/// the original digest, slot maxima and the complete portable retry prefix.
/// L1 amounts are separate physical file sizes, never added to logical savings.
#[derive(Debug)]
pub struct ArchivedRepair {
    pub header: LogicalSliceHeader,
    pub chunks: Vec<LogicalSliceChunk>,
    pub full_bytes: usize,
    pub hot_bytes: usize,
    pub saved_bytes: usize,
    pub reused_part_ids: Vec<u64>,
    /// Encoded L1 object bytes fetched by the receiver.
    pub archive_bytes: usize,
    /// Opened L1 files without whole-part proof. Their selected rows stay
    /// in the ordinary export. Files outside the export are not counted.
    pub unconfirmed_l1: ArchiveBudget,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Capture one authorized export and its immutable catalog under the same
    /// pool lock. Release the lock before running the simulated transfer.
    pub fn prepare_archived_slice_export(
        &self,
        selector: &LogicalSliceSelector,
    ) -> Result<ArchivedSliceExport<F>> {
        SeqRange::new(selector.seq_range.start, selector.seq_range.end_inclusive)?;
        TimeRange::inclusive(selector.time_range.min_ts, selector.time_range.max_ts)?;
        let slice = self.prepare_slice_export(selector)?;
        let state = self
            .tablets
            .get(&selector.tablet_id)
            .ok_or(ContractError::UnknownTablet(selector.tablet_id))?;
        Ok(ArchivedSliceExport {
            slice,
            catalog: Arc::clone(&state.l1_parts),
            lineage: state.fence.lineage.clone(),
        })
    }
}

const LIMIT: ContractError = ContractError::InvalidArgument("archived repair budget exceeded");
const MISMATCH: ContractError = ContractError::CorruptFormat("archived repair catalog mismatch");

impl<F: Fs> ArchivedSliceExport<F> {
    /// Receipts keyed by local part id are hints. Unrelated entries never
    /// authorize an open. Limits apply to the whole baseline page and, before
    /// deduplication, the total rows and physical bytes of archive candidates.
    /// A partial page, failed binding or unavailable receiver is an error.
    /// Pass a receiver-side object store. For every nonempty transfer a
    /// fresh cache-disabled tier verifies that the objects are still readable.
    pub fn run<S: PartObjects>(
        mut self,
        receipts: &BTreeMap<u64, ArchivedPart>,
        receiver: S,
        max_rows: usize,
        max_bytes: usize,
        budget: ArchiveBudget,
    ) -> Result<ArchivedRepair> {
        let mut bindings = ArchiveBindings::default();
        let local = bindings.bind(
            &mut self.slice,
            &self.catalog,
            &self.lineage,
            receipts,
            max_rows,
            budget,
        )?;
        let (header, mut chunks, more) = self.slice.run_page(max_rows, max_bytes, None)?;
        // run_page can keep a single oversized key together.
        if more
            || chunks
                .iter()
                .map(|c| c.samples.len() + c.exemplars.len())
                .sum::<usize>()
                > max_rows
        {
            return Err(LIMIT);
        }
        let full = encode_logical_slice(&header, &chunks);
        if full.len() > max_bytes {
            return Err(LIMIT);
        }

        // Keep the full digest even on the private residual. It cannot pass
        // ordinary slice verification while any required row is absent.
        for chunk in &mut chunks {
            if let Some(rows) = local.get(&chunk.scope_id) {
                rows.subtract(chunk);
            }
        }
        drop(local);
        let hot = encode_logical_slice(&header, &chunks);
        drop(chunks);
        let saved_bytes = full.len().checked_sub(hot.len()).ok_or(LIMIT)?;
        let (header, chunks) = bindings.receive(receiver, &hot)?;
        // The unpaged digest alone does not bind the retry ledger or maxima.
        if encode_logical_slice(&header, &chunks) != full {
            return Err(corrupt("archived repair differs from full slice"));
        }
        Ok(ArchivedRepair {
            header,
            chunks,
            full_bytes: full.len(),
            hot_bytes: hot.len(),
            saved_bytes,
            reused_part_ids: bindings
                .parts
                .iter()
                .map(|(meta, _)| meta.part_id)
                .collect(),
            archive_bytes: bindings.bytes,
            unconfirmed_l1: bindings.unconfirmed,
        })
    }
}

#[derive(Default)]
struct ArchiveBindings<'a> {
    parts: Vec<(&'a SingleScopePartMeta, &'a ArchivedPart)>,
    bytes: usize,
    unconfirmed: ArchiveBudget,
}

impl<'a> ArchiveBindings<'a> {
    fn bind<F: Fs>(
        &mut self,
        slice: &mut SliceExport<F>,
        catalog: &'a BTreeMap<u64, SingleScopePartMeta>,
        lineage: &LineageHistory,
        receipts: &'a BTreeMap<u64, ArchivedPart>,
        mut rows_left: usize,
        mut budget: ArchiveBudget,
    ) -> Result<BTreeMap<ScopeId, Rows>> {
        let selector = &slice.selector;
        // Match prepare_slice_export's ordered descriptor selection. Never
        // re-open by name or derive the expected identity from the receipt.
        let mut selected = catalog.values().filter(|meta| {
            selector.scope_filter.is_none_or(|s| s == meta.scope_id)
                && meta.time_window.intersect(selector.time_range).is_some()
                && origin_overlaps(meta.min_origin, meta.max_origin, selector.seq_range)
        });
        let watermark = slice.slice_wm;
        let visible = |o: OriginSeq| {
            o.tablet_seq >= selector.seq_range.start.0
                && o.is_visible_at(watermark)
                && lineage.epoch_of(TabletSeq(o.tablet_seq)) == Some(Epoch(o.epoch))
        };
        let mut local = BTreeMap::<ScopeId, Rows>::new();
        for (scope, file) in std::mem::take(&mut slice.l1_files) {
            let meta = selected.next().ok_or(MISMATCH)?;
            if meta.tablet_id != selector.tablet_id || meta.scope_id != scope {
                return Err(MISMATCH);
            }
            let stat = file.metadata().map_err(storage_error)?;
            let len = usize::try_from(stat.len).map_err(|_| LIMIT)?;
            let candidate = receipts.get(&meta.part_id).filter(|_| {
                selector.time_range.contains_range(meta.time_window)
                    && visible(meta.min_origin)
                    && visible(meta.max_origin)
            });
            if let Some(receipt) = candidate {
                budget.parts = budget.parts.checked_sub(1).ok_or(LIMIT)?;
                budget.bytes = budget.bytes.checked_sub(len).ok_or(LIMIT)?;
                let count = meta
                    .sample_count
                    .checked_add(meta.exemplar_count)
                    .ok_or(LIMIT)?;
                rows_left = rows_left
                    .checked_sub(usize::try_from(count).map_err(|_| LIMIT)?)
                    .ok_or(LIMIT)?;
                if stat.is_dir || len != receipt.bytes() {
                    return Err(corrupt("archived repair source length mismatch"));
                }
                verify_source(&file, receipt)?;
            }
            let reader = L1PartReader::open(file)?;
            reader.verify_v1_meta(meta)?;
            let mut confirmed = false;
            if let Some(receipt) = candidate {
                confirmed = bind_whole_part(&reader, slice, visible, &mut local)?;
                if confirmed {
                    self.parts.push((meta, receipt));
                    self.bytes += len;
                }
            }
            let file = reader.into_parts().3;
            if file.metadata().map_err(storage_error)? != stat {
                return Err(corrupt("archived repair source changed"));
            }
            if !confirmed {
                self.unconfirmed.parts += 1;
                self.unconfirmed.bytes = self.unconfirmed.bytes.checked_add(len).ok_or(LIMIT)?;
            }
            slice.l1_files.push((scope, file));
        }
        if selected.next().is_some() {
            return Err(MISMATCH);
        }
        Ok(local)
    }

    // The receiver has only the shared immutable bindings, its own object
    // reader and the residual bytes. No baseline rows or local descriptors.
    fn receive<S: PartObjects>(
        &self,
        objects: S,
        hot: &[u8],
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)> {
        let (header, mut chunks) = decode_logical_slice(hot)?;
        let mut cold = BTreeMap::<ScopeId, Rows>::new();
        if !self.parts.is_empty() {
            // A warm publisher or previous repair must not mask an outage.
            let receiver = ColdTier::start(objects, self.bytes, 0)?;
            for &(meta, receipt) in &self.parts {
                let reader = receiver.open(receipt, meta)?;
                cold.entry(meta.scope_id).or_default().append(
                    meta.scope_id,
                    reader.read_all_samples()?,
                    reader.read_all_exemplars()?,
                );
            }
        }
        for chunk in &mut chunks {
            if let Some(rows) = cold.remove(&chunk.scope_id) {
                rows.merge(chunk);
            }
            for sample in &chunk.samples {
                verify_slice_sample(&header, sample)?;
            }
            for exemplar in &chunk.exemplars {
                verify_slice_exemplar(&header, exemplar)?;
            }
        }
        if !cold.is_empty() {
            return Err(corrupt("archived repair missing scope"));
        }
        verify_slice(&header, &chunks, None, false)?;
        Ok((header, chunks))
    }
}

fn verify_source(file: &impl File, receipt: &ArchivedPart) -> Result<()> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(receipt.bytes())
        .map_err(|_| LIMIT)?;
    bytes.resize(receipt.bytes(), 0);
    read_exact_at(file, &mut bytes, 0).map_err(storage_error)?;
    receipt
        .verify(&bytes)
        .map_err(|_| corrupt("archived repair source digest mismatch"))
}

// Lexicographic endpoints cannot prove a mixed-epoch cut. One unproven
// origin keeps the whole block on the normal path, including its exemplars.
fn bind_whole_part<F: Fs>(
    reader: &L1PartReader<F::File>,
    slice: &SliceExport<F>,
    visible: impl Fn(OriginSeq) -> bool,
    local: &mut BTreeMap<ScopeId, Rows>,
) -> Result<bool> {
    let scope = reader.meta().scope_id;
    let samples = reader.read_all_samples()?;
    let exemplars = reader.read_all_exemplars()?;
    let points = samples
        .iter()
        .map(|s| (s.series_id, s.timestamp_ms, s.origin))
        .chain(
            exemplars
                .iter()
                .map(|e| (e.series_id, e.timestamp_ms, e.origin)),
        );
    let range = slice.selector.time_range;
    for (series, ts, origin) in points {
        if !visible(origin) || !(range.min_ts..=range.max_ts).contains(&ts) {
            return Ok(false);
        }
        if !slice.selector.slot_range.contains(series.slot()) {
            return Err(MISMATCH);
        }
        verify_definition_origin(slice.directory.known_series_origin(scope, series)?, origin)?;
    }
    local
        .entry(scope)
        .or_default()
        .append(scope, samples, exemplars);
    Ok(true)
}

fn storage_error(error: std::io::Error) -> ContractError {
    ContractError::StorageIo(format!("archived repair source: {error}"))
}

// Same keys and within-key precedence as SliceExport::run_page. The ordinary
// export resolves overlaps with L0, staging and unconfirmed parts first.
#[derive(Default)]
struct Rows {
    samples: BTreeMap<BackfillKey, TimedSample>,
    exemplars: BTreeMap<BackfillKey, Vec<TimedExemplar>>,
}

impl Rows {
    fn append(&mut self, scope: ScopeId, samples: Vec<TimedSample>, exemplars: Vec<TimedExemplar>) {
        for s in samples {
            let key = page_key(scope, &s);
            if self
                .samples
                .get(&key)
                .is_none_or(|old| old.origin <= s.origin)
            {
                self.samples.insert(key, s);
            }
        }
        for ex in exemplars {
            let group = self
                .exemplars
                .entry(exemplar_page_key(scope, &ex))
                .or_default();
            if !group.iter().any(|old| old.same_point(&ex)) {
                group.push(ex);
            }
        }
    }

    fn subtract(&self, chunk: &mut LogicalSliceChunk) {
        let scope = chunk.scope_id;
        let (mut a, mut b) = (Vec::new(), Vec::new());
        chunk.samples.retain(|s| {
            let Some(cold) = self.samples.get(&page_key(scope, s)) else {
                return true;
            };
            // Preserve start timestamps, histograms, signed zero and NaN bits.
            a.clear();
            b.clear();
            encode_timed_sample(&mut a, s);
            encode_timed_sample(&mut b, cold);
            a != b
        });
        // Send all or none of a key's exemplars to preserve their exact order.
        let key = |ex: &TimedExemplar| exemplar_page_key(scope, ex);
        chunk.exemplars = chunk
            .exemplars
            .chunk_by(|a, b| key(a) == key(b))
            .filter(|group| {
                self.exemplars.get(&key(&group[0])).is_none_or(|cold| {
                    cold.len() != group.len()
                        || cold
                            .iter()
                            .zip(group.iter())
                            .any(|(a, b)| a.origin != b.origin || !a.same_point(b))
                })
            })
            .flatten()
            .cloned()
            .collect();
    }

    fn merge(mut self, chunk: &mut LogicalSliceChunk) {
        let scope = chunk.scope_id;
        for s in chunk.samples.drain(..) {
            self.samples.insert(page_key(scope, &s), s);
        }
        chunk.samples.extend(self.samples.into_values());
        for ex in &chunk.exemplars {
            self.exemplars.remove(&exemplar_page_key(scope, ex));
        }
        chunk
            .exemplars
            .extend(self.exemplars.into_values().flatten());
        chunk
            .exemplars
            .sort_by_key(|ex| exemplar_page_key(scope, ex));
    }
}
