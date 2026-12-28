// SPDX-License-Identifier: Apache-2.0
//! Bounded, in-process continuation of a single captured export. Each call
//! runs the native page algorithm again on the pinned files. Only one page
//! needs to be held at a time. Nothing here installs coverage.
//!
//! Like single-page repair, this accounts for encoded logical bytes and
//! verified object bodies. The extra source counters measure part-file
//! read_at bytes, excluding stat calls, in-memory rows and directory pages.
//! Every page repeats the native scan and L1 metadata validation. A page
//! with no reusable rows sends its complete native encoding without a GET.

use super::*;
use hourwing_faultfs::{DirEntry, Metadata};
use parking_lot::Mutex;
use std::io;

mod progress;
mod reopen;

use progress::{ExportedPages, FailedPage};

#[derive(Clone, Copy)]
struct Limits {
    rows: usize,
    bytes: usize,
    archive: ArchiveBudget,
    source_bytes: usize,
}

pub struct PagePlan<F: Fs> {
    source: ArchivedSliceExport<F>,
    pages: usize,
    page: Limits,
}

impl<F: Fs> ArchivedSliceExport<F> {
    /// Set the page count and per-page ceilings. Rows bound both the native
    /// page (including exemplars) and whole candidate rows before deduplication.
    /// Bytes bound the encoded page including the entire portable ledger.
    /// Source bytes bound actual L0/L1 reads, including local proof work.
    /// A part too large for whole-part row proof stays hot. A native key
    /// too large for one page or a failed admission stops the export.
    pub fn paged(
        self,
        max_pages: usize,
        max_rows: usize,
        max_bytes: usize,
        archive: ArchiveBudget,
        max_source_bytes: usize,
    ) -> PagePlan<F> {
        PagePlan {
            source: self,
            pages: max_pages,
            page: Limits {
                rows: max_rows,
                bytes: max_bytes,
                archive,
                source_bytes: max_source_bytes,
            },
        }
    }
}

enum Position {
    Expect(Option<BackfillCursor>),
    Failed(FailedPage),
    Complete,
}

pub struct ArchivedPages<'a, F: Fs, S: PartObjects> {
    plan: PagePlan<F>,
    receipts: &'a BTreeMap<u64, ArchivedPart>,
    receiver: Receiver<S>,
    left: Limits,
    candidate_rows_left: usize,
    position: Position,
    exported: ExportedPages,
}

impl<F: Fs> PagePlan<F> {
    /// Set independent cumulative ceilings in the same units. A part used
    /// by two pages consumes two admissions and two full object reads.
    /// Never shrink a native page to fit the remaining totals.
    pub fn start<S: PartObjects>(
        self,
        receipts: &BTreeMap<u64, ArchivedPart>,
        receiver: S,
        max_rows: usize,
        max_bytes: usize,
        archive: ArchiveBudget,
        max_source_bytes: usize,
    ) -> ArchivedPages<'_, F, S> {
        ArchivedPages {
            receipts,
            receiver: Receiver {
                objects: Some(receiver),
                tier: None,
                max_bytes: self.page.archive.bytes.min(archive.bytes),
            },
            plan: self,
            left: Limits {
                rows: max_rows,
                bytes: max_bytes,
                archive,
                source_bytes: max_source_bytes,
            },
            candidate_rows_left: max_rows,
            position: Position::Expect(None),
            exported: ExportedPages::default(),
        }
    }
}

/// Only fully verified pages escape. The logical and GET byte counts are
/// in `repair`. Unconfirmed L1 sizes describe the opened files separately.
#[derive(Debug)]
pub struct ArchivedPage {
    pub previous: Option<BackfillCursor>,
    pub next: Option<BackfillCursor>,
    pub more: bool,
    pub repair: ArchivedRepair,
    pub rows: usize,
    pub source_l0_bytes: usize,
    pub source_l1_bytes: usize,
    /// Additional local reads for metadata, receipt digests and row checks.
    pub proof_bytes: usize,
    /// Charged even if a candidate fails whole-part visibility and stays hot.
    pub candidates: ArchiveBudget,
    pub candidate_rows: usize,
}

impl<F: Fs, S: PartObjects> ArchivedPages<'_, F, S> {
    /// Completion of this exact export only, never a replica coverage claim.
    pub fn is_complete(&self) -> bool {
        matches!(self.position, Position::Complete)
    }

    /// Start with None and echo only the last verified page's next cursor.
    /// A skip, replay, extra call or failed page permanently stops this run.
    pub fn next_page(&mut self, previous: Option<BackfillCursor>) -> Result<ArchivedPage> {
        const CURSOR: ContractError =
            ContractError::InvalidArgument("unexpected archived page cursor");
        let valid = match self.position {
            Position::Expect(expected) => expected == previous,
            Position::Complete => false,
            Position::Failed(_) => return Err(CURSOR), // Preserve the original failure.
        };
        let mut failure = FailedPage {
            previous,
            before: self.remaining(),
            budget_exceeded: false,
            cost_unknown: valid && self.plan.pages != 0,
        };
        // Stay failed unless the entire reconstructed page verifies.
        self.position = Position::Failed(failure);
        if !valid {
            return Err(CURSOR);
        }
        self.export_page(previous).inspect_err(|error| {
            failure.budget_exceeded = error == &LIMIT;
            self.position = Position::Failed(failure);
        })
    }

    fn export_page(&mut self, previous: Option<BackfillCursor>) -> Result<ArchivedPage> {
        self.plan.pages = self.plan.pages.checked_sub(1).ok_or(LIMIT)?;
        let page = self.plan.page;
        let source = &self.plan.source;
        let reads = Mutex::new(ReadBudget {
            left: page.source_bytes.min(self.left.source_bytes),
            l0: 0,
            l1: 0,
            exhausted: false,
        });
        let read_error = |err| if reads.lock().exhausted { LIMIT } else { err };
        let (header, mut chunks, more) = pinned(&source.slice, &reads)
            .run_page(page.rows, page.bytes, previous.map(|cursor| cursor.after))
            .map_err(read_error)?;
        let through = last_key(&chunks);
        if through.is_none() && (more || previous.is_some()) {
            return Err(corrupt("empty archived continuation"));
        }
        let next = through.filter(|_| more).map(|after| BackfillCursor {
            window: header.selector.time_range,
            after,
        });
        let rows = chunks
            .iter()
            .try_fold(0usize, |n, chunk| {
                n.checked_add(chunk.samples.len())?
                    .checked_add(chunk.exemplars.len())
            })
            .ok_or(LIMIT)?;
        // Native paging may keep one oversized key. Never split it or allow
        // it to bypass either ceiling, even on an entirely hot transfer.
        if rows > page.rows {
            return Err(LIMIT);
        }
        let full = encode_logical_slice(&header, &chunks);
        if full.len() > page.bytes {
            return Err(LIMIT);
        }
        self.left.rows = self.left.rows.checked_sub(rows).ok_or(LIMIT)?;
        self.left.bytes = self.left.bytes.checked_sub(full.len()).ok_or(LIMIT)?;

        let source_l0_bytes = reads.lock().l0;
        let source_l1_bytes = reads.lock().l1;
        let hints = source.page_hints(
            &chunks,
            self.receipts,
            page,
            &mut self.left.archive,
            &mut self.candidate_rows_left,
        )?;
        let mut bindings = ArchiveBindings::default();
        let local = bindings
            .bind(
                &mut pinned(&source.slice, &reads),
                &source.catalog,
                &source.lineage,
                &hints.receipts,
                page.rows,
                page.archive,
            )
            .map_err(read_error)?;
        let proof_bytes = reads.lock().l1 - source_l1_bytes;
        self.left.source_bytes = self
            .left
            .source_bytes
            .checked_sub(source_l0_bytes + source_l1_bytes + proof_bytes)
            .ok_or(LIMIT)?;
        for chunk in &mut chunks {
            if let Some(rows) = local.get(&chunk.scope_id) {
                rows.subtract(chunk);
            }
        }
        drop(local);
        let hot = encode_logical_slice(&header, &chunks);
        drop(chunks);
        let saved_bytes = full.len().checked_sub(hot.len()).ok_or(LIMIT)?;
        if saved_bytes == 0 {
            // No exact sample or complete exemplar group was removed.
            bindings.parts.clear();
            bindings.bytes = 0;
        }
        let (header, chunks, archive_bytes) = self
            .receiver
            .receive(&bindings, &hot, previous, through, more)?;
        // Includes the complete ledger, definitions, slots and digest even
        // in the single-page case where the native digest omits some fields.
        if encode_logical_slice(&header, &chunks) != full {
            return Err(corrupt("archived repair differs from native page"));
        }
        let page = ArchivedPage {
            previous,
            next,
            more,
            rows,
            source_l0_bytes,
            source_l1_bytes,
            proof_bytes,
            candidates: hints.charged,
            candidate_rows: hints.rows,
            repair: ArchivedRepair {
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
                archive_bytes,
                unconfirmed_l1: bindings.unconfirmed,
            },
        };
        self.exported.record(&page, through);
        self.position = if more {
            Position::Expect(next)
        } else {
            Position::Complete
        };
        Ok(page)
    }
}

// The last item can be an exemplar with no sample. Keep epoch and sequence
// in the position even when the next page starts at the very same timestamp.
fn last_key(chunks: &[LogicalSliceChunk]) -> Option<BackfillKey> {
    let chunk = chunks.last()?;
    chunk
        .samples
        .last()
        .map(|s| page_key(chunk.scope_id, s))
        .max(
            chunk
                .exemplars
                .last()
                .map(|ex| exemplar_page_key(chunk.scope_id, ex)),
        )
}

#[derive(Default)]
struct Hints {
    receipts: BTreeMap<u64, ArchivedPart>,
    charged: ArchiveBudget,
    rows: usize,
}

impl<F: Fs> ArchivedSliceExport<F> {
    // Metadata can only exclude work. The original binder still checks the
    // pinned descriptor, receipt, every origin and every series definition.
    fn page_hints(
        &self,
        chunks: &[LogicalSliceChunk],
        receipts: &BTreeMap<u64, ArchivedPart>,
        page: Limits,
        archive_left: &mut ArchiveBudget,
        rows_left: &mut usize,
    ) -> Result<Hints> {
        let mut hints = Hints::default();
        let selector = &self.slice.selector;
        let visible = |o: OriginSeq| {
            o.tablet_seq >= selector.seq_range.start.0
                && o.is_visible_at(self.slice.slice_wm)
                && self.lineage.epoch_of(TabletSeq(o.tablet_seq)) == Some(Epoch(o.epoch))
        };
        for meta in self.catalog.values() {
            let Some(receipt) = receipts.get(&meta.part_id) else {
                continue;
            };
            if !selector.time_range.contains_range(meta.time_window)
                || !visible(meta.min_origin)
                || !visible(meta.max_origin)
            {
                continue;
            }
            let Ok(index) = chunks.binary_search_by_key(&meta.scope_id, |c| c.scope_id) else {
                continue;
            };
            let chunk = &chunks[index];
            let overlaps = |ts, origin| {
                (meta.time_window.min_ts..=meta.time_window.max_ts).contains(&ts)
                    && (meta.min_origin..=meta.max_origin).contains(&origin)
            };
            let sample_hit = chunk.samples.iter().any(|s| {
                overlaps(s.timestamp_ms, s.origin) && meta.series_bitmap.contains(s.series_id)
            });
            let exemplar_hit = meta.exemplar_count > 0
                && chunk
                    .exemplars
                    .iter()
                    .any(|ex| overlaps(ex.timestamp_ms, ex.origin));
            if !sample_hit && !exemplar_hit {
                continue;
            }
            let count = usize::try_from(
                meta.sample_count
                    .checked_add(meta.exemplar_count)
                    .ok_or(LIMIT)?,
            )
            .map_err(|_| LIMIT)?;
            // Whole-object proof cannot be streamed by the existing binder.
            // Leave parts that cannot fit its page row limit on the hot path.
            if count > page.rows - hints.rows {
                continue;
            }
            *rows_left = rows_left.checked_sub(count).ok_or(LIMIT)?;
            archive_left.parts = archive_left.parts.checked_sub(1).ok_or(LIMIT)?;
            archive_left.bytes = archive_left
                .bytes
                .checked_sub(receipt.bytes())
                .ok_or(LIMIT)?;
            hints.rows += count;
            hints.charged.parts += 1;
            hints.charged.bytes += receipt.bytes();
            if hints.charged.parts > page.archive.parts || hints.charged.bytes > page.archive.bytes
            {
                return Err(LIMIT);
            }
            hints.receipts.insert(meta.part_id, receipt.clone());
        }
        Ok(hints)
    }
}

struct Receiver<S: PartObjects> {
    objects: Option<S>,
    tier: Option<ColdTier<S>>,
    max_bytes: usize,
}

impl<S: PartObjects> Receiver<S> {
    // No source handles, baseline rows, or previous page data. Only verified
    // whole objects contribute rows in the native interval (previous, through].
    fn receive(
        &mut self,
        bindings: &ArchiveBindings<'_>,
        hot: &[u8],
        previous: Option<BackfillCursor>,
        through: Option<BackfillKey>,
        more: bool,
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>, usize)> {
        let (header, mut chunks) = decode_logical_slice(hot)?;
        let mut cold = BTreeMap::<ScopeId, Rows>::new();
        let mut archive_bytes = 0usize;
        for &(meta, receipt) in &bindings.parts {
            if let Some(objects) = self.objects.take() {
                // One receiver per run, no cache or reuse across pages.
                self.tier = Some(ColdTier::start(objects, self.max_bytes, 0)?);
            }
            let reader = self.tier.as_ref().ok_or(MISMATCH)?.open(receipt, meta)?;
            archive_bytes = archive_bytes
                .checked_add(usize::try_from(reader.file_size()).map_err(|_| LIMIT)?)
                .ok_or(LIMIT)?;
            let scope = meta.scope_id;
            let end = through.ok_or(MISMATCH)?;
            let within = |key| previous.is_none_or(|cursor| cursor.after < key) && key <= end;
            let mut samples = reader.read_all_samples()?;
            let mut exemplars = reader.read_all_exemplars()?;
            samples.retain(|s| within(page_key(scope, s)));
            exemplars.retain(|ex| within(exemplar_page_key(scope, ex)));
            cold.entry(scope)
                .or_default()
                .append(scope, samples, exemplars);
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
        if archive_bytes != bindings.bytes || !cold.is_empty() || last_key(&chunks) != through {
            return Err(corrupt("archived repair page boundary mismatch"));
        }
        verify_slice(&header, &chunks, previous, more)?;
        Ok((header, chunks, archive_bytes))
    }
}

// run_page takes ownership of a SliceExport. Give it read-only borrows of
// the same descriptors on every call, never paths or a new pool snapshot.
fn pinned<'a, F: Fs>(
    slice: &'a SliceExport<F>,
    reads: &'a Mutex<ReadBudget>,
) -> SliceExport<Pinned<'a, F::File>> {
    SliceExport {
        selector: slice.selector.clone(),
        slice_wm: slice.slice_wm,
        source_epoch: slice.source_epoch,
        l1_files: slice
            .l1_files
            .iter()
            .map(|(scope, file)| {
                (
                    *scope,
                    Pinned {
                        file,
                        reads,
                        l1: true,
                    },
                )
            })
            .collect(),
        l0_files: slice
            .l0_files
            .iter()
            .map(|file| Pinned {
                file,
                reads,
                l1: false,
            })
            .collect(),
        staging: slice.staging.clone(),
        staging_exemplars: Arc::clone(&slice.staging_exemplars),
        directory: Arc::clone(&slice.directory),
        max_local_by_slot: slice.max_local_by_slot.clone(),
        retry_ledger_entries: slice.retry_ledger_entries.clone(),
    }
}

struct ReadBudget {
    left: usize,
    l0: usize,
    l1: usize,
    exhausted: bool,
}

struct Pinned<'a, T> {
    file: &'a T,
    reads: &'a Mutex<ReadBudget>,
    l1: bool,
}

fn denied<T>() -> io::Result<T> {
    Err(io::ErrorKind::PermissionDenied.into())
}

impl<T: File> File for Pinned<'_, T> {
    fn read_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<usize> {
        let mut reads = self.reads.lock();
        if bytes.len() > reads.left {
            reads.exhausted = true;
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "archived repair source read budget exceeded",
            ));
        }
        let n = self.file.read_at(bytes, offset)?;
        if n > bytes.len() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        reads.left -= n;
        if self.l1 {
            reads.l1 += n;
        } else {
            reads.l0 += n;
        }
        Ok(n)
    }
    fn metadata(&self) -> io::Result<Metadata> {
        self.file.metadata()
    }
    fn write_at(&self, _: &[u8], _: u64) -> io::Result<usize> {
        denied()
    }
    fn append(&self, _: &[u8]) -> io::Result<usize> {
        denied()
    }
    fn set_len(&self, _: u64) -> io::Result<()> {
        denied()
    }
    fn fallocate(&self, _: u64, _: u64) -> io::Result<()> {
        denied()
    }
    fn sync_data(&self) -> io::Result<()> {
        denied()
    }
    fn sync_all(&self) -> io::Result<()> {
        denied()
    }
}

// SliceExport uses Fs only for the associated handle type.
impl<T: File> Fs for Pinned<'_, T> {
    type File = Self;
    fn open(&self, _: &Path, _: Open) -> io::Result<Self> {
        denied()
    }
    fn rename(&self, _: &Path, _: &Path) -> io::Result<()> {
        denied()
    }
    fn unlink(&self, _: &Path) -> io::Result<()> {
        denied()
    }
    fn mkdir(&self, _: &Path) -> io::Result<()> {
        denied()
    }
    fn read_dir(&self, _: &Path) -> io::Result<Vec<DirEntry>> {
        denied()
    }
    fn sync_dir(&self, _: &Path) -> io::Result<()> {
        denied()
    }
    fn metadata(&self, _: &Path) -> io::Result<Metadata> {
        denied()
    }
}
