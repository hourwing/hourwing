// SPDX-License-Identifier: Apache-2.0
//! Replica repair without whole-tablet copies: bounded logical-slice export that decodes part
//! files outside the pool lock, and re-enrollment of a returning replica that keeps the
//! history it already holds.

use super::*;
use crate::codec::{
    decode_timed_exemplar, decode_timed_sample, encode_timed_exemplar, encode_timed_sample,
};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_tablet_contract::coverage::BackfillKey;
use hourwing_tablet_contract::fence::EpochSeqSpan;
use hourwing_tablet_contract::ids::NodeId;

mod archived;

/// A logical slice export captured under the pool lock. [`SliceExport::run`] reads and decodes
/// the captured part files without holding the lock, so writers are never blocked by a copy.
pub struct SliceExport<F: Fs> {
    selector: LogicalSliceSelector,
    slice_wm: ReadWatermark,
    source_epoch: Epoch,
    l1_files: Vec<(ScopeId, F::File)>,
    l0_files: Vec<F::File>,
    staging: StagingRows,
    staging_exemplars: Arc<Vec<(ScopeId, TimedExemplar)>>,
    directory: Arc<ReplicaSeriesDirectory>,
    max_local_by_slot: BTreeMap<SlotId, u64>,
    retry_ledger_entries: Vec<ExportedRetryLedgerEntry>,
}

fn origin_overlaps(min: OriginSeq, max: OriginSeq, seqs: SeqRange) -> bool {
    // Across epochs neither lexicographic endpoint bounds the sequences.
    // Keep the candidate and let the row selector check the actual origin.
    min.epoch != max.epoch
        || (max.tablet_seq >= seqs.start.0 && min.tablet_seq <= seqs.end_inclusive.0)
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Checks the source role and coverage and opens the part files the slice can touch: parts
    /// outside its time window or whose origin sequences miss its sequence range are skipped.
    pub fn prepare_slice_export(&self, selector: &LogicalSliceSelector) -> Result<SliceExport<F>> {
        self.check_not_poisoned()?;
        let state = self
            .tablets
            .get(&selector.tablet_id)
            .ok_or(ContractError::UnknownTablet(selector.tablet_id))?;
        if state.coverage.scope_group != selector.scope_group
            || state.fence.slot_range != selector.slot_range
        {
            return Err(ContractError::InvalidArgument(
                "LogicalSliceSelector coordinates mismatch tablet",
            ));
        }
        let effective_wm = match state.fence.role {
            TabletRole::Primary | TabletRole::Secondary => {
                ReadWatermark::new(state.fence.installed_epoch, state.fence.committed_seq)
            }
            TabletRole::RetainedSource => state.fence.donor_clamp.unwrap_or_else(|| {
                ReadWatermark::new(state.fence.installed_epoch, state.fence.committed_seq)
            }),
            TabletRole::Learner | TabletRole::FencedIsolate => {
                return Err(ContractError::RoleMismatch {
                    tablet_id: selector.tablet_id,
                    expected: "Primary|Secondary|RetainedSource",
                    actual: state.fence.role.as_str(),
                });
            }
        };
        if selector.seq_range.end_inclusive > effective_wm.committed_seq {
            return Err(ContractError::ReadWatermarkNotReached {
                tablet_id: selector.tablet_id,
                committed_seq: effective_wm.committed_seq,
                required_seq: selector.seq_range.end_inclusive,
            });
        }
        state
            .coverage
            .ensure_slice_exportable(selector.seq_range, selector.time_range)?;
        let slice_wm = ReadWatermark::new(effective_wm.epoch, selector.seq_range.end_inclusive);

        let open = |path: PathBuf| {
            self.fs.open(&path, Open::READ).map_err(|e| {
                ContractError::StorageIo(format!("export open {}: {e}", path.display()))
            })
        };
        let mut l1_files = Vec::new();
        for meta in state.l1_parts.values() {
            if selector.scope_filter.is_some_and(|f| f != meta.scope_id)
                || meta.time_window.intersect(selector.time_range).is_none()
                || !origin_overlaps(meta.min_origin, meta.max_origin, selector.seq_range)
            {
                continue;
            }
            l1_files.push((
                meta.scope_id,
                open(self.root.join(l1_part_filename(meta.part_id)))?,
            ));
        }
        let mut l0_files = Vec::new();
        for meta in state.l0_parts.values() {
            let relevant = meta.sections.iter().any(|sec| {
                selector.scope_filter.is_none_or(|f| f == sec.scope_id)
                    && sec
                        .section_time_range
                        .intersect(selector.time_range)
                        .is_some()
                    && origin_overlaps(sec.min_origin, sec.max_origin, selector.seq_range)
            });
            if relevant {
                l0_files.push(open(self.root.join(l0_part_filename(meta.part_id)))?);
            }
        }
        let max_local_by_slot = if state.fence.donor_clamp.is_some() {
            let mut clamped = BTreeMap::new();
            for def in state.directory.all_defs() {
                if def.first_origin.is_visible_at(effective_wm) {
                    let e = clamped.entry(def.series_id.slot()).or_insert(0u64);
                    *e = (*e).max(def.series_id.local());
                }
            }
            clamped
        } else {
            state.fence.max_local_by_slot.clone()
        };
        let retry_ledger_entries = state
            .retry_ledger
            .export_portable_entries(self.clock.now_millis())
            .into_iter()
            .filter(|e| {
                // A donor can be ahead of the enrollment cut. Keep the retry
                // prefix, but never certify writes beyond the exported cut.
                e.receipt.epoch <= slice_wm.epoch && e.receipt.tablet_seq <= slice_wm.committed_seq
            })
            .collect();
        Ok(SliceExport {
            selector: selector.clone(),
            slice_wm,
            source_epoch: effective_wm.epoch,
            l1_files,
            l0_files,
            staging: state.committed_staging(),
            staging_exemplars: Arc::clone(&state.staging_exemplars),
            directory: Arc::clone(&state.directory),
            max_local_by_slot,
            retry_ledger_entries,
        })
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Picks the longest window that starts at `window.min_ts` and, by this replica's part
    /// metadata and staging rows, holds at most `max_rows` rows of `seqs`. Rows are assumed
    /// to spread evenly over each part's time window; the export cuts the window again if a
    /// burst makes the estimate miss. The window holds at least one millisecond.
    pub fn plan_slice_window(
        &self,
        tablet_id: TabletId,
        seqs: SeqRange,
        window: TimeRange,
        max_rows: u64,
    ) -> Result<TimeRange> {
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let mut spans: Vec<(TimeRange, u64)> = Vec::new();
        for meta in state.l1_parts.values() {
            if meta.time_window.intersect(window).is_some()
                && origin_overlaps(meta.min_origin, meta.max_origin, seqs)
            {
                spans.push((
                    meta.time_window,
                    meta.sample_count.saturating_add(meta.exemplar_count),
                ));
            }
        }
        for meta in state.l0_parts.values() {
            for sec in &meta.sections {
                if sec.section_time_range.intersect(window).is_some()
                    && origin_overlaps(sec.min_origin, sec.max_origin, seqs)
                {
                    spans.push((
                        sec.section_time_range,
                        sec.sample_count.saturating_add(sec.exemplar_count),
                    ));
                }
            }
        }
        let mut staged: Vec<i64> = state
            .staging_samples
            .iter()
            .filter(|(_, row)| {
                row.origin.tablet_seq >= seqs.start.0
                    && row.origin.tablet_seq <= seqs.end_inclusive.0
                    && row.timestamp_ms >= window.min_ts
                    && row.timestamp_ms <= window.max_ts
            })
            .map(|(_, row)| row.timestamp_ms)
            .chain(
                state
                    .staging_exemplars
                    .iter()
                    .filter(|(_, ex)| {
                        ex.origin.tablet_seq >= seqs.start.0
                            && ex.origin.tablet_seq <= seqs.end_inclusive.0
                            && ex.timestamp_ms >= window.min_ts
                            && ex.timestamp_ms <= window.max_ts
                    })
                    .map(|(_, ex)| ex.timestamp_ms),
            )
            .collect();
        staged.sort_unstable();
        let rows_through = |end: i64| -> f64 {
            let mut rows = staged.partition_point(|&ts| ts <= end) as f64;
            for (span, count) in &spans {
                let lo = span.min_ts.max(window.min_ts);
                let hi = span.max_ts.min(end);
                if hi < lo {
                    continue;
                }
                let width = (i128::from(span.max_ts) - i128::from(span.min_ts) + 1) as f64;
                let overlap = (i128::from(hi) - i128::from(lo) + 1) as f64;
                rows += *count as f64 * (overlap / width).min(1.0);
            }
            rows
        };
        let budget = max_rows as f64;
        if rows_through(window.max_ts) <= budget {
            return Ok(window);
        }
        // The largest end whose estimate fits; the estimate grows with the end.
        let (mut lo, mut hi) = (window.min_ts, window.max_ts);
        while lo < hi {
            let mid = (i128::from(lo) + (i128::from(hi) - i128::from(lo) + 1) / 2) as i64;
            if rows_through(mid) <= budget {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        Ok(TimeRange {
            min_ts: window.min_ts,
            max_ts: lo,
        })
    }
}

impl<F: Fs> SliceExport<F> {
    /// Decode a page, observing the origin and exact encoded size of each sample.
    /// The observer is provisional until the page is validated and installed.
    pub fn decode_page(
        bytes: &[u8],
        observe: impl FnMut(OriginSeq, usize),
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)> {
        decode_observed(bytes, observe)
    }

    /// Decodes the captured parts and staging rows. Returns `Ok(None)` once more than
    /// `max_samples` rows match, so the caller can ask for a narrower window.
    pub fn run(
        self,
        max_samples: usize,
    ) -> Result<Option<(LogicalSliceHeader, Vec<LogicalSliceChunk>)>> {
        let (header, chunks, more) = self.run_page(max_samples, usize::MAX, None)?;
        Ok((!more).then_some((header, chunks)))
    }

    pub fn run_page(
        self,
        max_samples: usize,
        max_bytes: usize,
        after: Option<BackfillKey>,
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>, bool)> {
        #[derive(Default)]
        struct PageEntry {
            sample: Option<(TimedSample, usize)>,
            exemplars: Vec<(TimedExemplar, usize)>,
        }
        impl PageEntry {
            fn item_count(&self) -> usize {
                usize::from(self.sample.is_some()) + self.exemplars.len()
            }
            fn byte_len(&self) -> usize {
                self.sample.as_ref().map_or(0, |(_, s)| *s)
                    + self.exemplars.iter().map(|(_, s)| *s).sum::<usize>()
            }
        }

        struct PageAcc<'a> {
            selector: &'a LogicalSliceSelector,
            slice_wm: ReadWatermark,
            after: Option<BackfillKey>,
            max_samples: usize,
            max_bytes: usize,
            rows: BTreeMap<BackfillKey, PageEntry>,
            scratch: Vec<u8>,
            total_items: usize,
            sample_bytes: usize,
            first_omitted: Option<BackfillKey>,
        }
        impl PageAcc<'_> {
            fn evict_excess(&mut self) {
                while self.rows.len() > 1
                    && (self.total_items > self.max_samples || self.sample_bytes > self.max_bytes)
                {
                    let Some((omitted, entry)) = self.rows.pop_last() else {
                        break;
                    };
                    self.total_items -= entry.item_count();
                    self.sample_bytes -= entry.byte_len();
                    self.first_omitted = Some(omitted);
                }
            }

            fn record_sample(&mut self, scope: ScopeId, sample: TimedSample) {
                let key = page_key(scope, &sample);
                if self.after.is_some_and(|previous| key <= previous)
                    || self.first_omitted.is_some_and(|limit| key >= limit)
                    || self
                        .selector
                        .scope_filter
                        .is_some_and(|filter| filter != scope)
                    || !self.selector.slot_range.contains(sample.series_id.slot())
                    || !sample.origin.is_visible_at(self.slice_wm)
                    || sample.origin.tablet_seq < self.selector.seq_range.start.0
                    || sample.timestamp_ms < self.selector.time_range.min_ts
                    || sample.timestamp_ms > self.selector.time_range.max_ts
                    || self
                        .rows
                        .get(&key)
                        .and_then(|e| e.sample.as_ref())
                        .is_some_and(|(old, _)| old.origin > sample.origin)
                {
                    return;
                }
                self.scratch.clear();
                encode_timed_sample(&mut self.scratch, &sample);
                let size = self.scratch.len();
                let entry = self.rows.entry(key).or_default();
                if let Some((_, previous)) = entry.sample.replace((sample, size)) {
                    self.sample_bytes = self.sample_bytes - previous + size;
                } else {
                    self.total_items += 1;
                    self.sample_bytes += size;
                }
                self.evict_excess();
            }

            fn record_exemplar(&mut self, scope: ScopeId, ex: TimedExemplar) {
                let key = exemplar_page_key(scope, &ex);
                if self.after.is_some_and(|previous| key <= previous)
                    || self.first_omitted.is_some_and(|limit| key >= limit)
                    || self
                        .selector
                        .scope_filter
                        .is_some_and(|filter| filter != scope)
                    || !self.selector.slot_range.contains(ex.series_id.slot())
                    || !ex.origin.is_visible_at(self.slice_wm)
                    || ex.origin.tablet_seq < self.selector.seq_range.start.0
                    || ex.timestamp_ms < self.selector.time_range.min_ts
                    || ex.timestamp_ms > self.selector.time_range.max_ts
                {
                    return;
                }
                let entry = self.rows.entry(key).or_default();
                if entry.exemplars.iter().any(|(old, _)| old.same_point(&ex)) {
                    return;
                }
                self.scratch.clear();
                encode_timed_exemplar(&mut self.scratch, &ex);
                let size = self.scratch.len();
                entry.exemplars.push((ex, size));
                self.total_items += 1;
                self.sample_bytes += size;
                self.evict_excess();
            }
        }

        let selector = &self.selector;
        let slice_wm = self.slice_wm;
        let mut acc = PageAcc {
            selector,
            slice_wm,
            after,
            max_samples,
            max_bytes,
            rows: BTreeMap::new(),
            scratch: Vec::new(),
            total_items: 0,
            sample_bytes: 0,
            first_omitted: None,
        };

        for (scope, file) in self.l1_files {
            let reader = L1PartReader::open(file)?;
            for s in reader.read_all_samples()? {
                acc.record_sample(scope, s);
            }
            if reader.meta().exemplar_count > 0 {
                reader.visit_exemplars(|ex| {
                    acc.record_exemplar(scope, ex);
                    Ok(())
                })?;
            }
        }
        for file in self.l0_files {
            let reader = L0PartReader::open(file)?;
            let scopes: Vec<(ScopeId, bool)> = reader
                .section_summaries()
                .iter()
                .filter(|sec| {
                    sec.section_time_range
                        .intersect(selector.time_range)
                        .is_some()
                        && origin_overlaps(sec.min_origin, sec.max_origin, selector.seq_range)
                })
                .map(|sec| (sec.scope_id, sec.exemplar_count > 0))
                .collect();
            for (scope, has_exemplars) in scopes {
                for s in reader.read_all_scope_samples(scope)? {
                    acc.record_sample(scope, s);
                }
                if has_exemplars {
                    reader.visit_scope_exemplars(scope, |ex| {
                        acc.record_exemplar(scope, ex);
                        Ok(())
                    })?;
                }
            }
        }
        for (scope, s) in self.staging.iter() {
            acc.record_sample(*scope, s.into_owned());
        }
        for (scope, ex) in self.staging_exemplars.iter() {
            acc.record_exemplar(*scope, ex.clone());
        }
        let PageAcc {
            rows,
            mut scratch,
            first_omitted,
            ..
        } = acc;
        let mut header = LogicalSliceHeader {
            selector: selector.clone(),
            source_epoch: self.source_epoch,
            max_local_by_slot: self.max_local_by_slot,
            retry_ledger_entries: self.retry_ledger_entries,
            chunk_count: 0,
            content_sha256: [0; 32],
        };
        const MAX_VARINT: usize = 10;
        let mut used = encode_logical_slice(&header, &[]).len() + MAX_VARINT - 1;
        let mut chunks = Vec::<LogicalSliceChunk>::new();
        let mut last_series_in_chunk: Option<SeriesId> = None;
        let mut more = first_omitted.is_some();
        for ((scope_id, series_id, ..), entry) in rows {
            let new_scope = chunks.last().is_none_or(|chunk| chunk.scope_id != scope_id);
            let new_series = new_scope || last_series_in_chunk != Some(series_id);
            let definition = new_series
                .then(|| self.directory.get(series_id))
                .flatten()
                .filter(|def| def.first_origin.is_visible_at(slice_wm));
            scratch.clear();
            if let Some(def) = &definition {
                def.encode(&mut scratch);
            }
            let entry_bytes = entry.byte_len();
            used += entry_bytes + scratch.len() + if new_scope { 4 * MAX_VARINT } else { 0 };
            if used > max_bytes {
                more = true;
                break;
            }
            if new_scope {
                chunks.push(LogicalSliceChunk {
                    scope_id,
                    series_defs: Vec::new(),
                    samples: Vec::new(),
                    exemplars: Vec::new(),
                });
            }
            let chunk = chunks
                .last_mut()
                .ok_or(ContractError::InvalidArgument("missing slice chunk"))?;
            if let Some(def) = definition {
                chunk.series_defs.push(def);
            }
            if let Some((sample, _)) = entry.sample {
                chunk.samples.push(sample);
            }
            for (ex, _) in entry.exemplars {
                chunk.exemplars.push(ex);
            }
            last_series_in_chunk = Some(series_id);
        }
        if max_bytes != usize::MAX && chunks.is_empty() && (more || used > max_bytes) {
            return Err(ContractError::InvalidArgument(
                "backfill metadata or one sample exceeds page budget",
            ));
        }
        header.chunk_count = chunks.len() as u32;
        header.content_sha256 = page_digest(&header, &chunks, after, more);
        Ok((header, chunks, more))
    }
}

pub(super) fn page_key(scope: ScopeId, sample: &TimedSample) -> BackfillKey {
    (
        scope,
        sample.series_id,
        sample.timestamp_ms,
        sample.origin.epoch,
        sample.origin.tablet_seq,
    )
}

pub(super) fn exemplar_page_key(scope: ScopeId, ex: &TimedExemplar) -> BackfillKey {
    (
        scope,
        ex.series_id,
        ex.timestamp_ms,
        ex.origin.epoch,
        ex.origin.tablet_seq,
    )
}

/// The request supplies the previous position and the reply supplies the
/// continuation flag. Bind both to the ordered data, including the last
/// row from which the receiver derives the next cursor.
pub(super) fn page_digest(
    header: &LogicalSliceHeader,
    chunks: &[LogicalSliceChunk],
    after: Option<BackfillKey>,
    more: bool,
) -> [u8; 32] {
    let digest = compute_logical_slice_digest(&header.selector, chunks);
    if after.is_none() && !more {
        return digest;
    }
    let mut bytes = Vec::from(digest);
    bytes.push(u8::from(more));
    bytes.push(u8::from(after.is_some()));
    if let Some((scope, series, timestamp, epoch, seq)) = after {
        put_uvarint(&mut bytes, scope.0.into());
        put_uvarint(&mut bytes, series.0);
        put_varint(&mut bytes, timestamp);
        put_uvarint(&mut bytes, epoch);
        put_uvarint(&mut bytes, seq);
    }
    put_uvarint(&mut bytes, header.source_epoch.0);
    encode_slots(&mut bytes, &header.max_local_by_slot);
    crate::wal::encode_portable_entries(&mut bytes, &header.retry_ledger_entries);
    hourwing_tablet_contract::format::protocol_digest(b"backfill-page-v2", &bytes)
}

/// What a returning replica brings back and what it needs to rejoin as a secondary.
#[derive(Clone, Debug)]
pub struct Rejoin {
    pub epoch: Epoch,
    /// The primary's committed sequence when it installed `epoch`.
    pub cut: TabletSeq,
    /// The primary's lineage, used to verify the local entries above the local commit point.
    pub authoritative: LineageHistory,
    pub max_local_by_slot: BTreeMap<SlotId, u64>,
    pub retry_ledger: Vec<ExportedRetryLedgerEntry>,
    pub source: NodeId,
}

/// The longest local prefix that agrees with the primary. Historical entries below either
/// lineage's base are trusted only through the local commit point. A conflict within the
/// committed prefix disqualifies the copy for reuse.
pub fn rejoin_keep(local: &TabletFenceState, authoritative: &LineageHistory) -> TabletSeq {
    let mut keep = local.lineage.base_seq().max(authoritative.base_seq());
    if keep > local.committed_seq {
        return local.committed_seq;
    }
    // Either side can split an epoch into multiple spans. Advance by whole overlaps
    // so even a span ending at u64::MAX needs no successor.
    let mut mine = local.lineage.spans();
    let mut theirs = authoritative.spans();
    while let (Some(a), Some(b)) = (mine.first(), theirs.first()) {
        let end = a.end_seq.min(b.end_seq);
        if end > keep {
            if a.epoch != b.epoch {
                break;
            }
            keep = end;
        }
        if a.end_seq == end {
            mine = &mine[1..];
        }
        if b.end_seq == end {
            theirs = &theirs[1..];
        }
    }
    keep.min(local.durable_seq)
}

/// A secondary can have made a frame visible before the primary received its ack.
/// When rejoining at an older cut, CoverageManifest::rejoin lowers the watermark
/// but still lists the discarded frames in covered_seqs. Keep historical holes.
fn clip_rejoined_coverage(coverage: &CoverageManifest, source: NodeId) -> Result<CoverageManifest> {
    let cut = coverage.committed_seq;
    let mut clipped = if coverage.is_fully_caught_up() {
        CoverageManifest::new_full(
            coverage.scope_group,
            coverage.tablet_id,
            coverage.slot_range,
            coverage.epoch,
        )
    } else {
        let pending = coverage.pending_time_ranges();
        let bounds = pending
            .first()
            .zip(pending.last())
            .map(|(first, last)| TimeRange {
                min_ts: first.min_ts,
                max_ts: last.max_ts,
            });
        let mut partial = CoverageManifest::new_enrolling_with_backfill(
            coverage.scope_group,
            coverage.tablet_id,
            coverage.slot_range,
            coverage.epoch,
            cut,
            bounds,
            source,
        )?;
        // Restore completed windows between disjoint pending intervals.
        for pair in pending.windows(2) {
            let window = TimeRange::half_open(pair[0].max_ts.saturating_add(1), pair[1].min_ts)?;
            partial.install_backfill_slice(None, window)?;
        }
        partial
    };
    for range in coverage.covered_seqs() {
        if range.start > cut {
            break;
        }
        clipped.record_committed_write(
            SeqRange::new(range.start, range.end_inclusive.min(cut))?,
            None,
        )?;
    }
    for &time in coverage.covered_time_ranges() {
        clipped.record_committed_time_range(time);
    }
    clipped.committed_seq = cut;
    Ok(clipped)
}

/// One exclusive WAL or catalog publication. Scan the live pool only on
/// the first rebuild and hold successful replacements through the barrier.
#[derive(Default)]
struct StagedIdentities {
    remaining: Option<identity::RecoveryLimit>,
    charges: Vec<identity::RepairCharge>,
}

impl StagedIdentities {
    fn remaining<F: Fs, C: Clock>(
        &mut self,
        pool: &PersistentTabletPool<F, C>,
    ) -> identity::RecoveryLimit {
        *self
            .remaining
            .get_or_insert_with(|| pool.repair_allowance())
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Re-enrolls a stale or retained replica as the backfilling secondary of `rejoin.epoch`
    /// without copying the history it already holds. Rows above the verified prefix were never
    /// acknowledged; they leave staging, their definitions and receipts are dropped, and the
    /// lineage of the missing range is the primary's, so WAL replay cannot restore them.
    /// Returns `false` when the local copy cannot be kept and a fresh enrollment is needed.
    pub fn rejoin_secondary(&mut self, tablet_id: TabletId, rejoin: &Rejoin) -> Result<bool> {
        self.check_exclusive_storage()?;
        let old = self
            .tablets
            .get(&tablet_id)
            .cloned()
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let mut next_part_id = self.next_part_id;
        let mut new_parts = Vec::new();
        let mut identities = StagedIdentities::default();
        let staged = self.stage_rejoin(
            old,
            tablet_id,
            rejoin,
            &mut next_part_id,
            &mut new_parts,
            &mut identities,
        );
        let Some((state, _)) = staged? else {
            return Ok(false);
        };
        let mut staged_tablets = self.tablets.clone();
        let mut tracker = self.wal_tracker.clone();
        tracker.upsert_tablet_cut(tablet_id, state.fence.checkpoint_cut_seq)?;
        staged_tablets.insert(tablet_id, state);
        self.publish_manifest_with_files(
            staged_tablets,
            Some(tracker),
            next_part_id,
            &new_parts,
            &[],
            &[tablet_id],
        )?;
        Ok(true)
    }

    /// The state of `old` re-enrolled per `rejoin`, or `None` when it cannot be kept. Kept rows
    /// that cannot stay in the WAL move into a new L0 part, added to `new_parts`.
    fn stage_rejoin(
        &mut self,
        old: DiskTabletState,
        tablet_id: TabletId,
        rejoin: &Rejoin,
        next_part_id: &mut u64,
        new_parts: &mut Vec<PathBuf>,
        identities: &mut StagedIdentities,
    ) -> Result<Option<(DiskTabletState, TabletSeq)>> {
        if rejoin.epoch <= old.fence.installed_epoch || rejoin.epoch < old.fence.fenced_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id,
                request_epoch: rejoin.epoch,
                fenced_epoch: old.fence.fenced_epoch,
            });
        }
        let auth = &rejoin.authoritative;
        let keep = rejoin_keep(&old.fence, auth).min(rejoin.cut);
        if matches!(old.fence.role, TabletRole::Learner)
            || keep < old.fence.committed_seq.min(rejoin.cut)
            || keep < old.fence.checkpoint_cut_seq
            || old.fence.lineage.base_seq() > keep
            || auth.base_seq() > keep
            || auth.durable_seq() < rejoin.cut
        {
            return Ok(None);
        }
        let mut spans: Vec<EpochSeqSpan> = Vec::new();
        for sp in old.fence.lineage.spans() {
            if sp.start_seq > keep {
                break;
            }
            spans.push(EpochSeqSpan::new(
                sp.epoch,
                sp.start_seq,
                sp.end_seq.min(keep),
            )?);
        }
        // The primary's durable tail can cross the enrollment cut. Only (keep, cut]
        // belongs here, and an empty gap needs no successor even at u64::MAX.
        if keep < rejoin.cut {
            let first = keep.checked_next()?;
            for sp in auth.spans() {
                let start = sp.start_seq.max(first);
                let end = sp.end_seq.min(rejoin.cut);
                if start > end {
                    continue;
                }
                let piece = EpochSeqSpan::new(sp.epoch, start, end)?;
                match spans.last_mut() {
                    Some(last) if last.epoch == piece.epoch => last.end_seq = piece.end_seq,
                    _ => spans.push(piece),
                }
            }
        }
        let lineage = LineageHistory::from_spans(old.fence.lineage.base_seq(), spans)?;
        if lineage.durable_seq() != rejoin.cut
            || lineage
                .spans()
                .last()
                .is_some_and(|sp| sp.epoch > rejoin.epoch)
        {
            return Err(ContractError::InvalidArgument(
                "rejoin lineage must end at cut without exceeding the installed epoch",
            ));
        }

        let now = self.clock.now_millis();
        // A clean handoff changes no local sequence or origin. Keep the old checkpoint
        // cut so recovery replays the same WAL records and GC cannot reclaim them.
        // Gaps and divergent tails still require materializing the retained prefix.
        let keep_wal = old.fence.role == TabletRole::Primary
            && keep == rejoin.cut
            && old.fence.durable_seq == keep
            && old.fence.committed_seq == keep
            && old.coverage.is_fully_caught_up()
            && !old.staging_has_mismatched_seq
            && old.uncommitted_seq_bounds.is_empty();
        let mut state = old;
        let mut replacement = None;
        if state.directory.has_definition_after(keep) {
            let mut charge = self.repair_charge(identities.remaining(self));
            state.directory = self.retained_directory(&state, keep, &mut charge)?;
            state.directory_reset_gen = next_directory_reset_gen();
            state.dirty_defs = Arc::new(BTreeMap::new());
            replacement = Some(charge);
        }
        let mut by_scope: BTreeMap<ScopeId, L0ScopeInput> = BTreeMap::new();
        if !keep_wal {
            for (scope, row) in state
                .staging_samples
                .iter()
                .take(state.staging_frame_prefix(keep))
            {
                if row.origin.tablet_seq <= keep.0 {
                    by_scope
                        .entry(*scope)
                        .or_default()
                        .samples
                        .push(row.into_owned());
                }
            }
            for (scope, ex) in state.staging_exemplars.iter() {
                if ex.origin.tablet_seq <= keep.0 {
                    by_scope
                        .entry(*scope)
                        .or_default()
                        .exemplars
                        .push(ex.clone());
                }
            }
            state.staging_samples = StagingRows::new();
            state.staging_exemplars = Arc::default();
            state.sealed_staging_count = 0;
            state.staging_has_mismatched_seq = false;
            state.replay_frames = None;
            state.fence.checkpoint_cut_seq = rejoin.cut;
        }
        let mut kept_bounds: Option<TimeRange> = None;
        for (seq, tr) in state.uncommitted_seq_bounds.iter() {
            if seq <= keep {
                kept_bounds = Some(kept_bounds.map_or(tr, |b| TimeRange {
                    min_ts: b.min_ts.min(tr.min_ts),
                    max_ts: b.max_ts.max(tr.max_ts),
                }));
            }
        }
        state.uncommitted_seq_bounds.clear();
        let mut ledger = RetryLedger::new(self.config.ledger_config)?;
        let kept_receipts: Vec<ExportedRetryLedgerEntry> = state
            .retry_ledger
            .export_portable_entries(now)
            .into_iter()
            .filter(|e| e.receipt.tablet_seq <= keep)
            .collect();
        ledger.install_portable_entries(&kept_receipts, now)?;
        ledger.install_committed_entries(
            &rejoin.retry_ledger,
            now,
            ReadWatermark::new(rejoin.epoch, rejoin.cut),
            &lineage,
        )?;
        for receipt in state.retry_ledger.local_replications() {
            if receipt.receipt.tablet_seq <= keep {
                ledger.remember_replication(*receipt)?;
            }
        }
        state.retry_ledger = Arc::new(ledger);

        let mut coverage = state.coverage.rejoin(
            rejoin.epoch,
            state.fence.committed_seq,
            keep,
            rejoin.cut,
            rejoin.source,
        )?;
        if state.fence.committed_seq > rejoin.cut {
            coverage = clip_rejoined_coverage(&coverage, rejoin.source)?;
        }
        if let Some(tr) = kept_bounds {
            coverage.record_committed_time_range(tr);
        }
        state.coverage = Arc::new(coverage);
        let fence = &mut state.fence;
        fence.role = TabletRole::Secondary;
        fence.installed_epoch = rejoin.epoch;
        fence.fenced_epoch = rejoin.epoch;
        fence.durable_seq = rejoin.cut;
        fence.committed_seq = rejoin.cut;
        fence.donor_clamp = None;
        fence.lineage = lineage;
        for (&slot, &local) in &rejoin.max_local_by_slot {
            if !fence.slot_range.contains(slot) {
                return Err(ContractError::SlotOutOfRange {
                    slot,
                    expected: fence.slot_range,
                });
            }
            let e = fence.max_local_by_slot.entry(slot).or_insert(0);
            *e = (*e).max(local);
        }
        state.allocator = None;
        // Written last, so no failed check leaves the file behind.
        if !by_scope.is_empty() {
            let part_id = *next_part_id;
            let next = part_id
                .checked_add(1)
                .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
            let path = self.root.join(l0_part_filename(part_id));
            let meta = write_l0_part_file_with_exemplars(
                self.fs.as_ref(),
                &path,
                part_id,
                tablet_id,
                by_scope,
                self.config.zstd_level,
            )
            .inspect_err(|error| {
                let _ = self.fs.unlink(&path);
                // Only the durable part write can poison this session. A
                // rejected scratch rebuild above leaves the old copy usable.
                if matches!(error, ContractError::StorageIo(_)) {
                    self.set_poisoned();
                }
            })?;
            Arc::make_mut(&mut state.l0_parts).insert(part_id, meta);
            *next_part_id = next;
            new_parts.push(path);
        }
        identities.charges.extend(replacement);
        Ok(Some((state, keep)))
    }
}

/// One WAL record of a role change.
pub(super) type RoleRecord = (TabletId, Epoch, TabletSeq, ScopeId, WalRecordPayload);

/// A role change logged in the WAL. A node installs all role changes of one catalog change with
/// one durable append ([`PersistentTabletPool::apply_role_changes`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleChange {
    /// TLA+ `PromoteSecondaryWith`: the secondary becomes primary at the epoch and rolls its
    /// durable tail forward.
    Promote(TabletId, Epoch),
    /// The primary keeps its role at a new epoch.
    AdvanceIncumbent(TabletId, Epoch),
    /// TLA+ `ReconcileStaleReplica`: a copy outside the active pair is fenced at the epoch and
    /// kept read-only, clamped to its committed prefix.
    Retain(TabletId, Epoch),
}

impl RoleChange {
    pub fn tablet(self) -> TabletId {
        match self {
            Self::Promote(t, _) | Self::AdvanceIncumbent(t, _) | Self::Retain(t, _) => t,
        }
    }
}

/// A tablet change published in the manifest. A node installs all of them of one catalog change
/// with one publication ([`PersistentTabletPool::apply_catalog_changes`]).
#[derive(Clone, Debug)]
pub enum CatalogChange {
    /// Enrolls a secondary: keeps the local copy through `rejoin` when it can, and otherwise
    /// registers `fresh`, replacing any local copy.
    Enroll {
        rejoin: Option<Box<Rejoin>>,
        fresh: Box<TabletRegistration>,
    },
    /// Removes a copy that no configuration needs.
    Remove(TabletId),
}

/// In-memory observations of a published change. A verified lineage end may exceed
/// the contiguous covered prefix when the old copy still had historical gaps.
#[derive(Debug, Default)]
pub struct CatalogChangeReport {
    pub previous_prefix: TabletSeq,
    pub kept_through: Option<TabletSeq>,
    pub kept_prefix: TabletSeq,
    pub removed: bool,
}

fn covered_prefix(coverage: &CoverageManifest, limit: TabletSeq) -> TabletSeq {
    coverage
        .covered_seqs()
        .first()
        .filter(|range| range.start == TabletSeq::FIRST)
        .map_or(TabletSeq::ZERO, |range| range.end_inclusive.min(limit))
}

fn committed_prefix(state: &DiskTabletState) -> TabletSeq {
    covered_prefix(&state.coverage, state.fence.committed_seq)
}

struct PromotionSource {
    directory: Arc<ReplicaSeriesDirectory>,
    tablet: TabletId,
    slots: SlotRange,
    maxima: BTreeMap<SlotId, u64>,
}

/// The same optional scratch budget and storage session as recovery. No
/// durable file or pool lock is needed to prepare the new index.
struct PromotionPaging<F> {
    fs: Arc<F>,
    root: PathBuf,
    budget: Option<identity::PageBudget>,
    charge: identity::RepairCharge,
}

impl<F: Fs> PromotionPaging<F> {
    fn rebuild(
        mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        initial: PrimarySeriesAllocator,
    ) -> Result<(Arc<PrimarySeriesAllocator>, identity::RepairCharge)> {
        let mut allocator = Arc::new(initial);
        let mut errors = 0;
        identity::Rebuild::new(self.fs.as_ref(), &self.root, self.budget, &mut errors)
            .with_repair(&mut self.charge)
            .seed(directory, &mut allocator, self.budget)?;
        Ok((allocator, self.charge))
    }
}

/// Copy-on-write identity inputs for building an allocator outside the WAL gate.
/// Only the exclusive install may advance a fence or publish the allocator.
pub struct PromotionSeed<F = hourwing_faultfs::RealFs> {
    source: PromotionSource,
    paging: PromotionPaging<F>,
}

pub struct PreparedPromotion {
    seed: PromotionSource,
    allocator: Arc<PrimarySeriesAllocator>,
    charge: identity::RepairCharge,
}

impl<F: Fs> PromotionSeed<F> {
    pub fn build(self) -> Result<PreparedPromotion> {
        let mut seed = self.source;
        let initial =
            PrimarySeriesAllocator::from_max_local_ids(seed.tablet, seed.slots, &seed.maxima)?;
        let (allocator, charge) = self.paging.rebuild(&mut seed.directory, initial)?;
        Ok(PreparedPromotion {
            seed,
            allocator,
            charge,
        })
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Truncating a rejected tail can keep almost the entire old history.
    /// Build the replacement with recovery's paging allowance while older
    /// readers continue to hold the original directory.
    fn retained_directory(
        &self,
        old: &DiskTabletState,
        keep: TabletSeq,
        charge: &mut identity::RepairCharge,
    ) -> Result<Arc<ReplicaSeriesDirectory>> {
        let tablet = old.fence.tablet_id;
        let budget = identity::threshold(&self.config, self.tablets.len());
        let mut errors = 0;
        let mut directory = Arc::new(ReplicaSeriesDirectory::with_label_cache(
            tablet,
            old.fence.slot_range,
            self.label_cache.clone(),
        ));
        let mut rebuild = identity::Rebuild::new(self.fs.as_ref(), &self.root, budget, &mut errors)
            .with_repair(charge);
        old.directory
            .all_defs()
            .filter(|def| def.first_origin.tablet_seq <= keep.0)
            .try_for_each(|def| rebuild.apply(&mut directory, def))?;
        if let Some(budget) = budget {
            rebuild.finish_directory(&mut directory, tablet, budget)?;
        }
        Ok(directory)
    }

    fn promotion_paging(&self, remaining: identity::RecoveryLimit) -> PromotionPaging<F> {
        PromotionPaging {
            fs: self.fs.clone(),
            root: self.root.clone(),
            budget: identity::threshold(&self.config, self.tablets.len()),
            charge: self.repair_charge(remaining),
        }
    }

    pub(super) fn stage_promotion(
        &self,
        state: &mut DiskTabletState,
        tablet_id: TabletId,
        new_epoch: Epoch,
        prepared: Option<PreparedPromotion>,
    ) -> Result<RoleRecord> {
        self.stage_charged_promotion(
            state,
            tablet_id,
            new_epoch,
            prepared,
            &mut StagedIdentities::default(),
        )
    }

    fn stage_charged_promotion(
        &self,
        state: &mut DiskTabletState,
        tablet_id: TabletId,
        new_epoch: Epoch,
        prepared: Option<PreparedPromotion>,
        identities: &mut StagedIdentities,
    ) -> Result<RoleRecord> {
        let prev_committed = state.fence.committed_seq;
        let initial = state.fence.promote_to_primary(new_epoch)?;
        let remaining = identities.remaining(self);
        // A concurrent write can register an ID or advance a slot high-water
        // mark. A different allocation, even with the same length, is stale.
        let (allocator, charge) = if let Some(mut valid) = prepared.filter(|ready| {
            ready.seed.tablet == tablet_id
                && ready.seed.slots == state.fence.slot_range
                && ready.seed.maxima == state.fence.max_local_by_slot
                && Arc::ptr_eq(&ready.seed.directory, &state.directory)
        }) {
            valid.charge.recheck(remaining)?;
            (valid.allocator, valid.charge)
        } else {
            // Rebuild only after the fence check. A valid prepared index
            // does no scratch I/O in the exclusive installation path.
            self.promotion_paging(remaining)
                .rebuild(&mut state.directory, initial)?
        };
        state.allocator = Some(allocator);
        Arc::make_mut(&mut state.coverage).advance_epoch(new_epoch)?;
        state.sync_committed_coverage(prev_committed, state.fence.committed_seq)?;
        identities.charges.push(charge);
        Ok((
            tablet_id,
            new_epoch,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalRecordPayload::PromoteToPrimary { new_epoch },
        ))
    }
}

impl DiskTabletState {
    pub(super) fn stage_incumbent_advance(
        &mut self,
        tablet_id: TabletId,
        new_epoch: Epoch,
    ) -> Result<RoleRecord> {
        self.fence.advance_incumbent_epoch(new_epoch)?;
        Arc::make_mut(&mut self.coverage).advance_epoch(new_epoch)?;
        Ok((
            tablet_id,
            new_epoch,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalRecordPayload::AdvanceIncumbentEpoch { new_epoch },
        ))
    }

    pub(super) fn stage_fence(
        &mut self,
        tablet_id: TabletId,
        min_epoch: Epoch,
    ) -> Result<(Epoch, RoleRecord)> {
        let fenced = self.fence.fence_tablet(min_epoch)?;
        if self.fence.role != TabletRole::Primary {
            self.allocator = None;
        }
        Ok((
            fenced,
            (
                tablet_id,
                fenced,
                TabletSeq::ZERO,
                ScopeId::DEFAULT,
                WalRecordPayload::Fence { min_epoch: fenced },
            ),
        ))
    }

    pub(super) fn stage_retained_source(
        &mut self,
        tablet_id: TabletId,
        donor_clamp: Option<ReadWatermark>,
    ) -> Result<RoleRecord> {
        let min_epoch = self.fence.fenced_epoch;
        let prev_committed = self.fence.committed_seq;
        self.fence.mark_retained_source(min_epoch, donor_clamp)?;
        self.allocator = None;
        let target_seq = donor_clamp.map_or(self.fence.durable_seq, |c| c.committed_seq);
        if target_seq > prev_committed {
            let visible = self.fence.advance_committed_seq(target_seq);
            self.sync_committed_coverage(prev_committed, visible)?;
        }
        Ok((
            tablet_id,
            min_epoch,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalRecordPayload::MarkRetainedSource {
                min_epoch,
                donor_clamp,
            },
        ))
    }

    /// Fences at `epoch` and, unless already a donor or a learner, keeps the copy read-only,
    /// clamped to the committed prefix it held before the fence.
    fn stage_retain(&mut self, tablet_id: TabletId, epoch: Epoch) -> Result<Vec<RoleRecord>> {
        let committed = self.fence.committed_seq;
        let clamp = (committed > TabletSeq::ZERO).then(|| {
            ReadWatermark::new(
                self.fence
                    .lineage
                    .epoch_of(committed)
                    .unwrap_or(self.fence.installed_epoch),
                committed,
            )
        });
        let retain = !matches!(
            self.fence.role,
            TabletRole::RetainedSource | TabletRole::Learner
        );
        let mut records = Vec::new();
        if self.fence.fenced_epoch < epoch {
            records.push(self.stage_fence(tablet_id, epoch)?.1);
        }
        // None authorizes a clean donor's entire durable tail. An automatic
        // demotion with no committed prefix has no such authorization.
        if retain && committed == TabletSeq::ZERO && self.fence.durable_seq > committed {
            if self.fence.role != TabletRole::FencedIsolate {
                return Err(ContractError::InvalidArgument(
                    "retaining an uncommitted tail requires a newer fence",
                ));
            }
            return Ok(records);
        }
        if retain {
            records.push(self.stage_retained_source(tablet_id, clamp)?);
        }
        Ok(records)
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Applies role changes with one durable WAL append for all of them. Returns one result per
    /// change, in order: a change that fails its checks leaves its tablet as it was and does not
    /// hold back the others. A failed append fails the call and poisons the pool.
    pub fn apply_role_changes(&mut self, changes: &[RoleChange]) -> Result<Vec<Result<()>>> {
        self.apply_prepared_role_changes(changes, BTreeMap::new())
    }

    pub fn promotion_seed(&self, tablet: TabletId) -> Option<PromotionSeed<F>> {
        let state = self.tablets.get(&tablet)?;
        (state.fence.role == TabletRole::Secondary).then(|| PromotionSeed {
            source: PromotionSource {
                directory: state.directory.clone(),
                tablet,
                slots: state.fence.slot_range,
                maxima: state.fence.max_local_by_slot.clone(),
            },
            paging: self.promotion_paging(self.repair_allowance()),
        })
    }

    /// A stale or missing precomputation falls back to the normal fenced rebuild.
    pub fn apply_prepared_role_changes(
        &mut self,
        changes: &[RoleChange],
        mut promotions: BTreeMap<TabletId, PreparedPromotion>,
    ) -> Result<Vec<Result<()>>> {
        self.check_exclusive_storage()?;
        let mut staged: BTreeMap<TabletId, DiskTabletState> = BTreeMap::new();
        let mut identities = StagedIdentities::default();
        let mut records = Vec::new();
        let mut results = Vec::with_capacity(changes.len());
        for &change in changes {
            let tablet_id = change.tablet();
            let Some(current) = staged
                .get(&tablet_id)
                .or_else(|| self.tablets.get(&tablet_id))
            else {
                results.push(Err(ContractError::UnknownTablet(tablet_id)));
                continue;
            };
            let mut state = current.clone();
            let staged_records = match change {
                RoleChange::Promote(_, epoch) => self
                    .stage_charged_promotion(
                        &mut state,
                        tablet_id,
                        epoch,
                        promotions.remove(&tablet_id),
                        &mut identities,
                    )
                    .map(|r| vec![r]),
                RoleChange::AdvanceIncumbent(_, epoch) => state
                    .stage_incumbent_advance(tablet_id, epoch)
                    .map(|r| vec![r]),
                RoleChange::Retain(_, epoch) => state.stage_retain(tablet_id, epoch),
            };
            results.push(staged_records.map(|r| {
                records.extend(r);
                staged.insert(tablet_id, state);
            }));
        }
        if !records.is_empty() {
            self.append_wal_or_poison(&records)?;
        }
        for (tablet_id, state) in staged {
            self.fences.sync_tablet(state.scope_group, &state.fence);
            self.tablets.insert(tablet_id, state);
        }
        Ok(results)
    }

    /// Applies enrollments and removals with one manifest publication for all of them. Returns
    /// one result per change, in order: for an enrollment whether the local copy was kept, for a
    /// removal whether a copy existed. A change that fails its checks is left out; a failed
    /// publication fails the call and poisons the pool.
    pub fn apply_catalog_changes(
        &mut self,
        changes: Vec<CatalogChange>,
    ) -> Result<Vec<Result<bool>>> {
        self.apply_catalog_changes_with_report(changes)
            .map(|results| {
                results
                    .into_iter()
                    .map(|result| {
                        result.map(|report| report.kept_through.is_some() || report.removed)
                    })
                    .collect()
            })
    }

    /// Same publication and per-change errors as [Self::apply_catalog_changes]. Report
    /// the actual clipped keep point from staging, never the new fence (set to the cut).
    pub fn apply_catalog_changes_with_report(
        &mut self,
        changes: Vec<CatalogChange>,
    ) -> Result<Vec<Result<CatalogChangeReport>>> {
        self.check_exclusive_storage()?;
        let mut staged_tablets = self.tablets.clone();
        let mut tracker = self.wal_tracker.clone();
        let mut next_part_id = self.next_part_id;
        let mut new_parts = Vec::new();
        let mut obsolete = Vec::new();
        let mut changed = Vec::new();
        let mut identities = StagedIdentities::default();
        let mut publish = false;
        let mut results = Vec::with_capacity(changes.len());
        for change in changes {
            let result = match change {
                CatalogChange::Enroll { rejoin, fresh } => {
                    let tablet_id = fresh.tablet_id;
                    let kept = match (&rejoin, staged_tablets.get(&tablet_id)) {
                        (Some(rejoin), Some(old)) => self.stage_rejoin(
                            old.clone(),
                            tablet_id,
                            rejoin,
                            &mut next_part_id,
                            &mut new_parts,
                            &mut identities,
                        ),
                        _ => Ok(None),
                    };
                    kept.and_then(|kept| {
                        let (state, kept_through) = match kept {
                            Some((state, keep)) => (state, Some(keep)),
                            None => (self.new_registered_state(*fresh)?, None),
                        };
                        let report = CatalogChangeReport {
                            previous_prefix: staged_tablets
                                .get(&tablet_id)
                                .map_or(TabletSeq::ZERO, committed_prefix),
                            kept_through,
                            kept_prefix: kept_through.map_or(TabletSeq::ZERO, |keep| {
                                covered_prefix(&state.coverage, keep)
                            }),
                            removed: false,
                        };
                        if kept_through.is_none() {
                            if let Some(old) = staged_tablets.get(&tablet_id) {
                                obsolete.extend(
                                    old.l0_parts
                                        .keys()
                                        .map(|&id| self.root.join(l0_part_filename(id))),
                                );
                                obsolete.extend(
                                    old.l1_parts
                                        .keys()
                                        .map(|&id| self.root.join(l1_part_filename(id))),
                                );
                            }
                            tracker.unregister_tablet(tablet_id);
                        }
                        tracker.upsert_tablet_cut(tablet_id, state.fence.checkpoint_cut_seq)?;
                        // Retaining the directory only needs its outstanding dirty definitions.
                        if !staged_tablets
                            .get(&tablet_id)
                            .is_some_and(|old| Arc::ptr_eq(&old.directory, &state.directory))
                        {
                            changed.push(tablet_id);
                        }
                        staged_tablets.insert(tablet_id, state);
                        publish = true;
                        Ok(report)
                    })
                }
                CatalogChange::Remove(tablet_id) => {
                    let removed = staged_tablets.remove(&tablet_id);
                    if let Some(old) = &removed {
                        obsolete.extend(
                            old.l0_parts
                                .keys()
                                .map(|&id| self.root.join(l0_part_filename(id))),
                        );
                        obsolete.extend(
                            old.l1_parts
                                .keys()
                                .map(|&id| self.root.join(l1_part_filename(id))),
                        );
                        tracker.unregister_tablet(tablet_id);
                        changed.push(tablet_id);
                        publish = true;
                    }
                    Ok(CatalogChangeReport {
                        previous_prefix: removed.as_ref().map_or(TabletSeq::ZERO, committed_prefix),
                        removed: removed.is_some(),
                        ..Default::default()
                    })
                }
            };
            results.push(result);
        }
        if publish {
            self.publish_manifest_with_files(
                staged_tablets,
                Some(tracker),
                next_part_id,
                &new_parts,
                &obsolete,
                &changed,
            )?;
        }
        Ok(results)
    }
}

/// What a primary hands a joining secondary: the enrollment cut, the lineage that verifies the
/// secondary's own entries, and the allocator and retry state the model's `ENROLL` assigns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Enrollment {
    pub cut: TabletSeq,
    pub lineage: LineageHistory,
    pub max_local_by_slot: BTreeMap<SlotId, u64>,
    pub retry_ledger: Vec<ExportedRetryLedgerEntry>,
}

const ENROLLMENT_MAGIC: &[u8; 8] = b"HWENRL01";
const SLICE_MAGIC: &[u8; 8] = b"HWSLCE01";
const SLICE_MAGIC_V2: &[u8; 8] = b"HWSLCE02";

fn corrupt(what: &'static str) -> ContractError {
    ContractError::CorruptFormat(what)
}

fn read_u64(r: &mut Reader<'_>, what: &'static str) -> Result<u64> {
    r.uvarint().map_err(|_| corrupt(what))
}

fn read_count(r: &mut Reader<'_>, what: &'static str) -> Result<usize> {
    let count = usize::try_from(read_u64(r, what)?).map_err(|_| corrupt(what))?;
    if count > r.remaining() {
        return Err(corrupt(what));
    }
    Ok(count)
}

fn read_i64(r: &mut Reader<'_>, what: &'static str) -> Result<i64> {
    r.varint().map_err(|_| corrupt(what))
}

fn encode_slots(out: &mut Vec<u8>, slots: &BTreeMap<SlotId, u64>) {
    put_uvarint(out, slots.len() as u64);
    for (slot, local) in slots {
        put_uvarint(out, u64::from(slot.0));
        put_uvarint(out, *local);
    }
}

fn decode_slots(r: &mut Reader<'_>) -> Result<BTreeMap<SlotId, u64>> {
    let mut slots = BTreeMap::new();
    for _ in 0..read_count(r, "slot count")? {
        let slot = u16::try_from(read_u64(r, "slot")?).map_err(|_| corrupt("slot"))?;
        slots.insert(SlotId(slot), read_u64(r, "slot local id")?);
    }
    Ok(slots)
}

impl Enrollment {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = ENROLLMENT_MAGIC.to_vec();
        put_uvarint(&mut out, self.cut.0);
        put_uvarint(&mut out, self.lineage.base_seq().0);
        put_uvarint(&mut out, self.lineage.spans().len() as u64);
        for span in self.lineage.spans() {
            put_uvarint(&mut out, span.epoch.0);
            put_uvarint(&mut out, span.start_seq.0);
            put_uvarint(&mut out, span.end_seq.0);
        }
        encode_slots(&mut out, &self.max_local_by_slot);
        crate::wal::encode_portable_entries(&mut out, &self.retry_ledger);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let body = bytes
            .strip_prefix(ENROLLMENT_MAGIC)
            .ok_or(corrupt("enrollment magic"))?;
        let mut r = Reader::new(body);
        let cut = TabletSeq(read_u64(&mut r, "enrollment cut")?);
        let base = TabletSeq(read_u64(&mut r, "lineage base")?);
        let mut spans = Vec::new();
        for _ in 0..read_count(&mut r, "lineage span count")? {
            spans.push(EpochSeqSpan::new(
                Epoch(read_u64(&mut r, "lineage epoch")?),
                TabletSeq(read_u64(&mut r, "lineage start")?),
                TabletSeq(read_u64(&mut r, "lineage end")?),
            )?);
        }
        let lineage = LineageHistory::from_spans(base, spans)?;
        let max_local_by_slot = decode_slots(&mut r)?;
        let retry_ledger = crate::wal::decode_portable_entries(&mut r)?;
        if r.remaining() != 0 {
            return Err(corrupt("trailing enrollment bytes"));
        }
        Ok(Self {
            cut,
            lineage,
            max_local_by_slot,
            retry_ledger,
        })
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Answers a joining secondary. Only the primary that installed `epoch` answers, after
    /// which nothing commits at `epoch` until that secondary is durable, so the cut is stable.
    pub fn export_enrollment(&self, tablet_id: TabletId, epoch: Epoch) -> Result<Enrollment> {
        self.check_not_poisoned()?;
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let fence = &state.fence;
        if fence.role != TabletRole::Primary
            || fence.installed_epoch != epoch
            || fence.fenced_epoch != epoch
        {
            return Err(ContractError::RoleMismatch {
                tablet_id,
                expected: "Primary at the requested epoch",
                actual: fence.role.as_str(),
            });
        }
        let now = self.clock.now_millis();
        Ok(Enrollment {
            cut: fence.committed_seq,
            lineage: fence.lineage.clone(),
            max_local_by_slot: fence.max_local_by_slot.clone(),
            retry_ledger: state
                .retry_ledger
                .export_portable_entries(now)
                .into_iter()
                .filter(|e| e.receipt.tablet_seq <= fence.committed_seq)
                .collect(),
        })
    }

    /// The earliest and latest timestamps this replica has committed, if any.
    pub fn tablet_time_bounds(&self, tablet_id: TabletId) -> Result<Option<TimeRange>> {
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let mut bounds = state.coverage.covered_time_bounds();
        let mut widen = |tr: TimeRange| {
            bounds = Some(bounds.map_or(tr, |b: TimeRange| TimeRange {
                min_ts: b.min_ts.min(tr.min_ts),
                max_ts: b.max_ts.max(tr.max_ts),
            }));
        };
        for meta in state.l1_parts.values() {
            widen(meta.time_window);
        }
        for meta in state.l0_parts.values() {
            for sec in &meta.sections {
                widen(sec.section_time_range);
            }
        }
        for (_, row) in state.staging_samples.iter() {
            widen(TimeRange {
                min_ts: row.timestamp_ms,
                max_ts: row.timestamp_ms,
            });
        }
        for (_, ex) in state.staging_exemplars.iter() {
            widen(TimeRange {
                min_ts: ex.timestamp_ms,
                max_ts: ex.timestamp_ms,
            });
        }
        Ok(bounds)
    }
}

fn encode_selector(out: &mut Vec<u8>, s: &LogicalSliceSelector) {
    put_uvarint(out, u64::from(s.scope_group.0));
    put_uvarint(out, s.tablet_id.0);
    put_uvarint(out, u64::from(s.slot_range.start));
    put_uvarint(out, u64::from(s.slot_range.end_inclusive));
    match s.scope_filter {
        Some(scope) => {
            out.push(1);
            put_uvarint(out, u64::from(scope.0));
        }
        None => out.push(0),
    }
    put_uvarint(out, s.seq_range.start.0);
    put_uvarint(out, s.seq_range.end_inclusive.0);
    put_varint(out, s.time_range.min_ts);
    put_varint(out, s.time_range.max_ts);
}

fn decode_selector(r: &mut Reader<'_>) -> Result<LogicalSliceSelector> {
    let group = u32::try_from(read_u64(r, "slice group")?).map_err(|_| corrupt("slice group"))?;
    let tablet = TabletId(read_u64(r, "slice tablet")?);
    let start = u16::try_from(read_u64(r, "slot start")?).map_err(|_| corrupt("slot start"))?;
    let end = u16::try_from(read_u64(r, "slot end")?).map_err(|_| corrupt("slot end"))?;
    let scope_filter = match r.u8().map_err(|_| corrupt("scope filter"))? {
        0 => None,
        1 => Some(ScopeId(
            u32::try_from(read_u64(r, "scope filter")?).map_err(|_| corrupt("scope filter"))?,
        )),
        _ => return Err(corrupt("scope filter tag")),
    };
    let seq_range = SeqRange::new(
        TabletSeq(read_u64(r, "slice seq start")?),
        TabletSeq(read_u64(r, "slice seq end")?),
    )?;
    let time_range = TimeRange::inclusive(
        read_i64(r, "slice time start")?,
        read_i64(r, "slice time end")?,
    )?;
    Ok(LogicalSliceSelector {
        scope_group: ScopeGroupId(group),
        tablet_id: tablet,
        slot_range: SlotRange::new(start, end)?,
        scope_filter,
        seq_range,
        time_range,
    })
}

/// Encodes a logical slice for transfer. The receiver verifies the header digest on install.
pub fn encode_logical_slice(header: &LogicalSliceHeader, chunks: &[LogicalSliceChunk]) -> Vec<u8> {
    let has_exemplars = chunks.iter().any(|c| !c.exemplars.is_empty());
    let rows: usize = chunks
        .iter()
        .map(|c| c.samples.len() + c.exemplars.len())
        .sum();
    let mut out = Vec::with_capacity(64 + rows * 24);
    out.extend_from_slice(if has_exemplars {
        SLICE_MAGIC_V2
    } else {
        SLICE_MAGIC
    });
    encode_selector(&mut out, &header.selector);
    put_uvarint(&mut out, header.source_epoch.0);
    encode_slots(&mut out, &header.max_local_by_slot);
    crate::wal::encode_portable_entries(&mut out, &header.retry_ledger_entries);
    out.extend_from_slice(&header.content_sha256);
    put_uvarint(&mut out, chunks.len() as u64);
    for chunk in chunks {
        put_uvarint(&mut out, u64::from(chunk.scope_id.0));
        put_uvarint(&mut out, chunk.series_defs.len() as u64);
        for def in &chunk.series_defs {
            def.encode(&mut out);
        }
        put_uvarint(&mut out, chunk.samples.len() as u64);
        for sample in &chunk.samples {
            encode_timed_sample(&mut out, sample);
        }
        if has_exemplars {
            put_uvarint(&mut out, chunk.exemplars.len() as u64);
            for ex in &chunk.exemplars {
                encode_timed_exemplar(&mut out, ex);
            }
        }
    }
    out
}

pub fn decode_logical_slice(bytes: &[u8]) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)> {
    decode_observed(bytes, |_, _| {})
}

fn decode_observed(
    bytes: &[u8],
    mut observe: impl FnMut(OriginSeq, usize),
) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)> {
    let (body, has_exemplars) = if let Some(b) = bytes.strip_prefix(SLICE_MAGIC_V2) {
        (b, true)
    } else if let Some(b) = bytes.strip_prefix(SLICE_MAGIC) {
        (b, false)
    } else {
        return Err(corrupt("slice magic"));
    };
    let mut r = Reader::new(body);
    let selector = decode_selector(&mut r)?;
    let source_epoch = Epoch(read_u64(&mut r, "slice epoch")?);
    let max_local_by_slot = decode_slots(&mut r)?;
    let retry_ledger_entries = crate::wal::decode_portable_entries(&mut r)?;
    let content_sha256: [u8; 32] = r
        .bytes(32)
        .map_err(|_| corrupt("slice digest"))?
        .try_into()
        .map_err(|_| corrupt("slice digest"))?;
    let mut chunks = Vec::new();
    for _ in 0..read_count(&mut r, "slice chunk count")? {
        let scope_id = ScopeId(
            u32::try_from(read_u64(&mut r, "chunk scope")?).map_err(|_| corrupt("chunk scope"))?,
        );
        let mut series_defs = Vec::new();
        for _ in 0..read_count(&mut r, "chunk definition count")? {
            series_defs.push(SeriesDef::decode(&mut r)?);
        }
        let count = read_count(&mut r, "chunk sample count")?;
        let mut samples = Vec::with_capacity(count.min(1 << 16));
        for _ in 0..count {
            let before = r.remaining();
            let sample = decode_timed_sample(&mut r)?;
            observe(sample.origin, before - r.remaining());
            samples.push(sample);
        }
        let exemplars = if has_exemplars {
            let ex_count = read_count(&mut r, "chunk exemplar count")?;
            let mut out = Vec::with_capacity(ex_count.min(1 << 14));
            for _ in 0..ex_count {
                let before = r.remaining();
                let ex = decode_timed_exemplar(&mut r)?;
                observe(ex.origin, before - r.remaining());
                out.push(ex);
            }
            out
        } else {
            Vec::new()
        };
        chunks.push(LogicalSliceChunk {
            scope_id,
            series_defs,
            samples,
            exemplars,
        });
    }
    if r.remaining() != 0 {
        return Err(corrupt("trailing slice bytes"));
    }
    let header = LogicalSliceHeader {
        selector,
        source_epoch,
        max_local_by_slot,
        retry_ledger_entries,
        chunk_count: chunks.len() as u32,
        content_sha256,
    };
    Ok((header, chunks))
}

#[cfg(test)]
mod promotion_tests {
    use super::*;
    use hourwing_faultfs::{DirEntry, LockGuard, Metadata, PageWriter, RealFs};
    use hourwing_tablet_contract::{SampleValue, SimClock, SubBatchId};
    use std::io;

    // Only temporary pages fail. WAL, parts, manifest and syncs use real storage.
    #[derive(Default)]
    struct ScratchFs {
        disk: RealFs,
        fail: AtomicBool,
    }

    impl Fs for ScratchFs {
        type File = <RealFs as Fs>::File;

        fn page_writer(&self, path: &Path) -> io::Result<Option<PageWriter>> {
            if self.fail.load(Ordering::Relaxed) {
                return Err(io::Error::other("scratch unavailable"));
            }
            self.disk.page_writer(path)
        }

        fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
            self.disk.open(path, flags)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename(from, to)
        }
        fn unlink(&self, path: &Path) -> io::Result<()> {
            self.disk.unlink(path)
        }
        fn mkdir(&self, path: &Path) -> io::Result<()> {
            self.disk.mkdir(path)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
            self.disk.read_dir(path)
        }
        fn sync_dir(&self, path: &Path) -> io::Result<()> {
            self.disk.sync_dir(path)
        }
        fn metadata(&self, path: &Path) -> io::Result<Metadata> {
            self.disk.metadata(path)
        }
        fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
            self.disk.lock_exclusive(path)
        }
    }

    type Pool = PersistentTabletPool<ScratchFs, SimClock>;
    const LARGE: TabletId = TabletId(1);
    const SMALL: TabletId = TabletId(2);

    fn open_pool(root: &Path) -> Pool {
        Pool::open(
            ScratchFs::default(),
            root,
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(512 << 10),
                max_wal_segment_bytes: 32 << 20,
                ..TabletPoolConfig::default()
            },
        )
        .unwrap()
    }

    fn registration(tid: TabletId, epoch: Epoch) -> TabletRegistration {
        let slot = tid.0 as u16;
        let slots = SlotRange::new(slot, slot).unwrap();
        let group = ScopeGroupId::SHARED;
        TabletRegistration::standard(
            group,
            tid,
            slots,
            epoch,
            TabletRole::Secondary,
            CoverageManifest::new_full(group, tid, slots, epoch),
        )
    }

    fn append(
        pool: &mut Pool,
        tid: TabletId,
        seq: u64,
        ids: std::ops::RangeInclusive<u64>,
    ) -> SeriesId {
        let origin = OriginSeq::new(Epoch(1), TabletSeq(seq), 0);
        let defs: Vec<_> = ids
            .map(|local| {
                SeriesDef::new(
                    ScopeId(1),
                    SeriesId::encode(SlotId(tid.0 as u16), local).unwrap(),
                    vec![CanonicalLabel::new("id", format!("{local:08192}")).unwrap()],
                    origin,
                )
                .unwrap()
            })
            .collect();
        let id = defs[0].series_id;
        let frame = TabletReplicateFrame {
            tablet_id: tid,
            epoch: Epoch(1),
            tablet_seq: TabletSeq(seq),
            scope_id: ScopeId(1),
            sub_batch_id: SubBatchId(u128::from(seq)),
            payload_sha256: [seq as u8; 32],
            piggybacked_committed_seq: TabletSeq::FIRST,
            inline_series_defs: defs,
            samples: vec![TimedSample {
                series_id: id,
                timestamp_ms: seq as i64,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
                origin,
            }],
            exemplars: Vec::new(),
        };
        pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame],
        })
        .results
        .pop()
        .unwrap()
        .unwrap();
        id
    }

    fn secondaries(root: &Path) -> Pool {
        let mut pool = open_pool(root);
        pool.enable_catalog_v2();
        for tablet in [LARGE, SMALL] {
            pool.register_tablet(registration(tablet, Epoch(1)))
                .unwrap();
        }
        // 18 MiB live. Each new index fits alone. Together they exceed 32 MiB.
        // The second index is shorter than one 8 MiB input window.
        append(&mut pool, LARGE, 1, 1..=1536);
        append(&mut pool, SMALL, 1, 1..=768);
        assert!((18 << 20..19 << 20).contains(&pool.identity_unpaged_bytes()));
        pool
    }

    fn assert_budget_rejection<T>(result: Result<T>) {
        assert!(matches!(result, Err(ContractError::StorageIo(message))
            if message.contains("identity rebuild") && message.contains("scratch")));
    }

    fn assert_original_readable(pool: &Pool) {
        let view = pool
            .open_read_view(
                SMALL,
                ScopeId(1),
                ReadWatermark::new(Epoch(1), TabletSeq::FIRST),
            )
            .unwrap();
        let rows = view
            .query_series_samples(
                SeriesId::encode(SlotId(SMALL.0 as u16), 1).unwrap(),
                TimeRange::inclusive(1, 2).unwrap(),
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].timestamp_ms, 1);
    }

    #[test]
    fn failed_seeds_share_the_node_budget_through_stale_and_direct_promotions() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = secondaries(root.path());
        let stale = pool.promotion_seed(SMALL).unwrap().build().unwrap();
        let late = append(&mut pool, SMALL, 2, 769..=769);
        pool.fs.fail.store(true, Ordering::Relaxed);
        let first = pool.promotion_seed(LARGE).unwrap().build().unwrap();
        assert_eq!(pool.identity_page_stats().2, 1);
        assert_budget_rejection(pool.promotion_seed(SMALL).unwrap().build());
        assert_eq!(pool.identity_page_stats().2, 2);
        let changes = [LARGE, SMALL].map(|tid| RoleChange::Promote(tid, Epoch(2)));
        let prepared = BTreeMap::from([(LARGE, first), (SMALL, stale)]);
        let mut results = pool
            .apply_prepared_role_changes(&changes, prepared)
            .unwrap()
            .into_iter();
        results.next().unwrap().unwrap();
        assert_budget_rejection(results.next().unwrap());
        assert_eq!(pool.identity_page_stats().2, 3);
        assert_eq!(pool.tablets[&LARGE].fence.role, TabletRole::Primary);
        assert_eq!(pool.tablets[&SMALL].fence.role, TabletRole::Secondary);
        assert_eq!(pool.tablets[&SMALL].fence.installed_epoch, Epoch(1));
        assert!(pool.tablets[&SMALL].directory.contains_series(late));
        assert_budget_rejection(pool.promote_to_primary(SMALL, Epoch(2)));
        assert_eq!(pool.identity_page_stats().2, 4);
        assert!(!pool.is_poisoned());
        assert_original_readable(&pool);
        pool.fs.fail.store(false, Ordering::Relaxed);
        pool.promote_to_primary(SMALL, Epoch(2)).unwrap();
        assert_eq!(pool.identity_page_stats().2, 4);
        drop(pool);
        let reopened = open_pool(root.path());
        for tid in [LARGE, SMALL] {
            assert_eq!(reopened.tablets[&tid].fence.role, TabletRole::Primary);
        }
        assert!(reopened.tablets[&SMALL]
            .allocator
            .as_ref()
            .unwrap()
            .get(late)
            .is_some());
    }

    fn clip(pool: &Pool, tid: TabletId) -> Rejoin {
        let fence = &pool.tablets[&tid].fence;
        Rejoin {
            epoch: Epoch(2),
            cut: TabletSeq::FIRST,
            authoritative: fence.lineage.clone(),
            max_local_by_slot: fence.max_local_by_slot.clone(),
            retry_ledger: vec![],
            source: NodeId(3),
        }
    }

    #[test]
    fn a_durable_l0_failure_during_rejoin_still_poisons_the_pool() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = open_pool(root.path());
        pool.register_tablet(registration(SMALL, Epoch(1))).unwrap();
        append(&mut pool, SMALL, 1, 1..=1);
        append(&mut pool, SMALL, 2, 2..=2);
        let request = clip(&pool, SMALL);
        // No scratch cut for this single retained definition. The first
        // filesystem operation must be the durable part write.
        pool.root = root.path().join("missing");
        assert!(matches!(pool.rejoin_secondary(SMALL, &request),
            Err(ContractError::StorageIo(message)) if message.contains("open L0 part")));
        assert!(pool.is_poisoned());
        assert_eq!(pool.identity_page_stats().2, 0);
    }

    #[test]
    fn failed_clips_share_the_manifest_budget_without_poisoning_or_losing_the_tail() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = secondaries(root.path());
        let removed = append(&mut pool, LARGE, 2, 1537..=1537);
        let preserved = append(&mut pool, SMALL, 2, 769..=769);
        let retry = clip(&pool, SMALL);
        let changes = [LARGE, SMALL].map(|tid| CatalogChange::Enroll {
            rejoin: Some(Box::new(clip(&pool, tid))),
            fresh: Box::new(registration(tid, Epoch(2))),
        });
        pool.fs.fail.store(true, Ordering::Relaxed);
        let mut results = pool
            .apply_catalog_changes_with_report(Vec::from(changes))
            .unwrap()
            .into_iter();
        assert_eq!(
            results.next().unwrap().unwrap().kept_through,
            Some(TabletSeq::FIRST)
        );
        assert_budget_rejection(results.next().unwrap());
        assert_eq!(pool.identity_page_stats().2, 2);
        assert!(!pool.is_poisoned());
        assert!(!pool.tablets[&LARGE].directory.contains_series(removed));
        assert!(pool.tablets[&SMALL].directory.contains_series(preserved));
        assert_eq!(pool.tablets[&SMALL].fence.installed_epoch, Epoch(1));
        assert_eq!(pool.tablets[&SMALL].fence.durable_seq, TabletSeq(2));
        // A detached seed also competes with a standalone clip. Rejection
        // must occur before writing its L0 part or changing its fence.
        let held = pool.promotion_seed(LARGE).unwrap().build().unwrap();
        let next = pool.next_part_id;
        assert_budget_rejection(pool.rejoin_secondary(SMALL, &retry));
        assert_eq!(pool.next_part_id, next);
        assert_eq!(pool.identity_page_stats().2, 4);
        assert!(!pool.is_poisoned());
        assert_original_readable(&pool);
        pool.fs.fail.store(false, Ordering::Relaxed);
        assert!(pool.rejoin_secondary(SMALL, &retry).unwrap());
        assert_eq!(pool.identity_page_stats().2, 4);
        drop(held);
        drop(pool);
        let reopened = open_pool(root.path());
        assert!(!reopened.tablets[&SMALL]
            .directory
            .contains_series(preserved));
        for tid in [LARGE, SMALL] {
            assert_eq!(reopened.tablets[&tid].fence.installed_epoch, Epoch(2));
            assert_eq!(reopened.tablets[&tid].fence.durable_seq, TabletSeq::FIRST);
        }
    }

    #[test]
    fn prepared_and_stale_promotions_page_history_across_the_restore_cut() {
        const CUT: u64 = 32 << 10;
        let root = tempfile::tempdir().unwrap();
        let open = || {
            PersistentTabletPool::open(
                RealFs::default(),
                root.path(),
                Arc::new(SimClock::new(0)),
                TabletPoolConfig {
                    label_cache_bytes: Some(512 << 10),
                    ..TabletPoolConfig::default()
                },
            )
            .unwrap()
        };
        let mut pool = open();
        pool.enable_catalog_v2();
        let group = ScopeGroupId::SHARED;
        let epoch = Epoch(1);
        let scope = ScopeId(2);
        let [fresh, stale, small] = [TabletId(1), TabletId(2), TabletId(3)];
        let slot = |tid: TabletId| SlotId(tid.0 as u16);
        for tid in [fresh, stale, small] {
            let slots = SlotRange::new(slot(tid).0, slot(tid).0).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                group,
                tid,
                slots,
                epoch,
                TabletRole::Secondary,
                CoverageManifest::new_full(group, tid, slots, epoch),
            ))
            .unwrap();
        }
        let def = |tid, local, name: u64, seq| {
            SeriesDef::new(
                scope,
                SeriesId::encode(slot(tid), local).unwrap(),
                vec![CanonicalLabel::new("id", name.to_string()).unwrap()],
                OriginSeq::new(epoch, TabletSeq(seq), 0),
            )
            .unwrap()
        };
        let replicate = |pool: &mut PersistentTabletPool<RealFs, SimClock>,
                         tid,
                         seq: u64,
                         defs: Vec<SeriesDef>| {
            let frame = TabletReplicateFrame {
                tablet_id: tid,
                epoch,
                tablet_seq: TabletSeq(seq),
                scope_id: scope,
                sub_batch_id: SubBatchId(u128::from(seq)),
                payload_sha256: [seq as u8; 32],
                piggybacked_committed_seq: TabletSeq::FIRST,
                samples: vec![TimedSample {
                    series_id: defs[0].series_id,
                    timestamp_ms: seq as i64,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.0),
                    origin: OriginSeq::new(epoch, TabletSeq(seq), 0),
                }],
                inline_series_defs: defs,
                exemplars: Vec::new(),
            };
            let batch = NodeReplicateBatch {
                frames: vec![frame],
            };
            pool.apply_node_replicate_batch(batch)
                .results
                .pop()
                .unwrap()
                .unwrap();
        };
        for tid in [fresh, stale] {
            let mut defs: Vec<_> = (1..=CUT).map(|id| def(tid, id, id, 1)).collect();
            // The newest alias is in the hot suffix. Leave one hole below
            // the high-water mark so filling it invalidates only the directory.
            defs.push(def(tid, CUT + 2, 1, 1));
            replicate(&mut pool, tid, 1, defs);
        }
        let tail = (1..=1024).map(|id| def(small, id, id, 1)).collect();
        replicate(&mut pool, small, 1, tail);
        drop(pool);
        let mut pool = open();
        for tid in [fresh, stale] {
            assert!(pool.tablets[&tid].directory.paged_identities() > 0);
        }

        let ready = pool.promotion_seed(fresh).unwrap().build().unwrap();
        assert_eq!(ready.allocator.paged_identities(), CUT as usize);
        let built = Arc::clone(&ready.allocator);
        let mut seed = pool.promotion_seed(stale).unwrap();
        // An optional scratch error must be counted even if this build is
        // discarded. It must leave a usable allocator and a healthy session.
        seed.paging.root = root.path().join("missing");
        let outdated = seed.build().unwrap();
        assert_eq!(outdated.allocator.paged_identities(), 0);
        let last = def(stale, CUT + 2, 1, 1);
        assert_eq!(outdated.allocator.get(last.series_id), Some(last));
        assert_eq!(pool.identity_page_stats().2, 1);
        let late = def(stale, CUT + 1, CUT + 1, 2);
        replicate(&mut pool, stale, 2, vec![late.clone()]);
        let old = &pool.tablets[&stale];
        let mut charge = pool.repair_charge(pool.repair_allowance());
        let retained = pool
            .retained_directory(old, TabletSeq::FIRST, &mut charge)
            .unwrap();
        assert_eq!(retained.len(), CUT as usize + 1);
        assert_eq!(retained.paged_identities(), CUT as usize);
        assert_eq!(retained.get(late.series_id), None);
        assert_eq!(old.directory.get(late.series_id).as_ref(), Some(&late));
        let alias = def(stale, CUT + 2, 1, 1);
        assert_eq!(retained.get(alias.series_id), Some(alias));
        drop(retained);
        drop(charge);
        assert_eq!(
            outdated.seed.maxima,
            pool.tablets[&stale].fence.max_local_by_slot
        );

        let changes = [fresh, stale].map(|tid| RoleChange::Promote(tid, Epoch(2)));
        let prepared = BTreeMap::from([(fresh, ready), (stale, outdated)]);
        let results = pool
            .apply_prepared_role_changes(&changes, prepared)
            .unwrap();
        for result in results {
            result.unwrap();
        }
        let installed = pool.tablets[&fresh].allocator.as_ref().unwrap();
        assert!(Arc::ptr_eq(&built, installed));
        drop(built);
        let rebuilt = pool.tablets[&stale].allocator.as_ref().unwrap();
        assert_eq!(rebuilt.paged_identities(), CUT as usize);
        assert_eq!(rebuilt.get(late.series_id), Some(late));
        assert_eq!(pool.tablets[&stale].fence.committed_seq, TabletSeq(2));
        assert_eq!(pool.identity_page_stats().2, 1);
        // A direct promotion has no seed. Its entire history fits inside
        // one rebuild window but already meets the per-tablet budget.
        pool.promote_to_primary(small, Epoch(2)).unwrap();
        let direct = pool.tablets[&small].allocator.as_ref().unwrap();
        assert_eq!(direct.paged_identities(), 1024);
        for tid in [fresh, stale] {
            let first = def(tid, 1, 1, 1);
            let allocator = pool.tablets[&tid].allocator.as_ref().unwrap();
            assert_eq!(allocator.get(first.series_id), Some(first.clone()));
            let mut allocate = |labels| {
                pool.allocate_series(tid, scope, slot(tid), labels, OriginSeq::ZERO)
                    .unwrap()
            };
            assert_eq!(
                allocate(first.canonical_labels),
                (def(tid, CUT + 2, 1, 1), false)
            );
            let next = def(tid, CUT + 3, CUT + 3, 1);
            let (allocated, new) = allocate(next.canonical_labels);
            assert!(new);
            assert_eq!(allocated.series_id, next.series_id);
        }
    }
}

#[cfg(test)]
mod prefix_tests {
    use super::*;

    #[test]
    fn clipping_a_visible_tail_preserves_partial_backfill() {
        let mut old = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId(0),
            TabletId(1),
            SlotRange::ALL,
            Epoch(1),
            TabletSeq(3),
            Some(CoverageManifest::ALL_TIME),
            NodeId(1),
        )
        .unwrap();
        old.install_backfill_slice(None, TimeRange::inclusive(-20, 20).unwrap())
            .unwrap();
        old.record_committed_write(SeqRange::new(TabletSeq(4), TabletSeq(7)).unwrap(), None)
            .unwrap();
        let cut = TabletSeq(5);
        let next = old
            .rejoin(Epoch(2), TabletSeq(7), cut, cut, NodeId(2))
            .unwrap();
        let clipped = clip_rejoined_coverage(&next, NodeId(2)).unwrap();
        assert_eq!(
            clipped.covered_seqs(),
            [SeqRange::new(TabletSeq(4), cut).unwrap()]
        );
        assert_eq!(clipped.pending_seq_ranges(), old.pending_seq_ranges());
        assert_eq!(clipped.pending_time_ranges(), old.pending_time_ranges());
        assert_eq!(clipped.covered_time_ranges(), old.covered_time_ranges());
        assert_eq!(clipped.backfill_source(), next.backfill_source());
    }

    #[test]
    fn prefix_stops_at_first_hole_and_at_keep() {
        let mut cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId(0),
            TabletId(1),
            SlotRange::ALL,
            Epoch(2),
            TabletSeq(5),
            Some(CoverageManifest::ALL_TIME),
            NodeId(2),
        )
        .unwrap();
        cov.record_committed_write(SeqRange::new(TabletSeq(6), TabletSeq(8)).unwrap(), None)
            .unwrap();
        assert_eq!(covered_prefix(&cov, TabletSeq(8)), TabletSeq::ZERO);
        cov.install_backfill_slice(
            Some(SeqRange::new(TabletSeq(1), TabletSeq(3)).unwrap()),
            TimeRange::inclusive(0, 1).unwrap(),
        )
        .unwrap();
        assert_eq!(covered_prefix(&cov, TabletSeq(8)), TabletSeq(3));
        assert_eq!(covered_prefix(&cov, TabletSeq(2)), TabletSeq(2));
    }

    #[test]
    fn page_observer_counts_only_encoded_samples_including_varints() {
        let header = LogicalSliceHeader {
            selector: LogicalSliceSelector {
                scope_group: ScopeGroupId(0),
                tablet_id: TabletId(1),
                slot_range: SlotRange::ALL,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(127), TabletSeq(128)).unwrap(),
                time_range: CoverageManifest::ALL_TIME,
            },
            source_epoch: Epoch(2),
            max_local_by_slot: BTreeMap::new(),
            retry_ledger_entries: Vec::new(),
            chunk_count: 1,
            content_sha256: [0; 32],
        };
        let mut chunk = LogicalSliceChunk {
            scope_id: ScopeId(1),
            series_defs: Vec::new(),
            samples: Vec::new(),
            exemplars: Vec::new(),
        };
        let framing = encode_logical_slice(&header, std::slice::from_ref(&chunk)).len();
        for seq in [127, 128] {
            chunk.samples.push(TimedSample {
                series_id: SeriesId(1),
                timestamp_ms: seq as i64,
                start_timestamp_ms: 0,
                value: hourwing_tablet_contract::SampleValue::Float(1.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
            });
        }
        let bytes = encode_logical_slice(&header, &[chunk]);
        let mut seen = Vec::new();
        let (decoded, _) =
            decode_observed(&bytes, |origin, size| seen.push((origin.tablet_seq, size))).unwrap();
        assert_eq!(decoded, header);
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].0, 127);
        assert_eq!(seen[1], (128, seen[0].1 + 1));
        assert_eq!(framing + seen[0].1 + seen[1].1, bytes.len());
    }
}
