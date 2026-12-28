// SPDX-License-Identifier: Apache-2.0
//! Explicit, single-page restart for a quiet backfilling secondary. The manifest
//! records the last key, but merges slot maxima and retry entries and does not
//! retain page headers. L1 also canonicalizes exemplar order. Require independent
//! copies of the acknowledged native bytes AND check the installed data.

use super::*;
use crate::codec::compact_exemplar_versions;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::coverage::BackfillSourceState;

const CUT: ContractError = ContractError::InvalidArgument("archived backfill enrollment changed");
const PREFIX: ContractError = ContractError::InvalidArgument("archived backfill prefix mismatch");

struct Installed<'a, C: Clock, D: Clock> {
    source: &'a PersistentTabletPool<RealFs, C>,
    target: &'a PersistentTabletPool<RealFs, D>,
    tablet: TabletId,
    retry_ledger: Vec<ExportedRetryLedgerEntry>,
    confirmed: &'a [Vec<u8>],
    through: BackfillCursor,
}

pub struct ArchivedResume<'a, C: Clock, D: Clock, P> {
    plan: P,
    installed: Installed<'a, C, D>,
}

impl<C: Clock> PersistentTabletPool<RealFs, C> {
    /// After reopening both pools, capture a fresh primary export for the
    /// secondary's original enrollment window. Supply the authorized source
    /// node and, in order, the complete `encode_logical_slice` bytes retained
    /// by the caller for every successfully installed page. Never regenerate
    /// those bytes from the current source. This is not automatic recovery.
    ///
    /// Only a single pending window with no foreground writes, prior windows,
    /// or changes to the portable ledger (including ages) is supported. Keep
    /// the pools private during this blocking local repair, off the write path.
    pub fn prepare_archived_page_resume<'a, D: Clock>(
        &'a self,
        selector: &LogicalSliceSelector,
        source_node: NodeId,
        target: &'a PersistentTabletPool<RealFs, D>,
        confirmed: &'a [Vec<u8>],
    ) -> Result<ArchivedResume<'a, C, D, ArchivedSliceExport<RealFs>>> {
        let tablet = selector.tablet_id;
        let coverage = target.tablet_coverage(tablet)?;
        let through = coverage.backfill_cursor().ok_or(PREFIX)?;
        if confirmed.is_empty() {
            return Err(PREFIX);
        }
        if target.is_poisoned()
            || self.exclusive_busy()
            || target.exclusive_busy()
            || !source_node.is_valid()
            || coverage.backfill_source() != (BackfillSourceState::PeerHealthy { source_node })
            || coverage.tablet_id != tablet
            || coverage.scope_group != selector.scope_group
            || coverage.slot_range != selector.slot_range
            || selector.scope_filter.is_some()
            || selector.seq_range.start != TabletSeq::FIRST
            || coverage.committed_seq != selector.seq_range.end_inclusive
            || coverage.pending_seq_ranges() != [selector.seq_range]
            || coverage.pending_time_ranges() != [selector.time_range]
            || through.window != selector.time_range
            || !coverage.covered_seqs().is_empty()
            || !coverage.covered_time_ranges().is_empty()
            || !target.l0_part_ids(tablet)?.is_empty()
        {
            return Err(CUT);
        }

        let enrollment = self.export_enrollment(tablet, coverage.epoch)?;
        let expected = TabletFenceState::new_backfilling_secondary(
            tablet,
            selector.slot_range,
            coverage.epoch,
            enrollment.cut,
            enrollment.max_local_by_slot,
        )?;
        if enrollment.cut != coverage.committed_seq
            || target.tablet_fence_state(tablet)? != &expected
            || target.export_portable_retry_ledger(tablet)? != enrollment.retry_ledger
        {
            return Err(CUT);
        }
        Ok(ArchivedResume {
            plan: self.prepare_archived_slice_export(selector)?,
            installed: Installed {
                source: self,
                target,
                tablet,
                retry_ledger: enrollment.retry_ledger,
                confirmed,
                through,
            },
        })
    }
}

impl<'a, C: Clock, D: Clock> ArchivedResume<'a, C, D, ArchivedSliceExport<RealFs>> {
    /// Same native page limits as the original export. Each replayed page
    /// consumes a page and its scan also includes the installed L1 reads.
    pub fn paged(
        self,
        max_pages: usize,
        max_rows: usize,
        max_bytes: usize,
        archive: ArchiveBudget,
        max_scan_bytes: usize,
    ) -> ArchivedResume<'a, C, D, PagePlan<RealFs>> {
        ArchivedResume {
            plan: self
                .plan
                .paged(max_pages, max_rows, max_bytes, archive, max_scan_bytes),
            installed: self.installed,
        }
    }
}

impl<C: Clock, D: Clock> ArchivedResume<'_, C, D, PagePlan<RealFs>> {
    /// Recover the requested retained parts from the reopened catalog and
    /// object store. No cached receipt or supplied cursor is accepted. Each
    /// recovery charges one GET, two full local reads and the candidate rows.
    /// Replay and the next page share the remaining cumulative ceilings.
    /// Only the next page escapes, with its own counters. Publish normally
    /// with write_backfill_page and install_backfill_page.
    pub fn next_page<S: PartObjects + Clone>(
        self,
        part_ids: &[u64],
        objects: S,
        max_rows: usize,
        max_bytes: usize,
        archive: ArchiveBudget,
        max_scan_bytes: usize,
    ) -> Result<ArchivedPage> {
        let Self { installed, plan } = self;
        if installed.confirmed.len() >= plan.pages {
            return Err(LIMIT);
        }
        if installed.confirmed.iter().any(Vec::is_empty) {
            return Err(PREFIX);
        }
        let mut left = Limits {
            rows: max_rows,
            bytes: max_bytes,
            archive,
            source_bytes: max_scan_bytes,
        };
        let receipts = installed.recover(plan.page, part_ids, objects.clone(), &mut left)?;
        let mut pages = plan.start(
            &receipts,
            objects,
            max_rows,
            left.bytes,
            left.archive,
            left.source_bytes,
        );
        pages.candidate_rows_left = left.rows;
        installed.verify(&mut pages)?;
        pages.next_page(Some(installed.through))
    }
}

impl<C: Clock, D: Clock> Installed<'_, C, D> {
    // The recovery API verifies the complete retained file and object before
    // returning a receipt. Pre-admit the work so a missing proof cannot turn an
    // explicitly requested cold part into a silently hot transfer.
    fn recover<S: PartObjects>(
        &self,
        page: Limits,
        part_ids: &[u64],
        objects: S,
        left: &mut Limits,
    ) -> Result<BTreeMap<u64, ArchivedPart>> {
        if part_ids.is_empty() {
            return Err(MISMATCH);
        }
        if page.archive.parts == 0 || part_ids.len() > left.archive.parts {
            return Err(LIMIT);
        }
        let mut requested: BTreeSet<_> = part_ids.iter().copied().collect();
        if requested.len() != part_ids.len() {
            return Err(MISMATCH);
        }
        let root = self.source.root();
        let fence = self.source.tablet_fence_state(self.tablet)?;
        let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        let visible = |o: OriginSeq| {
            o.is_visible_at(watermark)
                && fence.lineage.epoch_of(TabletSeq(o.tablet_seq)) == Some(Epoch(o.epoch))
        };
        let mut admitted = Vec::new();
        for meta in self.source.l1_parts(self.tablet)? {
            if !requested.remove(&meta.part_id) {
                continue;
            }
            if meta.tablet_id != self.tablet
                || !self.through.window.contains_range(meta.time_window)
                || !visible(meta.min_origin)
                || !visible(meta.max_origin)
            {
                return Err(MISMATCH);
            }
            let rows = usize::try_from(
                meta.sample_count
                    .checked_add(meta.exemplar_count)
                    .ok_or(LIMIT)?,
            )
            .map_err(|_| LIMIT)?;
            let stat = self
                .source
                .fs()
                .metadata(&root.join(l1_part_filename(meta.part_id)))
                .map_err(storage_error)?;
            let bytes = usize::try_from(stat.len).map_err(|_| LIMIT)?;
            let scanned = bytes.checked_mul(2).ok_or(LIMIT)?;
            if rows > page.rows || bytes > page.archive.bytes || scanned > page.source_bytes {
                return Err(LIMIT);
            }
            left.rows = left.rows.checked_sub(rows).ok_or(LIMIT)?;
            left.archive.parts -= 1;
            left.archive.bytes = left.archive.bytes.checked_sub(bytes).ok_or(LIMIT)?;
            left.source_bytes = left.source_bytes.checked_sub(scanned).ok_or(LIMIT)?;
            admitted.push((bytes, meta));
        }
        if !requested.is_empty() {
            return Err(MISMATCH);
        }

        // Reserve the largest body until last. The tier caps even a file that
        // grows between admission and recovery. Stop on any size change.
        admitted.sort_unstable_by_key(|(bytes, _)| *bytes);
        let limit = admitted.last().ok_or(MISMATCH)?.0;
        let tier = ColdTier::start(objects, limit, 0)?;
        let mut receipts = BTreeMap::new();
        for (bytes, meta) in admitted {
            let receipt = tier.recover_receipt(root, &meta)?;
            if receipt.bytes() != bytes {
                return Err(MISMATCH);
            }
            receipts.insert(meta.part_id, receipt);
        }
        Ok(receipts)
    }

    fn verify<S: PartObjects>(&self, pages: &mut ArchivedPages<'_, RealFs, S>) -> Result<()> {
        let tablet = self.tablet;
        let fence = self.target.tablet_fence_state(tablet)?;
        let directory = self
            .target
            .secondary_directory(tablet, fence.installed_epoch)
            .ok_or(CUT)?;
        let mut parts = self.target.l1_parts(tablet)?.into_iter();
        let mut definitions = BTreeSet::new();
        let mut previous = None;
        for bytes in self.confirmed {
            let page = pages.next_page(previous)?;
            let next = page.next.ok_or(PREFIX)?;
            if next.after > self.through.after
                || page.repair.header.source_epoch != fence.installed_epoch
                || page.repair.header.max_local_by_slot != fence.max_local_by_slot
                || page.repair.header.retry_ledger_entries != self.retry_ledger
                || encode_logical_slice(&page.repair.header, &page.repair.chunks) != *bytes
            {
                return Err(PREFIX);
            }
            // No LWW view: it could hide an overwritten version or merge
            // duplicate rows. Native installation writes one L1 per chunk
            // in ascending reserved id order. Reject any other layout.
            let scanned = page.source_l0_bytes + page.source_l1_bytes + page.proof_bytes;
            let reads = Mutex::new(ReadBudget {
                left: (pages.plan.page.source_bytes - scanned).min(pages.left.source_bytes),
                l0: 0,
                l1: 0,
                exhausted: false,
            });
            for chunk in page.repair.chunks {
                for def in &chunk.series_defs {
                    if def.scope_id != chunk.scope_id
                        || directory.get(def.series_id).as_ref() != Some(def)
                    {
                        return Err(PREFIX);
                    }
                    definitions.insert(def.series_id);
                }
                if chunk
                    .samples
                    .iter()
                    .map(|s| s.series_id)
                    .chain(chunk.exemplars.iter().map(|ex| ex.series_id))
                    .any(|id| !definitions.contains(&id))
                {
                    return Err(PREFIX);
                }
                let meta = parts.next().ok_or(PREFIX)?;
                self.check_part(&meta, chunk, &reads).map_err(|err| {
                    if reads.lock().exhausted {
                        LIMIT
                    } else {
                        err
                    }
                })?;
            }
            pages.left.source_bytes -= reads.into_inner().l1;
            previous = Some(next);
        }
        if previous != Some(self.through)
            || parts.next().is_some()
            || definitions.len() != directory.len()
        {
            return Err(PREFIX);
        }
        Ok(())
    }

    fn check_part(
        &self,
        meta: &SingleScopePartMeta,
        chunk: LogicalSliceChunk,
        reads: &Mutex<ReadBudget>,
    ) -> Result<()> {
        if meta.scope_id != chunk.scope_id
            || meta.level != 1
            || meta.hash_shard != (0, 0)
            || meta.sample_count != chunk.samples.len() as u64
            || meta.exemplar_count != chunk.exemplars.len() as u64
        {
            return Err(PREFIX);
        }
        let path = self.target.root().join(l1_part_filename(meta.part_id));
        let io_error =
            |err: io::Error| ContractError::StorageIo(format!("archived backfill target: {err}"));
        let file = self.target.fs().open(&path, Open::READ).map_err(io_error)?;
        let identity = file.metadata().map_err(io_error)?;
        if identity.len > reads.lock().left as u64 {
            return Err(LIMIT);
        }
        let reader = L1PartReader::open(Pinned {
            file: &file,
            reads,
            l1: true,
        })?;
        if reader.meta() != meta
            || !same_rows(
                &chunk.samples,
                &reader.read_all_samples()?,
                encode_timed_sample,
            )
            || !same_rows(
                &compact_exemplar_versions(chunk.exemplars),
                &reader.read_all_exemplars()?,
                encode_timed_exemplar,
            )
            || self.target.fs().metadata(&path).map_err(io_error)? != identity
        {
            return Err(PREFIX);
        }
        Ok(())
    }
}

// Exact native encodings preserve signed zero, NaN payloads, ordinals and
// start timestamps. The original, pre-L1 ordering was checked above.
fn same_rows<T>(expected: &[T], actual: &[T], encode: fn(&mut Vec<u8>, &T)) -> bool {
    let (mut a, mut b) = (Vec::new(), Vec::new());
    expected.len() == actual.len()
        && expected.iter().zip(actual).all(|(x, y)| {
            a.clear();
            b.clear();
            encode(&mut a, x);
            encode(&mut b, y);
            a == b
        })
}
