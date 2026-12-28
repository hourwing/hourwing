// SPDX-License-Identifier: Apache-2.0
//! Explicit, read-only windows over a trusted snapshot of sealed L1+ parts.
//!
//! The caller supplies the complete catalog, route, authorized time range and committed
//! watermark from the same readable snapshot. Use [`L1WindowReader::allow_archive`]
//! while the trusted original is retained. A receipt alone never grants visibility.
//! This view covers only the listed L1 parts. It does not access staging, L0, or the
//! live pool and cannot retire a file or change the manifest.

mod merge;

use super::cold::{ArchivedPart, ColdTier, PartObjects};
use super::L1PartReader;
use crate::{l1_part_filename, WindowQueryError, WindowQueryOutcome};
use hourwing_faultfs::{read_exact_at, File, Fs, Open, RealFile, RealFs};
use hourwing_tablet_contract::{
    ContractError, OriginSeq, ReadWatermark, Result, ScopeId, SeriesId, SingleScopePartMeta,
    TabletId, TimeRange, TimedExemplar,
};
use merge::WindowMerge;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;

/// An inclusive window on one route. The requested cut may only narrow the grant.
#[derive(Clone, Copy, Debug)]
pub struct L1Window {
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub range: TimeRange,
    pub watermark: ReadWatermark,
}

impl L1Window {
    fn validate(self) -> Result<()> {
        if !self.tablet_id.is_valid() {
            return Err(ContractError::InvalidArgument("invalid L1 window tablet"));
        }
        TimeRange::inclusive(self.range.min_ts, self.range.max_ts)?;
        Ok(())
    }

    fn authorize(self, request: Self) -> Result<()> {
        request.validate()?;
        if self.tablet_id != request.tablet_id || self.scope_id != request.scope_id {
            return Err(ContractError::CrossScopePartViolation(
                "L1 window route outside grant",
            ));
        }
        if !self.range.contains_range(request.range)
            || request.watermark.epoch > self.watermark.epoch
            || request.watermark.committed_seq > self.watermark.committed_seq
        {
            return Err(ContractError::InvalidArgument("L1 window outside grant"));
        }
        Ok(())
    }

    // Origins are lexicographically ordered. A later epoch can have a lower
    // sequence, so the first sequence is only a lower bound in the first epoch.
    fn may_see(self, min: OriginSeq, max: OriginSeq) -> bool {
        min.epoch <= self.watermark.epoch.0
            && (min.tablet_seq <= self.watermark.committed_seq.0
                || (min.epoch < max.epoch && min.epoch < self.watermark.epoch.0))
    }

    fn overlaps(self, meta: &SingleScopePartMeta) -> bool {
        meta.time_window.intersect(self.range).is_some()
            && self.may_see(meta.min_origin, meta.max_origin)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WindowLimits {
    /// Maximum number of entries retained for the grant.
    pub max_parts: usize,
    /// Encoded size of one local or archived part, including during binding.
    pub max_part_bytes: usize,
    /// Aggregate object bytes per query. Cache hits count too.
    pub max_backfill_bytes: usize,
    /// Sum of sample and exemplar counts in selected parts, before decoding.
    pub max_selected_rows: u64,
    /// Visible row payload before deduplication, including histograms and labels.
    /// One decoder page/chunk, indexes and collection overhead are additional.
    pub max_payload_bytes: usize,
    /// As in the ordinary window reader, only series with visible samples count.
    pub max_series_quota: usize,
}

#[derive(Debug, PartialEq)]
pub struct TieredWindowOutcome {
    /// Includes exemplar-only parts in the touched part count.
    pub samples: WindowQueryOutcome,
    pub exemplars: BTreeMap<SeriesId, Vec<TimedExemplar>>,
    pub local_parts: usize,
    pub archived_parts: usize,
    pub backfill_bytes: usize,
}

struct Part<'a> {
    meta: &'a SingleScopePartMeta,
    // None means local presence is mandatory, even if an object happens to exist.
    archive: Option<ArchivedPart>,
}

enum Source<'a> {
    Local,
    Archived(&'a ArchivedPart),
}

/// One synchronous read slot per view. Only one encoded body and decoder are
/// pinned at a time, independently of the tier's shared cache and fill slot.
pub struct L1WindowReader<'a, S> {
    root: &'a Path,
    cold: &'a ColdTier<S>,
    grant: L1Window,
    limits: WindowLimits,
    parts: BTreeMap<u64, Part<'a>>,
}

impl<'a, S: PartObjects> L1WindowReader<'a, S> {
    /// Bind an immutable catalog, e.g. the slice returned by
    /// [`PersistentTabletPool::l1_parts`](crate::PersistentTabletPool::l1_parts).
    /// Unrelated routes and provable misses never require a file or object lookup.
    pub fn new(
        root: &'a Path,
        cold: &'a ColdTier<S>,
        catalog: &'a [SingleScopePartMeta],
        grant: L1Window,
        limits: WindowLimits,
    ) -> Result<Self> {
        grant.validate()?;
        let mut parts = BTreeMap::new();
        for meta in catalog {
            if meta.tablet_id != grant.tablet_id || meta.scope_id != grant.scope_id {
                continue;
            }
            meta.validate()?;
            TimeRange::inclusive(meta.time_window.min_ts, meta.time_window.max_ts)?;
            if !grant.overlaps(meta) {
                continue;
            }
            if parts.len() >= limits.max_parts {
                return Err(ContractError::InvalidArgument("L1 window part limit"));
            }
            let part = Part {
                meta,
                archive: None,
            };
            if parts.insert(meta.part_id, part).is_some() {
                return Err(ContractError::CorruptFormat("duplicate L1 window part"));
            }
        }
        Ok(Self {
            root,
            cold,
            grant,
            limits,
            parts,
        })
    }

    /// Explicitly allow absence of one catalog entry. Check the receipt against
    /// the canonical file in the trusted source store before any absence. Equal
    /// catalog metadata by itself cannot distinguish two different sample values.
    /// The binding is in memory only and never removes or writes the original.
    pub fn allow_archive(
        &mut self,
        retained_root: &Path,
        part_id: u64,
        receipt: &ArchivedPart,
    ) -> Result<()> {
        let part = self
            .parts
            .get_mut(&part_id)
            .ok_or(ContractError::InvalidArgument(
                "archived L1 part outside grant",
            ))?;
        if part.archive.is_some() {
            return Err(ContractError::InvalidArgument(
                "duplicate L1 archive binding",
            ));
        }
        let fs = RealFs::default();
        check_root(&fs, retained_root)?;
        let path = retained_root.join(l1_part_filename(part_id));
        if !local_present(&fs, retained_root, &path, self.limits.max_part_bytes)? {
            return Err(ContractError::StorageIo(
                "missing trusted L1 archive source".into(),
            ));
        }
        open_local(
            &fs,
            &path,
            part.meta,
            Some(receipt),
            self.limits.max_part_bytes,
        )?;
        part.archive = Some(receipt.clone());
        Ok(())
    }

    /// All or error. The mutable borrow admits just one window at a time and
    /// prevents any change in archive authorization while a read is in flight.
    pub fn query_window(
        &mut self,
        request: L1Window,
    ) -> std::result::Result<TieredWindowOutcome, WindowQueryError> {
        self.query_window_inner(request, true)
    }

    /// Like [`Self::query_window`] for one-off scans. Archived hits reuse the
    /// cache, but misses verify the whole object without retaining it. Both
    /// count toward the window's backfill limit. Under memory pressure,
    /// [`ColdTier::open_no_admit`] can still evict idle entries or reject a read.
    pub fn query_window_no_admit(
        &mut self,
        request: L1Window,
    ) -> std::result::Result<TieredWindowOutcome, WindowQueryError> {
        self.query_window_inner(request, false)
    }

    fn query_window_inner(
        &mut self,
        request: L1Window,
        admit_on_miss: bool,
    ) -> std::result::Result<TieredWindowOutcome, WindowQueryError> {
        self.grant.authorize(request)?;
        let fs = RealFs::default();
        let plan = self.plan(&fs, request)?;
        let mut merge = WindowMerge::new(request, self.limits);
        // Match the pool's part-id order, including equal exemplar versions.
        for (part, source) in plan {
            let path = self.root.join(l1_part_filename(part.meta.part_id));
            if let Source::Archived(receipt) = source {
                // Prefer a local file that reappeared after planning. A local
                // open or decode error is never grounds for falling back.
                if !local_present(&fs, self.root, &path, self.limits.max_part_bytes)? {
                    let reader = if admit_on_miss {
                        self.cold.open(receipt, part.meta)?
                    } else {
                        self.cold.open_no_admit(receipt, part.meta)?
                    };
                    merge.append(reader, Some(receipt.bytes()))?;
                    continue;
                }
            }
            let reader = open_local(
                &fs,
                &path,
                part.meta,
                part.archive.as_ref(),
                self.limits.max_part_bytes,
            )?;
            merge.append(reader, None)?;
        }
        Ok(merge.finish())
    }

    // Check the aggregate budgets before the first object GET. Keep only
    // references in the plan, never a collection of pinned readers.
    fn plan(&self, fs: &RealFs, request: L1Window) -> Result<Vec<(&Part<'a>, Source<'_>)>> {
        let mut plan = Vec::new();
        let mut rows = self.limits.max_selected_rows;
        let mut backfill = self.limits.max_backfill_bytes;
        for part in self
            .parts
            .values()
            .filter(|part| request.overlaps(part.meta))
        {
            if plan.is_empty() {
                check_root(fs, self.root)?;
            }
            rows = rows
                .checked_sub(part.meta.sample_count)
                .and_then(|left| left.checked_sub(part.meta.exemplar_count))
                .ok_or(ContractError::InvalidArgument("L1 window row limit"))?;
            let path = self.root.join(l1_part_filename(part.meta.part_id));
            let source = if local_present(fs, self.root, &path, self.limits.max_part_bytes)? {
                Source::Local
            } else {
                let receipt = part.archive.as_ref().ok_or_else(|| {
                    ContractError::StorageIo(format!(
                        "missing required local L1 {}",
                        part.meta.part_id
                    ))
                })?;
                backfill = backfill
                    .checked_sub(receipt.bytes())
                    .ok_or(ContractError::InvalidArgument("L1 window backfill limit"))?;
                Source::Archived(receipt)
            };
            plan.push((part, source));
        }
        Ok(plan)
    }
}

fn local_error(err: io::Error) -> ContractError {
    ContractError::StorageIo(format!("local L1 window: {err}"))
}

fn check_root(fs: &RealFs, root: &Path) -> Result<()> {
    if !fs.metadata(root).map_err(local_error)?.is_dir {
        return Err(ContractError::StorageIo("invalid L1 window root".into()));
    }
    Ok(())
}

fn local_present(fs: &RealFs, root: &Path, path: &Path, limit: usize) -> Result<bool> {
    match fs.metadata(path) {
        Ok(meta) if meta.is_dir => Err(ContractError::CorruptFormat("L1 part is a directory")),
        Ok(meta) if meta.len > limit as u64 => {
            Err(ContractError::InvalidArgument("L1 window part byte limit"))
        }
        Ok(_) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            // A missing store or broken mount is not a missing catalog file.
            check_root(fs, root)?;
            Ok(false)
        }
        Err(err) => Err(local_error(err)),
    }
}

fn open_local(
    fs: &RealFs,
    path: &Path,
    expected: &SingleScopePartMeta,
    archive: Option<&ArchivedPart>,
    limit: usize,
) -> Result<L1PartReader<RealFile>> {
    let file = fs.open(path, Open::READ).map_err(local_error)?;
    let len = file.metadata().map_err(local_error)?.len;
    if len > limit as u64 {
        return Err(ContractError::InvalidArgument("L1 window part byte limit"));
    }
    if let Some(receipt) = archive {
        if len != receipt.bytes() as u64 {
            return Err(ContractError::CorruptFormat(
                "local L1 archive length mismatch",
            ));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(receipt.bytes())
            .map_err(|_| ContractError::StorageIo("reserve local L1 verification buffer".into()))?;
        bytes.resize(receipt.bytes(), 0);
        read_exact_at(&file, &mut bytes, 0).map_err(local_error)?;
        receipt
            .verify(&bytes)
            .map_err(|_| ContractError::CorruptFormat("local L1 archive digest mismatch"))?;
    }
    let reader = L1PartReader::open(file)?;
    if reader.file_size() != len || reader.meta() != expected {
        return Err(ContractError::CorruptFormat("L1 window catalog mismatch"));
    }
    Ok(reader)
}
