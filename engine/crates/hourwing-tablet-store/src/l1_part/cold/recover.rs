// SPDX-License-Identifier: Apache-2.0

use super::{
    checked_source_len, storage_error, verified_source, ArchivedPart, ColdTier, GetPurpose,
    PartObjects,
};
use crate::l1_part_filename;
use hourwing_faultfs::{read_exact_at, File, Fs, Metadata, Open, RealFile, RealFs};
use hourwing_tablet_contract::{ContractError, Result, SingleScopePartMeta};
use std::path::Path;

// Keep the original name, descriptor and identity together through readback.
pub(super) struct RetainedSource<'a> {
    fs: RealFs,
    path: &'a Path,
    file: RealFile,
    pub(super) at_open: Metadata,
}

impl<'a> RetainedSource<'a> {
    pub(super) fn open(path: &'a Path) -> Result<Self> {
        let fs = RealFs::default();
        let at_open = fs.metadata(path).map_err(storage_error)?;
        let file = fs.open(path, Open::READ).map_err(storage_error)?;
        Ok(Self {
            fs,
            path,
            file,
            at_open,
        })
    }

    pub(super) fn matches_descriptor(&self) -> Result<bool> {
        Ok(self.file.metadata().map_err(storage_error)? == self.at_open)
    }
}

impl<S: PartObjects> ColdTier<S> {
    /// Recover one receipt after restart from a trusted, retained L1+ file and
    /// its committed catalog entry. Call explicitly on a background thread,
    /// outside the pool lock and never on the write path. This blocks on local
    /// reads and one uncached GET. It never uploads or repairs a missing object.
    /// With [`ColdTier::start_with_shared_read_budget`] the local body must fit
    /// alongside live cold readers before either read can start.
    ///
    /// Pass the result and the same entry to [`ColdTier::open`]. The caller
    /// still owns catalog visibility and route checks. Keep the local original.
    pub fn recover_receipt(
        &self,
        root: &Path,
        expected: &SingleScopePartMeta,
    ) -> Result<ArchivedPart> {
        let _fill = self.fill.lock();
        let path = root.join(l1_part_filename(expected.part_id));
        let source = RetainedSource::open(&path)?;
        self.recover_locked(&source, expected, self.max_part_bytes)
    }

    // Caller holds the cold miss slot. Keep the scheduler's descriptor and
    // byte ceiling even if the file grows after its last metadata check.
    pub(super) fn recover_locked(
        &self,
        source: &RetainedSource<'_>,
        expected: &SingleScopePartMeta,
        limit: usize,
    ) -> Result<ArchivedPart> {
        let limit = limit.min(self.max_part_bytes);
        let (limit, _reservation) = match &self.read_budget {
            Some(budget) if budget.include_recovery => {
                let len = checked_source_len(source.at_open.len, limit)?;
                if !source.matches_descriptor()? {
                    return Err(ContractError::CorruptFormat("cold L1 source changed"));
                }
                let reservation = budget.reserve(&mut self.cache.lock(), len)?;
                // Cap the next descriptor read even if the file grows after admission.
                (len, Some(reservation))
            }
            _ => (limit, None),
        };
        // Drop the validated body before GET. Keep its reservation through the
        // download and final source check, including on every error path.
        let (part, _) = verified_source(&source.file, expected, limit)?;
        if source.at_open.len != part.bytes() as u64 || !source.matches_descriptor()? {
            return Err(ContractError::CorruptFormat("cold L1 source changed"));
        }

        let mut bytes = self
            .object_stats
            .download(&*self.objects, &part, GetPurpose::Recovery)
            .map_err(storage_error)?;
        // GET may have stalled through a rewrite or a compaction. Reuse its
        // buffer to check even same-length changes, then recheck the pathname
        // while the original inode is still pinned.
        read_exact_at(&source.file, &mut bytes, 0).map_err(storage_error)?;
        if part.verify(&bytes).is_err()
            || source.fs.metadata(source.path).map_err(storage_error)? != source.at_open
        {
            return Err(ContractError::CorruptFormat("cold L1 source changed"));
        }
        self.object_stats.recovery_receipt();
        Ok(part)
    }
}
