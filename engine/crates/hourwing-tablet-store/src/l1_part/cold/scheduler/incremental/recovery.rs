// SPDX-License-Identifier: Apache-2.0

use super::super::{ArchivedPart, MAX_PENDING};
use super::{
    ArchiveBudget, ArchiveScheduler, PartObjects, SharedPoolLock, BYTES_FULL, RECORDS_FULL,
};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    parts::SeriesIndexStamp, Clock, ContractError, Result, ScopeId, SingleScopePartMeta, TabletId,
};
use std::cell::OnceCell;

impl<S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveScheduler<'_, S, C, L, true> {
    /// Explicitly verify one retained original and remember it for this session.
    /// Call on a background thread outside the pool lock. Like the default
    /// scheduler's `resume_part`, this blocks on local reads and at most one
    /// uncached GET. It never uploads, advances the cursor or collects replies.
    /// The returned metadata and receipt do not authorize local removal.
    ///
    /// Admission and both restart probes look up this ID in the live L1+
    /// catalog. Record accounting still visits all retained and pending
    /// stamps. Ordinary scans still copy the catalog and never initiate recovery.
    ///
    /// Every attempt forgets the old success for this ID, even on contention,
    /// budget rejection or a narrower time cut. An uncollected job for this ID
    /// blocks the probe. Other jobs still consume source and record budgets.
    /// This check reserves room for one record. Other IDs stay charged until
    /// a scan or collection reconciles them. Scans still require room for the
    /// entire window. A shared cold read budget, if enabled, also applies.
    /// Retry after an error or let a later scan submit the upload.
    pub fn recheck_part(
        &mut self,
        part_id: u64,
        through_ms: i64,
    ) -> Result<(SingleScopePartMeta, ArchivedPart)> {
        self.check_record(part_id, None);
        if self.pending.iter().any(|job| job.meta.part_id == part_id) {
            return Err(ContractError::InvalidArgument("cold archive part pending"));
        }
        let records = self.record_usage();
        if records.parts >= self.record_limit.parts {
            return Err(RECORDS_FULL);
        }
        let admission = RecordAdmission {
            pool: self.pool,
            tablet: self.tablet,
            scope: self.scope,
            part_id,
            available: self.record_limit.bytes - records.bytes,
            index: OnceCell::new(),
        };
        let used = self.in_flight();
        let remaining = ArchiveBudget {
            parts: self.limit.parts.min(MAX_PENDING) - used.parts,
            bytes: self.limit.bytes - used.bytes,
        };
        let mut probe = ArchiveScheduler::<_, C, _>::new(
            self.tier,
            &admission,
            self.tablet,
            self.scope,
            remaining,
        );
        let result = probe.resume_part(part_id, through_ms);
        if let Some(Err(error)) = admission.index.get() {
            return Err(error.clone());
        }
        let verified = result?;

        // The fresh FIFO contains only the exact stamp that survived both
        // catalog checks while the source was pinned. Re-statting the path
        // here could attach that success to a replacement.
        let stamp = probe
            .recent
            .pop_back()
            .filter(|stamp| {
                stamp.part_id == part_id
                    && matches!(admission.index.get(), Some(Ok(index)) if index == &stamp.index)
            })
            .ok_or_else(|| ContractError::StorageIo("cold recheck generation changed".into()))?;
        self.record_success(stamp);
        Ok(verified)
    }
}

// Charge the weak allocation under the *same* first guard as resume_part.
// A separate preflight could authorize a different generation's GET. The
// probe itself checks route, visibility, time, epoch, path and file identity
// before and after GET. Its second try-lock must not replace the admission.
struct RecordAdmission<'a, L> {
    pool: &'a L,
    tablet: TabletId,
    scope: ScopeId,
    part_id: u64,
    available: usize,
    index: OnceCell<Result<SeriesIndexStamp>>,
}

impl<C: Clock, L: SharedPoolLock<RealFs, C>> SharedPoolLock<RealFs, C> for RecordAdmission<'_, L> {
    type Guard<'g>
        = L::Guard<'g>
    where
        Self: 'g;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.pool.lock_exclusive()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        let guard = self.pool.try_lock_exclusive()?;
        self.index
            .get_or_init(|| {
                let part = guard
                    .l1_part_by_id(self.tablet, self.part_id)?
                    .filter(|part| part.scope_id == self.scope)
                    .ok_or(ContractError::InvalidArgument(
                        "cold recheck part outside route",
                    ))?;
                let index = part.series_bitmap.index_stamp(&part.series_time_bounds);
                if index.retained_bytes() > self.available {
                    return Err(BYTES_FULL);
                }
                Ok(index)
            })
            .as_ref()
            .ok()?;
        Some(guard)
    }
}
