// SPDX-License-Identifier: Apache-2.0

mod recovery;

use super::{ArchiveBudget, ArchiveScheduler, ColdTier, PartObjects, SharedPoolLock, Stamp};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    Clock, ContractError, Result, ScopeId, SingleScopePartMeta, TabletId,
};
use std::mem::size_of;

const RECORDS_FULL: ContractError =
    ContractError::InvalidArgument("cold incremental record count exhausted");
const BYTES_FULL: ContractError =
    ContractError::InvalidArgument("cold incremental record bytes exhausted");

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveScheduler<'a, S, C, L> {
    /// Start an empty, process-local upload session for one pool, tablet, scope
    /// and tier. Drive `try_schedule` and `try_collect` as for the ordinary FIFO.
    /// Only successes collected here or verified by an explicit
    /// `recheck_part` call can seed a skip. After restart, recheck retained
    /// originals on a background thread before the first ordinary scan to
    /// avoid uploading already verified parts again.
    ///
    /// `limit` bounds outstanding jobs and encoded source bytes. `records`
    /// bounds successful stamps including space for outstanding jobs. Reserve
    /// the slot array up front and charge weak index allocations as needed.
    /// See `record_usage`. Neither limit can have a zero dimension.
    ///
    /// Each scan walks the shared catalog and selects at most 128 local
    /// files for probing. Before submission, the entire visible
    /// window, retained successes outside it and uncollected jobs must fit
    /// together. Insufficient space returns an error before advancing the
    /// cursor or queuing anything. Drain outstanding replies before replacing
    /// the session. A larger session starts over with no remembered successes.
    ///
    /// Drive a full initial scan after any rechecks. Check errors, oversize
    /// files and failed or stale completions before retrying. Collect jobs,
    /// back off on `busy` and continue while `more` is set. A clean end only
    /// describes this pass's local observations. Changes after a probe need
    /// another pass, including late seals.
    /// Hits perform no object I/O. They cannot prove an object still exists
    /// or authorize local removal. Independent recovery probes cannot update
    /// this session. On suspected object loss, recheck the affected part in
    /// this session or start a fresh upload session.
    pub fn new_incremental(
        tier: &'a ColdTier<S>,
        pool: &'a L,
        tablet: TabletId,
        scope: ScopeId,
        limit: ArchiveBudget,
        records: ArchiveBudget,
    ) -> Result<ArchiveScheduler<'a, S, C, L, true>> {
        if limit.parts == 0 || limit.bytes == 0 || records.parts == 0 {
            return Err(ContractError::InvalidArgument(
                "empty cold incremental budget",
            ));
        }
        let max_slots = records.bytes / size_of::<Stamp>();
        if records.parts > max_slots {
            return Err(BYTES_FULL);
        }
        let mut scheduler = ArchiveScheduler::<S, C, L, true>::with_records(
            tier, pool, tablet, scope, limit, records,
        );
        scheduler
            .recent
            .try_reserve_exact(records.parts)
            .map_err(|_| BYTES_FULL)?;
        if scheduler.recent.capacity() > max_slots {
            return Err(BYTES_FULL);
        }
        Ok(scheduler)
    }
}

impl<S, C, L> ArchiveScheduler<'_, S, C, L, true> {
    /// Successful uploads and rechecks, excluding uncollected jobs.
    /// Hits still require the current catalog generation, committed
    /// visibility and local file stamp to match.
    pub fn recorded_parts(&self) -> usize {
        self.recent.len()
    }

    /// Occupied and reserved records, including jobs awaiting collection.
    /// Bytes include the entire allocated stamp array and the estimated Arc
    /// allocations retained by weak index identities. Excludes allocator
    /// overhead, the scheduler itself, catalog snapshots and job/worker data.
    /// Use `in_flight` separately for encoded source reservations.
    pub fn record_usage(&self) -> ArchiveBudget {
        self.used_records()
    }
}

// In incremental mode the scheduler's single stamp container is sorted by
// part ID. It never evicts a current success to admit another one. The FIFO
// stays confined to the default scheduler, including during explicit rechecks.
impl<S, C, L, const INCREMENTAL: bool> ArchiveScheduler<'_, S, C, L, INCREMENTAL> {
    fn used_records(&self) -> ArchiveBudget {
        let weak_bytes: usize = self
            .recent
            .iter()
            .chain(self.pending.iter().map(|job| &job.stamp))
            .map(|stamp| stamp.index.retained_bytes())
            .sum();
        ArchiveBudget {
            parts: self.recent.len() + self.pending.len(),
            bytes: self.recent.capacity() * size_of::<Stamp>() + weak_bytes,
        }
    }

    pub(super) fn invalidate_records(&mut self) {
        self.recent.clear();
        self.after = None;
        for job in &mut self.pending {
            job.retired = true;
        }
    }

    // Both scans and collections supply only visible entries from one fence.
    pub(super) fn reconcile_by_id<'p>(
        &mut self,
        mut visible: impl FnMut(u64) -> Option<&'p SingleScopePartMeta>,
    ) {
        let mut live = |stamp: &Stamp| {
            visible(stamp.part_id).is_some_and(|part| {
                stamp.index == part.series_bitmap.index_stamp(&part.series_time_bounds)
            })
        };
        self.recent.retain(&mut live);
        for job in &mut self.pending {
            job.retired |= !live(&job.stamp);
        }
    }

    pub(super) fn remaining_records(&self) -> ArchiveBudget {
        let used = self.used_records();
        ArchiveBudget {
            parts: self.record_limit.parts - used.parts,
            bytes: self.record_limit.bytes - used.bytes,
        }
    }

    // A pending job still needs a success, but already has its reservation.
    pub(super) fn charge_missing(
        &self,
        part: &SingleScopePartMeta,
        left: &mut ArchiveBudget,
    ) -> Result<bool> {
        if self.position(part.part_id).is_ok() {
            return Ok(false);
        }
        if !self.pending.iter().any(|p| p.meta.part_id == part.part_id) {
            left.parts = left.parts.checked_sub(1).ok_or(RECORDS_FULL)?;
            let index = part.series_bitmap.index_stamp(&part.series_time_bounds);
            left.bytes = left
                .bytes
                .checked_sub(index.retained_bytes())
                .ok_or(BYTES_FULL)?;
        }
        Ok(true)
    }

    fn position(&self, id: u64) -> std::result::Result<usize, usize> {
        self.recent.binary_search_by_key(&id, |stamp| stamp.part_id)
    }

    // Drop the old success before opening the replacement, including on
    // stat errors. A later failed or stale reply cannot resurrect it.
    pub(super) fn check_record(&mut self, id: u64, current: Option<&Stamp>) -> bool {
        let Ok(i) = self.position(id) else {
            return false;
        };
        if current == Some(&self.recent[i]) {
            return true;
        }
        self.recent.remove(i);
        false
    }

    pub(super) fn record_success(&mut self, stamp: Stamp) {
        match self.position(stamp.part_id) {
            Ok(i) => self.recent[i] = stamp,
            Err(i) => self.recent.insert(i, stamp),
        }
    }
}
