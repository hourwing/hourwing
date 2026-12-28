// SPDX-License-Identifier: Apache-2.0
//! Explicit local archive reads. Prepare on the authorized primary and
//! consume the request against that same shared pool. Ordinary history
//! and maintenance readers never open an object store.

use super::{
    committed_series, Asset, Binding, Budget, Fact, Interval, Pool, ReadError, Record, Resolved,
    Segment, MAX_RECORDS, TABLET,
};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{ContractError, ReadWatermark, SimClock, TabletRole, TabletSeq};
use hourwing_tablet_store::{
    l1_part::{
        cold::{ArchivedPart, ColdTier, PartObjects},
        tiered_read::{L1Window, WindowLimits},
    },
    store_pool::{
        cold_index::{
            window::{ColdWindowAccess, ColdWindowError, ColdWindowSource},
            ColdIndexBudget, ColdL1Index, ColdL1Scope, ColdQueryBudget,
        },
        PrimaryIdentityVersion,
    },
    SharedPoolLock, TabletFenceSnapshot,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
pub struct PackGrant<'a> {
    pub pack: Asset<'a>,
    pub valid: Interval,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub history: Budget,
    pub max_pack_grants: usize,
    pub index: ColdIndexBudget,
    pub query: ColdQueryBudget,
    pub window: WindowLimits,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    History(ReadError),
    UnauthorizedPack,
    Stale,
    Archive,
    Cold(ColdWindowError),
}

impl From<ReadError> for Error {
    fn from(error: ReadError) -> Self {
        Self::History(error)
    }
}

impl From<ContractError> for Error {
    fn from(error: ContractError) -> Self {
        Self::History(ReadError::Storage(error))
    }
}

#[derive(Debug, PartialEq)]
pub struct Reading<'a> {
    pub watermark: ReadWatermark,
    pub segments: Vec<Segment<'a>>,
    /// Counts before storage deduplication, for the entire window.
    pub staging_rows: usize,
    pub l0_parts: usize,
    pub l0_pages: usize,
    pub l1: ColdWindowAccess,
    pub object_gets: u64,
}

/// Policy grants come from the caller independently of the inventory. Check
/// every active claim, including those hidden by a conflict or an empty period.
fn authorize_packs(
    cell: Asset<'_>,
    window: Interval,
    records: &[Record<'_>],
    grants: &[PackGrant<'_>],
    limit: usize,
) -> Result<(), Error> {
    if grants.len() > limit.min(MAX_RECORDS) {
        return Err(ReadError::Budget.into());
    }
    for grant in grants {
        let pack = grant.pack;
        if pack.scope != cell.scope
            || pack.issuer != cell.issuer
            || pack.serial.len() > 128
            || pack.serial.trim().is_empty()
            || grant.valid.from_ms >= grant.valid.until_ms
        {
            return Err(Error::UnauthorizedPack);
        }
    }
    for record in records {
        if let Fact::InstalledIn { pack, lifetime } = record.fact {
            let start = window
                .from_ms
                .max(record.valid.from_ms)
                .max(lifetime.from_ms);
            let end = window
                .until_ms
                .min(record.valid.until_ms)
                .min(lifetime.until_ms);
            if start < end
                && !grants
                    .iter()
                    .any(|g| g.pack == pack && g.valid.from_ms <= start && end <= g.valid.until_ms)
            {
                return Err(Error::UnauthorizedPack);
            }
        }
    }
    Ok(())
}

/// A single use of one exact series and cut. Neither the inventory nor the
/// receipt map can change the scope, series, range or committed watermark.
/// Prepare again after a publication, primary index replacement or reopen.
pub struct Prepared<'a> {
    resolved: Resolved<'a>,
    request: L1Window,
    limits: Limits,
    index: ColdL1Index,
    pool: Arc<TabletFenceSnapshot>,
    identity: PrimaryIdentityVersion,
    generation: u64,
    manifest: u64,
    durable: TabletSeq,
    checkpoint: TabletSeq,
}

/// The trusted caller supplies the confirmed cell-to-series binding and the
/// pack grants. No part is opened or selected during this bounded preflight.
pub fn prepare<'a>(
    pool: &impl SharedPoolLock<RealFs, SimClock>,
    binding: Binding<'a>,
    window: Interval,
    records: &[Record<'a>],
    grants: &[PackGrant<'_>],
    limits: Limits,
) -> Result<Prepared<'a>, Error> {
    let resolved = Resolved::new(binding, window, records, limits.history)?;
    authorize_packs(
        binding.cell,
        window,
        records,
        grants,
        limits.max_pack_grants,
    )?;
    let pool = pool.lock_exclusive();
    let (watermark, _) = committed_series(&pool, binding, limits.history)?;
    let scope = ColdL1Scope {
        tablet_id: TABLET,
        scope_id: binding.cell.scope,
        watermark,
    };
    let fence = pool.tablet_fence_state(TABLET)?;
    let prepared = Prepared {
        request: L1Window {
            tablet_id: TABLET,
            scope_id: scope.scope_id,
            range: resolved.range,
            watermark,
        },
        resolved,
        limits,
        index: pool
            .build_cold_l1_index(scope, limits.index)
            .map_err(|e| Error::Cold(e.into()))?,
        pool: pool.fence_snapshot(),
        identity: pool.primary_identity_version(TABLET).ok_or(Error::Stale)?,
        generation: pool.tablet_directory_reset_gen(TABLET)?,
        manifest: pool.manifest_seq(),
        durable: fence.durable_seq,
        checkpoint: fence.checkpoint_cut_seq,
    };
    prepared.check(&pool)?;
    Ok(prepared)
}

impl<'a> Prepared<'a> {
    fn check(&self, pool: &Pool) -> Result<(), Error> {
        let fence = pool.tablet_fence_state(TABLET)?;
        let coverage = pool.tablet_coverage(TABLET)?;
        let cut = self.request.watermark;
        // An identical route and sequence can belong to a different pool.
        // The primary identity also guards the original full-label check.
        if !Arc::ptr_eq(&self.pool, &pool.fence_snapshot())
            || !pool.primary_identity_unchanged(TABLET, &self.identity)
            || self.generation != pool.tablet_directory_reset_gen(TABLET)?
            || self.manifest != pool.manifest_seq()
            || pool.is_poisoned()
            || fence.role != TabletRole::Primary
            || fence.tablet_id != TABLET
            || fence.donor_clamp.is_some()
            || fence.installed_epoch != cut.epoch
            || fence.fenced_epoch != cut.epoch
            || fence.committed_seq != cut.committed_seq
            || fence.durable_seq != self.durable
            || fence.durable_seq < fence.committed_seq
            || fence.checkpoint_cut_seq != self.checkpoint
            || fence.checkpoint_cut_seq > fence.durable_seq
            || coverage.tablet_id != TABLET
            || coverage.epoch != cut.epoch
            || coverage.slot_range != fence.slot_range
        {
            return Err(Error::Stale);
        }
        coverage.require_local_query_complete(cut.committed_seq, self.request.range)?;
        Ok(())
    }

    /// Use an exclusive stats-enabled zero-cache tier over the local directory
    /// objects. Retained originals serve only to verify the supplied receipts.
    /// The private, fresh projection cannot supply a local L1 fallback.
    pub fn read<L: SharedPoolLock<RealFs, SimClock>, S: PartObjects>(
        mut self,
        pool: &L,
        tier: &mut ColdTier<S>,
        receipts: &BTreeMap<u64, ArchivedPart>,
    ) -> Result<Reading<'a>, Error> {
        let before = tier
            .cache_stats()
            .filter(|s| s.budget_bytes == 0)
            .ok_or(Error::Archive)?;
        let projection = tempfile::tempdir()
            .map_err(|e| ContractError::StorageIo(format!("create archive projection: {e}")))?;
        let guard = pool.lock_exclusive();
        self.check(&guard)?;
        let series = self
            .index
            .query_tiered_samples(
                &CheckedPool {
                    pool,
                    first: Cell::new(Some(guard)),
                },
                self.resolved.id,
                self.request,
                ColdWindowSource {
                    local_root: projection.path(),
                    tier,
                    receipts,
                },
                self.limits.query,
                self.limits.window,
            )
            .map_err(Error::Cold)?;

        let after = tier.cache_stats().ok_or(Error::Archive)?;
        let l1 = series.l1;
        let object_gets = after
            .object_gets
            .checked_sub(before.object_gets)
            .ok_or(Error::Archive)?;
        if l1.local_parts != 0
            || l1.archive_bindings != l1.touched_parts
            || l1.archived_parts != l1.touched_parts
            || object_gets != l1.archived_parts as u64
            || after.fetched_bytes.checked_sub(before.fetched_bytes)
                != Some(l1.backfill_bytes as u64)
        {
            return Err(Error::Archive);
        }
        if series.watermark != self.request.watermark
            || series.series_id != self.resolved.id
            || series
                .samples
                .iter()
                .any(|row| !row.origin.is_visible_at(series.watermark))
        {
            return Err(ReadError::Series.into());
        }
        self.resolved.attach(series.samples)?;
        self.check(&pool.lock_exclusive())?;
        Ok(Reading {
            watermark: series.watermark,
            segments: self.resolved.segments,
            staging_rows: series.staging_rows,
            l0_parts: series.l0_parts,
            l0_pages: series.l0_pages,
            l1,
            object_gets,
        })
    }
}

// Hand the checked guard directly to the store's one planning pass. It drops
// before file verification and GET. The store takes a fresh guard on return.
struct CheckedPool<'a, L: SharedPoolLock<RealFs, SimClock>> {
    pool: &'a L,
    first: Cell<Option<L::Guard<'a>>>,
}

impl<'a, L: SharedPoolLock<RealFs, SimClock>> SharedPoolLock<RealFs, SimClock>
    for CheckedPool<'a, L>
{
    type Guard<'g>
        = L::Guard<'a>
    where
        Self: 'g;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.first
            .take()
            .unwrap_or_else(|| self.pool.lock_exclusive())
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.first.take().or_else(|| self.pool.try_lock_exclusive())
    }
}
