// SPDX-License-Identifier: Apache-2.0
//! Opt-in, blocking reads of sealed L1+ series windows after restart.
//! The caller authorizes the live pool, its retained originals, a route and an
//! exact committed cut when building the index. See [`batch`] for reads
//! requiring an empty projection and independent grants for all requested IDs.
//! No receipt, scheduler state or reduced catalog escapes the query.

pub mod batch;

use super::window::{ColdSeriesWindow, ColdWindowError, ColdWindowSource};
use super::{ColdIndexBudget, ColdIndexError, ColdL1Index, ColdL1Scope, ColdQueryBudget};
use crate::l1_part::{
    cold::{ArchiveBudget, ArchiveScheduler, ArchivedPart, ColdCacheStats, ColdTier, PartObjects},
    tiered_read::{L1Window, WindowLimits},
};
use crate::{l1_part_filename, PersistentTabletPool, SharedPoolLock, L1_FOOTER_LEN};
use hourwing_faultfs::{File, Fs, Open, RealFile, RealFs};
use hourwing_tablet_contract::{Clock, ContractError, SeriesId, SingleScopePartMeta};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::{fs, io};

type Result<T> = std::result::Result<T, ColdWindowError>;

/// The local projection is untrusted, even on a hit. Only the live pool
/// supplies canonical files. Use [`ColdTier::start_with_cache_stats`]. The
/// exclusive borrow isolates the actual query's GETs from unrelated readers.
pub struct ReceiptSource<'a, S> {
    pub local_root: &'a Path,
    pub tier: &'a mut ColdTier<S>,
}

#[derive(Clone, Copy, Debug)]
pub struct ReceiptLimits {
    /// Limit the transient window index and the source catalog copies.
    pub index: ColdIndexBudget,
    /// Per selection, including conservative sample hits and exemplar headers.
    pub query: ColdQueryBudget,
    /// Total uncached GETs and encoded bytes for recovery, including hits
    /// in the projection. Each candidate also pins one read-only descriptor.
    pub recovery: ArchiveBudget,
    /// Independent reader limits. Its backfill budget also charges cache hits.
    pub window: WindowLimits,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ObjectReads {
    pub gets: u64,
    pub bytes: u64,
}

#[derive(Debug, PartialEq)]
pub struct RecoveredWindow {
    pub window: ColdSeriesWindow,
    pub recovery: ObjectReads,
    pub query: ObjectReads,
}

impl ColdL1Index {
    /// Recover only the receipts needed by one [`ColdSeriesWindow`], then
    /// read it through the ordinary indexed window. Run outside the pool lock.
    /// Rebuild the index after catalog replacement, directory reset or reopen.
    ///
    /// Recovery uses a one-part restart probe per selected ID. Each probe
    /// takes two bounded local catalog snapshots and may fail on a busy pool.
    /// No uploads are scheduled. No receipt is reused, even on a warm cache.
    pub fn query_series_with_receipts<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        series: SeriesId,
        request: L1Window,
        source: ReceiptSource<'_, S>,
        limits: ReceiptLimits,
    ) -> Result<RecoveredWindow> {
        let grant = Grant {
            index: self,
            scope: ColdL1Scope {
                tablet_id: request.tablet_id,
                scope_id: request.scope_id,
                watermark: request.watermark,
            },
            series,
            request,
            limits,
        };
        let (root, index, parts) = {
            let guard = pool.lock_exclusive();
            // Check the caller's index before materializing any other catalog.
            let samples = grant.samples::<C>(&guard)?;
            let index = guard.build_cold_window_index(grant.scope, limits.index)?;
            let parts = grant.candidates(guard.l1_parts(request.tablet_id)?, samples)?;
            (guard.root().to_owned(), index, parts)
        };

        let before = counters(source.tier)?;
        let pins = admit(&root, &parts, limits.recovery, limits.window)?;
        let (receipts, recovery) =
            recover(pool, source.tier, request, &root, &parts, &pins, |guard| {
                grant.validate(guard, &root)
            })?;

        let window = index.query_series(
            pool,
            series,
            request,
            ColdWindowSource {
                local_root: source.local_root,
                tier: source.tier,
                receipts: &receipts,
            },
            limits.query,
            limits.window,
        )?;
        let after = counters(source.tier)?;
        // The reader binds one unique receipt per candidate. Check both
        // directions, including on the trusted root where a missing binding
        // would otherwise be optional.
        if window.access.archive_bindings != receipts.len()
            || window.access.touched_parts != parts.len()
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        check_pins(&root, &parts, &pins)?;
        grant.validate::<C>(&pool.lock_exclusive(), &root)?;
        Ok(RecoveredWindow {
            window,
            recovery,
            query: ObjectReads {
                gets: after.object_gets - before.object_gets,
                bytes: after.fetched_bytes - before.fetched_bytes,
            },
        })
    }
}

// resume_part takes two try-lock snapshots. Check the grant *inside* each
// critical section, before the scheduler can even copy the catalog. A check
// followed by a separate lock acquisition would allow a reopened pool with
// reused part IDs to supply an unauthorized object key. Preserve the original
// denial instead of reporting it as lock contention.
struct ProbePool<'a, L, V> {
    pool: &'a L,
    validate: V,
    denied: Cell<Option<ColdWindowError>>,
}

impl<C, L, V> SharedPoolLock<RealFs, C> for ProbePool<'_, L, V>
where
    C: Clock,
    L: SharedPoolLock<RealFs, C>,
    V: Fn(&PersistentTabletPool<RealFs, C>) -> Result<()>,
{
    type Guard<'g>
        = L::Guard<'g>
    where
        Self: 'g;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.pool.lock_exclusive()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        let guard = self.pool.try_lock_exclusive()?;
        if let Err(error) = (self.validate)(&guard) {
            self.denied.set(Some(error));
            return None;
        }
        Some(guard)
    }
}

fn recover<C: Clock, S: PartObjects>(
    pool: &impl SharedPoolLock<RealFs, C>,
    tier: &ColdTier<S>,
    request: L1Window,
    root: &Path,
    parts: &[SingleScopePartMeta],
    pins: &[Pin],
    validate: impl Fn(&PersistentTabletPool<RealFs, C>) -> Result<()>,
) -> Result<(BTreeMap<u64, ArchivedPart>, ObjectReads)> {
    let current = ProbePool {
        pool,
        validate,
        denied: Cell::new(None),
    };
    let mut receipts = BTreeMap::new();
    let mut recovery = ObjectReads::default();
    for (part, pin) in parts.iter().zip(pins) {
        pin.check(root, part.part_id)?;
        // A fresh probe cannot reuse a scheduler success or spend bytes
        // reserved for a different candidate, even on growth while waiting.
        let mut probe = ArchiveScheduler::<_, C, _>::new(
            tier,
            &current,
            request.tablet_id,
            request.scope_id,
            ArchiveBudget {
                parts: 1,
                bytes: pin.stamp.bytes,
            },
        );
        let result = probe.resume_part(part.part_id, part.time_window.max_ts);
        if let Some(error) = current.denied.take() {
            return Err(error);
        }
        let (live, receipt) = result?;
        if live != *part || receipt.bytes() != pin.stamp.bytes {
            return Err(ColdIndexError::StaleIndex.into());
        }
        pin.check(root, part.part_id)?;
        recovery.gets += 1;
        recovery.bytes += receipt.bytes() as u64;
        receipts.insert(part.part_id, receipt);
    }
    check_pins(root, parts, pins)?;
    Ok((receipts, recovery))
}

fn check_pins(root: &Path, parts: &[SingleScopePartMeta], pins: &[Pin]) -> Result<()> {
    for (part, pin) in parts.iter().zip(pins) {
        pin.check(root, part.part_id)?;
    }
    Ok(())
}

fn counters<S: PartObjects>(tier: &ColdTier<S>) -> Result<ColdCacheStats> {
    let stats = tier.cache_stats().ok_or(ContractError::InvalidArgument(
        "cold window requires cache stats",
    ))?;
    if stats.object_gets == u64::MAX || stats.fetched_bytes == u64::MAX {
        return Err(ContractError::InvalidArgument("cold GET counters saturated").into());
    }
    Ok(stats)
}

struct Grant<'a> {
    index: &'a ColdL1Index,
    scope: ColdL1Scope,
    series: SeriesId,
    request: L1Window,
    limits: ReceiptLimits,
}

impl Grant<'_> {
    fn samples<'a, C: Clock>(
        &self,
        pool: &'a PersistentTabletPool<RealFs, C>,
    ) -> Result<super::ColdL1Candidates<'a>> {
        Ok(pool.select_cold_l1_parts(
            self.scope,
            self.series,
            self.request.range,
            Some(self.index),
            self.limits.query,
        )?)
    }

    fn validate<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        root: &Path,
    ) -> Result<()> {
        // select_cold_l1_parts rechecks the exact weak catalog identity (also
        // covering exemplar-only parts), directory generation, role, cut,
        // series definition and coverage. No new generation can reuse it.
        self.samples(pool)?;
        if pool.root() != root {
            return Err(ColdIndexError::StaleIndex.into());
        }
        Ok(())
    }

    fn candidates(
        &self,
        mut catalog: Vec<SingleScopePartMeta>,
        samples: super::ColdL1Candidates<'_>,
    ) -> Result<Vec<SingleScopePartMeta>> {
        // Only sample rows participate in the series bitmap. Include every
        // overlapping exemplar stream, even on a sample ID or shard miss.
        // The window builder already bounded and validated this catalog.
        let range = self.request.range;
        catalog.retain(|part| part.scope_id == self.scope.scope_id && part.exemplar_count != 0);
        catalog.sort_unstable_by_key(|part| part.time_window.min_ts);
        let stop = catalog.partition_point(|p| p.time_window.min_ts <= range.max_ts);
        let extras = &catalog[..stop];
        let start = extras
            .iter()
            .position(|p| p.time_window.max_ts >= range.min_ts)
            .unwrap_or(stop);
        let extras = &extras[start..];
        let limits = self.limits;
        if extras.len() > limits.query.max_examined_parts - samples.examined_parts {
            return Err(ColdIndexError::QueryBudget.into());
        }
        let mut parts = Vec::new();
        let cap = samples
            .parts
            .len()
            .saturating_add(extras.len())
            .min(limits.query.max_candidates)
            .min(limits.window.max_parts)
            .min(limits.recovery.parts);
        parts
            .try_reserve_exact(cap)
            .map_err(|_| ColdIndexError::QueryBudget)?;
        let mut rows = limits.window.max_selected_rows;
        for part in samples
            .parts
            .iter()
            .copied()
            .chain(extras.iter().filter(|part| {
                samples
                    .parts
                    .binary_search_by_key(&part.part_id, |p| p.part_id)
                    .is_err()
            }))
        {
            // Match the read grant. Sequence numbers alone cannot exclude
            // the later epochs of a part spanning more than one epoch.
            let min = part.min_origin;
            let cut = self.scope.watermark;
            if part.time_window.intersect(range).is_none()
                || !(min.is_visible_at(cut)
                    || (min.epoch < part.max_origin.epoch && min.epoch < cut.epoch.0))
            {
                continue;
            }
            if parts.len() == cap {
                return Err(ColdIndexError::QueryBudget.into());
            }
            rows = rows
                .checked_sub(part.sample_count)
                .and_then(|left| left.checked_sub(part.exemplar_count))
                .ok_or(ContractError::InvalidArgument("L1 window row limit"))?;
            parts.push(part.clone());
        }
        parts.sort_unstable_by_key(|part| part.part_id);
        Ok(parts)
    }
}

fn local_error(err: io::Error) -> ContractError {
    ContractError::StorageIo(format!("cold window source: {err}"))
}

#[derive(PartialEq, Eq)]
struct Stamp {
    device: u64,
    inode: u64,
    bytes: usize,
    changed: (i64, i64),
    modified: (i64, i64),
}

impl Stamp {
    fn read(path: &Path) -> Result<Self> {
        let meta = fs::symlink_metadata(path).map_err(local_error)?;
        if !meta.is_file() || meta.len() < L1_FOOTER_LEN as u64 {
            return Err(ContractError::CorruptFormat("invalid cold window source").into());
        }
        Ok(Self {
            device: meta.dev(),
            inode: meta.ino(),
            bytes: usize::try_from(meta.len()).map_err(|_| ColdIndexError::QueryBudget)?,
            changed: (meta.ctime(), meta.ctime_nsec()),
            modified: (meta.mtime(), meta.mtime_nsec()),
        })
    }
}

// Keep each admitted inode alive across *other* parts' GETs and the actual
// read. A later rename over an earlier source can preserve every catalog field.
struct Pin {
    file: RealFile,
    stamp: Stamp,
}

impl Pin {
    fn check(&self, root: &Path, id: u64) -> Result<()> {
        let meta = self.file.metadata().map_err(local_error)?;
        if meta.inode != self.stamp.inode
            || meta.len != self.stamp.bytes as u64
            || Stamp::read(&root.join(l1_part_filename(id)))? != self.stamp
        {
            return Err(ContractError::CorruptFormat("cold window source changed").into());
        }
        Ok(())
    }
}

fn admit(
    root: &Path,
    parts: &[SingleScopePartMeta],
    recovery: ArchiveBudget,
    window: WindowLimits,
) -> Result<Vec<Pin>> {
    let fs = RealFs::default();
    let mut left = recovery.bytes;
    let mut pins = Vec::new();
    pins.try_reserve_exact(parts.len())
        .map_err(|_| ColdIndexError::QueryBudget)?;
    for part in parts {
        let path = root.join(l1_part_filename(part.part_id));
        let stamp = Stamp::read(&path)?;
        if stamp.bytes > window.max_part_bytes {
            return Err(ContractError::InvalidArgument("L1 window part byte limit").into());
        }
        left = left
            .checked_sub(stamp.bytes)
            .ok_or(ColdIndexError::QueryBudget)?;
        let pin = Pin {
            file: fs.open(&path, Open::READ).map_err(local_error)?,
            stamp,
        };
        pin.check(root, part.part_id)?;
        pins.push(pin);
    }
    Ok(pins)
}
