// SPDX-License-Identifier: Apache-2.0

mod background;
mod incremental;
mod resume;
mod routes;
mod scan;
pub use background::{
    ArchiveEvent, ArchiveProgress, ArchiveRoundProgress, ArchiveRouteProgress, ArchiveRouteTotals,
    ArchiveStop,
};
pub use routes::{ArchiveRouteRound, ArchiveRoutes};

use super::{storage_error, ArchivedPart, ColdTier, PartObjects};
use crate::{l1_part_filename, PersistentTabletPool, SharedPoolLock, L1_FOOTER_LEN};
use hourwing_faultfs::{File, Fs, Open, RealFile, RealFs};
use hourwing_tablet_contract::{
    parts::SeriesIndexStamp, Clock, ContractError, ReadWatermark, Result, ScopeId,
    SingleScopePartMeta, TabletId, TabletRole,
};
use std::collections::VecDeque;
use std::fs;
use std::io;
use std::marker::PhantomData;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, TryRecvError};
use std::sync::Arc;

// ColdTier has one worker and one queue slot. Bound even uncollected replies
// and the number of catalog indexes and open descriptors they can retain.
const MAX_PENDING: usize = 2;
const MAX_RECENT: usize = 128;
const MAX_PROBES: usize = 128;

/// The admission limit counts jobs and encoded local file bytes. A zero in
/// either dimension disables ordinary admission. The tier's per-part limit,
/// readback buffer and read cache remain independent. The separate incremental
/// record budget counts slots and bookkeeping bytes instead.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveBudget {
    pub parts: usize,
    pub bytes: usize,
}

/// Admission only. Object failures arrive later through [`ArchiveScheduler::try_collect`].
#[derive(Debug, Default)]
pub struct ArchiveRound {
    pub queued: ArchiveBudget,
    /// Pool lock, in-flight capacity or tier queue unavailable. Incremental
    /// scans also wait for sealed windows lacking committed visibility.
    pub busy: bool,
    /// Unexamined candidates remain in this pass. Incremental scans also
    /// request another pass for missing local successes (including pending
    /// jobs). Inspect failures and oversized files before retrying.
    pub more: bool,
    /// Eligible files larger than the tier limit or remaining byte budget.
    pub too_large: usize,
    /// Local failures do not prevent selection of another candidate.
    pub failed: usize,
    pub first_error: Option<(u64, ContractError)>,
}

#[derive(Debug)]
pub struct ArchiveCompletion {
    /// The exact catalog entry captured for this upload.
    pub meta: SingleScopePartMeta,
    pub outcome: ArchiveOutcome,
}

#[derive(Debug)]
pub enum ArchiveOutcome {
    /// Verified copy of this snapshot. Pass it and the accompanying metadata to
    /// [`ColdTier::open`]. This conveys neither ongoing visibility nor permission to unlink.
    Archived(ArchivedPart),
    /// The catalog or source changed. Never attach an old receipt to its successor.
    Stale,
    Failed(ContractError),
}

struct Snapshot {
    root: PathBuf,
    parts: Vec<SingleScopePartMeta>,
    waiting_for_commit: bool,
}

struct ScanPage {
    snapshot: Snapshot,
    // Includes candidates beyond this page, but never the skipped prefix.
    unexamined: usize,
    missing: bool,
}

// Capture the fence under the same guard as the catalog entry or scan.
struct ArchiveWindow {
    committed: ReadWatermark,
    caught_up: bool,
    through_ms: i64,
    waiting_for_commit: bool,
}

// A recent success keeps only weak index identity and a file stamp, never
// the catalog, the reader, a file descriptor or an object body.
#[derive(PartialEq, Eq)]
struct Stamp {
    part_id: u64,
    index: SeriesIndexStamp,
    device: u64,
    inode: u64,
    len: u64,
    changed: (i64, i64),
    modified: (i64, i64),
}

impl Stamp {
    fn read(path: &Path, meta: &SingleScopePartMeta) -> io::Result<Self> {
        let file = fs::symlink_metadata(path)?;
        if !file.is_file() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self {
            part_id: meta.part_id,
            index: meta.series_bitmap.index_stamp(&meta.series_time_bounds),
            device: file.dev(),
            inode: file.ino(),
            len: file.len(),
            changed: (file.ctime(), file.ctime_nsec()),
            modified: (file.mtime(), file.mtime_nsec()),
        })
    }
}

struct Pending {
    meta: SingleScopePartMeta,
    stamp: Stamp,
    // A later reappearance cannot undo an observed loss of visibility.
    retired: bool,
    // Keep the inode pinned through collection, including after the worker
    // drops its reference. A reused pathname cannot recycle this inode.
    _source: Arc<RealFile>,
    reply: Receiver<Result<ArchivedPart>>,
}

impl Pending {
    fn current(&self, snapshot: &Snapshot) -> Result<bool> {
        if self.retired {
            return Ok(false);
        }
        let Some(live) = snapshot
            .parts
            .iter()
            .find(|p| p.part_id == self.meta.part_id)
        else {
            return Ok(false);
        };
        let path = snapshot.root.join(l1_part_filename(live.part_id));
        match Stamp::read(&path, live) {
            Ok(stamp) => Ok(stamp == self.stamp && live == &self.meta),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::InvalidData
                ) =>
            {
                Ok(false)
            }
            Err(e) => Err(storage_error(e)),
        }
    }
}

/// Opt-in, caller-driven archiving for one pool, tablet and scope. Keep one
/// scheduler for the route and collect replies between rounds. No timer,
/// storage hook or persistent catalog is installed.
///
/// Each scan takes a shared reference to the published L1+ catalog and the
/// committed watermark under one try-lock. Selection walks the whole catalog
/// outside the lock, retaining at most 128 candidates. A concurrent writer may
/// have to copy the catalog while it is shared. The scan releases it before
/// file probes or submission. This page limit does not bound process memory.
/// Only the tier worker accesses object storage. At most two jobs and the last
/// 128 successes remain tracked by default. Eviction or restart permits an
/// idempotent re-upload. For a separate bounded, upload-only session see
/// [`ArchiveScheduler::new_incremental`].
pub struct ArchiveScheduler<'a, S, C, L, const INCREMENTAL: bool = false> {
    tier: &'a ColdTier<S>,
    pool: &'a L,
    clock: PhantomData<C>,
    tablet: TabletId,
    scope: ScopeId,
    limit: ArchiveBudget,
    pending: Vec<Pending>,
    recent: VecDeque<Stamp>,
    record_limit: ArchiveBudget,
    after: Option<(i64, u64)>,
}

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>> ArchiveScheduler<'a, S, C, L> {
    pub fn new(
        tier: &'a ColdTier<S>,
        pool: &'a L,
        tablet: TabletId,
        scope: ScopeId,
        limit: ArchiveBudget,
    ) -> Self {
        Self::with_records(tier, pool, tablet, scope, limit, ArchiveBudget::default())
    }
}

impl<'a, S: PartObjects, C: Clock, L: SharedPoolLock<RealFs, C>, const INCREMENTAL: bool>
    ArchiveScheduler<'a, S, C, L, INCREMENTAL>
{
    fn with_records(
        tier: &'a ColdTier<S>,
        pool: &'a L,
        tablet: TabletId,
        scope: ScopeId,
        limit: ArchiveBudget,
        record_limit: ArchiveBudget,
    ) -> Self {
        Self {
            tier,
            pool,
            clock: PhantomData,
            tablet,
            scope,
            limit,
            pending: Vec::new(),
            recent: VecDeque::new(),
            record_limit,
            after: None,
        }
    }

    /// Includes accepted jobs whose results have not yet been collected.
    pub fn in_flight(&self) -> ArchiveBudget {
        ArchiveBudget {
            parts: self.pending.len(),
            bytes: self.pending.iter().map(|p| p.stamp.len as usize).sum(),
        }
    }

    fn archive_window(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        through_ms: i64,
    ) -> Result<Option<ArchiveWindow>> {
        if pool.is_poisoned() {
            return Err(ContractError::StorageIo(
                "cold archive pool poisoned".into(),
            ));
        }
        let fence = pool.tablet_fence_state(self.tablet)?;
        if matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            Ok(Some(ArchiveWindow {
                committed: ReadWatermark::new(fence.installed_epoch, fence.committed_seq),
                caught_up: fence.committed_seq == fence.durable_seq,
                through_ms,
                waiting_for_commit: false,
            }))
        } else if INCREMENTAL {
            Err(ContractError::RoleMismatch {
                tablet_id: self.tablet,
                expected: "Primary or Secondary",
                actual: fence.role.as_str(),
            })
        } else {
            Ok(None)
        }
    }

    fn includes_part(&self, window: &mut ArchiveWindow, p: &SingleScopePartMeta) -> bool {
        Self::includes_part_for(self.tablet, self.scope, window, p)
    }

    // Collection also checks the route while mutating the scheduler's records.
    fn includes_part_for(
        tablet: TabletId,
        scope: ScopeId,
        window: &mut ArchiveWindow,
        p: &SingleScopePartMeta,
    ) -> bool {
        if p.tablet_id != tablet || p.scope_id != scope || p.level < 1 {
            return false;
        }
        let requested = p.time_window.max_ts <= window.through_ms;
        // Same proof as online maintenance's can_rewrite. Across epochs the
        // last origin alone cannot bound all sequence numbers in the part.
        let visible = p.is_fully_visible_at(window.committed)
            || (window.caught_up && p.max_origin.epoch <= window.committed.epoch.0);
        window.waiting_for_commit |= INCREMENTAL && requested && !visible;
        // Reconcile incremental records against visibility before the time cut.
        visible && (INCREMENTAL || requested)
    }

    /// Select entire sealed windows ending at or before `through_ms` (inclusive
    /// data time, including exemplars). Only parts provably visible at the committed
    /// watermark qualify. Walk oldest first, resuming after the last examined
    /// window and part ID so oversized or failing files cannot starve later ones.
    /// Probe at most 128 candidates per call, stopping at the end of a pass.
    /// Check [`ArchiveRound::more`] to avoid cycling through evicted successes.
    /// Never wait for admission or a reply.
    pub fn try_schedule(&mut self, through_ms: i64) -> Result<ArchiveRound> {
        let mut round = ArchiveRound::default();
        let used = self.in_flight();
        let slots = self.limit.parts.min(MAX_PENDING) - used.parts;
        let available = self.limit.bytes - used.bytes;
        if slots == 0 || available == 0 {
            round.busy = used.parts != 0;
            if !INCREMENTAL {
                return Ok(round);
            }
            // Even a full session can observe that a pending source retired.
            round.more = true;
        }
        let Some(pool) = self.pool.try_lock_exclusive() else {
            round.busy = true;
            round.more = INCREMENTAL;
            return Ok(round);
        };
        let ScanPage {
            snapshot,
            mut unexamined,
            missing,
        } = self.scan_page(pool, through_ms, round.busy)?;
        if round.busy {
            return Ok(round);
        }
        for meta in snapshot.parts {
            if round.queued.parts == slots || round.queued.bytes == available {
                break;
            }
            let cursor = scan::order(&meta);
            let id = meta.part_id;
            if !self.pending.iter().any(|p| p.meta.part_id == id) {
                let remaining = available - round.queued.bytes;
                match self.submit(&snapshot.root, meta, remaining, &mut round) {
                    Ok(()) if round.busy => break,
                    Ok(()) => {}
                    Err(err) => {
                        round.failed += 1;
                        round.first_error.get_or_insert((id, err));
                    }
                }
            }
            self.after = Some(cursor);
            unexamined -= 1;
        }
        round.more = unexamined != 0;
        if !round.more {
            self.after = None;
            if INCREMENTAL {
                round.busy |= snapshot.waiting_for_commit;
                round.more = missing
                    || round.busy
                    || !self.pending.is_empty()
                    || round.failed != 0
                    || round.too_large != 0;
            }
        }
        Ok(round)
    }

    fn submit(
        &mut self,
        root: &Path,
        meta: SingleScopePartMeta,
        remaining: usize,
        round: &mut ArchiveRound,
    ) -> Result<()> {
        let path = root.join(l1_part_filename(meta.part_id));
        let stamp = Stamp::read(&path, &meta);
        let known = if INCREMENTAL {
            self.check_record(meta.part_id, stamp.as_ref().ok())
        } else {
            stamp.as_ref().is_ok_and(|s| self.recent.contains(s))
        };
        let stamp = stamp.map_err(storage_error)?;
        if known {
            return Ok(());
        }
        if stamp.len > remaining.min(self.tier.max_part_bytes) as u64 {
            round.too_large += 1;
            return Ok(());
        }
        let bytes = stamp.len as usize;
        if bytes < L1_FOOTER_LEN {
            return Err(ContractError::CorruptFormat("short cold L1 source"));
        }
        let source = Arc::new(
            RealFs::default()
                .open(&path, Open::READ)
                .map_err(storage_error)?,
        );
        let pinned = source.metadata().map_err(storage_error)?;
        if pinned.len != stamp.len || pinned.inode != stamp.inode {
            return Err(ContractError::StorageIo("cold L1 source changed".into()));
        }
        let Some(reply) = self.tier.try_enqueue(source.clone(), meta.clone(), bytes)? else {
            round.busy = true;
            return Ok(());
        };
        self.pending.push(Pending {
            meta,
            stamp,
            retired: false,
            _source: source,
            reply,
        });
        round.queued.parts += 1;
        round.queued.bytes += bytes;
        Ok(())
    }

    // Keep only the entries needed for the terminal replies (at most two).
    // All lookups, including those for other incremental records, must see
    // the same catalog as the fence. No catalog handle escapes to file I/O.
    fn collection_snapshot<'g>(
        &mut self,
        pool: L::Guard<'g>,
        ready: &[(Pending, Result<ArchivedPart>)],
    ) -> Result<Snapshot>
    where
        L: 'g,
    {
        let window = self.archive_window(&pool, i64::MAX)?;
        let mut snapshot = Snapshot {
            root: pool.root().to_owned(),
            parts: Vec::with_capacity(ready.len()),
            waiting_for_commit: false,
        };
        let Some(mut window) = window else {
            return Ok(snapshot);
        };
        for (job, _) in ready {
            if let Some(part) = pool
                .l1_part_by_id(self.tablet, job.meta.part_id)?
                .filter(|p| self.includes_part(&mut window, p))
            {
                snapshot.parts.push(part.clone());
            }
        }
        if INCREMENTAL && (!self.recent.is_empty() || !self.pending.is_empty()) {
            let catalog = pool.l1_catalog_snapshot(self.tablet)?;
            drop(pool);
            let (tablet, scope) = (self.tablet, self.scope);
            self.reconcile_by_id(|id| {
                catalog.get(&id).filter(|p| {
                    p.part_id == id && Self::includes_part_for(tablet, scope, &mut window, p)
                })
            });
        }
        Ok(snapshot)
    }

    /// Drain terminal replies without waiting. On lock contention all replies
    /// stay charged and can be collected later. An error or stale reply frees its
    /// reservation without marking the source archived. Incremental collection
    /// also checks every retained success and outstanding job by ID outside
    /// the pool lock, briefly sharing the tablet's copy-on-write catalog.
    pub fn try_collect(&mut self) -> Vec<ArchiveCompletion> {
        if self.pending.is_empty() {
            return Vec::new();
        }
        let Some(pool) = self.pool.try_lock_exclusive() else {
            return Vec::new();
        };
        let mut ready = Vec::new();
        let mut i = 0;
        while i < self.pending.len() {
            let result = match self.pending[i].reply.try_recv() {
                Err(TryRecvError::Empty) => {
                    i += 1;
                    continue;
                }
                Err(TryRecvError::Disconnected) => Err(ContractError::StorageIo(
                    "cold archive worker stopped".into(),
                )),
                Ok(result) => result,
            };
            ready.push((self.pending.remove(i), result));
        }
        if ready.is_empty() {
            return Vec::new();
        }
        let snapshot = self.collection_snapshot(pool, &ready);
        if INCREMENTAL && snapshot.is_err() {
            self.invalidate_records();
        }
        ready
            .into_iter()
            .map(|(job, result)| {
                let current = match &snapshot {
                    Ok(snapshot) => job.current(snapshot),
                    Err(e) => Err(e.clone()),
                };
                let outcome = match (current, result) {
                    (Ok(false), _) => ArchiveOutcome::Stale,
                    (Err(e), _) | (_, Err(e)) => ArchiveOutcome::Failed(e),
                    (Ok(true), Ok(part)) if part.bytes() as u64 == job.stamp.len => {
                        if INCREMENTAL {
                            self.record_success(job.stamp);
                        } else {
                            if self.recent.len() == MAX_RECENT {
                                self.recent.pop_front();
                            }
                            self.recent.push_back(job.stamp);
                        }
                        ArchiveOutcome::Archived(part)
                    }
                    (Ok(true), Ok(_)) => ArchiveOutcome::Stale,
                };
                ArchiveCompletion {
                    meta: job.meta,
                    outcome,
                }
            })
            .collect()
    }
}
