// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::manifest::{encode_tablet_fields, publish_encoded_manifest, CatalogPublication};
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockWriteGuard};
use std::ops::{
    Bound::{Excluded, Unbounded},
    DerefMut,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Exclusive lock adapter so [`OnlineMaintenance::step`] works cleanly on both
/// `parking_lot::Mutex` and `parking_lot::RwLock` pool handles.
pub trait SharedPoolLock<F: Fs, C: Clock> {
    type Guard<'a>: DerefMut<Target = PersistentTabletPool<F, C>>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_>;
    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>>;
}

impl<F: Fs, C: Clock> SharedPoolLock<F, C> for Mutex<PersistentTabletPool<F, C>> {
    type Guard<'a>
        = MutexGuard<'a, PersistentTabletPool<F, C>>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.lock()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.try_lock()
    }
}

impl<F: Fs, C: Clock> SharedPoolLock<F, C> for RwLock<PersistentTabletPool<F, C>> {
    type Guard<'a>
        = RwLockWriteGuard<'a, PersistentTabletPool<F, C>>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.write()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.try_write()
    }
}

impl<F: Fs, C: Clock, L: SharedPoolLock<F, C>> SharedPoolLock<F, C> for Arc<L> {
    type Guard<'a>
        = L::Guard<'a>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        (**self).lock_exclusive()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        (**self).try_lock_exclusive()
    }
}

const TABLETS_PER_STEP: usize = 8;
// A four-tablet shared scope at 10M rows per 15 seconds can exceed 64 Ki rows
// per tablet during the maintenance cadence, before processing time.
const CHECKPOINT_ROWS_PER_TABLET: usize = 256 * 1024;
const L0_INPUTS_PER_TABLET: usize = 4;
const L0_SPLITS_BEFORE_L1_MERGE: u8 = 6;
// Ephemeral L0 checkpoints are split into durable L1 parts shortly after creation; use standard
// fast Zstd negative level (-3) for L0 while preserving `config.zstd_level` for durable L1+ parts.
const L0_FAST_ZSTD_LEVEL: i32 = -3;
const WAL_RECLAIMS_PER_STEP: usize = 32;

/// Per-step measurements. A step may publish one manifest for several tablet updates.
#[derive(Default)]
pub struct OnlineMaintenanceStep {
    pub busy: bool,
    pub tablets_examined: usize,
    pub checkpoint_parts: usize,
    pub checkpoint_rows: usize,
    pub compactions: usize,
    pub l0_splits: usize,
    pub l1_merges: usize,
    pub expired_l0_parts: usize,
    pub expired_l1_parts: usize,
    pub wal_segments_unlinked: usize,
    pub manifest_published: bool,
    pub manifest_time: Duration,
    pub max_pool_lock_time: Duration,
}

/// Round-robin state for one maintenance worker per node.
#[derive(Default)]
pub struct OnlineMaintenance {
    after: Option<TabletId>,
    identity_cursor: Option<TabletId>,
    identity_failure: Option<Instant>,
    last_wal_scan: Option<u64>,
    clean_catalogs: BTreeMap<TabletId, CatalogVersion>,
    l0_splits: BTreeMap<TabletId, u8>,
}

enum CompactionKind {
    L0Split,
    L1Merge,
    L1Split,
}

type L0Catalog = Arc<BTreeMap<u64, L0PartMeta>>;
type L1Catalog = Arc<BTreeMap<u64, SingleScopePartMeta>>;

#[derive(Clone, Copy, PartialEq, Eq)]
struct CatalogVersion {
    last_l0: Option<u64>,
    last_l1: Option<u64>,
    // A part from an older checkpoint can still be waiting for its commit watermark.
    blocked_at: Option<ReadWatermark>,
}

struct Work {
    id: TabletId,
    cut: TabletSeq,
    watermark: ReadWatermark,
    staging: StagingRows,
    l0: L0Catalog,
    l1: L1Catalog,
}

struct Update {
    id: TabletId,
    cut: TabletSeq,
    staged_rows: usize,
    l0: L0Catalog,
    l1: L1Catalog,
}

struct ManifestTablet {
    scope_group: ScopeGroupId,
    fence: TabletFenceState,
    coverage: Arc<CoverageManifest>,
    inline_directory: Option<Arc<ReplicaSeriesDirectory>>,
    ledger: Arc<RetryLedger>,
    l0: L0Catalog,
    l1: L1Catalog,
}

struct ManifestWork {
    snapshot: NodeManifestSnapshot,
    tablets: Vec<ManifestTablet>,
    tracker: NodeWalCheckpointTracker,
    catalog: Option<catalog::CatalogCut>,
    upgrading_catalog: bool,
}

struct MaintenanceGuard<'a, F: Fs, C: Clock, L: SharedPoolLock<F, C>> {
    pool: &'a L,
    // Any failure after construction starts may leave new files, or a new manifest, on disk.
    completed: bool,
    _marker: std::marker::PhantomData<(F, C)>,
}

impl<F: Fs, C: Clock, L: SharedPoolLock<F, C>> Drop for MaintenanceGuard<'_, F, C, L> {
    fn drop(&mut self) {
        let mut pool = self.pool.lock_exclusive();
        pool.online_maintenance = false;
        if !self.completed {
            pool.set_poisoned();
        }
    }
}

impl OnlineMaintenance {
    /// Build and publish outside the storage lock. While a manifest is in flight, ordinary
    /// appends and commits can continue past its captured node LSN. Recovery replays that suffix.
    /// Catalog and role changes are serialized with this step by the pool.
    pub fn step<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
    ) -> Result<OnlineMaintenanceStep> {
        let now_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        self.step_at_wall_ms(shared_pool, now_unix_ms)
    }

    /// Deterministic wall-clock variant of [`Self::step`] used by production (via `SystemTime`)
    /// and retention TTL tests without relying on sleeps.
    pub fn step_at_wall_ms<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        now_unix_ms: i64,
    ) -> Result<OnlineMaintenanceStep> {
        let mut stats = OnlineMaintenanceStep::default();
        let (mut guard, fs, root, mut config, classifier, mut next_part_id, work, pages) = {
            let Some(mut pool) = shared_pool.try_lock_exclusive() else {
                stats.busy = true;
                return Ok(stats);
            };
            let locked_at = Instant::now();
            pool.check_not_poisoned()?;
            if pool.online_maintenance {
                stats.busy = true;
                return Ok(stats);
            }
            let start = self.after.map_or(Unbounded, Excluded);
            let work: Vec<_> = pool
                .tablets
                .range((start, Unbounded))
                .chain(pool.tablets.range(..=self.after.unwrap_or(TabletId(0))))
                .take(TABLETS_PER_STEP)
                .map(|(&id, state)| {
                    self.after = Some(id);
                    stats.tablets_examined += 1;
                    (id, state)
                })
                .filter(|(_, state)| {
                    matches!(
                        state.fence.role,
                        TabletRole::Primary | TabletRole::Secondary
                    ) && state.fence.fenced_epoch == state.fence.installed_epoch
                })
                .map(|(id, state)| Work {
                    id,
                    cut: state.fence.checkpoint_cut_seq,
                    watermark: ReadWatermark::new(
                        state.fence.installed_epoch,
                        state.fence.committed_seq,
                    ),
                    staging: state.staging_samples.clone(),
                    l0: state.l0_parts.clone(),
                    l1: state.l1_parts.clone(),
                })
                .collect();
            let fs = pool.fs.clone();
            let root = pool.root.clone();
            let config = pool.config;
            let classifier = pool.tier_classifier.clone();
            let next_part_id = pool.next_part_id;
            let pages = if self
                .identity_failure
                .is_some_and(|at| at.elapsed() < Duration::from_secs(30))
            {
                Vec::new()
            } else {
                pool.plan_identity_pages(&mut self.identity_cursor)
            };
            pool.online_maintenance = true;
            drop(pool);
            stats.max_pool_lock_time = locked_at.elapsed();
            let guard = MaintenanceGuard {
                pool: shared_pool,
                completed: false,
                _marker: std::marker::PhantomData,
            };
            (
                guard,
                fs,
                root,
                config,
                classifier,
                next_part_id,
                work,
                pages,
            )
        };
        let (ready, errors) = identity::prepare(fs.as_ref(), &root, pages);
        if errors > 0 {
            self.identity_failure = Some(Instant::now());
        }
        if !ready.is_empty() || errors > 0 {
            let mut pool = shared_pool.lock_exclusive();
            let locked_at = Instant::now();
            pool.install_identity_pages(&ready, errors);
            drop(pool);
            stats.max_pool_lock_time = stats.max_pool_lock_time.max(locked_at.elapsed());
        }
        drop(ready);
        config.planner_config.max_l0_batch =
            config.planner_config.max_l0_batch.min(L0_INPUTS_PER_TABLET);
        let retention_cutoff_ms = config
            .retention_period_ms
            .map(|ret_ms| now_unix_ms.saturating_sub(i64::try_from(ret_ms).unwrap_or(i64::MAX)));
        let max_part_span_ms = config
            .retention_period_ms
            .map(|ret_ms| i64::try_from((ret_ms / 4).max(1)).unwrap_or(i64::MAX));
        let mut updates = Vec::new();
        let mut outputs = Vec::new();
        let mut old_parts = Vec::new();
        for mut work in work {
            let orig_l0 = work.l0.clone();
            let orig_l1 = work.l1.clone();
            let mut update = Update {
                id: work.id,
                cut: work.cut,
                staged_rows: 0,
                l0: work.l0.clone(),
                l1: work.l1.clone(),
            };
            if let Some(cutoff_ms) = retention_cutoff_ms {
                let expired_l1_ids: Vec<u64> = work
                    .l1
                    .values()
                    .filter(|part| {
                        part.is_fully_visible_at(work.watermark)
                            && part.time_window.max_ts < cutoff_ms
                    })
                    .map(|part| part.part_id)
                    .collect();
                for id in &expired_l1_ids {
                    Arc::make_mut(&mut update.l1).remove(id);
                    old_parts.push(root.join(l1_part_filename(*id)));
                }
                stats.expired_l1_parts += expired_l1_ids.len();

                let expired_l0_ids: Vec<u64> = work
                    .l0
                    .values()
                    .filter(|part| {
                        part.sections.iter().all(|sec| {
                            sec.is_fully_visible_at(work.watermark)
                                && sec.section_time_range.max_ts < cutoff_ms
                        })
                    })
                    .map(|part| part.part_id)
                    .collect();
                for id in &expired_l0_ids {
                    Arc::make_mut(&mut update.l0).remove(id);
                    old_parts.push(root.join(l0_part_filename(*id)));
                }
                stats.expired_l0_parts += expired_l0_ids.len();

                if !expired_l1_ids.is_empty() || !expired_l0_ids.is_empty() {
                    self.clean_catalogs.remove(&work.id);
                    work.l0 = update.l0.clone();
                    work.l1 = update.l1.clone();
                }
            }
            // Plan from the existing catalog. A checkpoint built this cycle is eligible next time.
            if let Some(kind) = self.compact(
                fs.as_ref(),
                &root,
                &config,
                &classifier,
                max_part_span_ms,
                &work,
                &mut update,
                &mut next_part_id,
                &mut outputs,
                &mut old_parts,
            )? {
                stats.compactions += 1;
                match kind {
                    CompactionKind::L0Split => stats.l0_splits += 1,
                    CompactionKind::L1Merge => stats.l1_merges += 1,
                    CompactionKind::L1Split => {}
                }
            }
            let (cut, count, by_scope) = work.checkpoint_prefix();
            let checkpointed = cut > work.cut;
            if checkpointed {
                update.cut = cut;
                update.staged_rows = count;
                if !by_scope.is_empty() {
                    let part_id = take_part_id(&mut next_part_id)?;
                    let path = root.join(l0_part_filename(part_id));
                    let meta = write_l0_part_file(
                        fs.as_ref(),
                        &path,
                        part_id,
                        work.id,
                        by_scope,
                        L0_FAST_ZSTD_LEVEL,
                    )?;
                    Arc::make_mut(&mut update.l0).insert(part_id, meta);
                    outputs.push(path);
                    stats.checkpoint_parts += 1;
                    stats.checkpoint_rows += count;
                }
            }
            if checkpointed
                || !Arc::ptr_eq(&update.l0, &orig_l0)
                || !Arc::ptr_eq(&update.l1, &orig_l1)
            {
                updates.push(update);
            }
        }
        let mut manifest = {
            let mut pool = shared_pool.lock_exclusive();
            let locked_at = Instant::now();
            pool.check_not_poisoned()?;
            let upgrading = pool.catalog_v2_enabled && pool.catalog_root.is_none();
            if !upgrading
                && updates.is_empty()
                && (pool.closed_wal_segments().is_empty()
                    || self.last_wal_scan == Some(pool.active_wal_segment_seq()))
            {
                drop(pool);
                stats.max_pool_lock_time = stats.max_pool_lock_time.max(locked_at.elapsed());
                guard.completed = true;
                return Ok(stats);
            }
            let manifest = pool.capture_online_manifest(&updates, next_part_id)?;
            drop(pool);
            stats.max_pool_lock_time = stats.max_pool_lock_time.max(locked_at.elapsed());
            manifest
        };
        let mut reclaimed = Vec::new();
        let mut old_wals = Vec::new();
        let target_lsn = manifest.snapshot.manifest_node_lsn;
        let active_segment = manifest.snapshot.active_wal_segment_seq;
        let tracker = &manifest.tracker;
        manifest.snapshot.closed_wal_segments.retain(|seg| {
            if reclaimed.len() < WAL_RECLAIMS_PER_STEP
                && seg.can_reclaim_at(active_segment, target_lsn, tracker)
            {
                reclaimed.push(seg.span.segment_seq);
                old_wals.push(root.join(wal_segment_filename(seg.span.segment_seq)));
                false
            } else {
                true
            }
        });
        // A capped sweep runs again even if no tablet changed. A concurrent rotation invalidates
        // this scan because it changes the live active segment number.
        self.last_wal_scan = (reclaimed.len() < WAL_RECLAIMS_PER_STEP).then_some(active_segment);
        if updates.is_empty() && reclaimed.is_empty() && !manifest.upgrading_catalog {
            guard.completed = true;
            return Ok(stats);
        }

        let publish_started = Instant::now();
        let publication = manifest.publish(fs.as_ref(), &root, &outputs, config.zstd_level)?;
        let next_catalog = publication
            .as_ref()
            .map(|published| Arc::new(published.catalog.clone()));
        manifest.tablets.clear();
        stats.manifest_time = publish_started.elapsed();
        stats.manifest_published = true;

        // Old read views hold file descriptors. New views must see the new catalog before unlink.
        let retired = {
            let mut pool = shared_pool.lock_exclusive();
            let locked_at = Instant::now();
            let retired =
                pool.install_online_manifest(updates, &mut manifest, next_catalog, &reclaimed)?;
            drop(pool);
            stats.max_pool_lock_time = stats.max_pool_lock_time.max(locked_at.elapsed());
            retired
        };
        drop(retired);
        drop(manifest);
        if let Some(publication) = &publication {
            catalog::remove_obsolete_catalog_files(publication, fs.as_ref(), &root)?;
        }
        remove_obsolete_files(fs.as_ref(), &root, &old_parts)?;
        stats.wal_segments_unlinked = remove_obsolete_files(fs.as_ref(), &root, &old_wals)?;
        guard.completed = true;
        Ok(stats)
    }

    #[allow(clippy::too_many_arguments)]
    fn compact<F: Fs>(
        &mut self,
        fs: &F,
        root: &Path,
        config: &TabletPoolConfig,
        classifier: &ScopeTierClassifier,
        max_part_span_ms: Option<i64>,
        work: &Work,
        update: &mut Update,
        next_part_id: &mut u64,
        outputs: &mut Vec<PathBuf>,
        obsolete: &mut Vec<PathBuf>,
    ) -> Result<Option<CompactionKind>> {
        let mut version = CatalogVersion {
            last_l0: work.l0.last_key_value().map(|(&id, _)| id),
            last_l1: work.l1.last_key_value().map(|(&id, _)| id),
            blocked_at: None,
        };
        if let Some(previous) = self.clean_catalogs.get(&work.id) {
            version.blocked_at = previous.blocked_at.map(|_| work.watermark);
            if *previous == version {
                return Ok(None);
            }
        }
        let l0: Vec<_> = work
            .l0
            .values()
            .filter(|part| {
                part.sections
                    .iter()
                    .all(|sec| sec.is_fully_visible_at(work.watermark))
            })
            .collect();
        let l1: Vec<_> = work
            .l1
            .values()
            .filter(|part| part.is_fully_visible_at(work.watermark))
            .collect();
        version.blocked_at =
            (l0.len() < work.l0.len() || l1.len() < work.l1.len()).then_some(work.watermark);
        // Give an eligible L1 merge a turn even while the tablet keeps producing checkpoints.
        // Consuming up to two L0s on a normal turn lets the L0 queue catch up afterward.
        let l0_splits = self.l0_splits.entry(work.id).or_default();
        let l1_turn = *l0_splits >= L0_SPLITS_BEFORE_L1_MERGE;
        let merge = if l1_turn {
            *l0_splits = 0;
            crate::compaction::plan_l1_merge_from_refs(
                &l1,
                classifier,
                None,
                config.planner_config,
                max_part_span_ms,
            )?
        } else {
            None
        };
        let task = match merge {
            Some(merge) => Some(merge),
            None => crate::compaction::plan_compaction_from_refs(
                &l0,
                &l1,
                classifier,
                None,
                config.planner_config,
                max_part_span_ms,
            )?,
        };
        let Some(task) = task else {
            self.clean_catalogs.insert(work.id, version);
            return Ok(None);
        };

        let policy_for = |scope_id: ScopeId| {
            let mut policy = classifier.policy_for_scope(scope_id);
            if let Some(cap) = max_part_span_ms {
                policy.t_max_ms = policy.t_max_ms.min(cap.max(1));
            }
            policy
        };

        let (old_l1, new_parts, kind) = match task {
            CompactionTask::SplitL0ToL1 { l0_part_ids } => {
                let paths: Vec<_> = l0_part_ids
                    .iter()
                    .map(|&id| root.join(l0_part_filename(id)))
                    .collect();
                let parts = split_l0_parts_to_l1(
                    fs,
                    root,
                    work.id,
                    &paths,
                    next_part_id,
                    None,
                    config.zstd_level,
                )?;
                for id in l0_part_ids {
                    Arc::make_mut(&mut update.l0).remove(&id);
                }
                obsolete.extend(paths);
                *l0_splits = l0_splits.saturating_add(1);
                (Vec::new(), parts, CompactionKind::L0Split)
            }
            CompactionTask::OversizedSplit {
                scope_id, part_id, ..
            } => {
                let policy = policy_for(scope_id);
                let w = classifier
                    .mean_window_active_series_w(scope_id)
                    .unwrap_or(policy.s_max.max(1));
                let inputs = l1_candidates(root, &work.l1, &[part_id])?;
                let parts = execute_l1_compaction(
                    fs,
                    root,
                    &inputs,
                    w,
                    policy,
                    next_part_id,
                    None,
                    config.zstd_level,
                )?;
                let kind = parts.online_kind();
                (inputs, parts.into_online_outputs(), kind)
            }
            CompactionTask::PartCountPressureMerge {
                scope_id,
                candidate_part_ids,
            }
            | CompactionTask::RegularUnionMerge {
                scope_id,
                candidate_part_ids,
            } => {
                let policy = policy_for(scope_id);
                let w = classifier
                    .mean_window_active_series_w(scope_id)
                    .unwrap_or_else(|| {
                        let mut count = 0;
                        let mut series = 0;
                        for part in l1.iter().filter(|part| part.scope_id == scope_id) {
                            count += 1;
                            series += part.series_bitmap.len();
                        }
                        (series / count.max(1)).max(1)
                    });
                let inputs = l1_candidates(root, &work.l1, &candidate_part_ids)?;
                let parts = execute_l1_compaction(
                    fs,
                    root,
                    &inputs,
                    w,
                    policy,
                    next_part_id,
                    None,
                    config.zstd_level,
                )?;
                let kind = parts.online_kind();
                (inputs, parts.into_online_outputs(), kind)
            }
        };
        if new_parts.is_empty() && !old_l1.is_empty() {
            self.clean_catalogs.insert(work.id, version);
            return Ok(None);
        }
        for (path, meta) in old_l1 {
            Arc::make_mut(&mut update.l1).remove(&meta.part_id);
            obsolete.push(path);
        }
        for (path, meta) in new_parts {
            Arc::make_mut(&mut update.l1).insert(meta.part_id, meta);
            outputs.push(path);
        }
        self.clean_catalogs.remove(&work.id);
        Ok(Some(kind))
    }
}

impl Work {
    fn checkpoint_prefix(&self) -> (TabletSeq, usize, BTreeMap<ScopeId, Vec<TimedSample>>) {
        let mut by_scope: BTreeMap<ScopeId, Vec<TimedSample>> = BTreeMap::new();
        let mut count = 0;
        let mut last_seq = self.cut;
        let mut cut = self.watermark.committed_seq;
        if cut <= self.cut {
            return (self.cut, count, by_scope);
        }
        let mut active_scope: Option<ScopeId> = None;
        let mut active_rows: Vec<TimedSample> = Vec::new();
        for (scope, row) in self.staging.iter() {
            let seq = TabletSeq(row.origin.tablet_seq);
            if seq > self.watermark.committed_seq {
                break;
            }
            // Never split a TabletSeq. One large write can exceed the target row count.
            if count >= CHECKPOINT_ROWS_PER_TABLET && seq != last_seq {
                cut = last_seq;
                break;
            }
            if seq > self.cut {
                if active_scope != Some(*scope) {
                    if let Some(prev) = active_scope.replace(*scope) {
                        let flushed = std::mem::take(&mut active_rows);
                        match by_scope.get_mut(&prev) {
                            Some(existing) => existing.extend(flushed),
                            None => {
                                by_scope.insert(prev, flushed);
                            }
                        }
                    }
                    if let Some(existing) = by_scope.remove(scope) {
                        active_rows = existing;
                    }
                }
                active_rows.push(row.clone());
            }
            count += 1;
            last_seq = seq;
        }
        if let Some(scope) = active_scope {
            if !active_rows.is_empty() {
                by_scope.insert(scope, active_rows);
            }
        }
        (cut.max(self.cut), count, by_scope)
    }
}

impl ManifestWork {
    fn publish<F: Fs>(
        &mut self,
        fs: &F,
        root: &Path,
        outputs: &[PathBuf],
        zstd_level: i32,
    ) -> Result<Option<CatalogPublication>> {
        let now = MonoMillis(self.snapshot.saved_at_millis);
        if let Some(cut) = &self.catalog {
            self.snapshot.tablets = self
                .tablets
                .iter()
                .map(|tablet| TabletManifestEntry {
                    scope_group: tablet.scope_group,
                    fence: tablet.fence.clone(),
                    coverage: tablet.coverage.as_ref().clone(),
                    series_defs: Vec::new(),
                    retry_ledger_entries: snapshot_retry_ledger(&tablet.ledger, now),
                    l0_parts: tablet.l0.values().cloned().collect(),
                    l1_parts: tablet.l1.values().cloned().collect(),
                })
                .collect();
            return cut
                .publish(fs, root, &self.snapshot, outputs, zstd_level)
                .map(Some);
        }
        let encoded =
            self.snapshot
                .encode_with_tablets(self.tablets.len(), zstd_level, |raw| {
                    for tablet in &self.tablets {
                        let directory = tablet.inline_directory.as_ref().ok_or(
                            ContractError::CorruptFormat(
                                "V1 manifest cut missing inline directory",
                            ),
                        )?;
                        encode_tablet_fields(
                            raw,
                            (tablet.scope_group, &tablet.fence, &tablet.coverage),
                            (directory.len(), directory.all_defs()),
                            &snapshot_retry_ledger(&tablet.ledger, now),
                            tablet.l0.values(),
                            tablet.l1.values(),
                        )?;
                    }
                    Ok(())
                })?;
        publish_encoded_manifest(fs, root, &encoded, outputs)?;
        Ok(None)
    }
}

type RetiredTabletData = (Vec<StagingRows>, Vec<(L0Catalog, L1Catalog)>);

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    fn capture_online_manifest(
        &mut self,
        updates: &[Update],
        next_part_id: u64,
    ) -> Result<ManifestWork> {
        let mut tracker = self.wal_tracker.clone();
        let by_tablet: BTreeMap<_, _> = updates.iter().map(|update| (update.id, update)).collect();
        let mut rotate = false;
        let mut tablets = Vec::with_capacity(self.tablets.len());
        for (&id, state) in &self.tablets {
            let mut fence = state.fence.clone();
            let (l0, l1) = if let Some(update) = by_tablet.get(&id) {
                rotate |= fence.checkpoint_cut_seq < update.cut;
                fence.advance_checkpoint_cut(update.cut)?;
                tracker.upsert_tablet_cut(id, fence.checkpoint_cut_seq)?;
                (update.l0.clone(), update.l1.clone())
            } else {
                (state.l0_parts.clone(), state.l1_parts.clone())
            };
            tablets.push(ManifestTablet {
                scope_group: state.scope_group,
                fence,
                coverage: state.coverage.clone(),
                inline_directory: (!self.catalog_v2_enabled).then(|| state.directory.clone()),
                ledger: state.retry_ledger.clone(),
                l0,
                l1,
            });
        }
        if rotate && self.pending_wal_queue.is_empty() {
            let meta = self.wal.rotate_if_non_empty_sync(self.fs.as_ref())?;
            self.sync_published_wal_meta(&meta);
        }
        Ok(ManifestWork {
            snapshot: NodeManifestSnapshot {
                manifest_seq: self.manifest_seq.saturating_add(1),
                manifest_node_lsn: self.published_node_lsn,
                next_part_id,
                active_wal_segment_seq: self.published_active_segment_seq,
                saved_at_millis: self.clock.now_millis().0,
                closed_wal_segments: self.published_closed_segments.clone(),
                tablets: Vec::new(),
            },
            tablets,
            tracker,
            catalog: self.catalog_v2_enabled.then(|| {
                catalog::CatalogCut::capture(self.catalog_root.clone(), &self.tablets, &[])
            }),
            upgrading_catalog: self.catalog_v2_enabled && self.catalog_root.is_none(),
        })
    }

    fn install_online_manifest(
        &mut self,
        updates: Vec<Update>,
        manifest: &mut ManifestWork,
        next_catalog: Option<Arc<CatalogRoot>>,
        reclaimed: &[u64],
    ) -> Result<RetiredTabletData> {
        let mut retired_rows = Vec::new();
        let mut retired_catalogs = Vec::new();
        for update in updates {
            let state = self
                .tablets
                .get_mut(&update.id)
                .ok_or(ContractError::UnknownTablet(update.id))?;
            state.fence.advance_checkpoint_cut(update.cut)?;
            if update.staged_rows > 0 {
                state.sealed_staging_count = state
                    .sealed_staging_count
                    .saturating_sub(update.staged_rows);
                // The live queue may have grown since capture. Keep its suffix and
                // release the covered prefix outside the pool lock.
                let retired = if update.staged_rows == state.staging_samples.len() {
                    std::mem::take(&mut state.staging_samples)
                } else {
                    let suffix = state.staging_samples.split_off(update.staged_rows);
                    std::mem::replace(&mut state.staging_samples, suffix)
                };
                retired_rows.push(retired);
            }
            retired_catalogs.push((
                std::mem::replace(&mut state.l0_parts, update.l0),
                std::mem::replace(&mut state.l1_parts, update.l1),
            ));
        }
        if let (Some(cut), Some(root)) = (&manifest.catalog, next_catalog) {
            cut.acknowledge(&mut self.tablets, manifest.snapshot.manifest_node_lsn);
            self.catalog_root = Some(root);
        } else {
            // Legacy publication needs no journal. V1 conversion will write a complete replacement.
            // Retain post-capture entries in case a caller enables V2 between steps.
            for state in self.tablets.values_mut() {
                state.retain_dirty_definitions_after(manifest.snapshot.manifest_node_lsn);
            }
        }
        self.commit_reclaimed_closed_segments(reclaimed);
        self.wal_tracker = std::mem::take(&mut manifest.tracker);
        self.manifest_seq = manifest.snapshot.manifest_seq;
        self.next_part_id = manifest.snapshot.next_part_id;
        self.sweep_part_pages();
        Ok((retired_rows, retired_catalogs))
    }
}

fn take_part_id(next: &mut u64) -> Result<u64> {
    let id = *next;
    *next = next
        .checked_add(1)
        .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
    Ok(id)
}

fn l1_candidates(
    root: &Path,
    parts: &L1Catalog,
    ids: &[u64],
) -> Result<Vec<(PathBuf, SingleScopePartMeta)>> {
    ids.iter()
        .map(|&id| {
            let part = parts.get(&id).ok_or(ContractError::InvalidArgument(
                "unknown L1 candidate part_id",
            ))?;
            Ok((root.join(l1_part_filename(id)), part.clone()))
        })
        .collect()
}

impl CompactionExecution {
    fn online_kind(&self) -> CompactionKind {
        match self {
            Self::Merged { .. } => CompactionKind::L1Merge,
            Self::HeldSeparate { .. } | Self::HashSplit { .. } => CompactionKind::L1Split,
        }
    }

    fn into_online_outputs(self) -> Vec<(PathBuf, SingleScopePartMeta)> {
        match self {
            Self::Merged { output, .. } => vec![output],
            Self::HashSplit { outputs, .. } => outputs,
            Self::HeldSeparate { .. } => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_tablet_contract::SampleValue;

    #[test]
    fn checkpoint_budget_finishes_the_last_sequence_and_keeps_the_tail() {
        let scope = ScopeId(2);
        let epoch = Epoch(1);
        let series = SeriesId::encode(SlotId(1), 1).unwrap();
        let row = |seq: u64, ordinal: usize| {
            (
                scope,
                TimedSample {
                    series_id: series,
                    timestamp_ms: (seq * 1_000_000 + ordinal as u64) as i64,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.0),
                    origin: OriginSeq::new(epoch, TabletSeq(seq), ordinal as u32),
                },
            )
        };
        let staging = (0..CHECKPOINT_ROWS_PER_TABLET - 1)
            .map(|ordinal| row(1, ordinal))
            .chain([row(2, 0), row(2, 1), row(3, 0), row(4, 0)])
            .collect();
        let mut work = Work {
            id: TabletId(1),
            cut: TabletSeq::ZERO,
            watermark: ReadWatermark::new(epoch, TabletSeq(3)),
            staging,
            l0: Arc::default(),
            l1: Arc::default(),
        };
        let (cut, count, by_scope) = work.checkpoint_prefix();
        assert_eq!(cut, TabletSeq(2));
        assert_eq!(count, CHECKPOINT_ROWS_PER_TABLET + 1);
        assert_eq!(by_scope[&scope].len(), count);
        assert_eq!(by_scope[&scope].last().unwrap().origin.tablet_seq, 2);
        drop(by_scope);

        work.cut = cut;
        let suffix = work.staging.split_off(count);
        work.staging = suffix;
        let (cut, count, by_scope) = work.checkpoint_prefix();
        assert_eq!(cut, TabletSeq(3));
        assert_eq!(count, 1);
        assert_eq!(by_scope[&scope][0].origin.tablet_seq, 3);
        assert_eq!(work.staging.back().unwrap().1.origin.tablet_seq, 4);
    }
}
