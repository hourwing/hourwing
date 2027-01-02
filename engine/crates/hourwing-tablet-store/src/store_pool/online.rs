// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::compaction::{
    derive_base_window_w_iter, execute_l1_compaction_with_writer, is_base_window_part,
    plan_compaction_with_windows, plan_l1_merge_with_windows, resolve_merge_budget,
    split_l0_parts_to_l1_with_writer, MergeTurn, BASE_WINDOW_MS, MAX_TABLET_SCOPE_WINDOWS,
};
use crate::l0_part::MAX_L0_SECTIONS;
use crate::manifest::{
    encode_tablet_fields, publish_encoded_manifest, CatalogPublication, PartOutputs, SyncedParts,
};
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockWriteGuard};
use std::ops::{
    Bound::{Excluded, Unbounded},
    DerefMut,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod activity;
mod label_sched;
#[cfg(test)]
mod w1b_repro_tests;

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
const FOREGROUND_TABLETS_PER_STEP: usize = 2;
// At most the rows in a full generation, even when tablets roll over early.
const LABEL_ROWS_PER_STEP: usize = 65_536;
const LABEL_FILES_PER_STEP: usize = 8;
const FOREGROUND_LABEL_FILES_PER_STEP: usize = 2;
const FOREGROUND_IDENTITY_PLANS_PER_STEP: usize = 2;
const FOREGROUND_IDENTITY_PASS_BYTES: usize = 4 << 20;
const TABLET_PROBES_PER_STEP: usize = 2 * TABLETS_PER_STEP;
const RETRY_TRIM_PER_TABLET: usize = 32;
const RETRY_PAGE_MIN_HOT: usize = 512;
const RETRY_PAGE_KEEP_HOT: usize = 128;
const RETRY_PAGE_TABLETS_PER_STEP: usize = 32;
const TRIM_TABLETS_PER_LOCK: usize = 8;
const MAX_TRIM_BATCHES: usize = 4;

// One batch per full target of touched pages, at most four. Some images
// belong to live readers or time indexes, so never loop until pressure clears.
fn trim_budget(touched: u64, target: u64) -> usize {
    if touched <= target {
        return 0;
    }
    (touched / target.max(1)).min(MAX_TRIM_BATCHES as u64) as usize * TRIM_TABLETS_PER_LOCK
}

// A four-tablet shared scope at 10M rows per 15 seconds can exceed 64 Ki rows
// per tablet during the maintenance cadence, before processing time.
const CHECKPOINT_ROWS_PER_TABLET: usize = 256 * 1024;
const L0_INPUTS_PER_TABLET: usize = 4;
const L1_FILES_PER_TURN: u8 = 6;
// Limit an opportunistic rewrite to a small fraction of a checkpoint.
const SMALL_MERGE_ROWS: u64 = (CHECKPOINT_ROWS_PER_TABLET / 16) as u64;
// Ephemeral L0 checkpoints are split into durable L1 parts shortly after creation; use standard
// fast Zstd negative level (-3) for L0 while preserving `config.zstd_level` for initial L1 parts
// and upgrading background L1+ merge/split compaction to at least level 3 for tighter disk density.
const L0_FAST_ZSTD_LEVEL: i32 = -3;
const L1_MERGE_MIN_ZSTD_LEVEL: i32 = 3;
const WAL_RECLAIMS_PER_STEP: usize = 32;
// Base window for `ScopeTierClassifier` p95 history (Spec §5.2: 2 hours).
const TIER_WINDOW_MS: i64 = 2 * 3_600_000;
const MAX_TRACKED_TABLET_SCOPES: usize = 4096;

struct TabletScopeWindows {
    buckets: BTreeMap<i64, u64>,
    last_used: u64,
}

impl TabletScopeWindows {
    fn new(last_used: u64) -> Self {
        Self {
            buckets: BTreeMap::new(),
            last_used,
        }
    }

    fn observe(&mut self, meta: &SingleScopePartMeta) {
        if !is_base_window_part(meta) {
            return;
        }
        let series = meta.series_bitmap.len().max(1);
        let bucket = meta.time_window.min_ts.div_euclid(BASE_WINDOW_MS);
        if let Some(entry) = self.buckets.get_mut(&bucket) {
            *entry = (*entry).max(series);
            return;
        }
        if self.buckets.len() >= MAX_TABLET_SCOPE_WINDOWS {
            if self
                .buckets
                .first_key_value()
                .is_some_and(|(&oldest, _)| bucket < oldest)
            {
                return;
            }
            self.buckets.pop_first();
        }
        self.buckets.insert(bucket, series);
    }

    fn mean(&self) -> Option<u64> {
        if self.buckets.is_empty() {
            return None;
        }
        let sum: u128 = self.buckets.values().map(|&v| u128::from(v)).sum();
        Some(sum.div_ceil(self.buckets.len() as u128).max(1) as u64)
    }
}

#[derive(Default)]
struct ScopeWindowTracker {
    entries: BTreeMap<(TabletId, ScopeId), TabletScopeWindows>,
    lru: BTreeMap<u64, (TabletId, ScopeId)>,
    next_tick: u64,
    max_entries: Option<usize>,
}

impl ScopeWindowTracker {
    fn limit(&self) -> usize {
        self.max_entries.unwrap_or(MAX_TRACKED_TABLET_SCOPES)
    }

    #[cfg(test)]
    fn set_limit(&mut self, limit: usize) {
        self.max_entries = Some(limit);
        while self.entries.len() > limit {
            let Some((_, oldest_key)) = self.lru.pop_first() else {
                break;
            };
            self.entries.remove(&oldest_key);
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn observe(&mut self, tablet: TabletId, meta: &SingleScopePartMeta) {
        if !is_base_window_part(meta) {
            return;
        }
        let limit = self.limit();
        if limit == 0 {
            return;
        }
        let key = (tablet, meta.scope_id);
        let tick = self.next_tick;
        self.next_tick = self.next_tick.wrapping_add(1);
        if let Some(entry) = self.entries.get_mut(&key) {
            self.lru.remove(&entry.last_used);
            entry.last_used = tick;
            entry.observe(meta);
            self.lru.insert(tick, key);
            return;
        }
        while self.entries.len() >= limit {
            let Some((_, oldest_key)) = self.lru.pop_first() else {
                break;
            };
            self.entries.remove(&oldest_key);
        }
        let mut entry = TabletScopeWindows::new(tick);
        entry.observe(meta);
        self.entries.insert(key, entry);
        self.lru.insert(tick, key);
    }

    fn mean(&self, tablet: TabletId, scope: ScopeId) -> Option<u64> {
        self.entries
            .get(&(tablet, scope))
            .and_then(TabletScopeWindows::mean)
    }

    fn retain_tablets(&mut self, tablets: &BTreeMap<TabletId, DiskTabletState>) {
        self.entries.retain(|&(id, _), entry| {
            let keep = tablets.contains_key(&id);
            if !keep {
                self.lru.remove(&entry.last_used);
            }
            keep
        });
    }

    fn prune_absent_scopes(&mut self, tablet: TabletId, l0: &L0Catalog, l1: &L1Catalog) {
        let start = (tablet, ScopeId(0));
        let end = (tablet, ScopeId(u32::MAX));
        let tracked: Vec<ScopeId> = self
            .entries
            .range(start..=end)
            .map(|(&(_, scope), _)| scope)
            .collect();
        if tracked.is_empty() {
            return;
        }
        let mut live = BTreeSet::new();
        for part in l1.values() {
            live.insert(part.scope_id);
        }
        for part in l0.values() {
            for sec in &part.sections {
                live.insert(sec.scope_id);
            }
        }
        for scope in tracked {
            if !live.contains(&scope) {
                if let Some(removed) = self.entries.remove(&(tablet, scope)) {
                    self.lru.remove(&removed.last_used);
                }
            }
        }
    }
}

#[derive(Default)]
struct ScopeTierTracker {
    latest: BTreeMap<ScopeId, u64>,
    bucket: Option<i64>,
    peaks: BTreeMap<ScopeId, u64>,
    tracked: BTreeSet<ScopeId>,
}

impl ScopeTierTracker {
    fn record(&mut self, by_scope: &BTreeMap<u32, u64>) {
        self.latest.clear();
        for (&scope, &count) in by_scope {
            if count > 0 {
                self.latest.insert(ScopeId(scope), count);
            }
        }
    }

    fn flush(&mut self, now_unix_ms: i64, classifier: &mut ScopeTierClassifier) {
        if self.latest.is_empty() && self.peaks.is_empty() && self.tracked.is_empty() {
            return;
        }
        let bucket = now_unix_ms.div_euclid(TIER_WINDOW_MS);
        if self.bucket.is_some_and(|prev| bucket > prev) {
            let finished = std::mem::take(&mut self.peaks);
            for (&scope, &peak) in &finished {
                classifier.observe_window(scope, peak);
            }
            for &scope in &self.tracked {
                if !finished.contains_key(&scope) {
                    classifier.observe_window(scope, 0);
                }
            }
            self.tracked.retain(|scope| {
                finished.contains_key(scope)
                    || classifier.tier_of(*scope) != ScopeTier::Small
                    || classifier.p95_active_series(*scope).is_some_and(|p| p > 0)
            });
        }
        self.bucket = Some(self.bucket.map_or(bucket, |prev| prev.max(bucket)));
        for (&scope, &count) in &self.latest {
            if self.tracked.len() < MAX_TRACKED_TABLET_SCOPES {
                self.tracked.insert(scope);
            }
            let entry = self.peaks.entry(scope).or_insert(0);
            if count > *entry {
                *entry = count;
                // In-progress windows may upgrade immediately, but downgrades
                // wait for completed 2-hour windows so fresh buckets never flap.
                let floor = classifier.p95_active_series(scope).unwrap_or(0);
                classifier.update_from_p95(scope, count.max(floor));
            }
        }
    }
}

#[inline]
fn l1_merge_zstd_level(configured: i32) -> i32 {
    if configured > 0 {
        configured.max(L1_MERGE_MIN_ZSTD_LEVEL)
    } else {
        configured
    }
}

/// Foreground scheduling hint passed by the serving runtime to
/// [`OnlineMaintenance::step_with_mode`]. Affects pacing, batch size, and
/// deferrable heavy compaction only — never alters durability, WAL, or format semantics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MaintenanceMode {
    /// True when foreground bulk writes arrived recently (e.g. `< 500 ms`).
    pub foreground_busy: bool,
    /// True when WAL segments (`>= 24`) or staging weight (`>= target / 16`)
    /// require full-speed draining regardless of foreground write activity.
    pub urgent_drain: bool,
}

impl MaintenanceMode {
    #[inline]
    pub const fn defer_heavy_work(self) -> bool {
        self.foreground_busy && !self.urgent_drain
    }
}

/// Controls how [`OnlineMaintenance::trim_clean_pages_with_policy`] budgets
/// `PageKind::Allocator` versus other scratch mappings (`Directory`, `Label`, etc.).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageTrimPolicy {
    /// When `true` (active write window), `PageKind::Allocator` enjoys an
    /// independent hot-write budget (`label_cache_bytes / 2`, capped at 64 MiB)
    /// while non-allocator kinds stay capped at `label_cache_bytes / 4`.
    /// When `false` (write-idle), cold/retired `Allocator` mappings (and
    /// `Directory` / `Label` mappings when `query_active == false`) idle for at
    /// least `idle_grace` are proactively unpinned toward zero.
    pub write_active: bool,
    /// When `true` (recent PromQL/storage reads), skip idle-draining `Directory`
    /// and `Label` pages unless they exceed their active pressure cap, so warm
    /// read workloads never thrash their active query working set.
    pub query_active: bool,
    /// Minimum time since last pin before an idle mapping is unpinned when
    /// `write_active == false`. Ignored when `write_active == true`.
    pub idle_grace: Duration,
}

impl PageTrimPolicy {
    pub const fn active_write() -> Self {
        Self {
            write_active: true,
            query_active: false,
            idle_grace: Duration::ZERO,
        }
    }

    pub const fn idle_after(idle_grace: Duration) -> Self {
        Self {
            write_active: false,
            query_active: false,
            idle_grace,
        }
    }
}

impl Default for PageTrimPolicy {
    fn default() -> Self {
        Self::idle_after(Duration::ZERO)
    }
}

/// Per-step measurements. A step may publish one manifest for several tablet updates.
#[derive(Default)]
pub struct OnlineMaintenanceStep {
    pub busy: bool,
    /// Cheap fence and staging inspections, including skipped tablets.
    pub tablet_probes: usize,
    /// Eligible tablets captured for maintenance, excluding metadata-only probes.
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

/// Process-wide counters for `OnlineMaintenance::trim_clean_pages*`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PageTrimStats {
    pub calls: u64,
    pub stopped_exclusive_waiting: u64,
    pub lock_busy: u64,
    pub skipped_maintenance: u64,
    pub tablets_visited: u64,
    pub shared_directory_skipped: u64,
    pub shared_allocator_skipped: u64,
    pub candidates_collected: u64,
    pub unpin_attempted: u64,
    pub unpin_succeeded: u64,
    pub early_exit_below_target: u64,
}

static TRIM_CALLS: AtomicU64 = AtomicU64::new(0);
static TRIM_STOPPED_EXCLUSIVE: AtomicU64 = AtomicU64::new(0);
static TRIM_LOCK_BUSY: AtomicU64 = AtomicU64::new(0);
static TRIM_SKIPPED_MAINT: AtomicU64 = AtomicU64::new(0);
static TRIM_TABLETS_VISITED: AtomicU64 = AtomicU64::new(0);
static TRIM_SHARED_DIR_SKIPPED: AtomicU64 = AtomicU64::new(0);
static TRIM_SHARED_ALLOC_SKIPPED: AtomicU64 = AtomicU64::new(0);
static TRIM_CANDIDATES: AtomicU64 = AtomicU64::new(0);
static TRIM_UNPIN_ATTEMPTED: AtomicU64 = AtomicU64::new(0);
static TRIM_UNPIN_SUCCEEDED: AtomicU64 = AtomicU64::new(0);
static TRIM_EARLY_EXIT: AtomicU64 = AtomicU64::new(0);

/// Snapshot of process-wide page-trim scheduling and unpin counters.
pub fn page_trim_stats() -> PageTrimStats {
    PageTrimStats {
        calls: TRIM_CALLS.load(Ordering::Relaxed),
        stopped_exclusive_waiting: TRIM_STOPPED_EXCLUSIVE.load(Ordering::Relaxed),
        lock_busy: TRIM_LOCK_BUSY.load(Ordering::Relaxed),
        skipped_maintenance: TRIM_SKIPPED_MAINT.load(Ordering::Relaxed),
        tablets_visited: TRIM_TABLETS_VISITED.load(Ordering::Relaxed),
        shared_directory_skipped: TRIM_SHARED_DIR_SKIPPED.load(Ordering::Relaxed),
        shared_allocator_skipped: TRIM_SHARED_ALLOC_SKIPPED.load(Ordering::Relaxed),
        candidates_collected: TRIM_CANDIDATES.load(Ordering::Relaxed),
        unpin_attempted: TRIM_UNPIN_ATTEMPTED.load(Ordering::Relaxed),
        unpin_succeeded: TRIM_UNPIN_SUCCEEDED.load(Ordering::Relaxed),
        early_exit_below_target: TRIM_EARLY_EXIT.load(Ordering::Relaxed),
    }
}

/// Round-robin state for one maintenance worker per node.
#[derive(Default)]
pub struct OnlineMaintenance {
    after: Option<TabletId>,
    resident_index_limit: Option<usize>,
    replica_activity: Option<activity::Activity>,
    bounds: bounds::Pager,
    identity_cursor: Option<TabletId>,
    trim_cursor: Option<TabletId>,
    identity_failure: Option<Instant>,
    label_after: Option<TabletId>,
    label_failure: Option<Instant>,
    retry_after: Option<TabletId>,
    retry_failure: Option<Instant>,
    last_wal_scan: Option<u64>,
    clean_catalogs: BTreeMap<TabletId, CatalogVersion>,
    merge_turns: BTreeMap<TabletId, MergeTurns>,
    scope_windows: ScopeWindowTracker,
    seeded_tablets: BTreeSet<TabletId>,
    scope_tiers: ScopeTierTracker,
}

// Prefer compacting smaller tails while each visit is still producing
// a fresh L0. The allowance is for input rows. Histograms and encoders
// can use additional memory. A full, blocked or idle batch retains the
// ordinary planner.
fn regular_merge_turn(config: &TabletPoolConfig, batching: bool) -> MergeTurn {
    let Some(bytes) = config.label_cache_bytes.filter(|_| batching) else {
        return MergeTurn::Normal;
    };
    let rows = (bytes / 8 / std::mem::size_of::<TimedSample>()) as u64;
    MergeTurn::Writing(rows.clamp(SMALL_MERGE_ROWS, CHECKPOINT_ROWS_PER_TABLET as u64))
}

struct MergeTurns {
    new_files: u8,
    // Recheck a cost-limited catalog before a split or fold can
    // interleave a new time window with its earlier candidates.
    revisit: Option<DeferredMerges>,
    after_scope: Option<ScopeId>,
    // Small merges must not steer regular turns away from large runs.
    after_small_scope: Option<ScopeId>,
}

// A checkpoint can add a direct L1 even after a successful merge.
// Freeze the affected L0 prefix and give each scope at most one turn.
// Bound both the memory and the delay before returning to the L0 queue.
#[derive(Default)]
struct DeferredMerges {
    last_l0: Option<u64>,
    served: [Option<ScopeId>; L0_INPUTS_PER_TABLET - 1],
}

impl DeferredMerges {
    fn advance(mut self, scope: ScopeId, last: u64) -> Option<Self> {
        *self.served.iter_mut().find(|slot| slot.is_none())? = Some(scope);
        self.last_l0 = Some(last);
        Some(self)
    }
}

enum CompactionKind {
    L0Split,
    FoldL0,
    L1Merge,
    L1Split,
}

type L0Catalog = Arc<BTreeMap<u64, L0PartMeta>>;
type L1Catalog = Arc<BTreeMap<u64, SingleScopePartMeta>>;
type ScopeRows = BTreeMap<ScopeId, L0ScopeInput>;

// A large, fully visible, single-scope checkpoint already has the shape
// of an L1 part. Wide windows still need the regular time-splitting pass.
fn prepare_single_l1(
    by_scope: &mut ScopeRows,
    watermark: ReadWatermark,
    classifier: &ScopeTierClassifier,
    max_part_span_ms: Option<i64>,
    remaining_l0: &BTreeMap<u64, L0PartMeta>,
) -> bool {
    if by_scope.len() != 1 {
        return false;
    }
    let (&scope, input) = by_scope.iter_mut().next().expect("one scope");
    let rows = &mut input.samples;
    let exemplars = &input.exemplars;
    if rows.is_empty()
        || rows.len() as u64 <= SMALL_MERGE_ROWS
        || rows.len() > CHECKPOINT_ROWS_PER_TABLET
    {
        return false;
    }
    let policy = classifier.policy_for_scope(scope);
    if rows.len() as u64 > policy.samples_max {
        return false;
    }
    let max_span = max_part_span_ms
        .unwrap_or(i64::MAX)
        .min(policy.t_max_ms)
        .max(1);
    let mut earliest = i64::MAX;
    let mut latest = i64::MIN;
    let mut min_origin = rows[0].origin;
    let mut max_origin = min_origin;
    for row in rows.iter() {
        if !row.origin.is_visible_at(watermark) {
            return false;
        }
        earliest = earliest.min(row.timestamp_ms);
        latest = latest.max(row.timestamp_ms);
        if !remaining_l0.is_empty() {
            min_origin = min_origin.min(row.origin);
            max_origin = max_origin.max(row.origin);
        }
    }
    for ex in exemplars {
        if !ex.origin.is_visible_at(watermark) {
            return false;
        }
        earliest = earliest.min(ex.timestamp_ms);
        latest = latest.max(ex.timestamp_ms);
        if !remaining_l0.is_empty() {
            min_origin = min_origin.min(ex.origin);
            max_origin = max_origin.max(ex.origin);
        }
    }
    if latest.saturating_sub(earliest) >= max_span {
        return false;
    }
    // Readers visit L1 before L0. An earlier WAL frame can leave a future
    // origin in L0 even after its replay marker has been retired. Only check
    // surviving sections, and probe IDs only for overlapping origin/time ranges.
    for section in remaining_l0
        .values()
        .filter_map(|part| part.section_for_scope(scope))
    {
        let time = section.section_time_range;
        if max_origin < section.min_origin
            || min_origin > section.max_origin
            || latest < time.min_ts
            || earliest > time.max_ts
        {
            continue;
        }
        if !exemplars.is_empty() && section.exemplar_count > 0 {
            return false;
        }
        if rows.iter().any(|row| {
            section.min_origin <= row.origin
                && row.origin <= section.max_origin
                && time.min_ts <= row.timestamp_ms
                && row.timestamp_ms <= time.max_ts
                && section.series_bitmap.contains(row.series_id)
        }) {
            return false;
        }
    }
    if rows.len() as u64 <= policy.s_max {
        return true;
    }
    // Repeated samples can fit even if the row count exceeds the series cap.
    // Both part encoders consume this same order, including exact ties.
    crate::codec::sort_sample_rows(rows, |row| (row.series_id, row.timestamp_ms, row.origin));
    rows.chunk_by(|left, right| left.series_id == right.series_id)
        .count() as u64
        <= policy.s_max
}

/// Move whole scopes into successive parts without copying sample buffers.
/// The usual single-part checkpoint reuses the original map.
fn l0_scope_groups(mut rows: ScopeRows, limit: usize) -> impl Iterator<Item = ScopeRows> {
    assert!((1..=MAX_L0_SECTIONS).contains(&limit));
    std::iter::from_fn(move || {
        if rows.is_empty() {
            return None;
        }
        if rows.len() <= limit {
            return Some(std::mem::take(&mut rows));
        }
        let boundary = *rows.keys().nth(limit).expect("more than limit scopes");
        let rest = rows.split_off(&boundary);
        Some(std::mem::replace(&mut rows, rest))
    })
}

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
    durable: TabletSeq,
    watermark: ReadWatermark,
    replay_frames: Option<ReplayFrames>,
    staging: StagingRows,
    staging_exemplars: Arc<Vec<(ScopeId, TimedExemplar)>>,
    l0: L0Catalog,
    l1: L1Catalog,
}

struct Update {
    id: TabletId,
    expired: bool,
    cut: TabletSeq,
    staged_rows: usize,
    staged_exemplars: usize,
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
    /// Only supply a count when it covers the whole local working set.
    /// A primary-only count must never size a node with secondary tablets.
    /// Use the same 16 MiB floor as identity paging and 128 bytes of
    /// scheduling allowance per active identity across both directions.
    /// This can only lower cache targets, never expand a configured cap.
    pub fn set_local_active_series(&mut self, active: u64) {
        self.replica_activity = None;
        self.set_resident_limit(active);
    }

    /// Account for secondary writes in the checkpoint worker. An exact
    /// primary total is a lower bound while the local sketch warms up.
    pub fn track_replica_activity(&mut self, primary: u64) {
        self.replica_activity
            .get_or_insert_with(Default::default)
            .primary_floor = primary;
    }

    /// Supply the node's current active series per scope for [`ScopeTierClassifier`]
    /// updates on 2-hour window rollovers and live upgrades (Spec §5.2).
    pub fn observe_active_scopes(&mut self, by_scope: &BTreeMap<u32, u64>) {
        self.scope_tiers.record(by_scope);
    }

    fn seed_scope_windows(&mut self, tablet: TabletId, l1: &L1Catalog) {
        if !self.seeded_tablets.insert(tablet) {
            return;
        }
        for meta in l1.values() {
            self.record_scope_window(tablet, meta);
        }
    }

    #[cfg(test)]
    fn set_max_tracked_tablet_scopes(&mut self, limit: usize) {
        self.scope_windows.set_limit(limit);
    }

    fn record_scope_window(&mut self, tablet: TabletId, meta: &SingleScopePartMeta) {
        self.scope_windows.observe(tablet, meta);
    }

    fn tablet_window_w(&self, tablet: TabletId, scope: ScopeId) -> Option<u64> {
        self.scope_windows.mean(tablet, scope)
    }

    /// Shared scheduling constants for resident index sizing (used by both
    /// online residency tuning and cold-reopen rollover alignment).
    pub(super) const RESIDENT_INDEX_FLOOR_BYTES: usize = 16 << 20;
    pub(super) const RESIDENT_BYTES_PER_ACTIVE_SERIES: usize = 128;

    fn set_resident_limit(&mut self, active: u64) {
        let n = usize::try_from(active).unwrap_or(usize::MAX);
        self.resident_index_limit = Some(
            n.saturating_mul(Self::RESIDENT_BYTES_PER_ACTIVE_SERIES)
                .max(Self::RESIDENT_INDEX_FLOOR_BYTES),
        );
    }

    // This copy is used only to schedule online paging. Keep the original
    // budgets for writes, replay, compaction and scratch failure admission.
    fn residency(&self, mut config: TabletPoolConfig) -> TabletPoolConfig {
        if let Some(limit) = self.resident_index_limit {
            config.label_cache_bytes = config.label_cache_bytes.map(|bytes| bytes.min(limit));
        }
        config
    }

    #[cfg(test)]
    fn visits<'a>(
        &mut self,
        tablets: &'a BTreeMap<TabletId, DiskTabletState>,
    ) -> (usize, impl Iterator<Item = (TabletId, &'a DiskTabletState)>) {
        self.visits_with_limit(tablets, TABLETS_PER_STEP)
    }

    // Guarantee half the visits in ring order for retention, compaction and
    // retry expiry. Use spare slots for committed staging within a bounded
    // lookahead. No catalog or staging snapshots until the selection is final.
    fn visits_with_limit<'a>(
        &mut self,
        tablets: &'a BTreeMap<TabletId, DiskTabletState>,
        tablets_limit: usize,
    ) -> (usize, impl Iterator<Item = (TabletId, &'a DiskTabletState)>) {
        let tablets_limit = tablets_limit.max(1);
        let start = self.after.map_or(Unbounded, Excluded);
        let mut probes = 0;
        let mut last = self.after;
        let mut candidates = Vec::with_capacity(TABLET_PROBES_PER_STEP);
        let mut spare = tablets_limit;
        let ring_guaranteed = (tablets_limit / 2).max(1);
        for (&id, state) in tablets
            .range((start, Unbounded))
            .chain(tablets.range(..=self.after.unwrap_or(TabletId::INVALID)))
            .take(TABLET_PROBES_PER_STEP)
        {
            probes += 1;
            last = Some(id);
            let fence = &state.fence;
            if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary)
                || fence.fenced_epoch != fence.installed_epoch
            {
                continue;
            }
            // Scheduling hint only. checkpoint_prefix still validates replay
            // frames and cuts only at committed sequence boundaries.
            let dirty = fence.committed_seq > fence.checkpoint_cut_seq
                && (!state.staging_samples.is_empty() || !state.staging_exemplars.is_empty());
            let priority = candidates.len() < ring_guaranteed || dirty;
            candidates.push((id, state, priority));
            if priority {
                spare -= 1;
                if spare == 0 {
                    break;
                }
            }
        }

        // Fill unused slots in order. Never advance past a deferred tablet,
        // even if a later hot tablet wins a slot on every pass.
        let mut deferred = false;
        candidates.retain(|&(id, _, priority)| {
            if !priority {
                if spare == 0 {
                    deferred = true;
                    return false;
                }
                spare -= 1;
            }
            if !deferred {
                self.after = Some(id);
            }
            true
        });
        if !deferred {
            self.after = last;
        }
        (
            probes,
            candidates.into_iter().map(|(id, state, _)| (id, state)),
        )
    }

    /// Release clean read views in small batches between checkpoints. A busy
    /// pool, pinned snapshot or failed remap can always wait for another pass.
    pub fn trim_clean_pages<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(&mut self, shared_pool: &L) {
        self.trim_clean_pages_while(shared_pool, || true);
    }

    /// Snapshot of process-wide page-trim scheduling and unpin counters.
    pub fn page_trim_stats() -> PageTrimStats {
        page_trim_stats()
    }

    /// Check for higher-priority work outside the lock before each small batch.
    pub fn trim_clean_pages_while<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        allowed: impl FnMut() -> bool,
    ) {
        self.trim_clean_pages_with_policy(shared_pool, PageTrimPolicy::default(), allowed);
    }

    /// Scoped trim pass separating hot-write `PageKind::Allocator` residency
    /// (`label_cache_bytes / 2`) from `Directory` / `Label` (`label_cache_bytes / 4`),
    /// and proactively draining idle mappings when `policy.write_active == false`.
    pub fn trim_clean_pages_with_policy<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        policy: PageTrimPolicy,
        mut allowed: impl FnMut() -> bool,
    ) {
        use hourwing_faultfs::{PageFile, PageKind};

        TRIM_CALLS.fetch_add(1, Ordering::Relaxed);
        let mut remaining = MAX_TRIM_BATCHES * TRIM_TABLETS_PER_LOCK;
        while remaining > 0 {
            if !allowed() {
                TRIM_STOPPED_EXCLUSIVE.fetch_add(1, Ordering::Relaxed);
                return;
            }
            let Some(mut pool) = shared_pool.try_lock_exclusive() else {
                TRIM_LOCK_BUSY.fetch_add(1, Ordering::Relaxed);
                return;
            };
            if pool.online_maintenance || pool.is_poisoned() {
                TRIM_SKIPPED_MAINT.fetch_add(1, Ordering::Relaxed);
                return;
            }
            let Some(bytes) = pool.config.label_cache_bytes else {
                return;
            };
            let other_target = (bytes / 4) as u64;
            let alloc_target = ((bytes / 2) as u64).min(64 << 20);
            let other_touched = PageFile::touched_bytes_excluding(PageKind::Allocator);
            let alloc_touched = PageFile::touched_bytes_by_kind(PageKind::Allocator);

            let (scope, budget_tablets) = if policy.write_active {
                let include_other = other_touched > other_target;
                let include_allocator = alloc_touched > alloc_target;
                let b_other = trim_budget(other_touched, other_target);
                let b_alloc = trim_budget(alloc_touched, alloc_target);
                (
                    identity::TrimScope {
                        include_other,
                        include_allocator,
                        min_idle: None,
                        drain_all_runs: false,
                    },
                    b_other.max(b_alloc),
                )
            } else {
                let dir_or_label_touched = PageFile::touched_bytes_by_kind(PageKind::Directory)
                    .saturating_add(PageFile::touched_bytes_by_kind(PageKind::Label));
                let pressure_other = other_touched > other_target;
                let pressure_alloc = alloc_touched > alloc_target;
                let include_other =
                    pressure_other || (!policy.query_active && dir_or_label_touched > 0);
                let include_allocator = pressure_alloc || alloc_touched > 0;
                if !include_other && !include_allocator {
                    return;
                }
                let min_idle = if pressure_other || pressure_alloc {
                    None
                } else {
                    Some(policy.idle_grace)
                };
                let budget = if pressure_other || pressure_alloc {
                    trim_budget(other_touched, other_target)
                        .max(trim_budget(alloc_touched, alloc_target))
                } else {
                    MAX_TRIM_BATCHES * TRIM_TABLETS_PER_LOCK
                };
                (
                    identity::TrimScope {
                        include_other,
                        include_allocator,
                        min_idle,
                        drain_all_runs: min_idle.is_some(),
                    },
                    budget,
                )
            };

            // Never expand a turn or revisit a small, unchanged pool.
            remaining = remaining.min(pool.tablets.len()).min(budget_tablets);
            if remaining == 0 {
                return;
            }
            let take = remaining.min(TRIM_TABLETS_PER_LOCK);
            let (candidates, counts) =
                pool.trim_identity_pages_with_scope(&mut self.trim_cursor, take, scope);
            drop(pool);
            TRIM_TABLETS_VISITED.fetch_add(counts.tablets_visited, Ordering::Relaxed);
            TRIM_SHARED_DIR_SKIPPED.fetch_add(counts.shared_directory_skipped, Ordering::Relaxed);
            TRIM_SHARED_ALLOC_SKIPPED.fetch_add(counts.shared_allocator_skipped, Ordering::Relaxed);
            TRIM_CANDIDATES.fetch_add(candidates.len() as u64, Ordering::Relaxed);
            remaining -= take;
            for mut image in candidates {
                let kind = image.kind();
                let below = if policy.write_active {
                    if kind == PageKind::Allocator {
                        PageFile::touched_bytes_by_kind(PageKind::Allocator)
                            <= alloc_target.saturating_sub(alloc_target / 4)
                    } else {
                        PageFile::touched_bytes_excluding(PageKind::Allocator)
                            <= other_target.saturating_sub(other_target / 4)
                    }
                } else if policy.query_active && kind != PageKind::Allocator {
                    PageFile::touched_bytes_excluding(PageKind::Allocator)
                        <= other_target.saturating_sub(other_target / 4)
                } else {
                    false
                };
                if below {
                    TRIM_EARLY_EXIT.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                TRIM_UNPIN_ATTEMPTED.fetch_add(1, Ordering::Relaxed);
                if image.unpin() {
                    TRIM_UNPIN_SUCCEEDED.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Build and publish outside the storage lock. While a manifest is in flight, ordinary
    /// appends and commits can continue past its captured node LSN. Recovery replays that suffix.
    /// Catalog and role changes are serialized with this step by the pool.
    pub fn step<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
    ) -> Result<OnlineMaintenanceStep> {
        self.step_with_mode(shared_pool, MaintenanceMode::default(), || {})
    }

    /// A serving node may yield briefly to foreground WAL traffic before
    /// preparing index pages, encoding parts, and syncing each immutable
    /// part, catalog pack and manifest publication barrier.
    /// The callback shares one wait budget across the pass. The atomic
    /// replacement itself runs without a pause between rename and sync.
    /// The callback runs only outside pool, writer and filesystem locks.
    pub fn step_with_pacing<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        before_sync: impl FnMut(),
    ) -> Result<OnlineMaintenanceStep> {
        self.step_with_mode(shared_pool, MaintenanceMode::default(), before_sync)
    }

    /// Foreground-aware variant of [`Self::step_with_pacing`] (SILK-style
    /// maintenance gating). Defers heavy Zstd-3 compaction, shrinks paging
    /// steps, and yields between tablets and before manifest publication when
    /// `mode.defer_heavy_work()` is true; immediately resumes full speed when
    /// idle or when `mode.urgent_drain` is set.
    pub fn step_with_mode<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        mode: MaintenanceMode,
        mut before_sync: impl FnMut(),
    ) -> Result<OnlineMaintenanceStep> {
        let now_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        self.step_with_l0_limit_and_mode(
            shared_pool,
            now_unix_ms,
            MAX_L0_SECTIONS,
            mode,
            &mut before_sync,
        )
    }

    /// Deterministic wall-clock variant of [`Self::step`] for retention tests.
    pub fn step_at_wall_ms<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        now_unix_ms: i64,
    ) -> Result<OnlineMaintenanceStep> {
        self.step_with_l0_limit_and_mode(
            shared_pool,
            now_unix_ms,
            MAX_L0_SECTIONS,
            MaintenanceMode::default(),
            &mut || {},
        )
    }

    #[cfg(test)]
    fn step_with_l0_limit<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        now_unix_ms: i64,
        section_limit: usize,
        before_sync: &mut dyn FnMut(),
    ) -> Result<OnlineMaintenanceStep> {
        self.step_with_l0_limit_and_mode(
            shared_pool,
            now_unix_ms,
            section_limit,
            MaintenanceMode::default(),
            before_sync,
        )
    }

    fn step_with_l0_limit_and_mode<F: Fs, C: Clock, L: SharedPoolLock<F, C>>(
        &mut self,
        shared_pool: &L,
        now_unix_ms: i64,
        section_limit: usize,
        mode: MaintenanceMode,
        before_sync: &mut dyn FnMut(),
    ) -> Result<OnlineMaintenanceStep> {
        let defer_heavy = mode.defer_heavy_work();
        let tablets_limit = if defer_heavy {
            FOREGROUND_TABLETS_PER_STEP
        } else {
            TABLETS_PER_STEP
        };
        let mut stats = OnlineMaintenanceStep::default();
        if let Some(activity) = &self.replica_activity {
            self.set_resident_limit(activity.estimate(now_unix_ms));
        }
        let split_windows;
        let (
            mut guard,
            fs,
            root,
            part_pins,
            mut config,
            residency,
            classifier,
            mut next_part_id,
            visited_ids,
            mut work,
            pages,
            label_pages,
            retry_pages,
            mut scan,
            deferred_work_snapshot,
        ) = {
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
            let (probes, visits) = self.visits_with_limit(&pool.tablets, tablets_limit);
            stats.tablet_probes = probes;
            let visited_ids: Vec<TabletId> = visits.map(|(id, _)| id).collect();
            stats.tablets_examined = visited_ids.len();
            // Reuse the bounded round-robin visit even when no checkpoint is due.
            // Leave unpublished WAL stages and uncommitted RF tails alone.
            let now = pool.clock.now_millis();
            for &id in &visited_ids {
                if pool.pending_tablets.contains_key(&id) {
                    continue;
                }
                if let Some(state) = pool.tablets.get_mut(&id) {
                    if state.fence.durable_seq != state.fence.committed_seq {
                        continue;
                    }
                    if let Some(ledger) = Arc::get_mut(&mut state.retry_ledger) {
                        ledger.trim_expired_if_unique(now, RETRY_TRIM_PER_TABLET);
                    }
                }
            }
            let fs = pool.fs.clone();
            let root = pool.root.clone();
            let part_pins = Arc::clone(&pool.part_pins);
            let config = pool.config;
            self.scope_tiers
                .flush(now_unix_ms, pool.tier_classifier_mut());
            if self.scope_windows.len() >= self.scope_windows.limit() {
                self.scope_windows.retain_tablets(&pool.tablets);
                let tablets = &pool.tablets;
                self.seeded_tablets.retain(|id| tablets.contains_key(id));
            }
            let classifier = pool.tier_classifier.clone();
            let next_part_id = pool.next_part_id;
            // A handoff or a retention cut can remove the backlog even
            // when no local identities remain eligible for a seal.
            if pool.identity_paused() {
                pool.update_identity_pressure(false);
            }
            let residency = self.residency(config);
            let identity_high_water = residency
                .label_cache_bytes
                .map(identity::high_watermark)
                .unwrap_or(usize::MAX);
            let identity_urgent = !defer_heavy
                || pool.identity_paused()
                || pool.identity_unpaged_bytes() >= identity_high_water.saturating_mul(3) / 4;
            let pages = if self
                .identity_failure
                .is_some_and(|at| at.elapsed() < Duration::from_secs(30))
                || !identity_urgent
            {
                Vec::new()
            } else if defer_heavy {
                pool.plan_identity_pages_with_limits(
                    &mut self.identity_cursor,
                    &residency,
                    FOREGROUND_IDENTITY_PLANS_PER_STEP,
                    FOREGROUND_IDENTITY_PASS_BYTES,
                )
            } else {
                pool.plan_identity_pages_for(&mut self.identity_cursor, &residency)
            };
            // Pin just the first immutable source per visited tablet. A
            // directory snapshot here would force copy-on-write on insert.
            let mut label_pages = std::collections::VecDeque::new();
            if self
                .label_failure
                .is_none_or(|at| at.elapsed() >= Duration::from_secs(30))
            {
                let after = self.label_after.unwrap_or(TabletId::INVALID);
                let label_share = residency
                    .label_cache_bytes
                    .map(|bytes| bytes / pool.tablets.len().max(1));
                let next = visited_ids
                    .iter()
                    .copied()
                    .filter(|&id| id > after)
                    .chain(visited_ids.iter().copied().filter(|&id| id <= after));
                for id in next {
                    let directory = &pool.tablets[&id].directory;
                    if self.resident_index_limit.is_some() {
                        if let Some(share) = label_share {
                            directory.tune_label_generation_for_tablet(share, id);
                        }
                    }
                    if let Some(plan) = directory.label_page_plan() {
                        if !defer_heavy
                            || identity_urgent
                            || plan.cost().wait_age_ms >= label_sched::STARVATION_WAIT_MS
                        {
                            label_pages.push_back((id, plan));
                        }
                    }
                }
            }
            // Spill cold RetryLedger prefixes into one shared anonymous scratch
            // PageFile per turn to keep resident RAM flat across the 10m TTL window.
            let mut retry_pages = hourwing_tablet_contract::RetryLedgerPageBatch::new();
            if !defer_heavy
                && self
                    .retry_failure
                    .is_none_or(|at| at.elapsed() >= Duration::from_secs(30))
            {
                let start = self.retry_after.map_or(Unbounded, Excluded);
                let tablet_ids: Vec<TabletId> = pool
                    .tablets
                    .range((start, Unbounded))
                    .chain(
                        pool.tablets
                            .range(..=self.retry_after.unwrap_or(TabletId::INVALID)),
                    )
                    .take(RETRY_PAGE_TABLETS_PER_STEP)
                    .map(|(&id, _)| id)
                    .collect();
                for id in tablet_ids {
                    self.retry_after = Some(id);
                    if pool.pending_tablets.contains_key(&id) {
                        continue;
                    }
                    if let Some(state) = pool.tablets.get_mut(&id) {
                        if let Some(ledger) = Arc::get_mut(&mut state.retry_ledger) {
                            ledger.flush_if_unique();
                        }
                        if let Some(plan) = state
                            .retry_ledger
                            .page_plan(RETRY_PAGE_MIN_HOT, RETRY_PAGE_KEEP_HOT)
                        {
                            retry_pages.push(id, plan);
                        }
                    }
                }
            }
            // Only the paged catalog can grow beyond V1's inline part limits.
            split_windows = pool.catalog_v2_enabled;
            // Separate staging/catalog snapshot lifetimes from paging I/O: if
            // any identity/label/retry paging will run this step, defer cloning
            // staging & catalog Arcs until paging finishes so foreground writes
            // avoid CoW duplication during off-lock page builds.
            let deferred_work_snapshot =
                !pages.is_empty() || !label_pages.is_empty() || !retry_pages.is_empty();
            let (work, scan) = if deferred_work_snapshot {
                (Vec::new(), None)
            } else {
                let work = visited_ids
                    .iter()
                    .filter_map(|&id| {
                        let state = pool.tablets.get(&id)?;
                        Some(Work {
                            id,
                            cut: state.fence.checkpoint_cut_seq,
                            durable: state.fence.durable_seq,
                            watermark: ReadWatermark::new(
                                state.fence.installed_epoch,
                                state.fence.committed_seq,
                            ),
                            replay_frames: state
                                .replay_frames
                                .clone()
                                .filter(|_| state.staging_has_mismatched_seq),
                            staging: state.staging_samples.clone(),
                            staging_exemplars: Arc::clone(&state.staging_exemplars),
                            l0: state.l0_parts.clone(),
                            l1: state.l1_parts.clone(),
                        })
                    })
                    .collect();
                let scan = if defer_heavy {
                    None
                } else {
                    self.bounds.snapshot(&residency, &pool.tablets)
                };
                (work, scan)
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
                part_pins,
                config,
                residency,
                classifier,
                next_part_id,
                visited_ids,
                work,
                pages,
                label_pages,
                retry_pages,
                scan,
                deferred_work_snapshot,
            )
        };
        if !pages.is_empty() {
            before_sync();
        }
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
        let label_max_files = if defer_heavy {
            FOREGROUND_LABEL_FILES_PER_STEP
        } else {
            LABEL_FILES_PER_STEP
        };
        label_sched::run_label_paging_step(
            fs.as_ref(),
            &root,
            label_pages,
            label_sched::transient_byte_budget(residency.label_cache_bytes),
            label_max_files,
            &mut self.label_after,
            &mut self.label_failure,
            before_sync,
        );
        if !retry_pages.is_empty() {
            before_sync();
            match fs.page_writer(&root).and_then(|writer| match writer {
                Some(file) => retry_pages.seal(file),
                None => Ok(Vec::new()),
            }) {
                Ok(ready_retry) if !ready_retry.is_empty() => {
                    let mut pool = shared_pool.lock_exclusive();
                    let locked_at = Instant::now();
                    for (id, seg) in &ready_retry {
                        if pool.pending_tablets.contains_key(id) {
                            continue;
                        }
                        if let Some(ledger) = pool
                            .tablets
                            .get_mut(id)
                            .and_then(|state| Arc::get_mut(&mut state.retry_ledger))
                        {
                            ledger.install_paged(seg);
                        }
                    }
                    drop(pool);
                    stats.max_pool_lock_time = stats.max_pool_lock_time.max(locked_at.elapsed());
                }
                Ok(_) => {}
                Err(_) => {
                    self.retry_failure = Some(Instant::now());
                }
            }
        }
        if deferred_work_snapshot {
            let pool = shared_pool.lock_exclusive();
            let locked_at = Instant::now();
            next_part_id = pool.next_part_id;
            work = visited_ids
                .iter()
                .filter_map(|&id| {
                    let state = pool.tablets.get(&id)?;
                    let fence = &state.fence;
                    if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary)
                        || fence.fenced_epoch != fence.installed_epoch
                    {
                        return None;
                    }
                    Some(Work {
                        id,
                        cut: fence.checkpoint_cut_seq,
                        durable: fence.durable_seq,
                        watermark: ReadWatermark::new(fence.installed_epoch, fence.committed_seq),
                        replay_frames: state
                            .replay_frames
                            .clone()
                            .filter(|_| state.staging_has_mismatched_seq),
                        staging: state.staging_samples.clone(),
                        staging_exemplars: Arc::clone(&state.staging_exemplars),
                        l0: state.l0_parts.clone(),
                        l1: state.l1_parts.clone(),
                    })
                })
                .collect();
            scan = if defer_heavy {
                None
            } else {
                self.bounds.snapshot(&residency, &pool.tablets)
            };
            drop(pool);
            stats.max_pool_lock_time = stats.max_pool_lock_time.max(locked_at.elapsed());
        }
        config.planner_config.max_l0_batch =
            config.planner_config.max_l0_batch.min(L0_INPUTS_PER_TABLET);
        let retention_cutoff_ms = config
            .retention_period_ms
            .map(|ret_ms| now_unix_ms.saturating_sub(i64::try_from(ret_ms).unwrap_or(i64::MAX)));
        let max_part_span_ms = config
            .retention_period_ms
            .map(|ret_ms| i64::try_from((ret_ms / 4).max(1)).unwrap_or(i64::MAX));
        let mut updates = Vec::new();
        let mut outputs = SyncedParts::new(fs.as_ref(), &root).with_pacing(before_sync);
        let mut old_parts = Vec::new();
        for mut work in work {
            let orig_l0 = work.l0.clone();
            let orig_l1 = work.l1.clone();
            let mut update = Update {
                id: work.id,
                expired: false,
                cut: work.cut,
                staged_rows: 0,
                staged_exemplars: 0,
                l0: work.l0.clone(),
                l1: work.l1.clone(),
            };
            if let Some(cutoff_ms) = retention_cutoff_ms {
                let expired_l1_ids: Vec<u64> = work
                    .l1
                    .values()
                    .filter(|part| {
                        work.can_rewrite(part.min_origin, part.max_origin)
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
                            work.can_rewrite(sec.min_origin, sec.max_origin)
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
                    update.expired = true;
                    self.clean_catalogs.remove(&work.id);
                    work.l0 = update.l0.clone();
                    work.l1 = update.l1.clone();
                    self.scope_windows
                        .prune_absent_scopes(work.id, &work.l0, &work.l1);
                }
            }
            self.seed_scope_windows(work.id, &work.l1);
            // Plan from the existing catalog before considering the incoming checkpoint.
            let mut fold_l0 = false;
            if let Some(kind) = self.compact(
                fs.as_ref(),
                &root,
                &config,
                &classifier,
                max_part_span_ms,
                split_windows,
                defer_heavy,
                &work,
                &mut update,
                &mut next_part_id,
                &mut outputs,
                &mut old_parts,
            )? {
                stats.compactions += 1;
                match kind {
                    CompactionKind::L0Split | CompactionKind::FoldL0 => {
                        stats.l0_splits += 1;
                        fold_l0 = matches!(kind, CompactionKind::FoldL0);
                    }
                    CompactionKind::L1Merge => stats.l1_merges += 1,
                    CompactionKind::L1Split => {}
                }
            }
            let (cut, count, exemplar_count, mut by_scope) = work.checkpoint_prefix();
            let checkpointed = cut > work.cut;
            // Only inspect the bounded committed prefix, outside the lock.
            // Re-observing a failed or superseded cut is idempotent.
            if let Some(activity) = &mut self.replica_activity {
                for input in by_scope.values() {
                    for row in &input.samples {
                        activity.observe(work.id, row.series_id, row.timestamp_ms, now_unix_ms);
                    }
                }
            }
            if fold_l0
                && (!checkpointed
                    || count != work.staging.len()
                    || exemplar_count != work.staging_exemplars.len()
                    || by_scope.len() != 1)
            {
                return Err(ContractError::CorruptFormat(
                    "fold requires the complete single-scope checkpoint",
                ));
            }
            if checkpointed {
                update.cut = cut;
                update.staged_rows = count;
                update.staged_exemplars = exemplar_count;
                let checkpoint_span = (by_scope.len() == 1)
                    .then(|| *by_scope.keys().next().expect("one scope"))
                    .filter(|&scope| {
                        self.tablet_window_w(work.id, scope).is_some()
                            || derive_base_window_w_iter(
                                update.l1.values().filter(|part| part.scope_id == scope),
                            )
                            .is_some()
                    })
                    .map(|_| max_part_span_ms.map_or(BASE_WINDOW_MS, |cap| cap.min(BASE_WINDOW_MS)))
                    .or(max_part_span_ms);
                if fold_l0
                    || (split_windows
                        && prepare_single_l1(
                            &mut by_scope,
                            work.watermark,
                            &classifier,
                            checkpoint_span,
                            &update.l0,
                        ))
                {
                    // The same part, directory and manifest barriers guard this cut.
                    let (scope_id, mut input) =
                        by_scope.pop_first().expect("single-scope checkpoint");
                    if fold_l0 {
                        let (folded_rows, folded_ex) = crate::compaction::fold_l0_checkpoint(
                            fs.as_ref(),
                            &root,
                            work.id,
                            &work.l0,
                            scope_id,
                            input.samples,
                            input.exemplars,
                        )?;
                        input.samples = folded_rows;
                        input.exemplars = folded_ex;
                        old_parts.extend(work.l0.keys().map(|&id| root.join(l0_part_filename(id))));
                        update.l0 = Arc::default();
                    }
                    let part_id = take_part_id(&mut next_part_id)?;
                    let meta = outputs.write_l1_with_exemplars(
                        &root.join(l1_part_filename(part_id)),
                        L1PartBuildParams {
                            part_id,
                            level: 1,
                            tablet_id: work.id,
                            scope_id,
                            hash_shard: (0, 0),
                            zstd_level: config.zstd_level,
                        },
                        input.samples,
                        input.exemplars,
                    )?;
                    self.record_scope_window(work.id, &meta);
                    Arc::make_mut(&mut update.l1).insert(part_id, meta);
                    stats.checkpoint_parts += 1;
                    stats.checkpoint_rows += count;
                } else if !by_scope.is_empty() {
                    // One update owns the entire prefix. Publish every part together before
                    // retiring any of its staging rows or reclaiming the corresponding WAL.
                    let l0 = Arc::make_mut(&mut update.l0);
                    for group in l0_scope_groups(by_scope, section_limit) {
                        let part_id = take_part_id(&mut next_part_id)?;
                        let meta = outputs.write_l0_with_exemplars(
                            part_id,
                            work.id,
                            group,
                            L0_FAST_ZSTD_LEVEL,
                        )?;
                        l0.insert(part_id, meta);
                        stats.checkpoint_parts += 1;
                    }
                    stats.checkpoint_rows += count;
                }
                if defer_heavy {
                    outputs.yield_before_sync();
                }
            }
            if checkpointed
                || !Arc::ptr_eq(&update.l0, &orig_l0)
                || !Arc::ptr_eq(&update.l1, &orig_l1)
            {
                if let Some(scan) = &mut scan {
                    scan.replace(update.id, &update.l0, &update.l1);
                }
                updates.push(update);
            }
        }
        let transfer = scan
            .map(|scan| self.bounds.run(fs.as_ref(), &root, scan))
            .unwrap_or_default();
        let mut manifest = {
            let mut pool = shared_pool.lock_exclusive();
            let locked_at = Instant::now();
            pool.bounds_stats.record(transfer);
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

        if defer_heavy {
            outputs.yield_before_sync();
        }
        let publish_started = Instant::now();
        let publication =
            manifest.publish(fs.as_ref(), &root, outputs, config.zstd_level, !defer_heavy)?;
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
        let unpinned_parts = part_pins.partition_obsolete_parts(&old_parts);
        stats.wal_segments_unlinked = remove_obsolete_files(
            fs.as_ref(),
            &root,
            publication.as_ref(),
            &unpinned_parts,
            &old_wals,
        )?;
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
        split_windows: bool,
        defer_heavy: bool,
        work: &Work,
        update: &mut Update,
        next_part_id: &mut u64,
        outputs: &mut SyncedParts<'_, F>,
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
        // The planner takes an oldest-first prefix of eligible files.
        // Skip blocked sections without preventing disjoint work from draining.
        let mut blocked = Vec::new();
        let mut l0 = Vec::new();
        for part in work.l0.values() {
            if part
                .sections
                .iter()
                .all(|sec| work.can_rewrite(sec.min_origin, sec.max_origin))
                && !blocked
                    .iter()
                    .any(|&prior| crate::compaction::l0_may_tie(prior, part))
            {
                l0.push(part);
            } else {
                blocked.push(part);
            }
        }
        let l1: Vec<_> = work
            .l1
            .values()
            .filter(|part| work.can_rewrite(part.min_origin, part.max_origin))
            .collect();
        version.blocked_at =
            (l0.len() < work.l0.len() || l1.len() < work.l1.len()).then_some(work.watermark);
        let max_batch = config.planner_config.max_l0_batch;
        // A scrape feeds many empty tablets together. Spread the first
        // small split over the existing batch window. Later batches use
        // the full width. Idle, blocked and large inputs never wait longer.
        let fill_limit = if split_windows && work.l1.is_empty() && max_batch > 1 {
            // Both adjacent and round-robin tablets need separate turns.
            // Using the low digit alone aligns every fourth tablet.
            let width = max_batch as u64;
            let index = work.id.0.saturating_sub(1);
            let offset = (index % width + index / width % width) % width;
            max_batch - offset as usize
        } else {
            max_batch
        };
        let small = work.can_batch_small_l0(&l0, fill_limit);
        let batching = !l0.is_empty() && small;
        let limit = regular_merge_turn(config, split_windows && l1.len() >= 2);
        let costly = matches!(limit, MergeTurn::Writing(rows)
            if l1.iter().fold(0u64, |sum, part| sum.saturating_add(part.sample_count)) > rows);
        let turns = self
            .merge_turns
            .entry(work.id)
            .or_insert_with(|| MergeTurns {
                new_files: initial_merge_phase(work.id),
                // A restart loses the in-memory cursor. A persisted L0
                // may still precede a skipped large merge.
                revisit: (costly && !l0.is_empty()).then(DeferredMerges::default),
                after_scope: None,
                after_small_scope: None,
            });
        // Keep the staggered cadence for large rewrites. While another small
        // checkpoint is arriving, let L0s batch up and use the spare turns
        // to drain pressured scopes. Full batches and quiet tablets skip extra turns.
        let may_defer = small && l0.len() + 1 < max_batch && version.blocked_at.is_none();
        let regular = turns.new_files >= L1_FILES_PER_TURN
            || (turns.revisit.is_some() && (!may_defer || l0.is_empty()));
        let turn = if may_defer && costly && turns.revisit.is_none() {
            limit
        } else {
            MergeTurn::Normal
        };
        let revisit = if !defer_heavy && (regular || l0.is_empty()) {
            // Spare turns do not consume a deferred visit.
            std::mem::replace(
                &mut turns.revisit,
                (turn != MergeTurn::Normal).then(DeferredMerges::default),
            )
        } else {
            None
        };
        let extra = !regular && l1.len() > config.planner_config.max_parts_per_scope && batching;
        let cursor = if extra {
            &mut turns.after_small_scope
        } else {
            &mut turns.after_scope
        };
        let scope_windows = &self.scope_windows;
        let tablet_id = work.id;
        let tablet_w = |scope: ScopeId| scope_windows.mean(tablet_id, scope);
        let merge = if !defer_heavy && (regular || extra) {
            if regular {
                turns.new_files = turns.new_files.saturating_sub(L1_FILES_PER_TURN);
            }
            let plan = |parts: &[&SingleScopePartMeta]| {
                plan_l1_merge_with_windows(
                    parts,
                    classifier,
                    None,
                    config.planner_config,
                    max_part_span_ms,
                    *cursor,
                    if extra {
                        MergeTurn::Spare(SMALL_MERGE_ROWS)
                    } else {
                        turn
                    },
                    true,
                    tablet_w,
                )
            };
            // Prioritize the affected scopes only. An unrelated tenant
            // must not consume the last turn before an interleaved split.
            if let (Some(deferred), Some(last)) = (revisit, l0.last()) {
                let through = deferred.last_l0.unwrap_or(last.part_id);
                let touched: BTreeSet<_> = l0
                    .iter()
                    .take(max_batch)
                    .take_while(|part| part.part_id <= through)
                    .flat_map(|part| part.sections.iter().map(|section| section.scope_id))
                    .filter(|id| !deferred.served.contains(&Some(*id)))
                    .collect();
                let affected: Vec<_> = l1
                    .iter()
                    .copied()
                    .filter(|part| touched.contains(&part.scope_id))
                    .collect();
                let task = plan(&affected)?;
                match &task {
                    Some(
                        CompactionTask::PartCountPressureMerge { scope_id, .. }
                        | CompactionTask::RegularUnionMerge { scope_id, .. },
                    ) if touched.len() > 1 => {
                        turns.revisit = deferred.advance(*scope_id, through);
                        task
                    }
                    None if deferred.last_l0.is_none() && affected.len() < l1.len() => plan(&l1)?,
                    _ => task,
                }
            } else {
                plan(&l1)?
            }
        } else {
            None
        };
        let task = match merge {
            Some(merge) => Some(merge),
            None => plan_compaction_with_windows(
                &l0,
                &l1,
                classifier,
                None,
                config.planner_config,
                max_part_span_ms,
                crate::compaction::MergeRequest {
                    after_scope: *cursor,
                    turn,
                },
                true,
                tablet_w,
            )?,
        };
        let Some(task) = task else {
            // A skip on cost or foreground deferral must not hide work from the next idle pass.
            if turn == MergeTurn::Normal && !defer_heavy {
                self.clean_catalogs.insert(work.id, version);
            }
            return Ok(None);
        };
        if defer_heavy
            && matches!(
                task,
                CompactionTask::OversizedSplit { .. }
                    | CompactionTask::PartCountPressureMerge { .. }
                    | CompactionTask::RegularUnionMerge { .. }
            )
        {
            return Ok(None);
        }

        let policy_for = |scope_id: ScopeId| {
            let mut policy = classifier.policy_for_scope(scope_id);
            if let Some(cap) = max_part_span_ms {
                policy.t_max_ms = policy.t_max_ms.min(cap.max(1));
            }
            policy
        };

        let (old_l1, new_parts, kind) = match task {
            CompactionTask::SplitL0ToL1 { l0_part_ids } => {
                let effective_w = |scope: ScopeId| {
                    tablet_w(scope).or_else(|| {
                        derive_base_window_w_iter(
                            l1.iter().copied().filter(|part| part.scope_id == scope),
                        )
                    })
                };
                // Only fill the last slot after the ordinary planner has
                // declined higher-priority work. Count a fold as one split.
                if split_windows && batching && l0.len() == work.l0.len() {
                    if l0.len() + 1 == config.planner_config.max_l0_batch
                        && work.can_fold_small_l0(&l0, |scope| {
                            let mut policy = policy_for(scope);
                            if effective_w(scope).is_some() {
                                policy.t_max_ms = policy.t_max_ms.min(BASE_WINDOW_MS);
                            }
                            policy
                        })
                    {
                        turns.new_files = turns.new_files.saturating_add(1);
                        self.clean_catalogs.remove(&work.id);
                        return Ok(Some(CompactionKind::FoldL0));
                    }
                    // Do not mark this catalog clean: a writer can stop after this cut.
                    return Ok(None);
                }
                outputs.yield_before_sync();
                let paths: Vec<_> = l0_part_ids
                    .iter()
                    .map(|&id| root.join(l0_part_filename(id)))
                    .collect();
                let parts = split_l0_parts_to_l1_with_writer(
                    fs,
                    root,
                    work.id,
                    &paths,
                    next_part_id,
                    |scope| {
                        split_windows.then(|| {
                            let span = policy_for(scope).t_max_ms;
                            let multi_wave = effective_w(scope).is_some_and(|w| {
                                l0_part_ids.len() > 1
                                    || l0.iter().any(|part| {
                                        l0_part_ids.contains(&part.part_id)
                                            && part
                                                .section_for_scope(scope)
                                                .is_some_and(|sec| sec.series_bitmap.len() > w)
                                    })
                            });
                            if multi_wave {
                                span.min(BASE_WINDOW_MS)
                            } else {
                                span
                            }
                        })
                    },
                    config.zstd_level,
                    |path, params, rows, exemplars| {
                        outputs.write_l1_with_exemplars(path, params, rows, exemplars)
                    },
                )?;
                for id in l0_part_ids {
                    Arc::make_mut(&mut update.l0).remove(&id);
                }
                obsolete.extend(paths);
                // Count files, including separate scopes and distant time windows.
                // One large fan-out can advance at most one scheduled turn.
                let credit = parts.len().min(usize::from(L1_FILES_PER_TURN)) as u8;
                turns.new_files = turns.new_files.saturating_add(credit);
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
                let parts = execute_l1_compaction_with_writer(
                    fs,
                    root,
                    &inputs,
                    w,
                    policy,
                    next_part_id,
                    Some(&work.l1),
                    l1_merge_zstd_level(config.zstd_level),
                    |path, params, rows, exemplars| {
                        outputs.write_l1_with_exemplars(path, params, rows, exemplars)
                    },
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
                let scope_parts: Vec<&SingleScopePartMeta> = l1
                    .iter()
                    .copied()
                    .filter(|part| part.scope_id == scope_id)
                    .collect();
                let (w, policy) = resolve_merge_budget(
                    classifier,
                    scope_id,
                    policy,
                    &scope_parts,
                    tablet_w(scope_id),
                    true,
                );
                // Yield before decoding and sorting the inputs too. The
                // encoder and fsync share this step's existing wait budget.
                outputs.yield_before_sync();
                let inputs = l1_candidates(root, &work.l1, &candidate_part_ids)?;
                let parts = execute_l1_compaction_with_writer(
                    fs,
                    root,
                    &inputs,
                    w,
                    policy,
                    next_part_id,
                    Some(&work.l1),
                    l1_merge_zstd_level(config.zstd_level),
                    |path, params, rows, exemplars| {
                        outputs.write_l1_with_exemplars(path, params, rows, exemplars)
                    },
                )?;
                let kind = parts.online_kind();
                if matches!(kind, CompactionKind::L1Merge) {
                    *cursor = Some(scope_id);
                }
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
        for (_, meta) in new_parts {
            self.record_scope_window(work.id, &meta);
            Arc::make_mut(&mut update.l1).insert(meta.part_id, meta);
        }
        self.clean_catalogs.remove(&work.id);
        Ok(Some(kind))
    }
}

impl Work {
    // Require the complete captured queue to be an ordinary committed
    // checkpoint. Concurrent appends are outside this snapshot and its cut.
    fn can_fold_small_l0(
        &self,
        l0: &[&L0PartMeta],
        policy_for: impl FnOnce(ScopeId) -> CompactionPolicy,
    ) -> bool {
        if self.replay_frames.is_some() || self.durable != self.watermark.committed_seq {
            return false;
        }
        let Some(first) = l0.first().and_then(|part| part.sections.first()) else {
            return false;
        };
        let scope = first.scope_id;
        let policy = policy_for(scope);
        let mut rows = self.staging.len() as u64 + self.staging_exemplars.len() as u64;
        let mut earliest = i64::MAX;
        let mut latest = i64::MIN;
        for part in l0 {
            let [section] = part.sections.as_slice() else {
                return false;
            };
            if section.scope_id != scope || !section.is_fully_visible_at(self.watermark) {
                return false;
            }
            rows = rows
                .saturating_add(section.sample_count)
                .saturating_add(section.exemplar_count);
            earliest = earliest.min(section.section_time_range.min_ts);
            latest = latest.max(section.section_time_range.max_ts);
        }
        if rows > SMALL_MERGE_ROWS.min(policy.samples_max).min(policy.s_max) {
            return false;
        }
        for row in self.staging.indexed_iter() {
            if row.scope != scope
                || row.origin.tablet_seq <= self.cut.0
                || !row.origin.is_visible_at(self.watermark)
            {
                return false;
            }
            earliest = earliest.min(row.timestamp_ms);
            latest = latest.max(row.timestamp_ms);
        }
        for (ex_scope, ex) in self.staging_exemplars.iter() {
            if *ex_scope != scope
                || ex.origin.tablet_seq <= self.cut.0
                || !ex.origin.is_visible_at(self.watermark)
            {
                return false;
            }
            earliest = earliest.min(ex.timestamp_ms);
            latest = latest.max(ex.timestamp_ms);
        }
        latest.saturating_sub(earliest) < policy.t_max_ms.max(1)
    }

    fn can_batch_small_l0(&self, l0: &[&L0PartMeta], max_batch: usize) -> bool {
        let has_staged = self.staging.indexed_iter().next().is_some_and(|row| {
            row.origin.tablet_seq > self.cut.0 && row.origin.is_visible_at(self.watermark)
        }) || self.staging_exemplars.first().is_some_and(|(_, ex)| {
            ex.origin.tablet_seq > self.cut.0 && ex.origin.is_visible_at(self.watermark)
        });
        l0.len() < max_batch
            && self.watermark.committed_seq > self.cut
            && self.replay_frames.is_none()
            && has_staged
            && (self.staging.len() as u64 + self.staging_exemplars.len() as u64) <= SMALL_MERGE_ROWS
            && l0
                .iter()
                .flat_map(|part| &part.sections)
                .fold(0u64, |rows, sec| {
                    rows.saturating_add(sec.sample_count)
                        .saturating_add(sec.exemplar_count)
                })
                <= SMALL_MERGE_ROWS
    }

    /// Maintenance captures the entire durable state at a single instant.
    /// Once the committed prefix covers it, even a mixed-epoch file can be
    /// compacted or expired. A historical read has no such proof.
    fn can_rewrite(&self, min: OriginSeq, max: OriginSeq) -> bool {
        hourwing_tablet_contract::parts::origin_bounds_fully_visible(min, max, self.watermark)
            || (self.watermark.committed_seq == self.durable && max.epoch <= self.watermark.epoch.0)
    }

    /// A WAL cut retires whole frames. An origin only determines visibility,
    /// so even an origin below the previous cut can represent a new point.
    fn replay_prefix(&self, frames: &ReplayFrames) -> (TabletSeq, usize) {
        let first = frames
            .spans
            .partition_point(|(range, _)| range.end <= frames.retired);
        let mut spans = &frames.spans[first..];
        let mut frame = self.cut;
        let mut before_frame = (self.cut, 0);
        for (i, row) in self.staging.indexed_iter().enumerate() {
            let index = frames.retired + i;
            if spans.first().is_some_and(|(range, _)| range.end <= index) {
                spans = &spans[1..];
            }
            let seq = spans
                .first()
                .filter(|(range, _)| range.contains(&index))
                .map_or(TabletSeq(row.origin.tablet_seq), |(_, seq)| *seq);
            if seq <= self.cut || seq < frame {
                return (self.cut, 0);
            }
            if seq != frame {
                if i >= CHECKPOINT_ROWS_PER_TABLET {
                    return (frame, i);
                }
                if seq > self.watermark.committed_seq {
                    return (self.watermark.committed_seq, i);
                }
                before_frame = (frame, i);
                frame = seq;
            }
            if !row.origin.is_visible_at(self.watermark) {
                // Keep earlier rows of this same frame in the WAL as well.
                return before_frame;
            }
        }
        (self.watermark.committed_seq, self.staging.len())
    }

    fn checkpoint_prefix(&self) -> (TabletSeq, usize, usize, ScopeRows) {
        let mut by_scope = ScopeRows::new();
        let mut count = 0;
        let mut exemplar_count = 0;
        let mut last_seq = self.cut;
        let mut cut = self.watermark.committed_seq;
        if cut <= self.cut {
            return (self.cut, count, exemplar_count, by_scope);
        }
        if let Some(frames) = &self.replay_frames {
            let (cut, count) = self.replay_prefix(frames);
            for (scope, row) in self.staging.iter().take(count) {
                by_scope
                    .entry(*scope)
                    .or_default()
                    .samples
                    .push(row.into_owned());
            }
            for (scope, ex) in self.staging_exemplars.iter() {
                let seq = TabletSeq(ex.origin.tablet_seq);
                if seq > cut || !ex.origin.is_visible_at(self.watermark) {
                    break;
                }
                if seq > self.cut {
                    by_scope
                        .entry(*scope)
                        .or_default()
                        .exemplars
                        .push(ex.clone());
                }
                exemplar_count += 1;
            }
            return (cut, count, exemplar_count, by_scope);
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
                        by_scope.entry(prev).or_default().samples.extend(flushed);
                    }
                    if let Some(existing) = by_scope.get_mut(scope) {
                        active_rows = std::mem::take(&mut existing.samples);
                    }
                }
                active_rows.push(row.into_owned());
            }
            count += 1;
            last_seq = seq;
        }
        if let Some(scope) = active_scope {
            if !active_rows.is_empty() {
                by_scope
                    .entry(scope)
                    .or_default()
                    .samples
                    .extend(active_rows);
            }
        }
        let mut ex_last_seq = self.cut;
        for (scope, ex) in self.staging_exemplars.iter() {
            let seq = TabletSeq(ex.origin.tablet_seq);
            if seq > cut {
                break;
            }
            if count == 0 && exemplar_count >= CHECKPOINT_ROWS_PER_TABLET && seq != ex_last_seq {
                cut = ex_last_seq;
                break;
            }
            if seq > self.cut {
                by_scope
                    .entry(*scope)
                    .or_default()
                    .exemplars
                    .push(ex.clone());
            }
            exemplar_count += 1;
            ex_last_seq = seq;
        }
        (cut.max(self.cut), count, exemplar_count, by_scope)
    }
}

// V1 decode_tablet_entry also bounds the number of files per tablet. A split
// checkpoint can add several L0s, then V1 compaction emits one L1 per scope.
fn check_v1_part_counts(l0: usize, l1: usize) -> Result<()> {
    if l0 > (1 << 16) || l1 > (1 << 18) {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 tablet part count exceeds the decoder limit",
        ));
    }
    Ok(())
}

impl ManifestWork {
    fn publish<F: Fs>(
        &mut self,
        fs: &F,
        root: &Path,
        outputs: SyncedParts<'_, F>,
        zstd_level: i32,
        upgrade_data_zstd: bool,
    ) -> Result<Option<CatalogPublication>> {
        let outputs = PartOutputs::Online(outputs);
        let now = MonoMillis(self.snapshot.saved_at_millis);
        if let Some(cut) = &self.catalog {
            self.snapshot.tablets = self
                .tablets
                .iter()
                .map(|tablet| {
                    TabletManifestEntry::for_catalog(
                        tablet.scope_group,
                        &tablet.fence,
                        &tablet.coverage,
                        snapshot_retry_ledger(&tablet.ledger, now),
                        tablet.l0.values(),
                        tablet.l1.values(),
                    )
                })
                .collect();
            return cut
                .publish_with_zstd_upgrade(
                    fs,
                    root,
                    &self.snapshot,
                    outputs,
                    zstd_level,
                    upgrade_data_zstd,
                )
                .map(Some);
        }
        let encoded =
            self.snapshot
                .encode_with_tablets(self.tablets.len(), zstd_level, |raw| {
                    for tablet in &self.tablets {
                        check_v1_part_counts(tablet.l0.len(), tablet.l1.len())?;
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
            let meta = self.wal.rotate_for_checkpoint_sync(
                self.fs.as_ref(),
                &tracker,
                self.published_node_lsn,
            )?;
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
            if update.expired {
                state.rate_window = Default::default();
            }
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
                if let Some(frames) = &mut state.replay_frames {
                    frames.retired += update.staged_rows;
                    if frames
                        .spans
                        .last()
                        .is_none_or(|(range, _)| range.end <= frames.retired)
                    {
                        state.replay_frames = None;
                        state.staging_has_mismatched_seq = false;
                    }
                }
                // A reservation made before this cut can seed another one
                // before its flush completes. Trim its private replay view
                // too. The deltas own all unpublished appends independently.
                if let Some((_, pending)) = self.pending_tablets.get_mut(&update.id) {
                    if pending.staging_has_mismatched_seq() {
                        debug_assert!(pending.staging_samples.len() >= update.staged_rows);
                        let slow = pending.slow_mut();
                        slow.replay_frames.clone_from(&state.replay_frames);
                        slow.staging_has_mismatched_seq = state.staging_has_mismatched_seq;
                        let keep = if state.staging_has_mismatched_seq {
                            slow.sealed_staging_count =
                                slow.sealed_staging_count.saturating_sub(update.staged_rows);
                            pending.staging_samples.split_off(update.staged_rows)
                        } else {
                            slow.sealed_staging_count = 0;
                            StagingRows::new()
                        };
                        retired_rows.push(std::mem::replace(&mut pending.staging_samples, keep));
                    }
                }
            }
            if update.staged_exemplars > 0 {
                let ex = Arc::make_mut(&mut state.staging_exemplars);
                if update.staged_exemplars >= ex.len() {
                    ex.clear();
                } else {
                    ex.drain(..update.staged_exemplars);
                }
            }
            self.bounds_stats
                .published(&update.l0, &update.l1, self.next_part_id);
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

/// Adjacent tablets receive writes together. Stagger their first L1 turns
/// so one maintenance pass does not start all large merges at once.
/// Extra small-file merges do not reset this cadence.
fn initial_merge_phase(tablet: TabletId) -> u8 {
    (tablet.0 % u64::from(L1_FILES_PER_TURN)) as u8
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::{Action, CrashFs, FaultFs, Op, PathMatch, Rule};
    use hourwing_tablet_contract::{SampleValue, SimClock, SubBatchId};

    #[test]
    fn v1_part_counts_accept_the_last_readable_file() {
        assert!(check_v1_part_counts(65_536, 262_144).is_ok());
        assert!(check_v1_part_counts(65_537, 0).is_err());
        assert!(check_v1_part_counts(0, 262_145).is_err());
    }

    #[test]
    fn scope_groups_handle_empty_exact_and_partial_boundaries() {
        for (count, sizes) in [
            (0, vec![]),
            (1, vec![1]),
            (2, vec![2]),
            (3, vec![2, 1]),
            (4, vec![2, 2]),
            (5, vec![2, 2, 1]),
        ] {
            let keys: Vec<_> = (0..count).map(|i| ScopeId(2 + 7 * i)).collect();
            let rows = keys
                .iter()
                .rev()
                .map(|&key| (key, L0ScopeInput::default()))
                .collect();
            let groups: Vec<_> = l0_scope_groups(rows, 2).collect();
            assert_eq!(groups.iter().map(BTreeMap::len).collect::<Vec<_>>(), sizes);
            assert_eq!(
                groups
                    .into_iter()
                    .flatten()
                    .map(|(scope, _)| scope)
                    .collect::<Vec<_>>(),
                keys
            );
        }
    }

    const ROOT: &str = "/split-checkpoint";
    const TABLET: TabletId = TabletId(1);
    const EPOCH: Epoch = Epoch(1);
    const SCOPES: [u32; 6] = [7, 3, 5, 2, 9, 3];

    fn open_pool<F: Fs>(fs: F) -> PersistentTabletPool<F, SimClock> {
        PersistentTabletPool::open(
            fs,
            ROOT,
            Arc::new(SimClock::default()),
            TabletPoolConfig::default(),
        )
        .unwrap()
    }

    #[test]
    fn trim_scales_only_above_target_and_has_a_hard_cap() {
        for (touched, limit) in [
            (100, 0),
            (101, 8),
            (199, 8),
            (200, 16),
            (300, 24),
            (400, 32),
        ] {
            assert_eq!(trim_budget(touched, 100), limit);
        }
        assert_eq!(trim_budget(0, 0), 0);
        assert_eq!(trim_budget(u64::MAX, 0), 32);
    }

    #[test]
    fn cold_history_uses_a_smaller_online_target_without_raising_any_cap() {
        let mut worker = OnlineMaintenance::default();
        let config = TabletPoolConfig {
            label_cache_bytes: Some(64 << 20),
            ..Default::default()
        };
        assert_eq!(worker.residency(config).label_cache_bytes, Some(64 << 20));
        worker.set_local_active_series(2_048);
        assert_eq!(worker.residency(config).label_cache_bytes, Some(16 << 20));
        for bytes in [None, Some(0), Some(7 << 20)] {
            let tiny = TabletPoolConfig {
                label_cache_bytes: bytes,
                ..config
            };
            assert_eq!(worker.residency(tiny).label_cache_bytes, bytes);
        }
        worker.set_local_active_series(262_144);
        assert_eq!(worker.residency(config).label_cache_bytes, Some(32 << 20));
        worker.set_local_active_series(u64::MAX);
        assert_eq!(worker.residency(config).label_cache_bytes, Some(64 << 20));
        assert_eq!(config.label_cache_bytes, Some(64 << 20));
    }

    #[test]
    fn cold_history_seals_the_suffix_while_preserving_the_live_directory() {
        use hourwing_faultfs::RealFs;
        let dir = tempfile::tempdir().unwrap();
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            dir.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(64 << 20),
                ..Default::default()
            },
        )
        .unwrap();
        let slots = SlotRange::new(0, 63).unwrap();
        let mut state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TABLET,
                slots,
                EPOCH,
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
            ))
            .unwrap();
        for n in 1..=32768 {
            let def = SeriesDef::new(
                ScopeId(2),
                SeriesId::encode(SlotId(1), n).unwrap(),
                vec![
                    CanonicalLabel::new("__name__", "requests").unwrap(),
                    CanonicalLabel::new("id", n.to_string()).unwrap(),
                ],
                OriginSeq::new(EPOCH, TabletSeq(1), 0),
            )
            .unwrap();
            Arc::make_mut(&mut state.directory)
                .apply_series_def(def)
                .unwrap();
        }
        let pinned = state.directory.clone();
        pool.tablets.insert(TABLET, state);
        assert!(pool.plan_identity_pages(&mut None).is_empty());
        let shared = RwLock::new(pool);
        let mut worker = OnlineMaintenance::default();
        worker.set_local_active_series(100);
        worker
            .step_with_pacing(&shared, || assert!(shared.try_write().is_some()))
            .unwrap();
        let pool = shared.read();
        let live = &pool.tablets[&TABLET].directory;
        assert_eq!(pinned.len(), live.len());
        assert_eq!(pinned.paged_identities(), 0);
        assert_eq!(live.paged_identities(), 32768);
        assert_eq!(pool.config.label_cache_bytes, Some(64 << 20));
        assert!(!pool.identity_paused());
    }

    #[test]
    fn small_label_pages_share_a_row_budget_and_revisit_hot_tablets() {
        use hourwing_faultfs::RealFs;
        let dir = tempfile::tempdir().unwrap();
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            dir.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(64 << 20),
                ..Default::default()
            },
        )
        .unwrap();
        let mut pinned = Vec::new();
        for (id, start, rows, generations) in [
            (TabletId(1), 0, 32_768usize, 2),
            (TabletId(2), 64, 8_192, 4),
        ] {
            let slots = SlotRange::new(start, start + 63).unwrap();
            let mut state = pool
                .new_registered_state(TabletRegistration::standard(
                    ScopeGroupId::SHARED,
                    id,
                    slots,
                    EPOCH,
                    TabletRole::Secondary,
                    CoverageManifest::new_full(ScopeGroupId::SHARED, id, slots, EPOCH),
                ))
                .unwrap();
            state.directory.tune_label_generation(rows * 256);
            for n in 1..=rows * generations + 1 {
                let def = SeriesDef::new(
                    ScopeId(2),
                    SeriesId::encode(SlotId(start), n as u64).unwrap(),
                    vec![
                        CanonicalLabel::new("__name__", "requests").unwrap(),
                        CanonicalLabel::new("pod", n.to_string()).unwrap(),
                    ],
                    OriginSeq::new(EPOCH, TabletSeq(1), 0),
                )
                .unwrap();
                Arc::make_mut(&mut state.directory)
                    .apply_series_def(def)
                    .unwrap();
            }
            pinned.push(state.directory.clone());
            pool.tablets.insert(id, state);
        }
        let shared = RwLock::new(pool);
        let mut worker = OnlineMaintenance::default();
        worker.track_replica_activity(0);
        for expected in [[32_768, 8_192], [65_536, 32_768]] {
            worker
                .step_with_pacing(&shared, || assert!(shared.try_write().is_some()))
                .unwrap();
            for (directory, paged) in pinned.iter().zip(expected) {
                assert_eq!(directory.label_index_stats().paged_series, paged);
            }
        }
        for directory in pinned {
            let stats = directory.label_index_stats();
            assert_eq!(stats.series, stats.paged_series + 1);
            assert!(directory.label_page_plan().is_none());
        }
    }

    #[test]
    fn idle_maintenance_pages_one_sealed_label_generation_outside_the_pool_lock() {
        use hourwing_faultfs::RealFs;
        use hourwing_tablet_contract::{LabelTerm, ValueSelector};
        let dir = tempfile::tempdir().unwrap();
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            dir.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(32 << 20),
                ..Default::default()
            },
        )
        .unwrap();
        let slots = SlotRange::new(0, 63).unwrap();
        let mut state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TABLET,
                slots,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
            ))
            .unwrap();
        let scope = ScopeId(2);
        let id = |n| SeriesId::encode(SlotId(1), n).unwrap();
        for n in 1..=65537 {
            let def = SeriesDef::new(
                scope,
                id(n),
                vec![
                    CanonicalLabel::new("__name__", "requests").unwrap(),
                    CanonicalLabel::new("pod", n.to_string()).unwrap(),
                ],
                OriginSeq::new(EPOCH, TabletSeq(1), 0),
            )
            .unwrap();
            Arc::make_mut(&mut state.directory)
                .apply_series_def(def)
                .unwrap();
        }
        let pinned = state.directory.clone();
        let before = pinned.label_index_stats();
        pool.tablets.insert(TABLET, state);
        let shared = RwLock::new(pool);
        let mut worker = OnlineMaintenance::default();
        let mut syncs = 0;
        worker
            .step_with_pacing(&shared, || {
                assert!(shared.try_write().is_some());
                syncs += 1;
            })
            .unwrap();
        assert!(syncs > 0);
        let after = pinned.label_index_stats();
        assert_eq!(after.series, before.series);
        assert_eq!(after.paged_series, 65536);
        assert!(after.page_bytes > 0 && after.heap_bytes < before.heap_bytes);
        assert!(pinned.label_page_plan().is_none());
        assert!(pinned
            .bounded_metric_candidates(scope, "requests", 8192)
            .is_none());
        for n in [1, 65536, 65537] {
            let pod = n.to_string();
            let terms = [vec![LabelTerm::Require {
                name: b"pod",
                values: ValueSelector::Exact(pod.as_bytes()),
            }]];
            let ids =
                pinned.label_candidates_with_scan_check(scope, &terms, || panic!("full scan"));
            assert_eq!(ids, Some(vec![id(n)]));
        }
        let mut images = shared.write().trim_identity_pages(&mut None, 1);
        assert_eq!(images.len(), 1);
        images[0].unpin();
        assert_eq!(pinned.label_index_stats(), after);
    }

    #[test]
    fn pressure_trim_yields_between_batches_and_preserves_pinned_generations() {
        use hourwing_faultfs::RealFs;

        let mut pool = open_pool(CrashFs::new());
        pool.config.label_cache_bytes = Some(4);
        let slots = SlotRange::new(0, 63).unwrap();
        for id in (1..=43).map(TabletId) {
            let state = pool
                .new_registered_state(TabletRegistration::standard(
                    ScopeGroupId::SHARED,
                    id,
                    slots,
                    EPOCH,
                    TabletRole::Secondary,
                    CoverageManifest::new_full(ScopeGroupId::SHARED, id, slots, EPOCH),
                ))
                .unwrap();
            pool.tablets.insert(id, state);
        }

        // A real read pin keeps pressure above four times the one-byte target,
        // independent of concurrent tests using the process-wide counters.
        let def = SeriesDef::new(
            ScopeId(2),
            SeriesId::encode(SlotId(1), 1).unwrap(),
            vec![CanonicalLabel::new("__name__", "pinned").unwrap()],
            OriginSeq::new(EPOCH, TabletSeq(1), 0),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        for id in [TABLET, TabletId(9)] {
            let state = pool.tablets.get_mut(&id).unwrap();
            Arc::make_mut(&mut state.directory)
                .apply_series_def(def.clone())
                .unwrap();
            let writer = fs.page_writer(dir.path()).unwrap().unwrap();
            let pages = state
                .directory
                .page_plan(1)
                .unwrap()
                .prepare(writer)
                .unwrap();
            assert!(pages.install(&mut state.directory, None));
            assert_eq!(state.directory.get(def.series_id), Some(def.clone()));
        }
        let pinned = pool.tablets[&TABLET].directory.definitions_snapshot();
        assert!(pool.trim_identity_pages(&mut None, 1).is_empty());
        let pool = RwLock::new(pool);
        let mut worker = OnlineMaintenance::default();
        let mut batches = 0;
        worker.trim_clean_pages_while(&pool, || {
            assert!(pool.try_write().is_some());
            batches += 1;
            true
        });
        assert_eq!(batches, 4);
        assert_eq!(worker.trim_cursor, Some(TabletId(32)));
        assert_eq!(pinned.get(def.series_id), Some(def.clone()));
        assert_eq!(
            pool.read().tablets[&TabletId(9)]
                .directory
                .get(def.series_id),
            Some(def.clone())
        );

        // An exclusive waiter after the first batch stops the burst. Retry
        // from the saved position, wrapping across the end of the map.
        let mut permit = true;
        worker.trim_clean_pages_while(&pool, || std::mem::take(&mut permit));
        assert_eq!(worker.trim_cursor, Some(TabletId(40)));
        worker.trim_clean_pages(&pool);
        assert_eq!(worker.trim_cursor, Some(TabletId(29)));

        let mut locked = pool.write();
        worker.trim_clean_pages(&pool);
        assert_eq!(worker.trim_cursor, Some(TabletId(29)));
        locked.online_maintenance = true;
        drop(locked);
        worker.trim_clean_pages(&pool);
        assert_eq!(worker.trim_cursor, Some(TabletId(29)));
        {
            let mut locked = pool.write();
            locked.online_maintenance = false;
            locked.tablets.retain(|id, _| id.0 <= 10);
        }
        worker.trim_clean_pages(&pool);
        assert_eq!(worker.trim_cursor, Some(TabletId(10)));
        worker.trim_cursor = None;
        pool.write().config.label_cache_bytes = None;
        worker.trim_clean_pages(&pool);
        assert_eq!(worker.trim_cursor, None);
        pool.write().config.label_cache_bytes = Some(4);
        pool.write().set_poisoned();
        worker.trim_clean_pages(&pool);
        assert_eq!(worker.trim_cursor, None);
        assert_eq!(pinned.get(def.series_id), Some(def));
    }

    fn seed_scopes(v2: bool) -> CrashFs {
        seed_scopes_at(v2, 100)
    }

    fn seed_scopes_at(v2: bool, last_ts: i64) -> CrashFs {
        let fs = CrashFs::new();
        let mut pool = open_pool(fs.clone());
        if v2 {
            pool.enable_catalog_v2();
        }
        let slots = SlotRange::new(0, 63).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        let mut frames = Vec::new();
        for (i, scope) in SCOPES.into_iter().enumerate() {
            let n = i as u64 + 1;
            let seq = TabletSeq(n);
            let scope_id = ScopeId(scope);
            let origin = OriginSeq::new(EPOCH, seq, 0);
            let series_id = SeriesId::encode(SlotId(0), n).unwrap();
            let def = SeriesDef::new(
                scope_id,
                series_id,
                vec![CanonicalLabel::new("__name__", format!("metric_{n}")).unwrap()],
                origin,
            )
            .unwrap();
            frames.push(TabletReplicateFrame {
                tablet_id: TABLET,
                epoch: EPOCH,
                tablet_seq: seq,
                scope_id,
                sub_batch_id: SubBatchId(n.into()),
                payload_sha256: [n as u8; 32],
                piggybacked_committed_seq: seq,
                inline_series_defs: vec![def],
                samples: vec![TimedSample {
                    series_id,
                    timestamp_ms: if i + 1 == SCOPES.len() { last_ts } else { 100 },
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(n as f64),
                    origin,
                }],
                exemplars: Vec::new(),
            });
        }
        let result = pool.apply_node_replicate_batch(NodeReplicateBatch { frames });
        assert!(result.results.iter().all(|ack| ack.is_ok()));
        fs
    }

    fn assert_scope_rows(pool: &PersistentTabletPool<CrashFs, SimClock>) {
        let wm = ReadWatermark::new(EPOCH, TabletSeq(SCOPES.len() as u64));
        for (i, scope) in SCOPES.into_iter().enumerate() {
            let n = i as u64 + 1;
            let id = SeriesId::encode(SlotId(0), n).unwrap();
            let view = pool.open_read_view(TABLET, ScopeId(scope), wm).unwrap();
            let rows = view
                .query_series_samples(id, CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].value, SampleValue::Float(n as f64));
            assert_eq!(rows[0].origin, OriginSeq::new(EPOCH, TabletSeq(n), 0));
        }
    }

    #[test]
    fn idle_retry_trim_waits_for_snapshots_and_pending_writes() {
        let pool = Mutex::new(open_pool(seed_scopes(false)));
        let mut worker = OnlineMaintenance::default();
        worker.step(&pool).unwrap();
        worker.step(&pool).unwrap();
        let pin = pool.lock().tablets[&TABLET].retry_ledger.clone();
        assert_eq!(pin.len(), SCOPES.len());
        pool.lock().clock.advance_ms(pin.config().ttl_ms);
        assert!(!worker.step(&pool).unwrap().manifest_published);
        assert!(Arc::ptr_eq(
            &pin,
            &pool.lock().tablets[&TABLET].retry_ledger
        ));
        drop(pin);
        {
            let mut locked = pool.lock();
            let (mut staged, _) = locked.tablets[&TABLET].stage_for_wal();
            staged.slow_mut().retry_ledger = Some(Arc::new(
                RetryLedger::new(locked.config.ledger_config).unwrap(),
            ));
            locked.pending_tablets.insert(TABLET, (1, staged));
        }
        worker.step(&pool).unwrap();
        {
            let mut locked = pool.lock();
            assert_eq!(locked.tablets[&TABLET].retry_ledger.len(), SCOPES.len());
            locked.pending_tablets.remove(&TABLET);
            locked.tablets.get_mut(&TABLET).unwrap().fence.durable_seq.0 += 1;
        }
        worker.step(&pool).unwrap();
        {
            let mut locked = pool.lock();
            let state = locked.tablets.get_mut(&TABLET).unwrap();
            assert_eq!(state.retry_ledger.len(), SCOPES.len());
            state.fence.durable_seq = state.fence.committed_seq;
        }
        assert!(!worker.step(&pool).unwrap().manifest_published);
        assert!(pool.lock().tablets[&TABLET].retry_ledger.is_empty());
    }

    #[test]
    fn legacy_wal_checkpoint_preserves_compact_rows_and_future_origins_across_restart() {
        let scope = ScopeId(2);
        let slots = SlotRange::new(0, 63).unwrap();
        let group = ScopeGroupId::SHARED;
        let id = |local| SeriesId::encode(SlotId(0), local).unwrap();
        let rows = |time, seq| {
            (1..=64)
                .map(|n| TimedSample {
                    series_id: id(n),
                    timestamp_ms: time,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(n as f64),
                    origin: OriginSeq::new(EPOCH, seq, 0),
                })
                .collect::<Vec<_>>()
        };
        let replicate =
            |pool: &mut PersistentTabletPool<CrashFs, SimClock>, seq: TabletSeq, defs| {
                let outcome = pool.apply_node_replicate_batch(NodeReplicateBatch {
                    frames: vec![TabletReplicateFrame {
                        tablet_id: TABLET,
                        epoch: EPOCH,
                        tablet_seq: seq,
                        scope_id: scope,
                        sub_batch_id: SubBatchId(seq.0.into()),
                        payload_sha256: [seq.0 as u8; 32],
                        piggybacked_committed_seq: seq,
                        inline_series_defs: defs,
                        samples: rows(seq.0 as i64 * 1000, seq),
                        exemplars: Vec::new(),
                    }],
                });
                outcome.results[0].as_ref().unwrap();
            };
        for origin in [TabletSeq(1), TabletSeq(3)] {
            let fs = CrashFs::new();
            let mut pool = open_pool(fs.clone());
            pool.register_tablet(TabletRegistration::standard(
                group,
                TABLET,
                slots,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(group, TABLET, slots, EPOCH),
            ))
            .unwrap();
            let defs = (1..=64)
                .map(|n| {
                    SeriesDef::new(
                        scope,
                        id(n),
                        vec![CanonicalLabel::new("__name__", format!("series_{n}")).unwrap()],
                        OriginSeq::new(EPOCH, TabletSeq(1), 0),
                    )
                    .unwrap()
                })
                .collect();
            replicate(&mut pool, TabletSeq(1), defs);
            pool.sim_step_checkpoint_l0().unwrap();
            // Current admission rejects this mismatch. Exercise the actual WAL
            // decoder and replay path with a distinct time for the same series.
            let samples = rows(2000, origin);
            pool.append_wal_or_poison(&[(
                TABLET,
                EPOCH,
                TabletSeq(2),
                scope,
                WalRecordPayload::SecondaryReplicate {
                    recorded_at: MonoMillis(0),
                    sub_batch_id: SubBatchId(2),
                    payload_sha256: [2; 32],
                    piggybacked_committed_seq: TabletSeq(2),
                    inline_series_defs: vec![],
                    samples: samples.clone(),
                    exemplars: Vec::new(),
                },
            )])
            .unwrap();
            drop(pool);
            let fs = fs.crash_image().recover();
            let mut pool = open_pool(fs.clone());
            let fence = &pool.tablets[&TABLET].fence;
            assert_eq!(
                (fence.checkpoint_cut_seq, fence.committed_seq),
                (TabletSeq(1), TabletSeq(2))
            );
            assert_eq!(pool.compact_staging_rows(), 64);
            let pinned = pool.tablets[&TABLET].staging_samples.clone();
            let point = TimeRange::inclusive(2000, 2000).unwrap();
            let check = |pool: &PersistentTabletPool<CrashFs, SimClock>, seq, visible| {
                let found = pool
                    .query_scope_window_with_quota(
                        TABLET,
                        scope,
                        ReadWatermark::new(EPOCH, seq),
                        point,
                        64,
                    )
                    .unwrap()
                    .series_samples;
                if visible {
                    assert_eq!(found.len(), 64);
                    for sample in &samples {
                        assert_eq!(
                            found[&sample.series_id].as_slice(),
                            std::slice::from_ref(sample)
                        );
                    }
                } else {
                    assert!(found.is_empty());
                }
            };
            let future = origin > TabletSeq(2);
            check(&pool, TabletSeq(3), !future);
            // Publish a manifest even when the future origin pins the old cut.
            pool.enable_catalog_v2();
            let shared = Mutex::new(pool);
            let step = OnlineMaintenance::default().step(&shared).unwrap();
            assert!(step.manifest_published);
            assert_eq!(step.checkpoint_rows, if future { 0 } else { 64 });
            let pool = shared.into_inner();
            assert_eq!(pool.compact_staging_rows(), if future { 64 } else { 0 });
            assert_eq!(
                pool.tablets[&TABLET].fence.checkpoint_cut_seq,
                if future { TabletSeq(1) } else { TabletSeq(2) }
            );
            assert_eq!(pinned.compact_len(), 64);
            assert!(pinned
                .iter()
                .map(|(_, row)| row.into_owned())
                .eq(samples.iter().cloned()));
            check(&pool, TabletSeq(3), !future);
            drop(pool);
            let fs = fs.crash_image().recover();
            let mut pool = open_pool(fs.clone());
            check(&pool, TabletSeq(3), !future);
            if future {
                assert_eq!(pool.tablets[&TABLET].fence.checkpoint_cut_seq, TabletSeq(1));
                assert_eq!(pool.compact_staging_rows(), 64);
                replicate(&mut pool, TabletSeq(3), vec![]);
                check(&pool, TabletSeq(2), false);
                check(&pool, TabletSeq(3), true);
                let shared = Mutex::new(pool);
                assert_eq!(
                    OnlineMaintenance::default()
                        .step(&shared)
                        .unwrap()
                        .checkpoint_rows,
                    128
                );
                drop(shared);
                pool = open_pool(fs.crash_image().recover());
                check(&pool, TabletSeq(2), false);
            }
            assert_eq!(pool.compact_staging_rows(), 0);
            check(&pool, TabletSeq(3), true);
            check(&pool, TabletSeq(1), !future);
        }
    }

    fn replay_sample(seq: u64, index: u32, value: f64) -> TimedSample {
        TimedSample {
            series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
            timestamp_ms: 1000 + i64::from(index),
            start_timestamp_ms: value as i64,
            value: SampleValue::Float(value),
            origin: OriginSeq::new(EPOCH, TabletSeq(seq), index),
        }
    }

    fn pool_with_two_l0(fs: CrashFs, scope: ScopeId) -> PersistentTabletPool<CrashFs, SimClock> {
        let mut pool = open_pool(fs);
        let slots = SlotRange::new(0, 63).unwrap();
        let group = ScopeGroupId::SHARED;
        pool.register_tablet(TabletRegistration::standard(
            group,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(group, TABLET, slots, EPOCH),
        ))
        .unwrap();
        for seq in [1, 2] {
            let sample = replay_sample(seq, 0, seq as f64 * 10.0);
            let mut defs = Vec::new();
            if seq == 1 {
                defs.push(
                    SeriesDef::new(
                        scope,
                        sample.series_id,
                        vec![CanonicalLabel::new("__name__", "replayed").unwrap()],
                        OriginSeq::new(EPOCH, TabletSeq(1), 0),
                    )
                    .unwrap(),
                );
            }
            let result = pool.apply_node_replicate_batch(NodeReplicateBatch {
                frames: vec![TabletReplicateFrame {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    tablet_seq: TabletSeq(seq),
                    scope_id: scope,
                    sub_batch_id: SubBatchId(seq.into()),
                    payload_sha256: [seq as u8; 32],
                    piggybacked_committed_seq: TabletSeq(seq),
                    inline_series_defs: defs,
                    samples: vec![sample],
                    exemplars: Vec::new(),
                }],
            });
            result.results[0].as_ref().unwrap();
            pool.sim_step_checkpoint_l0().unwrap();
        }
        pool
    }

    fn replay_record(
        scope: ScopeId,
        seq: u64,
        samples: Vec<TimedSample>,
    ) -> (TabletId, Epoch, TabletSeq, ScopeId, WalRecordPayload) {
        (
            TABLET,
            EPOCH,
            TabletSeq(seq),
            scope,
            WalRecordPayload::SecondaryReplicate {
                recorded_at: MonoMillis(0),
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq as u8; 32],
                piggybacked_committed_seq: TabletSeq(seq),
                inline_series_defs: Vec::new(),
                samples,
                exemplars: Vec::new(),
            },
        )
    }

    #[test]
    fn large_replayed_checkpoint_does_not_jump_a_matching_origin_still_in_l0() {
        // Splitting only L0 #1 leaves the matching origin in #2.
        check_large_replay(2, 1, 2);
    }

    #[test]
    fn replay_can_write_direct_l1_when_the_matching_l0_was_split_this_turn() {
        // Either consume both L0s, or consume just #1 and leave the
        // unrelated origin in #2. Neither case needs a new L0.
        check_large_replay(2, 2, 0);
        check_large_replay(1, 1, 1);
    }

    fn check_large_replay(origin: u64, split_batch: usize, expected_l0: usize) {
        let fs = CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 2 << 20,
            max_total_bytes: 8 << 20,
            ..Default::default()
        });
        let scope = ScopeId(3);
        let mut pool = pool_with_two_l0(fs.clone(), scope);
        let samples = (0..=SMALL_MERGE_ROWS as u32)
            .map(|index| replay_sample(origin, index, 30.0))
            .collect();
        pool.append_wal_or_poison(&[replay_record(scope, 3, samples)])
            .unwrap();
        drop(pool);
        let fs = fs.crash_image().recover();
        let mut pool = open_pool(fs.clone());
        pool.enable_catalog_v2();
        pool.config.planner_config.max_l0_batch = split_batch;
        *pool.tier_classifier_mut() =
            ScopeTierClassifier::new(crate::compaction::ScopeTierConfig {
                small_to_medium_series: 3,
                ..Default::default()
            })
            .unwrap();
        let verify = |pool: &PersistentTabletPool<CrashFs, SimClock>| {
            // At the first timestamp the later tie beats #2, but an older
            // origin cannot. All other timestamps occur only in the replay.
            let first = replay_sample(2, 0, if origin == 2 { 30.0 } else { 20.0 });
            let view = pool
                .open_read_view(TABLET, scope, ReadWatermark::new(EPOCH, TabletSeq(3)))
                .unwrap();
            let rows = view
                .query_series_samples(first.series_id, CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(rows.len(), SMALL_MERGE_ROWS as usize + 1);
            assert_eq!(rows[0], first);
            assert_eq!(
                rows.last().unwrap(),
                &replay_sample(origin, SMALL_MERGE_ROWS as u32, 30.0)
            );
        };
        verify(&pool);
        let shared = Mutex::new(pool);
        let mut worker = OnlineMaintenance::default();
        let step = worker.step(&shared).unwrap();
        assert_eq!(step.l0_splits, 1);
        assert_eq!(step.checkpoint_rows, SMALL_MERGE_ROWS as usize + 1);
        assert_eq!(
            shared.lock().l0_part_ids(TABLET).unwrap().len(),
            expected_l0
        );
        verify(&shared.lock());
        drop(shared);
        let pool = Mutex::new(open_pool(fs.crash_image().recover()));
        verify(&pool.lock());
        OnlineMaintenance::default().step(&pool).unwrap();
        verify(&pool.lock());
    }

    #[test]
    fn later_frame_wins_over_future_origin_in_l0_across_two_cuts_and_restart() {
        let fs = CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 16 << 20,
            max_total_bytes: 32 << 20,
            ..Default::default()
        });
        let scope = ScopeId(3);
        let mut pool = pool_with_two_l0(fs.clone(), scope);
        // Frame 3 fills the first cut. Its first row ties L0 #2, forcing
        // another L0, and its second row shares frame 4's future origin.
        let first = (0..CHECKPOINT_ROWS_PER_TABLET as u32)
            .map(|index| {
                let seq = match index {
                    0 => 2,
                    1 => 4,
                    _ => 3,
                };
                replay_sample(seq, index, 30.0)
            })
            .collect();
        let second = (0..=SMALL_MERGE_ROWS as u32)
            .map(|index| replay_sample(4, index, 40.0))
            .collect();
        pool.append_wal_or_poison(&[
            replay_record(scope, 3, first),
            replay_record(scope, 4, second),
        ])
        .unwrap();
        drop(pool);

        let fs = fs.crash_image().recover();
        let mut pool = open_pool(fs.clone());
        pool.enable_catalog_v2();
        pool.config.planner_config.max_l0_batch = 1;
        let shared = Mutex::new(pool);
        let mut worker = OnlineMaintenance::default();
        let verify = |pool: &PersistentTabletPool<CrashFs, SimClock>| {
            let expected = replay_sample(4, 1, 40.0);
            let view = pool
                .open_read_view(TABLET, scope, ReadWatermark::new(EPOCH, TabletSeq(4)))
                .unwrap();
            let point = TimeRange::inclusive(expected.timestamp_ms, expected.timestamp_ms).unwrap();
            assert_eq!(
                view.query_series_samples(expected.series_id, point)
                    .unwrap(),
                [expected]
            );
        };
        let step = worker.step(&shared).unwrap();
        assert_eq!(step.l0_splits, 1);
        assert_eq!(step.checkpoint_rows, CHECKPOINT_ROWS_PER_TABLET);
        {
            let pool = shared.lock();
            let state = &pool.tablets[&TABLET];
            assert_eq!(state.fence.checkpoint_cut_seq, TabletSeq(3));
            assert!(state.replay_frames.is_none());
            assert_eq!(state.l0_parts.len(), 2);
            verify(&pool);
        }
        let after_first_cut = fs.crash_image();
        // Only L0 #2 is split. The matching row in frame 3's L0 must not
        // override frame 4 just because the latter has no replay marker.
        let step = worker.step(&shared).unwrap();
        assert_eq!(step.l0_splits, 1);
        assert_eq!(step.checkpoint_rows, SMALL_MERGE_ROWS as usize + 1);
        let pool = shared.into_inner();
        verify(&pool);
        assert_eq!(pool.l0_part_ids(TABLET).unwrap().len(), 2);
        drop(pool);
        let recovered = open_pool(fs.crash_image().recover());
        assert_eq!(
            recovered.tablets[&TABLET].fence.checkpoint_cut_seq,
            TabletSeq(4)
        );
        verify(&recovered);

        // A restart between cuts only replays the ordinary frame 4.
        let mut restarted = open_pool(after_first_cut.recover());
        restarted.config.planner_config.max_l0_batch = 1;
        let shared = Mutex::new(restarted);
        let step = OnlineMaintenance::default().step(&shared).unwrap();
        assert_eq!(step.checkpoint_rows, SMALL_MERGE_ROWS as usize + 1);
        verify(&shared.lock());
    }

    #[test]
    fn aligned_checkpoint_preserves_versions_and_replays_wal_after_a_failed_barrier() {
        let fs = CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 2 << 20,
            max_total_bytes: 8 << 20,
            ..Default::default()
        });
        let mut pool = open_pool(fs.clone());
        pool.enable_catalog_v2();
        let slots = SlotRange::new(0, 63).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        let scope = ScopeId(3);
        let series_id = SeriesId::encode(SlotId(0), 1).unwrap();
        let first = TabletSeq(1);
        let last = TabletSeq(2);
        let def = SeriesDef::new(
            scope,
            series_id,
            vec![CanonicalLabel::new("__name__", "aligned").unwrap()],
            OriginSeq::new(EPOCH, first, 0),
        )
        .unwrap();
        let row = |seq: TabletSeq, index: u32| TimedSample {
            series_id,
            timestamp_ms: i64::from(index),
            start_timestamp_ms: 0,
            value: SampleValue::Float(seq.0 as f64),
            origin: OriginSeq::new(EPOCH, seq, index),
        };
        let count = SMALL_MERGE_ROWS as u32;
        let frame = |seq: TabletSeq, samples, inline_series_defs| TabletReplicateFrame {
            tablet_id: TABLET,
            epoch: EPOCH,
            tablet_seq: seq,
            scope_id: scope,
            sub_batch_id: SubBatchId(seq.0.into()),
            payload_sha256: [seq.0 as u8; 32],
            piggybacked_committed_seq: seq,
            inline_series_defs,
            samples,
            exemplars: Vec::new(),
        };
        let receipts = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![
                frame(
                    first,
                    (0..count).map(|i| row(first, i)).collect(),
                    vec![def],
                ),
                frame(last, vec![row(last, 0)], Vec::new()),
            ],
        });
        for ack in receipts.results {
            ack.unwrap();
        }
        let before = pool.manifest_seq();
        let path = Path::new(ROOT).join(l1_part_filename(pool.next_part_id));
        drop(pool);
        let verify = |pool: &PersistentTabletPool<CrashFs, SimClock>, through: TabletSeq| {
            for seq in (first.0..=through.0).map(TabletSeq) {
                let view = pool
                    .open_read_view(TABLET, scope, ReadWatermark::new(EPOCH, seq))
                    .unwrap();
                let rows = view
                    .query_series_samples(series_id, CoverageManifest::ALL_TIME)
                    .unwrap();
                assert_eq!(rows.len(), count as usize);
                assert_eq!(rows[0], row(seq, 0));
                assert_eq!(rows.last().unwrap(), &row(first, count - 1));
            }
        };
        let rule = Rule::once(Op::SyncAll, PathMatch::Exact(path), Action::SyncFailure);
        let faulty = FaultFs::new(fs.clone(), 1, vec![rule]).unwrap();
        let failed = Mutex::new(open_pool(faulty.clone()));
        let mut yields = 0;
        assert!(matches!(
            OnlineMaintenance::default().step_with_pacing(&failed, || {
                assert!(failed.try_lock().is_some());
                yields += 1;
            }),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(yields, 2);
        assert_eq!(faulty.faults().len(), 1);
        drop(failed);
        let fs = fs.crash_image().recover();
        let recovered = open_pool(fs.clone());
        assert_eq!(recovered.manifest_seq(), before);
        assert!(recovered.l1_parts(TABLET).unwrap().is_empty());
        verify(&recovered, last);
        let pool = Mutex::new(recovered);
        let mut yields = 0;
        let step = OnlineMaintenance::default()
            .step_with_pacing(&pool, || {
                let mut guard = pool
                    .try_lock()
                    .expect("a foreground writer must be able to enter");
                assert_eq!(guard.manifest_seq(), before);
                assert!(guard.l1_parts(TABLET).unwrap().is_empty());
                yields += 1;
                let seq = TabletSeq(last.0 + yields);
                let receipts = guard.apply_node_replicate_batch(NodeReplicateBatch {
                    frames: vec![frame(seq, vec![row(seq, 0)], Vec::new())],
                });
                assert_eq!(receipts.results.len(), 1);
                for ack in receipts.results {
                    ack.unwrap();
                }
            })
            .unwrap();
        // Encode and sync L1, one directory pack, one metadata pack, then the
        // pre-publication directory sync and the atomic root replacement.
        assert_eq!(yields, 6);
        assert_eq!(
            (step.checkpoint_parts, step.checkpoint_rows),
            (1, count as usize + 1)
        );
        let through = TabletSeq(last.0 + yields);
        verify(&pool.lock(), through);
        drop(pool);
        let recovered = open_pool(fs.crash_image().recover());
        assert!(recovered.l0_part_ids(TABLET).unwrap().is_empty());
        assert_eq!(recovered.l1_parts(TABLET).unwrap().len(), 1);
        verify(&recovered, through);
    }

    #[test]
    fn direct_l1_rejects_small_partial_mixed_scope_or_wide_checkpoints() {
        let classifier = ScopeTierClassifier::new(Default::default()).unwrap();
        let first = ReadWatermark::new(EPOCH, TabletSeq(1));
        let last = ReadWatermark::new(EPOCH, TabletSeq(2));
        let sample = TimedSample {
            series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
            timestamp_ms: 0,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(EPOCH, TabletSeq(2), 0),
        };
        let l0 = BTreeMap::new();
        let fits = |rows: &mut ScopeRows, watermark| {
            prepare_single_l1(rows, watermark, &classifier, Some(1000), &l0)
        };
        let mut by_scope = ScopeRows::from([(
            ScopeId(1),
            L0ScopeInput {
                samples: vec![sample.clone(); SMALL_MERGE_ROWS as usize],
                exemplars: Vec::new(),
            },
        )]);
        assert!(!fits(&mut by_scope, last));
        by_scope
            .get_mut(&ScopeId(1))
            .unwrap()
            .samples
            .push(sample.clone());
        assert!(fits(&mut by_scope, last));
        let small = ScopeTierClassifier::new(crate::compaction::ScopeTierConfig {
            small_to_medium_series: SMALL_MERGE_ROWS / 2,
            ..Default::default()
        })
        .unwrap();
        assert!(prepare_single_l1(&mut by_scope, last, &small, None, &l0));
        assert!(!fits(&mut by_scope, first));
        by_scope.get_mut(&ScopeId(1)).unwrap().samples[0].timestamp_ms = 1000;
        assert!(!fits(&mut by_scope, last));
        by_scope.get_mut(&ScopeId(1)).unwrap().samples[0].timestamp_ms = 999;
        assert!(fits(&mut by_scope, last));
        by_scope.insert(
            ScopeId(2),
            L0ScopeInput {
                samples: vec![sample],
                exemplars: Vec::new(),
            },
        );
        assert!(!fits(&mut by_scope, last));
    }

    #[test]
    fn direct_l1_accepts_disjoint_remaining_l0_sections() {
        let classifier = ScopeTierClassifier::new(Default::default()).unwrap();
        let scope = ScopeId(3);
        let mark = ReadWatermark::new(EPOCH, TabletSeq(4));
        let sample = replay_sample(4, 0, 40.0);
        let mut rows = ScopeRows::from([(
            scope,
            L0ScopeInput {
                samples: vec![sample; SMALL_MERGE_ROWS as usize + 1],
                exemplars: Vec::new(),
            },
        )]);
        let mut fits = |old_scope, old_row| {
            let (_, part) = crate::l0_part::encode_l0_part_bytes(
                1,
                TABLET,
                BTreeMap::from([(old_scope, vec![old_row])]),
                L0_FAST_ZSTD_LEVEL,
            )
            .unwrap();
            let remaining = BTreeMap::from([(1, part)]);
            prepare_single_l1(&mut rows, mark, &classifier, None, &remaining)
        };
        let old = replay_sample(4, 0, 30.0);
        assert!(!fits(scope, old.clone()));
        assert!(fits(ScopeId(2), old.clone()));
        assert!(fits(scope, replay_sample(3, 0, 30.0)));
        let mut other_time = old.clone();
        other_time.timestamp_ms += 1;
        assert!(fits(scope, other_time));
        let mut other_series = old;
        other_series.series_id = SeriesId::encode(SlotId(0), 2).unwrap();
        assert!(fits(scope, other_series));
    }

    #[test]
    fn direct_l1_counts_distinct_series_only_when_the_row_bound_is_inconclusive() {
        let classifier = ScopeTierClassifier::new(crate::compaction::ScopeTierConfig {
            small_to_medium_series: 3,
            ..Default::default()
        })
        .unwrap();
        let scope = ScopeId(1);
        let mark = ReadWatermark::new(EPOCH, TabletSeq(1));
        assert_eq!(classifier.policy_for_scope(scope).s_max, 3);
        let row = |local, value| TimedSample {
            series_id: SeriesId::encode(SlotId(0), local).unwrap(),
            timestamp_ms: 1,
            start_timestamp_ms: 0,
            value: SampleValue::Float(value),
            origin: OriginSeq::new(EPOCH, TabletSeq(1), 0),
        };
        let mut samples = vec![row(3, 0.0); SMALL_MERGE_ROWS as usize];
        samples.extend([row(2, 1.0), row(1, 2.0), row(2, 3.0)]);
        let mut by_scope = ScopeRows::from([(
            scope,
            L0ScopeInput {
                samples,
                exemplars: Vec::new(),
            },
        )]);
        let l0 = BTreeMap::new();
        assert!(prepare_single_l1(
            &mut by_scope,
            mark,
            &classifier,
            None,
            &l0
        ));
        let sorted = &mut by_scope.get_mut(&scope).unwrap().samples;
        assert_eq!(&sorted[..3], &[row(1, 2.0), row(2, 1.0), row(2, 3.0)]);
        assert_eq!(sorted.len(), SMALL_MERGE_ROWS as usize + 3);
        sorted.insert(0, row(4, 4.0));
        assert!(!prepare_single_l1(
            &mut by_scope,
            mark,
            &classifier,
            None,
            &l0
        ));
        assert_eq!(by_scope[&scope].samples.last().unwrap(), &row(4, 4.0));
    }

    #[test]
    fn online_split_keeps_distant_history_and_current_writes_in_mergeable_windows() {
        let week = 7 * 86_400_000;
        for v2 in [false, true] {
            for (span, count) in [(week - 1, 1), (week, 2), (18 * 86_400_000, 2)] {
                let fs = seed_scopes_at(v2, 100 + span);
                let pool = Mutex::new(open_pool(fs.clone()));
                let mut worker = OnlineMaintenance::default();
                assert_eq!(worker.step(&pool).unwrap().checkpoint_parts, 1);
                let before = pool.lock().manifest_seq();
                assert_eq!(worker.step(&pool).unwrap().l0_splits, 1);
                drop(pool);
                let recovered = open_pool(fs.crash_image().recover());
                assert_eq!(recovered.manifest_seq(), before + 1);
                let windows: Vec<_> = recovered
                    .l1_parts(TABLET)
                    .unwrap()
                    .into_iter()
                    .filter(|part| part.scope_id == ScopeId(3))
                    .map(|part| part.time_window)
                    .collect();
                let emitted = if v2 { count } else { 1 };
                assert_eq!(windows.len(), emitted);
                assert_eq!(
                    worker.merge_turns[&TABLET].new_files as usize,
                    initial_merge_phase(TABLET) as usize
                        + recovered.l1_parts(TABLET).unwrap().len()
                );
                if v2 {
                    assert!(windows
                        .iter()
                        .all(|window| window.max_ts - window.min_ts < week));
                }
                assert_eq!(windows.iter().map(|window| window.min_ts).min(), Some(100));
                assert_eq!(
                    windows.iter().map(|window| window.max_ts).max(),
                    Some(100 + span)
                );
                assert_scope_rows(&recovered);
            }
        }
    }

    fn paced_store(fs: CrashFs) -> PersistentTabletPool<CrashFs, SimClock> {
        let config = TabletPoolConfig {
            label_cache_bytes: Some(1 << 20),
            ..TabletPoolConfig::default()
        };
        PersistentTabletPool::open(fs, ROOT, Arc::new(SimClock::default()), config).unwrap()
    }

    fn paced_seed() -> (CrashFs, Mutex<PersistentTabletPool<CrashFs, SimClock>>) {
        let fs = CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 4 << 20,
            max_total_bytes: 32 << 20,
            max_nodes: 2048,
        });
        let mut pool = paced_store(fs.clone());
        pool.enable_catalog_v2();
        let slots = SlotRange::new(0, 63).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        (fs, Mutex::new(pool))
    }

    fn paced_row(seq: u64, timestamp_ms: i64) -> TimedSample {
        tenant_row(1, seq, timestamp_ms)
    }

    fn tenant_row(tenant: u64, seq: u64, timestamp_ms: i64) -> TimedSample {
        TimedSample {
            series_id: SeriesId::encode(SlotId(0), tenant).unwrap(),
            timestamp_ms,
            start_timestamp_ms: timestamp_ms - 1,
            value: SampleValue::Float(timestamp_ms as f64),
            origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
        }
    }

    fn append_paced(
        pool: &Mutex<PersistentTabletPool<CrashFs, SimClock>>,
        worker: &mut OnlineMaintenance,
        seq: u64,
        times: impl IntoIterator<Item = i64>,
    ) -> OnlineMaintenanceStep {
        let count = stage_paced(pool, seq, 1, times);
        let step = worker.step(pool).unwrap();
        assert_eq!(step.checkpoint_rows, count);
        step
    }

    fn stage_paced(
        pool: &Mutex<PersistentTabletPool<CrashFs, SimClock>>,
        seq: u64,
        tenant: u64,
        times: impl IntoIterator<Item = i64>,
    ) -> usize {
        let scope = ScopeId(2 + tenant as u32);
        let row = tenant_row(tenant, seq, 1);
        let definition = SeriesDef::new(
            scope,
            row.series_id,
            vec![CanonicalLabel::new("__name__", "paced").unwrap()],
            row.origin,
        )
        .unwrap();
        let samples: Vec<_> = times
            .into_iter()
            .map(|time| tenant_row(tenant, seq, time))
            .collect();
        let count = samples.len();
        let frame = TabletReplicateFrame {
            tablet_id: TABLET,
            epoch: EPOCH,
            tablet_seq: TabletSeq(seq),
            scope_id: scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            piggybacked_committed_seq: TabletSeq(seq),
            inline_series_defs: (seq == tenant).then_some(definition).into_iter().collect(),
            samples,
            exemplars: Vec::new(),
        };
        let result = pool.lock().apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame],
        });
        assert_eq!(result.results.len(), 1);
        result.results.into_iter().next().unwrap().unwrap();
        count
    }

    fn check_paced_cut(
        state: &PersistentTabletPool<CrashFs, SimClock>,
        cut: u64,
        expected: impl Iterator<Item = TimedSample>,
    ) {
        check_tenant_cut(state, 1, cut, expected);
    }

    fn check_tenant_cut(
        state: &PersistentTabletPool<CrashFs, SimClock>,
        tenant: u64,
        cut: u64,
        expected: impl Iterator<Item = TimedSample>,
    ) {
        let view = state
            .open_read_view(
                TABLET,
                ScopeId(2 + tenant as u32),
                ReadWatermark::new(EPOCH, TabletSeq(cut)),
            )
            .unwrap();
        let rows = view
            .query_series_samples(
                tenant_row(tenant, 1, 1).series_id,
                CoverageManifest::ALL_TIME,
            )
            .unwrap();
        assert!(rows.into_iter().eq(expected), "wrong at cut {cut}");
    }

    #[test]
    fn learners_do_not_exhaust_checkpoint_visits_before_wraparound() {
        let (_, pool) = paced_seed();
        for offset in 0..TABLETS_PER_STEP {
            let id = TabletId(2 + offset as u64);
            let slot = 64 + offset as u16;
            let slots = SlotRange::new(slot, slot).unwrap();
            let group = ScopeGroupId::SHARED;
            pool.lock()
                .register_tablet(TabletRegistration::standard(
                    group,
                    id,
                    slots,
                    EPOCH,
                    TabletRole::Learner,
                    CoverageManifest::new_full(group, id, slots, EPOCH),
                ))
                .unwrap();
        }
        let count = stage_paced(&pool, 1, 1, [10, 11]);
        let mut worker = OnlineMaintenance {
            after: Some(TABLET),
            ..OnlineMaintenance::default()
        };
        assert_eq!(pool.lock().maintenance_backlog().0, count as u64);
        let step = worker.step(&pool).unwrap();
        assert_eq!(step.tablet_probes, TABLETS_PER_STEP + 1);
        assert_eq!(step.tablets_examined, 1);
        assert_eq!(step.checkpoint_rows, count);
        assert_eq!(pool.lock().maintenance_backlog().0, 0);
        check_paced_cut(
            &pool.lock(),
            1,
            [10, 11].into_iter().map(|t| paced_row(1, t)),
        );
    }

    #[test]
    fn committed_staging_gets_spare_visits_without_starving_the_ring() {
        let (_, pool) = paced_seed();
        let template = pool.lock().tablets[&TABLET].clone();
        let mut tablets = BTreeMap::new();
        for id in 1..=17 {
            let mut state = template.clone();
            state.fence.tablet_id = TabletId(id);
            // 5..=8 have only an uncommitted tail. Keep 9..=17 dirty
            // throughout the simulation, even after they have been visited.
            if id >= 5 {
                state
                    .staging_samples
                    .extend_batch(ScopeId(3), &[paced_row(1, 10)]);
                state.fence.durable_seq = TabletSeq(1);
            }
            if id >= 9 {
                state.fence.committed_seq = TabletSeq(1);
            }
            tablets.insert(TabletId(id), state);
        }
        let mut worker = OnlineMaintenance::default();
        let mut visit = || {
            let (probes, selected) = worker.visits(&tablets);
            assert!(probes <= TABLET_PROBES_PER_STEP);
            selected.map(|(id, _)| id.0).collect::<Vec<_>>()
        };
        assert_eq!(visit(), [1, 2, 3, 4, 9, 10, 11, 12]);
        assert_eq!(visit(), [5, 6, 7, 8, 9, 10, 11, 12]);
        assert_eq!(visit(), [13, 14, 15, 16, 17, 9, 10, 11]);

        // Even a run of entirely ineligible probes must advance the cursor.
        for state in tablets.values_mut().take(TABLET_PROBES_PER_STEP) {
            state.fence.fenced_epoch = Epoch(2);
        }
        let mut worker = OnlineMaintenance::default();
        let (probes, selected) = worker.visits(&tablets);
        assert_eq!(probes, TABLET_PROBES_PER_STEP);
        assert_eq!(selected.count(), 0);
        assert_eq!(worker.after, Some(TabletId(16)));
        let (_, mut selected) = worker.visits(&tablets);
        assert_eq!(selected.next().unwrap().0, TabletId(17));
    }

    #[test]
    fn adjacent_tablets_spread_their_first_small_checkpoint_splits() {
        check_split_phases(1);
    }

    #[test]
    fn round_robin_placement_keeps_small_checkpoint_splits_spread() {
        for nodes in 3..=6 {
            check_split_phases(nodes);
        }
    }

    fn check_split_phases(stride: u64) {
        const TABLETS: usize = 2 * TABLETS_PER_STEP;
        let fs = CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 4 << 20,
            max_total_bytes: 32 << 20,
            max_nodes: 4096,
        });
        let mut pool = paced_store(fs.clone());
        pool.enable_catalog_v2();
        let scope = ScopeId(3);
        let group = ScopeGroupId::SHARED;
        let tablets = || (0..TABLETS as u64).map(|index| TabletId(1 + index * stride));
        let series = |tablet: TabletId| SeriesId::encode(SlotId(tablet.0 as u16), 1).unwrap();
        for tablet in tablets() {
            let slots = SlotRange::new(tablet.0 as u16, tablet.0 as u16).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                group,
                tablet,
                slots,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(group, tablet, slots, EPOCH),
            ))
            .unwrap();
        }
        let pool = Mutex::new(pool);
        let mut worker = OnlineMaintenance::default();
        let point = |tablet: TabletId, seq: u64, old: bool| {
            let time = seq as i64 + if old { 0 } else { 9 * 86_400_000 };
            TimedSample {
                series_id: series(tablet),
                origin: OriginSeq::new(EPOCH, TabletSeq(seq), u32::from(!old)),
                ..paced_row(seq, time)
            }
        };
        let mut splits = Vec::new();
        for seq in 1..=24 {
            let frames = tablets()
                .map(|tablet| {
                    let origin = OriginSeq::new(EPOCH, TabletSeq(seq), 0);
                    let def = SeriesDef::new(
                        scope,
                        series(tablet),
                        vec![
                            CanonicalLabel::new("__name__", format!("paced_{}", tablet.0)).unwrap(),
                        ],
                        origin,
                    )
                    .unwrap();
                    TabletReplicateFrame {
                        tablet_id: tablet,
                        epoch: EPOCH,
                        tablet_seq: TabletSeq(seq),
                        scope_id: scope,
                        sub_batch_id: SubBatchId((seq * 32 + tablet.0).into()),
                        payload_sha256: [seq as u8; 32],
                        piggybacked_committed_seq: TabletSeq(seq),
                        inline_series_defs: (seq == 1).then_some(def).into_iter().collect(),
                        samples: vec![point(tablet, seq, true), point(tablet, seq, false)],
                        exemplars: Vec::new(),
                    }
                })
                .collect();
            let outcome = pool
                .lock()
                .apply_node_replicate_batch(NodeReplicateBatch { frames });
            assert_eq!(outcome.results.len(), TABLETS);
            for result in outcome.results {
                result.unwrap();
            }
            let mut total = 0;
            for _ in 0..TABLETS / TABLETS_PER_STEP {
                let step = worker.step(&pool).unwrap();
                assert_eq!(step.checkpoint_rows, 2 * TABLETS_PER_STEP);
                total += step.l0_splits;
            }
            splits.push(total);
        }
        // The default four-file batch should keep its phase beyond the
        // first split, even as the two time windows are merged independently.
        assert_eq!(splits[0], 0);
        assert_eq!(splits[1..], [TABLETS / 4; 23], "stride {stride}");
        drop(pool);
        let restored = paced_store(fs.crash_image().recover());
        for tablet in tablets() {
            for cut in [7, 24] {
                let view = restored
                    .open_read_view(tablet, scope, ReadWatermark::new(EPOCH, TabletSeq(cut)))
                    .unwrap();
                let actual = view
                    .query_series_samples(series(tablet), CoverageManifest::ALL_TIME)
                    .unwrap();
                let expected = [true, false]
                    .into_iter()
                    .flat_map(|old| (1..=cut).map(move |seq| point(tablet, seq, old)));
                assert!(
                    actual.into_iter().eq(expected),
                    "tablet {tablet:?} cut {cut}"
                );
            }
        }
    }

    #[test]
    fn paced_shared_splits_do_not_outgrow_the_merge_cadence() {
        let (fs, pool) = paced_seed();
        let mut worker = OnlineMaintenance::default();
        let width = SMALL_MERGE_ROWS as i64 / 8 + 1;
        let times = |wave: u64| (wave as i64 - 1) * width + 1..=wave as i64 * width;
        let mut merges = 0;
        for wave in 1..=240 {
            for tenant in 1..=2 {
                stage_paced(&pool, 2 * (wave - 1) + tenant, tenant, times(wave));
            }
            let step = worker.step(&pool).unwrap();
            assert_eq!(step.checkpoint_rows, 2 * width as usize);
            merges += step.l1_merges;
            if wave % 20 == 0 {
                let state = pool.lock();
                let files = state.l1_parts(TABLET).unwrap();
                let counts = [3, 4].map(|id| {
                    files
                        .iter()
                        .filter(|part| part.scope_id == ScopeId(id))
                        .count()
                });
                assert!(
                    counts.iter().all(|&count| count <= 8),
                    "wave {wave}, {merges} merges, {counts:?} files"
                );
                assert!(state.l0_part_ids(TABLET).unwrap().len() <= 2 * L0_INPUTS_PER_TABLET);
            }
        }
        drop(pool);
        let recovered = paced_store(fs.crash_image().recover());
        for tenant in 1..=2 {
            for cut in [1, 8, 99, 200, 480] {
                let expected = (1..=240)
                    .filter_map(|wave| {
                        let seq = 2 * (wave - 1) + tenant;
                        (seq <= cut).then_some((wave, seq))
                    })
                    .flat_map(|(wave, seq)| {
                        times(wave).map(move |time| tenant_row(tenant, seq, time))
                    });
                check_tenant_cut(&recovered, tenant, cut, expected);
            }
        }
    }

    #[test]
    fn shared_revisit_cannot_keep_an_l0_pending_by_ingesting_direct_l1s() {
        let (fs, pool) = paced_seed();
        let mut worker = OnlineMaintenance::default();
        let gap = 8 * 86_400_000i64;
        stage_paced(&pool, 1, 1, [gap]);
        stage_paced(&pool, 2, 2, [gap]);
        worker.step(&pool).unwrap();
        assert_eq!(worker.step(&pool).unwrap().l0_splits, 1);
        for seq in 3..=8 {
            append_paced(&pool, &mut worker, seq, [(seq as i64 - 1) * gap]);
            assert_eq!(worker.step(&pool).unwrap().l0_splits, 1);
        }
        let width = SMALL_MERGE_ROWS as i64 + 1;
        let recent = |seq: u64| {
            let start = 9 * gap + (seq as i64 - 9) * width;
            start..start + width
        };
        for seq in 9..=10 {
            append_paced(&pool, &mut worker, seq, recent(seq));
        }
        assert_eq!(pool.lock().l1_parts(TABLET).unwrap().len(), 10);
        stage_paced(&pool, 11, 1, [8 * gap]);
        stage_paced(&pool, 12, 2, [8 * gap]);
        assert_eq!(worker.step(&pool).unwrap().l1_merges, 0);
        assert_eq!(pool.lock().l0_part_ids(TABLET).unwrap().len(), 1);
        let mut splits = 0;
        for seq in 13..=17 {
            splits += append_paced(&pool, &mut worker, seq, recent(seq)).l0_splits;
        }
        assert_eq!(splits, 1);
        assert!(pool.lock().l0_part_ids(TABLET).unwrap().is_empty());
        drop(pool);
        let restored = paced_store(fs.crash_image().recover());
        for cut in [10, 12, 17] {
            let expected = std::iter::once(paced_row(1, gap))
                .chain((3..=8).map(|seq| paced_row(seq, (seq as i64 - 1) * gap)))
                .chain(std::iter::once(paced_row(11, 8 * gap)))
                .chain(
                    (9..=10)
                        .chain(13..=17)
                        .flat_map(|seq| recent(seq).map(move |time| paced_row(seq, time))),
                )
                .filter(|row| row.origin.tablet_seq <= cut);
            check_paced_cut(&restored, cut, expected);
            check_tenant_cut(
                &restored,
                2,
                cut,
                [tenant_row(2, 2, gap), tenant_row(2, 12, 8 * gap)]
                    .into_iter()
                    .filter(|row| row.origin.tablet_seq <= cut),
            );
        }
    }

    #[test]
    fn paced_shared_revisit_protects_the_interleaved_scope_first() {
        let width = SMALL_MERGE_ROWS as i64 + 1;
        let late = 18_000 + 7 * 86_400_000 - 1;
        for reboot in [false, true] {
            let (fs, mut pool) = paced_seed();
            let mut worker = OnlineMaintenance::default();
            for tenant in 1..=2 {
                stage_paced(&pool, tenant, tenant, 1..=width);
            }
            worker.step(&pool).unwrap();
            for tenant in 1..=2 {
                stage_paced(&pool, 2 + tenant, tenant, 20_001..=20_000 + width);
            }
            assert_eq!(worker.step(&pool).unwrap().l0_splits, 1);
            assert_eq!(worker.step(&pool).unwrap().l0_splits, 1);
            assert_eq!(pool.lock().l1_parts(TABLET).unwrap().len(), 4);
            stage_paced(&pool, 5, 2, [18_000, late]);
            assert_eq!(worker.step(&pool).unwrap().l1_merges, 0);
            let image = if reboot {
                drop(pool);
                let image = fs.crash_image().recover();
                pool = Mutex::new(paced_store(image.clone()));
                worker = OnlineMaintenance::default();
                image
            } else {
                fs
            };
            let mut merges = 0;
            for _ in 0..6 {
                merges += worker.step(&pool).unwrap().l1_merges;
            }
            assert_eq!(merges, 2, "reboot={reboot}");
            assert!(pool.lock().l0_part_ids(TABLET).unwrap().is_empty());
            drop(pool);
            let restored = paced_store(image.crash_image().recover());
            for tenant in 1..=2 {
                for cut in [2, 4, 5] {
                    let expected = (1..=width)
                        .map(|time| tenant_row(tenant, tenant, time))
                        .chain((tenant == 2).then(|| tenant_row(2, 5, 18_000)))
                        .chain(
                            (20_001..=20_000 + width)
                                .map(|time| tenant_row(tenant, 2 + tenant, time)),
                        )
                        .chain((tenant == 2).then(|| tenant_row(2, 5, late)))
                        .filter(|row| row.origin.tablet_seq <= cut);
                    check_tenant_cut(&restored, tenant, cut, expected);
                }
            }
        }
    }

    #[test]
    fn paced_merges_keep_draining_during_unbroken_small_checkpoints() {
        let (fs, pool) = paced_seed();
        let mut worker = OnlineMaintenance::default();
        let width = SMALL_MERGE_ROWS as i64 / 4;
        let times = |seq: u64| (seq as i64 - 1) * width + 1..=seq as i64 * width;
        let mut merges = 0;
        for seq in 1..=36 {
            merges += append_paced(&pool, &mut worker, seq, times(seq)).l1_merges;
        }
        let count = pool.lock().l1_parts(TABLET).unwrap().len();
        assert!(
            merges > 0 && count <= 8,
            "{merges} merges, {count} L1 files"
        );
        drop(pool);
        let recovered = paced_store(fs.crash_image().recover());
        for cut in [1, 4, 8, 17, 36] {
            let expected =
                (1..=cut).flat_map(|seq| times(seq).map(move |time| paced_row(seq, time)));
            check_paced_cut(&recovered, cut, expected);
        }
    }

    #[test]
    fn paced_idle_revisits_a_deferred_pair_before_an_interleaved_checkpoint() {
        let width = SMALL_MERGE_ROWS as i64 + 1;
        let late = 18_000 + 7 * 86_400_000 - 1;
        for reboot in [false, true] {
            let (fs, mut pool) = paced_seed();
            let mut worker = OnlineMaintenance::default();
            append_paced(&pool, &mut worker, 1, 1..=width);
            append_paced(&pool, &mut worker, 2, 20_001..=20_000 + width);
            let step = append_paced(&pool, &mut worker, 3, [18_000, late]);
            assert_eq!(step.l1_merges, 0);
            assert_eq!(pool.lock().l1_parts(TABLET).unwrap().len(), 2);
            assert_eq!(pool.lock().l0_part_ids(TABLET).unwrap().len(), 1);
            let verify = |state: &PersistentTabletPool<CrashFs, SimClock>| {
                for cut in 1..=3 {
                    let expected = (1..=width)
                        .map(|time| paced_row(1, time))
                        .chain([paced_row(3, 18_000)])
                        .chain((20_001..=20_000 + width).map(|time| paced_row(2, time)))
                        .chain([paced_row(3, late)])
                        .filter(|row| row.origin.tablet_seq <= cut);
                    check_paced_cut(state, cut, expected);
                }
            };
            verify(&pool.lock());
            let image = if reboot {
                drop(pool);
                let recovered = fs.crash_image().recover();
                pool = Mutex::new(paced_store(recovered.clone()));
                worker = OnlineMaintenance::default();
                verify(&pool.lock());
                recovered
            } else {
                fs
            };
            let mut merged = 0;
            for _ in 0..4 {
                merged += worker.step(&pool).unwrap().l1_merges;
            }
            assert_eq!(merged, 1, "reboot={reboot}");
            assert!(pool.lock().l0_part_ids(TABLET).unwrap().is_empty());
            drop(pool);
            verify(&paced_store(image.crash_image().recover()));
        }
    }

    #[test]
    fn sustained_backfill_merges_both_windows_and_keeps_historical_reads_after_restart() {
        let fs = seed_scopes(true);
        let pool = Mutex::new(open_pool(fs.clone()));
        let mut worker = OnlineMaintenance::default();
        worker.step(&pool).unwrap();
        let scope = ScopeId(3);
        let series_id = SeriesId::encode(SlotId(0), 2).unwrap();
        let recent = 18 * 86_400_000;
        let mut merges = 0;
        for number in 7..=42u64 {
            let seq = TabletSeq(number);
            let samples = [100, recent]
                .into_iter()
                .enumerate()
                .map(|(ordinal, timestamp_ms)| TimedSample {
                    series_id,
                    timestamp_ms,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(number as f64),
                    origin: OriginSeq::new(EPOCH, seq, ordinal as u32),
                })
                .collect();
            let batch = NodeReplicateBatch {
                frames: vec![TabletReplicateFrame {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    tablet_seq: seq,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(number.into()),
                    payload_sha256: [number as u8; 32],
                    piggybacked_committed_seq: seq,
                    inline_series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }],
            };
            let result = pool.lock().apply_node_replicate_batch(batch);
            assert!(result.results.iter().all(|ack| ack.is_ok()));
            let step = worker.step(&pool).unwrap();
            merges += step.l1_merges;
            assert_eq!(step.checkpoint_rows, 2);
            if number <= 9 {
                assert_eq!(step.l0_splits, 0);
                assert_eq!(
                    pool.lock().l0_part_ids(TABLET).unwrap().len(),
                    (number - 5) as usize
                );
            } else if number == 10 {
                assert_eq!(step.l0_splits, 1);
                assert_eq!(pool.lock().l0_part_ids(TABLET).unwrap().len(), 1);
            }
        }
        assert!(merges > 0);
        assert!(!pool.lock().l0_part_ids(TABLET).unwrap().is_empty());
        for _ in 0..=L0_INPUTS_PER_TABLET {
            if worker.step(&pool).unwrap().l0_splits > 0 {
                break;
            }
        }
        assert!(pool.lock().l0_part_ids(TABLET).unwrap().is_empty());
        drop(pool);
        let recovered = open_pool(fs.crash_image().recover());
        let parts = recovered.l1_parts(TABLET).unwrap();
        assert!(parts.len() < 36);
        for cut in [2, 7, 23, 41, 42] {
            let view = recovered
                .open_read_view(TABLET, scope, ReadWatermark::new(EPOCH, TabletSeq(cut)))
                .unwrap();
            let all = view
                .query_series_samples(series_id, CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(all.len(), if cut == 2 { 1 } else { 2 });
            assert_eq!(all[0].timestamp_ms, 100);
            for row in &all {
                assert_eq!(row.value, SampleValue::Float(cut as f64));
                assert_eq!(row.origin.tablet_seq, cut);
            }
            let recent_only = view
                .query_series_samples(series_id, TimeRange::inclusive(recent, recent).unwrap())
                .unwrap();
            assert_eq!(recent_only, all[1..]);
        }
    }

    #[test]
    fn second_window_sync_failure_cannot_publish_half_a_scope() {
        let fs = seed_scopes_at(true, 18 * 86_400_000);
        let pool = Mutex::new(open_pool(fs.clone()));
        assert_eq!(
            OnlineMaintenance::default()
                .step(&pool)
                .unwrap()
                .checkpoint_parts,
            1
        );
        let before = pool.lock().manifest_seq();
        let second_window = pool.lock().next_part_id + 2;
        drop(pool);
        // Scope 2 precedes the two outputs for scope 3.
        let path = Path::new(ROOT).join(l1_part_filename(second_window));
        let rule = Rule::once(Op::SyncAll, PathMatch::Exact(path), Action::SyncFailure);
        let faulty = FaultFs::new(fs.clone(), 1, vec![rule]).unwrap();
        let pool = Mutex::new(open_pool(faulty.clone()));
        assert!(matches!(
            OnlineMaintenance::default().step(&pool),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(faulty.faults().len(), 1);
        drop(pool);
        for image in [fs.process_restart(), fs.crash_image().recover()] {
            let restored = open_pool(image);
            assert_eq!(restored.manifest_seq(), before);
            assert_eq!(restored.l0_part_ids(TABLET).unwrap().len(), 1);
            assert!(restored.l1_parts(TABLET).unwrap().is_empty());
            assert_scope_rows(&restored);
        }
    }

    #[test]
    fn split_checkpoint_has_one_manifest_cut_and_survives_wal_and_l0_reclamation() {
        for v2 in [false, true] {
            let fs = seed_scopes(v2);
            let pool = Mutex::new(open_pool(fs.clone()));
            let before = pool.lock().manifest_seq();
            let step = OnlineMaintenance::default()
                .step_with_l0_limit(&pool, 0, 2, &mut || {})
                .unwrap();
            assert_eq!(step.checkpoint_parts, 3);
            assert_eq!(step.checkpoint_rows, SCOPES.len());
            assert_eq!(step.wal_segments_unlinked, 1);
            assert_eq!(pool.lock().manifest_seq(), before + 1);
            drop(pool);

            let fs = fs.crash_image().recover();
            let recovered = open_pool(fs.clone());
            assert_eq!(recovered.catalog_root.is_some(), v2);
            assert_eq!(
                recovered
                    .tablet_fence_state(TABLET)
                    .unwrap()
                    .checkpoint_cut_seq,
                TabletSeq(SCOPES.len() as u64)
            );
            assert_eq!(recovered.maintenance_backlog(), (0, 0));
            let parts = recovered.l0_parts(TABLET).unwrap();
            let groups: Vec<Vec<_>> = parts
                .iter()
                .map(|p| {
                    p.sections
                        .iter()
                        .map(|s| (s.scope_id.0, s.sample_count))
                        .collect()
                })
                .collect();
            assert_eq!(
                groups,
                [vec![(2, 1), (3, 2)], vec![(5, 1), (7, 1)], vec![(9, 1)]]
            );
            assert_scope_rows(&recovered);

            let pool = Mutex::new(recovered);
            assert_eq!(
                OnlineMaintenance::default().step(&pool).unwrap().l0_splits,
                1
            );
            drop(pool);
            let cold = open_pool(fs.crash_image().recover());
            assert!(cold.l0_part_ids(TABLET).unwrap().is_empty());
            assert_scope_rows(&cold);
        }
    }

    #[test]
    fn split_checkpoint_failure_keeps_the_old_cut_and_replayable_wal() {
        for v2 in [false, true] {
            for (op, name, action) in [
                (Op::SyncAll, l0_part_filename(2), Action::SyncFailure),
                (
                    Op::Rename,
                    crate::manifest::MANIFEST_TEMP_FILENAME.to_owned(),
                    Action::Eio,
                ),
            ] {
                let fs = seed_scopes(v2);
                let rule = Rule::once(op, PathMatch::Exact(Path::new(ROOT).join(name)), action);
                let faulty = FaultFs::new(fs.clone(), 1, vec![rule]).unwrap();
                let pool = Mutex::new(open_pool(faulty.clone()));
                let before = pool.lock().manifest_seq();
                assert!(matches!(
                    OnlineMaintenance::default().step_with_l0_limit(&pool, 0, 2, &mut || {}),
                    Err(ContractError::StorageIo(_))
                ));
                assert_eq!(faulty.faults().len(), 1);
                assert!(pool.lock().is_poisoned());
                drop(pool);
                for image in [fs.process_restart(), fs.crash_image().recover()] {
                    let recovered = open_pool(image);
                    assert_eq!(recovered.manifest_seq(), before);
                    assert_eq!(
                        recovered
                            .tablet_fence_state(TABLET)
                            .unwrap()
                            .checkpoint_cut_seq,
                        TabletSeq::ZERO
                    );
                    assert!(recovered.l0_part_ids(TABLET).unwrap().is_empty());
                    assert_scope_rows(&recovered);
                }
            }
        }
    }

    #[test]
    fn extra_turns_require_a_small_incomplete_batch_and_new_commits() {
        let scope = ScopeId(2);
        let row = TimedSample {
            series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
            timestamp_ms: 1,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(EPOCH, TabletSeq(1), 0),
        };
        let (_, mut part) = crate::l0_part::encode_l0_part_bytes(
            1,
            TABLET,
            BTreeMap::from([(scope, vec![row.clone()])]),
            L0_FAST_ZSTD_LEVEL,
        )
        .unwrap();
        let mut work = Work {
            id: TABLET,
            cut: TabletSeq::ZERO,
            durable: TabletSeq(1),
            watermark: ReadWatermark::new(EPOCH, TabletSeq(1)),
            replay_frames: None,
            staging: [(scope, row)].into_iter().collect(),
            staging_exemplars: Arc::default(),
            l0: Arc::default(),
            l1: Arc::default(),
        };
        assert!(work.can_batch_small_l0(&[&part], 2));
        assert!(!work.can_batch_small_l0(&[&part, &part], 2));
        part.sections[0].sample_count = SMALL_MERGE_ROWS / 2;
        assert!(work.can_batch_small_l0(&[&part, &part], 3));
        part.sections[0].sample_count += 1;
        assert!(!work.can_batch_small_l0(&[&part, &part], 3));
        part.sections[0].sample_count = SMALL_MERGE_ROWS + 1;
        assert!(!work.can_batch_small_l0(&[&part], 2));
        part.sections[0].sample_count = 1;

        // Batching can still defer a split when folding would be unsafe.
        let mut policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
        policy.t_max_ms = 1000;
        let folds = |work: &Work, part: &L0PartMeta| {
            work.can_fold_small_l0(&[part, part, part], |_| policy)
        };
        part.sections[0].sample_count = (SMALL_MERGE_ROWS - 1) / 3;
        assert!(folds(&work, &part));
        let mut last = part.clone();
        last.sections[0].sample_count += 1;
        let full = [&part, &part, &last];
        assert!(work.can_batch_small_l0(&full, 4));
        assert!(!work.can_fold_small_l0(&full, |_| policy));
        last.sections[0].sample_count += 1;
        assert!(!work.can_batch_small_l0(&[&part, &part, &last], 4));
        part.sections[0].sample_count = 1;
        assert!(!work.can_fold_small_l0(&[&part], |_| CompactionPolicy { s_max: 1, ..policy }));
        part.sections[0].section_time_range = TimeRange::inclusive(-999, -999).unwrap();
        assert!(!folds(&work, &part));
        part.sections[0].section_time_range = TimeRange::inclusive(-998, -998).unwrap();
        assert!(folds(&work, &part));
        part.sections[0].section_time_range = TimeRange::inclusive(1, 1).unwrap();
        part.sections[0].max_origin.tablet_seq = 2;
        assert!(!folds(&work, &part));
        part.sections[0].max_origin.tablet_seq = 1;
        part.sections[0].scope_id = ScopeId(3);
        assert!(!folds(&work, &part));
        part.sections[0].scope_id = scope;
        work.replay_frames = Some(ReplayFrames::default());
        assert!(!folds(&work, &part));
        assert!(!work.can_batch_small_l0(&[&part], 2));
        work.replay_frames = None;
        work.durable = TabletSeq(2);
        assert!(!folds(&work, &part));
        work.durable = TabletSeq(1);
        work.cut = work.watermark.committed_seq;
        assert!(!work.can_batch_small_l0(&[&part], 2));
    }

    #[test]
    fn active_merge_limits_follow_the_node_budget_and_end_with_batching() {
        let mut config = TabletPoolConfig::default();
        assert_eq!(regular_merge_turn(&config, true), MergeTurn::Normal);
        let unit = 8 * std::mem::size_of::<TimedSample>();
        for (bytes, rows) in [
            (0, SMALL_MERGE_ROWS),
            (unit * 65_536, 65_536),
            (usize::MAX, CHECKPOINT_ROWS_PER_TABLET as u64),
        ] {
            config.label_cache_bytes = Some(bytes);
            assert_eq!(regular_merge_turn(&config, true), MergeTurn::Writing(rows));
            assert_eq!(regular_merge_turn(&config, false), MergeTurn::Normal);
        }
    }

    #[test]
    fn adjacent_tablets_spread_initial_merge_work_without_starving_any_tablet() {
        let mut phases = [0usize; L1_FILES_PER_TURN as usize];
        for id in 1..=TABLETS_PER_STEP as u64 {
            let phase = initial_merge_phase(TabletId(id));
            assert!(phase < L1_FILES_PER_TURN);
            phases[phase as usize] += 1;
        }
        assert!(phases.iter().all(|&count| (1..=2).contains(&count)));
    }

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
            durable: TabletSeq(4),
            watermark: ReadWatermark::new(epoch, TabletSeq(3)),
            replay_frames: None,
            staging,
            staging_exemplars: Arc::default(),
            l0: Arc::default(),
            l1: Arc::default(),
        };
        let (cut, count, _ex_count, by_scope) = work.checkpoint_prefix();
        assert_eq!(cut, TabletSeq(2));
        assert_eq!(count, CHECKPOINT_ROWS_PER_TABLET + 1);
        assert_eq!(by_scope[&scope].samples.len(), count);
        assert_eq!(
            by_scope[&scope].samples.last().unwrap().origin.tablet_seq,
            2
        );
        drop(by_scope);

        work.cut = cut;
        let suffix = work.staging.split_off(count);
        work.staging = suffix;
        let (cut, count, _ex_count, by_scope) = work.checkpoint_prefix();
        assert_eq!(cut, TabletSeq(3));
        assert_eq!(count, 1);
        assert_eq!(by_scope[&scope].samples[0].origin.tablet_seq, 3);
        assert_eq!(work.staging.back().unwrap().1.origin.tablet_seq, 4);
    }

    fn write_wave(
        pool: &Mutex<PersistentTabletPool<CrashFs, SimClock>>,
        scope: ScopeId,
        seq: u64,
        base_series: u64,
        count: u64,
        ts: i64,
        define: bool,
    ) {
        write_wave_with_defs(
            pool,
            scope,
            seq,
            base_series,
            count,
            ts,
            define.then_some(base_series),
        );
    }

    fn write_wave_with_defs(
        pool: &Mutex<PersistentTabletPool<CrashFs, SimClock>>,
        scope: ScopeId,
        seq: u64,
        base_series: u64,
        count: u64,
        ts: i64,
        define_from: Option<u64>,
    ) {
        let tablet_seq = TabletSeq(seq);
        let mut defs = Vec::new();
        let mut samples = Vec::new();
        for i in 0..count {
            let local = base_series + i;
            let sid = SeriesId::encode(SlotId((scope.0 % 64) as u16), local).unwrap();
            let origin = OriginSeq::new(EPOCH, tablet_seq, i as u32);
            if define_from.is_some_and(|from| local >= from) {
                defs.push(
                    SeriesDef::new(
                        scope,
                        sid,
                        vec![
                            CanonicalLabel::new("__name__", "m").unwrap(),
                            CanonicalLabel::new("id", format!("{local}")).unwrap(),
                        ],
                        origin,
                    )
                    .unwrap(),
                );
            }
            samples.push(TimedSample {
                series_id: sid,
                timestamp_ms: ts,
                start_timestamp_ms: 0,
                value: SampleValue::Float(seq as f64),
                origin,
            });
        }
        let frame = TabletReplicateFrame {
            tablet_id: TABLET,
            epoch: EPOCH,
            tablet_seq,
            scope_id: scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            piggybacked_committed_seq: tablet_seq,
            inline_series_defs: defs,
            samples,
            exemplars: Vec::new(),
        };
        let res = pool.lock().apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame],
        });
        assert!(res.results[0].is_ok());
    }

    fn f2_crash_fs() -> CrashFs {
        CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 4 << 20,
            max_total_bytes: 64 << 20,
            max_nodes: 4096,
        })
    }

    fn open_v2_single_tablet_pool(fs: CrashFs) -> Mutex<PersistentTabletPool<CrashFs, SimClock>> {
        let mut raw = open_pool(fs);
        raw.enable_catalog_v2();
        let slots = SlotRange::new(0, 63).unwrap();
        raw.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        Mutex::new(raw)
    }

    fn drain_online(
        worker: &mut OnlineMaintenance,
        pool: &Mutex<PersistentTabletPool<CrashFs, SimClock>>,
    ) {
        for _ in 0..64 {
            let step = worker.step(pool).unwrap();
            if step.checkpoint_parts == 0 && step.compactions == 0 {
                break;
            }
        }
    }

    #[test]
    fn churn_waves_do_not_snowball_and_stay_split_across_restart() {
        let fs = CrashFs::new();
        let mut raw = open_pool(fs.clone());
        raw.enable_catalog_v2();
        let slots = SlotRange::new(0, 63).unwrap();
        raw.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        let pool = Mutex::new(raw);
        let mut worker = OnlineMaintenance::default();
        let scope = ScopeId(42);
        let wave_size = 20u64;
        for w in 0..10u64 {
            let ts = (w as i64) * BASE_WINDOW_MS + 1_000;
            write_wave(&pool, scope, w + 1, 1 + w * wave_size, wave_size, ts, true);
            drain_online(&mut worker, &pool);
        }
        let parts = pool.lock().l1_parts(TABLET).unwrap();
        assert!(
            parts.len() >= 4,
            "expected split L1 parts, got {}",
            parts.len()
        );
        let max_before = parts.iter().map(|p| p.series_bitmap.len()).max().unwrap();
        // Small tier allows at most a_max = 3.0x per merged L1 part.
        assert!(
            max_before <= wave_size * 3,
            "churn snowballed: max_series={max_before}, parts={}",
            parts.len()
        );
        let count_before = parts.len();
        drop(pool);

        // Simulate restart: a fresh worker without in-memory window history must
        // not merge disjoint already-compacted parts past the amplification cap.
        let mut reopened = open_pool(fs.crash_image().recover());
        reopened.enable_catalog_v2();
        let reopened = Mutex::new(reopened);
        let mut fresh = OnlineMaintenance::default();
        drain_online(&mut fresh, &reopened);
        assert_eq!(
            reopened.lock().l1_parts(TABLET).unwrap().len(),
            count_before
        );
    }

    #[test]
    fn steady_series_still_merge_across_windows() {
        let fs = CrashFs::new();
        let mut raw = open_pool(fs);
        raw.enable_catalog_v2();
        let slots = SlotRange::new(0, 63).unwrap();
        raw.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        let pool = Mutex::new(raw);
        let mut worker = OnlineMaintenance::default();
        let scope = ScopeId(43);
        // 5 equal waves: (20+20+20)=60, then (20+20)=40, and 60 <= 2*40 merges into 1.
        for w in 0..5u64 {
            let ts = (w as i64) * BASE_WINDOW_MS + 1_000;
            write_wave(&pool, scope, w + 1, 1, 20, ts, w == 0);
            drain_online(&mut worker, &pool);
        }
        let parts = pool.lock().l1_parts(TABLET).unwrap();
        assert_eq!(parts.len(), 1, "steady series should coalesce into one L1");
        assert_eq!(parts[0].series_bitmap.len(), 20);
    }

    #[test]
    fn active_scope_tier_upgrades_live_and_downgrades_only_after_window_rollover() {
        let mut tracker = ScopeTierTracker::default();
        let mut clf = ScopeTierClassifier::new(ScopeTierConfig {
            small_to_medium_series: 1_000,
            medium_to_large_series: 10_000,
            history_windows: 2,
        })
        .unwrap();
        let scope = ScopeId(9);
        tracker.record(&BTreeMap::from([(scope.0, 200)]));
        tracker.flush(TIER_WINDOW_MS, &mut clf);
        assert_eq!(clf.tier_of(scope), ScopeTier::Small);

        // Exceeding 1.2x inside the same 2-hour window upgrades immediately.
        tracker.record(&BTreeMap::from([(scope.0, 1_500)]));
        tracker.flush(TIER_WINDOW_MS + 60_000, &mut clf);
        assert_eq!(clf.tier_of(scope), ScopeTier::Medium);

        // A low sample inside the next incomplete window does not flap down.
        tracker.record(&BTreeMap::from([(scope.0, 100)]));
        tracker.flush(2 * TIER_WINDOW_MS + 1_000, &mut clf);
        assert_eq!(clf.tier_of(scope), ScopeTier::Medium);

        // After enough low completed 2-hour windows to flush p95 below 0.5x, downgrade.
        tracker.flush(3 * TIER_WINDOW_MS + 1_000, &mut clf);
        assert_eq!(clf.tier_of(scope), ScopeTier::Medium);
        tracker.flush(4 * TIER_WINDOW_MS + 1_000, &mut clf);
        assert_eq!(clf.tier_of(scope), ScopeTier::Small);
    }

    #[test]
    fn untracked_scope_with_minor_churn_keeps_bounded_l1_parts() {
        let pool = open_v2_single_tablet_pool(f2_crash_fs());
        let mut worker = OnlineMaintenance::default();
        worker.set_max_tracked_tablet_scopes(1);
        let scope_a = ScopeId(101);
        let scope_b = ScopeId(102);
        let series_per_round = 100u64;
        let rounds = 40u64;
        let mut seq = 0u64;
        for r in 0..rounds {
            let ts = (r as i64) * BASE_WINDOW_MS + 1_000;
            // Shift 1 out of 100 series (1% churn) every round.
            let base = 1 + r;
            let define_from = Some(if r == 0 {
                base
            } else {
                base + series_per_round - 1
            });
            seq += 1;
            write_wave_with_defs(&pool, scope_a, seq, base, series_per_round, ts, define_from);
            drain_online(&mut worker, &pool);
            seq += 1;
            write_wave_with_defs(&pool, scope_b, seq, base, series_per_round, ts, define_from);
            drain_online(&mut worker, &pool);
        }
        let parts = pool.lock().l1_parts(TABLET).unwrap();
        let count_a = parts.iter().filter(|p| p.scope_id == scope_a).count();
        let count_b = parts.iter().filter(|p| p.scope_id == scope_b).count();
        let max_parts = CompactionPlannerConfig::default().max_parts_per_scope;
        assert!(
            count_a <= max_parts,
            "first scope should stay bounded within {max_parts}, got {count_a} L1 parts"
        );
        assert!(
            count_b <= max_parts,
            "second scope past tracking cap must not grow linearly with rounds, got {count_b} L1 parts across {rounds} rounds"
        );
    }

    #[test]
    fn untracked_scope_with_fixed_series_still_merges_without_window_slot() {
        let pool = open_v2_single_tablet_pool(f2_crash_fs());
        let mut worker = OnlineMaintenance::default();
        worker.set_max_tracked_tablet_scopes(1);
        let scope_a = ScopeId(103);
        let scope_b = ScopeId(104);
        let series_per_round = 100u64;
        let rounds = 40u64;
        let mut seq = 0u64;
        for r in 0..rounds {
            let ts = (r as i64) * BASE_WINDOW_MS + 1_000;
            let define_from = (r == 0).then_some(1);
            seq += 1;
            write_wave_with_defs(&pool, scope_a, seq, 1, series_per_round, ts, define_from);
            drain_online(&mut worker, &pool);
            seq += 1;
            write_wave_with_defs(&pool, scope_b, seq, 1, series_per_round, ts, define_from);
            drain_online(&mut worker, &pool);
        }
        let parts = pool.lock().l1_parts(TABLET).unwrap();
        let count_a = parts.iter().filter(|p| p.scope_id == scope_a).count();
        let count_b = parts.iter().filter(|p| p.scope_id == scope_b).count();
        let max_parts = CompactionPlannerConfig::default().max_parts_per_scope;
        assert!(
            count_a <= max_parts,
            "tracked fixed-series scope should merge, got {count_a} L1 parts"
        );
        assert!(
            count_b <= max_parts,
            "untracked fixed-series scope should still merge at 1.0x, got {count_b} L1 parts"
        );
    }

    #[test]
    fn simultaneous_multi_scope_flushes_stay_bounded_even_when_lru_evicts_before_merge() {
        // Both scopes flush in the same L0->L1 split with cap=1, so scope_b evicts
        // scope_a from the LRU cache before scope_a's L1 merge runs; stateless
        // base-window derivation still bounds both scopes.
        let pool = open_v2_single_tablet_pool(f2_crash_fs());
        let mut worker = OnlineMaintenance::default();
        worker.set_max_tracked_tablet_scopes(1);
        let scope_a = ScopeId(105);
        let scope_b = ScopeId(106);
        let series_per_round = 100u64;
        let rounds = 40u64;
        let mut seq = 0u64;
        for r in 0..rounds {
            let ts = (r as i64) * BASE_WINDOW_MS + 1_000;
            let base = 1 + r;
            let define_from = Some(if r == 0 {
                base
            } else {
                base + series_per_round - 1
            });
            seq += 1;
            write_wave_with_defs(&pool, scope_a, seq, base, series_per_round, ts, define_from);
            seq += 1;
            write_wave_with_defs(&pool, scope_b, seq, base, series_per_round, ts, define_from);
            drain_online(&mut worker, &pool);
            assert!(worker.scope_windows.len() <= 1);
            assert_eq!(
                worker.scope_windows.entries.len(),
                worker.scope_windows.lru.len()
            );
        }
        let parts = pool.lock().l1_parts(TABLET).unwrap();
        let count_a = parts.iter().filter(|p| p.scope_id == scope_a).count();
        let count_b = parts.iter().filter(|p| p.scope_id == scope_b).count();
        let max_parts = CompactionPlannerConfig::default().max_parts_per_scope;
        assert!(
            count_a <= max_parts,
            "evicted scope_a must still stay bounded via stateless fallback, got {count_a}"
        );
        assert!(
            count_b <= max_parts,
            "scope_b must stay bounded, got {count_b}"
        );
    }

    #[test]
    fn zero_tracked_scope_slots_bounds_minor_churn_and_blocks_full_churn_snowball() {
        let fs = f2_crash_fs();
        let pool = open_v2_single_tablet_pool(fs.clone());
        let mut worker = OnlineMaintenance::default();
        worker.set_max_tracked_tablet_scopes(0);
        let scope_minor = ScopeId(107);
        let scope_full = ScopeId(108);
        let mut seq = 0u64;

        // 40 rounds of 1% churn with zero tracking slots.
        for r in 0..40u64 {
            let ts = (r as i64) * BASE_WINDOW_MS + 1_000;
            let base = 1 + r;
            let define_from = Some(if r == 0 { base } else { base + 99 });
            seq += 1;
            write_wave_with_defs(&pool, scope_minor, seq, base, 100, ts, define_from);
            drain_online(&mut worker, &pool);
        }
        // 10 rounds of 100% disjoint churn with zero tracking slots.
        let wave_size = 20u64;
        for w in 0..10u64 {
            let ts = (w as i64) * BASE_WINDOW_MS + 1_000;
            seq += 1;
            write_wave(
                &pool,
                scope_full,
                seq,
                1 + w * wave_size,
                wave_size,
                ts,
                true,
            );
            drain_online(&mut worker, &pool);
        }
        assert_eq!(worker.scope_windows.len(), 0);
        let parts = pool.lock().l1_parts(TABLET).unwrap();
        let minor_count = parts.iter().filter(|p| p.scope_id == scope_minor).count();
        let full_parts: Vec<_> = parts.iter().filter(|p| p.scope_id == scope_full).collect();
        let max_parts = CompactionPlannerConfig::default().max_parts_per_scope;
        assert!(
            minor_count <= max_parts,
            "minor-churn scope with 0 slots got {minor_count} L1 parts"
        );
        assert!(
            full_parts.len() >= 4,
            "full-churn scope should stay split, got {}",
            full_parts.len()
        );
        let max_full_series = full_parts
            .iter()
            .map(|p| p.series_bitmap.len())
            .max()
            .unwrap();
        assert!(
            max_full_series <= wave_size * 3,
            "full-churn scope snowballed with 0 slots: max_series={max_full_series}"
        );
        let full_count_before = full_parts.len();
        drop(pool);

        // Restart with 0 slots must not re-merge disjoint churn parts.
        let mut reopened = open_pool(fs.crash_image().recover());
        reopened.enable_catalog_v2();
        let reopened = Mutex::new(reopened);
        let mut fresh = OnlineMaintenance::default();
        fresh.set_max_tracked_tablet_scopes(0);
        drain_online(&mut fresh, &reopened);
        let full_count_after = reopened
            .lock()
            .l1_parts(TABLET)
            .unwrap()
            .iter()
            .filter(|p| p.scope_id == scope_full)
            .count();
        assert_eq!(full_count_after, full_count_before);
    }

    #[test]
    fn stopped_scope_yields_tracking_slot_and_prunes_on_retention_expiry() {
        // Part A: LRU reclaims a stopped scope's slot as soon as an active scope needs it.
        let pool = open_v2_single_tablet_pool(f2_crash_fs());
        let mut worker = OnlineMaintenance::default();
        worker.set_max_tracked_tablet_scopes(1);
        let scope_stopped = ScopeId(109);
        let scope_active = ScopeId(110);
        write_wave(&pool, scope_stopped, 1, 1, 50, 1_000, true);
        drain_online(&mut worker, &pool);
        assert_eq!(worker.tablet_window_w(TABLET, scope_stopped), Some(50));

        write_wave(&pool, scope_active, 2, 1, 75, BASE_WINDOW_MS + 1_000, true);
        drain_online(&mut worker, &pool);
        assert_eq!(worker.tablet_window_w(TABLET, scope_stopped), None);
        assert_eq!(worker.tablet_window_w(TABLET, scope_active), Some(75));
        assert_eq!(worker.scope_windows.len(), 1);
        assert_eq!(
            worker.scope_windows.entries.len(),
            worker.scope_windows.lru.len()
        );

        // Part B: Retention expiry removes an inactive scope's tracking slot even below cap.
        let mut raw = PersistentTabletPool::open(
            CrashFs::new(),
            ROOT,
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                retention_period_ms: Some((2 * BASE_WINDOW_MS) as u64),
                ..Default::default()
            },
        )
        .unwrap();
        raw.enable_catalog_v2();
        let slots = SlotRange::new(0, 63).unwrap();
        raw.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        let ret_pool = Mutex::new(raw);
        let mut ret_worker = OnlineMaintenance::default();
        let scope_expiring = ScopeId(111);
        write_wave(&ret_pool, scope_expiring, 1, 1, 20, 1_000, true);
        for _ in 0..16 {
            let step = ret_worker.step_at_wall_ms(&ret_pool, 1_000).unwrap();
            if step.checkpoint_parts == 0 && step.compactions == 0 {
                break;
            }
        }
        assert_eq!(ret_worker.tablet_window_w(TABLET, scope_expiring), Some(20));

        let expired = ret_worker
            .step_at_wall_ms(&ret_pool, 1_000 + 3 * BASE_WINDOW_MS)
            .unwrap();
        assert_eq!(expired.expired_l1_parts, 1);
        assert_eq!(ret_worker.tablet_window_w(TABLET, scope_expiring), None);
        assert_eq!(ret_worker.scope_windows.len(), 0);
        assert_eq!(ret_worker.scope_windows.lru.len(), 0);
    }

    #[test]
    fn s2_foreground_busy_defers_l1_merge_and_urgent_drain_overrides() {
        let mut raw = PersistentTabletPool::open(
            f2_crash_fs(),
            ROOT,
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                planner_config: crate::compaction::CompactionPlannerConfig {
                    max_parts_per_scope: 2,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        raw.enable_catalog_v2();
        let slots = SlotRange::new(0, 63).unwrap();
        for tid in [TabletId(1), TabletId(2), TabletId(3), TabletId(4)] {
            raw.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                slots,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, EPOCH),
            ))
            .unwrap();
        }
        let pool = Mutex::new(raw);
        let mut worker = OnlineMaintenance::default();
        let scope = ScopeId(201);

        // Produce > max_parts_per_scope L1 parts on TABLET (TabletId(1)) while keeping
        // foreground_busy=true so L1Merge is deferred, verifying micro-step tablet cap <= 2.
        for wave in 0..4u64 {
            write_wave(
                &pool,
                scope,
                wave + 1,
                1,
                32,
                1_000 + (wave as i64) * 10_000,
                true,
            );
            for _ in 0..4 {
                let step = worker
                    .step_with_mode(
                        &pool,
                        MaintenanceMode {
                            foreground_busy: true,
                            urgent_drain: false,
                        },
                        || {},
                    )
                    .unwrap();
                assert!(
                    step.tablets_examined <= FOREGROUND_TABLETS_PER_STEP,
                    "foreground_busy must cap tablets_examined to {}, got {}",
                    FOREGROUND_TABLETS_PER_STEP,
                    step.tablets_examined
                );
                assert_eq!(
                    step.l1_merges, 0,
                    "foreground_busy && !urgent_drain must defer heavy L1Merge"
                );
            }
        }
        let l1_before_drain = pool.lock().l1_parts(TABLET).unwrap().len();
        assert!(
            l1_before_drain >= 3,
            "expected >= 3 unmerged L1 parts while foreground_busy, got {l1_before_drain}"
        );

        // Switching urgent_drain=true (even while foreground_busy=true) immediately
        // re-enables full-speed L1Merge and drains part-count pressure.
        let mut merged_total = 0usize;
        for _ in 0..8 {
            let step = worker
                .step_with_mode(
                    &pool,
                    MaintenanceMode {
                        foreground_busy: true,
                        urgent_drain: true,
                    },
                    || {},
                )
                .unwrap();
            merged_total += step.l1_merges;
            if merged_total > 0 {
                break;
            }
        }
        assert!(
            merged_total > 0,
            "urgent_drain=true must override foreground deferral and execute L1Merge"
        );
    }

    #[test]
    fn s1_idle_trim_reclaims_allocator_and_directory_after_write_idle() {
        use hourwing_faultfs::{PageFile, PageKind, RealFs};
        let dir = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let mut pool = PersistentTabletPool::open(
            fs.clone(),
            dir.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                // Large budget (128 MiB -> 32 MiB other / 64 MiB allocator) so active
                // pressure never triggers, mirroring 4096 MiB B1a/B1b nodes.
                label_cache_bytes: Some(128 << 20),
                ..Default::default()
            },
        )
        .unwrap();
        let slots = SlotRange::new(1, 1).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();

        let state = pool.tablets.get_mut(&TABLET).unwrap();
        let mut sample_packed = Vec::new();
        for local in 1..=256u64 {
            let def = SeriesDef::new(
                ScopeId(7),
                SeriesId::encode(SlotId(1), local).unwrap(),
                vec![
                    CanonicalLabel::new("__name__", "http_requests_total").unwrap(),
                    CanonicalLabel::new("instance", format!("host-{local:04}")).unwrap(),
                ],
                OriginSeq::new(EPOCH, TabletSeq(local), 0),
            )
            .unwrap();
            if local == 1 {
                sample_packed = hourwing_tablet_contract::series::encode_canonical_label_bytes(
                    &def.canonical_labels,
                );
            }
            Arc::make_mut(&mut state.directory)
                .apply_series_def_ref(&def)
                .unwrap();
            Arc::make_mut(state.allocator.as_mut().unwrap())
                .restore_existing_ref(&def)
                .unwrap();
        }
        let dir_writer = fs.page_writer(dir.path()).unwrap().unwrap();
        let dir_pages = state
            .directory
            .page_plan(1)
            .unwrap()
            .prepare(dir_writer)
            .unwrap();
        let dir_bytes = dir_pages.seal_bytes().0;
        assert!(dir_pages.install(&mut state.directory, None));
        drop(dir_pages);
        let alloc_writer = fs.page_writer(dir.path()).unwrap().unwrap();
        let alloc_pages = state
            .allocator
            .as_ref()
            .unwrap()
            .page_plan(1)
            .unwrap()
            .prepare(alloc_writer)
            .unwrap();
        let alloc_bytes = alloc_pages.seal_bytes().0;
        assert!(alloc_pages.install(&mut state.directory, state.allocator.as_mut()));
        drop(alloc_pages);

        assert!(pool.trim_identity_pages(&mut None, 1).is_empty());
        let pool = RwLock::new(pool);
        let touch = || {
            let pool = pool.read();
            let state = &pool.tablets[&TABLET];
            let hit = state
                .allocator
                .as_ref()
                .unwrap()
                .find_existing_packed_shared_with_budget(
                    ScopeId(7),
                    SlotId(1),
                    &sample_packed,
                    Some(TabletSeq(u64::MAX)),
                    &state.directory,
                    64 << 20,
                )
                .unwrap();
            assert!(hit.is_some());
            assert!(state
                .directory
                .get(SeriesId::encode(SlotId(1), 1).unwrap())
                .is_some());
        };

        // Each seal owns one mapping. The candidate scan gives us view-free handles
        // to those mappings and detaches the index views, so restore them before trim.
        touch();
        let images = pool.write().trim_identity_pages(&mut None, 1);
        assert_eq!(images.len(), 2);
        let image = |kind| images.iter().find(|file| file.kind() == kind).unwrap();
        let allocator = image(PageKind::Allocator);
        let directory = image(PageKind::Directory);
        let assert_charge = |file: &PageFile, expected: u64| {
            let kind = file.kind();
            let bytes = if file.is_mapping_touched() {
                file.len() as u64
            } else {
                0
            };
            assert_eq!(bytes, expected, "{kind:?} touched_bytes");
            assert_eq!(file.try_is_touched(), Some(expected > 0), "{kind:?}");
        };
        let assert_hot = || {
            assert_charge(allocator, alloc_bytes);
            assert_charge(directory, dir_bytes);
        };
        touch();
        assert_hot();
        let mut worker = OnlineMaintenance::default();

        // Active-write trim protects hot Allocator (<= 64 MiB) and Directory (<= 32 MiB).
        worker.trim_clean_pages_with_policy(&pool, PageTrimPolicy::active_write(), || true);
        assert_hot();

        // A different file can add a full Directory charge during successful idle trim.
        let mut writer = fs.page_writer(dir.path()).unwrap().unwrap();
        writer.append(&vec![1; directory.len()]).unwrap();
        let other = writer.seal_with_kind(PageKind::Directory).unwrap();
        let idle = PageTrimPolicy::idle_after(Duration::ZERO);
        std::thread::scope(|scope| {
            scope.spawn(|| assert_eq!(other.as_ref()[0], 1));
            worker.trim_clean_pages_with_policy(&pool, idle, || true);
        });
        assert_charge(allocator, 0);
        assert_charge(directory, 0);
        assert_charge(&other, dir_bytes);

        // Conversely, dropping the equal-sized file can hide a real outstanding reader
        // in the process total. Only the allocator can be retired in this pass.
        touch();
        assert_hot();
        let reader = directory.clone();
        assert_eq!(reader.as_ref().len(), directory.len());
        drop(other);
        worker.trim_clean_pages_with_policy(&pool, idle, || true);
        assert_charge(allocator, 0);
        assert_charge(directory, dir_bytes);
    }
}
