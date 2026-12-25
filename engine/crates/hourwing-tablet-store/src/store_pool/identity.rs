// SPDX-License-Identifier: Apache-2.0
//! Optional secondary representation of already validated series indexes.
//! Neither a failed build nor losing the race to publish changes durable state.
use super::*;
use hourwing_tablet_contract::series::{
    IdentityPagePlan, PreparedAllocatorFold, PreparedDirectoryFold, PreparedIdentityPages,
};

mod rebuild;
pub(super) use rebuild::Rebuild;

/// Only a failed page build arms this guard. A high count of durable or
/// mapped IDs is normal and must never close admission by itself.
#[derive(Default)]
pub(super) struct Admission {
    recovered_through: u64,
    paused: bool,
    // Payload of off-lock seeds and unpublished replacements, shared by this
    // pool only. Never acquire a pool lock or perform I/O under this lock.
    rebuilding: Arc<parking_lot::Mutex<RepairLoad>>,
}

pub(super) fn high_watermark(budget: usize) -> usize {
    budget.max(16 << 20)
}

/// Opening a node cannot rely on online admission. Allow a transient
/// failure and extra space for replay, but stop a repeated scratch I/O
/// failure from turning a large history into an all-heap recovery.
#[derive(Clone, Copy)]
pub(super) struct RecoveryLimit(usize);

impl RecoveryLimit {
    pub(super) fn new(config: &TabletPoolConfig) -> Self {
        Self(
            config
                .label_cache_bytes
                .map_or(usize::MAX, |bytes| high_watermark(bytes).saturating_mul(2)),
        )
    }

    pub(super) fn after(self, other_bytes: usize) -> Self {
        Self(self.0.saturating_sub(other_bytes))
    }

    pub(super) fn check(self, failures: u64, used: impl FnOnce() -> usize) -> Result<()> {
        if self.exceeded(failures, used) {
            return Err(ContractError::StorageIo(
                "identity recovery stopped after repeated scratch write failures and excessive unpaged data; check data volume space and I/O before reopening".into(),
            ));
        }
        Ok(())
    }

    fn exceeded(self, failures: u64, used: impl FnOnce() -> usize) -> bool {
        failures >= 2 && used() > self.0
    }
}

#[derive(Default)]
struct RepairLoad {
    bytes: usize,
    // A successful online seal sees only installed indexes. It cannot clear
    // earlier failures of a repair batch that still holds unpaged work.
    recovered_through: u64,
}

/// A replacement coexists with its source through publication. Charge only
/// its new, unpaged index, never the Arc pointing at the source directory.
pub(super) struct RepairCharge {
    shared: Arc<parking_lot::Mutex<RepairLoad>>,
    failures: Arc<AtomicU64>,
    recovered_through: u64,
    remaining: RecoveryLimit,
    bytes: usize,
}

impl RepairCharge {
    fn baseline(&self, load: &RepairLoad) -> u64 {
        if load.bytes == 0 {
            self.recovered_through
        } else {
            self.recovered_through.min(load.recovered_through)
        }
    }

    fn over_budget(&self, load: &RepairLoad, bytes: usize) -> bool {
        let failures = self
            .failures
            .load(Ordering::Relaxed)
            .saturating_sub(self.baseline(load));
        self.remaining
            .after(load.bytes - self.bytes)
            .exceeded(failures, || bytes)
    }

    // Short tails may be the last work before publication. Give a repaired
    // scratch volume a chance to seal them even below the usual row gate.
    fn needs_cut(&self, bytes: usize) -> bool {
        bytes != 0 && self.over_budget(&self.shared.lock(), bytes)
    }

    // Called at each rebuild cut and at the final (possibly short) tail.
    // A healthy cut can always retire a failed tail, even above the limit.
    fn resize(&mut self, bytes: usize, errors: u64) -> Result<()> {
        let mut load = self.shared.lock();
        record_failures(&self.failures, errors);
        if self.over_budget(&load, bytes) {
            return Err(ContractError::StorageIo(
                "identity rebuild exceeds node budget after repeated scratch write failures; retry after restoring scratch space".into(),
            ));
        }
        load.recovered_through = self.baseline(&load);
        load.bytes = load.bytes - self.bytes + bytes;
        self.bytes = bytes;
        Ok(())
    }

    /// Writes or another successful install may have grown the live pool
    /// since this allocator was built outside the exclusive section.
    pub(super) fn recheck(&mut self, remaining: RecoveryLimit) -> Result<()> {
        self.remaining = remaining;
        self.resize(self.bytes, 0)
    }
}

impl Drop for RepairCharge {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.shared.lock().bytes -= self.bytes;
        }
    }
}

pub(super) fn record_failures(counter: &AtomicU64, errors: u64) {
    if errors != 0 {
        let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
            Some(count.saturating_add(errors))
        });
    }
}

#[derive(Clone, Copy)]
pub(super) struct PageBudget {
    minimum: usize,
    filter_bytes: usize,
    tail_bytes: usize,
    index_share: usize,
}

impl PageBudget {
    fn for_tail(mut self, drain_at: Option<usize>, bytes: impl FnOnce() -> usize) -> Self {
        if drain_at.is_some_and(|limit| bytes() >= limit) {
            self.minimum = 0;
        }
        self
    }

    fn fold_charge(self, input_bytes: usize) -> usize {
        self.tail_bytes
            .saturating_mul(4)
            .max(4 << 20)
            .max(input_bytes)
    }

    // Stagger the usual early cut: tables and slabs grow in identical steps.
    // A wide label tail can cut before the row minimum, subject to a
    // separate payload and rewrite-cost check in the index.
    fn early_cut(self, tablet: TabletId) -> (usize, usize) {
        let phase = (tablet.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 61) as usize;
        let weight = 24 + phase;
        let rows = self.minimum * weight / 16;
        let bytes = (self.tail_bytes / 32 * weight).max(128 << 10);
        (rows, bytes)
    }
}

pub(super) fn threshold(config: &TabletPoolConfig, tablets: usize) -> Option<PageBudget> {
    // Reserve room for the primary allocator as well as the replica
    // directory. A small node should not wait for both suffixes to grow
    // to the size of the whole per-tablet allowance before the first cut.
    config.label_cache_bytes.map(|bytes| {
        let share = bytes / tablets.max(1);
        PageBudget {
            minimum: (share / 512).clamp(1024, 65536),
            // At most two indexes per tablet. Keep both filters within
            // half a share, including every retained generation. A full
            // filter faults in old bucket pages on almost every new ID.
            filter_bytes: (share / 4).min(256 << 10),
            // A scheduling hint per index, not a new cache allocation.
            tail_bytes: share / 4,
            index_share: (high_watermark(bytes) / tablets.max(1) / 2).max(1),
        }
    })
}

pub(super) enum Plan {
    Seal(IdentityPagePlan),
    Fold(Arc<ReplicaSeriesDirectory>, PageBudget),
    FoldAllocator(Arc<PrimarySeriesAllocator>, PageBudget),
}

pub(super) enum Prepared {
    Seal(PreparedIdentityPages),
    Fold(PreparedDirectoryFold),
    FoldAllocator(PreparedAllocatorFold),
}

impl Prepared {
    fn install(&self, state: &mut DiskTabletState) -> Option<(u64, u64, u64)> {
        match self {
            Self::Seal(pages) => pages
                .install(&mut state.directory, state.allocator.as_mut())
                .then(|| pages.seal_bytes()),
            Self::Fold(fold) => fold.install(&mut state.directory),
            Self::FoldAllocator(fold) => fold.install(state.allocator.as_mut()?),
        }
    }

    fn install_pending(
        &self,
        live: &DiskTabletState,
        staged: &mut PendingTabletState,
        tip: &mut PendingTabletDelta,
    ) -> Option<(u64, u64, u64)> {
        let same_allocator = match (tip.allocator_override(), staged.allocator_override()) {
            (Some(Some(queued)), Some(Some(seed))) => Arc::ptr_eq(queued, seed),
            (Some(None), Some(None)) | (None, None) => true,
            _ => false,
        };
        let same_directory = match (tip.directory_override(), staged.directory_override()) {
            (Some(queued), Some(seed)) => Arc::ptr_eq(queued, seed),
            (None, None) => true,
            _ => false,
        };
        if !same_allocator || !same_directory {
            return None;
        }

        // The pending seed and its last queued delta share two outer Arcs.
        // Under the pool lock, release the queue's handles so an unpinned
        // suffix can swap its immutable base without cloning the whole delta.
        // Always reattach the seed, even when a stale seal is rejected.
        if let Some(tip_slow) = tip.slow.as_deref_mut() {
            tip_slow.directory = None;
            tip_slow.allocator = None;
        }
        let installed = match self {
            Self::Seal(pages) => {
                if let Some(slow) = staged.slow.as_deref_mut() {
                    if let Some(dir) = slow.directory.as_mut() {
                        pages
                            .install(dir, slow.allocator.as_mut().and_then(Option::as_mut))
                            .then(|| pages.seal_bytes())
                    } else if let Some(Some(alloc)) = slow.allocator.as_mut() {
                        let mut dummy = Arc::clone(&live.directory);
                        pages
                            .install(&mut dummy, Some(alloc))
                            .then(|| pages.seal_bytes())
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            Self::Fold(fold) => fold.install(staged.directory_override_mut()?),
            Self::FoldAllocator(fold) => fold.install(staged.allocator_override_mut()?.as_mut()?),
        };
        if let Some(dir) = staged.directory_override().cloned() {
            tip.slow_mut().directory = Some(dir);
        }
        if let Some(alloc) = staged.allocator_override().cloned() {
            tip.slow_mut().allocator = Some(alloc);
        }
        installed
    }
}

pub(super) type Plans = Vec<(TabletId, Plan)>;
pub(super) type Ready = Vec<(TabletId, Prepared)>;

#[derive(Default)]
pub(super) struct SealStats {
    written: u64,
    replaced: u64,
    reused: u64,
}

impl DiskTabletState {
    fn plans(
        &self,
        budget: PageBudget,
        early_cut: Option<(usize, usize)>,
        pending: Option<&PendingTabletState>,
        drain_at: Option<usize>,
    ) -> impl Iterator<Item = Plan> {
        let recovery = early_cut.is_none();
        // Bound wide tails left over from the last recovery chunk. The
        // normal staggered table-capacity heuristic is online-only.
        let early_cut = Some(
            early_cut.unwrap_or_else(|| (usize::MAX, budget.early_cut(self.fence.tablet_id).1)),
        );
        let prepare =
            |plan: IdentityPagePlan| Plan::Seal(plan.with_filter_budget(budget.filter_bytes));
        // One large tail must not force a rewrite of the other index.
        let directory_budget = budget.for_tail(drain_at, || self.directory.unpaged_work_bytes());
        let directory = if !recovery
            && (self.directory.needs_overlay_fold(budget.tail_bytes)
                || directory_budget.minimum == 0 && self.directory.identity_mutation_bytes().0 != 0)
        {
            // Readers can keep the old generation shared across every WAL
            // publication. Compact a private copy outside the pool lock.
            Some(Plan::Fold(self.directory.clone(), directory_budget))
        } else {
            // A fresh read can pin the outer directory on every pass even
            // when every WAL publication drained its overlay. A seal only
            // swaps the immutable bases and can detach that reader at install.
            self.directory
                .page_plan_with_budget(directory_budget.minimum, early_cut)
                .map(prepare)
        };
        let allocator = pending
            .and_then(|p| p.allocator_override())
            .unwrap_or(&self.allocator)
            .as_ref()
            .and_then(|primary| {
                let budget = budget.for_tail(drain_at, || primary.unpaged_work_bytes());
                if !recovery
                    && (!primary.can_detach_for_paging()
                        || budget.minimum == 0 && primary.identity_mutation_bytes().0 != 0)
                {
                    // A continuously staged tablet may never drain its WAL queue.
                    // Only the last staged version can survive the next publication.
                    return Some(Plan::FoldAllocator(primary.clone(), budget));
                }
                primary
                    .page_plan_with_budget(budget.minimum, early_cut)
                    .map(prepare)
            });
        directory.into_iter().chain(allocator)
    }

    pub(super) fn page_recovered<F: Fs>(
        &mut self,
        fs: &F,
        root: &Path,
        threshold: Option<PageBudget>,
        failures: &mut u64,
    ) {
        let Some(budget) = threshold else { return };
        let plans = self
            // Recovery can visit thousands of tablets before online
            // maintenance starts. Leave at most one share per index.
            .plans(budget, None, None, Some(budget.index_share))
            .map(|plan| (self.fence.tablet_id, plan))
            .collect();
        let (ready, errors) = prepare(fs, root, plans);
        *failures = failures.saturating_add(errors);
        for (_, item) in ready {
            if let Prepared::Seal(pages) = item {
                pages.install(&mut self.directory, self.allocator.as_mut());
            }
        }
        // Restoring definitions, validating parts and seeding the allocator
        // can fault the whole directory back in. No online readers exist yet.
        if let Some(directory) = Arc::get_mut(&mut self.directory) {
            rebuild::retire(|| directory.unpin_identity_pages());
        }
        if let Some(allocator) = self.allocator.as_mut().and_then(Arc::get_mut) {
            rebuild::retire(|| allocator.unpin_identity_pages());
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct TrimScanCounts {
    pub(super) tablets_visited: u64,
    pub(super) shared_directory_skipped: u64,
    pub(super) shared_allocator_skipped: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TrimScope {
    pub(super) include_other: bool,
    pub(super) include_allocator: bool,
    pub(super) min_idle: Option<std::time::Duration>,
    pub(super) drain_all_runs: bool,
}

impl Default for TrimScope {
    fn default() -> Self {
        Self {
            include_other: true,
            include_allocator: true,
            min_idle: None,
            drain_all_runs: false,
        }
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    pub(super) fn repair_allowance(&self) -> RecoveryLimit {
        RecoveryLimit::new(&self.config).after(self.identity_unpaged_bytes())
    }

    pub(super) fn repair_charge(&self, remaining: RecoveryLimit) -> RepairCharge {
        RepairCharge {
            shared: self.identity_admission.rebuilding.clone(),
            failures: self.identity_page_failures.clone(),
            recovered_through: self.identity_admission.recovered_through,
            remaining,
            bytes: 0,
        }
    }

    /// Detach only uniquely owned views. Retire the images after releasing the pool lock.
    #[cfg(test)]
    pub(super) fn trim_identity_pages(
        &mut self,
        after: &mut Option<TabletId>,
        limit: usize,
    ) -> Vec<hourwing_faultfs::PageFile> {
        self.trim_identity_pages_observed(after, limit).0
    }

    /// Same as [`Self::trim_identity_pages`] with lock-free scan counts for observability.
    #[cfg(test)]
    pub(super) fn trim_identity_pages_observed(
        &mut self,
        after: &mut Option<TabletId>,
        limit: usize,
    ) -> (Vec<hourwing_faultfs::PageFile>, TrimScanCounts) {
        self.trim_identity_pages_with_scope(after, limit, TrimScope::default())
    }

    /// Scoped identity page trim separating hot-write `Allocator` mappings from
    /// `Directory` / `Label` mappings and supporting idle-age draining.
    pub(super) fn trim_identity_pages_with_scope(
        &mut self,
        after: &mut Option<TabletId>,
        limit: usize,
        scope: TrimScope,
    ) -> (Vec<hourwing_faultfs::PageFile>, TrimScanCounts) {
        let mut candidates = Vec::new();
        let mut counts = TrimScanCounts::default();
        let start = after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        let ids: Vec<_> = self
            .tablets
            .range((start, std::ops::Bound::Unbounded))
            .chain(
                self.tablets
                    .iter()
                    .take_while(|(id, _)| after.is_some_and(|last| **id <= last)),
            )
            .take(limit)
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            *after = Some(id);
            let Some(state) = self.tablets.get_mut(&id) else {
                continue;
            };
            counts.tablets_visited += 1;
            if scope.include_other {
                state.directory.label_pages_to_trim_matching(
                    scope.min_idle,
                    scope.drain_all_runs,
                    &mut candidates,
                );
                if let Some(directory) = Arc::get_mut(&mut state.directory) {
                    directory.unpin_identity_pages_matching(
                        scope.min_idle,
                        scope.drain_all_runs,
                        &mut candidates,
                    );
                } else {
                    counts.shared_directory_skipped += 1;
                }
            }
            if scope.include_allocator {
                if let Some(primary) = state.allocator.as_mut() {
                    if let Some(unique) = Arc::get_mut(primary) {
                        unique.unpin_identity_pages_matching(
                            scope.min_idle,
                            scope.drain_all_runs,
                            &mut candidates,
                        );
                    } else {
                        counts.shared_allocator_skipped += 1;
                    }
                }
            }
        }
        (candidates, counts)
    }

    /// Filter bitmaps in the current generation, and the subset shared by
    /// both indexes. Keep the conservative logical charges for admission.
    pub fn identity_filter_bytes(&self) -> (u64, u64) {
        let mut total = 0;
        let mut shared = 0;
        for state in self.tablets.values() {
            let (bytes, common) = state
                .directory
                .identity_filter_bytes(state.allocator.as_deref());
            total += bytes as u64;
            shared += common as u64;
        }
        (total, shared)
    }

    /// Selected live buffer capacity, overlay definitions and definitions since the last cut.
    pub fn identity_buffer_stats(&self) -> (u64, u64, u64) {
        let mut buffers = 0;
        let mut overlay = 0;
        let mut dirty = 0;
        for state in self.tablets.values() {
            let (bytes, rows) = state.directory.identity_buffers();
            buffers += bytes as u64;
            overlay += rows as u64;
            dirty += state.dirty_defs.len() as u64;
            if let Some(primary) = &state.allocator {
                let (bytes, rows) = primary.identity_buffers();
                buffers += bytes as u64;
                overlay += rows as u64;
            }
        }
        (buffers, overlay, dirty)
    }
    /// Heap payload not represented in the arena and hash capacity counters.
    pub fn identity_mutation_bytes(&self) -> (u64, u64) {
        let mut overlays = 0;
        let mut patches = 0;
        for state in self.tablets.values() {
            let (labels, slots) = state.directory.identity_mutation_bytes();
            overlays += labels as u64;
            patches += slots as u64;
            if let Some(primary) = &state.allocator {
                let (labels, slots) = primary.identity_mutation_bytes();
                overlays += labels as u64;
                patches += slots as u64;
            }
        }
        (overlays, patches)
    }

    /// Paged row counts cover installed indexes. Scratch failures also
    /// include off-lock promotion attempts, even when their seed goes stale.
    pub fn identity_page_stats(&self) -> (u64, u64, u64) {
        let mut directory = 0;
        let mut allocator = 0;
        for state in self.tablets.values() {
            directory += state.directory.paged_identities() as u64;
            allocator += state
                .allocator
                .as_ref()
                .map_or(0, |a| a.paged_identities() as u64);
        }
        (
            directory,
            allocator,
            self.identity_page_failures.load(Ordering::Relaxed),
        )
    }

    /// Logical byte lengths for installed online seals. These counters
    /// exclude recovery, failed builds and preparations that lost a race.
    pub fn identity_seal_bytes(&self) -> (u64, u64, u64) {
        let stats = &self.identity_seals;
        (stats.written, stats.replaced, stats.reused)
    }

    /// Current logical tail and overlay payload, excluding mapped files,
    /// reusable capacity and old reader generations. The queued WAL tip
    /// replaces the live state, so count the larger view of each index.
    pub fn identity_unpaged_bytes(&self) -> usize {
        let costs = |state: &DiskTabletState| {
            (
                state.directory.unpaged_work_bytes(),
                state
                    .allocator
                    .as_ref()
                    .map_or(0, |p| p.unpaged_work_bytes()),
            )
        };
        self.tablets.iter().fold(0usize, |total, (id, state)| {
            let (dir, primary) = costs(state);
            let (pending_dir, pending_primary) =
                self.pending_tablets.get(id).map_or((0, 0), |(_, tip)| {
                    (
                        tip.directory_override()
                            .map_or(0, |d| d.unpaged_work_bytes()),
                        tip.allocator_override()
                            .and_then(|a| a.as_ref())
                            .map_or(0, |p| p.unpaged_work_bytes()),
                    )
                });
            total
                .saturating_add(dir.max(pending_dir))
                .saturating_add(primary.max(pending_primary))
        })
    }

    /// Most recent pressure decision, for diagnostics and peer recovery.
    pub fn identity_paused(&self) -> bool {
        self.identity_admission.paused
    }

    /// Sample once per write group before reserving IDs. A full pass is
    /// needed only while an I/O failure is outstanding, never per sample.
    pub fn check_identity_pressure(&mut self) -> bool {
        if !self.identity_paused() {
            self.update_identity_pressure(false);
        }
        self.identity_paused()
    }

    pub(super) fn update_identity_pressure(&mut self, sealed: bool) {
        let failures = self.identity_page_failures.load(Ordering::Relaxed);
        if failures == self.identity_admission.recovered_through {
            return;
        }
        let Some(budget) = self.config.label_cache_bytes else {
            return;
        };
        let high = high_watermark(budget);
        let bytes = self.identity_unpaged_bytes();
        if bytes >= high {
            self.identity_admission.paused = true;
        } else if bytes <= high / 2 {
            self.identity_admission.paused = false;
            if sealed {
                self.identity_admission.recovered_through = failures;
            }
        }
    }

    #[cfg(test)]
    pub(super) fn plan_identity_pages(&self, cursor: &mut Option<TabletId>) -> Plans {
        self.plan_identity_pages_for(cursor, &self.config)
    }

    pub(super) fn plan_identity_pages_for(
        &self,
        cursor: &mut Option<TabletId>,
        residency: &TabletPoolConfig,
    ) -> Plans {
        self.plan_identity_pages_with_limits(cursor, residency, 8, 16 << 20)
    }

    pub(super) fn plan_identity_pages_with_limits(
        &self,
        cursor: &mut Option<TabletId>,
        residency: &TabletPoolConfig,
        pass_plans: usize,
        pass_bytes: usize,
    ) -> Plans {
        let Some(mut budget) = threshold(&self.config, self.tablets.len()) else {
            return Vec::new();
        };
        // Narrow only the writable tails. Filters must keep rejecting cold
        // misses and the admission / recovery limits stay on the node budget.
        if let Some(resident) = threshold(residency, self.tablets.len()) {
            budget.minimum = budget.minimum.min(resident.minimum);
            budget.tail_bytes = budget.tail_bytes.min(resident.tail_bytes);
        }
        // At high fan-out every index can sit below its row gate while
        // their sum exceeds the node budget. Drain the larger tails even
        // on an idle cluster. Use half a fair share for each of at most
        // two indexes per tablet, retaining the ordinary per-pass limits.
        let drain_at = if self.identity_paused() {
            budget.minimum = 0;
            None
        } else {
            self.config
                .label_cache_bytes
                .map(high_watermark)
                .filter(|high| self.identity_unpaged_bytes() >= *high)
                .map(|_| (budget.index_share / 2).max(1))
        };
        let mut plans = Vec::new();
        let previous = *cursor;
        let start = previous.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        let mut planned_bytes = 0usize;
        for (&id, state) in self
            .tablets
            .range((start, std::ops::Bound::Unbounded))
            .chain(
                self.tablets
                    .iter()
                    .take_while(|(id, _)| previous.is_some_and(|last| **id <= last)),
            )
        {
            let pending = self.pending_tablets.get(&id).map(|(_, staged)| staged);
            let prior = plans.len();
            for plan in state.plans(budget, Some(budget.early_cut(id)), pending, drain_at) {
                planned_bytes = planned_bytes.saturating_add(match &plan {
                    Plan::Seal(plan) => plan.image_bytes(),
                    Plan::Fold(source, budget) => budget.fold_charge(source.fold_input_bytes()),
                    Plan::FoldAllocator(source, budget) => {
                        budget.fold_charge(source.fold_input_bytes())
                    }
                });
                plans.push((id, plan));
            }
            // Leave the first deferred tablet at the head of the next pass.
            // A single oversized tablet may run alone with both indexes.
            if prior != 0 && (plans.len() > pass_plans || planned_bytes > pass_bytes) {
                plans.truncate(prior);
                break;
            }
            *cursor = Some(id);
            if plans.len() >= pass_plans || planned_bytes >= pass_bytes {
                break;
            }
        }
        plans
    }
    pub(super) fn install_identity_pages(&mut self, ready: &Ready, errors: u64) {
        if self.is_poisoned() {
            return;
        }
        record_failures(&self.identity_page_failures, errors);
        let before = self.identity_seals.written;
        for (id, item) in ready {
            if let Some(state) = self.tablets.get_mut(id) {
                // The next WAL publication replaces both live indexes. Also
                // seal the live base while its replacement is queued.
                // The immutable base matches by pointer, and only the tip can
                // receive a fold containing later definitions.
                let installed = match self.pending_tablets.get_mut(id) {
                    None => item.install(state),
                    Some((lsn, staged)) => {
                        let touches_pending = match item {
                            Prepared::Seal(_) => {
                                staged.directory_override().is_some()
                                    || staged.allocator_override().is_some()
                            }
                            Prepared::Fold(_) => staged.directory_override().is_some(),
                            Prepared::FoldAllocator(_) => staged.allocator_override().is_some(),
                        };
                        let live = if !touches_pending || matches!(item, Prepared::Seal(_)) {
                            item.install(state)
                        } else {
                            None
                        };
                        if touches_pending {
                            self.pending_wal_queue
                                .iter_mut()
                                .rev()
                                .find(|batch| batch.end_lsn == *lsn)
                                .and_then(|batch| batch.deltas.get_mut(id))
                                .and_then(|tip| item.install_pending(state, staged, tip))
                                .or(live)
                        } else {
                            live
                        }
                    }
                };
                if let Some((written, replaced, reused)) = installed {
                    let stats = &mut self.identity_seals;
                    stats.written = stats.written.saturating_add(written);
                    stats.replaced = stats.replaced.saturating_add(replaced);
                    stats.reused = stats.reused.saturating_add(reused);
                }
            }
        }
        self.update_identity_pressure(errors == 0 && self.identity_seals.written > before);
    }
}

pub(super) fn prepare<F: Fs>(fs: &F, root: &Path, plans: Plans) -> (Ready, u64) {
    let mut ready = Vec::new();
    let mut errors = 0u64;
    let mut seals: Vec<(TabletId, IdentityPagePlan)> = Vec::new();
    let mut folds: Vec<(TabletId, Plan)> = Vec::new();

    for (id, plan) in plans {
        match plan {
            Plan::Seal(seal_plan) => seals.push((id, seal_plan)),
            other => folds.push((id, other)),
        }
    }

    // Coalesce >= 2 same-pass identity seals (Directory + Allocator) into one
    // shared immutable anonymous backing (1 FD per pass instead of N FDs),
    // preserving exact per-subrange PageKind accounting and directory-before-allocator order.
    if seals.len() >= 2 {
        let primary_kind = seals[0].1.page_kind();
        let ids: Vec<TabletId> = seals.iter().map(|(id, _)| *id).collect();
        let raw_plans: Vec<IdentityPagePlan> = seals.into_iter().map(|(_, p)| p).collect();
        match fs.page_writer(root) {
            Ok(Some(writer)) => {
                match IdentityPagePlan::prepare_batch(raw_plans, writer, primary_kind) {
                    Ok(prepared) => {
                        for (id, pages) in ids.into_iter().zip(prepared) {
                            ready.push((id, Prepared::Seal(pages)));
                        }
                    }
                    Err(_) => {
                        errors = errors.saturating_add(ids.len() as u64);
                    }
                }
            }
            Ok(None) => return (ready, errors),
            Err(_) => {
                errors = errors.saturating_add(ids.len() as u64);
            }
        }
    } else {
        for (id, plan) in seals {
            match fs
                .page_writer(root)
                .and_then(|writer| writer.map(|file| plan.prepare(file)).transpose())
            {
                Ok(Some(pages)) => ready.push((id, Prepared::Seal(pages))),
                Ok(None) => return (ready, errors),
                Err(_) => errors = errors.saturating_add(1),
            }
        }
    }

    for (id, plan) in folds {
        let result = match plan {
            Plan::Seal(plan) => fs
                .page_writer(root)
                .and_then(|writer| writer.map(|file| plan.prepare(file)).transpose())
                .map(|prepared| prepared.map(Prepared::Seal)),
            Plan::Fold(source, budget) => PreparedDirectoryFold::prepare(
                source,
                budget.minimum,
                budget.early_cut(id),
                budget.filter_bytes,
                || fs.page_writer(root),
            )
            .map(|fold| Some(Prepared::Fold(fold))),
            Plan::FoldAllocator(source, budget) => PreparedAllocatorFold::prepare(
                source,
                budget.minimum,
                budget.early_cut(id),
                budget.filter_bytes,
                || fs.page_writer(root),
            )
            .map(|fold| Some(Prepared::FoldAllocator(fold))),
        };
        match result {
            Ok(Some(pages)) => ready.push((id, pages)),
            Ok(None) => break,
            Err(_) => errors = errors.saturating_add(1),
        }
    }

    // Reuse identical directory Bloom bitmaps on matching allocator seals
    // outside the storage lock, even when directory and allocator batches ran
    // in separate shared anonymous backings.
    let dir_indices: Vec<(TabletId, usize)> = ready
        .iter()
        .enumerate()
        .filter_map(|(idx, (id, item))| matches!(item, Prepared::Seal(_)).then_some((*id, idx)))
        .collect();
    for i in 0..ready.len() {
        let tid = ready[i].0;
        let Some(&(_, dir_idx)) = dir_indices.iter().find(|&&(id, idx)| id == tid && idx < i)
        else {
            continue;
        };
        let (left, right) = ready.split_at_mut(i);
        if let (Prepared::Seal(directory), Prepared::Seal(allocator)) =
            (&left[dir_idx].1, &mut right[0].1)
        {
            allocator.reuse_directory_filter(directory);
        }
    }

    (ready, errors)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::RealFs;

    #[test]
    fn repair_allowance_includes_live_and_other_seeds_and_releases_on_drop() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            root.path(),
            Arc::new(hourwing_tablet_contract::SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(1 << 18),
                ..TabletPoolConfig::default()
            },
        )
        .unwrap();
        // Model a live tail leaving 100 bytes free at the 32 MiB boundary.
        let limit = pool.repair_allowance().after((32 << 20) - 100);
        let mut a = pool.repair_charge(limit);
        // One transient failure still gets a retry window.
        a.resize(101, 1).unwrap();
        a.resize(60, 0).unwrap();
        pool.update_identity_pressure(true);
        assert_eq!(pool.identity_admission.recovered_through, 1);
        let mut b = pool.repair_charge(limit);
        b.resize(40, 1).unwrap();
        assert!(b.resize(41, 0).is_err());
        assert!(a.recheck(limit.after(1)).is_err());
        // A rejected resize must not replace the prior reservation.
        drop(b);
        a.recheck(limit.after(40)).unwrap();
        drop(a);
        let mut retry = pool.repair_charge(limit);
        retry.resize(100, 0).unwrap();
        assert_eq!(pool.identity_page_stats().2, 2);
    }

    #[test]
    fn stalled_seal_discards_an_inflight_backfill_page_without_advancing_coverage() {
        use hourwing_faultfs::CrashFs;
        use hourwing_tablet_contract::{NodeId, SampleValue, SimClock};
        let fs = CrashFs::new();
        let mut pool = PersistentTabletPool::open(
            fs.clone(),
            "/pause-page",
            Arc::new(SimClock::default()),
            TabletPoolConfig::default(),
        )
        .unwrap();
        pool.enable_catalog_v2();
        let group = ScopeGroupId::SHARED;
        let tablet = TabletId(1);
        let epoch = Epoch(1);
        let slot = SlotId(1);
        let slots = SlotRange::new(1, 1).unwrap();
        let id = SeriesId::encode(slot, 1).unwrap();
        let cut = TabletSeq(1);
        let maxima = BTreeMap::from([(slot, id.local())]);
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            group,
            tablet,
            slots,
            epoch,
            cut,
            Some(CoverageManifest::ALL_TIME),
            NodeId(1),
        )
        .unwrap();
        pool.register_tablet(TabletRegistration::backfilling_secondary(
            group,
            tablet,
            slots,
            epoch,
            cut,
            maxima.clone(),
            coverage.clone(),
        ))
        .unwrap();
        let origin = OriginSeq::new(epoch, cut, 0);
        let scope = ScopeId::DEFAULT;
        let chunks = vec![LogicalSliceChunk {
            scope_id: scope,
            series_defs: vec![SeriesDef::new(
                scope,
                id,
                vec![CanonicalLabel::new("__name__", "pressure").unwrap()],
                origin,
            )
            .unwrap()],
            samples: vec![TimedSample {
                series_id: id,
                timestamp_ms: 1,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
                origin,
            }],
            exemplars: Vec::new(),
        }];
        let selector = LogicalSliceSelector {
            scope_group: group,
            tablet_id: tablet,
            slot_range: slots,
            scope_filter: None,
            seq_range: SeqRange::new(cut, cut).unwrap(),
            time_range: CoverageManifest::ALL_TIME,
        };
        let header = LogicalSliceHeader {
            content_sha256: compute_logical_slice_digest(&selector, &chunks),
            selector,
            source_epoch: epoch,
            max_local_by_slot: maxima,
            retry_ledger_entries: Vec::new(),
            chunk_count: 1,
        };
        let stage = |pool: &mut PersistentTabletPool<CrashFs, SimClock>| {
            pool.slice_part_writer(tablet, epoch, &chunks)
                .unwrap()
                .write(&header, &chunks)
                .unwrap()
        };
        let unpublished = stage(&mut pool);
        let path = unpublished.parts[0].path.clone();
        assert!(fs.metadata(&path).is_ok());
        pool.identity_admission.paused = true;
        assert!(pool
            .try_install_backfill_page(&header, &chunks, unpublished, None, false)
            .unwrap()
            .is_none());
        assert!(fs.metadata(&path).is_err());
        assert_eq!(pool.tablet_coverage(tablet).unwrap(), &coverage);
        assert!(pool
            .secondary_directory(tablet, epoch)
            .unwrap()
            .verify_known_series(scope, id)
            .is_err());
        assert!(!pool.is_poisoned());
        pool.identity_admission.paused = false;
        let retry = stage(&mut pool);
        let done = pool
            .try_install_backfill_page(&header, &chunks, retry, None, false)
            .unwrap()
            .unwrap();
        assert!(done.fully_caught_up);
        pool.secondary_directory(tablet, epoch)
            .unwrap()
            .verify_known_series(scope, id)
            .unwrap();
    }

    #[test]
    fn online_seals_progress_with_a_fresh_reader_at_every_cut() {
        use hourwing_faultfs::CrashFs;
        use hourwing_tablet_contract::SimClock;

        let pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/identity-plans",
            Arc::new(SimClock::default()),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let id = TabletId(5);
        let slots = SlotRange::new(1, 1).unwrap();
        let epoch = Epoch(1);
        let mut state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                id,
                slots,
                epoch,
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, id, slots, epoch),
            ))
            .unwrap();
        let def = SeriesDef::new(
            ScopeId(1),
            SeriesId::encode(SlotId(1), 1).unwrap(),
            vec![CanonicalLabel::new("__name__", "up").unwrap()],
            OriginSeq::new(epoch, TabletSeq(1), 0),
        )
        .unwrap();
        Arc::make_mut(state.allocator.as_mut().unwrap())
            .restore_existing_ref(&def)
            .unwrap();
        Arc::make_mut(&mut state.directory)
            .apply_series_def(def)
            .unwrap();
        let budget = PageBudget {
            minimum: 1,
            filter_bytes: 0,
            tail_bytes: 0,
            index_share: usize::MAX,
        };
        let online = Some(budget.early_cut(id));
        let root = tempfile::tempdir().unwrap();
        for round in 0..4 {
            let start = 2 * round + 2;
            for local in start..start + 2 {
                let row = SeriesDef::new(
                    ScopeId(1),
                    SeriesId::encode(SlotId(1), local).unwrap(),
                    vec![CanonicalLabel::new("host", local.to_string()).unwrap()],
                    OriginSeq::new(epoch, TabletSeq(local), 0),
                )
                .unwrap();
                Arc::get_mut(state.allocator.as_mut().unwrap())
                    .unwrap()
                    .restore_existing_ref(&row)
                    .unwrap();
                Arc::get_mut(&mut state.directory)
                    .unwrap()
                    .apply_series_def(row)
                    .unwrap();
            }
            // Each reader arrives after the overlay drained and leaves
            // before the next batch. No pass can rely on a unique directory.
            let reader = state.directory.clone();
            let writer = state.allocator.clone().unwrap();
            assert_eq!(reader.identity_buffers().1, 0);
            let plans = state
                .plans(budget, online, None, None)
                .map(|plan| (id, plan))
                .collect();
            let (ready, errors) = prepare(&RealFs::default(), root.path(), plans);
            assert_eq!(errors, 0);
            assert_eq!(ready.len(), 2);
            for (_, item) in &ready {
                assert!(item.install(&mut state).is_some());
            }
            drop(ready);
            let primary = state.allocator.as_ref().unwrap();
            assert_eq!(primary.paged_identities(), reader.len());
            assert!(writer.paged_identities() < reader.len());
            assert_eq!(primary, &writer);
            assert_eq!(Arc::strong_count(&writer), 1);
            assert_eq!(state.directory.paged_identities(), reader.len());
            assert!(reader.paged_identities() < reader.len());
            assert_eq!(state.directory, reader);
            assert_eq!(Arc::strong_count(&reader), 1);
        }
        assert_eq!(state.plans(budget, None, None, None).count(), 0);
        assert_eq!(state.plans(budget, online, None, None).count(), 0);
    }

    #[test]
    fn large_allocator_folds_follow_new_writes_without_copying_or_advancing_the_live_tip() {
        use hourwing_tablet_contract::SimClock;
        const ROWS: u64 = 2049;

        let root = tempfile::tempdir().unwrap();
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            root.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(1 << 18),
                ..TabletPoolConfig::default()
            },
        )
        .unwrap();
        let id = TabletId(11);
        let slots = SlotRange::new(1, 1).unwrap();
        let epoch = Epoch(1);
        let state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                id,
                slots,
                epoch,
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, id, slots, epoch),
            ))
            .unwrap();
        let original = state.allocator.clone().unwrap();
        pool.tablets.insert(id, state);
        let add_batch = |pool: &mut PersistentTabletPool<RealFs, SimClock>, lsn: u64| {
            let (mut next, base) = pool.stage_for_wal_from_pending_or_live(id);
            let alloc_slot = next
                .slow_mut()
                .allocator
                .get_or_insert_with(|| pool.tablets[&id].allocator.clone());
            let primary = Arc::make_mut(alloc_slot.as_mut().unwrap());
            for local in (lsn - 1) * ROWS + 1..=lsn * ROWS {
                let def = SeriesDef::new(
                    ScopeId(1),
                    SeriesId::encode(SlotId(1), local).unwrap(),
                    vec![CanonicalLabel::new("instance", format!("node-{local}")).unwrap()],
                    OriginSeq::new(epoch, TabletSeq(lsn), 0),
                )
                .unwrap();
                primary.restore_existing_ref(&def).unwrap();
            }
            pool.record_pending_batch(lsn, StagedTablets::single(id, next, base), true);
        };
        let prepare_pending = |pool: &PersistentTabletPool<RealFs, SimClock>| {
            let plans = pool.plan_identity_pages(&mut None);
            assert_eq!(plans.len(), 1);
            let (ready, errors) = prepare(pool.fs.as_ref(), root.path(), plans);
            assert_eq!(errors, 0);
            assert_eq!(ready.len(), 1);
            ready
        };
        let tip = |pool: &PersistentTabletPool<RealFs, SimClock>| {
            pool.pending_tablets
                .get(&id)
                .and_then(|(_, pending)| pending.allocator_override())
                .unwrap_or(&pool.tablets[&id].allocator)
                .clone()
                .unwrap()
        };
        add_batch(&mut pool, 1);
        let first = tip(&pool);
        let stale = prepare_pending(&pool);
        add_batch(&mut pool, 2);
        let second = tip(&pool);
        pool.install_identity_pages(&stale, 0);
        assert_eq!(tip(&pool).paged_identities(), ROWS as usize);
        assert_eq!(tip(&pool).identity_buffers().1, ROWS as usize);
        assert_eq!(tip(&pool), second);
        let written = pool.identity_seal_bytes().0;
        assert!(written > 0);
        let ready = prepare_pending(&pool);
        add_batch(&mut pool, 3);
        let third = tip(&pool);
        pool.install_identity_pages(&ready, 0);
        let after = pool.identity_seal_bytes().0;
        assert!(after > written);
        pool.install_identity_pages(&stale, 0);
        pool.install_identity_pages(&ready, 0);
        assert_eq!(pool.identity_seal_bytes().0, after);
        assert!(Arc::ptr_eq(
            pool.tablets[&id].allocator.as_ref().unwrap(),
            &original
        ));
        assert_eq!(first.identity_buffers().1, ROWS as usize);
        assert_eq!(second.identity_buffers().1, 2 * ROWS as usize);
        assert_eq!(third.identity_buffers().1, 2 * ROWS as usize);
        assert_eq!(tip(&pool).identity_buffers().1, ROWS as usize);
        assert_eq!(tip(&pool).paged_identities(), 2 * ROWS as usize);
        assert_eq!(tip(&pool), third);
        drop((stale, ready));
        for (lsn, expected) in [(1, &first), (2, &second), (3, &third)] {
            pool.publish_wal_up_to(&WalFlushMeta {
                flushed_lsn: lsn,
                active_segment_seq: 1,
                closed_segments: Vec::new(),
                total_syncs: lsn,
            });
            let primary = pool.tablets[&id].allocator.as_ref().unwrap();
            assert_eq!(primary.max_local_id(SlotId(1)).unwrap(), lsn * ROWS);
            assert_eq!(
                primary.paged_identities(),
                (lsn as usize - 1) * ROWS as usize
            );
            assert_eq!(primary, expected);
            let ahead = SeriesId::encode(SlotId(1), lsn * ROWS + 1).unwrap();
            assert!(primary.get(ahead).is_none());
        }
    }

    #[test]
    fn online_fold_keeps_a_pinned_reader_and_never_overwrites_pending_wal() {
        check_pinned_wal_install(true);
    }

    #[test]
    fn online_seal_detaches_a_pinned_reader_and_preserves_pending_wal() {
        check_pinned_wal_install(false);
    }

    fn check_pinned_wal_install(fold: bool) {
        use hourwing_tablet_contract::SimClock;

        let dir = tempfile::tempdir().unwrap();
        let config = TabletPoolConfig {
            label_cache_bytes: Some(1 << 18),
            ..TabletPoolConfig::default()
        };
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            dir.path(),
            Arc::new(SimClock::default()),
            config,
        )
        .unwrap();
        let tablet = TabletId(9);
        let slots = SlotRange::new(1, 1).unwrap();
        let epoch = Epoch(1);
        let mut state = pool
            .new_registered_state(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tablet,
                slots,
                epoch,
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, epoch),
            ))
            .unwrap();
        let reader = fold.then(|| state.directory.clone());
        for local in 1..=1024 {
            let def = SeriesDef::new(
                ScopeId(1),
                SeriesId::encode(SlotId(1), local).unwrap(),
                vec![CanonicalLabel::new("host", format!("node-{local}")).unwrap()],
                OriginSeq::new(epoch, TabletSeq(local), 0),
            )
            .unwrap();
            Arc::make_mut(state.allocator.as_mut().unwrap())
                .restore_existing_ref(&def)
                .unwrap();
            Arc::make_mut(&mut state.directory)
                .apply_series_def(def)
                .unwrap();
        }
        let recent = state.directory.clone();
        let primary = state.allocator.clone().unwrap();
        pool.tablets.insert(tablet, state);
        let plans = pool.plan_identity_pages(&mut None);
        assert_eq!(plans.len(), 2);
        let (ready, errors) = prepare(pool.fs.as_ref(), dir.path(), plans);
        assert_eq!(errors, 0);
        assert_eq!(ready.len(), 2);
        let mut expected = recent.clone();
        let stage = |pool: &mut PersistentTabletPool<RealFs, SimClock>,
                     lsn: u64,
                     expected: &mut Arc<ReplicaSeriesDirectory>| {
            let (mut next, base) = pool.stage_for_wal_from_pending_or_live(tablet);
            let def = SeriesDef::new(
                ScopeId(1),
                SeriesId::encode(SlotId(1), 1024 + lsn).unwrap(),
                vec![CanonicalLabel::new("host", format!("late-{lsn}")).unwrap()],
                OriginSeq::new(epoch, TabletSeq(1024 + lsn), 0),
            )
            .unwrap();
            let alloc_slot = next
                .slow_mut()
                .allocator
                .get_or_insert_with(|| pool.tablets[&tablet].allocator.clone());
            Arc::make_mut(alloc_slot.as_mut().unwrap())
                .restore_existing_ref(&def)
                .unwrap();
            let dir_slot = next
                .slow_mut()
                .directory
                .get_or_insert_with(|| pool.tablets[&tablet].directory.clone());
            Arc::make_mut(dir_slot)
                .apply_series_def(def.clone())
                .unwrap();
            Arc::make_mut(expected).apply_series_def(def).unwrap();
            pool.record_pending_batch(lsn, StagedTablets::single(tablet, next, base), true);
        };
        stage(&mut pool, 1, &mut expected);
        stage(&mut pool, 2, &mut expected);
        let pending_primary = pool.pending_tablets[&tablet]
            .1
            .allocator_override()
            .and_then(|a| a.as_ref())
            .cloned()
            .unwrap();
        let pinned_tip = pool.pending_tablets[&tablet]
            .1
            .directory_arc(&pool.tablets[&tablet]);
        pool.install_identity_pages(&ready, errors);
        let live_primary = pool.tablets[&tablet].allocator.as_ref().unwrap();
        let queued_primary = pool.pending_tablets[&tablet]
            .1
            .allocator_override()
            .unwrap()
            .as_ref()
            .unwrap();
        assert_eq!(primary.paged_identities(), 0);
        assert_eq!(live_primary, &primary);
        assert_eq!(live_primary.paged_identities(), 1024);
        assert_eq!(queued_primary, &pending_primary);
        assert_eq!(pending_primary.paged_identities(), 0);
        assert_eq!(queued_primary.paged_identities(), 1024);
        assert!(Arc::ptr_eq(
            queued_primary,
            pool.pending_wal_queue.back().unwrap().deltas[&tablet]
                .allocator_override()
                .unwrap()
                .as_ref()
                .unwrap()
        ));
        let live = &pool.tablets[&tablet].directory;
        assert_eq!(Arc::ptr_eq(&recent, live), fold);
        assert_eq!(live, &recent);
        assert_eq!(live.paged_identities(), if fold { 0 } else { 1024 });
        assert!(pool.identity_seal_bytes().0 > 0);
        let queued = pool.pending_tablets[&tablet]
            .1
            .directory_override()
            .unwrap();
        assert!(Arc::ptr_eq(
            queued,
            pool.pending_wal_queue.back().unwrap().deltas[&tablet]
                .directory_override()
                .unwrap()
        ));
        assert_eq!(pinned_tip.paged_identities(), 0);
        assert_eq!(queued, &pinned_tip);
        assert_eq!(queued.paged_identities(), 1024);
        assert_eq!(queued.identity_buffers().1, 2);
        assert_eq!(queued, &expected);
        drop((pinned_tip, ready));
        // Another reservation must start from the same folded suffix, while
        // the live directory advances by exactly one prefix at each barrier.
        stage(&mut pool, 3, &mut expected);
        for lsn in 1..=3 {
            pool.publish_wal_up_to(&WalFlushMeta {
                flushed_lsn: lsn,
                active_segment_seq: 1,
                closed_segments: Vec::new(),
                total_syncs: lsn,
            });
            let live = &pool.tablets[&tablet].directory;
            let allocator = pool.tablets[&tablet].allocator.as_ref().unwrap();
            assert_eq!(allocator.max_local_id(SlotId(1)).unwrap(), 1024 + lsn);
            assert_eq!(
                allocator.paged_identities(),
                if lsn == 1 { 0 } else { 1024 }
            );
            assert_eq!(live.len() as u64, 1024 + lsn);
            assert_eq!(live.paged_identities(), if lsn == 1 { 0 } else { 1024 });
            for suffix in 1..=3 {
                let id = SeriesId::encode(SlotId(1), 1024 + suffix).unwrap();
                assert_eq!(live.contains_series(id), suffix <= lsn);
                assert_eq!(allocator.get(id), live.get(id));
            }
        }
        assert!(reader.is_none_or(|reader| reader.is_empty()));
        assert_eq!(recent.paged_identities(), 0);
        assert_eq!(recent.identity_buffers().1, if fold { 1024 } else { 0 });
        assert_eq!(pool.tablets[&tablet].directory, expected);
        assert!(pool.plan_identity_pages(&mut None).is_empty());
    }

    fn pool_with_unsealed_labels(
        root: &Path,
        tablets: u64,
        rows: u64,
        role: TabletRole,
    ) -> PersistentTabletPool<RealFs, hourwing_tablet_contract::SimClock> {
        use hourwing_tablet_contract::SimClock;

        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            root,
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(1 << 18),
                ..TabletPoolConfig::default()
            },
        )
        .unwrap();
        let epoch = Epoch(1);
        for number in 1..=tablets {
            let tablet = TabletId(number);
            let slot = number as u16;
            let slots = SlotRange::new(slot, slot).unwrap();
            let mut state = pool
                .new_registered_state(TabletRegistration::standard(
                    ScopeGroupId::SHARED,
                    tablet,
                    slots,
                    epoch,
                    role,
                    CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, epoch),
                ))
                .unwrap();
            let (rows, width) = if number == 1 { (1, 10) } else { (rows, 16_000) };
            for local in 1..=rows {
                let def = SeriesDef::new(
                    ScopeId(1),
                    SeriesId::encode(SlotId(slot), local).unwrap(),
                    vec![CanonicalLabel::new("id", format!("{local:0width$}")).unwrap()],
                    OriginSeq::new(epoch, TabletSeq(local), 0),
                )
                .unwrap();
                if let Some(allocator) = &mut state.allocator {
                    Arc::make_mut(allocator).restore_existing_ref(&def).unwrap();
                }
                Arc::make_mut(&mut state.directory)
                    .apply_series_def(def)
                    .unwrap();
            }
            pool.tablets.insert(tablet, state);
        }
        pool
    }

    #[test]
    fn recovery_seals_short_tails_before_admitting_the_rest_of_the_tablets() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = pool_with_unsealed_labels(root.path(), 3, 32, TabletRole::Primary);
        let budget = threshold(&pool.config, 64);
        let mut failures = 0;
        for state in pool.tablets.values_mut() {
            state.page_recovered(pool.fs.as_ref(), root.path(), budget, &mut failures);
        }
        assert_eq!(failures, 0);
        assert_eq!(pool.identity_page_stats(), (64, 64, 0));
        // Each of the two sealed tablets has 32 unique entries and one
        // 16-bit-per-entry bitmap shared by the two independent indexes.
        assert_eq!(pool.identity_filter_bytes(), (128, 128));
        assert!(pool.identity_unpaged_bytes() < 4096);
        for state in pool.tablets.values() {
            let primary = state.allocator.as_ref().unwrap();
            for definition in state.directory.all_defs() {
                assert_eq!(primary.get(definition.series_id), Some(definition));
            }
        }
    }

    #[test]
    fn healthy_promotion_batch_seals_short_tails_before_install() {
        let root = tempfile::tempdir().unwrap();
        // Each wide tail exceeds 16 MiB / 17 / 2, but fits below both
        // the 1024-row gate and the 1 MiB wide-tail floor.
        let mut pool = pool_with_unsealed_labels(root.path(), 17, 32, TabletRole::Secondary);
        let budget = threshold(&pool.config, pool.tablets.len());
        let mut failures = 0;
        for state in pool.tablets.values_mut() {
            state.page_recovered(pool.fs.as_ref(), root.path(), budget, &mut failures);
        }
        assert_eq!(failures, 0);
        assert_eq!(pool.identity_page_stats(), (16 * 32, 0, 0));

        let mut prepared = BTreeMap::new();
        let mut changes = Vec::new();
        for &id in pool.tablets.keys() {
            prepared.insert(id, pool.promotion_seed(id).unwrap().build().unwrap());
            changes.push(RoleChange::Promote(id, Epoch(2)));
        }
        // Only the one-row tablet should still have a charged heap tail.
        let pending = pool.identity_admission.rebuilding.lock().bytes;
        assert!((1..4096).contains(&pending));
        for result in pool
            .apply_prepared_role_changes(&changes, prepared)
            .unwrap()
        {
            result.unwrap();
        }
        assert_eq!(pool.identity_admission.rebuilding.lock().bytes, 0);
        assert_eq!(pool.identity_page_stats(), (16 * 32, 16 * 32, 0));
        assert!(pool.identity_unpaged_bytes() < 4096);
        for state in pool.tablets.values() {
            let primary = state.allocator.as_ref().unwrap();
            for def in state.directory.all_defs() {
                assert_eq!(primary.get(def.series_id), Some(def));
            }
        }
    }

    #[test]
    fn many_short_tails_share_a_node_budget_without_pausing_healthy_writes() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = pool_with_unsealed_labels(root.path(), 25, 32, TabletRole::Primary);
        let original = pool.tablets[&TabletId(2)].directory.clone();
        let high = high_watermark(pool.config.label_cache_bytes.unwrap());
        assert!(pool.identity_unpaged_bytes() > high);
        let mut cursor = None;
        let mut passes = 0;
        while pool.identity_unpaged_bytes() >= high {
            assert!(!pool.check_identity_pressure());
            let plans = pool.plan_identity_pages(&mut cursor);
            assert!((1..=8).contains(&plans.len()));
            assert!(plans.iter().all(|(id, _)| *id != TabletId(1)));
            let (ready, errors) = prepare(pool.fs.as_ref(), root.path(), plans);
            assert_eq!(errors, 0);
            pool.install_identity_pages(&ready, errors);
            passes += 1;
            assert!(passes <= 12);
        }
        assert!(passes >= 2);
        assert!(pool.plan_identity_pages(&mut cursor).is_empty());
        assert!(!pool.identity_paused());
        let first = &pool.tablets[&TabletId(2)];
        assert_eq!(first.directory.paged_identities(), 32);
        assert_eq!(first.allocator.as_ref().unwrap().paged_identities(), 32);
        assert_eq!(first.directory, original);
        assert_eq!(original.paged_identities(), 0);
    }

    #[test]
    fn failed_seals_pause_growth_and_drain_to_low_water_without_new_writes() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = pool_with_unsealed_labels(root.path(), 4, 224, TabletRole::Primary);
        let epoch = Epoch(1);
        let bytes = pool.identity_unpaged_bytes();
        assert!(bytes > 16 << 20);
        let tablet = TabletId(3);
        let (tip, _) = pool.tablets[&tablet].stage_for_wal();
        pool.pending_tablets.insert(tablet, (1, tip));
        assert_eq!(pool.identity_unpaged_bytes(), bytes);
        let live_dir = Arc::clone(&pool.tablets[&tablet].directory);
        let tip = &mut pool.pending_tablets.get_mut(&tablet).unwrap().1;
        let extra = SeriesDef::new(
            ScopeId(1),
            SeriesId::encode(SlotId(3), 225).unwrap(),
            vec![CanonicalLabel::new("id", "y".repeat(8_000)).unwrap()],
            OriginSeq::new(epoch, TabletSeq(225), 0),
        )
        .unwrap();
        let dir_slot = tip.slow_mut().directory.get_or_insert(live_dir);
        Arc::make_mut(dir_slot).apply_series_def(extra).unwrap();
        assert!((bytes + 8_000..bytes + 10_000).contains(&pool.identity_unpaged_bytes()));
        pool.pending_tablets.remove(&tablet);
        assert_eq!(pool.identity_unpaged_bytes(), bytes);
        assert!(!pool.check_identity_pressure());
        assert!(pool
            .plan_identity_pages(&mut None)
            .iter()
            .all(|(id, _)| *id != TabletId(1)));
        let mut cursor = None;
        for _ in 0..3 {
            let plans = pool
                .plan_identity_pages(&mut None)
                .into_iter()
                .take(1)
                .collect();
            let (ready, errors) = prepare(pool.fs.as_ref(), &root.path().join("missing"), plans);
            assert!(ready.is_empty());
            assert_eq!(errors, 1);
            pool.install_identity_pages(&ready, errors);
            assert!(pool.check_identity_pressure());
            assert_eq!(pool.identity_unpaged_bytes(), bytes);
        }
        for id in 1..=3 {
            let plans = pool.plan_identity_pages(&mut cursor);
            let first: Plans = plans
                .into_iter()
                .take_while(|(tid, _)| tid.0 == id)
                .collect();
            assert_eq!(first.len(), 2);
            let (ready, errors) = prepare(pool.fs.as_ref(), root.path(), first);
            assert_eq!(errors, 0);
            pool.install_identity_pages(&ready, 0);
            cursor = Some(TabletId(id));
            if id == 2 {
                assert!((8 << 20..16 << 20).contains(&pool.identity_unpaged_bytes()));
            }
            assert_eq!(pool.check_identity_pressure(), id < 3);
        }
        assert_eq!(pool.identity_page_stats().2, 3);
        assert!(pool.identity_unpaged_bytes() < 8 << 20);
        assert!(pool
            .tablets
            .values()
            .all(|state| state.directory.all_defs().count() == state.directory.len()));
    }

    #[test]
    fn oversized_tablet_waits_for_its_turn_and_keeps_both_identity_indexes() {
        use hourwing_tablet_contract::SimClock;

        let root = tempfile::tempdir().unwrap();
        let mut pool = PersistentTabletPool::open(
            RealFs::default(),
            root.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(1 << 18),
                ..TabletPoolConfig::default()
            },
        )
        .unwrap();
        let epoch = Epoch(1);
        let add = |state: &mut DiskTabletState,
                   slot,
                   range: std::ops::RangeInclusive<u64>,
                   width: usize| {
            for local in range {
                let def = SeriesDef::new(
                    ScopeId(1),
                    SeriesId::encode(SlotId(slot), local).unwrap(),
                    vec![CanonicalLabel::new("instance", format!("{local:0width$}")).unwrap()],
                    OriginSeq::new(epoch, TabletSeq(local), 0),
                )
                .unwrap();
                Arc::make_mut(state.allocator.as_mut().unwrap())
                    .restore_existing_ref(&def)
                    .unwrap();
                Arc::make_mut(&mut state.directory)
                    .apply_series_def(def)
                    .unwrap();
            }
        };
        let mut readers = Vec::new();
        for number in 1..=3 {
            let tablet = TabletId(number);
            let slot = number as u16;
            let slots = SlotRange::new(slot, slot).unwrap();
            let mut state = pool
                .new_registered_state(TabletRegistration::standard(
                    ScopeGroupId::SHARED,
                    tablet,
                    slots,
                    epoch,
                    TabletRole::Primary,
                    CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, epoch),
                ))
                .unwrap();
            let width = if number == 2 {
                // Both overlays exceed 8 MiB. Their ordinary 4 MiB estimates
                // would let a second tablet start on the same turn.
                readers.push((state.directory.clone(), state.allocator.clone().unwrap()));
                9 << 10
            } else {
                12
            };
            add(&mut state, slot, 1..=1024, width);
            pool.tablets.insert(tablet, state);
        }
        // Leave all jobs ready across multiple turns, including wraparound.
        let mut cursor = None;
        for expected in [vec![1, 1], vec![2, 2], vec![3, 3, 1, 1], vec![2, 2]] {
            let plans = pool.plan_identity_pages(&mut cursor);
            let ids: Vec<_> = plans.iter().map(|(tablet, _)| tablet.0).collect();
            assert_eq!(ids, expected);
            assert_eq!(cursor, ids.last().copied().map(TabletId));
            if ids[0] == 2 {
                assert!(matches!(plans[0].1, Plan::Fold(..)));
                assert!(matches!(plans[1].1, Plan::FoldAllocator(..)));
            }
        }
        assert_eq!(readers[0].0.len(), 0);
        // Once the wide definitions are on disk, a small overlay can still
        // cause a full rewrite. Planning counts the file without reading it.
        let plans = pool.plan_identity_pages(&mut Some(TabletId(1)));
        let (ready, errors) = prepare(pool.fs.as_ref(), root.path(), plans);
        assert_eq!(errors, 0);
        pool.install_identity_pages(&ready, errors);
        drop(ready);
        let state = pool.tablets.get_mut(&TabletId(2)).unwrap();
        let old = state.directory.clone();
        let primary = state.allocator.clone().unwrap();
        assert_eq!(old.paged_identities(), 1024);
        assert_eq!(primary.paged_identities(), 1024);
        assert!(old.fold_input_bytes() > 8 << 20);
        assert!(primary.fold_input_bytes() > 8 << 20);
        add(state, 2, 1025..=1536, 12);
        let mut cursor = None;
        for next in [TabletId(1), TabletId(2)] {
            let plans = pool.plan_identity_pages(&mut cursor);
            assert_eq!(plans.len(), 2);
            assert!(plans.iter().all(|(id, _)| *id == next));
        }
        assert_eq!(old.len(), 1024);
        assert_eq!(primary.max_local_id(SlotId(2)).unwrap(), 1024);
    }

    #[test]
    fn online_cut_is_staggered_without_changing_the_tail_limits() {
        let mut config = TabletPoolConfig::default();
        assert!(threshold(&config, 32).is_none());
        config.label_cache_bytes = Some(32 << 20);
        let budget = threshold(&config, 32).unwrap();
        assert_eq!((budget.minimum, budget.filter_bytes), (2048, 256 << 10));
        let mut cuts = std::collections::BTreeSet::new();
        for tablet in (1..=64).map(TabletId) {
            let (rows, bytes) = budget.early_cut(tablet);
            assert!((3072..4096).contains(&rows));
            assert!((192 << 10..256 << 10).contains(&bytes));
            assert_eq!(budget.early_cut(tablet), (rows, bytes));
            cuts.insert((rows, bytes));
        }
        assert_eq!(cuts.len(), 8);
    }

    #[test]
    fn two_indexes_share_a_fixed_filter_ceiling_across_the_pool() {
        for bytes in [0, 7, 1024, 32 << 20, 1 << 30] {
            let config = TabletPoolConfig {
                label_cache_bytes: Some(bytes),
                ..TabletPoolConfig::default()
            };
            for tablets in [0, 1, 2, 43, 64, 4096] {
                let budget = threshold(&config, tablets).unwrap();
                assert!(budget.filter_bytes <= 256 << 10);
                assert!(budget.filter_bytes * 2 * tablets.max(1) <= bytes / 2);
                if bytes == 32 << 20 && tablets == 43 {
                    // A fresh large suffix gets at least three quarters
                    // of the available space. Keep 12 bits per entry
                    // even after preserving a small recurring prefix.
                    let prefix = 4096 * 2;
                    let suffix = budget.filter_bytes - prefix;
                    assert!((suffix - suffix / 4) * 8 >= 12 * 85_000);
                }
            }
        }
    }

    #[test]
    fn tiny_shares_still_require_a_substantial_new_tail() {
        for bytes in [0, 1, 4096, 64 << 10] {
            let config = TabletPoolConfig {
                label_cache_bytes: Some(bytes),
                ..TabletPoolConfig::default()
            };
            let budget = threshold(&config, 64).unwrap();
            assert_eq!(budget.minimum, 1024);
            for tablet in [TabletId(0), TabletId(1), TabletId(u64::MAX)] {
                let (rows, target) = budget.early_cut(tablet);
                assert!((1536..2048).contains(&rows));
                assert_eq!(target, 128 << 10);
            }
        }
    }

    #[test]
    fn failed_scratch_preparation_keeps_indexes_readable_and_counts_independent_failures() {
        let tablet = TabletId(1);
        let mut state = ReplicaSeriesDirectory::new(tablet, SlotRange::ALL);
        let def = SeriesDef::new(
            ScopeId(1),
            SeriesId::encode(SlotId(1), 1).unwrap(),
            vec![CanonicalLabel {
                name: "__name__".into(),
                value: "up".into(),
            }],
            OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        )
        .unwrap();
        state.apply_series_def(def.clone()).unwrap();
        let plans = vec![
            (tablet, Plan::Seal(state.page_plan(1).unwrap())),
            (tablet, Plan::Seal(state.page_plan(1).unwrap())),
        ];
        let missing = std::path::Path::new(file!()).join("missing");
        let (ready, errors) = prepare(&RealFs::default(), &missing, plans);
        assert!(ready.is_empty());
        assert_eq!(errors, 2);
        assert_eq!(state.get(def.series_id), Some(def));
    }
}
