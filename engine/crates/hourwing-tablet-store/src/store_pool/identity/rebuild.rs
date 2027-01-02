// SPDX-License-Identifier: Apache-2.0
//! Bound unpaged input during recovery and primary promotion.
//! The manifest and its WAL remain authoritative if scratch space is unavailable.
use super::*;

const RESTORE_ROWS: usize = 32 << 10;
const RESTORE_LABEL_BYTES: usize = 8 << 20;
// Express a tablet's share of the WAL input in bytes, charging narrow
// definitions as well as label payload. Only scheduling uses this estimate.
const ROW_CHARGE: usize = RESTORE_LABEL_BYTES / RESTORE_ROWS;
const WAL_BATCH_ROWS: usize = 1024;

fn label_bytes(def: &SeriesDef) -> usize {
    def.canonical_labels.iter().fold(0usize, |bytes, label| {
        bytes
            .saturating_add(label.name.len())
            .saturating_add(label.value.len())
    })
}

pub(in crate::store_pool) struct Rebuild<'a, F> {
    fs: &'a F,
    root: &'a Path,
    filter: Option<usize>,
    failures: &'a mut u64,
    retry_at_boundary: bool,
    limit: super::RecoveryLimit,
    repair: Option<&'a mut super::RepairCharge>,
    rows: usize,
    bytes: usize,
    wal_growth: BTreeMap<TabletId, usize>,
    wal_sweep: bool,
}

impl<'a, F: Fs> Rebuild<'a, F> {
    pub(in crate::store_pool) fn new(
        fs: &'a F,
        root: &'a Path,
        budget: Option<PageBudget>,
        failures: &'a mut u64,
    ) -> Self {
        Self {
            fs,
            root,
            filter: budget.map(|budget| budget.filter_bytes),
            failures,
            retry_at_boundary: false,
            limit: super::RecoveryLimit(usize::MAX),
            repair: None,
            rows: 0,
            bytes: 0,
            wal_growth: BTreeMap::new(),
            wal_sweep: false,
        }
    }

    pub(in crate::store_pool) fn with_limit(mut self, limit: super::RecoveryLimit) -> Self {
        self.limit = limit;
        self
    }

    pub(in crate::store_pool) fn with_repair(
        mut self,
        charge: &'a mut super::RepairCharge,
    ) -> Self {
        self.repair = Some(charge);
        self
    }

    fn account(&mut self, used: impl FnOnce() -> usize) -> Result<()> {
        if let Some(charge) = &mut self.repair {
            // Publish each failed cut once, including the one that aborts a
            // build. Recovery instead owns a cumulative counter at open.
            charge.resize(used(), std::mem::take(self.failures))?;
        } else if self.retry_at_boundary {
            self.limit.check(*self.failures, used)?;
        }
        Ok(())
    }

    // Match page_recovered even with healthy scratch: many prepared
    // indexes may coexist before publication. After repeated failures
    // the shared allowance can force a cut below the per-index share.
    fn tail_minimum(&self, budget: PageBudget, bytes: usize) -> usize {
        if bytes >= budget.index_share
            || self
                .repair
                .as_ref()
                .is_some_and(|charge| charge.needs_cut(bytes))
        {
            0
        } else {
            budget.minimum
        }
    }

    pub(in crate::store_pool) fn failure_count(&self) -> u64 {
        *self.failures
    }

    fn boundary(&mut self, def: &SeriesDef) -> bool {
        self.filter.is_some() && self.charge(label_bytes(def))
    }

    fn charge(&mut self, bytes: usize) -> bool {
        self.rows += 1;
        self.bytes = self.bytes.saturating_add(bytes);
        if self.rows < RESTORE_ROWS && self.bytes < RESTORE_LABEL_BYTES {
            return false;
        }
        self.rows = 0;
        self.bytes = 0;
        self.retry_at_boundary = false;
        true
    }

    fn seal(&mut self, plan: Option<IdentityPagePlan>) -> Option<PreparedIdentityPages> {
        let plan = plan?.with_filter_budget(self.filter?);
        self.prepare(plan)
    }

    fn prepare(&mut self, plan: IdentityPagePlan) -> Option<PreparedIdentityPages> {
        if self.retry_at_boundary {
            return None;
        }
        let ready = self
            .fs
            .page_writer(self.root)
            .and_then(|writer| writer.map(|file| plan.prepare(file)).transpose());
        match ready {
            Ok(Some(pages)) => Some(pages),
            Ok(None) => {
                // This filesystem does not implement temporary pages.
                self.filter = None;
                None
            }
            Err(_) => {
                *self.failures = self.failures.saturating_add(1);
                // A transient I/O error must not keep the rest of a large
                // replay on the heap. Back off for one shared input window,
                // even when every WAL row exceeds the unpaged threshold.
                self.retry_at_boundary = true;
                self.rows = 0;
                self.bytes = 0;
                None
            }
        }
    }

    // Shared across the entire WAL, including rotations. Keep the original
    // validation and dirty-LSN path even for duplicates and origin corrections.
    pub(in crate::store_pool) fn apply_wal(
        &mut self,
        state: &mut DiskTabletState,
        def: &SeriesDef,
        node_lsn: u64,
    ) -> Result<()> {
        let changed = state.apply_durable_definition(def, node_lsn)?;
        if changed && self.filter.is_some() {
            let bytes = label_bytes(def);
            let tid = state.fence.tablet_id;
            let growth = self.wal_growth.entry(tid).or_default();
            *growth = growth.saturating_add(ROW_CHARGE).saturating_add(bytes);
            let growth = *growth;
            let sweep = self.charge(bytes);
            // Encoded bytes can cross the limit between input sweeps, even
            // inside one frame. Repeated corrections add no label payload.
            if (sweep && growth >= RESTORE_LABEL_BYTES)
                || state.directory.unpaged_label_bytes() >= RESTORE_LABEL_BYTES
            {
                self.cut_wal(state, growth, RESTORE_ROWS);
            }
            if sweep {
                // Other tablets become available once replay releases its borrow.
                self.wal_sweep = !self.wal_growth.is_empty();
            }
        }
        Ok(())
    }

    pub(in crate::store_pool) fn finish_wal_record(
        &mut self,
        tablets: &mut BTreeMap<TabletId, DiskTabletState>,
    ) {
        if !std::mem::take(&mut self.wal_sweep) || self.filter.is_none() {
            return;
        }
        // Skip tiny tails, but cap their combined allowance at one window.
        let minimum = (WAL_BATCH_ROWS * ROW_CHARGE).min(RESTORE_LABEL_BYTES / tablets.len().max(1));
        // Share the correction window among active tablets, but don't force
        // a cold rewrite for a handful of edits on a high-fanout node.
        let hard_rows = RESTORE_ROWS
            .div_ceil(self.wal_growth.len().max(1))
            .max(WAL_BATCH_ROWS);
        for (tid, state) in tablets {
            if let Some(&growth) = self.wal_growth.get(tid) {
                if growth >= minimum {
                    self.cut_wal(state, growth, hard_rows);
                }
            }
        }
    }

    fn cut_wal(&mut self, state: &mut DiskTabletState, growth: usize, hard_rows: usize) {
        if self.retry_at_boundary {
            return;
        }
        let tid = state.fence.tablet_id;
        let directory = &mut state.directory;
        let Some(filter) = self.filter else { return };
        // Pure corrections only need a cut for distinct hot slots. Replaying
        // earlier origins for one ID can fill many input windows in one slot.
        let paged = directory.paged_identities();
        let corrections_only = directory.len() == paged;
        // The sweep shares row and byte limits across active tablets.
        // Even one wide append must be able to trigger a cut.
        let hard_bytes = hard_rows * ROW_CHARGE;
        let pages = directory
            .page_plan(if corrections_only { hard_rows } else { 0 })
            .map(|plan| plan.with_filter_budget(filter))
            .filter(|plan| {
                // Keep cheap incremental appends. A correction can prevent
                // reuse of the prefix, so bound expensive mixed tails too.
                corrections_only
                    || paged == 0
                    || directory.unpaged_label_bytes() >= hard_bytes
                    || plan.image_bytes() <= growth.saturating_mul(4)
                    || directory.page_plan(hard_rows).is_some()
            })
            .and_then(|plan| self.prepare(plan));
        if let Some(pages) = pages {
            if pages.install(directory, None) {
                self.wal_growth.remove(&tid);
            }
        }
        // Release the prepared view before unpinning either generation.
        if let Some(owner) = Arc::get_mut(directory) {
            retire(|| owner.unpin_identity_pages());
        }
    }

    pub(in crate::store_pool) fn apply(
        &mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        def: SeriesDef,
    ) -> Result<()> {
        let seal = self.boundary(&def);
        Arc::make_mut(directory).apply_series_def(def)?;
        if seal {
            let plan = directory.page_plan(0);
            self.cut_directory(directory, plan);
            self.account(|| directory.unpaged_work_bytes())?;
        }
        Ok(())
    }

    pub(in crate::store_pool) fn apply_without_label_index(
        &mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        def: SeriesDef,
    ) -> Result<hourwing_tablet_contract::series::DefinitionChange> {
        let seal = self.boundary(&def);
        let change = Arc::make_mut(directory).apply_series_def_without_label_index(def)?;
        if seal {
            let plan = directory.page_plan(0);
            self.cut_directory(directory, plan);
            self.account(|| directory.unpaged_work_bytes())?;
        }
        Ok(change)
    }

    pub(in crate::store_pool) fn finish_directory(
        &mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        tablet: TabletId,
        budget: PageBudget,
    ) -> Result<()> {
        if self.filter.is_some() && self.rows != 0 {
            let minimum = self.tail_minimum(budget, directory.unpaged_work_bytes());
            let plan = directory.page_plan_with_budget(minimum, Some(budget.early_cut(tablet)));
            self.cut_directory(directory, plan);
        }
        self.account(|| directory.unpaged_work_bytes())
    }

    fn cut_directory(
        &mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        plan: Option<IdentityPagePlan>,
    ) {
        if let Some(pages) = self.seal(plan) {
            pages.install(directory, None);
        }
        if let Some(owner) = Arc::get_mut(directory) {
            retire(|| owner.unpin_identity_pages());
        }
    }

    pub(in crate::store_pool) fn seed(
        &mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        allocator: &mut Arc<PrimarySeriesAllocator>,
        promotion_tail: Option<PageBudget>,
    ) -> Result<()> {
        // Pin the outer handle only. A promotion can arrive with a large
        // unflushed overlay, so avoid cloning the map in definitions_snapshot.
        // ID order keeps the highest alias authoritative. Take the mutable
        // allocator once per chunk, since a cut can swap its backing store.
        let source = Arc::clone(directory);
        let mut target = Arc::make_mut(allocator);
        for def in source.all_defs() {
            target.restore_existing_ref(&def)?;
            if self.boundary(&def) {
                let plan = target.page_plan(0);
                self.cut_allocator(directory, allocator, plan);
                self.account(|| allocator.unpaged_work_bytes())?;
                target = Arc::make_mut(allocator);
            }
        }
        // Recovery finishes both indexes in page_recovered. A batch of
        // promotions may hold many ready allocators before installation.
        // Apply the per-index share to each remaining tail and
        // release cold runs touched by its lookups, even without a new cut.
        if let Some(budget) = promotion_tail.filter(|_| self.rows != 0 && self.filter.is_some()) {
            let plan = allocator.page_plan_with_budget(
                self.tail_minimum(budget, allocator.unpaged_work_bytes()),
                Some(budget.early_cut(allocator.tablet_id())),
            );
            self.cut_allocator(directory, allocator, plan);
        }
        if self.repair.is_some() {
            self.account(|| allocator.unpaged_work_bytes())?;
        }
        Ok(())
    }

    fn cut_allocator(
        &mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        allocator: &mut Arc<PrimarySeriesAllocator>,
        plan: Option<IdentityPagePlan>,
    ) {
        if let Some(pages) = self.seal(plan) {
            pages.install(directory, Some(allocator));
        }
        if let Some(owner) = Arc::get_mut(allocator) {
            retire(|| owner.unpin_identity_pages());
        }
    }
}

pub(super) fn retire(mut next: impl FnMut() -> Option<hourwing_faultfs::PageFile>) {
    while let Some(mut pages) = next() {
        if !pages.unpin() {
            // A retained view or a failed OS hint must not stall recovery.
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::{CrashFs, CrashLimits, RealFs};
    use hourwing_tablet_contract::lease::SimClock;
    use hourwing_tablet_contract::{SampleValue, SubBatchId};

    fn definition(local: u64, name: u64) -> SeriesDef {
        SeriesDef::new(
            ScopeId(1),
            SeriesId::encode(SlotId(1), local).unwrap(),
            vec![CanonicalLabel::new("id", name.to_string()).unwrap()],
            OriginSeq::new(Epoch(1), TabletSeq(local), 0),
        )
        .unwrap()
    }

    const BUDGET: Option<PageBudget> = Some(PageBudget {
        minimum: 1024,
        filter_bytes: 256 << 10,
        tail_bytes: 128 << 10,
        index_share: 256 << 10,
    });

    fn replay_interleaved_wal<F: Fs + Clone>(
        fs: F,
        root: &Path,
        restart: impl Fn(&F) -> F,
        paged: usize,
    ) {
        let config = TabletPoolConfig {
            // Neither tablet reaches the normal final cut or the allocator
            // rebuild boundary. Only a shared WAL cut can produce pages.
            label_cache_bytes: Some(64 << 20),
            ..TabletPoolConfig::default()
        };
        let open = |disk| {
            PersistentTabletPool::open(disk, root, Arc::new(SimClock::new(0)), config).unwrap()
        };
        let mut pool = open(fs.clone());
        pool.enable_catalog_v2();
        let group = ScopeGroupId::SHARED;
        let epoch = Epoch(2);
        let scope = ScopeId(2);
        let primary = TabletId(1);
        let replica = TabletId(2);
        for (tid, role) in [
            (primary, TabletRole::Primary),
            (replica, TabletRole::Secondary),
        ] {
            let slot = tid.0 as u16;
            let range = SlotRange::new(slot, slot).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                group,
                tid,
                range,
                epoch,
                role,
                CoverageManifest::new_full(group, tid, range, epoch),
            ))
            .unwrap();
        }
        let half = RESTORE_ROWS as u64 / 2;
        let def = |slot, local, first| {
            SeriesDef::new(
                scope,
                SeriesId::encode(SlotId(slot), local).unwrap(),
                vec![CanonicalLabel::new("id", local.to_string()).unwrap()],
                OriginSeq::new(first, TabletSeq::FIRST, 0),
            )
            .unwrap()
        };
        let last = def(1, half, epoch);
        let write = TabletWriteSubBatch {
            tablet_id: primary,
            epoch,
            scope_id: scope,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs: (1..=half).map(|n| def(1, n, epoch)).collect(),
            samples: vec![(last.series_id, 100, SampleValue::Float(1.0))],
            exemplars: Vec::new(),
        };
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![write.clone()],
            })
            .results[0]
            .is_ok());
        pool.advance_committed_seq(primary, epoch, TabletSeq::FIRST)
            .unwrap();

        // A sparse replica prefix, an earlier origin and then a durable
        // duplicate (omitted on the wire). All must survive the first cut.
        let earlier = def(2, 1_000_001, Epoch(1));
        for seq in 1..=3 {
            let frame = TabletReplicateFrame {
                tablet_id: replica,
                epoch,
                tablet_seq: TabletSeq(seq),
                scope_id: scope,
                sub_batch_id: SubBatchId(u128::from(seq)),
                payload_sha256: [seq as u8; 32],
                piggybacked_committed_seq: TabletSeq(seq),
                inline_series_defs: if seq == 1 {
                    (1..=half).map(|n| def(2, 1_000_000 + n, epoch)).collect()
                } else {
                    vec![earlier.clone()]
                },
                samples: vec![TimedSample {
                    series_id: earlier.series_id,
                    timestamp_ms: seq as i64,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(seq as f64),
                    origin: OriginSeq::new(epoch, TabletSeq(seq), 0),
                }],
                exemplars: Vec::new(),
            };
            assert!(pool
                .apply_node_replicate_batch(NodeReplicateBatch {
                    frames: vec![frame],
                })
                .results[0]
                .is_ok());
        }
        let expected = [primary, replica].map(|tid| {
            let state = &pool.tablets[&tid];
            assert_eq!(state.dirty_defs.len(), half as usize);
            (
                state.fence.clone(),
                state.coverage.clone(),
                state.dirty_defs.clone(),
            )
        });
        assert!(pool.active_wal_segment_seq() > 1);
        let tip = root.join(wal_segment_filename(pool.active_wal_segment_seq()));
        drop(pool);
        let tear = |fs: &F, path: &Path| {
            let valid = fs.metadata(path).unwrap().len;
            fs.open(path, Open::RW)
                .unwrap()
                .persist_torn(&[0xaa; 7], Some(valid))
                .unwrap();
            valid
        };
        let valid = tear(&fs, &tip);
        let mut disk = fs;
        for _ in 0..2 {
            disk = restart(&disk);
            let mut pool = open(disk.clone());
            assert_eq!(disk.metadata(&tip).unwrap().len, valid);
            assert_eq!(pool.identity_page_stats(), (paged as u64, 0, 0));
            for (tid, (fence, coverage, dirty)) in [primary, replica].into_iter().zip(&expected) {
                let state = &pool.tablets[&tid];
                assert_eq!(&state.fence, fence);
                assert_eq!(&state.coverage, coverage);
                assert_eq!(&state.dirty_defs, dirty);
                assert_eq!(state.directory.paged_identities(), paged / 2);
                assert_eq!(state.directory.len(), half as usize);
            }
            let owner = &pool.tablets[&primary];
            assert_eq!(
                owner.allocator.as_ref().unwrap().get(last.series_id),
                Some(last.clone())
            );
            assert_eq!(
                pool.tablets[&replica].directory.get(earlier.series_id),
                Some(earlier.clone())
            );
            assert!(pool.tablets[&replica].allocator.is_none());
            let retry = pool.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![write.clone()],
            });
            assert!(retry.results[0].as_ref().unwrap().deduplicated_from_ledger);
        }

        // A CRC-valid conflicting definition after the shared cut must
        // reject the open before the later torn tail can be truncated.
        let mut pool = open(disk.clone());
        let mut conflict = last;
        conflict.canonical_labels = vec![CanonicalLabel::new("id", "conflict").unwrap()];
        let payload = WalRecordPayload::PrimaryWrite {
            recorded_at: MonoMillis(0),
            sub_batch_id: SubBatchId(2),
            payload_sha256: [2; 32],
            series_defs: vec![conflict],
            samples: vec![],
            exemplars: Vec::new(),
        };
        pool.append_wal_or_poison(&[(primary, epoch, TabletSeq(2), scope, payload)])
            .unwrap();
        let tip = root.join(wal_segment_filename(pool.active_wal_segment_seq()));
        drop(pool);
        let valid = tear(&disk, &tip);
        let disk = restart(&disk);
        assert!(matches!(
            PersistentTabletPool::open(disk.clone(), root, Arc::new(SimClock::new(0)), config),
            Err(ContractError::SeriesDefinitionConflict { .. })
        ));
        assert_eq!(disk.metadata(&tip).unwrap().len, valid + 7);
    }

    #[test]
    fn wal_rebuild_shares_one_cut_across_roles_and_rotations() {
        let root = tempfile::tempdir().unwrap();
        replay_interleaved_wal(
            RealFs::default(),
            root.path(),
            |_| RealFs::default(),
            RESTORE_ROWS,
        );
    }

    #[test]
    fn wal_rebuild_survives_crashes_without_scratch() {
        let fs = CrashFs::with_limits(CrashLimits {
            max_file_bytes: 4 << 20,
            max_total_bytes: 16 << 20,
            ..CrashLimits::default()
        });
        replay_interleaved_wal(
            fs,
            Path::new("/wal-rebuild"),
            |fs| fs.crash_image().recover(),
            0,
        );
    }

    fn wal_replica(tid: TabletId) -> DiskTabletState {
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/state",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        pool.enable_catalog_v2();
        let group = ScopeGroupId::SHARED;
        let range = SlotRange::new(1, 1).unwrap();
        let epoch = Epoch(1);
        pool.new_registered_state(TabletRegistration::standard(
            group,
            tid,
            range,
            epoch,
            TabletRole::Secondary,
            CoverageManifest::new_full(group, tid, range, epoch),
        ))
        .unwrap()
    }

    #[test]
    fn wal_rebuild_seals_origin_corrections_inside_one_frame() {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let mut errors = 0;
        let mut rebuild = Rebuild::new(&fs, root.path(), BUDGET, &mut errors);
        let tid = TabletId(1);
        let mut state = wal_replica(tid);
        let window = RESTORE_ROWS as u64;
        let late = |n| SeriesDef {
            first_origin: OriginSeq::new(Epoch(1), TabletSeq(3 * window + 1), 0),
            ..definition(n, n)
        };
        for n in 1..=2 * window {
            rebuild.apply(&mut state.directory, late(n)).unwrap();
        }
        assert_eq!(state.directory.paged_identities(), 2 * RESTORE_ROWS);

        // A window of real changes to just one slot should leave it hot.
        let mut hot = late(1);
        for seq in (2 * window + 1..=3 * window).rev() {
            hot.first_origin = OriginSeq::new(Epoch(1), TabletSeq(seq), 0);
            rebuild.apply_wal(&mut state, &hot, 1).unwrap();
        }
        assert!(rebuild.wal_growth[&tid] >= RESTORE_LABEL_BYTES);
        assert!(state.directory.page_plan(1).is_some());

        // No new IDs, record sweep or final recovery cut. The sealed count
        // cannot show a rewrite, so check the absence of pending slots.
        for n in 1..=2 * window {
            rebuild.apply_wal(&mut state, &definition(n, n), 2).unwrap();
            if n % window == 0 {
                assert!(state.directory.page_plan(1).is_none());
                assert!(rebuild.wal_growth.is_empty());
                let row = definition(n, n);
                assert_eq!(state.directory.get(row.series_id), Some(row));
            }
        }
        let first = definition(1, 1);
        rebuild.apply_wal(&mut state, &first, 3).unwrap();
        rebuild.apply_wal(&mut state, &late(1), 4).unwrap();
        assert!(matches!(
            rebuild.apply_wal(&mut state, &definition(1, 2), 5),
            Err(ContractError::SeriesDefinitionConflict { .. })
        ));
        assert_eq!(state.dirty_defs[&first.series_id], 2);
        assert_eq!((rebuild.rows, rebuild.bytes), (0, 0));
        assert!(rebuild.wal_growth.is_empty());
        assert!(state
            .directory
            .all_defs()
            .eq((1..=2 * window).map(|n| definition(n, n))));
        assert_eq!(errors, 0);
    }

    #[test]
    fn wal_rebuild_corrections_share_a_sweep_and_survive_scratch_failure() {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("missing");
        let fs = RealFs::default();
        let mut errors = 0;
        let mut rebuild = Rebuild::new(&fs, root.path(), BUDGET, &mut errors);
        let ids = [TabletId(1), TabletId(2)];
        let mut tablets = BTreeMap::from(ids.map(|tid| (tid, wal_replica(tid))));
        let window = RESTORE_ROWS as u64;
        let sparse = |n| definition(1_000_000 + n, n);
        let corrected = |n| SeriesDef {
            first_origin: OriginSeq::new(Epoch(1), TabletSeq(n), 0),
            ..sparse(n)
        };
        for state in tablets.values_mut() {
            state.track_dirty_defs = false;
            for n in 1..=window {
                rebuild.apply(&mut state.directory, sparse(n)).unwrap();
            }
        }
        for n in 1..=window {
            let row = corrected(n);
            for tid in ids {
                rebuild
                    .apply_wal(tablets.get_mut(&tid).unwrap(), &row, n)
                    .unwrap();
                rebuild.finish_wal_record(&mut tablets);
            }
            if n == window / 2 {
                assert!(rebuild.wal_growth.is_empty());
                assert!(tablets.values().all(|s| s.directory.page_plan(1).is_none()));
                rebuild.root = &missing;
            }
        }
        assert!(rebuild.retry_at_boundary);
        assert!(rebuild.filter.is_some());
        assert_eq!(errors, 1);
        for state in tablets.values() {
            assert!(state.dirty_defs.is_empty());
            assert!(state.directory.all_defs().eq((1..=window).map(corrected)));
        }
    }

    #[test]
    fn wal_rebuild_bounds_wide_appends_even_when_a_correction_forces_a_full_rewrite() {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let mut errors = 0;
        let tid = TabletId(1);
        let mut state = wal_replica(tid);
        // Each definition occupies just over one 256 KiB tablet share
        // when a WAL sweep spans 32 tablets. Keep the test image small.
        let wide = |n| {
            let mut row = definition(n, n);
            for i in 0..16 {
                row.canonical_labels
                    .push(CanonicalLabel::new(format!("key{i:02}"), "x".repeat(16384)).unwrap());
            }
            row
        };
        let mut rebuild = Rebuild::new(&fs, root.path(), BUDGET, &mut errors);
        for n in 1..=8 {
            rebuild.apply(&mut state.directory, wide(n)).unwrap();
        }
        let plan = state.directory.page_plan(1);
        rebuild.cut_directory(&mut state.directory, plan);
        assert_eq!(state.directory.unpaged_label_bytes(), 0);

        let mut correction = wide(2);
        correction.first_origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        rebuild.apply_wal(&mut state, &correction, 1).unwrap();
        assert_eq!(state.directory.unpaged_label_bytes(), 0);
        rebuild.apply_wal(&mut state, &wide(9), 2).unwrap();
        let growth = rebuild.wal_growth[&tid];
        assert!(state.directory.page_plan(1).unwrap().image_bytes() > 4 * growth);
        assert!(state.directory.page_plan(WAL_BATCH_ROWS).is_none());
        rebuild.cut_wal(&mut state, growth, WAL_BATCH_ROWS);
        assert_eq!(state.directory.paged_identities(), 9);
        assert_eq!(state.directory.get(correction.series_id), Some(correction));
        assert_eq!(state.directory.unpaged_label_bytes(), 0);
        assert!(rebuild.wal_growth.is_empty());

        // Even without a correction a single wide append must be enough.
        rebuild.apply_wal(&mut state, &wide(10), 3).unwrap();
        assert!(state.directory.page_plan(1).is_none());
        let growth = rebuild.wal_growth[&tid];
        rebuild.cut_wal(&mut state, growth, WAL_BATCH_ROWS);
        assert_eq!(state.directory.paged_identities(), 10);
        assert_eq!(state.directory.unpaged_label_bytes(), 0);
        assert!(rebuild.wal_growth.is_empty());
        for n in [9, 10] {
            let row = wide(n);
            assert_eq!(state.directory.get(row.series_id), Some(row));
        }
        // Start replay with one unsealed manifest row. The arena fills
        // before the first 8 MiB of WAL input or the end of this frame.
        rebuild.apply(&mut state.directory, wide(11)).unwrap();
        let mut replay = Rebuild::new(&fs, root.path(), BUDGET, &mut errors);
        for n in 12..=42 {
            replay.apply_wal(&mut state, &wide(n), 4).unwrap();
        }
        assert!(replay.bytes > 0 && replay.bytes < RESTORE_LABEL_BYTES);
        assert_eq!(state.directory.paged_identities(), 42);
        assert_eq!(state.directory.unpaged_label_bytes(), 0);
        assert_eq!(errors, 0);
    }

    #[test]
    fn wal_rebuild_seals_sparse_appends_and_defers_rewriting_a_corrected_prefix() {
        let root = tempfile::tempdir().unwrap();
        let fs = RealFs::default();
        let mut errors = 0;
        let mut rebuild = Rebuild::new(&fs, root.path(), BUDGET, &mut errors);
        let tid = TabletId(1);
        let mut state = wal_replica(tid);
        let sparse = |n| definition(1_000_000 + n, n);
        for n in 1..=RESTORE_ROWS as u64 {
            rebuild.apply_wal(&mut state, &sparse(n), 1).unwrap();
        }
        // No finish_wal_record or final page_recovered has run yet.
        assert_eq!(state.directory.paged_identities(), RESTORE_ROWS);
        let first = sparse(1);
        rebuild.apply_wal(&mut state, &first, 2).unwrap();
        assert_eq!(state.dirty_defs[&first.series_id], 1);
        assert!(rebuild.wal_growth.is_empty());
        assert!(matches!(
            rebuild.apply_wal(&mut state, &definition(1_000_001, 2), 3),
            Err(ContractError::SeriesDefinitionConflict { .. })
        ));
        // Simulate pressure from other tablets. Fresh sparse IDs can seal
        // without rewriting the previous 32K-row image.
        rebuild.rows = RESTORE_ROWS - 1024;
        for n in RESTORE_ROWS + 1..=RESTORE_ROWS + 1024 {
            rebuild.apply_wal(&mut state, &sparse(n as u64), 4).unwrap();
        }
        let mut tablets = BTreeMap::from([(tid, state)]);
        rebuild.finish_wal_record(&mut tablets);
        let state = tablets.get_mut(&tid).unwrap();
        let prefix = RESTORE_ROWS + 1024;
        assert_eq!(state.directory.paged_identities(), prefix);
        assert!(rebuild.wal_growth.is_empty());
        let mut corrected = first;
        corrected.first_origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        rebuild.apply_wal(state, &corrected, 5).unwrap();
        assert_eq!(state.dirty_defs[&corrected.series_id], 5);
        // This edit spans the cut. A small append can no longer pay for
        // rebuilding every run. Both changes must still be readable.
        rebuild.rows = RESTORE_ROWS - 1024;
        for n in prefix + 1..=prefix + 1024 {
            rebuild.apply_wal(state, &sparse(n as u64), 6).unwrap();
        }
        rebuild.finish_wal_record(&mut tablets);
        let state = &tablets[&tid];
        assert_eq!(state.directory.paged_identities(), prefix);
        assert_eq!(state.directory.get(corrected.series_id), Some(corrected));
        let tail = sparse(prefix as u64 + 1024);
        assert_eq!(state.directory.get(tail.series_id), Some(tail));
        assert_eq!(errors, 0);
    }

    #[test]
    fn primary_recovery_seals_a_concentrated_history_before_finishing_the_tablet() {
        let fs = RealFs::default();
        let root = std::env::temp_dir();
        let mut failures = 0;
        let tablet = TabletId(1);
        let range = SlotRange::new(1, 1).unwrap();
        let mut dir = Arc::new(ReplicaSeriesDirectory::new(tablet, range));
        let mut loader = Rebuild::new(&fs, &root, BUDGET, &mut failures);
        let cut = RESTORE_ROWS as u64;
        for local in 1..=cut * 2 {
            loader.apply(&mut dir, definition(local, local)).unwrap();
            if local % cut == 0 {
                assert_eq!(dir.paged_identities(), local as usize);
            }
        }
        let alias = definition(cut * 2 + 1, 1);
        loader.apply(&mut dir, alias.clone()).unwrap();
        assert!(dir.has_label_aliases());
        assert!(matches!(
            loader.apply(&mut dir, definition(1, 2)),
            Err(ContractError::SeriesDefinitionConflict { .. })
        ));

        let mut allocator = Arc::new(
            PrimarySeriesAllocator::from_max_local_ids(tablet, range, &BTreeMap::new()).unwrap(),
        );
        Rebuild::new(&fs, &root, BUDGET, &mut failures)
            .seed(&mut dir, &mut allocator, None)
            .unwrap();
        assert_eq!(failures, 0);
        assert_eq!(allocator.paged_identities(), RESTORE_ROWS * 2);
        for local in [1, cut, cut + 1, cut * 2] {
            let def = definition(local, local);
            assert_eq!(allocator.get(def.series_id), Some(def.clone()));
            assert_eq!(dir.get(def.series_id), Some(def));
        }
        let resolve = |alloc: &mut Arc<PrimarySeriesAllocator>, def: &SeriesDef| {
            Arc::make_mut(alloc)
                .get_or_allocate(
                    def.scope_id,
                    SlotId(1),
                    def.canonical_labels.clone(),
                    def.first_origin,
                )
                .unwrap()
        };
        assert_eq!(resolve(&mut allocator, &definition(1, 1)), (alias, false));
        let next = definition(2 * cut + 2, 0);
        assert_eq!(resolve(&mut allocator, &next), (next, true));
    }

    #[test]
    fn replay_retries_a_failed_cut_after_bounded_input_without_a_per_row_retry() {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("missing");
        let fs = RealFs::default();
        for (wal, recover_at_promotion) in [(true, false), (false, false), (true, true)] {
            let mut errors = 0;
            let mut replay = Rebuild::new(&fs, &missing, BUDGET, &mut errors);
            let mut state = wal_replica(TabletId(1));
            state.track_dirty_defs = false;
            let wide = |n| {
                let mut def = definition(n * 37, n);
                def.canonical_labels
                    .push(CanonicalLabel::new("wide", "x".repeat(16384)).unwrap());
                def
            };
            let append = |replay: &mut Rebuild<'_, RealFs>, state: &mut DiskTabletState, n| {
                if wal {
                    replay.apply_wal(state, &wide(n), n).unwrap();
                } else {
                    replay.apply(&mut state.directory, wide(n)).unwrap();
                }
            };
            for n in 1..=768 {
                append(&mut replay, &mut state, n);
            }
            // The wide WAL tail remains above the cut threshold for 256
            // consecutive rows. The missing path is still tried only once.
            assert_eq!(*replay.failures, 1);
            assert_eq!(state.directory.paged_identities(), 0);
            assert!(state.directory.all_defs().eq((1..=768).map(wide)));
            if recover_at_promotion {
                for n in 769..=1280 {
                    append(&mut replay, &mut state, n);
                }
                assert_eq!(*replay.failures, 2);
                assert!(replay.retry_at_boundary);
                replay.root = root.path();
                let mut allocator = Arc::new(
                    PrimarySeriesAllocator::from_max_local_ids(
                        TabletId(1),
                        SlotRange::new(1, 1).unwrap(),
                        &BTreeMap::new(),
                    )
                    .unwrap(),
                );
                replay
                    .seed(&mut state.directory, &mut allocator, BUDGET)
                    .unwrap();
                assert!(!replay.retry_at_boundary);
                assert_eq!(*replay.failures, 2);
                assert!(allocator.paged_identities() >= 1000);
                for n in 1..=1280 {
                    let def = wide(n);
                    assert_eq!(allocator.get(def.series_id), Some(def));
                }
                continue;
            }
            replay.root = root.path();
            for n in 769..=1024 {
                append(&mut replay, &mut state, n);
            }
            assert!(state.directory.paged_identities() >= 1000);
            assert!(state.directory.unpaged_label_bytes() < (1 << 20));
            assert_eq!(*replay.failures, 1);
            assert!(state.directory.all_defs().eq((1..=1024).map(wide)));
        }
    }

    #[test]
    fn retained_tail_seals_at_its_share_and_charges_only_unpaged_bytes() {
        let volume = tempfile::tempdir().unwrap();
        let missing = volume.path().join("missing");
        let pool = PersistentTabletPool::open(
            RealFs::default(),
            volume.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(0),
                ..TabletPoolConfig::default()
            },
        )
        .unwrap();
        let limit = pool.repair_allowance().after(32 << 20);
        let tablet = TabletId(1);
        let slots = SlotRange::new(1, 1).unwrap();
        let attempt = |root: &Path, spare: usize| -> Result<usize> {
            let mut charge = pool.repair_charge(limit);
            let mut errors = 0;
            let mut directory = Arc::new(ReplicaSeriesDirectory::new(tablet, slots));
            let mut loader =
                Rebuild::new(pool.fs.as_ref(), root, BUDGET, &mut errors).with_repair(&mut charge);
            let def = definition(1, 1);
            loader.apply(&mut directory, def.clone())?;
            let bytes = directory.unpaged_work_bytes();
            let budget = PageBudget {
                index_share: bytes + spare,
                ..BUDGET.unwrap()
            };
            loader.finish_directory(&mut directory, tablet, budget)?;
            assert_eq!(charge.bytes, directory.unpaged_work_bytes());
            assert_eq!(directory.get(def.series_id), Some(def));
            Ok(directory.paged_identities())
        };
        // One byte below the share is left alone. Equality seals even
        // without a single prior failure. A zero remaining allowance is
        // enforced only after the second failed attempt.
        assert_eq!(attempt(volume.path(), 1).unwrap(), 0);
        assert_eq!(attempt(volume.path(), 0).unwrap(), 1);
        assert_eq!(pool.identity_page_stats().2, 0);
        assert_eq!(attempt(&missing, 0).unwrap(), 0);
        assert_eq!(pool.identity_page_stats().2, 1);
        assert!(matches!(
            attempt(&missing, 0),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(pool.identity_page_stats().2, 2);
        assert_eq!(attempt(volume.path(), 0).unwrap(), 1);
        assert_eq!(pool.identity_admission.rebuilding.lock().bytes, 0);
    }

    #[test]
    fn a_short_repair_tail_can_seal_after_the_node_allowance_is_exhausted() {
        let volume = tempfile::tempdir().unwrap();
        let missing = volume.path().join("missing");
        let pool = PersistentTabletPool::open(
            RealFs::default(),
            volume.path(),
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                label_cache_bytes: Some(0),
                ..TabletPoolConfig::default()
            },
        )
        .unwrap();
        let limit = pool.repair_allowance().after(32 << 20);
        super::super::record_failures(&pool.identity_page_failures, 2);
        let tablet = TabletId(1);
        let slots = SlotRange::new(1, 1).unwrap();
        for seeding in [false, true] {
            for (root, healthy) in [(missing.as_path(), false), (volume.path(), true)] {
                let mut charge = pool.repair_charge(limit);
                let mut errors = 0;
                let mut loader = Rebuild::new(pool.fs.as_ref(), root, BUDGET, &mut errors)
                    .with_repair(&mut charge);
                let mut directory = Arc::new(ReplicaSeriesDirectory::new(tablet, slots));
                loader.apply(&mut directory, definition(1, 1)).unwrap();
                let result = if seeding {
                    let mut allocator = Arc::new(
                        PrimarySeriesAllocator::from_max_local_ids(tablet, slots, &BTreeMap::new())
                            .unwrap(),
                    );
                    let result = loader.seed(&mut directory, &mut allocator, BUDGET);
                    assert_eq!(allocator.paged_identities(), usize::from(healthy));
                    result
                } else {
                    let result = loader.finish_directory(&mut directory, tablet, BUDGET.unwrap());
                    assert_eq!(directory.paged_identities(), usize::from(healthy));
                    result
                };
                assert_eq!(result.is_ok(), healthy);
            }
        }
        assert_eq!(pool.identity_page_stats().2, 4);
    }

    #[test]
    fn failed_catalog_and_primary_cuts_share_the_remaining_node_allowance() {
        let volume = tempfile::tempdir().unwrap();
        let missing = volume.path().join("missing");
        let fs = RealFs::default();
        let tablet = TabletId(1);
        let slots = SlotRange::new(1, 1).unwrap();
        let config = TabletPoolConfig {
            label_cache_bytes: Some(1 << 18),
            ..TabletPoolConfig::default()
        };
        let limit = super::super::RecoveryLimit::new(&config).after((32 << 20) - 1);
        for seeding in [false, true] {
            let mut directory = Arc::new(ReplicaSeriesDirectory::new(tablet, slots));
            let mut failures = 1;
            let mut loader = Rebuild::new(&fs, &missing, BUDGET, &mut failures).with_limit(limit);
            loader.rows = RESTORE_ROWS - 1;
            let result = if seeding {
                Arc::make_mut(&mut directory)
                    .apply_series_def(definition(1, 1))
                    .unwrap();
                let mut allocator = Arc::new(
                    PrimarySeriesAllocator::from_max_local_ids(tablet, slots, &BTreeMap::new())
                        .unwrap(),
                );
                loader.seed(&mut directory, &mut allocator, None)
            } else {
                loader.apply(&mut directory, definition(1, 1))
            };
            assert!(
                matches!(result, Err(ContractError::StorageIo(reason)) if reason.contains("identity recovery"))
            );
            assert_eq!(failures, 2);
            // Prior failures and a full budget must not block a working cut.
            let mut retry =
                Rebuild::new(&fs, volume.path(), BUDGET, &mut failures).with_limit(limit);
            retry.rows = RESTORE_ROWS - 1;
            retry.apply(&mut directory, definition(2, 2)).unwrap();
            assert_eq!(directory.paged_identities(), 2);
            assert_eq!(failures, 2);
        }
    }

    #[test]
    fn wide_inputs_cut_early_and_scratch_is_optional() {
        fn check<F: Fs>(fs: &F, root: &Path, budget: Option<PageBudget>, count: u64, pages: usize) {
            let mut errors = 0;
            let mut loader = Rebuild::new(fs, root, budget, &mut errors);
            let mut dir = Arc::new(ReplicaSeriesDirectory::new(
                TabletId(1),
                SlotRange::new(1, 1).unwrap(),
            ));
            loader.bytes = RESTORE_LABEL_BYTES - 1;
            loader.apply(&mut dir, definition(1, 1)).unwrap();
            assert_eq!(dir.paged_identities(), pages);
            for local in 2..12 {
                loader.apply(&mut dir, definition(local, local)).unwrap();
            }
            assert_eq!(errors, count);
            assert_eq!(
                dir.all_defs().collect::<Vec<_>>(),
                (1..12).map(|n| definition(n, n)).collect::<Vec<_>>()
            );
        }
        let real = RealFs::default();
        let missing = Path::new(file!()).join("missing");
        check(&real, &std::env::temp_dir(), BUDGET, 0, 1);
        check(&real, &missing, BUDGET, 1, 0);
        check(&real, &missing, None, 0, 0);
        check(&CrashFs::new(), Path::new("/scratch"), BUDGET, 0, 0);
    }
}
