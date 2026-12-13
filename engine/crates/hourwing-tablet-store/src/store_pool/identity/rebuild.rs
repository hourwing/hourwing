// SPDX-License-Identifier: Apache-2.0
//! Bound the unpaged input to one index while streaming a recovered tablet.
//! The manifest and its WAL remain authoritative if scratch space is unavailable.
use super::*;

const RESTORE_ROWS: usize = 32 << 10;
const RESTORE_LABEL_BYTES: usize = 8 << 20;

pub(in crate::store_pool) struct Rebuild<'a, F> {
    fs: &'a F,
    root: &'a Path,
    filter: Option<usize>,
    failures: &'a mut u64,
    rows: usize,
    bytes: usize,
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
            rows: 0,
            bytes: 0,
        }
    }

    fn boundary(&mut self, def: &SeriesDef) -> bool {
        if self.filter.is_none() {
            return false;
        }
        self.rows += 1;
        for label in &def.canonical_labels {
            self.bytes = self
                .bytes
                .saturating_add(label.name.len())
                .saturating_add(label.value.len());
        }
        if self.rows < RESTORE_ROWS && self.bytes < RESTORE_LABEL_BYTES {
            return false;
        }
        self.rows = 0;
        self.bytes = 0;
        true
    }

    fn seal(&mut self, plan: Option<IdentityPagePlan>) -> Option<PreparedIdentityPages> {
        let plan = plan?.with_filter_budget(self.filter?);
        let ready = self
            .fs
            .page_writer(self.root)
            .and_then(|writer| writer.map(|file| plan.prepare(file)).transpose());
        match ready {
            Ok(Some(pages)) => Some(pages),
            result => {
                if result.is_err() {
                    *self.failures = self.failures.saturating_add(1);
                }
                // Do not retry the same unavailable path once per input
                // chunk. The normal end-of-tablet cut can still retry.
                self.filter = None;
                None
            }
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
            if let Some(pages) = self.seal(directory.page_plan(1)) {
                pages.install(directory, None);
            }
            if let Some(owner) = Arc::get_mut(directory) {
                retire(|| owner.unpin_identity_pages());
            }
        }
        Ok(())
    }

    pub(in crate::store_pool) fn seed(
        &mut self,
        directory: &mut Arc<ReplicaSeriesDirectory>,
        allocator: &mut Arc<PrimarySeriesAllocator>,
    ) -> Result<()> {
        // The frozen view pins the directory, never the allocator. Rebuilding
        // in ID order preserves the original highest-ID alias choice.
        let definitions = directory.definitions_snapshot();
        for def in definitions.all_defs() {
            Arc::make_mut(allocator).restore_existing_ref(&def)?;
            if self.boundary(&def) {
                if let Some(pages) = self.seal(allocator.page_plan(1)) {
                    pages.install(directory, Some(allocator));
                }
                if let Some(owner) = Arc::get_mut(allocator) {
                    retire(|| owner.unpin_identity_pages());
                }
            }
        }
        Ok(())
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
    use hourwing_faultfs::{CrashFs, RealFs};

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
    });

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
            .seed(&mut dir, &mut allocator)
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
