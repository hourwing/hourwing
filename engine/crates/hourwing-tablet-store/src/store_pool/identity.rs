// SPDX-License-Identifier: Apache-2.0
//! Optional secondary representation of already validated series indexes.
//! Neither a failed build nor losing the race to publish changes durable state.
use super::*;
use hourwing_tablet_contract::series::{IdentityPagePlan, PreparedIdentityPages};

#[derive(Clone, Copy)]
pub(super) struct PageBudget {
    minimum: usize,
    filter_bytes: usize,
    tail_bytes: usize,
}

impl PageBudget {
    // The full image is rewritten on each cut. Even under byte pressure, wait
    // for 24/32..31/32 of the largest normal batch (2 * minimum). Stagger the
    // row gate too, since hash tables and slabs often grow in identical steps.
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
            filter_bytes: (share / 16).min(256 << 10),
            // A scheduling hint per index, not a new cache allocation.
            tail_bytes: share / 4,
        }
    })
}

pub(super) type Plans = Vec<(TabletId, IdentityPagePlan)>;
pub(super) type Ready = Vec<(TabletId, PreparedIdentityPages)>;

impl DiskTabletState {
    fn plans(
        &self,
        budget: PageBudget,
        early_cut: Option<(usize, usize)>,
    ) -> impl Iterator<Item = IdentityPagePlan> {
        let min = budget.minimum;
        // Publication needs a unique outer Arc. Avoid speculative rewrites
        // while a reader holds it; install still checks uniqueness and base.
        let directory_cut = early_cut.filter(|_| Arc::strong_count(&self.directory) == 1);
        self.directory
            .page_plan_with_budget(min, directory_cut)
            .into_iter()
            .chain(self.allocator.as_ref().and_then(|allocator| {
                let cut = early_cut.filter(|_| Arc::strong_count(allocator) == 1);
                allocator.page_plan_with_budget(min, cut)
            }))
            .map(move |plan| plan.with_filter_budget(budget.filter_bytes))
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
            .plans(budget, None)
            .map(|plan| (self.fence.tablet_id, plan))
            .collect();
        let (ready, errors) = prepare(fs, root, plans);
        *failures = failures.saturating_add(errors);
        for (_, pages) in ready {
            pages.install(&mut self.directory, self.allocator.as_mut());
        }
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Detach only uniquely owned views. Retire the images after releasing the pool lock.
    pub(super) fn trim_identity_pages(
        &mut self,
        after: &mut Option<TabletId>,
        limit: usize,
    ) -> Vec<hourwing_faultfs::PageFile> {
        let mut candidates = Vec::new();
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
            if let Some(directory) = Arc::get_mut(&mut state.directory) {
                candidates.extend(directory.unpin_identity_pages());
            }
            if let Some(primary) = state.allocator.as_mut().and_then(Arc::get_mut) {
                candidates.extend(primary.unpin_identity_pages());
            }
        }
        candidates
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
    /// Counts for installed indexes only. Pinned older generations may still be live.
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
        (directory, allocator, self.identity_page_failures)
    }

    pub(super) fn plan_identity_pages(&self, cursor: &mut Option<TabletId>) -> Plans {
        let Some(budget) = threshold(&self.config, self.tablets.len()) else {
            return Vec::new();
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
            *cursor = Some(id);
            for plan in state.plans(budget, Some(budget.early_cut(id))) {
                planned_bytes = planned_bytes.saturating_add(plan.image_bytes());
                plans.push((id, plan));
            }
            // A tablet is always considered as a unit to avoid starving the allocator.
            if plans.len() >= 8 || planned_bytes >= 16 << 20 {
                break;
            }
        }
        plans
    }
    pub(super) fn install_identity_pages(&mut self, ready: &Ready, errors: u64) {
        if self.is_poisoned() {
            return;
        }
        self.identity_page_failures = self.identity_page_failures.saturating_add(errors);
        for (id, pages) in ready {
            if let Some(state) = self.tablets.get_mut(id) {
                pages.install(&mut state.directory, state.allocator.as_mut());
            }
        }
    }
}

pub(super) fn prepare<F: Fs>(fs: &F, root: &Path, plans: Plans) -> (Ready, u64) {
    let mut ready = Vec::new();
    let mut errors = 0;
    for (id, plan) in plans {
        match fs
            .page_writer(root)
            .and_then(|writer| writer.map(|file| plan.prepare(file)).transpose())
        {
            Ok(Some(pages)) => ready.push((id, pages)),
            Ok(None) => break,
            Err(_) => errors += 1,
        }
    }
    (ready, errors)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::RealFs;

    #[test]
    fn online_cut_is_staggered_without_changing_batch_or_filter_budgets() {
        let mut config = TabletPoolConfig::default();
        assert!(threshold(&config, 32).is_none());
        config.label_cache_bytes = Some(32 << 20);
        let budget = threshold(&config, 32).unwrap();
        assert_eq!((budget.minimum, budget.filter_bytes), (2048, 64 << 10));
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
            (tablet, state.page_plan(1).unwrap()),
            (tablet, state.page_plan(1).unwrap()),
        ];
        let missing = std::path::Path::new(file!()).join("missing");
        let (ready, errors) = prepare(&RealFs::default(), &missing, plans);
        assert!(ready.is_empty());
        assert_eq!(errors, 2);
        assert_eq!(state.get(def.series_id), Some(def));
    }
}
