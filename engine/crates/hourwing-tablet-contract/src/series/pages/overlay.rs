// SPDX-License-Identifier: Apache-2.0
//! A succession of overlapping reads can pin the same base indefinitely.
//! Repack the overlay off the writer path. Immutable page files stay shared.
use super::*;

pub struct PreparedDirectoryFold {
    source: Arc<ReplicaSeriesDirectory>,
    folded: Arc<ReplicaSeriesDirectory>,
    seal_bytes: (u64, u64, u64),
}

/// A pending allocator includes reservations that may be newer than the
/// live directory. Copy and drain it outside the pool lock. Installation
/// only replaces the exact handle captured for this WAL prefix.
pub struct PreparedAllocatorFold {
    source: Arc<PrimarySeriesAllocator>,
    folded: Arc<PrimarySeriesAllocator>,
    seal_bytes: (u64, u64, u64),
}

impl PreparedAllocatorFold {
    pub fn prepare(
        source: Arc<PrimarySeriesAllocator>,
        minimum: usize,
        early_cut: (usize, usize),
        filter_budget: usize,
        open: impl FnOnce() -> io::Result<Option<PageWriter>>,
    ) -> io::Result<Self> {
        let mut folded = source.as_ref().clone();
        // The cold runs share their immutable backing. The private mutable
        // suffix is the only place a reservation may become a flat row.
        Arc::make_mut(&mut folded.flat);
        folded.flush_fast_index_if_unique();
        let mut seal_bytes = (0, 0, 0);
        if let Some(plan) = folded.page_plan_with_budget(minimum, Some(early_cut)) {
            if let Some(writer) = open()? {
                let pages = plan.with_filter_budget(filter_budget).prepare(writer)?;
                seal_bytes = pages.seal_bytes();
                let Base::Allocator(base) = pages.paged else {
                    return Err(io::Error::other("expected allocator pages"));
                };
                folded.flat = base;
            }
        }
        Ok(Self {
            source,
            folded: Arc::new(folded),
            seal_bytes,
        })
    }

    pub fn install(&self, current: &mut Arc<PrimarySeriesAllocator>) -> Option<(u64, u64, u64)> {
        if !Arc::ptr_eq(current, &self.source) {
            return None;
        }
        *current = self.folded.clone();
        Some(self.seal_bytes)
    }
}

impl ReplicaSeriesDirectory {
    // Cloning a directory copies the maps but shares the label payloads.
    pub(super) fn overlay_maps_full(&self) -> bool {
        self.delta.len() >= 512 || self.delta_identities.len() >= 512
    }

    /// O(1) even when a pinned reader has forced wide rows into the overlay.
    pub fn needs_overlay_fold(&self, bytes: usize) -> bool {
        self.overlay_maps_full() || self.delta.payload_bytes() >= bytes.clamp(128 << 10, 512 << 10)
    }
}

impl PreparedDirectoryFold {
    /// Call outside the pool lock. The old directory remains readable and
    /// immutable even if the builder fails or the tablet changes role.
    pub fn prepare(
        source: Arc<ReplicaSeriesDirectory>,
        minimum: usize,
        early_cut: (usize, usize),
        filter_budget: usize,
        open: impl FnOnce() -> io::Result<Option<PageWriter>>,
    ) -> io::Result<Self> {
        let mut folded = source.clone();
        let next = Arc::make_mut(&mut folded);
        Arc::make_mut(&mut next.store);
        Arc::make_mut(&mut next.fast_identities);
        next.flush_fast_index_if_unique();
        let mut seal_bytes = (0, 0, 0);
        if let Some(plan) = next.page_plan_with_budget(minimum, Some(early_cut)) {
            if let Some(writer) = open()? {
                let pages = plan.with_filter_budget(filter_budget).prepare(writer)?;
                // The builder owns this private directory and the exact base.
                if !pages.install(&mut folded, None) {
                    return Err(io::Error::other("private directory changed during fold"));
                }
                seal_bytes = pages.seal_bytes();
            }
        }
        Ok(Self {
            source,
            folded,
            seal_bytes,
        })
    }

    /// Install into the latest staged directory, or the live one when idle.
    /// Keep any newer additions. Retry
    /// on a changed origin, an unrelated directory or a changed index generation.
    pub fn install(&self, current: &mut Arc<ReplicaSeriesDirectory>) -> Option<(u64, u64, u64)> {
        let old = &self.source;
        if Arc::ptr_eq(old, current) {
            *current = self.folded.clone();
            return Some(self.seal_bytes);
        }
        if !Arc::ptr_eq(&old.store, &current.store)
            || !Arc::ptr_eq(&old.fast_identities, &current.fast_identities)
            || !old.delta.iter().all(|(id, def)| {
                current.delta.get(id).is_some_and(|value| {
                    value.scope_id == def.scope_id
                        && value.first_origin == def.first_origin
                        && Arc::ptr_eq(&value.packed, &def.packed)
                })
            })
            || !old
                .delta_identities
                .iter()
                .all(|(fp, before)| current.delta_identities.get(fp) == Some(before))
        {
            return None;
        }
        let next = Arc::make_mut(current);
        next.store = self.folded.store.clone();
        next.fast_identities = self.folded.fast_identities.clone();
        for id in old.delta.keys() {
            if !self.folded.delta.contains_key(id) {
                next.delta.remove(id);
            }
        }
        for key in old.delta_identities.keys() {
            next.delta_identities.remove(key);
        }
        Some(self.seal_bytes)
    }
}
