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
/// live directory. Seal their promotions in the same cut when available,
/// avoiding a new shadow of the same label in every subsequent run.
pub struct PreparedAllocatorFold {
    source: Arc<PrimarySeriesAllocator>,
    folded: Arc<FlatAllocatorStore>,
    consumed: usize,
    retained: Arc<AllocatorOverlay>,
    seal_bytes: (u64, u64, u64),
}

impl PrimarySeriesAllocator {
    /// Scheduling estimate for an overlay fold. Before inspecting aliases,
    /// any existing file could be rewritten. Count only the bounded prefix
    /// the builder can consume. No mapped rows are read under the pool lock.
    pub fn fold_input_bytes(&self) -> usize {
        let files = self.flat.cold.as_ref().map_or(0, BucketPages::file_bytes);
        let base = files.saturating_add(self.flat.arena.slabs.tail_bytes());
        self.overlays()
            .take(Self::CUT_MAPS)
            .fold(base, |total, map| total.saturating_add(map.payload_bytes()))
    }
}

impl PreparedAllocatorFold {
    pub fn prepare(
        source: Arc<PrimarySeriesAllocator>,
        minimum: usize,
        early_cut: (usize, usize),
        filter_budget: usize,
        open: impl FnOnce() -> io::Result<Option<PageWriter>>,
    ) -> io::Result<Self> {
        // Never clone a stack of pending maps at once. The new flat index is
        // private. Copy and drain one overlay at a time in mutation order.
        let mut base = source.flat.as_ref().clone();
        let mut consumed = 0;
        let mut retained = AllocatorOverlay::default();
        for part in source.overlays().take(PrimarySeriesAllocator::CUT_MAPS) {
            let mut changes = part.as_ref().clone();
            changes.drain_into(&mut base);
            consumed += 1;
            if !changes.is_empty() {
                retained = changes;
                break;
            }
        }
        // When the cut stops at a pending promotion, install the compact
        // mutable index now. Sealing those reservations would make the next
        // promotion invalidate every existing immutable run.
        let split_reservation =
            source.frozen.len() >= consumed && base.identity_table.iter().any(|row| !row.durable());
        let mut folded = PrimarySeriesAllocator {
            flat: Arc::new(base),
            pending: Arc::new(retained),
            frozen: Vec::new(),
            ..source.as_ref().clone()
        };
        let mut seal_bytes = (0, 0, 0);
        if let Some(plan) = folded
            .page_plan_with_budget(minimum, Some(early_cut))
            .filter(|_| !split_reservation)
        {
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
            folded: folded.flat,
            consumed,
            retained: folded.pending,
            seal_bytes,
        })
    }

    pub fn install(&self, current: &mut Arc<PrimarySeriesAllocator>) -> Option<(u64, u64, u64)> {
        // Pointer equality proves that no reservation, alias, or origin in
        // the cut changed. A sibling with a different suffix must not pass.
        if !Arc::ptr_eq(&current.flat, &self.source.flat)
            || current.frozen.len() + 1 < self.consumed
            || !current
                .overlays()
                .zip(self.source.overlays())
                .take(self.consumed)
                .all(|(now, old)| Arc::ptr_eq(now, old))
        {
            return None;
        }
        // The live slot high watermarks and all post-cut edits stay current.
        let next = Arc::make_mut(current);
        next.flat = self.folded.clone();
        if next.frozen.len() < self.consumed {
            next.frozen.clear();
            next.pending = self.retained.clone();
        } else {
            next.frozen.drain(..self.consumed);
            if !self.retained.is_empty() {
                next.frozen.insert(0, self.retained.clone());
            }
        }
        Some(self.seal_bytes)
    }
}

impl ReplicaSeriesDirectory {
    /// Conservative file and label payload estimate, as for the primary.
    pub fn fold_input_bytes(&self) -> usize {
        self.fast_identities
            .cold
            .as_ref()
            .map_or(0, BucketPages::file_bytes)
            .saturating_add(self.store.arena.slabs.tail_bytes())
            .saturating_add(self.delta.payload_bytes())
    }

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
