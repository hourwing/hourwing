// SPDX-License-Identifier: Apache-2.0
//! Keep a bounded list of shared maps while a WAL tip advances during
//! identity paging. Changes to a label and its ID always move together.

use super::*;
use std::borrow::Cow;

#[derive(Clone, Debug, Default)]
pub(super) struct AllocatorOverlay {
    pub(super) identities: DeltaIdentityMap,
    pub(super) by_id: DeltaDefinitionsMap,
}

impl AllocatorOverlay {
    pub(super) fn is_empty(&self) -> bool {
        self.identities.is_empty() && self.by_id.is_empty()
    }

    pub(super) fn payload_bytes(&self) -> usize {
        self.identities
            .payload_bytes()
            .saturating_add(self.by_id.payload_bytes())
    }

    pub(super) fn small(&self) -> bool {
        self.identities.len() < 512 && self.by_id.len() < 512 && self.payload_bytes() <= 128 << 10
    }

    #[inline]
    pub(super) fn find(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
    ) -> Option<IdentityHit> {
        if self.identities.is_empty() {
            return None;
        }
        let entry = self
            .identities
            .get(&fingerprint)?
            .iter()
            .find(|entry| entry.scope_id == scope_id && entry.packed.as_ref() == packed)?;
        Some(IdentityHit {
            series_id: entry.series_id,
            first_origin: entry.first_origin,
            durable: entry.durable,
        })
    }

    pub(super) fn drain_into(&mut self, flat: &mut FlatAllocatorStore) {
        if !self.identities.is_empty() {
            let delta = std::mem::take(&mut self.identities);
            for (fp, entries) in delta {
                let mut retained = Vec::new();
                for entry in entries {
                    let in_delta_by_id = self.by_id.contains_key(&entry.series_id);
                    if !flat.upsert_identity(
                        fp,
                        entry.scope_id,
                        &entry.packed,
                        entry.series_id,
                        entry.first_origin,
                        entry.durable,
                        in_delta_by_id,
                    ) {
                        retained.push(entry);
                    } else if in_delta_by_id {
                        // Keep the by-ID entry if its `first_origin` differs from `entry.first_origin`.
                        if let Some(def) = self.by_id.get(&entry.series_id) {
                            if def.first_origin == entry.first_origin {
                                self.by_id.remove(&entry.series_id);
                            }
                        }
                    }
                }
                if !retained.is_empty() {
                    self.identities.insert(fp, retained);
                }
            }
        }
        if !self.by_id.is_empty() {
            let delta_by_id = std::mem::take(&mut self.by_id);
            for (sid, def) in delta_by_id {
                if !flat.upsert_by_id_def(sid, &def) {
                    self.by_id.insert(sid, def);
                }
            }
        }
    }
}

impl PrimarySeriesAllocator {
    // Never grow a lookup chain with the lifetime of a pinned reader. At
    // saturation the next off-lock build always consumes a stable prefix,
    // leaving the current map writable even if more WAL batches arrive.
    pub(super) const MAX_FROZEN: usize = 16;

    pub(super) fn overlays(&self) -> impl DoubleEndedIterator<Item = &Arc<AllocatorOverlay>> {
        self.frozen.iter().chain(std::iter::once(&self.pending))
    }

    pub(super) fn edits(&mut self) -> &mut AllocatorOverlay {
        // Detach both directions at once. Small independent tips are cheaper
        // to copy. An existing prefix may be in a build with its promotions,
        // so preserve the exact tail in that case, too.
        if self.frozen.len() < Self::MAX_FROZEN
            && Arc::strong_count(&self.pending) > 1
            && !self.pending.is_empty()
            && (!self.frozen.is_empty() || !self.pending.small())
        {
            self.frozen.push(std::mem::take(&mut self.pending));
        }
        Arc::make_mut(&mut self.pending)
    }

    #[inline]
    pub(super) fn base_hit(
        &self,
        fingerprint: u64,
        scope_id: ScopeId,
        packed: &[u8],
    ) -> Option<IdentityHit> {
        self.frozen
            .iter()
            .rev()
            .find_map(|older| older.find(fingerprint, scope_id, packed))
            .or_else(|| self.flat.find(fingerprint, scope_id, packed))
    }

    #[inline]
    pub(super) fn pending_definition(&self, id: SeriesId) -> Option<&PendingDefinition> {
        self.overlays().rev().find_map(|part| part.by_id.get(&id))
    }

    // Only used for equality. Normal lookups never materialize the union.
    pub(super) fn pending_by_id(&self) -> Cow<'_, DeltaDefinitionsMap> {
        if self.frozen.is_empty() {
            return Cow::Borrowed(&self.pending.by_id);
        }
        let mut merged = DeltaDefinitionsMap::default();
        for part in self.overlays() {
            for (&id, def) in part.by_id.iter() {
                merged.insert(id, def.clone());
            }
        }
        Cow::Owned(merged)
    }

    pub(super) fn writable_flat(&mut self) -> Option<&mut FlatAllocatorStore> {
        if !self.frozen.is_empty() || !self.pending.is_empty() {
            return None;
        }
        Arc::get_mut(&mut self.flat)
    }

    /// Drain in write order only while both the flat index and the next
    /// edit are unique. Stop at a reader or a retained overflow row.
    pub fn flush_fast_index_if_unique(&mut self) {
        if self.pending.is_empty() && self.frozen.is_empty() {
            return;
        }
        let Some(flat) = Arc::get_mut(&mut self.flat) else {
            return;
        };
        let mut drained = 0;
        for older in &mut self.frozen {
            let Some(part) = Arc::get_mut(older) else {
                break;
            };
            part.drain_into(flat);
            if !part.is_empty() {
                break;
            }
            drained += 1;
        }
        self.frozen.drain(..drained);
        if self.frozen.is_empty() {
            if let Some(current) = Arc::get_mut(&mut self.pending) {
                current.drain_into(flat);
            }
        }
    }
}
